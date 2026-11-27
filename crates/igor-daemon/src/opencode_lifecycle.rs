use std::sync::{Arc, atomic::Ordering};

use igor_core::{
    AgentError, AgentOutput, AgentRequest, AgentSession, AgentSessionDisposition,
    AgentSessionFailure, AgentSessionReceipt, AgentSessionRecorder, AgentSessionScope,
};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::{OpenCodeApiAdapter, opencode::OpenCodeProgress};

#[derive(Debug)]
pub enum OpenCodeCleanup {
    /// No create request was issued by this invocation.
    NotRequired,
    /// Creation was confirmed as owned and scoped deletion/missing was acknowledged.
    Removed,
    /// Retain the original request/intent and retry cleanup, not generation.
    Pending {
        error: AgentError,
        creation_unconfirmed: bool,
    },
}

/// Independent generation and cleanup outcomes; cleanup failure cannot erase
/// successful Markdown or replace the original generation error.
#[derive(Debug)]
pub struct OpenCodeInvocation {
    pub generation: Result<AgentOutput, AgentError>,
    pub cleanup: OpenCodeCleanup,
    /// Predicted ID; not evidence that a session existed when cleanup wasn't needed.
    pub session: AgentSession,
}

/// Owns cancellation and the eventual generation+cleanup receipt. Cancelling a
/// wait future alone does not cancel this invocation while the handle is kept.
#[derive(Debug)]
#[must_use = "wait for the invocation or cancel it explicitly"]
pub struct OpenCodeInvocationTask {
    cancel: Option<watch::Sender<bool>>,
    worker: Option<JoinHandle<OpenCodeInvocation>>,
}

impl OpenCodeInvocationTask {
    /// Stops pending generation; does not interrupt cleanup already in progress.
    pub fn cancel(&self) {
        if let Some(sender) = &self.cancel {
            let _ = sender.send(true);
        }
    }

    /// Cancellation-safe wait: after selecting another branch, call cancel and
    /// wait again to drain cleanup before shutting the Tokio runtime down.
    pub async fn wait(&mut self) -> Result<OpenCodeInvocation, AgentError> {
        let worker = self.worker.as_mut().ok_or(AgentError::InvalidRequest {
            field: "already awaited OpenCode invocation",
        })?;
        let result = worker.await.map_err(|_| AgentError::Transport);
        self.worker.take();
        self.cancel.take();
        result
    }
}

impl Drop for OpenCodeInvocationTask {
    fn drop(&mut self) {
        self.cancel();
    }
}

pub(crate) fn start(
    adapter: Arc<OpenCodeApiAdapter>,
    request: Arc<AgentRequest>,
    sessions: Arc<dyn AgentSessionRecorder>,
    journal: Option<Arc<crate::PersistentAgentSessionRecorder>>,
) -> Result<OpenCodeInvocationTask, AgentError> {
    let session = adapter.expected_session(&request)?;
    let scope = adapter.session_scope(&request)?;
    let heartbeat = sessions.heartbeat_interval();
    if heartbeat.is_some_and(|period| {
        period.is_zero() || tokio::time::Instant::now().checked_add(period).is_none()
    }) {
        return Err(AgentError::InvalidRequest {
            field: "agent session heartbeat interval",
        });
    }
    let runtime = tokio::runtime::Handle::try_current().map_err(|_| AgentError::Transport)?;
    let (cancel, mut cancelled) = watch::channel(false);
    // Dropping the outer JoinHandle detaches, rather than aborts, this owner.
    // Only its generation child is cancelled; cleanup has an independent budget.
    let worker = runtime.spawn(async move {
        let progress = Arc::new(OpenCodeProgress::default());
        let api = adapter.clone();
        let input = request.clone();
        let recorder = sessions.clone();
        let phase = progress.clone();
        // Isolate a panicking user recorder/adapter path so cleanup still runs.
        let mut generating = tokio::spawn(async move {
            api.generate_tracked(&input, recorder.as_ref(), Some(&phase))
                .await
        });
        let mut generation = tokio::select! {
            biased;
            _ = async { let _ = cancelled.wait_for(|cancelled|*cancelled).await; } => {
                cancel_generation(&mut generating).await
            },
            result = &mut generating => result.unwrap_or(Err(AgentError::Transport)),
            error = heartbeat_failure(sessions.as_ref(),&session,&scope,heartbeat) => {
                match cancel_generation(&mut generating).await {
                    Err(AgentError::Cancelled) => Err(error),
                    terminal => terminal,
                }
            },
        };
        let started = progress.create_started.load(Ordering::SeqCst);
        let confirmed = progress.create_confirmed.load(Ordering::SeqCst);
        if let Some(journal) = journal {
            if generation.is_err() && !matches!(journal.output_read_started().await, Ok(false)) {
                return OpenCodeInvocation {
                    generation,
                    cleanup: OpenCodeCleanup::Pending { error: AgentError::SessionRecording, creation_unconfirmed: !confirmed },
                    session,
                };
            }
            let validated = match &generation {
                Ok(output) if output.markdown.len() as u64 > igor_core::MAX_AGENT_MARKDOWN_BYTES => {
                    generation = Err(AgentError::OutputLimitExceeded);
                    None
                }
                Ok(output) => match igor_core::CapturedAgentReport::capture(&request, igor_core::AgentBackend::Opencode, output.clone())
                    .and_then(|capture| igor_core::validate_agent_markdown(capture).map_err(|_|AgentError::Protocol { reason: "agent Markdown validation failed" })) {
                    Ok(validated) => Some(validated),
                    Err(error) => { generation = Err(error); None }
                },
                Err(_) => None,
            };
            if let Err(error) = journal.seal_output(validated.as_ref()).await {
                return OpenCodeInvocation {
                    generation: generation.and(Err(AgentError::SessionRecording)),
                    cleanup: OpenCodeCleanup::Pending { error, creation_unconfirmed: !confirmed },
                    session,
                };
            }
        }
        let cleanup = if !started {
            OpenCodeCleanup::NotRequired
        } else {
            let result=cleanup_with_heartbeat(adapter.cleanup_guarded(&session,&request,sessions.as_ref(),&scope),
                sessions.as_ref(),&session,&scope,heartbeat).await;
            match result {
                Ok(()) if confirmed => OpenCodeCleanup::Removed,
                Ok(()) => OpenCodeCleanup::Pending {
                    error: AgentError::Protocol {
                        reason: "OpenCode creation was not confirmed; reconciliation required",
                    },
                    creation_unconfirmed: true,
                },
                Err(error) => OpenCodeCleanup::Pending {
                    error,
                    creation_unconfirmed: !confirmed,
                },
            }
        };
        let receipt=AgentSessionReceipt{creation_confirmed:confirmed,disposition:match &cleanup {
            OpenCodeCleanup::NotRequired=>AgentSessionDisposition::NotRequired,
            OpenCodeCleanup::Removed=>AgentSessionDisposition::Removed,
            OpenCodeCleanup::Pending{error,..}=>AgentSessionDisposition::Pending{error:AgentSessionFailure::from_error(error)},
        }};
        let cleanup=match sessions.finish(&session,&scope,receipt).await {
            Ok(receipt)=>match receipt.disposition {
                AgentSessionDisposition::NotRequired=>OpenCodeCleanup::NotRequired,
                AgentSessionDisposition::Removed=>OpenCodeCleanup::Removed,
                AgentSessionDisposition::Pending{error:code}=>{
                    let error=match cleanup {OpenCodeCleanup::Pending{error,..} if AgentSessionFailure::from_error(&error)==code=>error,_=>code.error()};
                    OpenCodeCleanup::Pending{error,creation_unconfirmed:!receipt.creation_confirmed}
                }
            },
            Err(error)=>OpenCodeCleanup::Pending{error,creation_unconfirmed:!confirmed},
        };
        if let OpenCodeCleanup::Pending { error, creation_unconfirmed } = &cleanup {
            tracing::debug!(session_id = session.external_id(), report_run_id = %session.report_run_id(),
                creation_unconfirmed, %error, "OpenCode cleanup pending reconciliation");
        }
        OpenCodeInvocation {
            generation,
            cleanup,
            session,
        }
    });
    Ok(OpenCodeInvocationTask {
        cancel: Some(cancel),
        worker: Some(worker),
    })
}

async fn heartbeat_failure(
    recorder: &dyn AgentSessionRecorder,
    session: &AgentSession,
    scope: &AgentSessionScope,
    period: Option<std::time::Duration>,
) -> AgentError {
    let Some(period) = period else {
        return std::future::pending().await;
    };
    let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        ticker.tick().await;
        if let Err(error) = recorder.heartbeat(session, scope).await {
            return error;
        }
    }
}

pub(crate) async fn cleanup_with_heartbeat(
    operation: impl std::future::Future<Output = Result<(), AgentError>>,
    recorder: &dyn AgentSessionRecorder,
    session: &AgentSession,
    scope: &AgentSessionScope,
    period: Option<std::time::Duration>,
) -> Result<(), AgentError> {
    tokio::pin!(operation);
    tokio::select! {biased;result=&mut operation=>result,error=heartbeat_failure(recorder,session,scope,period)=>Err(error)}
}

async fn cancel_generation(
    generating: &mut JoinHandle<Result<AgentOutput, AgentError>>,
) -> Result<AgentOutput, AgentError> {
    generating.abort();
    match generating.await {
        // Cancellation can race a terminal result. Keep the real result if it
        // already exists; only a genuinely aborted task becomes Cancelled.
        Ok(result) => result,
        Err(error) if error.is_cancelled() => Err(AgentError::Cancelled),
        Err(_) => Err(AgentError::Transport),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancellation_retains_already_completed_results_and_errors()
    -> Result<(), Box<dyn std::error::Error>> {
        for success in [false, true] {
            let mut task = tokio::spawn(async move {
                if success {
                    Ok(AgentOutput {
                        markdown: "completed report".into(),
                        model: None,
                        agent_version: None,
                    })
                } else {
                    Err(AgentError::Http { status: 503 })
                }
            });
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                while !task.is_finished() {
                    tokio::task::yield_now().await;
                }
            })
            .await?;
            let result = cancel_generation(&mut task).await;
            if success {
                assert_eq!(result?.markdown, "completed report");
            } else {
                assert!(matches!(result, Err(AgentError::Http { status: 503 })));
            }
        }
        let mut pending = tokio::spawn(std::future::pending::<Result<AgentOutput, AgentError>>());
        assert!(matches!(
            cancel_generation(&mut pending).await,
            Err(AgentError::Cancelled)
        ));
        Ok(())
    }
}
