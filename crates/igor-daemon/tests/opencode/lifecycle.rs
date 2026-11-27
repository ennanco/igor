use super::*;
use igor_daemon::{OpenCodeCleanup, OpenCodeInvocation};

fn adapter(
    server: &Server,
    generation: Option<Duration>,
    cleanup: Duration,
) -> Result<Arc<OpenCodeApiAdapter>, AgentError> {
    Ok(Arc::new(OpenCodeApiAdapter::new(OpenCodeApiConfig {
        server_url: server.url.clone(),
        report_directory: LOCATION.into(),
        generation_timeout: generation,
        cleanup_timeout: cleanup,
        ..OpenCodeApiConfig::default()
    })?))
}

pub(super) async fn wait_state(server: &Server, predicate: impl Fn(&State) -> bool) -> TestResult {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if predicate(&*server.state.lock().await) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    Ok(())
}

async fn invoke(server: &Server, fixture: &Fixture) -> Result<OpenCodeInvocation, AgentError> {
    adapter(server, None, Duration::from_secs(3))?
        .generate_with_cleanup(
            Arc::new(fixture.request.clone()),
            Arc::new(server.sink(&fixture.request, false)),
        )
        .await
}

#[tokio::test]
async fn success_and_generation_failures_automatically_remove_owned_sessions() -> TestResult {
    let fixture = Fixture::new()?;
    for fault in [
        Fault::None,
        Fault::FailedReply,
        Fault::FailedOutcome,
        Fault::Aborted,
        Fault::WrongAck,
        Fault::AckAttachments,
        Fault::NoOutcome,
        Fault::ToolReply,
    ] {
        let server = Server::new(fault).await?;
        let result = invoke(&server, &fixture).await?;
        assert_eq!(result.generation.is_ok(), matches!(fault, Fault::None));
        assert!(matches!(result.cleanup, OpenCodeCleanup::Removed));
        assert_eq!(server.state.lock().await.deleted, 1);
        assert!(server.state.lock().await.session.is_none());
        fixture.directory.verify()?;
    }
    Ok(())
}

#[tokio::test]
async fn rejection_before_creation_does_not_probe_or_delete_a_predicted_session() -> TestResult {
    let fixture = Fixture::new()?;
    for fault in [Fault::UnsafeAgent, Fault::Http401, Fault::Redirect] {
        let server = Server::new(fault).await?;
        let result = invoke(&server, &fixture).await?;
        assert!(result.generation.is_err());
        assert!(matches!(result.cleanup, OpenCodeCleanup::NotRequired));
        assert!(
            !server
                .state
                .lock()
                .await
                .calls
                .iter()
                .any(|call| call.path.starts_with("/api/session"))
        );
    }
    Ok(())
}

struct PanicRecorder;
impl AgentSessionRecorder for PanicRecorder {
    fn record<'a>(&'a self, _: &'a AgentSession) -> AgentFuture<'a, ()> {
        Box::pin(async { panic!("intentional recorder fixture panic") })
    }
}

#[tokio::test]
async fn recording_errors_and_panics_still_cleanup_without_prompting() -> TestResult {
    let fixture = Fixture::new()?;
    for panic in [false, true] {
        let server = Server::new(Fault::None).await?;
        let recorder: Arc<dyn AgentSessionRecorder> = if panic {
            Arc::new(PanicRecorder)
        } else {
            Arc::new(server.sink(&fixture.request, true))
        };
        let result = adapter(&server, None, Duration::from_secs(3))?
            .generate_with_cleanup(Arc::new(fixture.request.clone()), recorder)
            .await?;
        assert!(matches!(
            result.generation,
            Err(AgentError::SessionRecording | AgentError::Transport)
        ));
        assert!(matches!(result.cleanup, OpenCodeCleanup::Removed));
        assert_eq!(server.state.lock().await.deleted, 1);
        assert!(
            !server
                .state
                .lock()
                .await
                .calls
                .iter()
                .any(|call| call.path.ends_with("/prompt"))
        );
    }
    Ok(())
}

#[tokio::test]
async fn cleanup_failure_preserves_output_and_original_error_and_retries_without_regeneration()
-> TestResult {
    let fixture = Fixture::new()?;
    for generation_fails in [false, true] {
        let server = Server::new(if generation_fails {
            Fault::FailedReply
        } else {
            Fault::None
        })
        .await?;
        server.state.lock().await.fail_delete = true;
        let api = adapter(&server, None, Duration::from_secs(3))?;
        let request = Arc::new(fixture.request.clone());
        let result = api
            .clone()
            .generate_with_cleanup(
                request.clone(),
                Arc::new(server.sink(&fixture.request, false)),
            )
            .await?;
        if generation_fails {
            assert!(matches!(
                result.generation,
                Err(AgentError::Protocol { .. })
            ));
        } else {
            assert!(
                result
                    .generation
                    .as_ref()
                    .ok()
                    .is_some_and(|output| output.markdown.starts_with("# Report"))
            );
        }
        assert!(matches!(
            result.cleanup,
            OpenCodeCleanup::Pending {
                error: AgentError::Http { status: 503 },
                creation_unconfirmed: false
            }
        ));
        assert_eq!(server.state.lock().await.deleted, 0);
        server.state.lock().await.fail_delete = false;
        api.cleanup_report_session(&result.session, &request)
            .await?;
        assert_eq!(server.state.lock().await.deleted, 1);
        assert_eq!(
            server
                .state
                .lock()
                .await
                .calls
                .iter()
                .filter(|call| call.path.ends_with("/prompt"))
                .count(),
            1
        );
    }
    Ok(())
}

#[tokio::test]
async fn deadline_and_waiter_drop_cleanup_independently_of_the_waiting_caller() -> TestResult {
    let fixture = Fixture::new()?;
    for cancel in [false, true] {
        let server = Server::new(Fault::DelayWait).await?;
        let api = adapter(
            &server,
            if cancel {
                None
            } else {
                Some(Duration::from_millis(500))
            },
            Duration::from_secs(3),
        )?;
        let request = Arc::new(fixture.request.clone());
        let sink = Arc::new(server.sink(&fixture.request, false));
        let task = tokio::spawn(api.generate_with_cleanup(request, sink.clone()));
        wait_state(&server, |state| {
            state.calls.iter().any(|call| call.path.ends_with("/wait"))
        })
        .await?;
        if cancel {
            task.abort();
            assert!(task.await.is_err_and(|error| error.is_cancelled()));
        } else {
            let result = task.await??;
            assert!(matches!(result.generation, Err(AgentError::TimedOut)));
            assert!(matches!(result.cleanup, OpenCodeCleanup::Removed));
        }
        wait_state(&server, |state| state.deleted == 1).await?;
        assert_eq!(sink.recorded.lock().await.len(), 1);
    }
    Ok(())
}

#[tokio::test]
async fn dropping_waiter_during_cleanup_does_not_abort_deletion() -> TestResult {
    let fixture = Fixture::new()?;
    let server = Server::new(Fault::DelayCleanupGet).await?;
    let api = adapter(&server, None, Duration::from_secs(5))?;
    let task = tokio::spawn(api.generate_with_cleanup(
        Arc::new(fixture.request.clone()),
        Arc::new(server.sink(&fixture.request, false)),
    ));
    wait_state(&server, |state| state.cleanup_delayed).await?;
    task.abort();
    assert!(task.await.is_err_and(|error| error.is_cancelled()));
    server.release.notify_one();
    wait_state(&server, |state| state.deleted == 1).await?;
    Ok(())
}

#[tokio::test]
async fn explicit_cancellation_can_drain_cleanup_after_an_interrupted_wait() -> TestResult {
    let fixture = Fixture::new()?;
    let server = Server::new(Fault::DelayWait).await?;
    let api = adapter(&server, None, Duration::from_secs(3))?;
    let mut invocation = api.start_report(
        Arc::new(fixture.request.clone()),
        Arc::new(server.sink(&fixture.request, false)),
    )?;
    tokio::select! {
        result=invocation.wait()=>return Err(format!("unexpected early receipt: {result:?}").into()),
        ready=wait_state(&server,|state|state.calls.iter().any(|call|call.path.ends_with("/wait")))=>ready?,
    }
    // Cancelling only wait() above did not drop the invocation owner. A caller
    // can now cancel generation and still observe the complete cleanup receipt.
    invocation.cancel();
    let result = invocation.wait().await?;
    assert!(matches!(result.generation, Err(AgentError::Cancelled)));
    assert!(matches!(result.cleanup, OpenCodeCleanup::Removed));
    assert_eq!(server.state.lock().await.deleted, 1);
    assert!(matches!(
        invocation.wait().await,
        Err(AgentError::InvalidRequest { .. })
    ));
    Ok(())
}

#[tokio::test]
async fn cleanup_budget_is_separate_and_can_be_retried_after_a_timeout() -> TestResult {
    let fixture = Fixture::new()?;
    let server = Server::new(Fault::DelayCleanupGet).await?;
    let api = adapter(&server, None, Duration::from_millis(500))?;
    let request = Arc::new(fixture.request.clone());
    let result = api
        .clone()
        .generate_with_cleanup(
            request.clone(),
            Arc::new(server.sink(&fixture.request, false)),
        )
        .await?;
    assert!(result.generation.is_ok());
    assert!(matches!(
        result.cleanup,
        OpenCodeCleanup::Pending {
            error: AgentError::TimedOut,
            creation_unconfirmed: false
        }
    ));
    assert_eq!(server.state.lock().await.deleted, 0);
    server.state.lock().await.fault = Fault::None;
    server.release.notify_one();
    api.cleanup_report_session(&result.session, &request)
        .await?;
    assert_eq!(server.state.lock().await.deleted, 1);
    assert_eq!(
        server
            .state
            .lock()
            .await
            .calls
            .iter()
            .filter(|call| call.path.ends_with("/prompt"))
            .count(),
        1
    );
    Ok(())
}

#[tokio::test]
async fn unconfirmed_create_stays_pending_even_if_best_effort_cleanup_found_nothing() -> TestResult
{
    let fixture = Fixture::new()?;
    for late in [false, true] {
        let server = Server::new(if late {
            Fault::LateCreate
        } else {
            Fault::DelayCreate
        })
        .await?;
        let api = adapter(
            &server,
            Some(Duration::from_millis(500)),
            Duration::from_secs(3),
        )?;
        let request = Arc::new(fixture.request.clone());
        let sink = Arc::new(server.sink(&fixture.request, false));
        let result = api
            .clone()
            .generate_with_cleanup(request.clone(), sink.clone())
            .await?;
        assert!(matches!(result.generation, Err(AgentError::TimedOut)));
        assert!(matches!(
            result.cleanup,
            OpenCodeCleanup::Pending {
                creation_unconfirmed: true,
                ..
            }
        ));
        assert!(sink.recorded.lock().await.is_empty());
        assert!(
            !server
                .state
                .lock()
                .await
                .calls
                .iter()
                .any(|call| call.path.ends_with("/prompt"))
        );
        if late {
            assert_eq!(server.state.lock().await.deleted, 0);
            assert!(server.state.lock().await.session.is_none());
            server.release.notify_one();
            wait_state(&server, |state| state.session.is_some()).await?;
            server.state.lock().await.fault = Fault::None;
            api.cleanup_report_session(&result.session, &request)
                .await?;
        }
        assert_eq!(server.state.lock().await.deleted, 1);
    }
    Ok(())
}

#[tokio::test]
async fn scope_changes_foreign_inputs_and_new_descendants_are_preserved() -> TestResult {
    let fixture = Fixture::new()?;
    for fault in [
        Fault::ForeignUser,
        Fault::Descendant,
        Fault::ForeignTitle,
        Fault::WrongMetadata,
        Fault::UnsafeSession,
        Fault::RetitleDuringCleanup,
        Fault::LateDescendant,
    ] {
        let server = Server::new(fault).await?;
        let result = invoke(&server, &fixture).await?;
        assert!(matches!(result.cleanup, OpenCodeCleanup::Pending { .. }));
        assert_eq!(server.state.lock().await.deleted, 0);
        assert!(server.state.lock().await.session.is_some());
    }
    // Identical action/run IDs do not authorize deletion of an older model scope.
    let server = Server::new(Fault::None).await?;
    let api = adapter(&server, None, Duration::from_secs(3))?;
    api.generate(&fixture.request, &server.sink(&fixture.request, false))
        .await?;
    let changed = fixture.directory.agent_request(
        &fixture.prompt,
        Some(AgentModel::new("nvidia".into(), "changed-model".into())?),
    )?;
    let result = api
        .generate_with_cleanup(
            Arc::new(changed.clone()),
            Arc::new(server.sink(&changed, false)),
        )
        .await?;
    assert!(matches!(
        result.generation,
        Err(AgentError::SessionMismatch)
    ));
    assert!(matches!(
        result.cleanup,
        OpenCodeCleanup::Pending {
            error: AgentError::SessionMismatch,
            ..
        }
    ));
    assert_eq!(server.state.lock().await.deleted, 0);
    Ok(())
}
