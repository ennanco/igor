use std::{collections::BTreeSet, error::Error, future::pending, sync::Arc, time::Duration};

use igor_core::{
    ActionId, AgentBackend, AgentError, AgentFuture, AgentModel, AgentOutput, AgentProcessExit,
    AgentRequest, AgentSession, AgentSessionRecorder, CodingAgentAdapter, ReportId,
};
use tokio::sync::{Mutex, Notify};

type TestResult = Result<(), Box<dyn Error>>;

#[tokio::test]
async fn capture_rejects_unverified_requests_before_invoking_the_adapter() -> TestResult {
    let request = request()?;
    let sessions = Sessions::new(request.clone(), AgentBackend::Opencode);
    let fake = FakeAgent::new(AgentBackend::Opencode, Behavior::Success);
    assert!(matches!(
        igor_core::capture_agent_report(&fake, &request, &sessions).await,
        Err(AgentError::InvalidRequest {
            field: "verified report input"
        })
    ));
    assert!(fake.calls.lock().await.is_empty());
    assert!(sessions.recorded.lock().await.is_empty());
    Ok(())
}

fn request() -> Result<AgentRequest, AgentError> {
    AgentRequest::new(
        ActionId::new(),
        ReportId::new(),
        "/private/report-context".into(),
        "Analyze only the supplied generation. private-prompt-marker".into(),
        Some(AgentModel::new(
            "requested-provider".into(),
            "requested-model".into(),
        )?),
    )
}

#[derive(Clone)]
struct Sessions {
    request: AgentRequest,
    backend: AgentBackend,
    reject: bool,
    recorded: Arc<Mutex<Vec<AgentSession>>>,
}

impl Sessions {
    fn new(request: AgentRequest, backend: AgentBackend) -> Self {
        Self {
            request,
            backend,
            reject: false,
            recorded: Arc::default(),
        }
    }
}

impl AgentSessionRecorder for Sessions {
    fn record<'a>(&'a self, session: &'a AgentSession) -> AgentFuture<'a, ()> {
        Box::pin(async move {
            session.validate_for(self.backend, &self.request)?;
            if self.reject {
                return Err(AgentError::SessionRecording);
            }
            let mut recorded = self.recorded.lock().await;
            if !recorded.contains(session) {
                recorded.push(session.clone());
            }
            Ok(())
        })
    }
}

enum Behavior {
    Success,
    Fail(AgentProcessExit),
    Wait,
}

struct FakeAgent {
    backend: AgentBackend,
    behavior: Behavior,
    prompted: Notify,
    calls: Mutex<Vec<&'static str>>,
    cleaned: Mutex<BTreeSet<String>>,
}

impl FakeAgent {
    fn new(backend: AgentBackend, behavior: Behavior) -> Self {
        Self {
            backend,
            behavior,
            prompted: Notify::new(),
            calls: Mutex::new(Vec::new()),
            cleaned: Mutex::new(BTreeSet::new()),
        }
    }
}

impl CodingAgentAdapter for FakeAgent {
    fn backend(&self) -> AgentBackend {
        self.backend
    }

    fn generate<'a>(
        &'a self,
        request: &'a AgentRequest,
        sessions: &'a dyn AgentSessionRecorder,
    ) -> AgentFuture<'a, AgentOutput> {
        Box::pin(async move {
            if self.backend == AgentBackend::Opencode {
                let session = AgentSession::new(
                    self.backend,
                    request.action_id(),
                    request.report_run_id(),
                    "ses_test".into(),
                )?;
                sessions.record(&session).await?;
                // JSON streaming can report the same ID more than once.
                sessions.record(&session).await?;
                self.calls.lock().await.push("recorded");
            }
            self.calls.lock().await.push("prompted");
            self.prompted.notify_one();
            match self.behavior {
                Behavior::Success => Ok(AgentOutput {
                    markdown: "# Analysis\n\nprivate-output-marker\n".into(),
                    // A requested model is not evidence of the model actually used.
                    model: None,
                    agent_version: None,
                }),
                Behavior::Fail(status) => Err(AgentError::ProcessFailed { status }),
                Behavior::Wait => pending().await,
            }
        })
    }

    fn cleanup_session<'a>(&'a self, session: &'a AgentSession) -> AgentFuture<'a, ()> {
        Box::pin(async move {
            if session.backend() != self.backend {
                return Err(AgentError::SessionMismatch);
            }
            self.cleaned
                .lock()
                .await
                .insert(session.external_id().into());
            Ok(())
        })
    }
}

#[tokio::test]
async fn dyn_adapter_records_session_before_output_and_cleanup_is_independent() -> TestResult {
    let request = request()?;
    let sessions = Sessions::new(request.clone(), AgentBackend::Opencode);
    let fake = Arc::new(FakeAgent::new(AgentBackend::Opencode, Behavior::Success));
    let adapter: Arc<dyn CodingAgentAdapter> = fake.clone();
    let recorder: &dyn AgentSessionRecorder = &sessions;
    let output = adapter.generate(&request, recorder).await?;
    assert_eq!(adapter.backend(), AgentBackend::Opencode);
    assert!(output.markdown.starts_with("# Analysis"));
    assert_eq!(output.model, None);
    assert_eq!(output.agent_version, None);
    assert!(!format!("{output:?}").contains("private-output-marker"));
    assert_eq!(*fake.calls.lock().await, ["recorded", "prompted"]);
    let recorded = sessions.recorded.lock().await.clone();
    assert_eq!(recorded.len(), 1);
    let session = recorded.first().ok_or("missing session")?;
    drop(request);
    adapter.cleanup_session(session).await?;
    adapter.cleanup_session(session).await?;
    assert_eq!(fake.cleaned.lock().await.len(), 1);
    Ok(())
}

#[tokio::test]
async fn failure_keeps_cleanup_handle_and_structured_exit_status() -> TestResult {
    for expected in [AgentProcessExit::Code(7), AgentProcessExit::Signal(9)] {
        let request = request()?;
        let sessions = Sessions::new(request.clone(), AgentBackend::Opencode);
        let adapter = FakeAgent::new(AgentBackend::Opencode, Behavior::Fail(expected));
        assert!(matches!(
            adapter.generate(&request, &sessions).await,
            Err(AgentError::ProcessFailed { status }) if status == expected
        ));
        let recorded = sessions.recorded.lock().await.clone();
        let session = recorded.first().ok_or("failure lost the session")?;
        adapter.cleanup_session(session).await?;
        assert_eq!(adapter.cleaned.lock().await.len(), 1);
    }
    Ok(())
}

#[tokio::test]
async fn session_handle_survives_aborted_send_future() -> TestResult {
    let request = request()?;
    let sessions = Sessions::new(request.clone(), AgentBackend::Opencode);
    let fake = Arc::new(FakeAgent::new(AgentBackend::Opencode, Behavior::Wait));
    let adapter: Arc<dyn CodingAgentAdapter> = fake.clone();
    let task_adapter = Arc::clone(&adapter);
    let task_sessions = sessions.clone();
    let task = tokio::spawn(async move { task_adapter.generate(&request, &task_sessions).await });
    tokio::time::timeout(Duration::from_secs(5), fake.prompted.notified()).await?;
    task.abort();
    assert!(task.await.is_err_and(|error| error.is_cancelled()));
    let recorded = sessions.recorded.lock().await.clone();
    let session = recorded.first().ok_or("cancellation lost the session")?;
    adapter.cleanup_session(session).await?;
    assert_eq!(fake.cleaned.lock().await.len(), 1);
    Ok(())
}

#[tokio::test]
async fn recording_failure_stops_before_prompting() -> TestResult {
    let request = request()?;
    let mut sessions = Sessions::new(request.clone(), AgentBackend::Opencode);
    sessions.reject = true;
    let adapter = FakeAgent::new(AgentBackend::Opencode, Behavior::Success);
    assert!(matches!(
        adapter.generate(&request, &sessions).await,
        Err(AgentError::SessionRecording)
    ));
    assert!(adapter.calls.lock().await.is_empty());
    assert!(sessions.recorded.lock().await.is_empty());
    Ok(())
}

#[tokio::test]
async fn stateless_adapter_does_not_invent_a_saved_session() -> TestResult {
    let request = request()?;
    let mut sessions = Sessions::new(request.clone(), AgentBackend::Pi);
    // A stateless call must not depend on the session recorder being available.
    sessions.reject = true;
    let adapter: Box<dyn CodingAgentAdapter> =
        Box::new(FakeAgent::new(AgentBackend::Pi, Behavior::Success));
    assert!(adapter.generate(&request, &sessions).await.is_ok());
    assert!(sessions.recorded.lock().await.is_empty());
    assert!(
        AgentSession::new(
            AgentBackend::Pi,
            request.action_id(),
            request.report_run_id(),
            "invented".into()
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn request_identity_validation_and_debug_do_not_expose_payloads() -> TestResult {
    let request = request()?;
    assert!(!format!("{request:?}").contains("private-prompt-marker"));
    assert!(request.prompt().contains("private-prompt-marker"));
    assert_eq!(
        request.context_directory(),
        std::path::Path::new("/private/report-context")
    );
    assert_eq!(
        request.model().map(AgentModel::provider),
        Some("requested-provider")
    );
    assert_eq!(
        request.model().map(AgentModel::model),
        Some("requested-model")
    );
    assert_eq!(request.session_title(), request.clone().session_title());
    assert_eq!(
        request.session_title(),
        format!("igor:generate_report:{}", request.report_run_id())
    );
    assert!(
        AgentRequest::new(
            request.action_id(),
            request.report_run_id(),
            "relative".into(),
            "prompt".into(),
            None
        )
        .is_err()
    );
    for prompt in ["", " \n", "embedded\0nul"] {
        assert!(
            AgentRequest::new(
                request.action_id(),
                request.report_run_id(),
                "/private/context".into(),
                prompt.into(),
                None
            )
            .is_err()
        );
    }
    assert!(AgentModel::new("".into(), "model".into()).is_err());
    assert!(AgentModel::new("provider".into(), "bad\nmodel".into()).is_err());
    Ok(())
}

#[tokio::test]
async fn recorder_rejects_other_run_action_and_backend_handles() -> TestResult {
    let request = request()?;
    let sessions = Sessions::new(request.clone(), AgentBackend::Opencode);
    for (action_id, report_id) in [
        (ActionId::new(), request.report_run_id()),
        (request.action_id(), ReportId::new()),
    ] {
        let session = AgentSession::new(
            AgentBackend::Opencode,
            action_id,
            report_id,
            "ses_other".into(),
        )?;
        assert!(matches!(
            sessions.record(&session).await,
            Err(AgentError::SessionMismatch)
        ));
    }
    let valid = AgentSession::new(
        AgentBackend::Opencode,
        request.action_id(),
        request.report_run_id(),
        "ses_valid".into(),
    )?;
    assert_eq!(valid.action_id(), request.action_id());
    assert_eq!(valid.report_run_id(), request.report_run_id());
    let wrong_backend = FakeAgent::new(AgentBackend::Pi, Behavior::Success);
    assert!(matches!(
        wrong_backend.cleanup_session(&valid).await,
        Err(AgentError::SessionMismatch)
    ));
    for external_id in ["", " \n", "bad\nidentifier"] {
        assert!(
            AgentSession::new(
                AgentBackend::Opencode,
                request.action_id(),
                request.report_run_id(),
                external_id.into()
            )
            .is_err()
        );
    }
    assert!(sessions.recorded.lock().await.is_empty());
    Ok(())
}
