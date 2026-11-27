use std::{error::Error, fs, path::PathBuf, process::Command, sync::Arc, time::Duration};

use igor_core::{
    ActionId, AgentContextDirectory, AgentError, AgentFuture, AgentModel, AgentRequest,
    AgentSession, AgentSessionRecorder, CodingAgentAdapter, Project, ProjectId, ReportConfig,
    ReportContext, ReportId, ReportPrompt, initialize_project, load_report_prompt,
    stage_agent_report_context,
};
use igor_daemon::{OpenCodeApiAdapter, OpenCodeApiConfig};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Mutex, Notify},
    task::JoinHandle,
};

type TestResult = Result<(), Box<dyn Error>>;
const LOCATION: &str = "/server/report-only";

#[path = "opencode/cli.rs"]
mod cli;
#[path = "opencode/lifecycle.rs"]
mod lifecycle;
#[path = "opencode/persistence.rs"]
mod persistence;
fn deny() -> Value {
    json!([{"action":"*","resource":"*","effect":"deny"}])
}
fn effective_deny() -> Value {
    json!([{"action":"*","resource":"*","effect":"allow"},
        {"action":"read","resource":"*.env","effect":"ask"},
        {"action":"read","resource":"*.env.*","effect":"ask"},
        {"action":"read","resource":"*.env.example","effect":"allow"},
        {"action":"*","resource":"*","effect":"deny"},
        {"action":"browser","resource":"*","effect":"deny"},
        {"action":"skill","resource":"browser","effect":"deny"}])
}

struct Fixture {
    _temporary: TempDir,
    directory: AgentContextDirectory,
    prompt: ReportPrompt,
    request: AgentRequest,
}
impl Fixture {
    fn new() -> Result<Self, Box<dyn Error>> {
        let temporary = TempDir::new()?;
        let root = temporary.path().join("project");
        initialize_project(&root, false)?;
        for args in [
            vec!["init", "-q", "--template="],
            vec!["add", ".igor"],
            vec!["commit", "-qm", "prompt"],
        ] {
            let mut git = Command::new("git");
            git.env_clear();
            if let Some(path) = std::env::var_os("PATH") {
                git.env("PATH", path);
            }
            let status = git
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .arg("-C")
                .arg(&root)
                .args([
                    "-c",
                    "user.name=Igor API Test",
                    "-c",
                    "user.email=igor@example.invalid",
                    "-c",
                    "commit.gpgSign=false",
                ])
                .args(args)
                .status()?;
            if !status.success() {
                return Err("Git fixture failed".into());
            }
        }
        let project = Project {
            id: ProjectId::new(),
            name: "fixture".into(),
            root: root.clone(),
            config_path: root.join(".igor/project.toml"),
        };
        let prompt = load_report_prompt(&project, &ReportConfig::default())?;
        let context: ReportContext = serde_json::from_value(json!({"schema_version":1,
            "family":{"id":"00000000-0000-0000-0000-000000000001","project_id":project.id,"name":"LOCAL_RAW_SECRET"},
            "generation":{"identity":{"id":"00000000-0000-0000-0000-000000000002","number":1,"source_revision":"revision","protocol_digest":"protocol"},"status":"incomplete","counts":{}},
            "required_seeds":[7],"members":[],"history":[],"repairs":[],"tools":{"igor_context_builder":"0.1.0","extractor":null,"prompt":null,"provider":null,"model":null},"ready":false,"primary_metrics":null}))?;
        let base = temporary.path().join("contexts");
        fs::create_dir(&base)?;
        let directory = stage_agent_report_context(
            &base,
            ActionId::new(),
            ReportId::new(),
            &context,
            &prompt,
            None,
        )?;
        let request = directory.agent_request(
            &prompt,
            Some(AgentModel::new("nvidia".into(), "requested-id".into())?),
        )?;
        Ok(Self {
            _temporary: temporary,
            directory,
            prompt,
            request,
        })
    }
}

#[derive(Clone, Copy, Default)]
enum Fault {
    #[default]
    None,
    UnsafeAgent,
    ForeignTitle,
    WrongLocation,
    WrongModel,
    WrongMetadata,
    UnsafeSession,
    WrongAck,
    AckAttachments,
    WaitStatus,
    NoOutcome,
    FailedOutcome,
    Aborted,
    FailedReply,
    PartialReply,
    ToolReply,
    ForeignUser,
    CursorCycle,
    Paginated,
    Reordered,
    Http401,
    Redirect,
    Oversized,
    Malformed,
    Descendant,
    DelayWait,
    DelayFirstHistory,
    DelayCreate,
    LateCreate,
    DelayCleanupGet,
    RetitleDuringCleanup,
    LateDescendant,
}
#[derive(Clone)]
struct Call {
    method: String,
    path: String,
    query: Vec<(String, String)>,
    body: Value,
    authorization: Option<String>,
}
#[derive(Default)]
struct State {
    calls: Vec<Call>,
    session: Option<Value>,
    prompt: Option<Value>,
    recorded: bool,
    deleted: usize,
    fault: Fault,
    fail_delete: bool,
    history_reads: usize,
    cleanup_delayed: bool,
    journal_database: Option<igor_core::Database>,
}
struct Server {
    url: String,
    state: Arc<Mutex<State>>,
    task: JoinHandle<()>,
    release: Arc<Notify>,
}
impl Server {
    async fn new(fault: Fault) -> Result<Self, Box<dyn Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}/", listener.local_addr()?);
        let state = Arc::new(Mutex::new(State {
            fault,
            ..State::default()
        }));
        let shared = state.clone();
        let release = Arc::new(Notify::new());
        let signal = release.clone();
        let task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let state = shared.clone();
                let release = signal.clone();
                tokio::spawn(async move {
                    let _ = serve(socket, state, release).await;
                });
            }
        });
        Ok(Self {
            url,
            state,
            task,
            release,
        })
    }
    fn adapter(&self) -> Result<OpenCodeApiAdapter, AgentError> {
        OpenCodeApiAdapter::new(OpenCodeApiConfig {
            server_url: self.url.clone(),
            report_directory: LOCATION.into(),
            password: Some("EXAMPLE_ONLY".into()),
            ..OpenCodeApiConfig::default()
        })
    }
    fn sink(&self, request: &AgentRequest, reject: bool) -> Sink {
        Sink {
            request: request.clone(),
            state: self.state.clone(),
            recorded: Arc::default(),
            reject,
        }
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        self.release.notify_waiters();
        self.task.abort();
    }
}

#[tokio::test]
async fn captured_api_output_keeps_destination_private_and_cleanup_explicit() -> TestResult {
    for fault in [Fault::None, Fault::FailedReply] {
        let fixture = Fixture::new()?;
        let destination = fixture
            ._temporary
            .path()
            .join("manuscript-owned-by-user.md");
        let prior = b"# Handwritten\n\xffpreserve these exact bytes\n";
        fs::write(&destination, prior)?;
        let server = Server::new(fault).await?;
        let api = server.adapter()?;
        let sink = server.sink(&fixture.request, false);
        let captured = igor_core::capture_agent_report(&api, &fixture.request, &sink).await;
        if matches!(fault, Fault::None) {
            let captured = captured?;
            assert!(!captured.markdown().is_empty());
            assert_eq!(captured.backend(), igor_core::AgentBackend::Opencode);
            captured.validate_request(&fixture.request)?;
        } else {
            assert!(captured.is_err());
        }
        let session = sink
            .recorded
            .lock()
            .await
            .first()
            .cloned()
            .ok_or("session not retained")?;
        {
            let state = server.state.lock().await;
            assert_eq!(state.deleted, 0);
            for call in &state.calls {
                assert!(
                    !call
                        .body
                        .to_string()
                        .contains(destination.to_str().ok_or("destination")?)
                );
                assert!(
                    !format!("{} {:?}", call.path, call.query)
                        .contains(destination.to_str().ok_or("destination")?)
                );
            }
        }
        assert_eq!(fs::read(&destination)?, prior);
        api.cleanup_session(&session).await?;
        assert_eq!(server.state.lock().await.deleted, 1);
        assert_eq!(fs::read(&destination)?, prior);
        fixture.directory.verify()?;
    }
    Ok(())
}
#[derive(Clone)]
struct Sink {
    request: AgentRequest,
    state: Arc<Mutex<State>>,
    recorded: Arc<Mutex<Vec<AgentSession>>>,
    reject: bool,
}
impl AgentSessionRecorder for Sink {
    fn record<'a>(&'a self, session: &'a AgentSession) -> AgentFuture<'a, ()> {
        Box::pin(async move {
            session.validate_for(igor_core::AgentBackend::Opencode, &self.request)?;
            if self.reject {
                return Err(AgentError::SessionRecording);
            }
            self.state.lock().await.recorded = true;
            let mut records = self.recorded.lock().await;
            if !records.contains(session) {
                records.push(session.clone());
            }
            Ok(())
        })
    }
}

async fn read_call(socket: &mut TcpStream) -> std::io::Result<Call> {
    let mut bytes = Vec::new();
    let mut buffer = [0_u8; 4096];
    let header = loop {
        if let Some(index) = bytes.windows(4).position(|value| value == b"\r\n\r\n") {
            break index;
        }
        let n = socket.read(&mut buffer).await?;
        if n == 0 {
            return Err(std::io::Error::other("closed request"));
        }
        bytes.extend_from_slice(&buffer[..n]);
        if bytes.len() > 64 * 1024 {
            return Err(std::io::Error::other("header too large"));
        }
    };
    let text = String::from_utf8_lossy(&bytes[..header]);
    let mut lines = text.lines();
    let mut first = lines
        .next()
        .ok_or_else(|| std::io::Error::other("request line"))?
        .split_whitespace();
    let method = first.next().unwrap_or("").to_owned();
    let target = first.next().unwrap_or("").to_owned();
    let mut length = 0;
    let mut authorization = None;
    for line in lines {
        if let Some((key, value)) = line.split_once(':') {
            if key.eq_ignore_ascii_case("content-length") {
                length = value.trim().parse().map_err(std::io::Error::other)?;
            }
            if key.eq_ignore_ascii_case("authorization") {
                authorization = Some(value.trim().into());
            }
        }
    }
    if length > 70 * 1024 * 1024 {
        return Err(std::io::Error::other("request too large"));
    }
    let end = header + 4 + length;
    while bytes.len() < end {
        let n = socket.read(&mut buffer).await?;
        if n == 0 {
            return Err(std::io::Error::other("short request"));
        }
        bytes.extend_from_slice(&buffer[..n]);
    }
    let body = if length == 0 {
        Value::Null
    } else {
        serde_json::from_slice(&bytes[header + 4..end]).map_err(std::io::Error::other)?
    };
    let url =
        reqwest::Url::parse(&format!("http://mock{target}")).map_err(std::io::Error::other)?;
    Ok(Call {
        method,
        path: url.path().into(),
        query: url
            .query_pairs()
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect(),
        body,
        authorization,
    })
}
fn assistant(id: &str) -> Value {
    json!({"id":id,"type":"assistant","agent":"igor-report","model":{"providerID":"nvidia","id":"observed-id"},
    "time":{"created":1,"completed":2},"finish":"stop","content":[{"type":"reasoning","text":"PRIVATE_REASONING"},{"type":"text","text":"# Report\n\nOnly supplied results.\n"}]})
}

async fn serve(
    mut socket: TcpStream,
    state: Arc<Mutex<State>>,
    release: Arc<Notify>,
) -> std::io::Result<()> {
    let call = read_call(&mut socket).await?;
    let mut shared = state.lock().await;
    let fault = shared.fault;
    shared.calls.push(call.clone());
    if let Some(database) = shared.journal_database.clone() {
        let row:Option<(String,i64,i64,Option<String>)>=sqlx::query_as("SELECT phase,creation_started,creation_confirmed,lease_purpose FROM agent_sessions WHERE scope_json IS NOT NULL LIMIT 1")
            .fetch_optional(database.pool()).await.map_err(std::io::Error::other)?;
        let (phase, started, confirmed, purpose) =
            row.ok_or_else(|| std::io::Error::other("HTTP before committed intent"))?;
        if call.method == "POST" && call.path == "/api/session" {
            assert_eq!(phase, "invoking");
            assert_eq!(started, 1);
        }
        if call.path.ends_with("/prompt") {
            assert_eq!(phase, "observed");
            assert_eq!(confirmed, 1);
            shared.recorded = true;
        }
        if call.method == "DELETE" {
            assert_eq!(phase, "retiring");
            assert_eq!(purpose.as_deref(), Some("cleanup"));
            let outcome: Option<String> = sqlx::query_scalar("SELECT o.outcome FROM agent_report_outcomes o JOIN agent_sessions s ON s.report_run_id=o.report_run_id WHERE s.output_journal_required=1")
                .fetch_optional(database.pool()).await.map_err(std::io::Error::other)?;
            assert!(
                outcome.is_some(),
                "DELETE before committed generation outcome"
            );
        }
    }
    let mut status = 200;
    let mut extra = "";
    let mut no_length = false;
    let mut delay = false;
    let mut late_create = None;
    let mut raw = None;
    let body = match (call.method.as_str(), call.path.as_str()) {
        ("GET", "/api/info") => match fault {
            Fault::Http401 => {
                status = 401;
                json!({"message":"EXAMPLE_DIAGNOSTIC_DO_NOT_ECHO"})
            }
            Fault::Redirect => {
                status = 302;
                extra = "Location: http://127.0.0.1:1/exfiltrate\r\n";
                json!({})
            }
            Fault::Oversized => {
                no_length = true;
                raw = Some(vec![b'x'; 1024 * 1024 + 1]);
                Value::Null
            }
            Fault::Malformed => {
                raw = Some(b"not json EXAMPLE_DIAGNOSTIC_DO_NOT_ECHO".to_vec());
                Value::Null
            }
            _ => json!({"version":"1.19.5","pid":1,"urls":[],"paths":{"tmp":"/tmp"}}),
        },
        ("GET", "/api/agent/igor-report") => {
            json!({"location":{"directory":LOCATION},"data":{"id":"igor-report","mode":"primary",
            "permissions":if matches!(fault,Fault::UnsafeAgent){json!([{"action":"*","resource":"*","effect":"deny"},{"action":"read","resource":"*","effect":"allow"},{"action":"browser","resource":"*","effect":"deny"}])}else{effective_deny()}}})
        }
        ("POST", "/api/session") => {
            if shared.session.is_none() {
                let mut info = call.body.clone();
                info["permissions"] = effective_deny();
                match fault {
                    Fault::ForeignTitle => info["title"] = json!("Human conversation"),
                    Fault::WrongLocation => info["location"]["directory"] = json!("/real/project"),
                    Fault::WrongModel => info["model"]["id"] = json!("wrong-model"),
                    Fault::UnsafeSession => info["permissions"]
                        .as_array_mut()
                        .ok_or_else(|| std::io::Error::other("permissions"))?
                        .push(json!({"action":"read","resource":"*","effect":"allow"})),
                    Fault::WrongMetadata => {
                        info["metadata"]["igor"]["action_id"] =
                            json!("00000000-0000-0000-0000-000000000099")
                    }
                    _ => {}
                }
                if matches!(fault, Fault::LateCreate) {
                    late_create = Some(info);
                } else {
                    shared.session = Some(info);
                }
            }
            delay = matches!(fault, Fault::DelayCreate | Fault::LateCreate);
            json!({"data":late_create.as_ref().or(shared.session.as_ref())})
        }
        ("GET", "/api/session") => {
            json!({"data":if matches!(fault,Fault::Descendant) || (matches!(fault,Fault::LateDescendant) && shared.history_reads >= 2){vec![json!({"id":"ses_child"})]}else{vec![]},"cursor":{"next":null}})
        }
        ("POST", path) if path.ends_with("/prompt") => {
            if !shared.recorded {
                status = 500;
                json!({"message":"prompt before recording"})
            } else {
                shared.prompt = Some(call.body.clone());
                let sid = shared
                    .session
                    .as_ref()
                    .and_then(|info| info["id"].as_str())
                    .unwrap_or("");
                json!({"data":{"type":"user","sessionID":sid,"id":if matches!(fault,Fault::WrongAck){"msg_wrong"}else{call.body["id"].as_str().unwrap_or("")},"payload":{"text":call.body["text"],"files":if matches!(fault,Fault::AckAttachments){vec![json!({"path":"foreign-file"})]}else{vec![]}}}})
            }
        }
        ("POST", path) if path.ends_with("/wait") => {
            if let Some(info) = shared.session.as_mut() {
                info["outcome"] = match fault {
                    Fault::NoOutcome => Value::Null,
                    Fault::FailedOutcome => json!("failed"),
                    Fault::Aborted => json!("interrupted"),
                    _ => json!("succeeded"),
                };
            }
            if matches!(fault, Fault::WaitStatus) {
                json!({"data":"not idle"})
            } else {
                status = 204;
                delay = matches!(fault, Fault::DelayWait);
                Value::Null
            }
        }
        ("GET", path) if path.ends_with("/message") => {
            shared.history_reads += 1;
            delay = matches!(fault, Fault::DelayFirstHistory) && shared.history_reads == 1;
            let Some(prompt) = shared.prompt.as_ref() else {
                drop(shared);
                let bytes = b"{\"data\":[],\"cursor\":{\"next\":null}}";
                socket
                    .write_all(
                        format!(
                            "HTTP/1.1 200 Test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            bytes.len()
                        )
                        .as_bytes(),
                    )
                    .await?;
                socket.write_all(bytes).await?;
                return Ok(());
            };
            let user =
                json!({"type":"user","id":prompt["id"],"text":prompt["text"],"time":{"created":0}});
            if matches!(fault, Fault::RetitleDuringCleanup)
                && shared.history_reads >= 2
                && let Some(info) = shared.session.as_mut()
            {
                info["title"] = json!("Human retitled during cleanup");
            }
            let mut reply = assistant("msg_reply");
            match fault {
                Fault::FailedReply => {
                    reply["finish"] = json!("error");
                    reply["error"] = json!({"message":"EXAMPLE_DIAGNOSTIC_DO_NOT_ECHO"});
                }
                Fault::PartialReply => {
                    reply["time"]
                        .as_object_mut()
                        .ok_or_else(|| std::io::Error::other("time"))?
                        .remove("completed");
                }
                Fault::ToolReply => {
                    reply["content"] = json!([{"type":"tool","name":"bash","executed":false}])
                }
                _ => {}
            }
            let subsequent = call.query.iter().any(|(key, _)| key == "cursor");
            match fault {
                Fault::Paginated => {
                    if subsequent {
                        json!({"data":[reply],"cursor":{"next":null}})
                    } else {
                        json!({"data":[user],"cursor":{"next":"next-page"}})
                    }
                }
                Fault::CursorCycle => {
                    if subsequent {
                        json!({"data":[],"cursor":{"next":"cycle"}})
                    } else {
                        json!({"data":[user],"cursor":{"next":"cycle"}})
                    }
                }
                Fault::ForeignUser => {
                    json!({"data":[user,{"type":"user","id":"msg_human","text":"another request"},reply],"cursor":{"next":null}})
                }
                Fault::Reordered => json!({"data":[reply,user],"cursor":{"next":null}}),
                Fault::FailedReply | Fault::PartialReply => {
                    json!({"data":[user,assistant("msg_earlier_success"),reply],"cursor":{"next":null}})
                }
                _ => json!({"data":[user,reply],"cursor":{"next":null}}),
            }
        }
        ("GET", _) => {
            if matches!(fault, Fault::DelayCleanupGet)
                && shared.history_reads > 0
                && !shared.cleanup_delayed
            {
                shared.cleanup_delayed = true;
                delay = true;
            }
            match &shared.session {
                Some(info) => json!({"data":info}),
                None => {
                    status = 404;
                    Value::Null
                }
            }
        }
        ("DELETE", _) => {
            if shared.fail_delete {
                status = 503;
                json!({"message":"EXAMPLE_DELETE_FAILURE"})
            } else {
                if shared.session.take().is_some() {
                    shared.deleted += 1;
                    status = 204;
                } else {
                    status = 404;
                }
                release.notify_waiters();
                Value::Null
            }
        }
        _ => {
            status = 404;
            Value::Null
        }
    };
    drop(shared);
    if delay {
        release.notified().await;
    }
    if let Some(info) = late_create {
        state.lock().await.session = Some(info);
    }
    let bytes = raw.unwrap_or_else(|| {
        if status == 204 {
            Vec::new()
        } else {
            body.to_string().into_bytes()
        }
    });
    let length = if no_length {
        String::new()
    } else {
        format!("Content-Length: {}\r\n", bytes.len())
    };
    socket.write_all(format!("HTTP/1.1 {status} Test\r\n{length}{extra}Content-Type: application/json\r\nConnection: close\r\n\r\n").as_bytes()).await?;
    socket.write_all(&bytes).await?;
    Ok(())
}

#[tokio::test]
async fn creates_records_prompts_waits_and_reads_only_the_owned_report() -> TestResult {
    let fixture = Fixture::new()?;
    let server = Server::new(Fault::None).await?;
    let adapter = server.adapter()?;
    let sink = server.sink(&fixture.request, false);
    assert!(!format!("{adapter:?}").contains("EXAMPLE_ONLY"));
    let expected = adapter.expected_session(&fixture.request)?;
    let output = adapter.generate(&fixture.request, &sink).await?;
    assert_eq!(output.markdown, "# Report\n\nOnly supplied results.\n");
    assert_eq!(
        output.model.as_ref().map(AgentModel::model),
        Some("observed-id")
    );
    assert_eq!(output.agent_version, None);
    assert_eq!(*sink.recorded.lock().await, vec![expected.clone()]);
    let calls = server.state.lock().await.calls.clone();
    for call in &calls {
        assert_eq!(
            call.authorization.as_deref(),
            Some("Basic b3BlbmNvZGU6RVhBTVBMRV9PTkxZ")
        );
        assert!(!call.body.to_string().contains("LOCAL_RAW_SECRET"));
        assert!(!call.body.to_string().contains("EXAMPLE_ONLY"));
        assert!(
            !call
                .body
                .to_string()
                .contains(&fixture.directory.path().to_string_lossy().to_string())
        );
    }
    let create = calls
        .iter()
        .find(|call| call.method == "POST" && call.path == "/api/session")
        .ok_or("create")?;
    assert_eq!(create.body["title"], fixture.request.session_title());
    assert_eq!(create.body["permissions"], deny());
    assert_eq!(create.body["location"]["directory"], LOCATION);
    let prompt = calls
        .iter()
        .find(|call| call.path.ends_with("/prompt"))
        .ok_or("prompt")?;
    assert_eq!(prompt.body["files"], json!([]));
    assert_eq!(prompt.body["agents"], json!([]));
    assert_eq!(prompt.body["skills"], json!([]));
    assert!(
        prompt.body["text"]
            .as_str()
            .ok_or("text")?
            .contains(std::str::from_utf8(
                fixture.request.serialized_report_input().ok_or("input")?
            )?)
    );
    adapter.cleanup_session(&expected).await?;
    adapter.cleanup_session(&expected).await?;
    assert_eq!(server.state.lock().await.deleted, 1);
    fixture.directory.verify()?;
    Ok(())
}

#[tokio::test]
async fn idempotent_session_and_prompt_identity_do_not_reenqueue_or_accept_changed_model()
-> TestResult {
    let fixture = Fixture::new()?;
    let server = Server::new(Fault::None).await?;
    let adapter = server.adapter()?;
    let sink = server.sink(&fixture.request, false);
    adapter.generate(&fixture.request, &sink).await?;
    adapter.generate(&fixture.request, &sink).await?;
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
    assert_eq!(sink.recorded.lock().await.len(), 1);
    let changed = fixture.directory.agent_request(
        &fixture.prompt,
        Some(AgentModel::new("nvidia".into(), "different-id".into())?),
    )?;
    assert!(matches!(
        adapter
            .generate(&changed, &server.sink(&changed, false))
            .await,
        Err(AgentError::SessionMismatch)
    ));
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
async fn recording_failure_keeps_a_predictable_cleanup_target_without_prompting() -> TestResult {
    let fixture = Fixture::new()?;
    let server = Server::new(Fault::None).await?;
    let adapter = server.adapter()?;
    assert!(matches!(
        adapter
            .generate(&fixture.request, &server.sink(&fixture.request, true))
            .await,
        Err(AgentError::SessionRecording)
    ));
    assert!(
        !server
            .state
            .lock()
            .await
            .calls
            .iter()
            .any(|call| call.path.ends_with("/prompt"))
    );
    adapter
        .cleanup_session(&adapter.expected_session(&fixture.request)?)
        .await?;
    assert_eq!(server.state.lock().await.deleted, 1);
    Ok(())
}

#[tokio::test]
async fn rejects_unsafe_agents_or_foreign_session_scope_before_sending_data() -> TestResult {
    let fixture = Fixture::new()?;
    for fault in [
        Fault::UnsafeAgent,
        Fault::ForeignTitle,
        Fault::WrongLocation,
        Fault::WrongModel,
        Fault::WrongMetadata,
        Fault::UnsafeSession,
    ] {
        let server = Server::new(fault).await?;
        let adapter = server.adapter()?;
        assert!(
            adapter
                .generate(&fixture.request, &server.sink(&fixture.request, false))
                .await
                .is_err()
        );
        assert!(
            !server
                .state
                .lock()
                .await
                .calls
                .iter()
                .any(|call| call.path.ends_with("/prompt"))
        );
        if matches!(
            fault,
            Fault::ForeignTitle | Fault::WrongLocation | Fault::WrongMetadata
        ) {
            assert!(
                adapter
                    .cleanup_session(&adapter.expected_session(&fixture.request)?)
                    .await
                    .is_err()
            );
            assert_eq!(server.state.lock().await.deleted, 0);
        }
    }
    Ok(())
}

#[tokio::test]
async fn malformed_or_failed_replies_cannot_reuse_an_earlier_success() -> TestResult {
    let fixture = Fixture::new()?;
    for fault in [
        Fault::WrongAck,
        Fault::AckAttachments,
        Fault::WaitStatus,
        Fault::NoOutcome,
        Fault::FailedOutcome,
        Fault::Aborted,
        Fault::FailedReply,
        Fault::PartialReply,
        Fault::ToolReply,
        Fault::ForeignUser,
    ] {
        let server = Server::new(fault).await?;
        let adapter = server.adapter()?;
        let sink = server.sink(&fixture.request, false);
        let error = adapter
            .generate(&fixture.request, &sink)
            .await
            .err()
            .ok_or("invalid report accepted")?;
        assert!(!format!("{error:?} {error}").contains("EXAMPLE_DIAGNOSTIC"));
        assert_eq!(sink.recorded.lock().await.len(), 1);
        let cleanup = adapter
            .cleanup_session(&adapter.expected_session(&fixture.request)?)
            .await;
        if matches!(fault, Fault::ForeignUser) {
            assert!(cleanup.is_err());
            assert_eq!(server.state.lock().await.deleted, 0);
        } else {
            cleanup?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn bounded_pagination_reads_complete_history_and_rejects_cursor_cycles() -> TestResult {
    let fixture = Fixture::new()?;
    for fault in [Fault::Paginated, Fault::CursorCycle, Fault::Reordered] {
        let server = Server::new(fault).await?;
        let adapter = server.adapter()?;
        let result = adapter
            .generate(&fixture.request, &server.sink(&fixture.request, false))
            .await;
        if matches!(fault, Fault::Paginated | Fault::Reordered) {
            assert!(result.is_ok());
        } else {
            assert!(matches!(result, Err(AgentError::Protocol { .. })));
        }
        let calls = server.state.lock().await.calls.clone();
        let pages: Vec<_> = calls
            .iter()
            .filter(|call| call.path.ends_with("/message"))
            .collect();
        if matches!(fault, Fault::Reordered) {
            assert_eq!(pages.len(), 1);
        } else {
            assert_eq!(pages.len(), 2);
            assert!(!pages[1].query.iter().any(|(key, _)| key == "order"));
        }
    }
    Ok(())
}

#[tokio::test]
async fn http_errors_redirects_and_body_limits_do_not_echo_or_forward_diagnostics() -> TestResult {
    let fixture = Fixture::new()?;
    for fault in [
        Fault::Http401,
        Fault::Redirect,
        Fault::Oversized,
        Fault::Malformed,
    ] {
        let server = Server::new(fault).await?;
        let adapter = server.adapter()?;
        let error = adapter
            .generate(&fixture.request, &server.sink(&fixture.request, false))
            .await
            .err()
            .ok_or("bad response accepted")?;
        match fault {
            Fault::Http401 => assert!(matches!(error, AgentError::Http { status: 401 })),
            Fault::Redirect => assert!(matches!(error, AgentError::Http { status: 302 })),
            Fault::Oversized => assert!(matches!(error, AgentError::OutputLimitExceeded)),
            _ => assert!(matches!(error, AgentError::Protocol { .. })),
        }
        assert!(!format!("{error:?} {error}").contains("EXAMPLE_DIAGNOSTIC"));
        assert_eq!(server.state.lock().await.calls.len(), 1);
    }
    Ok(())
}

#[tokio::test]
async fn cancellation_and_deadline_retain_the_recorded_handle_for_independent_cleanup() -> TestResult
{
    let fixture = Fixture::new()?;
    for abort in [false, true] {
        let server = Server::new(Fault::DelayWait).await?;
        let config = OpenCodeApiConfig {
            server_url: server.url.clone(),
            report_directory: LOCATION.into(),
            generation_timeout: if abort {
                None
            } else {
                Some(Duration::from_secs(2))
            },
            ..OpenCodeApiConfig::default()
        };
        let adapter = Arc::new(OpenCodeApiAdapter::new(config)?);
        let sink = server.sink(&fixture.request, false);
        let task_sink = sink.clone();
        let request = fixture.request.clone();
        let api = adapter.clone();
        let task = tokio::spawn(async move { api.generate(&request, &task_sink).await });
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if server
                    .state
                    .lock()
                    .await
                    .calls
                    .iter()
                    .any(|call| call.path.ends_with("/wait"))
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;
        if abort {
            task.abort();
            assert!(task.await.is_err_and(|error| error.is_cancelled()));
        } else {
            assert!(matches!(task.await?, Err(AgentError::TimedOut)));
        }
        let sessions = sink.recorded.lock().await.clone();
        assert_eq!(sessions.len(), 1);
        adapter.cleanup_session(&sessions[0]).await?;
        assert_eq!(server.state.lock().await.deleted, 1);
    }
    Ok(())
}

#[tokio::test]
async fn cleanup_rejects_descendants_and_forged_ids_without_deleting_user_data() -> TestResult {
    let fixture = Fixture::new()?;
    let server = Server::new(Fault::Descendant).await?;
    let adapter = server.adapter()?;
    adapter
        .generate(&fixture.request, &server.sink(&fixture.request, false))
        .await?;
    let handle = adapter.expected_session(&fixture.request)?;
    assert!(adapter.cleanup_session(&handle).await.is_err());
    assert_eq!(server.state.lock().await.deleted, 0);
    let count = server.state.lock().await.calls.len();
    let forged = AgentSession::new(
        igor_core::AgentBackend::Opencode,
        fixture.request.action_id(),
        fixture.request.report_run_id(),
        "ses_interactive".into(),
    )?;
    assert!(matches!(
        adapter.cleanup_session(&forged).await,
        Err(AgentError::SessionMismatch)
    ));
    assert_eq!(server.state.lock().await.calls.len(), count);
    Ok(())
}

#[test]
fn validates_endpoints_and_redacts_configuration_before_any_http_effects() -> TestResult {
    let private_path = OpenCodeApiAdapter::new(OpenCodeApiConfig {
        server_url: "https://example.invalid/EXAMPLE_ONLY/".into(),
        ..OpenCodeApiConfig::default()
    })?;
    assert!(!format!("{private_path:?}").contains("EXAMPLE_ONLY"));
    for endpoint in [
        "http://example.invalid/",
        "https://user:EXAMPLE_ONLY@example.invalid/",
        "https://example.invalid/?token=EXAMPLE_ONLY",
        "https://example.invalid/#private",
    ] {
        let config = OpenCodeApiConfig {
            server_url: endpoint.into(),
            password: Some("EXAMPLE_ONLY".into()),
            ..OpenCodeApiConfig::default()
        };
        assert!(!format!("{config:?}").contains("EXAMPLE_ONLY"));
        assert!(matches!(
            OpenCodeApiAdapter::new(config),
            Err(AgentError::InvalidRequest { .. })
        ));
    }
    for id in ["..", "../session", "report?query", "report\nsecret"] {
        assert!(
            OpenCodeApiAdapter::new(OpenCodeApiConfig {
                report_agent: id.into(),
                ..OpenCodeApiConfig::default()
            })
            .is_err()
        );
    }
    assert!(
        OpenCodeApiAdapter::new(OpenCodeApiConfig {
            report_directory: PathBuf::from("relative"),
            ..OpenCodeApiConfig::default()
        })
        .is_err()
    );
    Ok(())
}
