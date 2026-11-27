use super::*;
use igor_daemon::{OpenCodeCliAdapter, OpenCodeCliConfig};
use std::{collections::BTreeMap, os::unix::fs::PermissionsExt};

#[derive(Default)]
struct Sessions {
    handles: std::sync::Mutex<Vec<AgentSession>>,
    reject: bool,
    seen: Notify,
}
impl AgentSessionRecorder for Sessions {
    fn record<'a>(&'a self, session: &'a AgentSession) -> AgentFuture<'a, ()> {
        Box::pin(async move {
            self.handles
                .lock()
                .map_err(|_| AgentError::SessionRecording)?
                .push(session.clone());
            self.seen.notify_one();
            if self.reject {
                Err(AgentError::SessionRecording)
            } else {
                Ok(())
            }
        })
    }
}
fn event(kind: &str, id: &str, extra: Value) -> Value {
    let mut part = json!({"id":id,"sessionID":"ses_cli123","messageID":"msg_cli123","type":kind.replace('_',"-")});
    if let (Some(part), Some(extra)) = (part.as_object_mut(), extra.as_object()) {
        part.extend(extra.clone());
    }
    json!({"type":kind,"timestamp":1,"sessionID":"ses_cli123","part":part})
}
fn events() -> Vec<Value> {
    vec![
        event("step_start", "prt_start", json!({})),
        event(
            "text",
            "prt_text",
            json!({"text":"# CLI report\n\nScore: 0.8\n","time":{"start":1,"end":2}}),
        ),
        event("step_finish", "prt_finish", json!({"reason":"stop"})),
    ]
}
fn emit(events: &[Value]) -> String {
    events
        .iter()
        .map(|e| {
            format!(
                "printf '%s\\n' '{}'\n",
                e.to_string().replace('\'', "'\"'\"'")
            )
        })
        .collect()
}
fn program(fixture: &Fixture, body: &str) -> Result<PathBuf, Box<dyn Error>> {
    let path = fixture._temporary.path().join("fake opencode");
    fs::write(
        &path,
        format!(
            "#!/bin/sh\nset -eu\n[ \"$1\" = --pure ]\nshift\nif [ \"$1\" = session ]; then\n  [ \"$2\" = delete ]\n  [ \"$3\" = ses_cli123 ]\n  if [ -f fail-delete ]; then exit 9; fi\n  printf deleted >> deleted\n  exit 0\nfi\nprintf '%s\\n' \"$$\" > pid\nprintf '%s\\0' \"$@\" > argv\nenv > environment\npwd > cwd\ncat > input\n{body}\n"
        ),
    )?;
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700))?;
    Ok(path)
}
fn adapter(
    fixture: &Fixture,
    body: &str,
    timeout: Option<Duration>,
) -> Result<OpenCodeCliAdapter, Box<dyn Error>> {
    fs::set_permissions(fixture._temporary.path(), fs::Permissions::from_mode(0o700))?;
    Ok(OpenCodeCliAdapter::new(
        program(fixture, body)?,
        OpenCodeCliConfig {
            timeout,
            runtime_directory: fixture._temporary.path().to_path_buf(),
            credentials: BTreeMap::from([("NVIDIA_API_KEY".into(), "EXAMPLE_ONLY_CLI".into())]),
            ..OpenCodeCliConfig::default()
        },
    )?)
}
fn runtime(fixture: &Fixture) -> Result<PathBuf, Box<dyn Error>> {
    fs::read_dir(fixture._temporary.path())?
        .filter_map(Result::ok)
        .map(|e| e.path())
        .find(|p| {
            p.file_name()
                .is_some_and(|n| n.to_string_lossy().starts_with("igor-opencode-cli-"))
        })
        .ok_or_else(|| "missing CLI runtime".into())
}
fn handle(sink: &Sessions) -> Result<AgentSession, Box<dyn Error>> {
    sink.handles
        .lock()
        .map_err(|_| "sink lock")?
        .first()
        .cloned()
        .ok_or_else(|| "no session observed".into())
}

#[tokio::test]
async fn captured_cli_output_never_receives_or_modifies_the_publication_destination() -> TestResult
{
    for success in [true, false] {
        let fixture = Fixture::new()?;
        let destination = fixture
            ._temporary
            .path()
            .join("manuscript-owned-by-user.md");
        let prior = b"# Handwritten\n\n\xffpreserve these exact bytes\n";
        fs::write(&destination, prior)?;
        let mut stream = events();
        let text = "# Unvalidated CLI\r\n\r\nexact \u{0} π\n```";
        stream[1]["part"]["text"] = json!(text);
        let body = format!("{}{}", emit(&stream), if success { "" } else { "exit 7" });
        let api = adapter(&fixture, &body, None)?;
        let sink = Sessions::default();
        let captured = igor_core::capture_agent_report(&api, &fixture.request, &sink).await;
        if success {
            let captured = captured?;
            assert_eq!(captured.markdown().as_bytes(), text.as_bytes());
            assert_eq!(captured.backend(), igor_core::AgentBackend::Opencode);
            assert_eq!(captured.report_run_id(), fixture.request.report_run_id());
            assert!(captured.observed_model().is_none());
            captured.validate_request(&fixture.request)?;
        } else {
            assert!(matches!(captured, Err(AgentError::ProcessFailed { .. })));
        }
        let root = runtime(&fixture)?;
        for file in ["argv", "environment", "input"] {
            let bytes = fs::read(root.join(file))?;
            assert!(
                !String::from_utf8_lossy(&bytes)
                    .contains(destination.to_str().ok_or("destination")?)
            );
        }
        assert_eq!(fs::read(&destination)?, prior);
        api.cleanup_session(&handle(&sink)?).await?;
        assert_eq!(fs::read(&destination)?, prior);
        fixture.directory.verify()?;
    }
    Ok(())
}

#[tokio::test]
async fn json_cli_isolated_input_intent_session_and_idempotent_cleanup() -> TestResult {
    let fixture = Fixture::new()?;
    let api = adapter(&fixture, &emit(&events()), None)?;
    let sink = Sessions::default();
    let output = api.generate(&fixture.request, &sink).await?;
    assert_eq!(output.markdown, "# CLI report\n\nScore: 0.8\n");
    assert!(output.model.is_none() && output.agent_version.is_none());
    let root = runtime(&fixture)?;
    assert_eq!(fs::metadata(&root)?.permissions().mode() & 0o777, 0o700);
    assert_eq!(
        fs::metadata(root.join("intent.jsonl"))?
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    assert_eq!(
        fs::read(root.join("input"))?,
        fixture.request.serialized_report_input().ok_or("input")?
    );
    let args = String::from_utf8(fs::read(root.join("argv"))?)?.replace('\0', " ");
    assert!(args.contains("run --format json --agent igor-report --title igor:generate_report:"));
    assert!(args.contains("--model nvidia/requested-id"));
    assert!(!args.contains("--session") && !args.contains("--attach") && !args.contains("--file"));
    let env = fs::read_to_string(root.join("environment"))?;
    for name in [
        "HOME=",
        "OPENCODE_DB=",
        "OPENCODE_TEST_MANAGED_CONFIG_DIR=",
        "OPENCODE_DISABLE_PROJECT_CONFIG=1",
        "NVIDIA_API_KEY=EXAMPLE_ONLY_CLI",
    ] {
        assert!(env.contains(name), "{name}");
    }
    assert!(
        !env.contains("NODE_OPTIONS=")
            && !env.contains("OPENCODE_SERVER_PASSWORD=")
            && !env.contains("GIT_CONFIG_GLOBAL=")
    );
    let journal = fs::read_to_string(root.join("intent.jsonl"))?;
    assert_eq!(journal.lines().count(), 2);
    assert!(!journal.contains("EXAMPLE_ONLY_CLI") && !journal.contains("# CLI report"));
    let session = handle(&sink)?;
    api.cleanup_session(&session).await?;
    api.cleanup_session(&session).await?;
    assert_eq!(fs::read_to_string(root.join("deleted"))?, "deleted");
    assert!(matches!(
        api.generate(&fixture.request, &sink).await,
        Err(AgentError::InvalidRequest { .. })
    ));
    drop(api);
    assert!(root.join("intent.jsonl").exists());
    fixture.directory.verify()?;
    Ok(())
}

#[tokio::test]
async fn session_is_recorded_while_process_is_live_and_survives_cancellation() -> TestResult {
    let fixture = Fixture::new()?;
    let api = adapter(
        &fixture,
        &format!("{}exec sleep 30", emit(&events()[..1])),
        None,
    )?;
    let sink = Sessions::default();
    let mut work = api.generate(&fixture.request, &sink);
    tokio::select! {
        _=sink.seen.notified()=>{},
        result=&mut work=>return Err(format!("early result: {result:?}").into()),
        _=tokio::time::sleep(Duration::from_secs(5))=>return Err("session was not streamed".into()),
    }
    let session = handle(&sink)?;
    assert!(api.cleanup_session(&session).await.is_err());
    drop(work);
    api.cleanup_session(&session).await?;
    assert!(runtime(&fixture)?.join("intent.jsonl").exists());
    Ok(())
}

#[tokio::test]
async fn timeout_recording_failure_and_process_error_keep_cleanup_handles() -> TestResult {
    for (body, timeout, reject) in [
        (
            format!("{}exec sleep 30", emit(&events()[..1])),
            Some(Duration::from_millis(150)),
            false,
        ),
        (format!("{}exec sleep 30", emit(&events()[..1])), None, true),
        (format!("{}exit 7", emit(&events())), None, false),
    ] {
        let fixture = Fixture::new()?;
        let api = adapter(&fixture, &body, timeout)?;
        let sink = Sessions {
            reject,
            ..Sessions::default()
        };
        let error = api
            .generate(&fixture.request, &sink)
            .await
            .err()
            .ok_or("accepted failed invocation")?;
        if reject {
            assert!(matches!(error, AgentError::SessionRecording));
        } else if timeout.is_some() {
            assert!(matches!(error, AgentError::TimedOut));
        } else {
            assert!(matches!(
                error,
                AgentError::ProcessFailed {
                    status: igor_core::AgentProcessExit::Code(7)
                }
            ));
        }
        api.cleanup_session(&handle(&sink)?).await?;
    }
    Ok(())
}

#[tokio::test]
async fn rejects_mixed_session_message_duplicate_tool_error_and_incomplete_streams() -> TestResult {
    let valid = events();
    let mut mixed = valid.clone();
    mixed[1]["sessionID"] = json!("ses_foreign");
    let mut wrong_message = valid.clone();
    wrong_message[1]["part"]["messageID"] = json!("msg_foreign");
    let mut truncated = valid.clone();
    truncated[2]["part"]["reason"] = json!("length");
    let mut tool = valid.clone();
    tool.insert(1, event("tool_use", "prt_tool", json!({"type":"tool"})));
    let mut duplicate = valid.clone();
    duplicate.insert(2, valid[1].clone());
    let mut extra_turn = valid.clone();
    extra_turn.extend(valid.clone());
    for bad in [
        emit(&mixed),
        emit(&wrong_message),
        emit(&truncated),
        emit(&tool),
        emit(&duplicate),
        emit(&extra_turn),
        emit(&valid[..2]),
        "printf 'not json\\n'".into(),
        "printf '{\"type\":\"step_start\"}'".into(),
    ] {
        let fixture = Fixture::new()?;
        let api = adapter(&fixture, &bad, None)?;
        let sink = Sessions::default();
        assert!(api.generate(&fixture.request, &sink).await.is_err());
        if let Ok(session) = handle(&sink) {
            api.cleanup_session(&session).await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn bounded_output_no_id_failure_and_foreign_cleanup_are_conservative() -> TestResult {
    let fixture = Fixture::new()?;
    let api = adapter(
        &fixture,
        "dd if=/dev/zero bs=1048576 count=9 2>/dev/null",
        None,
    )?;
    let sink = Sessions::default();
    assert!(matches!(
        api.generate(&fixture.request, &sink).await,
        Err(AgentError::OutputLimitExceeded)
    ));
    assert!(sink.handles.lock().map_err(|_| "sink")?.is_empty());
    let root = runtime(&fixture)?;
    assert_eq!(
        fs::read_to_string(root.join("intent.jsonl"))?
            .lines()
            .count(),
        1
    );
    let foreign = AgentSession::new(
        igor_core::AgentBackend::Opencode,
        fixture.request.action_id(),
        fixture.request.report_run_id(),
        "ses_foreign".into(),
    )?;
    assert!(matches!(
        api.cleanup_session(&foreign).await,
        Err(AgentError::SessionMismatch)
    ));
    assert!(!root.join("deleted").exists());
    drop(api);
    assert!(root.exists());
    Ok(())
}

#[tokio::test]
async fn rejects_unverified_input_and_ambient_control_credentials() -> TestResult {
    let fixture = Fixture::new()?;
    let program = program(&fixture, &emit(&events()))?;
    for name in [
        "NODE_OPTIONS",
        "OPENCODE_CONFIG_CONTENT",
        "OPENCODE_DB",
        "HTTP_PROXY",
    ] {
        let config = OpenCodeCliConfig {
            runtime_directory: fixture._temporary.path().to_path_buf(),
            credentials: BTreeMap::from([(name.into(), "SECRET_ONLY_FOR_TEST".into())]),
            ..OpenCodeCliConfig::default()
        };
        assert!(!format!("{config:?}").contains("SECRET_ONLY_FOR_TEST"));
        assert!(OpenCodeCliAdapter::new(program.clone(), config).is_err());
    }
    let api = adapter(&fixture, &emit(&events()), None)?;
    let bare = AgentRequest::new(
        fixture.request.action_id(),
        fixture.request.report_run_id(),
        fixture.request.context_directory().into(),
        fixture.request.prompt().into(),
        None,
    )?;
    assert!(matches!(
        api.generate(&bare, &Sessions::default()).await,
        Err(AgentError::InvalidRequest { .. })
    ));
    assert!(runtime(&fixture).is_err());
    Ok(())
}

#[tokio::test]
async fn normal_exit_kills_pipe_holding_descendants_and_stderr_is_bounded() -> TestResult {
    let fixture = Fixture::new()?;
    let body = format!(
        "{}sleep 30 &\nprintf '%s\\n' \"$!\" > descendant\n",
        emit(&events())
    );
    let api = adapter(&fixture, &body, None)?;
    let sink = Sessions::default();
    tokio::time::timeout(
        Duration::from_secs(5),
        api.generate(&fixture.request, &sink),
    )
    .await??;
    let pid = fs::read_to_string(runtime(&fixture)?.join("descendant"))?;
    for _ in 0..100 {
        let stat = fs::read_to_string(format!("/proc/{}/stat", pid.trim()));
        if !stat.as_ref().is_ok_and(|text| {
            text.rsplit_once(") ")
                .is_some_and(|(_, rest)| !rest.starts_with('Z'))
        }) {
            api.cleanup_session(&handle(&sink)?).await?;
            let fixture = Fixture::new()?;
            let api = adapter(
                &fixture,
                "dd if=/dev/zero bs=65536 count=5 >&2 2>/dev/null",
                None,
            )?;
            assert!(matches!(
                api.generate(&fixture.request, &Sessions::default()).await,
                Err(AgentError::OutputLimitExceeded)
            ));
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Err("pipe-holding descendant survived".into())
}

#[tokio::test]
async fn cleanup_preserves_replaced_runtime_and_failed_delete_can_retry() -> TestResult {
    let fixture = Fixture::new()?;
    let api = adapter(&fixture, &emit(&events()), None)?;
    let sink = Sessions::default();
    api.generate(&fixture.request, &sink).await?;
    let session = handle(&sink)?;
    let root = runtime(&fixture)?;
    fs::write(root.join("fail-delete"), "fixture")?;
    assert!(api.cleanup_session(&session).await.is_err());
    assert!(!fs::read_to_string(root.join("intent.jsonl"))?.contains("deleted"));
    fs::remove_file(root.join("fail-delete"))?;
    let moved = fixture._temporary.path().join("saved-runtime");
    fs::rename(&root, &moved)?;
    fs::create_dir(&root)?;
    fs::write(root.join("foreign"), "preserve")?;
    assert!(matches!(
        api.cleanup_session(&session).await,
        Err(AgentError::SessionMismatch)
    ));
    assert_eq!(fs::read_to_string(root.join("foreign"))?, "preserve");
    fs::remove_file(root.join("foreign"))?;
    fs::remove_dir(&root)?;
    fs::rename(&moved, &root)?;
    api.cleanup_session(&session).await?;
    assert_eq!(fs::read_to_string(root.join("deleted"))?, "deleted");
    Ok(())
}
