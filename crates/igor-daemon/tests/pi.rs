use std::{
    collections::BTreeMap, error::Error, fs, os::unix::fs::PermissionsExt, path::PathBuf,
    process::Command, sync::Arc, time::Duration,
};

use igor_core::{
    ActionId, AgentContextDirectory, AgentError, AgentFuture, AgentModel, AgentProcessExit,
    AgentRequest, AgentSession, AgentSessionRecorder, CodingAgentAdapter, Project, ProjectId,
    ReportConfig, ReportContext, ReportId, initialize_project, load_report_prompt,
    stage_agent_report_context,
};
use igor_daemon::{PiPrintAdapter, PiPrintConfig};
use serde_json::{Value, json};
use tempfile::TempDir;

type TestResult = Result<(), Box<dyn Error>>;
struct NoSessions;
impl AgentSessionRecorder for NoSessions {
    fn record<'a>(&'a self, _: &'a AgentSession) -> AgentFuture<'a, ()> {
        Box::pin(async { Err(AgentError::SessionRecording) })
    }
}

fn quote(path: &std::path::Path) -> String {
    format!("'{}'", path.to_string_lossy().replace('\'', "'\"'\"'"))
}
fn success() -> String {
    let message = json!({"type":"message_end", "message":{"role":"assistant","provider":"nvidia", "model":"catalog-id", "responseModel":"observed-id", "stopReason":"stop", "content":[{"type":"thinking","thinking":"PRIVATE_THINKING"},{"type":"text","text":"# Report\n\nScore: 0.8\n"}]}});
    format!(
        "printf '%s\\n' '{}' '{{\"type\":\"agent_settled\",\"aborted\":false}}'\n",
        message
    )
}

struct Fixture {
    _temporary: TempDir,
    trace: PathBuf,
    program: PathBuf,
    directory: AgentContextDirectory,
    request: AgentRequest,
}
impl Fixture {
    fn new(body: &str, large_prompt: bool) -> Result<Self, Box<dyn Error>> {
        Self::with_model(
            body,
            large_prompt,
            AgentModel::new("nvidia".into(), "requested-id".into())?,
        )
    }

    fn with_model(
        body: &str,
        large_prompt: bool,
        model: AgentModel,
    ) -> Result<Self, Box<dyn Error>> {
        let temporary = TempDir::new()?;
        let root = temporary.path().join("project");
        initialize_project(&root, false)?;
        if large_prompt {
            fs::write(root.join(".igor/report-prompt.md"), "p".repeat(200_000))?;
        }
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
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .arg("-C")
                .arg(&root)
                .args([
                    "-c",
                    "user.name=Igor Pi Test",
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
            name: "Pi fixture".into(),
            root: root.clone(),
            config_path: root.join(".igor/project.toml"),
        };
        let prompt = load_report_prompt(&project, &ReportConfig::default())?;
        let context: ReportContext = serde_json::from_value(json!({"schema_version":1,
            "family":{"id": "00000000-0000-0000-0000-000000000001", "project_id":project.id,"name":"PRIVATE_RAW_NAME"},
            "generation":{"identity":{"id":"00000000-0000-0000-0000-000000000002","number":1,"source_revision":"revision","protocol_digest":"protocol"},"status":"incomplete","counts":{}},
            "required_seeds":[7],"members":[],"history":[],"repairs":[],
            "tools":{"igor_context_builder":"0.1.0","extractor":null,"prompt":null,"provider":null,"model":null},"ready":false,"primary_metrics":null}))?;
        let base = temporary.path().join("contexts");
        fs::create_dir(&base)?;
        let directory = stage_agent_report_context(
            &base,
            ActionId::new(),
            ReportId::new(),
            &context,
            &prompt,
            Some("# Prior summary"),
        )?;
        let request = directory.agent_request(&prompt, Some(model))?;
        let trace = temporary.path().join("trace");
        fs::create_dir(&trace)?;
        let program = temporary.path().join("fake pi");
        let trace_quote = quote(&trace);
        fs::write(
            &program,
            format!(
                "#!/bin/sh\nset -eu\ntrace={trace_quote}\nprintf '%s\\0' \"$@\" > \"$trace/argv\"\nenv > \"$trace/env\"\npwd > \"$trace/cwd\"\nprintf '%s\\n' \"$$\" > \"$trace/pid\"\nprintf '%s\\n' \"$HOME\" > \"$trace/home\"\n{body}\n"
            ),
        )?;
        fs::set_permissions(&program, fs::Permissions::from_mode(0o700))?;
        Ok(Self {
            _temporary: temporary,
            trace,
            program,
            directory,
            request,
        })
    }
    fn adapter(&self, timeout: Option<Duration>) -> Result<PiPrintAdapter, AgentError> {
        PiPrintAdapter::new(
            self.program.clone(),
            PiPrintConfig {
                timeout,
                credentials: BTreeMap::from([(
                    "NVIDIA_API_KEY".into(),
                    "EXAMPLE_DECLARED_NOT_REAL".into(),
                )]),
                runtime_directory: self._temporary.path().into(),
            },
        )
    }
    fn runtime_gone(&self) -> TestResult {
        let home = fs::read_to_string(self.trace.join("home"))?;
        assert!(!std::path::Path::new(home.trim()).exists());
        self.directory.verify()?;
        Ok(())
    }
}

#[tokio::test]
#[ignore = "requires an explicit Pi executable, model and provider credentials"]
async fn real_pi_smoke() -> TestResult {
    let selector = std::env::var("IGOR_SMOKE_PI_MODEL")?;
    let (provider, model) = selector.split_once('/').ok_or("expected provider/model")?;
    let fixture = Fixture::with_model(
        "exit 1",
        false,
        AgentModel::new(provider.into(), model.into())?,
    )?;
    let base = fixture._temporary.path().join("pi-runtime");
    fs::create_dir(&base)?;
    let mut credentials = BTreeMap::new();
    for name in std::env::var("IGOR_SMOKE_PI_CREDENTIALS")
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|name| !name.is_empty())
    {
        credentials.insert(name.into(), std::env::var(name)?);
    }
    let adapter = PiPrintAdapter::new(
        std::env::var_os("IGOR_SMOKE_PI_PROGRAM")
            .ok_or("missing absolute Pi executable path")?
            .into(),
        PiPrintConfig {
            timeout: Some(Duration::from_secs(120)),
            credentials,
            runtime_directory: base.clone(),
        },
    )?;
    let capture = igor_core::capture_agent_report(&adapter, &fixture.request, &NoSessions).await?;
    let _validated = igor_core::validate_agent_markdown(capture)?;
    assert!(fs::read_dir(base)?.next().is_none());
    fixture.directory.verify()?;
    Ok(())
}

#[tokio::test]
async fn print_mode_uses_verified_stdin_literal_flags_private_home_and_observed_model() -> TestResult
{
    // Fill both output pipes before consuming a large stdin: serial I/O deadlocks.
    let body = format!(
        "printf '{{\"type\":\"message_update\",\"unused\":\"'\ndd if=/dev/zero bs=65536 count=2 2>/dev/null | tr '\\000' x\nprintf '\"}}\\n'\ndd if=/dev/zero bs=65536 count=2 >&2 2>/dev/null\ncat > \"$trace/input\"\n{}",
        success()
    );
    let fixture = Fixture::new(&body, true)?;
    let adapter = fixture.adapter(None)?;
    assert!(!format!("{adapter:?}").contains("EXAMPLE_DECLARED"));
    let output = tokio::time::timeout(
        Duration::from_secs(10),
        adapter.generate(&fixture.request, &NoSessions),
    )
    .await??;
    assert_eq!(output.markdown, "# Report\n\nScore: 0.8\n");
    assert_eq!(
        output.model.as_ref().map(AgentModel::model),
        Some("observed-id")
    );
    assert_eq!(output.agent_version, None);
    let input: Value = serde_json::from_slice(&fs::read(fixture.trace.join("input"))?)?;
    assert_eq!(input["report_prompt"], "p".repeat(200_000));
    assert_eq!(input["previous_report"], "# Prior summary");
    assert!(input["report_context"]["family"].get("name").is_none());
    assert!(!input.to_string().contains("PRIVATE_RAW_NAME"));
    let args = fs::read(fixture.trace.join("argv"))?;
    let args: Vec<_> = args
        .split(|byte| *byte == 0)
        .filter(|part| !part.is_empty())
        .map(String::from_utf8_lossy)
        .collect();
    for flag in [
        "--print",
        "--no-session",
        "--no-tools",
        "--no-extensions",
        "--no-mcp",
        "--no-skills",
        "--no-prompt-templates",
        "--no-context-files",
        "--no-themes",
        "--no-approve",
        "--offline",
    ] {
        assert!(args.iter().any(|arg| arg == flag), "missing {flag}");
    }
    assert!(!args.iter().any(|arg| arg.contains(&"p".repeat(1000))));
    let cwd = fs::read_to_string(fixture.trace.join("cwd"))?;
    let home = fs::read_to_string(fixture.trace.join("home"))?;
    let runtime = std::path::Path::new(home.trim())
        .parent()
        .ok_or("runtime parent")?;
    assert_eq!(std::path::Path::new(cwd.trim()), runtime);
    assert_ne!(runtime, fixture.directory.path());
    fixture.runtime_gone()?;
    Ok(())
}

#[tokio::test]
async fn process_errors_never_echo_diagnostics_or_partial_reports() -> TestResult {
    for (body, expected) in [
        (
            "cat >/dev/null; printf 'EXAMPLE_PRIVATE_STDERR' >&2; exit 7",
            AgentProcessExit::Code(7),
        ),
        (
            "cat >/dev/null; kill -TERM $$",
            AgentProcessExit::Signal(15),
        ),
    ] {
        let fixture = Fixture::new(body, false)?;
        let error = fixture
            .adapter(Some(Duration::from_secs(5)))?
            .generate(&fixture.request, &NoSessions)
            .await
            .err()
            .ok_or("failure accepted")?;
        assert!(matches!(error,AgentError::ProcessFailed { status } if status == expected));
        assert!(!format!("{error:?} {error}").contains("EXAMPLE_PRIVATE"));
        fixture.runtime_gone()?;
    }
    Ok(())
}

#[tokio::test]
async fn captured_pi_output_is_separate_from_the_publication_destination() -> TestResult {
    for succeeds in [true, false] {
        let body = format!(
            "cat > \"$trace/input\"\n{}{}",
            success(),
            if succeeds { "" } else { "exit 7" }
        );
        let fixture = Fixture::new(&body, false)?;
        let destination = fixture
            ._temporary
            .path()
            .join("manuscript-owned-by-user.md");
        let prior = b"# Handwritten\n\xffpreserve these exact bytes\n";
        fs::write(&destination, prior)?;
        let captured =
            igor_core::capture_agent_report(&fixture.adapter(None)?, &fixture.request, &NoSessions)
                .await;
        if succeeds {
            let captured = captured?;
            assert_eq!(captured.markdown(), "# Report\n\nScore: 0.8\n");
            assert_eq!(
                captured.requested_model().map(AgentModel::model),
                Some("requested-id")
            );
            assert_eq!(
                captured.observed_model().map(AgentModel::model),
                Some("observed-id")
            );
            assert_eq!(captured.backend(), igor_core::AgentBackend::Pi);
            captured.validate_request(&fixture.request)?;
        } else {
            assert!(matches!(captured, Err(AgentError::ProcessFailed { .. })));
        }
        for file in ["argv", "env", "input"] {
            let bytes = fs::read(fixture.trace.join(file))?;
            assert!(
                !String::from_utf8_lossy(&bytes)
                    .contains(destination.to_str().ok_or("destination")?)
            );
        }
        assert_eq!(fs::read(&destination)?, prior);
        fixture.runtime_gone()?;
    }
    Ok(())
}

#[tokio::test]
async fn rejects_invalid_incomplete_failed_or_truncated_json_streams() -> TestResult {
    let samples = [
        "printf 'not JSON\\n'",
        "printf '\\377\\n'",
        "printf '%s\\n' '{\"type\":\"message_end\",\"message\":{\"role\":\"assistant\",\"stopReason\":\"stop\",\"content\":[{\"type\":\"text\",\"text\":\"partial\"}]}}'",
        "printf '%s\\n' '{\"type\":\"agent_settled\",\"aborted\":false}'",
        "printf '%s\\n' '{\"type\":\"tool_execution_start\"}'",
    ];
    for sample in samples {
        let fixture = Fixture::new(&format!("cat >/dev/null\n{sample}"), false)?;
        assert!(matches!(
            fixture
                .adapter(Some(Duration::from_secs(5)))?
                .generate(&fixture.request, &NoSessions)
                .await,
            Err(AgentError::Protocol { .. })
        ));
        fixture.runtime_gone()?;
    }
    for reason in ["length", "error", "aborted"] {
        let script = success().replace(
            "\"stopReason\":\"stop\"",
            &format!("\"stopReason\":\"{reason}\""),
        );
        let fixture = Fixture::new(&format!("cat >/dev/null\n{script}"), false)?;
        let error = fixture
            .adapter(Some(Duration::from_secs(5)))?
            .generate(&fixture.request, &NoSessions)
            .await
            .err()
            .ok_or("bad stop accepted")?;
        assert!(matches!(
            error,
            AgentError::Protocol { .. } | AgentError::Cancelled
        ));
    }
    Ok(())
}

#[tokio::test]
async fn bounds_both_output_streams_even_before_stdin_is_consumed() -> TestResult {
    for body in [
        "dd if=/dev/zero bs=1048576 count=65 2>/dev/null; sleep 60",
        "dd if=/dev/zero bs=65536 count=5 >&2 2>/dev/null; sleep 60",
    ] {
        let fixture = Fixture::new(body, true)?;
        let result = fixture
            .adapter(Some(Duration::from_secs(10)))?
            .generate(&fixture.request, &NoSessions)
            .await;
        assert!(matches!(result, Err(AgentError::OutputLimitExceeded)));
        fixture.runtime_gone()?;
    }
    Ok(())
}

async fn wait_file(path: &std::path::Path) -> TestResult {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    Ok(())
}
fn active(pid: &str) -> bool {
    fs::read_to_string(format!("/proc/{}/stat", pid.trim())).is_ok_and(|text| {
        text.rsplit_once(')')
            .is_some_and(|(_, tail)| !tail.trim_start().starts_with('Z'))
    })
}
async fn wait_stopped(pid: &str) -> TestResult {
    tokio::time::timeout(Duration::from_secs(5), async {
        while active(pid) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    Ok(())
}

#[tokio::test]
async fn timeout_and_future_drop_kill_owned_process_groups_but_not_other_processes() -> TestResult {
    for abort in [false, true] {
        let fixture = Fixture::new(
            "sleep 60 &\nprintf '%s\\n' \"$!\" > \"$trace/grandchild\"\nwait",
            false,
        )?;
        let adapter = Arc::new(fixture.adapter(if abort {
            None
        } else {
            Some(Duration::from_secs(2))
        })?);
        let request = fixture.request.clone();
        let task = tokio::spawn(async move { adapter.generate(&request, &NoSessions).await });
        wait_file(&fixture.trace.join("grandchild")).await?;
        if abort {
            let pid: i32 = fs::read_to_string(fixture.trace.join("pid"))?
                .trim()
                .parse()?;
            assert_eq!(
                nix::unistd::getpgid(Some(nix::unistd::Pid::from_raw(pid)))?,
                nix::unistd::Pid::from_raw(pid)
            );
        }
        let mut unrelated = tokio::process::Command::new("/bin/sleep")
            .arg("60")
            .kill_on_drop(true)
            .spawn()?;
        if abort {
            task.abort();
            assert!(task.await.is_err_and(|e| e.is_cancelled()));
        } else {
            assert!(matches!(task.await?, Err(AgentError::TimedOut)));
        }
        wait_stopped(&fs::read_to_string(fixture.trace.join("pid"))?).await?;
        wait_stopped(&fs::read_to_string(fixture.trace.join("grandchild"))?).await?;
        assert!(unrelated.try_wait()?.is_none());
        unrelated.kill().await?;
        fixture.runtime_gone()?;
    }
    Ok(())
}

#[tokio::test]
async fn normal_exit_terminates_pipe_holding_descendants_before_reaping_leader() -> TestResult {
    let fixture = Fixture::new(
        &format!(
            "cat >/dev/null\nsleep 60 &\nprintf '%s\\n' \"$!\" > \"$trace/grandchild\"\n{}\nexit 0",
            success()
        ),
        false,
    )?;
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        fixture
            .adapter(None)?
            .generate(&fixture.request, &NoSessions),
    )
    .await??;
    assert!(result.markdown.starts_with("# Report"));
    wait_stopped(&fs::read_to_string(fixture.trace.join("grandchild"))?).await?;
    fixture.runtime_gone()?;
    Ok(())
}

#[tokio::test]
async fn replacement_of_runtime_namespace_preserves_original_and_foreign_bytes() -> TestResult {
    let body = format!(
        "cat >/dev/null\nruntime=${{HOME%/home}}\nprintf '%s\\n' \"$runtime\" > \"$trace/runtime\"\nmv -- \"$runtime\" \"$runtime-moved\"\nmkdir -- \"$runtime\"\nprintf 'foreign owner bytes' > \"$runtime/foreign.keep\"\n{}",
        success()
    );
    let fixture = Fixture::new(&body, false)?;
    fixture
        .adapter(None)?
        .generate(&fixture.request, &NoSessions)
        .await?;
    let runtime = fs::read_to_string(fixture.trace.join("runtime"))?;
    let runtime = runtime.trim();
    assert_eq!(
        fs::read_to_string(std::path::Path::new(runtime).join("foreign.keep"))?,
        "foreign owner bytes"
    );
    assert!(
        std::path::Path::new(&format!("{runtime}-moved"))
            .join("home")
            .is_dir()
    );
    fixture.directory.verify()?;
    Ok(())
}

#[tokio::test]
async fn default_runtime_is_anonymous_and_not_the_report_bundle() -> TestResult {
    let fixture = Fixture::new(&format!("cat >/dev/null\n{}", success()), false)?;
    let adapter = PiPrintAdapter::new(fixture.program.clone(), PiPrintConfig::default())?;
    adapter.generate(&fixture.request, &NoSessions).await?;
    let cwd = fs::read_to_string(fixture.trace.join("cwd"))?;
    let cwd = std::path::Path::new(cwd.trim());
    assert_eq!(cwd.parent(), Some(std::path::Path::new("/tmp")));
    assert!(
        cwd.file_name()
            .ok_or("runtime name")?
            .to_string_lossy()
            .starts_with("igor-pi-")
    );
    assert_ne!(cwd, fixture.directory.path());
    fixture.runtime_gone()?;
    Ok(())
}

#[tokio::test]
async fn does_not_reuse_an_earlier_report_when_a_later_turn_is_incomplete() -> TestResult {
    let body = format!(
        "cat >/dev/null\n{}\nprintf '%s\\n' '{{\"type\":\"message_start\",\"message\":{{\"role\":\"assistant\"}}}}'",
        success()
    );
    let fixture = Fixture::new(&body, false)?;
    assert!(matches!(
        fixture
            .adapter(None)?
            .generate(&fixture.request, &NoSessions)
            .await,
        Err(AgentError::Protocol { .. })
    ));
    Ok(())
}

#[tokio::test]
async fn refuses_unbound_requests_and_forbidden_environment_overrides() -> TestResult {
    let fixture = Fixture::new("exit 99", false)?;
    let bare = AgentRequest::new(
        ActionId::new(),
        ReportId::new(),
        fixture.directory.path().into(),
        "prompt".into(),
        None,
    )?;
    assert!(matches!(
        fixture.adapter(None)?.generate(&bare, &NoSessions).await,
        Err(AgentError::InvalidRequest { .. })
    ));
    for name in [
        "HOME",
        "NODE_OPTIONS",
        "TELEGRAM_BOT_TOKEN",
        "PI_CODING_AGENT_DIR",
        "PATH",
    ] {
        let config = PiPrintConfig {
            timeout: None,
            credentials: BTreeMap::from([(name.into(), "EXAMPLE_ONLY".into())]),
            ..PiPrintConfig::default()
        };
        assert!(matches!(
            PiPrintAdapter::new(fixture.program.clone(), config),
            Err(AgentError::InvalidRequest { .. })
        ));
    }
    assert!(matches!(
        PiPrintAdapter::new("relative".into(), PiPrintConfig::default()),
        Err(AgentError::InvalidRequest { .. })
    ));
    assert!(matches!(
        PiPrintAdapter::new(fixture.trace.join("missing-pi"), PiPrintConfig::default()),
        Err(AgentError::Spawn(_))
    ));
    let session = AgentSession::new(
        igor_core::AgentBackend::Opencode,
        fixture.request.action_id(),
        fixture.request.report_run_id(),
        "ses_other".into(),
    )?;
    assert!(matches!(
        fixture.adapter(None)?.cleanup_session(&session).await,
        Err(AgentError::SessionMismatch)
    ));
    Ok(())
}

#[tokio::test]
#[ignore = "isolated environment-boundary child, invoked by parent"]
async fn pi_environment_child() -> TestResult {
    let fixture = Fixture::new(&format!("cat >/dev/null\n{}", success()), false)?;
    fixture
        .adapter(None)?
        .generate(&fixture.request, &NoSessions)
        .await?;
    let env = fs::read_to_string(fixture.trace.join("env"))?;
    assert!(env.contains("NVIDIA_API_KEY=EXAMPLE_DECLARED_NOT_REAL"));
    assert!(!env.contains("EXAMPLE_AMBIENT"));
    assert!(!env.contains("NODE_OPTIONS="));
    assert!(!env.contains("TELEGRAM_BOT_TOKEN="));
    assert!(!env.contains("OPENAI_API_KEY="));
    fixture.runtime_gone()?;
    Ok(())
}

#[test]
fn ambient_credentials_node_options_and_pi_configuration_are_not_inherited() -> TestResult {
    let status = Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "pi_environment_child",
            "--ignored",
            "--nocapture",
        ])
        .env("TELEGRAM_BOT_TOKEN", "EXAMPLE_AMBIENT_TELEGRAM")
        .env("OPENAI_API_KEY", "EXAMPLE_AMBIENT_OPENAI")
        .env("NODE_OPTIONS", "EXAMPLE_AMBIENT_NODE")
        .env("PI_CODING_AGENT_DIR", "EXAMPLE_AMBIENT_PI")
        .status()?;
    assert!(status.success());
    Ok(())
}
