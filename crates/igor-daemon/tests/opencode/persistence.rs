use super::*;
use igor_core::{
    AgentSessionDisposition, AgentSessionEffect, AgentSessionLease, AgentSessionReceipt, Claim,
    Database, ReportCandidate, ReportPreparation, build_family_generation, load_family_file,
    load_project_config,
};

struct DurableFixture {
    _temporary: TempDir,
    database: Database,
    report: Claim<ActionId>,
    request: Arc<AgentRequest>,
    _context: AgentContextDirectory,
}
impl DurableFixture {
    async fn new() -> Result<Self, Box<dyn Error>> {
        Self::with_generator(igor_core::ReportGenerator::Deterministic).await
    }

    async fn with_generator(generator: igor_core::ReportGenerator) -> Result<Self, Box<dyn Error>> {
        Self::with_model(
            generator,
            AgentModel::new("nvidia".into(), "requested-id".into())?,
        )
        .await
    }

    async fn with_model(
        generator: igor_core::ReportGenerator,
        model: AgentModel,
    ) -> Result<Self, Box<dyn Error>> {
        let temporary = TempDir::new()?;
        let root = temporary.path().join("project");
        initialize_project(&root, false)?;
        fs::write(
            root.join(".igor/project.toml"),
            "schema_version=1\n[resources]\nmode='shared'\ncpu_threads=1\nmemory=67108864\ngpu_count=0\n",
        )?;
        fs::write(
            root.join("family.toml"),
            "schema_version=1\nname='durable-session'\n[execution]\nprogram='/bin/true'\n[[members]]\nseed=7\nargs=['--seed','7']\n",
        )?;
        for args in [
            vec!["init", "-q", "--template="],
            vec!["add", "."],
            vec!["commit", "-qm", "family"],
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
                    "user.name=Igor Durable API",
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
        let config = load_project_config(&root.join(".igor/project.toml"))?;
        let project = Project {
            id: ProjectId::new(),
            name: "durable fixture".into(),
            root: root.clone(),
            config_path: config.config_file,
        };
        let family = build_family_generation(
            &project,
            &config.config,
            load_family_file(&root.join("family.toml"))?,
        )?;
        let database = Database::open(temporary.path().join("igor.db")).await?;
        database.projects().insert(&project).await?;
        database.families().submit(&family).await?;
        sqlx::query("UPDATE jobs SET state='succeeded'")
            .execute(database.pool())
            .await?;
        sqlx::query("UPDATE attempts SET state='succeeded'")
            .execute(database.pool())
            .await?;
        let enabled = ReportConfig {
            enabled: true,
            generator,
            ..ReportConfig::default()
        };
        let candidate = ReportCandidate {
            family_id: family.family.id,
            generation: family.generation.identity.clone(),
            project: project.clone(),
        };
        database
            .actions()
            .enqueue_manual_report(&candidate, &enabled, ActionId::new())
            .await?;
        let report = database
            .actions()
            .claim_report("durable SDK", Duration::from_secs(30))
            .await?
            .ok_or("claim")?;
        let prepared = match database.actions().prepare_report(&report, &enabled).await? {
            ReportPreparation::Ready(prepared) => prepared,
            other => return Err(format!("not ready: {other:?}").into()),
        };
        let run = prepared.run_id().ok_or("run")?;
        let context = database
            .actions()
            .report_run(run)
            .await?
            .ok_or("run")?
            .context
            .ok_or("context")?;
        let prompt = load_report_prompt(&project, &enabled)?;
        let base = temporary.path().join("contexts");
        fs::create_dir(&base)?;
        let context =
            stage_agent_report_context(&base, report.record_id, run, &context, &prompt, None)?;
        let request = Arc::new(context.agent_request(&prompt, Some(model))?);
        Ok(Self {
            _temporary: temporary,
            database,
            report,
            request,
            _context: context,
        })
    }
}

#[tokio::test]
#[ignore = "requires an explicitly provisioned OpenCode V2 report server and model"]
async fn real_opencode_smoke() -> TestResult {
    let selector = std::env::var("IGOR_SMOKE_OPENCODE_MODEL")?;
    let (provider, model) = selector.split_once('/').ok_or("expected provider/model")?;
    let fixture = DurableFixture::with_model(
        igor_core::ReportGenerator::Opencode,
        AgentModel::new(provider.into(), model.into())?,
    )
    .await?;
    let endpoint = std::env::var("IGOR_SMOKE_OPENCODE_ENDPOINT")?;
    let username =
        std::env::var("IGOR_SMOKE_OPENCODE_USERNAME").unwrap_or_else(|_| "opencode".into());
    let password = std::env::var("IGOR_SMOKE_OPENCODE_PASSWORD").ok();
    let adapter = Arc::new(OpenCodeApiAdapter::new(OpenCodeApiConfig {
        server_url: endpoint.clone(),
        report_directory: std::env::var_os("IGOR_SMOKE_OPENCODE_DIRECTORY")
            .ok_or("missing report directory")?
            .into(),
        username: username.clone(),
        password: password.clone(),
        generation_timeout: Some(Duration::from_secs(120)),
        ..Default::default()
    })?);
    let mut invocation = adapter
        .start_persisted_report(
            fixture.database.clone(),
            fixture.report.clone(),
            fixture.request.clone(),
            Duration::from_secs(30),
        )
        .await?;
    let result = invocation.wait().await?;
    assert!(
        matches!(result.cleanup, igor_daemon::OpenCodeCleanup::Removed),
        "invocation: {result:?}"
    );
    let mut url = reqwest::Url::parse(&endpoint)?;
    url.path_segments_mut()
        .map_err(|()| "invalid base URL")?
        .pop_if_empty()
        .extend(["api", "session", result.session.external_id()]);
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(15))
        .build()?;
    let mut probe = client.get(url);
    if let Some(password) = password {
        probe = probe.basic_auth(username, Some(password));
    }
    assert_eq!(
        probe
            .send()
            .await
            .map_err(|_| "session absence probe failed")?
            .status(),
        reqwest::StatusCode::NOT_FOUND
    );
    result.generation?;
    assert!(
        fixture
            .database
            .actions()
            .agent_report_output(fixture.request.report_run_id())
            .await?
            .is_some()
    );
    Ok(())
}

#[tokio::test]
async fn sigkill_during_prompt_leaves_session_for_restarted_supervisor() -> TestResult {
    sigkill_and_recover(false).await
}

#[tokio::test]
async fn sigkill_after_output_read_authorization_recovers_and_publishes_without_prompt()
-> TestResult {
    sigkill_and_recover(true).await
}

async fn sigkill_and_recover(after_read: bool) -> TestResult {
    use std::os::unix::{fs::PermissionsExt, process::ExitStatusExt};
    use std::process::Stdio;
    let fixture = DurableFixture::with_generator(igor_core::ReportGenerator::Opencode).await?;
    let server = Server::new(if after_read {
        Fault::DelayFirstHistory
    } else {
        Fault::DelayWait
    })
    .await?;
    server.state.lock().await.journal_database = Some(fixture.database.clone());
    let root = fixture._temporary.path();
    let config = root.join("config.toml");
    fs::write(
        &config,
        format!(
            "schema_version=1\n[[agent_cleanup.opencode]]\nendpoint='{}'\npassword='EXAMPLE_ONLY'\n",
            server.url
        ),
    )?;
    fs::set_permissions(&config, fs::Permissions::from_mode(0o600))?;
    let project = root.join("project/.igor/project.toml");
    let policy = fs::read_to_string(&project)?;
    fs::write(
        project,
        format!("{policy}\n[report]\nenabled=true\ngenerator='opencode'\n"),
    )?;
    fixture
        .database
        .actions()
        .defer_report(&fixture.report, "test handoff to supervisor")
        .await?;
    sqlx::query("UPDATE actions SET available_at='2000-01-01' WHERE id=?")
        .bind(fixture.report.record_id.to_string())
        .execute(fixture.database.pool())
        .await?;
    let spawn = |generation_enabled: bool| {
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_igor-daemon"));
        command.env_clear();
        if generation_enabled {
            command.env("IGOR_REPORT_OPENCODE_ENDPOINT", &server.url);
        }
        command
            .arg("supervisor")
            .current_dir(root)
            .env(
                "PATH",
                std::env::var_os("PATH").unwrap_or_else(|| "/usr/bin:/bin".into()),
            )
            .env("HOME", root)
            .env("IGOR_CONFIG", &config)
            .env("IGOR_STATE_DIR", root)
            .env("IGOR_RUNTIME_DIR", root.join("runtime"))
            .env("IGOR_DATABASE", root.join("igor.db"))
            .env("IGOR_REPORT_OPENCODE_DIRECTORY", LOCATION)
            .env("IGOR_REPORT_MODEL", "nvidia/requested-id")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
    };
    let mut child = spawn(true)?;
    super::lifecycle::wait_state(&server, |state| {
        state.calls.iter().any(|call| {
            call.path
                .ends_with(if after_read { "/message" } else { "/wait" })
        })
    })
    .await?;
    child.start_kill()?;
    assert_eq!(child.wait().await?.signal(), Some(9));
    let reopened = Database::open(root.join("igor.db")).await?;
    let run = reopened
        .actions()
        .report_runs(fixture.report.record_id)
        .await?
        .into_iter()
        .find(|row| row.state == igor_core::ReportState::Generating)
        .ok_or("interrupted run")?;
    let stored = reopened
        .agent_sessions()
        .for_report(run.id)
        .await?
        .ok_or("durable session intent")?;
    assert_eq!(stored.phase, "observed");
    assert_eq!(stored.output_read_started, after_read);
    assert!(
        reopened
            .actions()
            .agent_report_output(run.id)
            .await?
            .is_none()
    );
    assert_eq!(server.state.lock().await.deleted, 0);
    expire_session(&reopened).await?;
    if after_read {
        sqlx::query("UPDATE actions SET claim_expires_at='2000-01-01' WHERE id=?")
            .bind(fixture.report.record_id.to_string())
            .execute(reopened.pool())
            .await?;
    }
    // Before any output exists, report retry may legitimately generate a new
    // session. Exercise only cleanup in that case; the read case tests both.
    let mut restarted = spawn(after_read)?;
    super::lifecycle::wait_state(&server, |state| state.deleted == 1).await?;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if reopened
                .agent_sessions()
                .get(stored.id)
                .await?
                .is_some_and(|row| row.phase == "retired")
            {
                return Ok::<_, Box<dyn Error>>(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await??;
    if after_read {
        let output = reopened
            .actions()
            .agent_report_output(run.id)
            .await?
            .ok_or("recovered journal")?;
        assert_eq!(output.markdown(), "# Report\n\nOnly supplied results.\n");
        assert_eq!(output.evidence().input_sha256, stored.scope.input_sha256);
        let output_file = root.join("project/RESULTS.md");
        tokio::time::timeout(Duration::from_secs(12), async {
            loop {
                if fs::read_to_string(&output_file)
                    .is_ok_and(|text| text.ends_with(output.markdown()))
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await?;
    }
    restarted.kill().await?;
    let state = server.state.lock().await;
    assert_eq!(state.deleted, 1);
    assert_eq!(
        state
            .calls
            .iter()
            .filter(|call| call.path.ends_with("/prompt"))
            .count(),
        1
    );
    assert!(state.session.is_none());
    Ok(())
}

#[tokio::test]
async fn journaled_api_report_replays_for_publication_while_cleanup_is_pending() -> TestResult {
    let fixture = DurableFixture::with_generator(igor_core::ReportGenerator::Opencode).await?;
    let server = Server::new(Fault::None).await?;
    {
        let mut state = server.state.lock().await;
        state.journal_database = Some(fixture.database.clone());
        state.fail_delete = true;
    }
    let mut invocation = Arc::new(server.adapter()?)
        .start_persisted_report(
            fixture.database.clone(),
            fixture.report.clone(),
            fixture.request.clone(),
            Duration::from_secs(30),
        )
        .await?;
    let result = invocation.wait().await?;
    let markdown = result.generation?.markdown;
    assert!(matches!(
        result.cleanup,
        igor_daemon::OpenCodeCleanup::Pending { .. }
    ));
    fixture
        .database
        .actions()
        .defer_report(&fixture.report, "test restart before staging")
        .await?;
    sqlx::query("UPDATE actions SET available_at='2000-01-01'")
        .execute(fixture.database.pool())
        .await?;
    let reopened = Database::open(fixture._temporary.path().join("igor.db")).await?;
    let claim = reopened
        .actions()
        .claim_report("publication replay", Duration::from_secs(30))
        .await?
        .ok_or("claim")?;
    let policy = ReportConfig {
        enabled: true,
        generator: igor_core::ReportGenerator::Opencode,
        ..ReportConfig::default()
    };
    let prepared = match reopened.actions().prepare_report(&claim, &policy).await? {
        ReportPreparation::Ready(prepared) => prepared,
        other => return Err(format!("unexpected preparation {other:?}").into()),
    };
    let run = fixture.request.report_run_id();
    assert_eq!(prepared.run_id(), Some(run));
    let stored = reopened
        .actions()
        .agent_report_output(run)
        .await?
        .ok_or("journaled report")?;
    let staged = prepared.stage_journaled_and_lock(stored)?;
    let published = reopened
        .actions()
        .publish_report(&claim, staged, &policy)
        .await?;
    let igor_core::ReportPublishOutcome::Published(file) = published else {
        return Err(format!("unexpected publication {published:?}").into());
    };
    assert_eq!(
        fs::read_to_string(file.path)?
            .split_once('\n')
            .map(|(_, body)| body.to_owned()),
        Some(markdown)
    );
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

fn cleanup_config(server: &Server) -> Result<igor_core::AgentCleanupConfig, Box<dyn Error>> {
    Ok(igor_core::AgentCleanupConfig {
        opencode: vec![igor_core::OpenCodeCleanupPeer {
            endpoint: server.url.clone(),
            username: "opencode".into(),
            password: Some(serde_json::from_value(json!("EXAMPLE_ONLY"))?),
        }],
        retry_seconds: 60,
    })
}

async fn expire_session(database: &Database) -> TestResult {
    sqlx::query("UPDATE agent_sessions SET lease_expires_at=CASE WHEN lease_id IS NOT NULL THEN '2000-01-01' ELSE NULL END,available_at='2000-01-01' WHERE scope_json IS NOT NULL")
        .execute(database.pool()).await?;
    Ok(())
}

#[tokio::test]
async fn supervisor_restart_recovers_pending_cleanup_with_private_authority() -> TestResult {
    use std::os::unix::fs::PermissionsExt;
    let fixture = DurableFixture::new().await?;
    let server = Server::new(Fault::None).await?;
    server.state.lock().await.journal_database = Some(fixture.database.clone());
    server.state.lock().await.fail_delete = true;
    let mut invocation = Arc::new(server.adapter()?)
        .start_persisted_report(
            fixture.database.clone(),
            fixture.report.clone(),
            fixture.request.clone(),
            Duration::from_secs(60),
        )
        .await?;
    assert!(invocation.wait().await?.generation.is_ok());
    expire_session(&fixture.database).await?;
    server.state.lock().await.fail_delete = false;
    let root = fixture._temporary.path();
    let paths = igor_core::RuntimePaths {
        config_file: root.join("config.toml"),
        state_dir: root.to_path_buf(),
        runtime_dir: root.join("runtime"),
        database: root.join("igor.db"),
        log_dir: root.join("logs"),
        worktree_dir: root.join("worktrees"),
        report_dir: root.join("reports"),
        worker_socket: root.join("runtime/worker.sock"),
        supervisor_socket: root.join("runtime/supervisor.sock"),
        resource_dir: root.join("runtime/resources"),
    };
    fs::write(
        &paths.config_file,
        format!(
            "schema_version=1\n[[agent_cleanup.opencode]]\nendpoint='{}'\npassword='EXAMPLE_ONLY'\n",
            server.url
        ),
    )?;
    fs::set_permissions(&paths.config_file, fs::Permissions::from_mode(0o600))?;
    let client = igor_daemon::Client::new(&paths);
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        igor_daemon::run_until(igor_daemon::DaemonRole::Supervisor, &paths, async {
            let _ = stopped.await;
        })
        .await
    });
    let recovered = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if fixture
                .database
                .agent_sessions()
                .for_report(fixture.request.report_run_id())
                .await?
                .is_some_and(|row| row.phase == "retired")
            {
                return Ok::<_, Box<dyn Error>>(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    if matches!(&recovered, Ok(Ok(()))) {
        let stored = fixture
            .database
            .agent_sessions()
            .for_report(fixture.request.report_run_id())
            .await?
            .ok_or("retired session")?;
        let result = client
            .request(
                igor_daemon::DaemonRole::Supervisor,
                igor_daemon::Request::AgentSessionCleanup {
                    project_id: Some(stored.scope.binding.project_id),
                    id: stored.id,
                },
            )
            .await?;
        assert!(matches!(
            result,
            igor_daemon::Response::AgentSessionCleanup {
                result: igor_daemon::AgentCleanupStatus::AlreadyRetired,
                ..
            }
        ));
    }
    let _ = stop.send(());
    tokio::time::timeout(Duration::from_secs(5), task).await???;
    recovered??;
    assert_eq!(server.state.lock().await.deleted, 1);
    Ok(())
}

#[tokio::test]
async fn recovery_reopens_database_retries_delete_and_does_not_repeat_generation() -> TestResult {
    let fixture = DurableFixture::new().await?;
    let server = Server::new(Fault::None).await?;
    server.state.lock().await.journal_database = Some(fixture.database.clone());
    server.state.lock().await.fail_delete = true;
    let mut task = Arc::new(server.adapter()?)
        .start_persisted_report(
            fixture.database.clone(),
            fixture.report.clone(),
            fixture.request.clone(),
            Duration::from_secs(30),
        )
        .await?;
    assert!(task.wait().await?.generation.is_ok());
    let before = server.state.lock().await.calls.len();
    let reopened = Database::open(fixture._temporary.path().join("igor.db")).await?;
    expire_session(&reopened).await?;
    // An unauthorized peer must not be claimed, even when ready.
    let absent = igor_core::AgentCleanupConfig::default();
    assert!(!igor_daemon::recover_agent_session(&reopened, &absent, "unauthorized").await?);
    assert_eq!(server.state.lock().await.calls.len(), before);
    server.state.lock().await.fail_delete = false;
    assert!(
        igor_daemon::recover_agent_session(&reopened, &cleanup_config(&server)?, "restart").await?
    );
    assert!(
        !igor_daemon::recover_agent_session(&reopened, &cleanup_config(&server)?, "restart")
            .await?
    );
    let stored = reopened
        .agent_sessions()
        .for_report(fixture.request.report_run_id())
        .await?
        .ok_or("intent")?;
    assert_eq!(stored.phase, "retired");
    let state = server.state.lock().await;
    assert_eq!(state.deleted, 1);
    assert!(
        state.calls[before..]
            .iter()
            .all(|call| call.method != "POST")
    );
    Ok(())
}

#[tokio::test]
async fn recovery_closes_unstarted_without_network_and_preserves_uncertain_create() -> TestResult {
    for started in [false, true] {
        let fixture = DurableFixture::new().await?;
        let server = Server::new(Fault::None).await?;
        let api = server.adapter()?;
        let lease = fixture
            .database
            .agent_sessions()
            .reserve_report(
                &fixture.report,
                &fixture.request,
                &api.session_scope(&fixture.request)?,
                Duration::from_secs(30),
            )
            .await?;
        if started {
            fixture
                .database
                .agent_sessions()
                .authorize(&lease, AgentSessionEffect::Create)
                .await?;
        }
        // A live invocation is never stolen.
        assert!(
            !igor_daemon::recover_agent_session(
                &fixture.database,
                &cleanup_config(&server)?,
                "live"
            )
            .await?
        );
        expire_session(&fixture.database).await?;
        let config = if started {
            cleanup_config(&server)?
        } else {
            igor_core::AgentCleanupConfig::default()
        };
        assert!(igor_daemon::recover_agent_session(&fixture.database, &config, "restart").await?);
        let stored = fixture
            .database
            .agent_sessions()
            .get(lease.claim.record_id)
            .await?
            .ok_or("intent")?;
        if started {
            assert_eq!(stored.phase, "retiring");
            assert!(!stored.creation_confirmed);
            assert!(matches!(
                stored.last_error,
                Some(igor_core::AgentSessionFailure::CreationUnconfirmed)
            ));
            assert!(
                !igor_daemon::recover_agent_session(&fixture.database, &config, "backoff").await?
            );
        } else {
            assert_eq!(stored.phase, "retired");
            assert!(server.state.lock().await.calls.is_empty());
        }
        assert!(
            fixture
                .database
                .agent_sessions()
                .authorize(&lease, AgentSessionEffect::Create)
                .await
                .is_err()
        );
    }
    Ok(())
}

#[tokio::test]
async fn committed_intent_and_authorizations_precede_http_and_cleanup_ack_is_durable() -> TestResult
{
    let fixture = DurableFixture::new().await?;
    let server = Server::new(Fault::None).await?;
    server.state.lock().await.journal_database = Some(fixture.database.clone());
    let api = Arc::new(server.adapter()?);
    let mut invocation = api
        .start_persisted_report(
            fixture.database.clone(),
            fixture.report.clone(),
            fixture.request.clone(),
            Duration::from_secs(30),
        )
        .await?;
    let result = invocation.wait().await?;
    assert!(result.generation.is_ok(), "{result:?}");
    assert!(matches!(
        result.cleanup,
        igor_daemon::OpenCodeCleanup::Removed
    ));
    let stored = fixture
        .database
        .agent_sessions()
        .for_report(fixture.request.report_run_id())
        .await?
        .ok_or("intent")?;
    assert_eq!(stored.phase, "retired");
    assert!(stored.creation_started && stored.creation_confirmed);
    assert!(stored.lease_id.is_none());
    let reopened = Database::open(fixture._temporary.path().join("igor.db")).await?;
    let output = reopened
        .actions()
        .agent_report_output(fixture.request.report_run_id())
        .await?
        .ok_or("durable output")?;
    assert_eq!(output.markdown(), result.generation?.markdown);
    assert_eq!(
        output
            .evidence()
            .observed_model
            .as_ref()
            .map(|m| m.provider.as_str()),
        Some("nvidia")
    );
    assert_eq!(
        output.evidence().binding,
        *fixture.request.report_binding().ok_or("binding")?
    );
    assert_eq!(
        output.evidence().output_size_bytes,
        output.markdown().len() as u64
    );
    assert_eq!(
        reopened.agent_sessions().get(stored.id).await?,
        Some(stored)
    );
    assert_eq!(server.state.lock().await.deleted, 1);
    Ok(())
}

#[tokio::test]
async fn failed_output_commit_does_not_send_delete_or_ack_success() -> TestResult {
    let fixture = DurableFixture::with_generator(igor_core::ReportGenerator::Opencode).await?;
    let server = Server::new(Fault::None).await?;
    server.state.lock().await.journal_database = Some(fixture.database.clone());
    sqlx::raw_sql("CREATE TABLE output_commit_fault(project_id TEXT REFERENCES projects(id) DEFERRABLE INITIALLY DEFERRED);
         CREATE TRIGGER fail_agent_output_commit AFTER INSERT ON agent_report_outputs
         BEGIN INSERT INTO output_commit_fault VALUES('missing'); END;")
        .execute(fixture.database.pool()).await?;
    let mut invocation = Arc::new(server.adapter()?)
        .start_persisted_report(
            fixture.database.clone(),
            fixture.report.clone(),
            fixture.request.clone(),
            Duration::from_secs(30),
        )
        .await?;
    let result = invocation.wait().await?;
    assert!(matches!(
        result.generation,
        Err(AgentError::SessionRecording)
    ));
    assert!(matches!(
        result.cleanup,
        igor_daemon::OpenCodeCleanup::Pending { .. }
    ));
    assert!(
        !server
            .state
            .lock()
            .await
            .calls
            .iter()
            .any(|call| call.method == "DELETE")
    );
    assert!(
        fixture
            .database
            .actions()
            .agent_report_output(fixture.request.report_run_id())
            .await?
            .is_none()
    );
    let outcomes: i64 = sqlx::query_scalar("SELECT count(*) FROM agent_report_outcomes")
        .fetch_one(fixture.database.pool())
        .await?;
    assert_eq!(outcomes, 0);
    sqlx::query("UPDATE agent_sessions SET lease_expires_at='2000-01-01T00:00:00.000Z'")
        .execute(fixture.database.pool())
        .await?;
    let reopened = Database::open(fixture._temporary.path().join("igor.db")).await?;
    let page = reopened.agent_sessions().list_managed(None, None).await?;
    let held = page.sessions.first().ok_or("held session")?;
    assert!(held.output_recovery_required);
    let peer = cleanup_config(&server)?;
    assert!(igor_daemon::recover_agent_session(&reopened, &peer, "restart").await?);
    assert_eq!(
        reopened
            .agent_sessions()
            .get(held.id)
            .await?
            .ok_or("pending session")?
            .phase,
        "observed"
    );
    assert!(
        reopened
            .agent_sessions()
            .claim_cleanup("restart", Duration::from_secs(30))
            .await?
            .is_none()
    );
    assert_eq!(server.state.lock().await.deleted, 0);
    // Even with matching session metadata, recovery must check the actual prompt bytes.
    {
        let mut state = server.state.lock().await;
        state.prompt.as_mut().ok_or("sent prompt")?["text"] = json!("foreign prompt body");
    }
    sqlx::raw_sql("DROP TRIGGER fail_agent_output_commit; UPDATE agent_sessions SET available_at='2000-01-01'")
        .execute(reopened.pool()).await?;
    assert!(igor_daemon::recover_agent_session(&reopened, &peer, "retry tampered history").await?);
    assert!(
        reopened
            .actions()
            .agent_report_output(fixture.request.report_run_id())
            .await?
            .is_none()
    );
    assert!(
        !server
            .state
            .lock()
            .await
            .calls
            .iter()
            .any(|call| call.method == "DELETE")
    );
    sqlx::query("UPDATE actions SET claim_expires_at='2000-01-01T00:00:00.000Z'")
        .execute(reopened.pool())
        .await?;
    let claim = reopened
        .actions()
        .claim_report("restarted report worker", Duration::from_secs(30))
        .await?
        .ok_or("report claim")?;
    let policy = ReportConfig {
        enabled: true,
        generator: igor_core::ReportGenerator::Opencode,
        ..ReportConfig::default()
    };
    assert!(matches!(
        reopened.actions().prepare_report(&claim, &policy).await?,
        ReportPreparation::Deferred
    ));
    assert_eq!(
        reopened.actions().report_runs(claim.record_id).await?.len(),
        1
    );
    Ok(())
}

#[tokio::test]
async fn failed_reservation_cannot_start_any_server_request() -> TestResult {
    let fixture = DurableFixture::new().await?;
    let server = Server::new(Fault::None).await?;
    let api = Arc::new(server.adapter()?);
    sqlx::raw_sql("CREATE TABLE session_commit_fault(project_id TEXT REFERENCES projects(id) DEFERRABLE INITIALLY DEFERRED);
        CREATE TRIGGER fail_session_reserve AFTER INSERT ON events WHEN NEW.kind='cleanup_state_changed' BEGIN INSERT INTO session_commit_fault VALUES('missing'); END;")
        .execute(fixture.database.pool()).await?;
    assert!(matches!(
        api.start_persisted_report(
            fixture.database.clone(),
            fixture.report.clone(),
            fixture.request.clone(),
            Duration::from_secs(30)
        )
        .await,
        Err(AgentError::SessionRecording)
    ));
    assert!(server.state.lock().await.calls.is_empty());
    assert!(
        fixture
            .database
            .agent_sessions()
            .for_report(fixture.request.report_run_id())
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn durable_heartbeat_covers_long_generation_and_cancelled_waiters_ack_cleanup() -> TestResult
{
    let fixture = DurableFixture::new().await?;
    let server = Server::new(Fault::DelayWait).await?;
    server.state.lock().await.journal_database = Some(fixture.database.clone());
    let api = Arc::new(server.adapter()?);
    let mut invocation = api
        .start_persisted_report(
            fixture.database.clone(),
            fixture.report.clone(),
            fixture.request.clone(),
            Duration::from_secs(3),
        )
        .await?;
    super::lifecycle::wait_state(&server, |state| {
        state.calls.iter().any(|call| call.path.ends_with("/wait"))
    })
    .await?;
    // Still outlive the initial resource lease, allowing disk/scheduler jitter
    // during full-workspace runs without making a 1s lease an ACK deadline.
    tokio::time::sleep(Duration::from_millis(3300)).await;
    let live:i64=sqlx::query_scalar("SELECT lease_expires_at>strftime('%Y-%m-%dT%H:%M:%fZ','now') FROM agent_sessions WHERE scope_json IS NOT NULL")
        .fetch_one(fixture.database.pool()).await?;
    assert_eq!(live, 1);
    invocation.cancel();
    let result = invocation.wait().await?;
    assert!(matches!(result.generation, Err(AgentError::Cancelled)));
    assert!(
        matches!(result.cleanup, igor_daemon::OpenCodeCleanup::Removed),
        "{result:?}"
    );
    assert_eq!(
        fixture
            .database
            .agent_sessions()
            .for_report(fixture.request.report_run_id())
            .await?
            .ok_or("intent")?
            .phase,
        "retired"
    );
    Ok(())
}

#[tokio::test]
async fn stolen_claim_aborts_old_generation_without_old_delete_or_ack() -> TestResult {
    let fixture = DurableFixture::new().await?;
    let server = Server::new(Fault::DelayWait).await?;
    server.state.lock().await.journal_database = Some(fixture.database.clone());
    let api = Arc::new(server.adapter()?);
    let mut invocation = api
        .clone()
        .start_persisted_report(
            fixture.database.clone(),
            fixture.report.clone(),
            fixture.request.clone(),
            Duration::from_secs(1),
        )
        .await?;
    super::lifecycle::wait_state(&server, |state| {
        state.calls.iter().any(|call| call.path.ends_with("/wait"))
    })
    .await?;
    let stored = fixture
        .database
        .agent_sessions()
        .for_report(fixture.request.report_run_id())
        .await?
        .ok_or("intent")?;
    let old = AgentSessionLease {
        claim: Claim {
            record_id: stored.id,
            lease_id: stored.lease_id.ok_or("lease")?,
            owner: stored.lease_owner.ok_or("owner")?,
            expires_at: stored.lease_expires_at.ok_or("expiry")?,
        },
        scope: stored.scope,
    };
    sqlx::query("UPDATE agent_sessions SET lease_expires_at='2000-01-01' WHERE id=?")
        .bind(old.claim.record_id.to_string())
        .execute(fixture.database.pool())
        .await?;
    let independent = Database::open(fixture._temporary.path().join("igor.db")).await?;
    let cleaner = independent
        .agent_sessions()
        .claim_cleanup("new cleanup owner", Duration::from_secs(30))
        .await?
        .ok_or("cleanup claim")?;
    let result = invocation.wait().await?;
    assert!(matches!(
        result.generation,
        Err(AgentError::SessionRecording)
    ));
    assert!(matches!(
        result.cleanup,
        igor_daemon::OpenCodeCleanup::Pending { .. }
    ));
    assert_eq!(server.state.lock().await.deleted, 0);
    let receipt = api
        .cleanup_persisted_session(independent.clone(), cleaner, Duration::from_secs(30))
        .await?;
    assert!(matches!(
        receipt.disposition,
        AgentSessionDisposition::Removed
    ));
    assert_eq!(server.state.lock().await.deleted, 1);
    assert!(
        independent
            .agent_sessions()
            .authorize(&old, AgentSessionEffect::Delete)
            .await
            .is_err()
    );
    assert!(
        independent
            .agent_sessions()
            .finish(
                &old,
                &AgentSessionReceipt {
                    creation_confirmed: true,
                    disposition: AgentSessionDisposition::Removed
                },
                Duration::ZERO
            )
            .await
            .is_err()
    );
    Ok(())
}
