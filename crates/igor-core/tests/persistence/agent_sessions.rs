use super::*;
use igor_core::{
    AgentContextDirectory, AgentRequest, AgentSessionDisposition, AgentSessionEffect,
    AgentSessionFailure, AgentSessionLease, AgentSessionReceipt, AgentSessionScope,
    load_report_prompt, stage_agent_report_context,
};

struct SessionFixture {
    family: FamilyFixture,
    report: igor_core::Claim<ActionId>,
    request: AgentRequest,
    scope: AgentSessionScope,
    _context: AgentContextDirectory,
}
impl SessionFixture {
    async fn new() -> Result<Self, Box<dyn Error>> {
        let (family, report) = super::report_ledger_cases::setup().await?;
        let prepared = super::report_ledger_cases::prepare(&family.database, &report).await?;
        let id = prepared.run_id().ok_or("run")?;
        let context = family
            .database
            .actions()
            .report_run(id)
            .await?
            .ok_or("stored run")?
            .context
            .ok_or("context")?;
        let prompt = load_report_prompt(prepared.project(), &super::report_actions::enabled())?;
        let base = family._database.path().join("contexts");
        fs::create_dir(&base)?;
        let directory =
            stage_agent_report_context(&base, report.record_id, id, &context, &prompt, None)?;
        let request = directory.agent_request(&prompt, None)?;
        let scope = scope(&request)?;
        Ok(Self {
            family,
            report,
            request,
            scope,
            _context: directory,
        })
    }
    async fn reserve(&self) -> Result<AgentSessionLease, Box<dyn Error>> {
        Ok(self
            .family
            .database
            .agent_sessions()
            .reserve_report(
                &self.report,
                &self.request,
                &self.scope,
                Duration::from_secs(30),
            )
            .await?)
    }
    async fn independent(&self) -> Result<Database, Box<dyn Error>> {
        Ok(Database::open(self.family._database.path().join("nested/igor.db")).await?)
    }
}
fn scope(request: &AgentRequest) -> Result<AgentSessionScope, Box<dyn Error>> {
    Ok(AgentSessionScope {
        schema_version: 1,
        action_id: request.action_id(),
        report_run_id: request.report_run_id(),
        binding: request.report_binding().ok_or("binding")?.clone(),
        endpoint: "http://127.0.0.1:4096/".into(),
        directory: "/server/report-only".into(),
        agent: "igor-report".into(),
        input_sha256: format!(
            "sha256:{:x}",
            sha2::Sha256::digest(request.serialized_report_input().ok_or("input")?)
        ),
        model: None,
    })
}
async fn expire_session(database: &Database, lease: &AgentSessionLease) -> TestResult {
    sqlx::query("UPDATE agent_sessions SET lease_expires_at='2000-01-01' WHERE id=?")
        .bind(lease.claim.record_id.to_string())
        .execute(database.pool())
        .await?;
    Ok(())
}
fn receipt(removed: bool, confirmed: bool) -> AgentSessionReceipt {
    AgentSessionReceipt {
        creation_confirmed: confirmed,
        disposition: if removed {
            AgentSessionDisposition::Removed
        } else {
            AgentSessionDisposition::Pending {
                error: AgentSessionFailure::Transport,
            }
        },
    }
}

#[tokio::test]
async fn operator_inventory_is_redacted_and_cleanup_uses_exact_scope_and_fence() -> TestResult {
    let fixture = SessionFixture::new().await?;
    let db = &fixture.family.database;
    let lease = fixture.reserve().await?;
    let id = lease.claim.record_id;
    let project = lease.scope.binding.project_id;
    let repo = db.agent_sessions();
    let page = repo.list_managed(Some(project), None).await?;
    assert_eq!(page.sessions.len(), 1);
    assert_eq!(page.sessions[0].id, id);
    assert!(page.next_after.is_none());
    let json = serde_json::to_string(&page)?;
    assert!(!json.contains(&lease.scope.endpoint));
    assert!(!json.contains("external_id"));
    assert!(!json.contains("lease_owner"));
    assert!(
        repo.list_managed(Some(project), Some(id))
            .await?
            .sessions
            .is_empty()
    );
    let other = ProjectId::new();
    assert!(
        repo.list_managed(Some(other), None)
            .await?
            .sessions
            .is_empty()
    );
    let duration = Duration::from_secs(30);
    let endpoints = [lease.scope.endpoint.clone()];
    assert!(
        repo.claim_cleanup_by_id(id, Some(project), "operator", duration, &endpoints)
            .await?
            .is_none()
    );
    repo.authorize(&lease, AgentSessionEffect::Create).await?;
    expire_session(db, &lease).await?;
    for (target, scope, peers) in [
        (
            igor_core::AgentSessionId::new(),
            Some(project),
            endpoints.as_slice(),
        ),
        (id, Some(other), endpoints.as_slice()),
        (id, Some(project), &[][..]),
    ] {
        assert!(
            repo.claim_cleanup_by_id(target, scope, "operator", duration, peers)
                .await?
                .is_none()
        );
    }
    let claimed = repo
        .claim_cleanup_by_id(id, Some(project), "operator", duration, &endpoints)
        .await?
        .ok_or("expired cleanup claim")?;
    assert_eq!(claimed.claim.record_id, id);
    assert!(
        repo.claim_cleanup_for_endpoints("automatic", duration, &endpoints)
            .await?
            .is_none()
    );
    assert!(
        repo.authorize(&lease, AgentSessionEffect::Cleanup)
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn agent_intent_commits_exact_scope_before_effects_and_survives_reopen() -> TestResult {
    let fixture = SessionFixture::new().await?;
    let database = &fixture.family.database;
    let lease = fixture.reserve().await?;
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM events WHERE kind='cleanup_state_changed'")
            .fetch_one(database.pool())
            .await?;
    assert_eq!(fixture.reserve().await?, lease);
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM events WHERE kind='cleanup_state_changed'"
        )
        .fetch_one(database.pool())
        .await?,
        count
    );
    let other = fixture.independent().await?;
    let initial = other
        .agent_sessions()
        .get(lease.claim.record_id)
        .await?
        .ok_or("intent")?;
    assert_eq!(initial.scope, fixture.scope);
    assert_eq!(initial.phase, "reserved");
    assert!(!initial.creation_started);
    let persisted: String = sqlx::query_scalar("SELECT scope_json FROM agent_sessions WHERE id=?")
        .bind(lease.claim.record_id.to_string())
        .fetch_one(other.pool())
        .await?;
    assert!(!persisted.contains("password"));
    assert!(!persisted.contains("report_prompt"));
    database
        .agent_sessions()
        .authorize(&lease, AgentSessionEffect::Create)
        .await?;
    assert_eq!(
        other
            .agent_sessions()
            .get(lease.claim.record_id)
            .await?
            .ok_or("intent")?
            .phase,
        "invoking"
    );
    let session = fixture.scope.session()?;
    database.agent_sessions().record(&lease, &session).await?;
    let after = other
        .agent_sessions()
        .get(lease.claim.record_id)
        .await?
        .ok_or("observed")?;
    assert!(after.creation_started && after.creation_confirmed);
    database.agent_sessions().record(&lease, &session).await?;
    database
        .agent_sessions()
        .authorize(&lease, AgentSessionEffect::Prompt)
        .await?;
    drop(other);
    let reopened = fixture.independent().await?;
    assert_eq!(
        reopened
            .agent_sessions()
            .get(lease.claim.record_id)
            .await?
            .ok_or("reopened")?
            .scope,
        fixture.scope
    );
    assert!(
        database
            .agent_sessions()
            .authorize(&lease, AgentSessionEffect::Create)
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn agent_reservation_rejects_wrong_scope_auth_and_stale_report_lease_without_rows()
-> TestResult {
    let fixture = SessionFixture::new().await?;
    let database = &fixture.family.database;
    let mut private_path = fixture.scope.clone();
    private_path.endpoint = "https://example.invalid/EXAMPLE_ONLY/".into();
    private_path.validate()?;
    assert!(!format!("{private_path:?}").contains("EXAMPLE_ONLY"));
    for endpoint in [
        "http://user:EXAMPLE_ONLY@127.0.0.1/",
        "https://example.invalid/?token=EXAMPLE_ONLY",
    ] {
        let mut scope = fixture.scope.clone();
        scope.endpoint = endpoint.into();
        assert!(
            database
                .agent_sessions()
                .reserve_report(
                    &fixture.report,
                    &fixture.request,
                    &scope,
                    Duration::from_secs(30)
                )
                .await
                .is_err()
        );
    }
    let mut wrong = fixture.scope.clone();
    wrong.binding.source_context_sha256 = format!("sha256:{}", "f".repeat(64));
    assert!(
        database
            .agent_sessions()
            .reserve_report(
                &fixture.report,
                &fixture.request,
                &wrong,
                Duration::from_secs(30)
            )
            .await
            .is_err()
    );
    super::report_ledger_cases::expire(database, &fixture.report).await?;
    assert!(fixture.reserve().await.is_err());
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM agent_sessions")
            .fetch_one(database.pool())
            .await?,
        0
    );
    Ok(())
}

#[tokio::test]
async fn agent_cleanup_claim_takeover_rejects_old_effects_ack_and_heartbeat() -> TestResult {
    let fixture = SessionFixture::new().await?;
    let database = &fixture.family.database;
    let old = fixture.reserve().await?;
    database
        .agent_sessions()
        .authorize(&old, AgentSessionEffect::Create)
        .await?;
    database
        .agent_sessions()
        .record(&old, &fixture.scope.session()?)
        .await?;
    expire_session(database, &old).await?;
    let other = fixture.independent().await?;
    let cleanup = other
        .agent_sessions()
        .claim_cleanup("new cleaner", Duration::from_secs(30))
        .await?
        .ok_or("cleanup")?;
    for effect in [
        AgentSessionEffect::Create,
        AgentSessionEffect::Prompt,
        AgentSessionEffect::Cleanup,
        AgentSessionEffect::Delete,
    ] {
        assert!(
            database
                .agent_sessions()
                .authorize(&old, effect)
                .await
                .is_err()
        );
    }
    assert!(
        database
            .agent_sessions()
            .record(&old, &fixture.scope.session()?)
            .await
            .is_err()
    );
    assert!(
        database
            .agent_sessions()
            .heartbeat(&old, Duration::from_secs(30))
            .await
            .is_err()
    );
    assert!(
        database
            .agent_sessions()
            .finish(&old, &receipt(true, true), Duration::ZERO)
            .await
            .is_err()
    );
    other
        .agent_sessions()
        .authorize(&cleanup, AgentSessionEffect::Delete)
        .await?;
    let done = other
        .agent_sessions()
        .finish(&cleanup, &receipt(true, false), Duration::ZERO)
        .await?;
    assert!(done.creation_confirmed);
    assert!(matches!(done.disposition, AgentSessionDisposition::Removed));
    assert_eq!(
        other
            .agent_sessions()
            .finish(&cleanup, &receipt(true, false), Duration::ZERO)
            .await?,
        done
    );
    assert!(
        other
            .agent_sessions()
            .finish(&cleanup, &receipt(false, false), Duration::ZERO)
            .await
            .is_err()
    );
    assert!(
        other
            .agent_sessions()
            .claim_cleanup("another", Duration::from_secs(30))
            .await?
            .is_none()
    );
    let stored = database
        .agent_sessions()
        .get(old.claim.record_id)
        .await?
        .ok_or("retired")?;
    assert_eq!(stored.phase, "retired");
    assert!(stored.lease_id.is_none());
    Ok(())
}

#[tokio::test]
async fn new_report_lease_uses_a_fresh_run_so_delayed_old_delete_cannot_hit_new_session()
-> TestResult {
    let fixture = SessionFixture::new().await?;
    let database = &fixture.family.database;
    let old = fixture.reserve().await?;
    database
        .agent_sessions()
        .authorize(&old, AgentSessionEffect::Create)
        .await?;
    database
        .agent_sessions()
        .record(&old, &fixture.scope.session()?)
        .await?;
    database
        .agent_sessions()
        .authorize(&old, AgentSessionEffect::Cleanup)
        .await?;
    database
        .agent_sessions()
        .authorize(&old, AgentSessionEffect::Delete)
        .await?;
    // The remote DELETE permit may already be in flight and cannot be revoked.
    let old_remote_target = fixture.scope.session()?.external_id().to_owned();
    super::report_ledger_cases::expire(database, &fixture.report).await?;
    let other = fixture.independent().await?;
    let report = other
        .actions()
        .claim_report("new report owner", Duration::from_secs(30))
        .await?
        .ok_or("report claim")?;
    assert!(
        sqlx::query("UPDATE report_runs SET lease_id=?,lease_owner=? WHERE id=?")
            .bind(report.lease_id.to_string())
            .bind(&report.owner)
            .bind(fixture.request.report_run_id().to_string())
            .execute(other.pool())
            .await
            .is_err()
    );
    let prepared = super::report_ledger_cases::prepare(&other, &report).await?;
    let run = prepared.run_id().ok_or("new run")?;
    assert_ne!(run, fixture.request.report_run_id());
    let context = other
        .actions()
        .report_run(run)
        .await?
        .ok_or("run")?
        .context
        .ok_or("context")?;
    let prompt = load_report_prompt(prepared.project(), &super::report_actions::enabled())?;
    let base = fixture.family._database.path().join("new-contexts");
    fs::create_dir(&base)?;
    let directory =
        stage_agent_report_context(&base, report.record_id, run, &context, &prompt, None)?;
    let request = directory.agent_request(&prompt, None)?;
    let new_scope = scope(&request)?;
    other
        .agent_sessions()
        .reserve_report(&report, &request, &new_scope, Duration::from_secs(30))
        .await?;
    assert_ne!(old_remote_target, new_scope.session()?.external_id());
    assert!(
        other
            .agent_sessions()
            .authorize(&old, AgentSessionEffect::Prompt)
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn uncertain_creation_never_becomes_terminal_from_missing_target_receipt() -> TestResult {
    let fixture = SessionFixture::new().await?;
    let database = &fixture.family.database;
    let lease = fixture.reserve().await?;
    database
        .agent_sessions()
        .authorize(&lease, AgentSessionEffect::Create)
        .await?;
    database
        .agent_sessions()
        .authorize(&lease, AgentSessionEffect::Cleanup)
        .await?;
    let result = database
        .agent_sessions()
        .finish(&lease, &receipt(true, false), Duration::ZERO)
        .await?;
    assert!(matches!(
        result.disposition,
        AgentSessionDisposition::Pending {
            error: AgentSessionFailure::CreationUnconfirmed
        }
    ));
    let other = fixture.independent().await?;
    let retry = other
        .agent_sessions()
        .claim_cleanup("retry", Duration::from_secs(30))
        .await?
        .ok_or("retry")?;
    assert_eq!(
        other
            .agent_sessions()
            .finish(&retry, &receipt(true, false), Duration::ZERO)
            .await?,
        result
    );
    assert_eq!(
        database
            .agent_sessions()
            .get(lease.claim.record_id)
            .await?
            .ok_or("still pending")?
            .phase,
        "retiring"
    );
    assert!(
        database
            .agent_sessions()
            .authorize(&lease, AgentSessionEffect::Create)
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn reservation_commit_failure_leaves_no_authorized_resource() -> TestResult {
    let fixture = SessionFixture::new().await?;
    let database = &fixture.family.database;
    sqlx::raw_sql("CREATE TABLE agent_commit_fault(project_id TEXT REFERENCES projects(id) DEFERRABLE INITIALLY DEFERRED);
        CREATE TRIGGER fail_agent_reservation AFTER INSERT ON events WHEN NEW.kind='cleanup_state_changed' BEGIN INSERT INTO agent_commit_fault VALUES('missing'); END;")
        .execute(database.pool()).await?;
    assert!(fixture.reserve().await.is_err());
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM agent_sessions")
            .fetch_one(database.pool())
            .await?,
        0
    );
    Ok(())
}

#[tokio::test]
async fn immutable_scope_and_retirement_cannot_be_reactivated_or_deleted() -> TestResult {
    let fixture = SessionFixture::new().await?;
    let database = &fixture.family.database;
    let lease = fixture.reserve().await?;
    for statement in [
        "UPDATE agent_sessions SET scope_json='{}' WHERE scope_json IS NOT NULL",
        "UPDATE agent_sessions SET external_session_id='ses_other' WHERE scope_json IS NOT NULL",
        "DELETE FROM agent_sessions WHERE scope_json IS NOT NULL",
    ] {
        assert!(
            sqlx::query(statement)
                .execute(database.pool())
                .await
                .is_err()
        );
    }
    database
        .agent_sessions()
        .finish(
            &lease,
            &AgentSessionReceipt {
                creation_confirmed: false,
                disposition: AgentSessionDisposition::NotRequired,
            },
            Duration::ZERO,
        )
        .await?;
    assert!(fixture.reserve().await.is_err());
    assert!(
        sqlx::query("UPDATE agent_sessions SET phase='reserved' WHERE scope_json IS NOT NULL")
            .execute(database.pool())
            .await
            .is_err()
    );
    assert!(
        sqlx::query("UPDATE agent_sessions SET cleanup_attempts=99 WHERE scope_json IS NOT NULL")
            .execute(database.pool())
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn independent_cleaners_claim_once_and_pending_ack_is_idempotent() -> TestResult {
    let fixture = SessionFixture::new().await?;
    let database = &fixture.family.database;
    let lease = fixture.reserve().await?;
    expire_session(database, &lease).await?;
    let other = fixture.independent().await?;
    let first = database.agent_sessions();
    let second = other.agent_sessions();
    let (a, b) = tokio::join!(
        first.claim_cleanup("a", Duration::from_secs(30)),
        second.claim_cleanup("b", Duration::from_secs(30))
    );
    let claims: Vec<_> = [a?, b?].into_iter().flatten().collect();
    assert_eq!(claims.len(), 1);
    let current = &claims[0];
    let pending = receipt(false, false);
    let result = database
        .agent_sessions()
        .finish(current, &pending, Duration::ZERO)
        .await?;
    assert_eq!(
        database
            .agent_sessions()
            .finish(current, &pending, Duration::ZERO)
            .await?,
        result
    );
    let next = other
        .agent_sessions()
        .claim_cleanup("new", Duration::from_secs(30))
        .await?
        .ok_or("next")?;
    assert!(
        database
            .agent_sessions()
            .finish(current, &pending, Duration::ZERO)
            .await
            .is_err()
    );
    assert_ne!(current.claim.lease_id, next.claim.lease_id);
    Ok(())
}

#[tokio::test]
async fn session_migration_preserves_legacy_unknowns_without_adoption() -> TestResult {
    let fixture = SessionFixture::new().await?;
    let database = &fixture.family.database;
    sqlx::raw_sql(concat!(
        include_str!("../support/remove_agent_report_replay.sql"),
        include_str!("../support/remove_agent_report_outputs.sql"),
        include_str!("../support/remove_agent_session_intents.sql")
    ))
    .execute(database.pool())
    .await?;
    let legacy = igor_core::AgentSessionId::new();
    sqlx::query("INSERT INTO agent_sessions(id,report_run_id,provider,external_session_id,cleanup_state) VALUES (?,?,'opencode','ses_legacy','pending')")
        .bind(legacy.to_string()).bind(fixture.request.report_run_id().to_string()).execute(database.pool()).await?;
    database.pool().close().await;
    let upgraded = fixture.independent().await?;
    assert_eq!(upgraded.schema_version().await?, 26);
    let unknown: (Option<String>, Option<i64>) =
        sqlx::query_as("SELECT scope_json,creation_started FROM agent_sessions WHERE id=?")
            .bind(legacy.to_string())
            .fetch_one(upgraded.pool())
            .await?;
    assert_eq!(unknown, (None, None));
    assert!(upgraded.agent_sessions().get(legacy).await?.is_none());
    assert!(
        upgraded
            .agent_sessions()
            .claim_cleanup("cleaner", Duration::from_secs(30))
            .await?
            .is_none()
    );
    assert!(
        sqlx::query("UPDATE agent_sessions SET scope_json='{}' WHERE id=?")
            .bind(legacy.to_string())
            .execute(upgraded.pool())
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn prepared_output_waits_for_retirement_then_rebinds_only_for_publication() -> TestResult {
    let fixture = SessionFixture::new().await?;
    let database = &fixture.family.database;
    let lease = fixture.reserve().await?;
    sqlx::query("UPDATE report_runs SET publication_phase='prepared',output_hash=?,output_size_bytes=4,prepared_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=?")
        .bind(format!("sha256:{}","a".repeat(64))).bind(fixture.request.report_run_id().to_string()).execute(database.pool()).await?;
    super::report_ledger_cases::expire(database, &fixture.report).await?;
    let other = fixture.independent().await?;
    let report = other
        .actions()
        .claim_report("publication recovery", Duration::from_secs(30))
        .await?
        .ok_or("claim")?;
    assert!(
        super::report_ledger_cases::prepare(&other, &report)
            .await
            .is_err()
    );
    let cleaner = other
        .agent_sessions()
        .claim_cleanup("retirement", Duration::from_secs(30))
        .await?
        .ok_or("cleanup")?;
    other
        .agent_sessions()
        .finish(
            &cleaner,
            &AgentSessionReceipt {
                creation_confirmed: false,
                disposition: AgentSessionDisposition::NotRequired,
            },
            Duration::ZERO,
        )
        .await?;
    let prepared = super::report_ledger_cases::prepare(&other, &report).await?;
    assert_eq!(prepared.run_id(), Some(fixture.request.report_run_id()));
    assert!(
        other
            .agent_sessions()
            .reserve_report(
                &report,
                &fixture.request,
                &fixture.scope,
                Duration::from_secs(30)
            )
            .await
            .is_err()
    );
    assert!(
        other
            .agent_sessions()
            .authorize(&lease, AgentSessionEffect::Create)
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn pi_report_journal_survives_reopen_and_rejects_divergence_and_stale_claims() -> TestResult {
    use igor_core::{
        AgentBackend, AgentModel, AgentOutput, CapturedAgentReport, PersistenceError,
        ValidatedAgentReport, validate_agent_markdown,
    };

    let fixture = SessionFixture::new().await?;
    let database = &fixture.family.database;
    let markdown = "# Résumé\r\n\r\nThe run completed.\r\n";
    let capture = |markdown: &str| -> Result<ValidatedAgentReport, Box<dyn Error>> {
        Ok(validate_agent_markdown(CapturedAgentReport::capture(
            &fixture.request,
            AgentBackend::Pi,
            AgentOutput {
                markdown: markdown.into(),
                model: Some(AgentModel::new(
                    "test-provider".into(),
                    "test-model".into(),
                )?),
                agent_version: Some("test-version".into()),
            },
        )?)?)
    };
    let output = capture(markdown)?;
    let actions = database.actions();
    actions
        .journal_agent_report(&fixture.report, &output)
        .await?;
    assert!(
        database
            .agent_sessions()
            .reserve_journaled_report(
                &fixture.report,
                &fixture.request,
                &fixture.scope,
                Duration::from_secs(30)
            )
            .await
            .is_err()
    );
    assert!(sqlx::query("INSERT OR REPLACE INTO agent_report_outputs(report_run_id,evidence_json,markdown) SELECT report_run_id,evidence_json,x'31' FROM agent_report_outputs")
        .execute(database.pool()).await.is_err());
    actions
        .journal_agent_report(&fixture.report, &capture(markdown)?)
        .await?;
    assert!(matches!(
        actions
            .journal_agent_report(&fixture.report, &capture("Different report prose.\n")?)
            .await,
        Err(PersistenceError::Conflict {
            entity: "agent report journal"
        })
    ));

    database.pool().close().await;
    let reopened = fixture.independent().await?;
    let run = fixture.request.report_run_id();
    let stored = reopened
        .actions()
        .agent_report_output(run)
        .await?
        .ok_or("journaled Pi output")?;
    assert_eq!(stored.markdown().as_bytes(), markdown.as_bytes());
    let evidence = stored.evidence();
    assert_eq!(evidence.schema_version, 1);
    assert_eq!(evidence.backend, AgentBackend::Pi);
    assert_eq!(evidence.action_id, fixture.report.record_id);
    assert_eq!(evidence.report_run_id, run);
    assert_eq!(evidence.binding, fixture.scope.binding);
    assert_eq!(evidence.input_sha256, fixture.scope.input_sha256);
    assert_eq!(evidence.output_size_bytes, markdown.len() as u64);
    assert_eq!(
        evidence.output_sha256,
        format!("sha256:{:x}", sha2::Sha256::digest(markdown.as_bytes()))
    );
    assert_eq!(evidence.requested_model, None);
    let observed = evidence.observed_model.as_ref().ok_or("observed model")?;
    assert_eq!(observed.provider, "test-provider");
    assert_eq!(observed.model, "test-model");
    assert_eq!(evidence.agent_version.as_deref(), Some("test-version"));

    super::report_ledger_cases::expire(&reopened, &fixture.report).await?;
    assert!(matches!(
        reopened
            .actions()
            .journal_agent_report(&fixture.report, &output)
            .await,
        Err(PersistenceError::Conflict {
            entity: "agent report journal"
        })
    ));
    Ok(())
}
