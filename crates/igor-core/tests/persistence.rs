use std::{
    collections::BTreeSet,
    error::Error,
    fs, io,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
    time::{Duration, Instant},
};

use igor_core::{
    ActionId, ActionRecord, ActionState, ArtifactRecord, ArtifactRole, AttemptId, AttemptSpec,
    AttemptState, CommandSpec, ConfigurationIdentity, ContainerCreate, ContainerFinish, Database,
    DatabaseOptions, DeliveryId, DeliveryRecord, DeliveryState, DockerContainerState,
    DockerExecutorSpec, DockerImageIdentity, EnvironmentPolicy, Event, EventId, EventKind,
    EventPayload, ExecutionClaim, ExecutionOutcome, ExecutorSpec, Family, FamilyFile, FamilyId,
    Generation, GenerationId, GenerationIdentity, GpuRequest, HostGpu, HostInventory,
    IntegrityCheck, JobId, JobSpec, JobState, NamedResourceMode, NamedResourceRequest,
    PersistenceError, PreparedFamily, ProcessExecutorSpec, ProcessIsolation, ProcessStart, Project,
    ProjectConfig, ProjectId, Resource, ResourceId, ResourceMode, ResultContract, ShellPolicy,
    SourceIdentity, SubmissionError, TransitionState, UnitReservation, build_family_generation,
    initialize_project, load_family_file, load_project_config,
};
use serde_json::json;
use sha2::Digest;
use sqlx::{Connection, Row, SqliteConnection, SqlitePool};
use tempfile::TempDir;
use tokio::sync::{Barrier, oneshot};

type TestResult = Result<(), Box<dyn Error>>;
#[path = "support/report_ledger.rs"]
mod report_ledger_schema;

async fn drop_report_ledger(database: &Database) -> TestResult {
    let present: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pragma_table_info('report_runs') WHERE name = 'action_id'",
    )
    .fetch_one(database.pool())
    .await?;
    if present != 0 {
        sqlx::raw_sql(report_ledger_schema::REMOVE_REPORT_LEDGER)
            .execute(database.pool())
            .await?;
    }
    Ok(())
}

#[path = "persistence/agent_sessions.rs"]
mod agent_session_cases;
#[path = "persistence/owned_failed_outputs.rs"]
mod owned_failed_outputs;
#[path = "persistence/report_actions.rs"]
mod report_actions;
#[path = "persistence/report_context.rs"]
mod report_context;
#[path = "persistence/report_execution.rs"]
mod report_execution;
#[path = "persistence/report_ledger.rs"]
mod report_ledger_cases;
#[path = "persistence/report_requests.rs"]
mod report_requests;
#[path = "persistence/report_retry.rs"]
mod report_retry;

async fn drop_repair_worktrees(database: &Database) -> TestResult {
    sqlx::raw_sql(
        "DROP TRIGGER repair_worktrees_recovery_guard;
        DROP TRIGGER repair_worktrees_action_insert_guard;
        DROP TRIGGER repair_worktrees_action_update_guard;
        DROP TRIGGER repair_worktrees_session_insert_guard;
        DROP TRIGGER repair_worktrees_session_update_guard;
        DROP TABLE repair_worktrees;",
    )
    .execute(database.pool())
    .await?;
    Ok(())
}

async fn drop_replacement_barrier(database: &Database) -> TestResult {
    drop_cleanup_evidence(database).await?;
    sqlx::raw_sql("DROP TABLE success_log_archive_preparations; DROP TRIGGER success_log_archive_identity_update; DROP TRIGGER success_log_archive_identity_delete; DROP TABLE success_log_archives;")
        .execute(database.pool()).await?;
    sqlx::raw_sql("DROP TRIGGER superseded_cleanup_insert_guard; DROP TRIGGER superseded_cleanup_identity_update; DROP TRIGGER superseded_cleanup_identity_delete; DROP TABLE superseded_cleanup_intents;")
        .execute(database.pool()).await?;
    sqlx::raw_sql(
        "DROP TRIGGER artifacts_replacement_update;
        DROP TRIGGER artifacts_replacement_delete;
        DROP VIEW successful_current_generations;",
    )
    .execute(database.pool())
    .await?;
    Ok(())
}

async fn drop_cleanup_evidence(database: &Database) -> TestResult {
    drop_report_ledger(database).await?;
    sqlx::raw_sql("DROP TABLE IF EXISTS owned_output_discovery; DROP TABLE IF EXISTS owned_output_manifest; DROP TABLE IF EXISTS owned_output_namespaces; DELETE FROM _sqlx_migrations WHERE version = 22;").execute(database.pool()).await?;
    sqlx::raw_sql("DROP TRIGGER IF EXISTS retired_failed_tails_immutable; DROP TRIGGER IF EXISTS retired_failed_tails_preserved; DROP TRIGGER IF EXISTS retired_failed_tails_replacement_guard; DROP TABLE IF EXISTS failed_log_retirements; DELETE FROM _sqlx_migrations WHERE version = 21;")
        .execute(database.pool()).await?;
    sqlx::raw_sql("DROP TABLE cleanup_tombstones; DROP TABLE failed_cleanup_intents;")
        .execute(database.pool())
        .await?;
    Ok(())
}

fn missing(message: &'static str) -> io::Error {
    io::Error::other(message)
}

async fn database() -> Result<(TempDir, Database), Box<dyn Error>> {
    let directory = tempfile::tempdir()?;
    let database = Database::open(directory.path().join("nested/igor.db")).await?;
    Ok((directory, database))
}

fn project() -> Project {
    Project {
        id: ProjectId::new(),
        name: "research".into(),
        root: PathBuf::from("/tmp/research"),
        config_path: PathBuf::from("/tmp/research/.igor/project.toml"),
    }
}

fn job(project_id: ProjectId) -> JobSpec {
    JobSpec {
        id: JobId::new(),
        project_id,
        name: "experiment".into(),
        command: CommandSpec {
            program: "true".into(),
            args: Vec::new(),
            cwd: PathBuf::from("/tmp"),
            shell: ShellPolicy::Direct,
            environment: EnvironmentPolicy::default(),
        },
        executor: Default::default(),
        resources: Default::default(),
        retry: Default::default(),
        family: None,
    }
}

fn event(kind: EventKind, data: serde_json::Value) -> Result<Event, Box<dyn Error>> {
    Ok(Event::new(
        EventId::new(),
        kind,
        EventPayload::new(kind, 1, data)?,
    )?)
}

fn attempt(job: &JobSpec, sequence: u32) -> Result<AttemptSpec, Box<dyn Error>> {
    Ok(AttemptSpec::from_job(
        AttemptId::new(),
        sequence,
        job,
        SourceIdentity::SnapshotDigest("0123456789abcdef".into()),
        ConfigurationIdentity {
            project_digest: "sha256:project".into(),
            job_digest: "sha256:job".into(),
            contents: Vec::new(),
        },
        ResultContract {
            owned_namespace: None,
            failed_full_logs: None,
            compress_success_logs: None,
            failed_artifact_retention: None,
            superseded_artifact_retention: None,
            schema_version: 1,
            extractor: None,
            publication_root: None,
            failed_log_tail_kb: None,
        },
    )?)
}

async fn insert_project_job(database: &Database) -> Result<(Project, JobSpec), Box<dyn Error>> {
    let project = project();
    database.projects().insert(&project).await?;
    let job = job(project.id);
    database
        .jobs()
        .insert_job_with_event(
            &job,
            10,
            &event(EventKind::JobSubmitted, json!({"source": "test"}))?,
        )
        .await?;
    Ok((project, job))
}

async fn synchronize_test_inventory(
    database: &Database,
    max_concurrent_jobs: u32,
    gpus: Vec<HostGpu>,
) -> Result<(), Box<dyn Error>> {
    database
        .resources()
        .synchronize_inventory(&HostInventory {
            detected_cpu_threads: 8,
            cpu_threads: 8,
            detected_memory_bytes: 16_000,
            memory_bytes: 16_000,
            max_concurrent_jobs,
            gpus,
            gpu_inventory_authoritative: true,
            named_resources: vec!["scratch".into()],
        })
        .await?;
    Ok(())
}

async fn claimed_docker_execution(
    database: &Database,
    project_id: ProjectId,
    owner: &str,
) -> Result<(ExecutionClaim, ContainerCreate), Box<dyn Error>> {
    let (claim, container) = claim_docker_execution(database, project_id, owner).await?;
    database
        .jobs()
        .record_container_created(&claim, &container)
        .await?;
    Ok((claim, container))
}

async fn claim_docker_execution(
    database: &Database,
    project_id: ProjectId,
    owner: &str,
) -> Result<(ExecutionClaim, ContainerCreate), Box<dyn Error>> {
    let mut docker_job = job(project_id);
    docker_job.resources.mode = ResourceMode::Shared;
    docker_job.executor = ExecutorSpec::Docker(DockerExecutorSpec {
        image: "example/image:tag".into(),
        digest: None,
        workdir: Some(PathBuf::from("/workspace")),
        mounts: Vec::new(),
        remove_container: true,
    });
    let docker_attempt = attempt(&docker_job, 1)?;
    database
        .jobs()
        .submit(
            &docker_job,
            &docker_attempt,
            0,
            &event(EventKind::JobSubmitted, json!({}))?,
            &event(EventKind::AttemptCreated, json!({}))?,
        )
        .await?;
    let claim = database
        .jobs()
        .claim_execution(owner, Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("Docker execution was not claimed"))?;
    let container = ContainerCreate {
        container_id: format!("container-{}", claim.attempt.spec.id()),
        container_name: format!("igor-{}", claim.attempt.spec.id()),
        image: DockerImageIdentity {
            reference: "example/image:tag".into(),
            image_id: format!("sha256:{}", "a".repeat(64)),
        },
        stdout_path: PathBuf::from("/tmp/igor/docker.stdout"),
        stderr_path: PathBuf::from("/tmp/igor/docker.stderr"),
    };
    Ok((claim, container))
}

#[tokio::test]
async fn empty_database_upgrades_to_checksummed_latest_schema() -> TestResult {
    let (_directory, database) = database().await?;
    let expected_tables: BTreeSet<String> = [
        "_sqlx_migrations",
        "actions",
        "agent_report_outcomes",
        "agent_report_outputs",
        "agent_sessions",
        "artifacts",
        "attempts",
        "attempt_containers",
        "attempt_units",
        "attempt_processes",
        "deliveries",
        "events",
        "failed_log_tails",
        "failed_cleanup_intents",
        "failed_log_retirements",
        "cleanup_tombstones",
        "families",
        "generations",
        "jobs",
        "metrics",
        "metric_documents",
        "metric_selections",
        "owned_output_discovery",
        "owned_output_manifest",
        "owned_output_namespaces",
        "project_aliases",
        "projects",
        "recoveries",
        "repair_worktrees",
        "report_runs",
        "resource_leases",
        "resources",
        "success_log_archives",
        "success_log_archive_preparations",
        "superseded_cleanup_intents",
    ]
    .into_iter()
    .map(String::from)
    .collect();
    let tables: BTreeSet<String> = sqlx::query_scalar(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
    )
    .fetch_all(database.pool())
    .await?
    .into_iter()
    .collect();
    assert_eq!(tables, expected_tables);
    let expected_indexes: BTreeSet<String> = [
        "actions_lease_idx",
        "actions_pending_idx",
        "agent_sessions_cleanup_idx",
        "artifacts_attempt_idx",
        "artifacts_lifecycle_idx",
        "attempt_containers_state_idx",
        "attempts_job_lookup_idx",
        "deliveries_lease_idx",
        "deliveries_pending_idx",
        "events_attempt_stream_idx",
        "events_job_stream_idx",
        "events_project_stream_idx",
        "jobs_generation_idx",
        "jobs_queue_order_idx",
        "metrics_attempt_idx",
        "metric_selections_split_metric_idx",
        "recoveries_attempt_idx",
        "repair_worktrees_cleanup_idx",
        "report_runs_generation_idx",
        "report_runs_action_idx",
        "report_runs_output_idx",
        "report_runs_prepared_idx",
        "resource_leases_expiry_idx",
        "resource_leases_job_idx",
        "resource_leases_resource_idx",
    ]
    .into_iter()
    .map(String::from)
    .collect();
    let indexes: BTreeSet<String> = sqlx::query_scalar(
        "SELECT name FROM sqlite_master WHERE type = 'index' AND name NOT LIKE 'sqlite_%'",
    )
    .fetch_all(database.pool())
    .await?
    .into_iter()
    .collect();
    assert!(expected_indexes.is_subset(&indexes));

    let ledger = sqlx::query(
        "SELECT version, success, length(checksum) AS checksum_length FROM _sqlx_migrations ORDER BY version",
    )
    .fetch_all(database.pool())
    .await?;
    assert_eq!(ledger.len(), 26);
    for (index, row) in ledger.iter().enumerate() {
        assert_eq!(row.get::<i64, _>("version"), (index + 1) as i64);
        assert!(row.get::<bool, _>("success"));
        assert_eq!(row.get::<i64, _>("checksum_length"), 48);
    }
    database.integrity_check(IntegrityCheck::Quick).await?;
    database.integrity_check(IntegrityCheck::Full).await?;
    Ok(())
}

#[tokio::test]
async fn version_one_fixture_upgrades_and_preserves_ledger_checksum() -> TestResult {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("fixture.db");
    let url = format!("sqlite://{}?mode=rwc", path.display());
    let pool = SqlitePool::connect(&url).await?;
    let fixture = sqlx::migrate::Migrator::new(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/migrations-v1"),
    )
    .await?;
    fixture.run(&pool).await?;
    sqlx::query("INSERT INTO projects (id, name, root_path, config_path) VALUES ('00000000-0000-0000-0000-000000000001', 'fixture', '/fixture', '/fixture/config')")
        .execute(&pool).await?;
    sqlx::query("INSERT INTO projects (id, name, root_path, config_path) VALUES ('00000000-0000-0000-0000-000000000006', 'legacy-duplicate', '/fixture', '/fixture/config')")
        .execute(&pool).await?;
    sqlx::query("INSERT INTO families (id, project_id, name) VALUES ('00000000-0000-0000-0000-000000000002', '00000000-0000-0000-0000-000000000001', 'fixture-family')")
        .execute(&pool).await?;
    sqlx::query("INSERT INTO generations (id, family_id, project_id, generation_number, source_revision, protocol_digest, spec_json) VALUES ('00000000-0000-0000-0000-000000000003', '00000000-0000-0000-0000-000000000002', '00000000-0000-0000-0000-000000000001', 1, 'revision', 'digest', '{}')")
        .execute(&pool).await?;
    sqlx::query("INSERT INTO jobs (id, project_id, family_id, generation_id, name, state, submission_order, spec_json) VALUES ('00000000-0000-0000-0000-000000000004', '00000000-0000-0000-0000-000000000001', '00000000-0000-0000-0000-000000000002', '00000000-0000-0000-0000-000000000003', 'fixture-job', 'queued', 1, '{}')")
        .execute(&pool).await?;
    sqlx::query(
        "UPDATE jobs SET submission_order = -2 WHERE id = '00000000-0000-0000-0000-000000000004'",
    )
    .execute(&pool)
    .await?;
    sqlx::query("INSERT INTO jobs (id, project_id, name, state, submission_order, spec_json) VALUES ('00000000-0000-0000-0000-000000000008', '00000000-0000-0000-0000-000000000001', 'later-fixture-job', 'queued', -1, '{}')")
        .execute(&pool).await?;
    sqlx::query("INSERT INTO attempts (id, job_id, project_id, sequence, state, spec_json) VALUES ('00000000-0000-0000-0000-000000000005', '00000000-0000-0000-0000-000000000004', '00000000-0000-0000-0000-000000000001', 1, 'pending', '{}')")
        .execute(&pool).await?;
    pool.close().await;

    let database = Database::open(&path).await?;
    let versions: Vec<i64> =
        sqlx::query_scalar("SELECT version FROM _sqlx_migrations WHERE success ORDER BY version")
            .fetch_all(database.pool())
            .await?;
    assert_eq!(
        versions,
        vec![
            1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24,
            25, 26
        ]
    );
    let checksum: Vec<u8> =
        sqlx::query_scalar("SELECT checksum FROM _sqlx_migrations WHERE version = 1")
            .fetch_one(database.pool())
            .await?;
    assert_eq!(checksum.len(), 48);
    let names: Vec<String> = sqlx::query_scalar(
        "SELECT projects.name FROM projects
         JOIN families ON families.project_id = projects.id
         JOIN generations ON generations.family_id = families.id
         JOIN jobs ON jobs.generation_id = generations.id
         JOIN attempts ON attempts.job_id = jobs.id",
    )
    .fetch_all(database.pool())
    .await?;
    assert_eq!(names, vec!["fixture"]);
    let projects: i64 = sqlx::query_scalar("SELECT count(*) FROM projects")
        .fetch_one(database.pool())
        .await?;
    assert_eq!(projects, 2);
    let paths: Vec<(String, String)> =
        sqlx::query_as("SELECT root_path, config_path FROM projects ORDER BY created_at, id")
            .fetch_all(database.pool())
            .await?;
    assert_eq!(paths[0], ("/fixture".into(), "/fixture/config".into()));
    assert_eq!(paths[1], ("/fixture".into(), "/fixture/config".into()));
    let aliases: i64 = sqlx::query_scalar("SELECT count(*) FROM project_aliases")
        .fetch_one(database.pool())
        .await?;
    assert_eq!(aliases, 1);
    let duplicate_root = sqlx::query("INSERT INTO projects (id, name, root_path, config_path) VALUES ('00000000-0000-0000-0000-000000000007', 'duplicate-root', '/fixture', '/other/config')")
        .execute(database.pool())
        .await;
    assert!(duplicate_root.is_err());
    let job_ids: Vec<String> = sqlx::query_scalar("SELECT id FROM jobs ORDER BY submission_order")
        .fetch_all(database.pool())
        .await?;
    assert_eq!(
        job_ids,
        [
            "00000000-0000-0000-0000-000000000004",
            "00000000-0000-0000-0000-000000000008"
        ]
    );
    Ok(())
}

#[tokio::test]
async fn repositories_round_trip_and_events_are_append_only() -> TestResult {
    let (_directory, database) = database().await?;
    let (project, job) = insert_project_job(&database).await?;
    assert_eq!(database.projects().get(project.id).await?, Some(project));
    let family = Family {
        id: FamilyId::new(),
        project_id: job.project_id,
        name: "baseline-comparison".into(),
    };
    database.families().insert_family(&family).await?;
    assert_eq!(
        database.families().get_family(family.id).await?,
        Some(family.clone())
    );
    let generation = Generation {
        family_id: family.id,
        identity: GenerationIdentity {
            id: GenerationId::new(),
            number: 1,
            source_revision: "0123456789abcdef".into(),
            protocol_digest: "sha256:protocol".into(),
        },
        spec: json!({"schema_version": 1}),
    };
    database.families().insert_generation(&generation).await?;
    assert_eq!(
        database
            .families()
            .get_generation(generation.identity.id)
            .await?,
        Some(generation)
    );
    let stored = database
        .jobs()
        .get_job(job.id)
        .await?
        .ok_or_else(|| missing("job missing"))?;
    assert_eq!(stored.spec, job);
    assert_eq!(stored.state, JobState::Queued);

    let attempt = attempt(&job, 1)?;
    database
        .jobs()
        .insert_attempt_with_event(
            &attempt,
            &event(EventKind::AttemptCreated, json!({"sequence": 1}))?,
        )
        .await?;
    let stored_attempt = database
        .jobs()
        .get_attempt(attempt.id())
        .await?
        .ok_or_else(|| missing("attempt missing"))?;
    assert_eq!(stored_attempt.spec, attempt);
    assert_eq!(stored_attempt.state, AttemptState::Pending);
    let attempt_event = Event::new(
        EventId::new(),
        EventKind::AttemptStateChanged,
        EventPayload::new(
            EventKind::AttemptStateChanged,
            1,
            json!({"from": "pending", "to": "starting"}),
        )?,
    )?;
    database
        .jobs()
        .transition_attempt(attempt.id(), AttemptState::Starting, &attempt_event)
        .await?;
    assert_eq!(
        database
            .jobs()
            .get_attempt(attempt.id())
            .await?
            .ok_or_else(|| missing("transitioned attempt missing"))?
            .state,
        AttemptState::Starting
    );

    for (index, role) in [
        ArtifactRole::Metrics,
        ArtifactRole::Model,
        ArtifactRole::Checkpoint,
        ArtifactRole::Figure,
        ArtifactRole::Log,
        ArtifactRole::CrashDump,
        ArtifactRole::Report,
        ArtifactRole::Other("custom-scientific-output".into()),
    ]
    .into_iter()
    .enumerate()
    {
        let artifact = ArtifactRecord {
            id: uuid::Uuid::new_v4(),
            attempt_id: attempt.id(),
            path: format!("artifact-{index}"),
            role,
            sha256: Some(format!("digest-{index}")),
            size_bytes: None,
            state: igor_core::ArtifactPublicationState::Published,
            lifecycle: igor_core::ArtifactLifecycleState::Published,
            diagnosis_required: false,
            metadata: json!({"index": index}),
        };
        database.artifacts().insert(&artifact).await?;
        assert_eq!(database.artifacts().get(artifact.id).await?, Some(artifact));
    }

    let event = Event::new(
        EventId::new(),
        EventKind::JobSubmitted,
        EventPayload::new(EventKind::JobSubmitted, 1, json!({"source": "test"}))?,
    )?;
    database
        .events()
        .append(job.project_id, Some(job.id), None, &event)
        .await?;
    assert_eq!(database.events().for_job(job.id).await?.len(), 4);
    let update = sqlx::query("UPDATE events SET occurred_at = occurred_at WHERE id = ?")
        .bind(event.id.to_string())
        .execute(database.pool())
        .await;
    assert!(update.is_err());
    assert!(
        sqlx::query("DELETE FROM jobs WHERE id = ?")
            .bind(job.id.to_string())
            .execute(database.pool())
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_claims_and_resource_ownership_are_exclusive() -> TestResult {
    let (_directory, database) = database().await?;
    let (project, first_job) = insert_project_job(&database).await?;
    let action = ActionRecord {
        id: ActionId::new(),
        project_id: project.id,
        kind: "extract_metrics".into(),
        state: ActionState::Pending,
        spec: json!({"version": 1}),
        idempotency_key: "action-1".into(),
    };
    database.actions().insert(&action).await?;
    let delivery = DeliveryRecord {
        id: DeliveryId::new(),
        project_id: project.id,
        channel: "local".into(),
        state: DeliveryState::Pending,
        payload: json!({"message": "ready"}),
        idempotency_key: "delivery-1".into(),
    };
    database.deliveries().insert(&delivery, None).await?;
    let resource = Resource {
        id: ResourceId::new(),
        name: "gpu-0".into(),
        kind: "gpu".into(),
        capacity: 1,
        metadata: json!({}),
    };
    database.resources().insert(&resource).await?;

    let barrier = Arc::new(Barrier::new(3));
    let mut handles = Vec::new();
    for owner in ["worker-a", "worker-b"] {
        let database = database.clone();
        let barrier = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            database
                .jobs()
                .claim_queued(owner, Duration::from_secs(30))
                .await
        }));
    }
    barrier.wait().await;
    let mut job_claims = 0;
    for handle in handles {
        if handle.await??.is_some() {
            job_claims += 1;
        }
    }
    assert_eq!(job_claims, 1);

    let actions = database.actions();
    let (action_a, action_b) = tokio::join!(
        actions.claim_pending("a", Duration::from_secs(30)),
        actions.claim_pending("b", Duration::from_secs(30)),
    );
    assert_eq!(
        usize::from(action_a?.is_some()) + usize::from(action_b?.is_some()),
        1
    );
    let action_payload: serde_json::Value = serde_json::from_str(
        &sqlx::query_scalar::<_, String>(
            "SELECT payload_json FROM events WHERE kind = 'action_state_changed'",
        )
        .fetch_one(database.pool())
        .await?,
    )?;
    assert_eq!(action_payload["data"]["entity"], "action");
    assert_eq!(action_payload["data"]["record_id"], action.id.to_string());
    let deliveries = database.deliveries();
    let (delivery_a, delivery_b) = tokio::join!(
        deliveries.claim_pending("a", Duration::from_secs(30)),
        deliveries.claim_pending("b", Duration::from_secs(30)),
    );
    assert_eq!(
        usize::from(delivery_a?.is_some()) + usize::from(delivery_b?.is_some()),
        1
    );
    let delivery_payload: serde_json::Value = serde_json::from_str(
        &sqlx::query_scalar::<_, String>(
            "SELECT payload_json FROM events WHERE kind = 'delivery_state_changed'",
        )
        .fetch_one(database.pool())
        .await?,
    )?;
    assert_eq!(delivery_payload["data"]["entity"], "delivery");
    assert_eq!(
        delivery_payload["data"]["record_id"],
        delivery.id.to_string()
    );
    let resource_job = job(project.id);
    database
        .jobs()
        .insert_job_with_event(
            &resource_job,
            10,
            &event(EventKind::JobSubmitted, json!({"source": "test"}))?,
        )
        .await?;
    let resources = database.resources();
    let (lease_a, lease_b) = tokio::join!(
        resources.acquire(resource.id, first_job.id, "a", 1, Duration::from_secs(30)),
        resources.acquire(
            resource.id,
            resource_job.id,
            "b",
            1,
            Duration::from_secs(30)
        ),
    );
    assert_eq!(
        usize::from(lease_a?.is_some()) + usize::from(lease_b?.is_some()),
        1
    );
    Ok(())
}

#[tokio::test]
async fn supervisor_action_claims_retry_and_recover_with_fenced_leases() -> TestResult {
    let (_directory, database) = database().await?;
    let (project, _) = insert_project_job(&database).await?;
    let action = ActionRecord {
        id: ActionId::new(),
        project_id: project.id,
        kind: "send_notification".into(),
        state: ActionState::Pending,
        spec: json!({"status": "succeeded"}),
        idempotency_key: "notification-action-test".into(),
    };
    database.actions().insert(&action).await?;
    let claimed = database
        .actions()
        .claim_pending("supervisor-a", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("action was not claimed"))?;
    let work = database
        .actions()
        .claimed(&claimed)
        .await?
        .ok_or_else(|| missing("claimed action was not loaded"))?;
    assert_eq!(work.action.spec, action.spec);
    assert_eq!(work.attempts, 1);
    database
        .actions()
        .heartbeat(&claimed, Duration::from_secs(30))
        .await?;
    sqlx::query("UPDATE actions SET claim_expires_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-1 second') WHERE id = ?")
        .bind(action.id.to_string()).execute(database.pool()).await?;
    let recovered = database
        .actions()
        .claim_pending("supervisor-b", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("expired action was not reclaimed"))?;
    assert_eq!(recovered.record_id, action.id);
    assert_ne!(recovered.lease_id, claimed.lease_id);
    assert!(database.actions().claimed(&claimed).await?.is_none());
    assert!(database.actions().succeed(&claimed).await.is_err());
    assert_eq!(
        database
            .actions()
            .claimed(&recovered)
            .await?
            .ok_or_else(|| missing("recovered action missing"))?
            .attempts,
        2
    );
    let policy = igor_core::RetryPolicy {
        max_attempts: 3,
        initial_delay_seconds: 1,
        max_delay_seconds: 2,
        multiplier: 2,
    };
    database
        .actions()
        .retry(&recovered, &policy, "temporary_failure")
        .await?;
    assert!(
        database
            .actions()
            .claim_pending("supervisor-c", Duration::from_secs(30))
            .await?
            .is_none()
    );
    sqlx::query("UPDATE actions SET available_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-1 second') WHERE id = ?")
        .bind(action.id.to_string()).execute(database.pool()).await?;
    let third = database
        .actions()
        .claim_pending("supervisor-c", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("action retry was not claimed"))?;
    database
        .actions()
        .retry(&third, &policy, "exhausted")
        .await?;
    let (state, claim, attempts): (String, Option<String>, i64) =
        sqlx::query_as("SELECT state, claim_id, attempts FROM actions WHERE id = ?")
            .bind(action.id.to_string())
            .fetch_one(database.pool())
            .await?;
    assert_eq!(state, "failed");
    assert!(claim.is_none());
    assert_eq!(attempts, 3);
    assert!(
        database
            .actions()
            .claim_pending("supervisor-d", Duration::from_secs(30))
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn terminal_attempt_enqueues_notification_and_delivery_atomically() -> TestResult {
    let (_directory, database) = database().await?;
    synchronize_test_inventory(&database, 1, Vec::new()).await?;
    let project = project();
    database.projects().insert(&project).await?;
    let job = job(project.id);
    let attempt = attempt(&job, 1)?;
    database
        .jobs()
        .submit(
            &job,
            &attempt,
            0,
            &event(EventKind::JobSubmitted, json!({}))?,
            &event(EventKind::AttemptCreated, json!({}))?,
        )
        .await?;
    let claim = database
        .jobs()
        .claim_execution("worker", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("job not claimed"))?;
    database
        .jobs()
        .finish_execution(
            &claim,
            &ExecutionOutcome {
                state: AttemptState::Failed,
                exit_code: Some(7),
                term_signal: None,
                error: None,
            },
        )
        .await?;
    let extractor = ActionRecord {
        id: ActionId::new(),
        project_id: project.id,
        kind: "extract_metrics".into(),
        state: ActionState::Pending,
        spec: json!({}),
        idempotency_key: "future-extractor".into(),
    };
    database.actions().insert(&extractor).await?;
    let action = database
        .actions()
        .claim_notification("supervisor", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("terminal notification action missing"))?;
    let work = database
        .actions()
        .claimed(&action)
        .await?
        .ok_or_else(|| missing("notification claim missing"))?;
    assert_eq!(work.action.kind, "send_notification");
    assert_eq!(
        database
            .actions()
            .claim_pending("future-extractor", Duration::from_secs(30))
            .await?
            .ok_or_else(|| missing("extractor action missing"))?
            .record_id,
        extractor.id
    );
    assert_eq!(work.job_id, Some(job.id));
    assert_eq!(work.attempt_id, Some(attempt.id()));
    assert_eq!(work.action.spec["exit_code"], 7);
    let event_id: igor_core::EventId = work.action.spec["event_id"]
        .as_str()
        .ok_or_else(|| missing("notification event missing"))?
        .parse()?;
    let delivery = DeliveryRecord {
        id: DeliveryId::new(),
        project_id: project.id,
        channel: "telegram".into(),
        state: DeliveryState::Pending,
        payload: work.action.spec,
        idempotency_key: "terminal-delivery".into(),
    };
    database
        .actions()
        .enqueue_notification(&action, &delivery, event_id)
        .await?;
    assert!(
        database
            .actions()
            .enqueue_notification(&action, &delivery, event_id)
            .await
            .is_err()
    );
    let local = DeliveryRecord {
        id: DeliveryId::new(),
        project_id: project.id,
        channel: "local".into(),
        state: DeliveryState::Pending,
        payload: json!({}),
        idempotency_key: "future-local".into(),
    };
    database.deliveries().insert(&local, None).await?;
    let claimed = database
        .deliveries()
        .claim_telegram("supervisor", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("terminal delivery missing"))?;
    let pending = database
        .deliveries()
        .claimed(&claimed)
        .await?
        .ok_or_else(|| missing("delivery claim missing"))?;
    assert_eq!(pending.delivery.payload["job_id"], job.id.to_string());
    let retry = igor_core::RetryPolicy {
        max_attempts: 2,
        initial_delay_seconds: 1,
        max_delay_seconds: 3,
        multiplier: 2,
    };
    database
        .deliveries()
        .retry(
            &claimed,
            &retry,
            "telegram_rate_limited",
            Some(Duration::from_secs(3)),
        )
        .await?;
    assert!(
        database
            .deliveries()
            .claim_telegram("other", Duration::from_secs(30))
            .await?
            .is_none()
    );
    sqlx::query("UPDATE deliveries SET available_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-1 second') WHERE id = ?")
        .bind(delivery.id.to_string()).execute(database.pool()).await?;
    let reclaimed = database
        .deliveries()
        .claim_telegram("other", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("delivery retry missing"))?;
    assert!(database.deliveries().delivered(&claimed).await.is_err());
    database.deliveries().delivered(&reclaimed).await?;
    let state: String = sqlx::query_scalar("SELECT state FROM deliveries WHERE id = ?")
        .bind(delivery.id.to_string())
        .fetch_one(database.pool())
        .await?;
    assert_eq!(state, "delivered");
    let first = database
        .deliveries()
        .claim_pending("future-local", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("local delivery missing"))?;
    assert_eq!(first.record_id, local.id);
    // The external receiver may have accepted this first send before the supervisor crashed.
    sqlx::query("UPDATE deliveries SET claim_expires_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-1 second') WHERE id = ?")
        .bind(local.id.to_string()).execute(database.pool()).await?;
    let replacement = database
        .deliveries()
        .claim_pending("restarted", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("expired delivery not reclaimed"))?;
    assert_eq!(replacement.record_id, local.id);
    assert_ne!(replacement.lease_id, first.lease_id);
    assert!(database.deliveries().delivered(&first).await.is_err());
    database.deliveries().delivered(&replacement).await?;
    Ok(())
}

#[tokio::test]
async fn notification_enqueue_waits_for_external_writer_and_fences_stale_claim() -> TestResult {
    let (directory, database) = database().await?;
    synchronize_test_inventory(&database, 1, Vec::new()).await?;
    let project = project();
    database.projects().insert(&project).await?;
    let job = job(project.id);
    let attempt = attempt(&job, 1)?;
    database
        .jobs()
        .submit(
            &job,
            &attempt,
            0,
            &event(EventKind::JobSubmitted, json!({}))?,
            &event(EventKind::AttemptCreated, json!({}))?,
        )
        .await?;
    let execution = database
        .jobs()
        .claim_execution("worker", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("job not claimed"))?;
    database
        .jobs()
        .finish_execution(
            &execution,
            &ExecutionOutcome {
                state: AttemptState::Failed,
                exit_code: Some(7),
                term_signal: None,
                error: None,
            },
        )
        .await?;
    let stale = database
        .actions()
        .claim_notification("old-supervisor", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("notification action missing"))?;
    sqlx::query("UPDATE actions SET claim_expires_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-1 second') WHERE id = ?")
        .bind(stale.record_id.to_string()).execute(database.pool()).await?;
    let claim = database
        .actions()
        .claim_notification("supervisor", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("notification action not reclaimed"))?;
    assert_eq!(claim.record_id, stale.record_id);
    assert_ne!(claim.lease_id, stale.lease_id);
    let work = database
        .actions()
        .claimed(&claim)
        .await?
        .ok_or_else(|| missing("notification claim missing"))?;
    let event_id: igor_core::EventId = work.action.spec["event_id"]
        .as_str()
        .ok_or_else(|| missing("notification event missing"))?
        .parse()?;
    let delivery = DeliveryRecord {
        id: DeliveryId::new(),
        project_id: project.id,
        channel: "telegram".into(),
        state: DeliveryState::Pending,
        payload: work.action.spec,
        idempotency_key: "contended-notification-delivery".into(),
    };
    assert!(matches!(
        database
            .actions()
            .enqueue_notification(&stale, &delivery, event_id)
            .await,
        Err(PersistenceError::Conflict {
            entity: "notification action"
        })
    ));
    let events_before: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
        .fetch_one(database.pool())
        .await?;
    let mut external = SqliteConnection::connect_with(
        &sqlx::sqlite::SqliteConnectOptions::new()
            .filename(directory.path().join("nested/igor.db")),
    )
    .await?;
    let mut held_writer = external.begin().await?;
    sqlx::query("UPDATE projects SET name = name WHERE id = ?")
        .bind(project.id.to_string())
        .execute(&mut *held_writer)
        .await?;
    let worker_database = database.clone();
    let worker_delivery = delivery.clone();
    let worker_claim = claim.clone();
    let (started_tx, started_rx) = oneshot::channel();
    let task = tokio::spawn(async move {
        let _ = started_tx.send(());
        worker_database
            .actions()
            .enqueue_notification(&worker_claim, &worker_delivery, event_id)
            .await
    });
    started_rx.await?;
    tokio::time::sleep(Duration::from_millis(20)).await;
    held_writer.commit().await?;
    task.await??;
    for fenced in [&stale, &claim] {
        assert!(matches!(
            database
                .actions()
                .enqueue_notification(fenced, &delivery, event_id)
                .await,
            Err(PersistenceError::Conflict {
                entity: "notification action"
            })
        ));
    }
    let deliveries: Vec<(String, String, String)> =
        sqlx::query_as("SELECT id, state, event_id FROM deliveries")
            .fetch_all(database.pool())
            .await?;
    assert_eq!(
        deliveries,
        vec![(
            delivery.id.to_string(),
            "pending".into(),
            event_id.to_string()
        )]
    );
    let action: (String, i64, Option<String>) =
        sqlx::query_as("SELECT state, attempts, claim_id FROM actions WHERE id = ?")
            .bind(claim.record_id.to_string())
            .fetch_one(database.pool())
            .await?;
    assert_eq!(action, ("succeeded".into(), 2, None));
    let events_after: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
        .fetch_one(database.pool())
        .await?;
    assert_eq!(events_after, events_before + 1);
    let completions: i64 = sqlx::query_scalar("SELECT count(*) FROM events WHERE kind = 'action_state_changed' AND json_extract(payload_json, '$.data.state') = 'succeeded'")
        .fetch_one(database.pool()).await?;
    assert_eq!(completions, 1);
    Ok(())
}

#[tokio::test]
async fn successful_extractor_is_queued_and_completed_transactionally() -> TestResult {
    let (_directory, database) = database().await?;
    synchronize_test_inventory(&database, 1, Vec::new()).await?;
    let project = project();
    database.projects().insert(&project).await?;
    let job = job(project.id);
    let mut attempt = attempt(&job, 1)?;
    let attempt_value = serde_json::to_value(&attempt)?;
    let mut attempt_value = attempt_value;
    attempt_value["result"]["extractor"] = json!({
        "program":"python3", "args":["extract.py"], "cwd":"/tmp",
        "shell":"direct", "environment":{"inherit":"none","set":{}}
    });
    attempt = serde_json::from_value(attempt_value)?;
    database
        .jobs()
        .submit(
            &job,
            &attempt,
            0,
            &event(EventKind::JobSubmitted, json!({}))?,
            &event(EventKind::AttemptCreated, json!({}))?,
        )
        .await?;
    let claim = database
        .jobs()
        .claim_execution("worker", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("job not claimed"))?;
    database
        .jobs()
        .finish_execution(
            &claim,
            &ExecutionOutcome {
                state: AttemptState::Succeeded,
                exit_code: Some(0),
                term_signal: None,
                error: None,
            },
        )
        .await?;
    let action_claim = database
        .actions()
        .claim_extraction("extractor", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("extractor action missing"))?;
    let action = database
        .actions()
        .claimed(&action_claim)
        .await?
        .ok_or_else(|| missing("action missing"))?;
    assert_eq!(action.action.project_id, project.id);
    assert_eq!(action.job_id, Some(job.id));
    assert_eq!(action.attempt_id, Some(attempt.id()));
    assert_eq!(
        action.action.idempotency_key,
        format!("extract:attempt:{}", attempt.id())
    );
    assert_eq!(action.action.spec["version"], 1);
    assert!(database.actions().succeed(&action_claim).await.is_err());
    let document = json!({
        "schema_version": 1,
        "status": "success",
        "metrics": {"score": 4, "μ-score": -0.25, "zero": 0},
        "selection": {
            "split": "validation", "metric": "μ-score", "value": -0.25,
            "epoch": 31, "trained_epochs": 41, "checkpoint": "checkpoints/epoch-31.weights"
        }
    });
    let invalid = json!({"schema_version": 99, "status": "success", "metrics": {"score": 4}});
    assert!(
        database
            .actions()
            .complete_extraction(&action_claim, attempt.id(), &invalid)
            .await
            .is_err()
    );
    assert!(
        database
            .actions()
            .document_for_attempt(attempt.id())
            .await?
            .is_none()
    );
    database
        .actions()
        .complete_extraction(&action_claim, attempt.id(), &document)
        .await?;
    assert_eq!(
        database
            .actions()
            .document_for_attempt(attempt.id())
            .await?,
        Some(document.clone())
    );
    assert_eq!(
        database
            .deliveries()
            .available_metrics(attempt.id())
            .await?,
        vec![
            ("score".into(), 4.0),
            ("zero".into(), 0.0),
            ("μ-score".into(), -0.25)
        ]
    );
    assert_eq!(
        database
            .actions()
            .selection_for_attempt(attempt.id())
            .await?,
        Some(document["selection"].clone())
    );
    let selection: (String, String, f64, Option<i64>, Option<i64>, Option<String>) = sqlx::query_as(
        "SELECT split, metric, value, epoch, trained_epochs, checkpoint_path FROM metric_selections WHERE attempt_id = ?",
    )
    .bind(attempt.id().to_string())
    .fetch_one(database.pool())
    .await?;
    assert_eq!(
        selection,
        (
            "validation".into(),
            "μ-score".into(),
            -0.25,
            Some(31),
            Some(41),
            Some("checkpoints/epoch-31.weights".into()),
        )
    );
    assert!(
        database
            .actions()
            .claim_extraction("again", Duration::from_secs(30))
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn claimed_artifact_registration_is_fenced_idempotent_and_required_for_extraction()
-> TestResult {
    let (directory, database) = database().await?;
    synchronize_test_inventory(&database, 1, Vec::new()).await?;
    let mut project = project();
    project.root = directory.path().join("project-parent/project");
    project.config_path = project.root.join(".igor/project.toml");
    fs::create_dir_all(&project.root)?;
    let publication_root = project.root.join("artifacts");
    database.projects().insert(&project).await?;
    let job = job(project.id);
    let mut attempt = attempt(&job, 1)?;
    let mut value = serde_json::to_value(&attempt)?;
    value["result"]["extractor"] = json!({
        "program":"python3", "args":["extract.py"], "cwd":project.root,
        "shell":"direct", "environment":{"inherit":"none","set":{}}
    });
    value["result"]["publication_root"] = json!(publication_root);
    attempt = serde_json::from_value(value)?;
    database
        .jobs()
        .submit(
            &job,
            &attempt,
            0,
            &event(EventKind::JobSubmitted, json!({}))?,
            &event(EventKind::AttemptCreated, json!({}))?,
        )
        .await?;
    let base = directory.path().join("attempt-logs");
    let attempt_dir = base.join(attempt.id().to_string());
    fs::create_dir_all(attempt_dir.join("checkpoints"))?;
    fs::write(attempt_dir.join("stdout.log"), "stdout")?;
    fs::write(attempt_dir.join("stderr.log"), "stderr")?;
    let contents = b"checkpoint bytes";
    fs::write(attempt_dir.join("checkpoints/epoch-3.bin"), contents)?;
    let claim = database
        .jobs()
        .claim_execution("worker", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("job not claimed"))?;
    database
        .jobs()
        .record_process_started(
            &claim,
            &ProcessStart {
                pid: 42,
                process_group_id: 42,
                process_start_ticks: 1,
                stdout_path: attempt_dir.join("stdout.log"),
                stderr_path: attempt_dir.join("stderr.log"),
            },
        )
        .await?;
    database
        .jobs()
        .finish_execution(
            &claim,
            &ExecutionOutcome {
                state: AttemptState::Succeeded,
                exit_code: Some(0),
                term_signal: None,
                error: None,
            },
        )
        .await?;
    let action_claim = database
        .actions()
        .claim_extraction("extractor", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("extractor action missing"))?;
    let sha = format!("sha256:{:x}", sha2::Sha256::digest(contents));
    let declaration = json!({"path":"checkpoints/epoch-3.bin", "role":"checkpoint", "sha256":sha});
    let document =
        json!({"schema_version":1,"status":"success","metrics":{},"artifacts":[declaration]});
    assert!(
        database
            .actions()
            .complete_extraction(&action_claim, attempt.id(), &document)
            .await
            .is_err()
    );

    let artifact = database
        .artifacts()
        .register_claimed(&action_claim, attempt.id(), &attempt_dir, &declaration)
        .await?;
    assert_eq!(artifact.path, "checkpoints/epoch-3.bin");
    assert_eq!(artifact.role, ArtifactRole::Checkpoint);
    assert_eq!(artifact.sha256.as_deref(), Some(sha.as_str()));
    assert_eq!(artifact.size_bytes, Some(contents.len() as u64));
    assert_eq!(
        artifact.lifecycle,
        igor_core::ArtifactLifecycleState::Running
    );
    assert_eq!(
        artifact.state,
        igor_core::ArtifactPublicationState::Registered
    );
    let event_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM events WHERE kind = 'artifact_registered'")
            .fetch_one(database.pool())
            .await?;
    assert_eq!(event_count, 1);
    assert_eq!(
        database
            .artifacts()
            .register_claimed(&action_claim, attempt.id(), &attempt_dir, &declaration)
            .await?,
        artifact
    );
    let after_idempotent: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM events WHERE kind = 'artifact_registered'")
            .fetch_one(database.pool())
            .await?;
    assert_eq!(after_idempotent, 1);
    let source_alias = directory.path().join("source-ancestor-link");
    std::os::unix::fs::symlink(&base, &source_alias)?;
    fs::write(
        attempt_dir.join("ancestor-source.bin"),
        b"external source bytes",
    )?;
    for source_root in [
        source_alias.join(attempt.id().to_string()),
        base.join(".").join(attempt.id().to_string()),
        base.join("..")
            .join("attempt-logs")
            .join(attempt.id().to_string()),
    ] {
        assert!(
            database
                .artifacts()
                .register_claimed(
                    &action_claim,
                    attempt.id(),
                    &source_root,
                    &json!({"path":"ancestor-source.bin","role":"checkpoint"}),
                )
                .await
                .is_err(),
            "read artifact through an unsafe source root: {}",
            source_root.display()
        );
    }
    assert_eq!(
        fs::read(attempt_dir.join("ancestor-source.bin"))?,
        b"external source bytes"
    );
    let staging_external = directory.path().join("external-staging-ancestor");
    fs::create_dir_all(staging_external.join("state"))?;
    let staging_alias = directory.path().join("staging-ancestor-link");
    std::os::unix::fs::symlink(&staging_external, &staging_alias)?;
    assert!(
        database
            .artifacts()
            .stage_claimed(
                &action_claim,
                artifact.id,
                attempt.id(),
                &attempt_dir,
                &staging_alias.join("state/artifact-staging"),
            )
            .await
            .is_err()
    );
    assert!(!staging_external.join("state/artifact-staging").exists());
    let symlink_destination = directory.path().join("external-staging");
    fs::create_dir_all(&symlink_destination)?;
    let symlink_root = directory.path().join("staging-symlink");
    std::os::unix::fs::symlink(&symlink_destination, &symlink_root)?;
    assert!(
        database
            .artifacts()
            .stage_claimed(
                &action_claim,
                artifact.id,
                attempt.id(),
                &attempt_dir,
                &symlink_root,
            )
            .await
            .is_err()
    );
    assert!(!symlink_destination.join(attempt.id().to_string()).exists());
    let staging_root = directory.path().join("artifact-staging");
    let staged = database
        .artifacts()
        .stage_claimed(
            &action_claim,
            artifact.id,
            attempt.id(),
            &attempt_dir,
            &staging_root,
        )
        .await?;
    assert_eq!(staged.state, igor_core::ArtifactPublicationState::Staged);
    assert_eq!(staged.lifecycle, igor_core::ArtifactLifecycleState::Running);
    let staged_path = staging_root
        .join(attempt.id().to_string())
        .join(artifact.id.to_string());
    assert_eq!(
        staged.metadata["staged_path"],
        staged_path.to_str().ok_or("non-UTF-8 staged path")?
    );
    assert_eq!(fs::read(&staged_path)?, contents);
    assert_eq!(
        fs::metadata(&staged_path)?.permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(
        database
            .artifacts()
            .stage_claimed(
                &action_claim,
                artifact.id,
                attempt.id(),
                &attempt_dir,
                &staging_root,
            )
            .await?,
        staged
    );
    let late_path = attempt_dir.join("late-before-stage.bin");
    fs::write(&late_path, b"original")?;
    let late = database
        .artifacts()
        .register_claimed(
            &action_claim,
            attempt.id(),
            &attempt_dir,
            &json!({"path":"late-before-stage.bin","role":"other","role_detail":"auxiliary"}),
        )
        .await?;
    fs::write(&late_path, b"mutated")?;
    assert!(
        database
            .artifacts()
            .stage_claimed(
                &action_claim,
                late.id,
                attempt.id(),
                &attempt_dir,
                &staging_root,
            )
            .await
            .is_err()
    );
    assert!(
        !staging_root
            .join(attempt.id().to_string())
            .join(late.id.to_string())
            .exists()
    );
    assert_eq!(
        database
            .artifacts()
            .get(late.id)
            .await?
            .ok_or("late artifact missing")?
            .state,
        igor_core::ArtifactPublicationState::Registered
    );
    // Simulate a crash after rename but before the artifact state transition.
    sqlx::query("UPDATE artifacts SET state = 'registered', metadata_json = ? WHERE id = ?")
        .bind(serde_json::to_string(&artifact.metadata)?)
        .bind(artifact.id.to_string())
        .execute(database.pool())
        .await?;
    fs::write(&staged_path, b"corrupted staged file")?;
    assert!(
        database
            .artifacts()
            .stage_claimed(
                &action_claim,
                artifact.id,
                attempt.id(),
                &attempt_dir,
                &staging_root,
            )
            .await
            .is_err()
    );
    assert_eq!(
        database
            .artifacts()
            .get(artifact.id)
            .await?
            .ok_or("artifact missing")?
            .state,
        igor_core::ArtifactPublicationState::Registered
    );
    fs::write(&staged_path, contents)?;
    assert_eq!(
        database
            .artifacts()
            .stage_claimed(
                &action_claim,
                artifact.id,
                attempt.id(),
                &attempt_dir,
                &staging_root,
            )
            .await?
            .state,
        igor_core::ArtifactPublicationState::Staged
    );
    for bad in [
        json!({"path":"checkpoints/./epoch-3.bin", "role":"checkpoint"}),
        json!({"path":"checkpoints//epoch-3.bin", "role":"checkpoint"}),
        json!({"path":"checkpoints/epoch-3.bin/", "role":"checkpoint"}),
        json!({"path":"checkpoints/epoch-3.bin\u{0}", "role":"checkpoint"}),
        json!({"path":"", "role":"checkpoint"}),
        json!({"path":"../escape", "role":"checkpoint"}),
        json!({"path":attempt_dir.join("checkpoints/epoch-3.bin"), "role":"checkpoint"}),
        json!({"path":"missing.bin", "role":"checkpoint"}),
        json!({"path":"checkpoints/epoch-3.bin", "role":"checkpoint", "sha256":format!("sha256:{}", "0".repeat(64))}),
        json!({"path":"checkpoints/epoch-3.bin", "role":"figure"}),
    ] {
        assert!(
            database
                .artifacts()
                .register_claimed(&action_claim, attempt.id(), &attempt_dir, &bad)
                .await
                .is_err()
        );
    }
    let external = directory.path().join("outside.bin");
    fs::write(&external, b"external")?;
    std::os::unix::fs::symlink(&external, attempt_dir.join("linked.bin"))?;
    let outside_dir = directory.path().join("outside-directory");
    fs::create_dir_all(&outside_dir)?;
    fs::write(outside_dir.join("child.bin"), b"external")?;
    std::os::unix::fs::symlink(&outside_dir, attempt_dir.join("linked-directory"))?;
    for path in ["linked.bin", "linked-directory/child.bin"] {
        assert!(
            database
                .artifacts()
                .register_claimed(
                    &action_claim,
                    attempt.id(),
                    &attempt_dir,
                    &json!({"path":path,"role":"checkpoint"})
                )
                .await
                .is_err()
        );
    }
    fs::write(attempt_dir.join("checkpoints/epoch-3.bin"), b"changed")?;
    assert!(
        database
            .artifacts()
            .register_claimed(&action_claim, attempt.id(), &attempt_dir, &declaration)
            .await
            .is_err()
    );
    fs::write(attempt_dir.join("checkpoints/epoch-3.bin"), contents)?;
    let project_parent = project.root.parent().ok_or("missing project parent")?;
    let external_project_parent = directory.path().join("external-project-ancestor");
    fs::rename(project_parent, &external_project_parent)?;
    std::os::unix::fs::symlink(&external_project_parent, project_parent)?;
    assert!(
        database
            .artifacts()
            .prepare_publication_claimed(
                &action_claim,
                artifact.id,
                attempt.id(),
                &staging_root,
                &publication_root,
            )
            .await
            .is_err()
    );
    assert!(!external_project_parent.join("project/artifacts").exists());
    fs::remove_file(project_parent)?;
    fs::rename(&external_project_parent, project_parent)?;
    let external_publication = directory.path().join("outside-publication");
    fs::create_dir_all(&external_publication)?;
    std::os::unix::fs::symlink(&external_publication, &publication_root)?;
    assert!(
        database
            .artifacts()
            .prepare_publication_claimed(
                &action_claim,
                artifact.id,
                attempt.id(),
                &staging_root,
                &publication_root,
            )
            .await
            .is_err()
    );
    assert!(!external_publication.join(attempt.id().to_string()).exists());
    fs::remove_file(&publication_root)?;
    let published = database
        .artifacts()
        .prepare_publication_claimed(
            &action_claim,
            artifact.id,
            attempt.id(),
            &staging_root,
            &publication_root,
        )
        .await?;
    assert_eq!(fs::read(&published)?, contents);
    let final_dir = publication_root.join(attempt.id().to_string());
    assert!(!final_dir.exists(), "partial artifact set became visible");
    assert_eq!(
        database
            .artifacts()
            .get(artifact.id)
            .await?
            .ok_or("artifact missing")?
            .state,
        igor_core::ArtifactPublicationState::Staged
    );
    assert!(
        database
            .actions()
            .document_for_attempt(attempt.id())
            .await?
            .is_none()
    );
    fs::write(&published, b"corrupted final file")?;
    assert!(
        database
            .artifacts()
            .prepare_publication_claimed(
                &action_claim,
                artifact.id,
                attempt.id(),
                &staging_root,
                &publication_root,
            )
            .await
            .is_err()
    );
    fs::write(&published, contents)?;
    assert_eq!(
        database
            .artifacts()
            .prepare_publication_claimed(
                &action_claim,
                artifact.id,
                attempt.id(),
                &staging_root,
                &publication_root,
            )
            .await?,
        published
    );
    let second_bytes = b"second checkpoint";
    fs::write(attempt_dir.join("checkpoints/epoch-4.bin"), second_bytes)?;
    let second_declaration = json!({"path":"checkpoints/epoch-4.bin","role":"checkpoint"});
    let second = database
        .artifacts()
        .register_claimed(
            &action_claim,
            attempt.id(),
            &attempt_dir,
            &second_declaration,
        )
        .await?;
    database
        .artifacts()
        .stage_claimed(
            &action_claim,
            second.id,
            attempt.id(),
            &attempt_dir,
            &staging_root,
        )
        .await?;
    let document = json!({
        "schema_version":1,"status":"success","metrics":{},
        "artifacts":[declaration, second_declaration]
    });
    assert!(
        database
            .actions()
            .complete_extraction(&action_claim, attempt.id(), &document)
            .await
            .is_err()
    );
    assert!(
        database
            .actions()
            .document_for_attempt(attempt.id())
            .await?
            .is_none()
    );
    for id in [artifact.id, second.id] {
        assert_eq!(
            database
                .artifacts()
                .get(id)
                .await?
                .ok_or("artifact missing")?
                .state,
            igor_core::ArtifactPublicationState::Staged
        );
    }
    let second_published = database
        .artifacts()
        .prepare_publication_claimed(
            &action_claim,
            second.id,
            attempt.id(),
            &staging_root,
            &publication_root,
        )
        .await?;
    assert_eq!(fs::read(&second_published)?, second_bytes);
    let orphan = publication_root
        .join(".igor-publication-staging")
        .join(attempt.id().to_string())
        .join(format!(".{}.{}.tmp", artifact.id, uuid::Uuid::new_v4()));
    fs::write(&orphan, b"interrupted copy")?;
    let hidden_parent = publication_root.join(".igor-publication-staging");
    let external_hidden_parent = directory.path().join("external-publication-staging");
    fs::rename(&hidden_parent, &external_hidden_parent)?;
    std::os::unix::fs::symlink(&external_hidden_parent, &hidden_parent)?;
    let external_attempt = external_hidden_parent.join(attempt.id().to_string());
    let external_orphan = external_attempt.join(orphan.file_name().ok_or("missing temp name")?);
    assert!(
        database
            .artifacts()
            .finalize_publication_claimed(
                &action_claim,
                attempt.id(),
                &staging_root,
                &publication_root,
                &document,
            )
            .await
            .is_err()
    );
    assert!(
        external_orphan.exists(),
        "finalize deleted the external orphan temp"
    );
    assert_eq!(fs::read(&external_orphan)?, b"interrupted copy");
    assert_eq!(
        fs::read(external_attempt.join(artifact.id.to_string()))?,
        contents
    );
    assert_eq!(
        fs::read(external_attempt.join(second.id.to_string()))?,
        second_bytes
    );
    assert!(!final_dir.exists());
    fs::remove_file(&hidden_parent)?;
    fs::rename(&external_hidden_parent, &hidden_parent)?;
    // Unregistered UUID-shaped temps and malformed suffixes are never deleted.
    for name in [
        format!(".{}.{}.tmp", uuid::Uuid::new_v4(), uuid::Uuid::new_v4()),
        format!(".{}.not-a-uuid.tmp", artifact.id),
    ] {
        let unregistered = orphan.parent().ok_or("missing orphan parent")?.join(name);
        fs::write(&unregistered, b"unregistered bytes")?;
        assert!(
            database
                .artifacts()
                .finalize_publication_claimed(
                    &action_claim,
                    attempt.id(),
                    &staging_root,
                    &publication_root,
                    &document,
                )
                .await
                .is_err()
        );
        assert_eq!(fs::read(&unregistered)?, b"unregistered bytes");
        fs::remove_file(&unregistered)?;
    }
    // A rejected contents check may already have removed the registered orphan.
    fs::write(&orphan, b"interrupted copy")?;
    assert!(
        !final_dir.exists(),
        "artifact files were exposed before group publication"
    );
    database
        .artifacts()
        .finalize_publication_claimed(
            &action_claim,
            attempt.id(),
            &staging_root,
            &publication_root,
            &document,
        )
        .await?;
    let published_final = final_dir.join(artifact.id.to_string());
    let second_final = final_dir.join(second.id.to_string());
    assert_eq!(fs::read(&published_final)?, contents);
    assert_eq!(fs::read(&second_final)?, second_bytes);
    assert!(
        !final_dir
            .join(orphan.file_name().ok_or("missing temp name")?)
            .exists()
    );
    assert!(
        !publication_root
            .join(".igor-publication-staging")
            .join(attempt.id().to_string())
            .exists()
    );
    assert!(
        database
            .actions()
            .document_for_attempt(attempt.id())
            .await?
            .is_none()
    );
    assert_eq!(
        database
            .artifacts()
            .get(artifact.id)
            .await?
            .ok_or("artifact missing")?
            .state,
        igor_core::ArtifactPublicationState::Staged
    );
    sqlx::query("CREATE TRIGGER reject_first_artifact_publication BEFORE INSERT ON events WHEN NEW.kind = 'action_state_changed' AND json_extract(NEW.payload_json, '$.data.state') = 'succeeded' BEGIN SELECT RAISE(ABORT, 'injected publication event failure'); END")
        .execute(database.pool()).await?;
    assert!(
        database
            .actions()
            .complete_extraction(&action_claim, attempt.id(), &document)
            .await
            .is_err()
    );
    assert!(
        database
            .actions()
            .document_for_attempt(attempt.id())
            .await?
            .is_none()
    );
    for id in [artifact.id, second.id] {
        assert_eq!(
            database
                .artifacts()
                .get(id)
                .await?
                .ok_or("artifact missing")?
                .state,
            igor_core::ArtifactPublicationState::Staged
        );
    }
    sqlx::query("DROP TRIGGER reject_first_artifact_publication")
        .execute(database.pool())
        .await?;
    fs::write(attempt_dir.join("late.bin"), b"late")?;
    sqlx::query("UPDATE actions SET claim_expires_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-1 second') WHERE id = ?")
        .bind(action_claim.record_id.to_string()).execute(database.pool()).await?;
    assert!(
        database
            .artifacts()
            .register_claimed(
                &action_claim,
                attempt.id(),
                &attempt_dir,
                &json!({"path":"late.bin","role":"other","role_detail":"auxiliary"})
            )
            .await
            .is_err()
    );
    assert!(
        database
            .artifacts()
            .stage_claimed(
                &action_claim,
                artifact.id,
                attempt.id(),
                &attempt_dir,
                &staging_root,
            )
            .await
            .is_err()
    );
    let replacement = database
        .actions()
        .claim_extraction("replacement", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("expired extraction was not reclaimed"))?;
    database
        .artifacts()
        .finalize_publication_claimed(
            &replacement,
            attempt.id(),
            &staging_root,
            &publication_root,
            &document,
        )
        .await?;
    database
        .actions()
        .complete_extraction(&replacement, attempt.id(), &document)
        .await?;
    assert_eq!(
        database
            .artifacts()
            .get(artifact.id)
            .await?
            .ok_or_else(|| missing("artifact missing"))?
            .state,
        igor_core::ArtifactPublicationState::Published
    );
    assert_eq!(
        database
            .artifacts()
            .get(second.id)
            .await?
            .ok_or("second artifact missing")?
            .state,
        igor_core::ArtifactPublicationState::Published
    );
    assert_eq!(
        database
            .artifacts()
            .get(artifact.id)
            .await?
            .ok_or("artifact missing")?
            .metadata["published_path"],
        published_final.to_str().ok_or("non-UTF-8 published path")?
    );
    Ok(())
}

#[tokio::test]
async fn artifact_registration_migration_preserves_legacy_published_metadata() -> TestResult {
    let (directory, database) = database().await?;
    let (_project, job) = insert_project_job(&database).await?;
    let attempt = attempt(&job, 1)?;
    database
        .jobs()
        .insert_attempt_with_event(&attempt, &event(EventKind::AttemptCreated, json!({}))?)
        .await?;
    let artifact = ArtifactRecord {
        id: uuid::Uuid::new_v4(),
        attempt_id: attempt.id(),
        path: "legacy/model.bin".into(),
        role: ArtifactRole::Model,
        sha256: None,
        size_bytes: None,
        state: igor_core::ArtifactPublicationState::Published,
        lifecycle: igor_core::ArtifactLifecycleState::Published,
        diagnosis_required: false,
        metadata: json!({"origin": "old schema"}),
    };
    drop_replacement_barrier(&database).await?;
    sqlx::query("DROP TABLE artifacts")
        .execute(database.pool())
        .await?;
    sqlx::query("CREATE TABLE artifacts (
        id TEXT PRIMARY KEY NOT NULL, attempt_id TEXT NOT NULL REFERENCES attempts(id) ON DELETE CASCADE,
        path TEXT NOT NULL, role TEXT NOT NULL, role_detail TEXT, sha256 TEXT,
        state TEXT NOT NULL DEFAULT 'published' CHECK (state IN ('published','removed')),
        metadata_json TEXT NOT NULL CHECK (json_valid(metadata_json)),
        created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
        UNIQUE (attempt_id, path))")
        .execute(database.pool()).await?;
    sqlx::query("INSERT INTO artifacts (id, attempt_id, path, role, sha256, state, metadata_json) VALUES (?, ?, ?, 'model', NULL, 'published', ?)")
        .bind(artifact.id.to_string())
        .bind(attempt.id().to_string())
        .bind(&artifact.path)
        .bind(serde_json::to_string(&artifact.metadata)?)
        .execute(database.pool()).await?;
    sqlx::query("DROP TABLE failed_log_tails")
        .execute(database.pool())
        .await?;
    sqlx::query("DROP VIEW diagnosed_attempts")
        .execute(database.pool())
        .await?;
    drop_repair_worktrees(&database).await?;
    sqlx::query(
        "DELETE FROM _sqlx_migrations WHERE version IN (12, 13, 14, 15, 16, 17, 18, 19, 20)",
    )
    .execute(database.pool())
    .await?;
    database.pool().close().await;
    let migrated = Database::open(directory.path().join("nested/igor.db")).await?;
    assert_eq!(migrated.schema_version().await?, 26);
    assert!(
        !migrated
            .artifacts()
            .replacement_generation_succeeded(artifact.id)
            .await?
    );
    assert_eq!(migrated.artifacts().get(artifact.id).await?, Some(artifact));
    migrated.integrity_check(IntegrityCheck::Full).await?;
    Ok(())
}

#[tokio::test]
async fn artifact_lifecycle_migration_preserves_physical_state_and_classifies_partial_outputs()
-> TestResult {
    let (directory, database) = database().await?;
    let (_project, job) = insert_project_job(&database).await?;
    let attempt = attempt(&job, 1)?;
    database
        .jobs()
        .insert_attempt_with_event(&attempt, &event(EventKind::AttemptCreated, json!({}))?)
        .await?;
    let mut artifacts = Vec::new();
    for (name, state, lifecycle) in [
        (
            "registered",
            igor_core::ArtifactPublicationState::Registered,
            igor_core::ArtifactLifecycleState::Running,
        ),
        (
            "staged",
            igor_core::ArtifactPublicationState::Staged,
            igor_core::ArtifactLifecycleState::Running,
        ),
        (
            "published",
            igor_core::ArtifactPublicationState::Published,
            igor_core::ArtifactLifecycleState::Published,
        ),
        (
            "removed",
            igor_core::ArtifactPublicationState::Removed,
            igor_core::ArtifactLifecycleState::Removed,
        ),
    ] {
        let active = matches!(
            state,
            igor_core::ArtifactPublicationState::Registered
                | igor_core::ArtifactPublicationState::Staged
        );
        let artifact = ArtifactRecord {
            id: uuid::Uuid::new_v4(),
            attempt_id: attempt.id(),
            path: name.into(),
            role: ArtifactRole::Log,
            sha256: active.then_some("sha256:old".into()),
            size_bytes: active.then_some(3),
            state,
            lifecycle,
            diagnosis_required: false,
            metadata: json!({}),
        };
        database.artifacts().insert(&artifact).await?;
        artifacts.push(artifact);
    }
    sqlx::query(
        "INSERT INTO metric_documents (attempt_id, version, document_json) VALUES (?, 1, ?)",
    )
    .bind(attempt.id().to_string())
    .bind(r#"{"schema_version":1,"status":"partial","metrics":{}}"#)
    .execute(database.pool())
    .await?;
    sqlx::query("DROP TABLE failed_log_tails")
        .execute(database.pool())
        .await?;
    for name in [
        "artifacts_diagnosis_insert",
        "artifacts_diagnosis_update",
        "artifacts_diagnosis_delete",
    ] {
        sqlx::query(&format!("DROP TRIGGER {name}"))
            .execute(database.pool())
            .await?;
    }
    sqlx::query("DROP VIEW diagnosed_attempts")
        .execute(database.pool())
        .await?;
    drop_replacement_barrier(&database).await?;
    sqlx::query("ALTER TABLE artifacts DROP COLUMN diagnosis_required")
        .execute(database.pool())
        .await?;
    sqlx::query("DROP TRIGGER artifacts_lifecycle_insert")
        .execute(database.pool())
        .await?;
    sqlx::query("DROP TRIGGER artifacts_lifecycle_update")
        .execute(database.pool())
        .await?;
    sqlx::query("DROP INDEX artifacts_lifecycle_idx")
        .execute(database.pool())
        .await?;
    sqlx::query("ALTER TABLE artifacts DROP COLUMN lifecycle_state")
        .execute(database.pool())
        .await?;
    drop_repair_worktrees(&database).await?;
    sqlx::query("DELETE FROM _sqlx_migrations WHERE version IN (13, 14, 15, 16, 17, 18, 19, 20)")
        .execute(database.pool())
        .await?;
    database.pool().close().await;

    let upgraded = Database::open(directory.path().join("nested/igor.db")).await?;
    assert_eq!(upgraded.schema_version().await?, 26);
    let first_id = artifacts[0].id;
    for (index, original) in artifacts.into_iter().enumerate() {
        let actual = upgraded
            .artifacts()
            .get(original.id)
            .await?
            .ok_or("missing artifact")?;
        assert_eq!(actual.state, original.state);
        assert_eq!(actual.sha256, original.sha256);
        assert_eq!(actual.size_bytes, original.size_bytes);
        assert_eq!(actual.metadata, original.metadata);
        let expected = if index < 2 {
            igor_core::ArtifactLifecycleState::Failed
        } else {
            original.lifecycle
        };
        assert_eq!(actual.lifecycle, expected);
        assert_eq!(actual.diagnosis_required, index < 2);
    }
    let rejected =
        sqlx::query("UPDATE artifacts SET lifecycle_state = 'unknown' WHERE attempt_id = ?")
            .bind(attempt.id().to_string())
            .execute(upgraded.pool())
            .await;
    assert!(rejected.is_err());
    for (state, lifecycle) in [
        ("published", "failed"),
        ("staged", "published"),
        ("removed", "retained"),
    ] {
        assert!(
            sqlx::query("UPDATE artifacts SET state = ?, lifecycle_state = ? WHERE id = ?")
                .bind(state)
                .bind(lifecycle)
                .bind(first_id.to_string())
                .execute(upgraded.pool())
                .await
                .is_err()
        );
    }
    upgraded.foreign_key_check().await?;
    Ok(())
}

#[tokio::test]
async fn retained_and_superseded_artifacts_keep_their_publication_identity() -> TestResult {
    let (_directory, database) = database().await?;
    let (_project, job) = insert_project_job(&database).await?;
    let attempt = attempt(&job, 1)?;
    database
        .jobs()
        .insert_attempt_with_event(&attempt, &event(EventKind::AttemptCreated, json!({}))?)
        .await?;
    for lifecycle in [
        igor_core::ArtifactLifecycleState::Retained,
        igor_core::ArtifactLifecycleState::Superseded,
    ] {
        let artifact = ArtifactRecord {
            id: uuid::Uuid::new_v4(),
            attempt_id: attempt.id(),
            path: lifecycle.as_str().into(),
            role: ArtifactRole::Checkpoint,
            sha256: Some("sha256:fixture".into()),
            size_bytes: Some(7),
            state: igor_core::ArtifactPublicationState::Published,
            lifecycle,
            diagnosis_required: false,
            metadata: json!({"published_path":"/project/artifacts/fixture"}),
        };
        database.artifacts().insert(&artifact).await?;
        assert_eq!(database.artifacts().get(artifact.id).await?, Some(artifact));
    }
    Ok(())
}

#[tokio::test]
async fn failed_artifact_cannot_be_removed_before_durable_diagnosis() -> TestResult {
    let (_directory, database) = database().await?;
    let (_project, job) = insert_project_job(&database).await?;
    let attempt = attempt(&job, 1)?;
    database
        .jobs()
        .insert_attempt_with_event(&attempt, &event(EventKind::AttemptCreated, json!({}))?)
        .await?;
    let artifact = ArtifactRecord {
        id: uuid::Uuid::new_v4(),
        attempt_id: attempt.id(),
        path: "partial.bin".into(),
        role: ArtifactRole::Checkpoint,
        sha256: Some("sha256:fixture".into()),
        size_bytes: Some(7),
        state: igor_core::ArtifactPublicationState::Staged,
        lifecycle: igor_core::ArtifactLifecycleState::Failed,
        diagnosis_required: true,
        metadata: json!({}),
    };
    database.artifacts().insert(&artifact).await?;
    assert!(
        !database
            .artifacts()
            .diagnosis_complete(attempt.id())
            .await?
    );
    let remove = || {
        sqlx::query(
            "UPDATE artifacts SET state = 'removed', lifecycle_state = 'removed' WHERE id = ?",
        )
        .bind(artifact.id.to_string())
        .execute(database.pool())
    };
    assert!(remove().await.is_err());
    assert!(
        sqlx::query("DELETE FROM artifacts WHERE id = ?")
            .bind(artifact.id.to_string())
            .execute(database.pool())
            .await
            .is_err()
    );
    assert!(
        sqlx::query("UPDATE artifacts SET diagnosis_required = 0 WHERE id = ?")
            .bind(artifact.id.to_string())
            .execute(database.pool())
            .await
            .is_err()
    );
    assert_eq!(
        database.artifacts().get(artifact.id).await?,
        Some(artifact.clone())
    );
    sqlx::query("UPDATE artifacts SET lifecycle_state = 'retained' WHERE id = ?")
        .bind(artifact.id.to_string())
        .execute(database.pool())
        .await?;
    assert!(remove().await.is_err());

    let recovery_id = uuid::Uuid::new_v4();
    sqlx::query("INSERT INTO recoveries (id, attempt_id, state, diagnosis_json, idempotency_key) VALUES (?, ?, 'diagnosing', '{}', ?)")
        .bind(recovery_id.to_string()).bind(attempt.id().to_string())
        .bind(format!("diagnosis:{recovery_id}"))
        .execute(database.pool()).await?;
    assert!(
        !database
            .artifacts()
            .diagnosis_complete(attempt.id())
            .await?
    );
    assert!(remove().await.is_err());

    sqlx::query("UPDATE recoveries SET state = 'proposed' WHERE id = ?")
        .bind(recovery_id.to_string())
        .execute(database.pool())
        .await?;
    assert!(
        database
            .artifacts()
            .diagnosis_complete(attempt.id())
            .await?
    );
    let retry_id = uuid::Uuid::new_v4();
    sqlx::query("INSERT INTO recoveries (id, attempt_id, state, idempotency_key) VALUES (?, ?, 'pending', ?)")
        .bind(retry_id.to_string()).bind(attempt.id().to_string())
        .bind(format!("diagnosis:{retry_id}"))
        .execute(database.pool()).await?;
    assert!(
        !database
            .artifacts()
            .diagnosis_complete(attempt.id())
            .await?
    );
    assert!(remove().await.is_err());
    sqlx::query("UPDATE recoveries SET state = 'proposed', diagnosis_json = '{}' WHERE id = ?")
        .bind(retry_id.to_string())
        .execute(database.pool())
        .await?;
    assert!(
        database
            .artifacts()
            .diagnosis_complete(attempt.id())
            .await?
    );
    remove().await?;
    let removed = database
        .artifacts()
        .get(artifact.id)
        .await?
        .ok_or("missing tombstone")?;
    assert_eq!(removed.state, igor_core::ArtifactPublicationState::Removed);
    assert_eq!(
        removed.lifecycle,
        igor_core::ArtifactLifecycleState::Removed
    );
    assert!(removed.diagnosis_required);
    Ok(())
}

struct FailedCleanupFixture {
    _directory: TempDir,
    database: Database,
    paths: igor_core::RuntimePaths,
    attempt_id: AttemptId,
    artifact: ArtifactRecord,
    source: PathBuf,
    staged: PathBuf,
    project_root: PathBuf,
}

#[path = "persistence/failed_cleanup.rs"]
mod failed_cleanup_cases;
#[path = "support/gc.rs"]
mod gc_support;

impl FailedCleanupFixture {
    async fn new() -> Result<Self, Box<dyn Error>> {
        Self::with_snapshot(json!({"policy":"delete-after-diagnosis", "keep_on_failure":[]})).await
    }

    async fn with_snapshot(snapshot: serde_json::Value) -> Result<Self, Box<dyn Error>> {
        Self::with_configuration(snapshot, |_, _| {}).await
    }

    async fn with_configuration(
        snapshot: serde_json::Value,
        configure: impl FnOnce(&mut serde_json::Value, &Path),
    ) -> Result<Self, Box<dyn Error>> {
        let (directory, database) = database().await?;
        let root = directory.path();
        let paths = igor_core::RuntimePaths {
            config_file: root.join("config"),
            state_dir: root.join("state"),
            runtime_dir: root.join("runtime"),
            database: root.join("nested/igor.db"),
            log_dir: root.join("logs"),
            worktree_dir: root.join("worktrees"),
            report_dir: root.join("reports"),
            worker_socket: root.join("worker.sock"),
            supervisor_socket: root.join("supervisor.sock"),
            resource_dir: root.join("resources"),
        };
        let (_, job) = insert_project_job(&database).await?;
        let project_root = root.join("project");
        fs::create_dir(&project_root)?;
        sqlx::query("UPDATE projects SET root_path = ? WHERE id = ?")
            .bind(project_root.to_str())
            .bind(job.project_id.to_string())
            .execute(database.pool())
            .await?;
        let mut value = serde_json::to_value(attempt(&job, 1)?)?;
        value["result"]["failed_artifact_retention"] = snapshot;
        value["result"]["publication_root"] = json!(project_root.join("publication"));
        let mut extractor = job.command.clone();
        extractor.cwd = project_root.clone();
        value["result"]["extractor"] = serde_json::to_value(extractor)?;
        configure(&mut value, &project_root);
        let attempt: AttemptSpec = serde_json::from_value(value)?;
        let attempt_id = attempt.id();
        database
            .jobs()
            .insert_attempt_with_event(&attempt, &event(EventKind::AttemptCreated, json!({}))?)
            .await?;
        // Represents a successful job whose independent extractor failed after staging.
        sqlx::query("UPDATE attempts SET state = 'succeeded' WHERE id = ?")
            .bind(attempt_id.to_string())
            .execute(database.pool())
            .await?;
        let attempt_dir = paths.log_dir.join(attempt_id.to_string());
        fs::create_dir_all(&attempt_dir)?;
        fs::write(attempt_dir.join("stdout.log"), b"stdout diagnostic")?;
        fs::write(attempt_dir.join("stderr.log"), b"stderr diagnostic")?;
        sqlx::query("INSERT INTO attempt_processes (attempt_id, job_id, project_id, pid, process_group_id, process_start_ticks, stdout_path, stderr_path) VALUES (?, ?, ?, 1, 1, 1, ?, ?)")
            .bind(attempt_id.to_string()).bind(job.id.to_string()).bind(job.project_id.to_string())
            .bind(attempt_dir.join("stdout.log").to_str()).bind(attempt_dir.join("stderr.log").to_str())
            .execute(database.pool()).await?;
        let bytes = vec![7_u8; 256 * 1024];
        let source = attempt_dir.join("partial.bin");
        fs::write(&source, &bytes)?;
        let id = uuid::Uuid::new_v4();
        let staged = paths
            .state_dir
            .join("artifact-staging")
            .join(attempt_id.to_string())
            .join(id.to_string());
        fs::create_dir_all(staged.parent().ok_or("staged parent")?)?;
        fs::write(&staged, &bytes)?;
        let artifact = ArtifactRecord {
            id,
            attempt_id,
            path: "partial.bin".into(),
            role: ArtifactRole::Checkpoint,
            sha256: Some(format!("sha256:{:x}", sha2::Sha256::digest(&bytes))),
            size_bytes: Some(bytes.len() as u64),
            state: igor_core::ArtifactPublicationState::Staged,
            lifecycle: igor_core::ArtifactLifecycleState::Failed,
            diagnosis_required: true,
            metadata: json!({"staged_path":staged}),
        };
        database.artifacts().insert(&artifact).await?;
        Ok(Self {
            _directory: directory,
            database,
            paths,
            attempt_id,
            artifact,
            source,
            staged,
            project_root,
        })
    }

    async fn diagnose(&self) -> TestResult {
        let id = uuid::Uuid::new_v4().to_string();
        sqlx::query("INSERT INTO recoveries (id, attempt_id, state, diagnosis_json, idempotency_key) VALUES (?, ?, 'proposed', '{}', ?)")
            .bind(&id).bind(self.attempt_id.to_string()).bind(&id).execute(self.database.pool()).await?;
        Ok(())
    }

    async fn cleanup(&self) -> Result<usize, PersistenceError> {
        self.database
            .artifacts()
            .cleanup_failed_artifacts(self.attempt_id, &self.paths)
            .await
    }
}

#[tokio::test]
async fn failed_cleanup_waits_for_diagnosis_and_complete_failed_tails() -> TestResult {
    let f = FailedCleanupFixture::new().await?;
    assert_eq!(f.cleanup().await?, 0);
    assert!(
        f.database
            .artifacts()
            .failed_cleanup_candidates(None)
            .await?
            .is_empty()
    );
    let recovery_id = uuid::Uuid::new_v4().to_string();
    sqlx::query("INSERT INTO recoveries (id, attempt_id, state, idempotency_key) VALUES (?, ?, 'pending', ?)")
        .bind(&recovery_id).bind(f.attempt_id.to_string()).bind(&recovery_id).execute(f.database.pool()).await?;
    f.diagnose().await?;
    assert_eq!(f.cleanup().await?, 0); // Another recovery still has no diagnosis.
    sqlx::query("UPDATE recoveries SET state = 'proposed', diagnosis_json = '{}' WHERE id = ?")
        .bind(&recovery_id)
        .execute(f.database.pool())
        .await?;
    assert_eq!(
        f.database
            .artifacts()
            .failed_cleanup_candidates(None)
            .await?,
        vec![f.attempt_id]
    );
    sqlx::query("UPDATE attempts SET state = 'failed' WHERE id = ?")
        .bind(f.attempt_id.to_string())
        .execute(f.database.pool())
        .await?;
    assert_eq!(f.cleanup().await?, 0);
    sqlx::query("INSERT INTO failed_log_tails (attempt_id, stdout, stderr, limit_kb, complete) VALUES (?, X'', X'', 1, 0)")
        .bind(f.attempt_id.to_string()).execute(f.database.pool()).await?;
    assert_eq!(f.cleanup().await?, 0);
    assert!(f.source.is_file() && f.staged.is_file());
    sqlx::query("UPDATE failed_log_tails SET complete = 1 WHERE attempt_id = ?")
        .bind(f.attempt_id.to_string())
        .execute(f.database.pool())
        .await?;
    assert_eq!(f.cleanup().await?, 1);
    assert!(!f.source.exists() && !f.staged.exists());
    assert!(f.source.with_file_name("stdout.log").exists());
    assert!(f.source.with_file_name("stderr.log").exists());
    assert_eq!(
        f.database
            .artifacts()
            .get(f.artifact.id)
            .await?
            .ok_or("artifact")?
            .state,
        igor_core::ArtifactPublicationState::Removed
    );
    assert_eq!(f.cleanup().await?, 0);
    Ok(())
}

#[tokio::test]
async fn failed_cleanup_preserves_legacy_keep_and_pattern_snapshots() -> TestResult {
    for (snapshot, lifecycle) in [
        (json!(null), igor_core::ArtifactLifecycleState::Failed),
        (
            json!({"policy":"keep", "keep_on_failure":[]}),
            igor_core::ArtifactLifecycleState::Retained,
        ),
        (
            json!({"policy":"delete-after-diagnosis", "keep_on_failure":["*.bin"]}),
            igor_core::ArtifactLifecycleState::Retained,
        ),
        (
            json!({"policy":"delete-after-diagnosis", "keep_on_failure":["**/partial.bin"]}),
            igor_core::ArtifactLifecycleState::Retained,
        ),
    ] {
        let f = FailedCleanupFixture::with_snapshot(snapshot).await?;
        f.diagnose().await?;
        assert_eq!(f.cleanup().await?, 0);
        assert!(f.source.is_file() && f.staged.is_file());
        assert_eq!(
            f.database
                .artifacts()
                .get(f.artifact.id)
                .await?
                .ok_or("artifact")?
                .lifecycle,
            lifecycle
        );
    }
    Ok(())
}

#[tokio::test]
async fn failed_cleanup_refuses_active_extraction_and_preserves_other_lifecycles() -> TestResult {
    let f = FailedCleanupFixture::new().await?;
    f.diagnose().await?;
    let project_id: String = sqlx::query_scalar("SELECT project_id FROM attempts WHERE id = ?")
        .bind(f.attempt_id.to_string())
        .fetch_one(f.database.pool())
        .await?;
    let action_id = uuid::Uuid::new_v4().to_string();
    sqlx::query("INSERT INTO actions (id, project_id, attempt_id, kind, state, spec_json, idempotency_key, available_at) VALUES (?, ?, ?, 'extract_metrics', 'pending', '{}', ?, '2000-01-01')")
        .bind(&action_id).bind(project_id).bind(f.attempt_id.to_string()).bind(&action_id).execute(f.database.pool()).await?;
    assert_eq!(f.cleanup().await?, 0);
    let claim = f
        .database
        .actions()
        .claim_extraction("cleanup-test", Duration::from_secs(30))
        .await?
        .ok_or("claim")?;
    assert_eq!(f.cleanup().await?, 0);
    sqlx::query("UPDATE actions SET state = 'failed', claim_id = NULL, claim_owner = NULL, claim_expires_at = NULL WHERE id = ?")
        .bind(claim.record_id.to_string()).execute(f.database.pool()).await?;
    for lifecycle in ["retained", "superseded", "published"] {
        sqlx::query("UPDATE artifacts SET lifecycle_state = ?, state = 'published' WHERE id = ?")
            .bind(lifecycle)
            .bind(f.artifact.id.to_string())
            .execute(f.database.pool())
            .await?;
        assert_eq!(f.cleanup().await?, 0);
        assert!(f.source.is_file() && f.staged.is_file());
    }
    Ok(())
}

#[tokio::test]
async fn failed_cleanup_preflights_all_copies_and_refuses_unsafe_paths() -> TestResult {
    for case in [
        "tampered",
        "symlink-file",
        "symlink-ancestor",
        "symlink-root",
        "traversal",
        "wrong-stage",
        "wrong-logs",
        "log-stream",
        "hidden-publication",
    ] {
        let f = FailedCleanupFixture::new().await?;
        f.diagnose().await?;
        match case {
            "tampered" => fs::write(&f.staged, b"different bytes")?,
            "symlink-file" => {
                fs::remove_file(&f.staged)?;
                std::os::unix::fs::symlink(&f.source, &f.staged)?;
            }
            "symlink-ancestor" | "symlink-root" => {
                let original = if case == "symlink-root" {
                    f.paths.state_dir.clone()
                } else {
                    f.paths.state_dir.join("artifact-staging")
                };
                let moved = original.with_extension("moved");
                fs::rename(&original, &moved)?;
                std::os::unix::fs::symlink(&moved, &original)?;
            }
            "traversal" | "log-stream" => {
                sqlx::query("UPDATE artifacts SET path = ? WHERE id = ?")
                    .bind(if case == "traversal" {
                        "../outside.bin"
                    } else {
                        "stdout.log"
                    })
                    .bind(f.artifact.id.to_string())
                    .execute(f.database.pool())
                    .await?;
            }
            "wrong-stage" => {
                sqlx::query("UPDATE artifacts SET metadata_json = '{\"staged_path\":\"/outside/file\"}' WHERE id = ?")
                    .bind(f.artifact.id.to_string()).execute(f.database.pool()).await?;
            }
            "wrong-logs" => {
                sqlx::query("UPDATE attempt_processes SET stdout_path = '/outside/stdout.log' WHERE attempt_id = ?")
                    .bind(f.attempt_id.to_string()).execute(f.database.pool()).await?;
            }
            "hidden-publication" => {
                let publication = f.project_root.join("publication");
                let hidden = publication
                    .join(".igor-publication-staging")
                    .join(f.attempt_id.to_string())
                    .join(f.artifact.id.to_string());
                fs::create_dir_all(hidden.parent().ok_or("hidden parent")?)?;
                fs::write(&hidden, b"preparation")?;
            }
            _ => return Err("unknown case".into()),
        }
        assert!(f.cleanup().await.is_err(), "{case}");
        assert!(
            f.source.is_file(),
            "source deleted during failed preflight: {case}"
        );
        assert_eq!(
            f.database
                .artifacts()
                .get(f.artifact.id)
                .await?
                .ok_or("artifact")?
                .state,
            igor_core::ArtifactPublicationState::Staged
        );
    }
    Ok(())
}

#[tokio::test]
async fn failed_cleanup_replays_physical_removal_after_event_rollback() -> TestResult {
    let f = FailedCleanupFixture::new().await?;
    f.diagnose().await?;
    fs::write(f.source.with_file_name("unregistered.bin"), b"unregistered")?;
    sqlx::query("CREATE TRIGGER reject_cleanup_event BEFORE INSERT ON events WHEN NEW.kind = 'cleanup_state_changed' BEGIN SELECT RAISE(ABORT, 'injected cleanup event failure'); END")
        .execute(f.database.pool()).await?;
    assert!(f.cleanup().await.is_err());
    assert!(!f.source.exists() && !f.staged.exists());
    assert_eq!(
        f.database.artifacts().get(f.artifact.id).await?,
        Some(f.artifact.clone())
    );
    let decided: String =
        sqlx::query_scalar("SELECT decided_at FROM failed_cleanup_intents WHERE artifact_id = ?")
            .bind(f.artifact.id.to_string())
            .fetch_one(f.database.pool())
            .await?;
    assert!(
        f.database
            .cleanup_tombstone("failed_artifact_retention", &f.artifact.id.to_string())
            .await?
            .is_none()
    );
    // Simulate interruption after only one copy was removed. Replay must hash
    // the remaining copy, while accepting the absent copy solely via its intent.
    fs::write(&f.source, vec![7_u8; 256 * 1024])?;
    sqlx::query("DROP TRIGGER reject_cleanup_event")
        .execute(f.database.pool())
        .await?;
    f.database.pool().close().await;
    let reopened = Database::open(&f.paths.database).await?;
    assert_eq!(
        reopened
            .artifacts()
            .cleanup_failed_artifacts(f.attempt_id, &f.paths)
            .await?,
        1
    );
    let evidence = reopened
        .cleanup_tombstone("failed_artifact_retention", &f.artifact.id.to_string())
        .await?
        .ok_or("tombstone")?;
    assert_eq!(evidence["decided_at"], decided);
    let tombstone = reopened
        .artifacts()
        .get(f.artifact.id)
        .await?
        .ok_or("artifact")?;
    assert_eq!(
        tombstone.state,
        igor_core::ArtifactPublicationState::Removed
    );
    assert_eq!(tombstone.metadata, f.artifact.metadata);
    assert_eq!(tombstone.sha256, f.artifact.sha256);
    let events: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM events WHERE kind = 'cleanup_state_changed' AND attempt_id = ?",
    )
    .bind(f.attempt_id.to_string())
    .fetch_one(reopened.pool())
    .await?;
    assert_eq!(events, 1);
    assert_eq!(
        reopened
            .artifacts()
            .cleanup_failed_artifacts(f.attempt_id, &f.paths)
            .await?,
        0
    );
    assert_eq!(
        reopened
            .cleanup_tombstone("failed_artifact_retention", &f.artifact.id.to_string())
            .await?,
        Some(evidence)
    );
    assert!(f.source.with_file_name("unregistered.bin").exists());
    Ok(())
}

#[tokio::test]
async fn failed_cleanup_rejects_raw_aliases_before_keep_patterns() -> TestResult {
    for path in [
        "dir/./file",
        "dir//file",
        "dir/file/",
        "dir/../file",
        "dir/file\0",
    ] {
        for policy in ["keep", "delete-after-diagnosis"] {
            let f = FailedCleanupFixture::with_snapshot(json!({
                "policy":policy, "keep_on_failure":["dir/file"]
            }))
            .await?;
            f.diagnose().await?;
            let logical_file = f.source.parent().ok_or("source parent")?.join("dir/file");
            fs::create_dir_all(logical_file.parent().ok_or("logical parent")?)?;
            fs::copy(&f.source, &logical_file)?;
            sqlx::query("UPDATE artifacts SET path = ? WHERE id = ?")
                .bind(path)
                .bind(f.artifact.id.to_string())
                .execute(f.database.pool())
                .await?;
            assert!(f.cleanup().await.is_err(), "{policy}: {path:?}");
            assert_eq!(fs::read(&logical_file)?, fs::read(&f.source)?);
            assert_eq!(fs::read(&f.staged)?, fs::read(&f.source)?);
            let record = f
                .database
                .artifacts()
                .get(f.artifact.id)
                .await?
                .ok_or("artifact")?;
            assert_eq!(record.lifecycle, igor_core::ArtifactLifecycleState::Failed);
            assert_eq!(record.state, igor_core::ArtifactPublicationState::Staged);
        }
    }
    Ok(())
}

#[tokio::test]
async fn failed_cleanup_rejects_symlinks_above_runtime_roots() -> TestResult {
    for state in [false, true] {
        let mut f = FailedCleanupFixture::new().await?;
        f.diagnose().await?;
        let external = TempDir::new()?;
        let original = if state {
            &f.paths.state_dir
        } else {
            &f.paths.log_dir
        };
        let name = if state { "state" } else { "logs" };
        let moved = external.path().join(name);
        fs::rename(original, &moved)?;
        let link = f._directory.path().join("linked-ancestor");
        std::os::unix::fs::symlink(external.path(), &link)?;
        let external_file;
        if state {
            f.paths.state_dir = link.join(name);
            let relative = PathBuf::from("artifact-staging")
                .join(f.attempt_id.to_string())
                .join(f.artifact.id.to_string());
            f.staged = f.paths.state_dir.join(&relative);
            external_file = moved.join(relative);
            sqlx::query("UPDATE artifacts SET metadata_json = ? WHERE id = ?")
                .bind(json!({"staged_path":f.staged}).to_string())
                .bind(f.artifact.id.to_string())
                .execute(f.database.pool())
                .await?;
        } else {
            f.paths.log_dir = link.join(name);
            let attempt_dir = f.paths.log_dir.join(f.attempt_id.to_string());
            f.source = attempt_dir.join("partial.bin");
            external_file = moved.join(f.attempt_id.to_string()).join("partial.bin");
            sqlx::query("UPDATE attempt_processes SET stdout_path = ?, stderr_path = ? WHERE attempt_id = ?")
                .bind(attempt_dir.join("stdout.log").to_str()).bind(attempt_dir.join("stderr.log").to_str())
                .bind(f.attempt_id.to_string()).execute(f.database.pool()).await?;
        }
        let bytes = fs::read(&external_file)?;
        assert!(f.cleanup().await.is_err());
        assert_eq!(fs::read(external_file)?, bytes);
        assert_eq!(fs::read(&f.source)?, bytes);
        assert_eq!(fs::read(&f.staged)?, bytes);
        assert_eq!(
            f.database
                .artifacts()
                .get(f.artifact.id)
                .await?
                .ok_or("artifact")?
                .state,
            igor_core::ArtifactPublicationState::Staged
        );
    }
    Ok(())
}

#[tokio::test]
async fn failed_cleanup_rejects_nonlexical_runtime_roots() -> TestResult {
    for case in ["dot", "parent", "relative"] {
        let mut f = FailedCleanupFixture::new().await?;
        f.diagnose().await?;
        f.paths.log_dir = match case {
            "dot" => PathBuf::from(format!("{}/./logs", f._directory.path().display())),
            "parent" => PathBuf::from(format!("{}/project/../logs", f._directory.path().display())),
            "relative" => PathBuf::from("logs"),
            _ => return Err("unknown case".into()),
        };
        let attempt_dir = f.paths.log_dir.join(f.attempt_id.to_string());
        sqlx::query(
            "UPDATE attempt_processes SET stdout_path = ?, stderr_path = ? WHERE attempt_id = ?",
        )
        .bind(attempt_dir.join("stdout.log").to_str())
        .bind(attempt_dir.join("stderr.log").to_str())
        .bind(f.attempt_id.to_string())
        .execute(f.database.pool())
        .await?;
        assert!(f.cleanup().await.is_err(), "{case}");
        assert_eq!(fs::read(&f.source)?, fs::read(&f.staged)?);
        assert_eq!(
            f.database.artifacts().get(f.artifact.id).await?,
            Some(f.artifact.clone())
        );
    }
    Ok(())
}

#[tokio::test]
async fn failed_cleanup_checks_registered_project_and_publication_ancestors() -> TestResult {
    for case in [
        "foreign",
        "equal",
        "unregistered",
        "no-root",
        "cwd",
        "publication-link",
        "project-link",
        "dot-root",
    ] {
        let external = TempDir::new()?;
        let f = FailedCleanupFixture::with_configuration(
            json!({"policy":"delete-after-diagnosis", "keep_on_failure":[]}),
            |spec, project_root| match case {
                "foreign" => {
                    spec["result"]["publication_root"] = json!(external.path().join("publication"));
                    spec["result"]["extractor"]["cwd"] = json!(external.path());
                }
                "equal" => spec["result"]["publication_root"] = json!(project_root),
                "no-root" => spec["result"]["publication_root"] = json!(null),
                "cwd" => spec["result"]["extractor"]["cwd"] = json!(project_root.parent()),
                "publication-link" => {
                    spec["result"]["publication_root"] =
                        json!(project_root.join("link/outputs/publication"))
                }
                "dot-root" => {
                    spec["result"]["publication_root"] =
                        json!(format!("{}/./publication", project_root.display()))
                }
                _ => {}
            },
        )
        .await?;
        f.diagnose().await?;
        match case {
            "unregistered" => {
                sqlx::query("UPDATE projects SET registered = 0 WHERE id = (SELECT project_id FROM attempts WHERE id = ?)")
                    .bind(f.attempt_id.to_string()).execute(f.database.pool()).await?;
            }
            "publication-link" => {
                fs::create_dir_all(external.path().join("outputs/publication"))?;
                let link = f.project_root.join("link");
                std::os::unix::fs::symlink(external.path(), &link)?;
            }
            "project-link" => {
                fs::rename(&f.project_root, external.path().join("project"))?;
                std::os::unix::fs::symlink(external.path().join("project"), &f.project_root)?;
            }
            _ => {}
        }
        if matches!(case, "unregistered" | "no-root") {
            assert_eq!(f.cleanup().await?, 0, "{case}");
        } else {
            assert!(f.cleanup().await.is_err(), "{case}");
        }
        assert_eq!(fs::read(&f.source)?, fs::read(&f.staged)?);
        assert_eq!(
            f.database.artifacts().get(f.artifact.id).await?,
            Some(f.artifact.clone())
        );
    }
    Ok(())
}

#[tokio::test]
async fn failed_cleanup_accepts_extractor_cwd_inside_registered_project() -> TestResult {
    let f = FailedCleanupFixture::with_configuration(
        json!({"policy":"delete-after-diagnosis", "keep_on_failure":[]}),
        |spec, root| {
            spec["result"]["extractor"]["cwd"] = json!(root.join("results"));
            spec["result"]["publication_root"] = json!(root.join("results/artifacts"));
        },
    )
    .await?;
    f.diagnose().await?;
    assert_eq!(f.cleanup().await?, 1);
    assert!(!f.source.exists() && !f.staged.exists());
    Ok(())
}

#[tokio::test]
async fn failed_cleanup_replays_when_copy_parents_disappeared() -> TestResult {
    let f = FailedCleanupFixture::new().await?;
    f.diagnose().await?;
    let bytes = fs::read(&f.source)?;
    let nested = f
        .source
        .parent()
        .ok_or("source parent")?
        .join("nested/deeper/file.bin");
    fs::create_dir_all(nested.parent().ok_or("nested parent")?)?;
    fs::rename(&f.source, &nested)?;
    sqlx::query("UPDATE artifacts SET path = 'nested/deeper/file.bin' WHERE id = ?")
        .bind(f.artifact.id.to_string())
        .execute(f.database.pool())
        .await?;
    sqlx::query("CREATE TRIGGER reject_cleanup_event BEFORE INSERT ON events WHEN NEW.kind = 'cleanup_state_changed' BEGIN SELECT RAISE(ABORT, 'injected cleanup event failure'); END")
        .execute(f.database.pool()).await?;
    assert!(f.cleanup().await.is_err());
    assert!(!nested.exists() && !f.staged.exists());
    assert_eq!(
        f.database
            .artifacts()
            .get(f.artifact.id)
            .await?
            .ok_or("artifact")?
            .state,
        igor_core::ArtifactPublicationState::Staged
    );
    fs::remove_dir_all(
        nested
            .parent()
            .ok_or("nested parent")?
            .parent()
            .ok_or("nested ancestor")?,
    )?;
    fs::remove_dir_all(f.paths.state_dir.join("artifact-staging"))?;
    fs::write(f.source.with_file_name("survivor.bin"), &bytes)?;
    sqlx::query("DROP TRIGGER reject_cleanup_event")
        .execute(f.database.pool())
        .await?;
    assert_eq!(f.cleanup().await?, 1);
    let tombstone = f
        .database
        .artifacts()
        .get(f.artifact.id)
        .await?
        .ok_or("artifact")?;
    assert_eq!(
        tombstone.state,
        igor_core::ArtifactPublicationState::Removed
    );
    assert_eq!(
        tombstone.lifecycle,
        igor_core::ArtifactLifecycleState::Removed
    );
    assert_eq!(tombstone.sha256, f.artifact.sha256);
    assert_eq!(fs::read(f.source.with_file_name("survivor.bin"))?, bytes);
    assert_eq!(f.cleanup().await?, 0);
    Ok(())
}

#[tokio::test]
async fn failed_cleanup_registered_files_preflight_as_one_batch() -> TestResult {
    let f = FailedCleanupFixture::new().await?;
    f.diagnose().await?;
    let registered_path = f.source.with_file_name("registered.bin");
    fs::write(&registered_path, b"registered bytes")?;
    let registered = ArtifactRecord {
        id: uuid::Uuid::new_v4(),
        attempt_id: f.attempt_id,
        path: "registered.bin".into(),
        role: ArtifactRole::Checkpoint,
        sha256: Some(format!(
            "sha256:{:x}",
            sha2::Sha256::digest(b"registered bytes")
        )),
        size_bytes: Some(16),
        state: igor_core::ArtifactPublicationState::Registered,
        lifecycle: igor_core::ArtifactLifecycleState::Failed,
        diagnosis_required: true,
        metadata: json!({}),
    };
    f.database.artifacts().insert(&registered).await?;
    fs::write(&f.staged, b"tampered")?;
    assert!(f.cleanup().await.is_err());
    assert!(registered_path.is_file() && f.source.is_file());
    fs::copy(&f.source, &f.staged)?;
    // Final publication bytes are outside this cleanup's ownership, even if a failed
    // publication left the database with a staged row.
    let final_path = f
        .project_root
        .join("publication")
        .join(f.attempt_id.to_string())
        .join(f.artifact.id.to_string());
    fs::create_dir_all(final_path.parent().ok_or("publication parent")?)?;
    fs::write(&final_path, b"final published bytes")?;
    assert!(f.cleanup().await.is_err());
    assert!(registered_path.exists() && f.source.exists() && f.staged.exists());
    assert_eq!(fs::read(&final_path)?, b"final published bytes");
    fs::remove_file(final_path)?;
    assert_eq!(f.cleanup().await?, 2);
    assert!(!registered_path.exists());
    assert_eq!(
        f.database
            .artifacts()
            .get(registered.id)
            .await?
            .ok_or("registered")?
            .state,
        igor_core::ArtifactPublicationState::Removed
    );
    Ok(())
}

#[tokio::test]
async fn failed_attempt_with_extractor_does_not_enqueue_extraction() -> TestResult {
    let (_directory, database) = database().await?;
    synchronize_test_inventory(&database, 1, Vec::new()).await?;
    let project = project();
    database.projects().insert(&project).await?;
    let job = job(project.id);
    let mut attempt = attempt(&job, 1)?;
    let mut value = serde_json::to_value(&attempt)?;
    value["result"]["extractor"] = json!({
        "program":"python3", "args":["extract.py"], "cwd":"/tmp",
        "shell":"direct", "environment":{"inherit":"none","set":{}}
    });
    attempt = serde_json::from_value(value)?;
    database
        .jobs()
        .submit(
            &job,
            &attempt,
            0,
            &event(EventKind::JobSubmitted, json!({}))?,
            &event(EventKind::AttemptCreated, json!({}))?,
        )
        .await?;
    let claim = database
        .jobs()
        .claim_execution("worker", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("job not claimed"))?;
    database
        .jobs()
        .finish_execution(
            &claim,
            &ExecutionOutcome {
                state: AttemptState::Failed,
                exit_code: Some(1),
                term_signal: None,
                error: None,
            },
        )
        .await?;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM actions WHERE kind = 'extract_metrics'")
            .fetch_one(database.pool())
            .await?,
        0
    );
    assert!(
        database
            .actions()
            .claim_extraction("extractor", Duration::from_secs(30))
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn failed_attempt_log_tail_missing_paths_is_incomplete_but_job_finishes() -> TestResult {
    {
        let (_directory, database) = database().await?;
        synchronize_test_inventory(&database, 1, Vec::new()).await?;
        let project = project();
        database.projects().insert(&project).await?;
        let job = job(project.id);
        let attempt = attempt(&job, 1)?;
        database
            .jobs()
            .submit(
                &job,
                &attempt,
                0,
                &event(EventKind::JobSubmitted, json!({}))?,
                &event(EventKind::AttemptCreated, json!({}))?,
            )
            .await?;
        let claim = database
            .jobs()
            .claim_execution("worker", Duration::from_secs(30))
            .await?
            .ok_or_else(|| missing("job not claimed"))?;
        database
            .jobs()
            .finish_execution(
                &claim,
                &ExecutionOutcome {
                    state: AttemptState::Failed,
                    exit_code: Some(7),
                    term_signal: None,
                    error: None,
                },
            )
            .await?;
        let tails = database
            .jobs()
            .failed_log_tails(attempt.id())
            .await?
            .ok_or_else(|| missing("failed log tails row missing"))?;
        assert!(tails.stdout.is_empty());
        assert!(tails.stderr.is_empty());
        assert_eq!(tails.limit_kb, 512);
        assert!(!tails.complete);
        assert_eq!(
            database
                .jobs()
                .get_job(job.id)
                .await?
                .ok_or_else(|| missing("failed job missing"))?
                .state,
            JobState::Failed
        );
    }

    let (_directory, database) = database().await?;
    synchronize_test_inventory(&database, 1, Vec::new()).await?;
    let project = project();
    database.projects().insert(&project).await?;
    let job = job(project.id);
    let mut attempt = attempt(&job, 1)?;
    let mut value = serde_json::to_value(&attempt)?;
    value["result"]["failed_log_tail_kb"] = json!(0);
    attempt = serde_json::from_value(value)?;
    database
        .jobs()
        .submit(
            &job,
            &attempt,
            0,
            &event(EventKind::JobSubmitted, json!({}))?,
            &event(EventKind::AttemptCreated, json!({}))?,
        )
        .await?;
    let claim = database
        .jobs()
        .claim_execution("worker", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("job not claimed"))?;
    database
        .jobs()
        .finish_execution(
            &claim,
            &ExecutionOutcome {
                state: AttemptState::Failed,
                exit_code: Some(7),
                term_signal: None,
                error: None,
            },
        )
        .await?;
    let tails = database
        .jobs()
        .failed_log_tails(attempt.id())
        .await?
        .ok_or_else(|| missing("failed log tails row missing"))?;
    assert!(tails.stdout.is_empty());
    assert!(tails.stderr.is_empty());
    assert_eq!(tails.limit_kb, 0);
    assert!(tails.complete);
    assert_eq!(
        database
            .jobs()
            .get_job(job.id)
            .await?
            .ok_or_else(|| missing("failed job missing"))?
            .state,
        JobState::Failed
    );
    Ok(())
}

#[tokio::test]
async fn short_binary_logs_are_preserved_and_a_missing_stream_stays_incomplete() -> TestResult {
    for missing_stderr in [false, true] {
        let (directory, database) = database().await?;
        synchronize_test_inventory(&database, 1, Vec::new()).await?;
        let project = project();
        database.projects().insert(&project).await?;
        let job = job(project.id);
        let attempt = attempt(&job, 1)?;
        database
            .jobs()
            .submit(
                &job,
                &attempt,
                0,
                &event(EventKind::JobSubmitted, json!({}))?,
                &event(EventKind::AttemptCreated, json!({}))?,
            )
            .await?;
        let claim = database
            .jobs()
            .claim_execution("worker", Duration::from_secs(30))
            .await?
            .ok_or_else(|| missing("job not claimed"))?;
        let stdout = directory.path().join("stdout.log");
        let stderr = directory.path().join("stderr.log");
        fs::write(&stdout, b"out\0\xff")?;
        if !missing_stderr {
            fs::write(&stderr, b"err\xff\0")?;
        }
        database
            .jobs()
            .record_process_started(
                &claim,
                &ProcessStart {
                    pid: 42,
                    process_group_id: 42,
                    process_start_ticks: 1,
                    stdout_path: stdout,
                    stderr_path: stderr,
                },
            )
            .await?;
        database
            .jobs()
            .finish_execution(
                &claim,
                &ExecutionOutcome {
                    state: AttemptState::Failed,
                    exit_code: Some(7),
                    term_signal: None,
                    error: None,
                },
            )
            .await?;
        let tails = database
            .jobs()
            .failed_log_tails(attempt.id())
            .await?
            .ok_or_else(|| missing("missing failed log tails"))?;
        assert_eq!(tails.limit_kb, 512);
        assert_eq!(tails.stdout, b"out\0\xff");
        assert_eq!(
            tails.stderr,
            if missing_stderr {
                &b""[..]
            } else {
                &b"err\xff\0"[..]
            }
        );
        assert_eq!(tails.complete, !missing_stderr);
        assert_eq!(
            database
                .jobs()
                .get_job(job.id)
                .await?
                .ok_or_else(|| missing("missing failed job"))?
                .state,
            JobState::Failed
        );
    }
    Ok(())
}

#[tokio::test]
async fn successful_attempt_without_extractor_does_not_enqueue_extraction() -> TestResult {
    let (_directory, database) = database().await?;
    synchronize_test_inventory(&database, 1, Vec::new()).await?;
    let project = project();
    database.projects().insert(&project).await?;
    let job = job(project.id);
    let attempt = attempt(&job, 1)?;
    database
        .jobs()
        .submit(
            &job,
            &attempt,
            0,
            &event(EventKind::JobSubmitted, json!({}))?,
            &event(EventKind::AttemptCreated, json!({}))?,
        )
        .await?;
    let claim = database
        .jobs()
        .claim_execution("worker", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("job not claimed"))?;
    database
        .jobs()
        .finish_execution(
            &claim,
            &ExecutionOutcome {
                state: AttemptState::Succeeded,
                exit_code: Some(0),
                term_signal: None,
                error: None,
            },
        )
        .await?;
    assert!(
        database
            .jobs()
            .failed_log_tails(attempt.id())
            .await?
            .is_none()
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM actions WHERE kind = 'extract_metrics'")
            .fetch_one(database.pool())
            .await?,
        0
    );
    assert!(
        database
            .actions()
            .claim_extraction("extractor", Duration::from_secs(30))
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn extraction_replacement_claim_fences_stale_completion() -> TestResult {
    let (_directory, database) = database().await?;
    synchronize_test_inventory(&database, 1, Vec::new()).await?;
    let project = project();
    database.projects().insert(&project).await?;
    let job = job(project.id);
    let mut attempt = attempt(&job, 1)?;
    let mut value = serde_json::to_value(&attempt)?;
    value["result"]["extractor"] = json!({
        "program":"python3", "args":["extract.py"], "cwd":"/tmp",
        "shell":"direct", "environment":{"inherit":"none","set":{}}
    });
    attempt = serde_json::from_value(value)?;
    database
        .jobs()
        .submit(
            &job,
            &attempt,
            0,
            &event(EventKind::JobSubmitted, json!({}))?,
            &event(EventKind::AttemptCreated, json!({}))?,
        )
        .await?;
    let claim = database
        .jobs()
        .claim_execution("worker", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("job not claimed"))?;
    database
        .jobs()
        .finish_execution(
            &claim,
            &ExecutionOutcome {
                state: AttemptState::Succeeded,
                exit_code: Some(0),
                term_signal: None,
                error: None,
            },
        )
        .await?;
    let stale = database
        .actions()
        .claim_extraction("extractor-a", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("extraction action missing"))?;
    sqlx::query("UPDATE actions SET claim_expires_at = '2000-01-01T00:00:00.000Z' WHERE id = ?")
        .bind(stale.record_id.to_string())
        .execute(database.pool())
        .await?;
    let replacement = database
        .actions()
        .claim_extraction("extractor-b", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("expired extraction not reclaimed"))?;
    assert_ne!(stale.lease_id, replacement.lease_id);
    let document = json!({
        "schema_version": 1, "status": "success", "metrics": {"score": 4},
        "selection": {"split": "validation", "metric": "score", "value": 4, "checkpoint": "model.bin"}
    });
    assert!(
        database
            .actions()
            .complete_extraction(&stale, attempt.id(), &document)
            .await
            .is_err()
    );
    assert!(
        database
            .actions()
            .document_for_attempt(attempt.id())
            .await?
            .is_none()
    );
    for table in ["metrics", "metric_selections"] {
        let count: i64 = sqlx::query_scalar(&format!(
            "SELECT COUNT(*) FROM {table} WHERE attempt_id = ?"
        ))
        .bind(attempt.id().to_string())
        .fetch_one(database.pool())
        .await?;
        assert_eq!(count, 0, "{table} was published before the action event");
    }
    database
        .actions()
        .complete_extraction(&replacement, attempt.id(), &document)
        .await?;
    assert_eq!(
        database
            .actions()
            .document_for_attempt(attempt.id())
            .await?,
        Some(document)
    );
    Ok(())
}

#[tokio::test]
async fn extraction_duplicate_and_invalid_documents_do_not_mutate_completion() -> TestResult {
    let (_directory, database) = database().await?;
    synchronize_test_inventory(&database, 1, Vec::new()).await?;
    let project = project();
    database.projects().insert(&project).await?;
    let job = job(project.id);
    let mut attempt = attempt(&job, 1)?;
    let mut value = serde_json::to_value(&attempt)?;
    value["result"]["extractor"] = json!({
        "program":"python3", "args":["extract.py"], "cwd":"/tmp",
        "shell":"direct", "environment":{"inherit":"none","set":{}}
    });
    attempt = serde_json::from_value(value)?;
    database
        .jobs()
        .submit(
            &job,
            &attempt,
            0,
            &event(EventKind::JobSubmitted, json!({}))?,
            &event(EventKind::AttemptCreated, json!({}))?,
        )
        .await?;
    let claim = database
        .jobs()
        .claim_execution("worker", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("job not claimed"))?;
    database
        .jobs()
        .finish_execution(
            &claim,
            &ExecutionOutcome {
                state: AttemptState::Succeeded,
                exit_code: Some(0),
                term_signal: None,
                error: None,
            },
        )
        .await?;
    let claim = database
        .actions()
        .claim_extraction("extractor", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("extraction action missing"))?;
    let document = json!({"schema_version":1,"status":"success","metrics":{"score":4}});
    sqlx::query(
        "INSERT INTO metrics (attempt_id, name, value, document_json) VALUES (?, 'score', 9, '9')",
    )
    .bind(attempt.id().to_string())
    .execute(database.pool())
    .await?;
    assert!(matches!(
        database
            .actions()
            .complete_extraction(&claim, attempt.id(), &document)
            .await,
        Err(PersistenceError::Conflict {
            entity: "metric scalar"
        })
    ));
    assert!(
        database
            .actions()
            .document_for_attempt(attempt.id())
            .await?
            .is_none()
    );
    sqlx::query("DELETE FROM metrics WHERE attempt_id = ? AND name = 'score'")
        .bind(attempt.id().to_string())
        .execute(database.pool())
        .await?;
    database
        .actions()
        .complete_extraction(&claim, attempt.id(), &document)
        .await?;
    assert!(
        database
            .actions()
            .selection_for_attempt(attempt.id())
            .await?
            .is_none()
    );
    let indexed_before = row_counts(
        &database,
        &["metric_documents", "metrics", "metric_selections"],
    )
    .await?;
    assert_eq!(indexed_before, vec![1, 1, 0]);
    let events_before: i64 =
        sqlx::query_scalar("SELECT count(*) FROM events WHERE kind = 'action_state_changed'")
            .fetch_one(database.pool())
            .await?;
    assert!(
        database
            .actions()
            .complete_extraction(
                &claim,
                attempt.id(),
                &json!({"schema_version":1,"status":"success","metrics":{"score":9}})
            )
            .await
            .is_err()
    );
    assert!(
        database
            .actions()
            .complete_extraction(
                &claim,
                attempt.id(),
                &json!({"schema_version":99,"status":"success","metrics":{"score":9}})
            )
            .await
            .is_err()
    );
    assert_eq!(
        database
            .actions()
            .document_for_attempt(attempt.id())
            .await?,
        Some(document)
    );
    let events_after: i64 =
        sqlx::query_scalar("SELECT count(*) FROM events WHERE kind = 'action_state_changed'")
            .fetch_one(database.pool())
            .await?;
    assert_eq!(events_after, events_before);
    sqlx::query("UPDATE actions SET state = 'pending' WHERE id = ?")
        .bind(claim.record_id.to_string())
        .execute(database.pool())
        .await?;
    let replay = database
        .actions()
        .claim_extraction("replay", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("replayed extraction was not claimed"))?;
    database
        .actions()
        .complete_extraction(
            &replay,
            attempt.id(),
            &json!({"schema_version":1,"status":"success","metrics":{"score":4}}),
        )
        .await?;
    assert_eq!(
        row_counts(
            &database,
            &["metric_documents", "metrics", "metric_selections"]
        )
        .await?,
        indexed_before
    );
    Ok(())
}

#[tokio::test]
async fn failed_extraction_completion_event_rolls_back_document_and_action() -> TestResult {
    let (_directory, database) = database().await?;
    synchronize_test_inventory(&database, 1, Vec::new()).await?;
    let project = project();
    database.projects().insert(&project).await?;
    let job = job(project.id);
    let mut attempt = attempt(&job, 1)?;
    let mut value = serde_json::to_value(&attempt)?;
    value["result"]["extractor"] = json!({
        "program":"python3", "args":["extract.py"], "cwd":"/tmp",
        "shell":"direct", "environment":{"inherit":"none","set":{}}
    });
    attempt = serde_json::from_value(value)?;
    database
        .jobs()
        .submit(
            &job,
            &attempt,
            0,
            &event(EventKind::JobSubmitted, json!({}))?,
            &event(EventKind::AttemptCreated, json!({}))?,
        )
        .await?;
    let claim = database
        .jobs()
        .claim_execution("worker", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("job not claimed"))?;
    database
        .jobs()
        .finish_execution(
            &claim,
            &ExecutionOutcome {
                state: AttemptState::Succeeded,
                exit_code: Some(0),
                term_signal: None,
                error: None,
            },
        )
        .await?;
    let claim = database
        .actions()
        .claim_extraction("extractor", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("extraction action missing"))?;
    sqlx::query("CREATE TRIGGER reject_extraction_completion BEFORE INSERT ON events WHEN NEW.kind = 'action_state_changed' AND json_extract(NEW.payload_json, '$.data.state') = 'succeeded' BEGIN SELECT RAISE(ABORT, 'injected extraction event failure'); END")
        .execute(database.pool()).await?;
    let document = json!({
        "schema_version": 1, "status": "success", "metrics": {"score": 4},
        "selection": {"split": "validation", "metric": "score", "value": 4, "checkpoint": "model.bin"}
    });
    assert!(
        database
            .actions()
            .complete_extraction(&claim, attempt.id(), &document)
            .await
            .is_err()
    );
    assert!(
        database
            .actions()
            .document_for_attempt(attempt.id())
            .await?
            .is_none()
    );
    for table in ["metrics", "metric_selections"] {
        let count: i64 = sqlx::query_scalar(&format!(
            "SELECT COUNT(*) FROM {table} WHERE attempt_id = ?"
        ))
        .bind(attempt.id().to_string())
        .fetch_one(database.pool())
        .await?;
        assert_eq!(count, 0, "{table} was published before the action event");
    }
    let state: String = sqlx::query_scalar("SELECT state FROM actions WHERE id = ?")
        .bind(claim.record_id.to_string())
        .fetch_one(database.pool())
        .await?;
    assert_eq!(state, "running");
    let events: i64 = sqlx::query_scalar("SELECT count(*) FROM events WHERE kind = 'action_state_changed' AND json_extract(payload_json, '$.data.state') = 'succeeded'")
        .fetch_one(database.pool()).await?;
    assert_eq!(events, 0);
    Ok(())
}

#[tokio::test]
async fn stale_job_claim_cannot_transition_or_clear_replacement_lease() -> TestResult {
    let (_directory, database) = database().await?;
    let (_project, job) = insert_project_job(&database).await?;
    let old = database
        .jobs()
        .claim_queued("old-worker", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("old claim missing"))?;
    sqlx::query("UPDATE jobs SET claim_expires_at = '2000-01-01T00:00:00.000Z' WHERE id = ?")
        .bind(job.id.to_string())
        .execute(database.pool())
        .await?;
    let replacement = database
        .jobs()
        .claim_queued("new-worker", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("replacement claim missing"))?;
    let transition = event(
        EventKind::JobStateChanged,
        json!({"from": "running", "to": "succeeded"}),
    )?;
    let stale = database
        .jobs()
        .transition_claimed_job(
            job.id,
            old.lease_id,
            &old.owner,
            JobState::Succeeded,
            &transition,
        )
        .await;
    assert!(matches!(
        stale,
        Err(PersistenceError::Conflict {
            entity: "job claim"
        })
    ));
    let (state, claim_id, owner): (String, String, String) =
        sqlx::query_as("SELECT state, claim_id, claim_owner FROM jobs WHERE id = ?")
            .bind(job.id.to_string())
            .fetch_one(database.pool())
            .await?;
    assert_eq!(state, "running");
    assert_eq!(claim_id, replacement.lease_id.to_string());
    assert_eq!(owner, replacement.owner);
    database
        .jobs()
        .transition_claimed_job(
            job.id,
            replacement.lease_id,
            &replacement.owner,
            JobState::Succeeded,
            &transition,
        )
        .await?;
    Ok(())
}

#[tokio::test]
async fn composite_foreign_keys_reject_cross_project_and_event_mismatches() -> TestResult {
    let (_directory, database) = database().await?;
    let (first_project, first_job) = insert_project_job(&database).await?;
    let first_family = Family {
        id: FamilyId::new(),
        project_id: first_project.id,
        name: "first-family".into(),
    };
    let other_first_family = Family {
        id: FamilyId::new(),
        project_id: first_project.id,
        name: "other-first-family".into(),
    };
    database.families().insert_family(&first_family).await?;
    database
        .families()
        .insert_family(&other_first_family)
        .await?;
    let other_first_generation = Generation {
        family_id: other_first_family.id,
        identity: GenerationIdentity {
            id: GenerationId::new(),
            number: 1,
            source_revision: "other-revision".into(),
            protocol_digest: "other-digest".into(),
        },
        spec: json!({}),
    };
    database
        .families()
        .insert_generation(&other_first_generation)
        .await?;
    let mut wrong_generation_job = job(first_project.id);
    wrong_generation_job.family = Some(igor_core::FamilyMembership {
        family_id: first_family.id,
        generation: other_first_generation.identity,
        seed: igor_core::Seed(1),
    });
    assert!(
        database
            .jobs()
            .insert_job_with_event(
                &wrong_generation_job,
                0,
                &event(EventKind::JobSubmitted, json!({}))?,
            )
            .await
            .is_err()
    );
    let mut second_project = project();
    second_project.root = PathBuf::from("/tmp/research-second");
    second_project.config_path = PathBuf::from("/tmp/research-second/.igor/project.toml");
    database.projects().insert(&second_project).await?;
    let second_family = Family {
        id: FamilyId::new(),
        project_id: second_project.id,
        name: "second-family".into(),
    };
    database.families().insert_family(&second_family).await?;
    let second_generation = Generation {
        family_id: second_family.id,
        identity: GenerationIdentity {
            id: GenerationId::new(),
            number: 1,
            source_revision: "revision".into(),
            protocol_digest: "digest".into(),
        },
        spec: json!({}),
    };
    database
        .families()
        .insert_generation(&second_generation)
        .await?;

    let mut mismatched_job = job(first_project.id);
    mismatched_job.family = Some(igor_core::FamilyMembership {
        family_id: second_family.id,
        generation: second_generation.identity,
        seed: igor_core::Seed(1),
    });
    assert!(
        database
            .jobs()
            .insert_job_with_event(
                &mismatched_job,
                0,
                &event(EventKind::JobSubmitted, json!({}))?,
            )
            .await
            .is_err()
    );

    let second_job = job(second_project.id);
    database
        .jobs()
        .insert_job_with_event(&second_job, 0, &event(EventKind::JobSubmitted, json!({}))?)
        .await?;
    let second_attempt = attempt(&second_job, 1)?;
    database
        .jobs()
        .insert_attempt_with_event(
            &second_attempt,
            &event(EventKind::AttemptCreated, json!({}))?,
        )
        .await?;
    let other_first_job = job(first_project.id);
    database
        .jobs()
        .insert_job_with_event(
            &other_first_job,
            0,
            &event(EventKind::JobSubmitted, json!({}))?,
        )
        .await?;
    let other_first_attempt = attempt(&other_first_job, 1)?;
    database
        .jobs()
        .insert_attempt_with_event(
            &other_first_attempt,
            &event(EventKind::AttemptCreated, json!({}))?,
        )
        .await?;
    let arbitrary = event(EventKind::AttemptStateChanged, json!({}))?;
    assert!(
        database
            .events()
            .append(
                first_project.id,
                Some(first_job.id),
                Some(second_attempt.id()),
                &arbitrary
            )
            .await
            .is_err()
    );
    assert!(
        database
            .events()
            .append(
                first_project.id,
                Some(first_job.id),
                Some(other_first_attempt.id()),
                &arbitrary,
            )
            .await
            .is_err()
    );
    assert!(
        database
            .events()
            .append(first_project.id, Some(second_job.id), None, &arbitrary)
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shared_resource_leases_respect_total_capacity() -> TestResult {
    let (_directory, database) = database().await?;
    let (project, first_job) = insert_project_job(&database).await?;
    let second_job = job(project.id);
    database
        .jobs()
        .insert_job_with_event(
            &second_job,
            10,
            &event(EventKind::JobSubmitted, json!({"source": "test"}))?,
        )
        .await?;
    let third_job = job(project.id);
    database
        .jobs()
        .insert_job_with_event(
            &third_job,
            10,
            &event(EventKind::JobSubmitted, json!({"source": "test"}))?,
        )
        .await?;
    let resource = Resource {
        id: ResourceId::new(),
        name: "shared-capacity".into(),
        kind: "named".into(),
        capacity: 2,
        metadata: json!({}),
    };
    database.resources().insert(&resource).await?;

    let resources = database.resources();
    let (first, second) = tokio::join!(
        resources.acquire(
            resource.id,
            first_job.id,
            "worker-a",
            1,
            Duration::from_secs(30)
        ),
        resources.acquire(
            resource.id,
            second_job.id,
            "worker-b",
            1,
            Duration::from_secs(30)
        ),
    );
    assert!(first?.is_some());
    assert!(second?.is_some());
    assert!(
        resources
            .acquire(
                resource.id,
                third_job.id,
                "worker-c",
                1,
                Duration::from_secs(30)
            )
            .await?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn failed_event_insert_rolls_back_lifecycle_transition() -> TestResult {
    let (_directory, database) = database().await?;
    let (_project, job) = insert_project_job(&database).await?;
    sqlx::query("CREATE TRIGGER reject_test_transition BEFORE INSERT ON events WHEN NEW.kind = 'job_state_changed' BEGIN SELECT RAISE(ABORT, 'injected event failure'); END")
        .execute(database.pool()).await?;
    let event = Event::new(
        EventId::new(),
        EventKind::JobStateChanged,
        EventPayload::new(
            EventKind::JobStateChanged,
            1,
            json!({"from": "queued", "to": "cancelled"}),
        )?,
    )?;
    assert!(
        database
            .jobs()
            .transition_job(job.id, JobState::Cancelled, &event)
            .await
            .is_err()
    );
    let stored = database
        .jobs()
        .get_job(job.id)
        .await?
        .ok_or_else(|| missing("job missing"))?;
    assert_eq!(stored.state, JobState::Queued);
    let events = database.events().for_job(job.id).await?;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].event.kind, EventKind::JobSubmitted);
    Ok(())
}

#[tokio::test]
async fn failed_creation_event_rolls_back_job_and_attempt() -> TestResult {
    let (_directory, database) = database().await?;
    let project = project();
    database.projects().insert(&project).await?;
    let job = job(project.id);
    sqlx::query("CREATE TRIGGER reject_job_creation BEFORE INSERT ON events WHEN NEW.kind = 'job_submitted' BEGIN SELECT RAISE(ABORT, 'injected job creation event failure'); END")
        .execute(database.pool()).await?;
    assert!(
        database
            .jobs()
            .insert_job_with_event(&job, 10, &event(EventKind::JobSubmitted, json!({}))?)
            .await
            .is_err()
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM jobs")
            .fetch_one(database.pool())
            .await?,
        0
    );
    sqlx::query("DROP TRIGGER reject_job_creation")
        .execute(database.pool())
        .await?;
    database
        .jobs()
        .insert_job_with_event(&job, 10, &event(EventKind::JobSubmitted, json!({}))?)
        .await?;
    let attempt = attempt(&job, 1)?;
    sqlx::query("CREATE TRIGGER reject_attempt_creation BEFORE INSERT ON events WHEN NEW.kind = 'attempt_created' BEGIN SELECT RAISE(ABORT, 'injected attempt creation event failure'); END")
        .execute(database.pool()).await?;
    assert!(
        database
            .jobs()
            .insert_attempt_with_event(&attempt, &event(EventKind::AttemptCreated, json!({}))?,)
            .await
            .is_err()
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM attempts")
            .fetch_one(database.pool())
            .await?,
        0
    );
    Ok(())
}

#[tokio::test]
async fn failed_claim_events_roll_back_all_claim_families_and_attempt_transition() -> TestResult {
    let (_directory, database) = database().await?;
    let (project, job) = insert_project_job(&database).await?;
    let attempt = attempt(&job, 1)?;
    database
        .jobs()
        .insert_attempt_with_event(&attempt, &event(EventKind::AttemptCreated, json!({}))?)
        .await?;
    let action = ActionRecord {
        id: ActionId::new(),
        project_id: project.id,
        kind: "extract_metrics".into(),
        state: ActionState::Pending,
        spec: json!({}),
        idempotency_key: "rollback-action".into(),
    };
    database.actions().insert(&action).await?;
    let delivery = DeliveryRecord {
        id: DeliveryId::new(),
        project_id: project.id,
        channel: "local".into(),
        state: DeliveryState::Pending,
        payload: json!({}),
        idempotency_key: "rollback-delivery".into(),
    };
    database.deliveries().insert(&delivery, None).await?;
    let resource = Resource {
        id: ResourceId::new(),
        name: "rollback-resource".into(),
        kind: "named".into(),
        capacity: 1,
        metadata: json!({}),
    };
    database.resources().insert(&resource).await?;
    for (name, kind) in [
        ("reject_job_claim", "job_state_changed"),
        ("reject_attempt_transition", "attempt_state_changed"),
        ("reject_action_claim", "action_state_changed"),
        ("reject_delivery_claim", "delivery_state_changed"),
        ("reject_resource_claim", "resource_reserved"),
    ] {
        sqlx::query(&format!(
            "CREATE TRIGGER {name} BEFORE INSERT ON events WHEN NEW.kind = '{kind}' BEGIN SELECT RAISE(ABORT, 'injected event failure'); END"
        ))
        .execute(database.pool())
        .await?;
    }

    assert!(
        database
            .jobs()
            .claim_queued("worker", Duration::from_secs(30))
            .await
            .is_err()
    );
    assert!(
        database
            .jobs()
            .transition_attempt(
                attempt.id(),
                AttemptState::Starting,
                &event(EventKind::AttemptStateChanged, json!({}))?,
            )
            .await
            .is_err()
    );
    assert!(
        database
            .actions()
            .claim_pending("worker", Duration::from_secs(30))
            .await
            .is_err()
    );
    assert!(
        database
            .deliveries()
            .claim_pending("worker", Duration::from_secs(30))
            .await
            .is_err()
    );
    assert!(
        database
            .resources()
            .acquire(resource.id, job.id, "worker", 1, Duration::from_secs(30))
            .await
            .is_err()
    );

    let (job_state, job_claim): (String, Option<String>) =
        sqlx::query_as("SELECT state, claim_id FROM jobs WHERE id = ?")
            .bind(job.id.to_string())
            .fetch_one(database.pool())
            .await?;
    assert_eq!((job_state.as_str(), job_claim), ("queued", None));
    assert_eq!(
        database
            .jobs()
            .get_attempt(attempt.id())
            .await?
            .ok_or_else(|| missing("attempt missing"))?
            .state,
        AttemptState::Pending
    );
    for table in ["actions", "deliveries"] {
        let (state, claim, attempts): (String, Option<String>, i64) =
            sqlx::query_as(&format!("SELECT state, claim_id, attempts FROM {table}"))
                .fetch_one(database.pool())
                .await?;
        assert_eq!(state, "pending");
        assert_eq!(claim, None);
        assert_eq!(attempts, 0);
    }
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM resource_leases")
            .fetch_one(database.pool())
            .await?,
        0
    );
    Ok(())
}

#[tokio::test]
async fn active_outbox_states_require_leases_and_cannot_be_inserted() -> TestResult {
    let (_directory, database) = database().await?;
    let project = project();
    database.projects().insert(&project).await?;
    let action = ActionRecord {
        id: ActionId::new(),
        project_id: project.id,
        kind: "extract_metrics".into(),
        state: ActionState::Running,
        spec: json!({}),
        idempotency_key: "invalid-action".into(),
    };
    assert!(database.actions().insert(&action).await.is_err());
    let delivery = DeliveryRecord {
        id: DeliveryId::new(),
        project_id: project.id,
        channel: "local".into(),
        state: DeliveryState::Delivering,
        payload: json!({}),
        idempotency_key: "invalid-delivery".into(),
    };
    assert!(database.deliveries().insert(&delivery, None).await.is_err());
    assert!(
        sqlx::query("INSERT INTO actions (id, project_id, kind, state, spec_json, idempotency_key, available_at) VALUES (?, ?, 'extract_metrics', 'running', '{}', 'direct-invalid', '2000-01-01T00:00:00.000Z')")
            .bind(ActionId::new().to_string())
            .bind(project.id.to_string())
            .execute(database.pool())
            .await
            .is_err()
    );
    assert!(
        sqlx::query("INSERT INTO jobs (id, project_id, name, state, submission_order, spec_json) VALUES (?, ?, 'invalid-running', 'running', 1, '{}')")
            .bind(JobId::new().to_string())
            .bind(project.id.to_string())
            .execute(database.pool())
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn foreign_keys_apply_to_every_connection() -> TestResult {
    let (_directory, database) = database().await?;
    let barrier = Arc::new(Barrier::new(5));
    let mut handles = Vec::new();
    for _ in 0..4 {
        let pool = database.pool().clone();
        let barrier = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            let mut connection = pool.acquire().await?;
            barrier.wait().await;
            let foreign_keys = sqlx::query_scalar::<_, i64>("PRAGMA foreign_keys")
                .fetch_one(&mut *connection)
                .await?;
            let journal_mode = sqlx::query_scalar::<_, String>("PRAGMA journal_mode")
                .fetch_one(&mut *connection)
                .await?;
            Ok::<_, sqlx::Error>((foreign_keys, journal_mode))
        }));
    }
    barrier.wait().await;
    for handle in handles {
        let (foreign_keys, journal_mode) = handle.await??;
        assert_eq!(foreign_keys, 1);
        assert_eq!(journal_mode, "wal");
    }
    Ok(())
}

#[tokio::test]
async fn busy_timeout_is_short_and_bounded() -> TestResult {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("busy.db");
    let database = Database::open_with_options(
        &path,
        DatabaseOptions {
            busy_timeout: Duration::from_millis(100),
            ..DatabaseOptions::default()
        },
    )
    .await?;
    let mut lock = database.pool().acquire().await?;
    sqlx::query("BEGIN IMMEDIATE").execute(&mut *lock).await?;
    let started = Instant::now();
    let result = sqlx::query("INSERT INTO projects (id, name, root_path, config_path) VALUES (?, 'locked', '/', '/config')")
        .bind(ProjectId::new().to_string()).execute(database.pool()).await;
    let elapsed = started.elapsed();
    sqlx::query("ROLLBACK").execute(&mut *lock).await?;
    assert!(result.is_err());
    assert!(elapsed >= Duration::from_millis(70));
    assert!(elapsed < Duration::from_secs(1));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn online_backup_during_writes_restores_cleanly() -> TestResult {
    let directory = tempfile::tempdir()?;
    let source = Database::open(directory.path().join("source.db")).await?;
    let destination = directory.path().join("backup/restored.db");
    let (first_write_tx, first_write_rx) = oneshot::channel();
    let (stop_tx, mut stop_rx) = oneshot::channel();
    let writer = source.clone();
    let handle = tokio::spawn(async move {
        let mut first_write_tx = Some(first_write_tx);
        let mut sequence = 0_u64;
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                result = async {
                    sequence += 1;
                    let project = Project {
                        id: ProjectId::new(), name: format!("project-{sequence}"),
                        root: PathBuf::from(format!("/tmp/project-{sequence}")),
                        config_path: PathBuf::from(format!("/tmp/project-{sequence}/config")),
                    };
                    writer.projects().insert(&project).await
                } => {
                    result?;
                    if let Some(sender) = first_write_tx.take() { let _ = sender.send(()); }
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
        }
        Ok::<(), igor_core::PersistenceError>(())
    });
    first_write_rx.await?;
    source.backup(&destination).await?;
    let _ = stop_tx.send(());
    handle.await??;
    let restored = Database::open(&destination).await?;
    restored.integrity_check(IntegrityCheck::Full).await?;
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM projects")
        .fetch_one(restored.pool())
        .await?;
    assert!(count > 0);
    assert!(source.backup(&destination).await.is_err());
    let retry_destination = directory.path().join("backup/retry.db");
    std::fs::write(&retry_destination, b"occupied")?;
    assert!(source.backup(&retry_destination).await.is_err());
    std::fs::remove_file(&retry_destination)?;
    source.backup(&retry_destination).await?;
    let retry = Database::open(&retry_destination).await?;
    retry.integrity_check(IntegrityCheck::Full).await?;
    let backup_directory = destination
        .parent()
        .ok_or_else(|| missing("backup parent missing"))?;
    assert!(
        std::fs::read_dir(backup_directory)?
            .filter_map(Result::ok)
            .all(|entry| !entry.file_name().to_string_lossy().ends_with(".tmp"))
    );
    Ok(())
}

#[tokio::test]
async fn project_registration_is_idempotent_and_listed() -> TestResult {
    let (_directory, database) = database().await?;
    let first = project();
    let registered = database.projects().register(&first).await?;
    let mut duplicate = first.clone();
    duplicate.id = ProjectId::new();
    duplicate.name = "renamed request".into();
    let repeated = database.projects().register(&duplicate).await?;
    assert_eq!(registered, repeated);
    assert_eq!(database.projects().by_root(&first.root).await?, Some(first));
    assert_eq!(database.projects().list().await?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn project_removal_preserves_history_and_registration_can_be_restored() -> TestResult {
    let (_directory, database) = database().await?;
    let registered_project = project();
    database.projects().register(&registered_project).await?;
    let removed = database.projects().remove(&registered_project.root).await?;
    assert_eq!(removed, registered_project);
    assert!(database.projects().list().await?.is_empty());
    assert_eq!(
        database
            .projects()
            .by_root(&registered_project.root)
            .await?,
        None
    );
    assert_eq!(database.projects().get(registered_project.id).await?, None);
    assert!(matches!(
        database.projects().remove(&registered_project.root).await,
        Err(PersistenceError::NotFound { entity: "project" })
    ));
    assert_eq!(
        database.projects().register(&registered_project).await?,
        registered_project
    );

    let mut active_project = project();
    active_project.id = ProjectId::new();
    active_project.root = PathBuf::from("/tmp/active-project");
    active_project.config_path = active_project.root.join(".igor/project.toml");
    database.projects().insert(&active_project).await?;
    let active_job = job(active_project.id);
    database
        .jobs()
        .insert_job_with_event(
            &active_job,
            10,
            &event(EventKind::JobSubmitted, json!({"source": "test"}))?,
        )
        .await?;
    assert!(matches!(
        database.projects().remove(&active_project.root).await,
        Err(PersistenceError::Conflict { entity: "project" })
    ));
    sqlx::query("UPDATE jobs SET state = 'failed' WHERE id = ?")
        .bind(active_job.id.to_string())
        .execute(database.pool())
        .await?;
    database.projects().remove(&active_project.root).await?;
    let history = database.jobs().list(Some(active_project.id)).await?;
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].spec, active_job);
    let blocked_job = job(active_project.id);
    assert!(
        database
            .jobs()
            .insert_job_with_event(
                &blocked_job,
                10,
                &event(EventKind::JobSubmitted, json!({"source": "test"}))?,
            )
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn persisted_legacy_git_attempt_remains_readable() -> TestResult {
    let (_directory, database) = database().await?;
    let (project, job) = insert_project_job(&database).await?;
    let attempt = attempt(&job, 1)?;
    let mut document = serde_json::to_value(&attempt)?;
    document["source"] = json!({
        "kind": "git_revision",
        "identity": "0123456789abcdef"
    });
    sqlx::query("INSERT INTO attempts (id, job_id, project_id, sequence, state, spec_json) VALUES (?, ?, ?, 1, 'pending', ?)")
        .bind(attempt.id().to_string())
        .bind(job.id.to_string())
        .bind(project.id.to_string())
        .bind(serde_json::to_string(&document)?)
        .execute(database.pool())
        .await?;
    let attempts = database.jobs().attempts_for_job(job.id).await?;
    assert!(matches!(
        attempts[0].spec.source(),
        SourceIdentity::GitRevision(revision) if revision == "0123456789abcdef"
    ));
    Ok(())
}

#[tokio::test]
async fn submission_is_atomic_and_allocates_global_order() -> TestResult {
    let (_directory, database) = database().await?;
    let first_project = project();
    database.projects().insert(&first_project).await?;
    let mut second_project = project();
    second_project.root = PathBuf::from("/tmp/second-project");
    second_project.config_path = second_project.root.join(".igor/project.toml");
    database.projects().insert(&second_project).await?;

    let first_job = job(first_project.id);
    let first_attempt = attempt(&first_job, 1)?;
    let first = database
        .jobs()
        .submit(
            &first_job,
            &first_attempt,
            9,
            &event(EventKind::JobSubmitted, json!({}))?,
            &event(EventKind::AttemptCreated, json!({}))?,
        )
        .await?;
    let second_job = job(second_project.id);
    let second_attempt = attempt(&second_job, 1)?;
    let second = database
        .jobs()
        .submit(
            &second_job,
            &second_attempt,
            1,
            &event(EventKind::JobSubmitted, json!({}))?,
            &event(EventKind::AttemptCreated, json!({}))?,
        )
        .await?;
    assert_eq!((first.submission_order, second.submission_order), (1, 2));
    assert_eq!(database.jobs().list(None).await?.len(), 2);
    let detail = database
        .jobs()
        .detail(first_job.id)
        .await?
        .ok_or_else(|| missing("submitted job missing"))?;
    assert_eq!(detail.attempts.len(), 1);
    let events = database.events().for_job(first_job.id).await?;
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].job_id, Some(first_job.id));
    assert_eq!(events[1].attempt_id, Some(first_attempt.id()));

    let failed_job = job(first_project.id);
    let failed_attempt = attempt(&failed_job, 1)?;
    let duplicate_event = event(EventKind::JobSubmitted, json!({}))?;
    let invalid_attempt_event = Event {
        id: duplicate_event.id,
        kind: EventKind::AttemptCreated,
        payload: EventPayload::new(EventKind::AttemptCreated, 1, json!({}))?,
    };
    assert!(
        database
            .jobs()
            .submit(
                &failed_job,
                &failed_attempt,
                0,
                &duplicate_event,
                &invalid_attempt_event,
            )
            .await
            .is_err()
    );
    assert!(database.jobs().get_job(failed_job.id).await?.is_none());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_submissions_receive_distinct_global_order() -> TestResult {
    let (_directory, database) = database().await?;
    let project = project();
    database.projects().insert(&project).await?;
    let barrier = Arc::new(Barrier::new(3));
    let mut handles = Vec::new();
    for _ in 0..2 {
        let database = database.clone();
        let barrier = barrier.clone();
        let job = job(project.id);
        let attempt = attempt(&job, 1)?;
        let job_event = event(EventKind::JobSubmitted, json!({}))?;
        let attempt_event = event(EventKind::AttemptCreated, json!({}))?;
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            database
                .jobs()
                .submit(&job, &attempt, 0, &job_event, &attempt_event)
                .await
        }));
    }
    barrier.wait().await;
    let mut orders = BTreeSet::new();
    for handle in handles {
        orders.insert(handle.await??.submission_order);
    }
    assert_eq!(orders, BTreeSet::from([1, 2]));
    Ok(())
}

#[tokio::test]
async fn cancellation_waits_for_external_writer_before_reading() -> TestResult {
    job_mutation_waits_for_external_writer(false).await
}

#[tokio::test]
async fn project_registration_and_removal_wait_for_external_writer_before_reading() -> TestResult {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("project-writer.db");
    let database = Database::open_with_options(
        &path,
        DatabaseOptions {
            busy_timeout: Duration::from_secs(2),
            ..DatabaseOptions::default()
        },
    )
    .await?;
    let other = Database::open(&path).await?;
    let project = project();
    for remove in [false, true] {
        let mut writer = other.pool().begin_with("BEGIN IMMEDIATE").await?;
        // A real independent write makes a deferred reader's upgrade unsafe in WAL.
        sqlx::query("UPDATE projects SET updated_at=updated_at")
            .execute(&mut *writer)
            .await?;
        let repositories = database.clone();
        let candidate = project.clone();
        let task = tokio::spawn(async move {
            if remove {
                repositories.projects().remove(&candidate.root).await
            } else {
                repositories.projects().register(&candidate).await
            }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        let completed_before_release = task.is_finished();
        writer.commit().await?;
        let result = task.await?;
        assert!(
            !completed_before_release,
            "project mutation upgraded a deferred reader: {result:?}"
        );
        assert_eq!(result?, project);
        assert_eq!(database.projects().get(project.id).await?.is_none(), remove);
    }
    Ok(())
}

#[tokio::test]
async fn retry_waits_for_external_writer_before_reading() -> TestResult {
    job_mutation_waits_for_external_writer(true).await
}

async fn job_mutation_waits_for_external_writer(retry: bool) -> TestResult {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("writer-contention.db");
    let database = Database::open_with_options(
        &path,
        DatabaseOptions {
            busy_timeout: Duration::from_secs(2),
            ..DatabaseOptions::default()
        },
    )
    .await?;
    synchronize_test_inventory(&database, 1, Vec::new()).await?;
    let project = project();
    database.projects().insert(&project).await?;
    let job = job(project.id);
    let attempt = attempt(&job, 1)?;
    database
        .jobs()
        .submit(
            &job,
            &attempt,
            0,
            &event(EventKind::JobSubmitted, json!({}))?,
            &event(EventKind::AttemptCreated, json!({}))?,
        )
        .await?;
    let claim = database
        .jobs()
        .claim_execution("contention-test", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("contention job was not claimed"))?;
    assert_eq!(claim.job.state, JobState::Running);
    database
        .jobs()
        .record_process_started(
            &claim,
            &ProcessStart {
                pid: 1234,
                process_group_id: 1234,
                process_start_ticks: 9876,
                stdout_path: directory.path().join("stdout.log"),
                stderr_path: directory.path().join("stderr.log"),
            },
        )
        .await?;
    if retry {
        database
            .jobs()
            .finish_execution(
                &claim,
                &ExecutionOutcome {
                    state: AttemptState::Failed,
                    exit_code: Some(7),
                    term_signal: None,
                    error: None,
                },
            )
            .await?;
        assert_eq!(
            database
                .jobs()
                .get_job(job.id)
                .await?
                .ok_or_else(|| missing("failed contention job missing"))?
                .state,
            JobState::Failed
        );
    }
    let events_before = database.events().for_job(job.id).await?.len();

    // A separate connection reserves the WAL writer while the repository method
    // starts. The old SELECT-first transaction fails its upgrade immediately.
    let mut external =
        SqliteConnection::connect_with(&sqlx::sqlite::SqliteConnectOptions::new().filename(&path))
            .await?;
    let mut held_writer = external.begin().await?;
    sqlx::query("UPDATE projects SET name = name WHERE id = ?")
        .bind(project.id.to_string())
        .execute(&mut *held_writer)
        .await?;
    let worker_database = database.clone();
    let job_id = job.id;
    let (started_tx, started_rx) = oneshot::channel();
    let task = tokio::spawn(async move {
        let _ = started_tx.send(());
        if retry {
            worker_database.jobs().retry(job_id).await
        } else {
            worker_database
                .jobs()
                .request_cancellation(job_id, Duration::from_secs(3))
                .await
        }
    });
    started_rx.await?;
    tokio::time::sleep(Duration::from_millis(20)).await;
    held_writer.commit().await?;
    let detail = task.await??;
    assert_eq!(
        serde_json::to_value(&detail.job.spec)?,
        serde_json::to_value(&job)?
    );
    if retry {
        assert_eq!(detail.job.state, JobState::Queued);
        assert_eq!(detail.attempts.len(), 2);
        assert_eq!(detail.attempts[0].state, AttemptState::Failed);
        assert_eq!(detail.attempts[1].state, AttemptState::Pending);
        let new_attempt = &detail.attempts[1].spec;
        assert_eq!(new_attempt.sequence(), 2);
        assert_ne!(new_attempt.id(), attempt.id());
        assert_eq!(new_attempt.source(), attempt.source());
        assert_eq!(new_attempt.configuration(), attempt.configuration());
        assert_eq!(new_attempt.result(), attempt.result());
        assert_eq!(new_attempt.command(), attempt.command());
        assert_eq!(new_attempt.executor(), attempt.executor());
        assert_eq!(new_attempt.resources(), attempt.resources());
        assert_eq!(new_attempt.family(), attempt.family());
        assert_eq!(
            database.events().for_job(job.id).await?.len(),
            events_before + 2
        );
    } else {
        assert_eq!(detail.job.state, JobState::Running);
        assert_eq!(detail.attempts.len(), 1);
        assert_eq!(detail.attempts[0].state, AttemptState::Running);
        assert_eq!(detail.attempts[0].spec.id(), attempt.id());
        let grace = database
            .jobs()
            .cancellation_grace(&claim)
            .await?
            .ok_or_else(|| missing("contention cancellation grace missing"))?;
        assert!(grace > Duration::from_secs(2));
        assert!(grace <= Duration::from_secs(3));
        assert_eq!(
            database.events().for_job(job.id).await?.len(),
            events_before
        );
    }
    Ok(())
}

#[tokio::test]
async fn execution_claims_priority_fifo_and_persists_process_outcomes() -> TestResult {
    let (_directory, database) = database().await?;
    synchronize_test_inventory(&database, 1, Vec::new()).await?;
    let project = project();
    database.projects().insert(&project).await?;
    let mut jobs = Vec::new();
    for (name, priority) in [
        ("first", 0),
        ("second", 0),
        ("urgent", 10),
        ("cancel-me", -1),
    ] {
        let mut job = job(project.id);
        job.name = name.into();
        let attempt = attempt(&job, 1)?;
        database
            .jobs()
            .submit(
                &job,
                &attempt,
                priority,
                &event(EventKind::JobSubmitted, json!({}))?,
                &event(EventKind::AttemptCreated, json!({}))?,
            )
            .await?;
        jobs.push((job, attempt));
    }

    let urgent = database
        .jobs()
        .claim_execution("worker-a", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("urgent execution was not claimed"))?;
    assert_eq!(urgent.job.spec.name, "urgent");
    assert_eq!(urgent.job.state, JobState::Running);
    assert_eq!(urgent.attempt.state, AttemptState::Starting);
    let cancel_job = jobs
        .iter()
        .find(|(job, _)| job.name == "cancel-me")
        .ok_or_else(|| missing("queued cancellation fixture"))?;
    let cancelled = database
        .jobs()
        .request_cancellation(cancel_job.0.id, Duration::from_secs(1))
        .await?;
    assert_eq!(cancelled.job.state, JobState::Cancelled);
    assert_eq!(cancelled.attempts[0].state, AttemptState::Cancelled);
    assert!(
        database
            .jobs()
            .claim_execution("worker-b", Duration::from_secs(30))
            .await?
            .is_none()
    );
    assert!(
        database
            .jobs()
            .heartbeat_execution(&urgent, Duration::from_secs(30))
            .await
            .is_err()
    );
    let process = ProcessStart {
        pid: 1234,
        process_group_id: 1234,
        process_start_ticks: 9876,
        stdout_path: PathBuf::from("/tmp/igor/stdout.log"),
        stderr_path: PathBuf::from("/tmp/igor/stderr.log"),
    };
    database
        .jobs()
        .record_process_started(&urgent, &process)
        .await?;
    database
        .jobs()
        .heartbeat_execution(&urgent, Duration::from_secs(30))
        .await?;
    let recorded = database
        .jobs()
        .process_for_attempt(urgent.attempt.spec.id())
        .await?
        .ok_or_else(|| missing("process metadata was not persisted"))?;
    assert_eq!(recorded.pid, process.pid);
    assert_eq!(recorded.process_group_id, process.process_group_id);
    assert_eq!(recorded.process_start_ticks, process.process_start_ticks);
    database
        .jobs()
        .finish_execution(
            &urgent,
            &ExecutionOutcome {
                state: AttemptState::Succeeded,
                exit_code: Some(0),
                term_signal: None,
                error: None,
            },
        )
        .await?;
    assert_eq!(
        database
            .jobs()
            .get_job(urgent.job.spec.id)
            .await?
            .ok_or_else(|| missing("finished job missing"))?
            .state,
        JobState::Succeeded
    );
    assert_eq!(
        database
            .jobs()
            .get_attempt(urgent.attempt.spec.id())
            .await?
            .ok_or_else(|| missing("finished attempt missing"))?
            .state,
        AttemptState::Succeeded
    );
    assert_eq!(
        database
            .jobs()
            .process_for_attempt(urgent.attempt.spec.id())
            .await?
            .ok_or_else(|| missing("finished process metadata missing"))?
            .exit_code,
        Some(0)
    );

    let first = database
        .jobs()
        .claim_execution("worker-a", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("first FIFO execution was not claimed"))?;
    assert_eq!(first.job.spec.name, "first");
    database
        .jobs()
        .finish_execution(
            &first,
            &ExecutionOutcome {
                state: AttemptState::Failed,
                exit_code: Some(7),
                term_signal: None,
                error: None,
            },
        )
        .await?;
    assert_eq!(
        database
            .jobs()
            .get_job(first.job.spec.id)
            .await?
            .ok_or_else(|| missing("failed job missing"))?
            .state,
        JobState::Failed
    );
    let next = database
        .jobs()
        .claim_execution("worker-a", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("second FIFO execution was not claimed"))?;
    assert_eq!(next.job.spec.name, "second");
    database
        .jobs()
        .record_process_started(
            &next,
            &ProcessStart {
                pid: 4321,
                process_group_id: 4321,
                process_start_ticks: 6789,
                stdout_path: PathBuf::from("/tmp/igor/retry-stdout.log"),
                stderr_path: PathBuf::from("/tmp/igor/retry-stderr.log"),
            },
        )
        .await?;
    let recovered = database
        .jobs()
        .claim_recovery("worker-b", Duration::from_secs(30))
        .await?;
    assert!(recovered.is_none());
    database.jobs().release_execution(&next).await?;
    let recovered = database
        .jobs()
        .claim_recovery("worker-b", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("running execution was not recovered"))?;
    assert_eq!(recovered.claim.attempt.spec.id(), next.attempt.spec.id());
    assert_eq!(
        recovered.process.as_ref().map(|process| process.pid),
        Some(4321)
    );
    assert!(
        database
            .jobs()
            .heartbeat_execution(&next, Duration::from_secs(30))
            .await
            .is_err()
    );
    let cancellation = database
        .jobs()
        .request_cancellation(next.job.spec.id, Duration::from_secs(3))
        .await?;
    assert_eq!(cancellation.job.state, JobState::Running);
    let grace = database
        .jobs()
        .cancellation_grace(&recovered.claim)
        .await?
        .ok_or_else(|| missing("cancellation grace period"))?;
    assert!(grace <= Duration::from_secs(3));
    assert!(grace > Duration::from_secs(2));
    database
        .jobs()
        .finish_execution(
            &recovered.claim,
            &ExecutionOutcome {
                state: AttemptState::Cancelled,
                exit_code: None,
                term_signal: Some(15),
                error: Some("execution cancelled".into()),
            },
        )
        .await?;
    let retried = database.jobs().retry(next.job.spec.id).await?;
    assert_eq!(retried.job.state, JobState::Queued);
    assert_eq!(retried.attempts.len(), 2);
    assert_eq!(retried.attempts[0].state, AttemptState::Cancelled);
    assert_eq!(retried.attempts[1].state, AttemptState::Pending);
    assert_eq!(retried.attempts[1].spec.sequence(), 2);
    assert_eq!(
        retried.attempts[0].spec.source(),
        retried.attempts[1].spec.source()
    );
    let retry_claim = database
        .jobs()
        .claim_execution("worker-a", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("retry execution was not claimed"))?;
    assert_eq!(retry_claim.attempt.spec.sequence(), 2);
    assert_eq!(retry_claim.attempt.spec.id(), retried.attempts[1].spec.id());
    let interrupted_start = database
        .jobs()
        .claim_recovery("worker-b", Duration::from_secs(30))
        .await?;
    assert!(interrupted_start.is_none());
    database.jobs().release_execution(&retry_claim).await?;
    let interrupted_start = database
        .jobs()
        .claim_recovery("worker-b", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("starting execution was not recovered"))?;
    assert!(interrupted_start.process.is_none());
    database
        .jobs()
        .finish_execution(
            &interrupted_start.claim,
            &ExecutionOutcome {
                state: AttemptState::Lost,
                exit_code: None,
                term_signal: None,
                error: Some("process identity missing".into()),
            },
        )
        .await?;
    assert_eq!(
        database
            .jobs()
            .get_job(next.job.spec.id)
            .await?
            .ok_or_else(|| missing("lost retry job"))?
            .state,
        JobState::Lost
    );
    Ok(())
}

#[tokio::test]
async fn execution_claims_age_priority_and_break_effective_ties_by_submission_order() -> TestResult
{
    let (_directory, database) = database().await?;
    synchronize_test_inventory(&database, 1, Vec::new()).await?;
    let project = project();
    database.projects().insert(&project).await?;

    let mut aged = job(project.id);
    aged.name = "aged".into();
    let aged_attempt = attempt(&aged, 1)?;
    database
        .jobs()
        .submit(
            &aged,
            &aged_attempt,
            0,
            &event(EventKind::JobSubmitted, json!({}))?,
            &event(EventKind::AttemptCreated, json!({}))?,
        )
        .await?;

    let mut later_aged = job(project.id);
    later_aged.name = "later-aged".into();
    let later_aged_attempt = attempt(&later_aged, 1)?;
    database
        .jobs()
        .submit(
            &later_aged,
            &later_aged_attempt,
            1,
            &event(EventKind::JobSubmitted, json!({}))?,
            &event(EventKind::AttemptCreated, json!({}))?,
        )
        .await?;

    let mut recent_high = job(project.id);
    recent_high.name = "recent-high".into();
    let recent_high_attempt = attempt(&recent_high, 1)?;
    database
        .jobs()
        .submit(
            &recent_high,
            &recent_high_attempt,
            10,
            &event(EventKind::JobSubmitted, json!({}))?,
            &event(EventKind::AttemptCreated, json!({}))?,
        )
        .await?;

    sqlx::query(
        "UPDATE jobs SET submitted_at = CASE id
             WHEN ? THEN strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-11 hours')
             WHEN ? THEN strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-10 hours')
             ELSE submitted_at END",
    )
    .bind(aged.id.to_string())
    .bind(later_aged.id.to_string())
    .execute(database.pool())
    .await?;

    let claim = database
        .jobs()
        .claim_execution("worker-a", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("aged execution was not claimed"))?;
    assert_eq!(claim.job.spec.id, aged.id);
    assert_eq!(claim.job.priority, 0);
    assert_eq!(claim.job.submission_order, 1);
    assert_eq!(
        database
            .jobs()
            .get_job(aged.id)
            .await?
            .ok_or_else(|| missing("aged job missing"))?
            .priority,
        0
    );
    Ok(())
}

#[tokio::test]
async fn container_identity_is_durable_unique_and_starts_atomically() -> TestResult {
    let (_directory, database) = database().await?;
    synchronize_test_inventory(&database, 2, Vec::new()).await?;
    let project = project();
    database.projects().insert(&project).await?;

    let mut submitted = Vec::new();
    for name in ["first-container", "second-container"] {
        let mut docker_job = job(project.id);
        docker_job.name = name.into();
        docker_job.resources.mode = ResourceMode::Shared;
        docker_job.executor = ExecutorSpec::Docker(DockerExecutorSpec {
            image: "example/image:tag".into(),
            digest: None,
            workdir: Some(PathBuf::from("/workspace")),
            mounts: Vec::new(),
            remove_container: true,
        });
        let docker_attempt = attempt(&docker_job, 1)?;
        database
            .jobs()
            .submit(
                &docker_job,
                &docker_attempt,
                0,
                &event(EventKind::JobSubmitted, json!({}))?,
                &event(EventKind::AttemptCreated, json!({}))?,
            )
            .await?;
        submitted.push(docker_job);
    }
    let first = database
        .jobs()
        .claim_execution("worker-a", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("first Docker claim missing"))?;
    let second = database
        .jobs()
        .claim_execution("worker-b", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("second Docker claim missing"))?;
    assert_eq!(first.job.spec.id, submitted[0].id);
    assert_eq!(second.job.spec.id, submitted[1].id);

    let image = DockerImageIdentity {
        reference: "example/image:tag".into(),
        image_id: format!("sha256:{}", "a".repeat(64)),
    };
    let first_container = ContainerCreate {
        container_id: "container-one".into(),
        container_name: format!("igor-{}", first.attempt.spec.id()),
        image: image.clone(),
        stdout_path: PathBuf::from("/tmp/igor/docker-one.stdout"),
        stderr_path: PathBuf::from("/tmp/igor/docker-one.stderr"),
    };
    let mut wrong_claim = first.clone();
    wrong_claim.owner = "wrong-worker".into();
    assert!(
        database
            .jobs()
            .record_container_created(&wrong_claim, &first_container)
            .await
            .is_err()
    );
    database
        .jobs()
        .record_container_created(&first, &first_container)
        .await?;

    let mut second_container = ContainerCreate {
        container_id: first_container.container_id.clone(),
        container_name: format!("igor-{}", second.attempt.spec.id()),
        image,
        stdout_path: PathBuf::from("/tmp/igor/docker-two.stdout"),
        stderr_path: PathBuf::from("/tmp/igor/docker-two.stderr"),
    };
    assert!(
        database
            .jobs()
            .record_container_created(&second, &second_container)
            .await
            .is_err()
    );
    second_container.container_id = "container-two".into();
    database
        .jobs()
        .record_container_created(&second, &second_container)
        .await?;
    assert!(
        sqlx::query("UPDATE attempt_containers SET container_name = ? WHERE attempt_id = ?")
            .bind(&first_container.container_name)
            .bind(second.attempt.spec.id().to_string())
            .execute(database.pool())
            .await
            .is_err()
    );

    let created = database
        .jobs()
        .container_for_attempt(first.attempt.spec.id())
        .await?
        .ok_or_else(|| missing("created container missing"))?;
    assert_eq!(created.state, DockerContainerState::Created);
    assert_eq!(created.container_id, first_container.container_id);
    assert!(created.started_at.is_none());
    assert!(
        database
            .jobs()
            .record_container_started(&wrong_claim)
            .await
            .is_err()
    );

    sqlx::query(
        "UPDATE jobs SET claim_expires_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-1 second') WHERE id = ?",
    )
    .bind(first.job.spec.id.to_string())
    .execute(database.pool())
    .await?;
    assert!(
        database
            .jobs()
            .record_container_started(&first)
            .await
            .is_err()
    );
    sqlx::query(
        "UPDATE jobs SET claim_expires_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '+30 seconds') WHERE id = ?",
    )
    .bind(first.job.spec.id.to_string())
    .execute(database.pool())
    .await?;

    sqlx::query(
        "CREATE TRIGGER reject_container_start_event BEFORE INSERT ON events
         WHEN NEW.kind = 'attempt_state_changed'
         BEGIN SELECT RAISE(ABORT, 'reject container start event'); END",
    )
    .execute(database.pool())
    .await?;
    assert!(
        database
            .jobs()
            .record_container_started(&first)
            .await
            .is_err()
    );
    assert_eq!(
        database
            .jobs()
            .get_attempt(first.attempt.spec.id())
            .await?
            .ok_or_else(|| missing("Docker attempt missing after rollback"))?
            .state,
        AttemptState::Starting
    );
    assert_eq!(
        database
            .jobs()
            .container_for_attempt(first.attempt.spec.id())
            .await?
            .ok_or_else(|| missing("container missing after rollback"))?
            .state,
        DockerContainerState::Created
    );
    sqlx::query("DROP TRIGGER reject_container_start_event")
        .execute(database.pool())
        .await?;

    database.jobs().record_container_started(&first).await?;
    let running = database
        .jobs()
        .container_for_attempt(first.attempt.spec.id())
        .await?
        .ok_or_else(|| missing("running container missing"))?;
    assert_eq!(running.state, DockerContainerState::Running);
    assert_eq!(running.docker_status.as_deref(), Some("running"));
    assert!(running.started_at.is_some());
    assert_eq!(
        database
            .jobs()
            .get_attempt(first.attempt.spec.id())
            .await?
            .ok_or_else(|| missing("running Docker attempt missing"))?
            .state,
        AttemptState::Running
    );
    Ok(())
}

#[tokio::test]
async fn systemd_unit_reservation_validates_invocation_id_and_claim_lifecycle() -> TestResult {
    let (_directory, database) = database().await?;
    synchronize_test_inventory(&database, 2, Vec::new()).await?;
    let project = project();
    database.projects().insert(&project).await?;
    let mut systemd_job = job(project.id);
    systemd_job.executor = ExecutorSpec::Process(ProcessExecutorSpec {
        isolation: ProcessIsolation::SystemdUserUnit,
    });
    let systemd_attempt = attempt(&systemd_job, 1)?;
    database
        .jobs()
        .submit(
            &systemd_job,
            &systemd_attempt,
            0,
            &event(EventKind::JobSubmitted, json!({}))?,
            &event(EventKind::AttemptCreated, json!({}))?,
        )
        .await?;
    let claim = database
        .jobs()
        .claim_execution("worker-unit", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("systemd execution was not claimed"))?;
    let reservation = UnitReservation {
        stdout_path: PathBuf::from("/tmp/igor/unit.stdout"),
        stderr_path: PathBuf::from("/tmp/igor/unit.stderr"),
    };
    let unit = database.jobs().reserve_unit(&claim, &reservation).await?;
    assert_eq!(unit.state, "reserved");
    assert!(!unit.created_at.is_empty());
    assert!(!unit.updated_at.is_empty());
    assert_eq!(unit.stdout_path, reservation.stdout_path);
    assert_eq!(unit.stderr_path, reservation.stderr_path);
    assert!(matches!(
        database.jobs().reserve_unit(&claim, &reservation).await,
        Err(PersistenceError::Conflict { .. })
    ));

    for invalid in [
        "",
        "not-an-invocation",
        "01234567-89ab-cdef-0123-456789abcdef",
        "0123456789ABCDEF0123456789abcdef",
    ] {
        assert!(matches!(
            database.jobs().record_unit_started(&claim, invalid).await,
            Err(PersistenceError::InvalidValue { .. })
        ));
    }
    let persisted: (String, String) = sqlx::query_as(
        "SELECT attempt_units.state, attempts.state FROM attempt_units JOIN attempts ON attempts.id = attempt_units.attempt_id WHERE attempt_units.attempt_id = ?",
    ).bind(claim.attempt.spec.id().to_string()).fetch_one(database.pool()).await?;
    assert_eq!(persisted, ("reserved".into(), "starting".into()));
    database
        .jobs()
        .record_unit_started(&claim, "0123456789abcdef0123456789abcdef")
        .await?;
    let persisted: (String, String, String) = sqlx::query_as(
        "SELECT attempt_units.state, attempts.state, attempt_units.invocation_id FROM attempt_units JOIN attempts ON attempts.id = attempt_units.attempt_id WHERE attempt_units.attempt_id = ?",
    )
    .bind(claim.attempt.spec.id().to_string())
    .fetch_one(database.pool())
    .await?;
    assert_eq!(
        persisted,
        (
            "started".into(),
            "running".into(),
            "0123456789abcdef0123456789abcdef".into()
        )
    );
    database
        .jobs()
        .finish_unit_execution(
            &claim,
            &ExecutionOutcome {
                state: AttemptState::Succeeded,
                exit_code: Some(0),
                term_signal: None,
                error: None,
            },
            Some("0123456789abcdef0123456789abcdef"),
        )
        .await?;
    assert!(matches!(
        database
            .jobs()
            .finish_unit_execution(
                &claim,
                &ExecutionOutcome {
                    state: AttemptState::Succeeded,
                    exit_code: Some(0),
                    term_signal: None,
                    error: None,
                },
                Some("0123456789abcdef0123456789abcdef")
            )
            .await,
        Err(PersistenceError::Conflict { .. })
    ));
    let logs = database.jobs().logs_for_job(systemd_job.id).await?;
    assert_eq!(logs.stdout_path, Some(reservation.stdout_path.clone()));
    assert_eq!(database.jobs().units_pending_cleanup().await?.len(), 1);
    database
        .jobs()
        .record_unit_removed(claim.attempt.spec.id(), &unit.unit_name)
        .await?;
    database
        .jobs()
        .record_unit_removed(claim.attempt.spec.id(), &unit.unit_name)
        .await?;
    assert!(database.jobs().units_pending_cleanup().await?.is_empty());

    let mut expiring_job = job(project.id);
    expiring_job.executor = ExecutorSpec::Process(ProcessExecutorSpec {
        isolation: ProcessIsolation::SystemdUserUnit,
    });
    let expiring_attempt = attempt(&expiring_job, 1)?;
    database
        .jobs()
        .submit(
            &expiring_job,
            &expiring_attempt,
            0,
            &event(EventKind::JobSubmitted, json!({}))?,
            &event(EventKind::AttemptCreated, json!({}))?,
        )
        .await?;
    let expiring_claim = database
        .jobs()
        .claim_execution("worker-unit-expiring", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("second systemd execution was not claimed"))?;
    database
        .jobs()
        .reserve_unit(&expiring_claim, &reservation)
        .await?;
    sqlx::query("UPDATE jobs SET claim_expires_at = '2000-01-01T00:00:00.000Z' WHERE id = ?")
        .bind(expiring_claim.job.spec.id.to_string())
        .execute(database.pool())
        .await?;
    assert!(matches!(
        database
            .jobs()
            .record_unit_started(&expiring_claim, "abcdef0123456789abcdef0123456789")
            .await,
        Err(PersistenceError::Conflict { .. })
    ));
    let expired_states: (String, String) = sqlx::query_as(
        "SELECT attempt_units.state, attempts.state FROM attempt_units JOIN attempts ON attempts.id = attempt_units.attempt_id WHERE attempt_units.attempt_id = ?",
    )
    .bind(expiring_claim.attempt.spec.id().to_string())
    .fetch_one(database.pool())
    .await?;
    assert_eq!(expired_states, ("reserved".into(), "starting".into()));
    Ok(())
}

#[tokio::test]
async fn failed_systemd_unit_persists_tail_from_reserved_log_paths() -> TestResult {
    let (directory, database) = database().await?;
    synchronize_test_inventory(&database, 1, Vec::new()).await?;
    let project = project();
    database.projects().insert(&project).await?;
    let mut job = job(project.id);
    job.executor = ExecutorSpec::Process(ProcessExecutorSpec {
        isolation: ProcessIsolation::SystemdUserUnit,
    });
    let attempt = attempt(&job, 1)?;
    database
        .jobs()
        .submit(
            &job,
            &attempt,
            0,
            &event(EventKind::JobSubmitted, json!({}))?,
            &event(EventKind::AttemptCreated, json!({}))?,
        )
        .await?;
    let claim = database
        .jobs()
        .claim_execution("worker-unit", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("systemd job not claimed"))?;
    let paths = UnitReservation {
        stdout_path: directory.path().join("unit.stdout"),
        stderr_path: directory.path().join("unit.stderr"),
    };
    fs::write(&paths.stdout_path, b"systemd\0out")?;
    fs::write(&paths.stderr_path, b"\xfferr")?;
    database.jobs().reserve_unit(&claim, &paths).await?;
    let invocation = "0123456789abcdef0123456789abcdef";
    database
        .jobs()
        .record_unit_started(&claim, invocation)
        .await?;
    database
        .jobs()
        .finish_unit_execution(
            &claim,
            &ExecutionOutcome {
                state: AttemptState::Failed,
                exit_code: Some(1),
                term_signal: None,
                error: None,
            },
            Some(invocation),
        )
        .await?;
    let tails = database
        .jobs()
        .failed_log_tails(attempt.id())
        .await?
        .ok_or_else(|| missing("missing systemd failed tails"))?;
    assert_eq!(tails.stdout, b"systemd\0out");
    assert_eq!(tails.stderr, b"\xfferr");
    assert_eq!(tails.limit_kb, 512);
    assert!(tails.complete);
    Ok(())
}

#[tokio::test]
async fn systemd_recovery_transfers_reserved_unit_and_heartbeats_without_process_identity()
-> TestResult {
    let (_directory, database) = database().await?;
    synchronize_test_inventory(&database, 2, Vec::new()).await?;
    let project = project();
    database.projects().insert(&project).await?;
    let mut systemd_job = job(project.id);
    systemd_job.executor = ExecutorSpec::Process(ProcessExecutorSpec {
        isolation: ProcessIsolation::SystemdUserUnit,
    });
    let systemd_attempt = attempt(&systemd_job, 1)?;
    database
        .jobs()
        .submit(
            &systemd_job,
            &systemd_attempt,
            0,
            &event(EventKind::JobSubmitted, json!({}))?,
            &event(EventKind::AttemptCreated, json!({}))?,
        )
        .await?;
    let original = database
        .jobs()
        .claim_execution("worker-unit", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("systemd execution was not claimed"))?;
    let reservation = UnitReservation {
        stdout_path: PathBuf::from("/tmp/igor/recovered-unit.stdout"),
        stderr_path: PathBuf::from("/tmp/igor/recovered-unit.stderr"),
    };
    let unit = database
        .jobs()
        .reserve_unit(&original, &reservation)
        .await?;
    let original_leases = original
        .resource_leases
        .iter()
        .map(|lease| (lease.id, lease.resource_id, lease.quantity))
        .collect::<Vec<_>>();
    database.jobs().release_execution(&original).await?;

    let recovered = database
        .jobs()
        .claim_recovery("worker-unit-recovered", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("systemd execution was not recovered"))?;
    assert_eq!(recovered.unit.as_ref(), Some(&unit));
    assert!(recovered.process.is_none());
    assert!(recovered.container.is_none());
    assert_eq!(
        recovered
            .claim
            .resource_leases
            .iter()
            .map(|lease| (lease.id, lease.resource_id, lease.quantity))
            .collect::<Vec<_>>(),
        original_leases
    );
    let old_heartbeat = "2000-01-01T00:00:00.000Z";
    sqlx::query("UPDATE resource_leases SET heartbeat_at = ? WHERE job_id = ?")
        .bind(old_heartbeat)
        .bind(recovered.claim.job.spec.id.to_string())
        .execute(database.pool())
        .await?;
    sqlx::query("UPDATE attempt_units SET updated_at = ? WHERE attempt_id = ?")
        .bind(old_heartbeat)
        .bind(recovered.claim.attempt.spec.id().to_string())
        .execute(database.pool())
        .await?;
    database
        .jobs()
        .heartbeat_execution(&recovered.claim, Duration::from_secs(30))
        .await?;
    let (resource_heartbeat, unit_updated): (String, String) = sqlx::query_as(
        "SELECT resource_leases.heartbeat_at, attempt_units.updated_at
         FROM resource_leases JOIN attempt_units ON attempt_units.job_id = resource_leases.job_id
         WHERE resource_leases.job_id = ?",
    )
    .bind(recovered.claim.job.spec.id.to_string())
    .fetch_one(database.pool())
    .await?;
    assert!(resource_heartbeat.as_str() > old_heartbeat);
    assert!(unit_updated.as_str() > old_heartbeat);
    Ok(())
}

#[tokio::test]
async fn systemd_recovery_before_unit_reservation_returns_no_unit() -> TestResult {
    let (_directory, database) = database().await?;
    synchronize_test_inventory(&database, 2, Vec::new()).await?;
    let project = project();
    database.projects().insert(&project).await?;
    let mut systemd_job = job(project.id);
    systemd_job.executor = ExecutorSpec::Process(ProcessExecutorSpec {
        isolation: ProcessIsolation::SystemdUserUnit,
    });
    let systemd_attempt = attempt(&systemd_job, 1)?;
    database
        .jobs()
        .submit(
            &systemd_job,
            &systemd_attempt,
            0,
            &event(EventKind::JobSubmitted, json!({}))?,
            &event(EventKind::AttemptCreated, json!({}))?,
        )
        .await?;
    let original = database
        .jobs()
        .claim_execution("worker-unit", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("systemd execution was not claimed"))?;
    database.jobs().release_execution(&original).await?;
    let recovered = database
        .jobs()
        .claim_recovery("worker-unit-recovered", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("pre-reservation execution was not recovered"))?;
    assert!(recovered.unit.is_none());
    assert!(recovered.process.is_none());
    assert!(recovered.container.is_none());
    Ok(())
}

#[tokio::test]
async fn systemd_recovery_does_not_allocate_resources_when_leases_are_missing() -> TestResult {
    let (_directory, database) = database().await?;
    synchronize_test_inventory(&database, 2, Vec::new()).await?;
    let project = project();
    database.projects().insert(&project).await?;
    let mut systemd_job = job(project.id);
    systemd_job.executor = ExecutorSpec::Process(ProcessExecutorSpec {
        isolation: ProcessIsolation::SystemdUserUnit,
    });
    let systemd_attempt = attempt(&systemd_job, 1)?;
    database
        .jobs()
        .submit(
            &systemd_job,
            &systemd_attempt,
            0,
            &event(EventKind::JobSubmitted, json!({}))?,
            &event(EventKind::AttemptCreated, json!({}))?,
        )
        .await?;
    let original = database
        .jobs()
        .claim_execution("worker-unit", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("systemd execution was not claimed"))?;
    database.jobs().release_execution(&original).await?;
    sqlx::query("DELETE FROM resource_leases WHERE job_id = ?")
        .bind(original.job.spec.id.to_string())
        .execute(database.pool())
        .await?;
    assert!(matches!(
        database
            .jobs()
            .claim_recovery("worker-unit-recovered", Duration::from_secs(30))
            .await,
        Err(PersistenceError::Conflict { .. })
    ));
    let leases: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM resource_leases WHERE job_id = ?")
        .bind(original.job.spec.id.to_string())
        .fetch_one(database.pool())
        .await?;
    assert_eq!(leases, 0);
    Ok(())
}

#[tokio::test]
async fn docker_heartbeat_renews_created_and_running_container_execution() -> TestResult {
    let (_directory, database) = database().await?;
    synchronize_test_inventory(&database, 1, Vec::new()).await?;
    let project = project();
    database.projects().insert(&project).await?;
    let (claim, _) = claimed_docker_execution(&database, project.id, "docker-worker").await?;

    for state in [DockerContainerState::Created, DockerContainerState::Running] {
        sqlx::query(
            "UPDATE attempt_containers SET updated_at = '2000-01-01T00:00:00.000Z'
             WHERE attempt_id = ?",
        )
        .bind(claim.attempt.spec.id().to_string())
        .execute(database.pool())
        .await?;
        sqlx::query(
            "UPDATE resource_leases SET heartbeat_at = '2000-01-01T00:00:00.000Z'
             WHERE job_id = ?",
        )
        .bind(claim.job.spec.id.to_string())
        .execute(database.pool())
        .await?;
        database
            .jobs()
            .heartbeat_execution(&claim, Duration::from_secs(30))
            .await?;
        let (container_updated, resource_heartbeat): (String, String) = sqlx::query_as(
            "SELECT attempt_containers.updated_at, resource_leases.heartbeat_at
             FROM attempt_containers
             JOIN resource_leases ON resource_leases.job_id = attempt_containers.job_id
             WHERE attempt_containers.attempt_id = ?",
        )
        .bind(claim.attempt.spec.id().to_string())
        .fetch_one(database.pool())
        .await?;
        assert!(container_updated.as_str() > "2000-01-01T00:00:00.000Z");
        assert!(resource_heartbeat.as_str() > "2000-01-01T00:00:00.000Z");
        if state == DockerContainerState::Created {
            database.jobs().record_container_started(&claim).await?;
        }
    }
    assert_eq!(
        database
            .jobs()
            .container_for_attempt(claim.attempt.spec.id())
            .await?
            .ok_or_else(|| missing("heartbeated container missing"))?
            .state,
        DockerContainerState::Running
    );
    Ok(())
}

#[tokio::test]
async fn docker_heartbeat_renews_claim_before_container_identity_is_recorded() -> TestResult {
    let (_directory, database) = database().await?;
    synchronize_test_inventory(&database, 1, Vec::new()).await?;
    let project = project();
    database.projects().insert(&project).await?;
    let (claim, container) = claim_docker_execution(&database, project.id, "docker-worker").await?;

    database
        .jobs()
        .heartbeat_execution(&claim, Duration::from_secs(30))
        .await?;
    database
        .jobs()
        .record_container_created(&claim, &container)
        .await?;
    database
        .jobs()
        .heartbeat_execution(&claim, Duration::from_secs(30))
        .await?;
    Ok(())
}

#[tokio::test]
async fn container_finish_is_atomic_and_persists_docker_outcome() -> TestResult {
    let (_directory, database) = database().await?;
    synchronize_test_inventory(&database, 1, Vec::new()).await?;
    let project = project();
    database.projects().insert(&project).await?;
    let (claim, _) = claimed_docker_execution(&database, project.id, "docker-worker").await?;
    database.jobs().record_container_started(&claim).await?;
    let finish = ContainerFinish {
        state: DockerContainerState::Exited,
        docker_status: Some("exited".into()),
        exit_code: Some(137),
        oom_killed: true,
        error: Some("container exceeded memory limit".into()),
    };
    let outcome = ExecutionOutcome {
        state: AttemptState::Failed,
        exit_code: Some(137),
        term_signal: None,
        error: Some("container exceeded memory limit".into()),
    };

    sqlx::query(
        "CREATE TRIGGER reject_container_finish_event BEFORE INSERT ON events
         WHEN NEW.kind = 'attempt_state_changed'
         BEGIN SELECT RAISE(ABORT, 'reject container finish event'); END",
    )
    .execute(database.pool())
    .await?;
    assert!(
        database
            .jobs()
            .finish_container_execution(&claim, &finish, &outcome)
            .await
            .is_err()
    );
    assert_eq!(
        database
            .jobs()
            .container_for_attempt(claim.attempt.spec.id())
            .await?
            .ok_or_else(|| missing("container missing after finish rollback"))?
            .state,
        DockerContainerState::Running
    );
    assert_eq!(
        database
            .jobs()
            .get_attempt(claim.attempt.spec.id())
            .await?
            .ok_or_else(|| missing("attempt missing after finish rollback"))?
            .state,
        AttemptState::Running
    );
    assert!(
        database
            .jobs()
            .failed_log_tails(claim.attempt.spec.id())
            .await?
            .is_none()
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM resource_leases WHERE job_id = ?")
            .bind(claim.job.spec.id.to_string())
            .fetch_one(database.pool())
            .await?,
        i64::try_from(claim.resource_leases.len())?
    );
    sqlx::query("DROP TRIGGER reject_container_finish_event")
        .execute(database.pool())
        .await?;

    database
        .jobs()
        .finish_container_execution(&claim, &finish, &outcome)
        .await?;
    assert!(
        database
            .jobs()
            .failed_log_tails(claim.attempt.spec.id())
            .await?
            .is_some()
    );
    let container = database
        .jobs()
        .container_for_attempt(claim.attempt.spec.id())
        .await?
        .ok_or_else(|| missing("finished container missing"))?;
    assert_eq!(container.state, DockerContainerState::Exited);
    assert_eq!(container.docker_status.as_deref(), Some("exited"));
    assert_eq!(container.exit_code, Some(137));
    assert_eq!(container.oom_killed, Some(true));
    assert_eq!(container.error, finish.error);
    assert!(container.finished_at.is_some());
    assert_eq!(
        database
            .jobs()
            .get_job(claim.job.spec.id)
            .await?
            .ok_or_else(|| missing("finished Docker job missing"))?
            .state,
        JobState::Failed
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM resource_leases WHERE job_id = ?")
            .bind(claim.job.spec.id.to_string())
            .fetch_one(database.pool())
            .await?,
        0
    );
    let terminal_events: Vec<String> = sqlx::query_scalar(
        "SELECT payload_json FROM events
         WHERE job_id = ? AND kind IN ('attempt_state_changed', 'job_state_changed')
         ORDER BY sequence DESC LIMIT 2",
    )
    .bind(claim.job.spec.id.to_string())
    .fetch_all(database.pool())
    .await?;
    assert_eq!(terminal_events.len(), 2);
    for payload in terminal_events {
        let payload: serde_json::Value = serde_json::from_str(&payload)?;
        assert_eq!(payload["data"]["details"]["container_state"], "exited");
        assert_eq!(payload["data"]["details"]["container_exit_code"], 137);
        assert_eq!(payload["data"]["details"]["oom_killed"], true);
    }
    Ok(())
}

#[tokio::test]
async fn container_removal_requires_terminal_identity_and_is_idempotent() -> TestResult {
    let (_directory, database) = database().await?;
    synchronize_test_inventory(&database, 1, Vec::new()).await?;
    let project = project();
    database.projects().insert(&project).await?;
    let (claim, container) =
        claimed_docker_execution(&database, project.id, "docker-worker").await?;
    assert!(
        database
            .jobs()
            .record_container_removed(claim.attempt.spec.id(), &container.container_id)
            .await
            .is_err()
    );
    assert!(
        database
            .jobs()
            .record_container_removed(claim.attempt.spec.id(), "wrong-container")
            .await
            .is_err()
    );
    database
        .jobs()
        .finish_container_execution(
            &claim,
            &ContainerFinish {
                state: DockerContainerState::Lost,
                docker_status: Some("missing".into()),
                exit_code: None,
                oom_killed: false,
                error: Some("container no longer exists".into()),
            },
            &ExecutionOutcome {
                state: AttemptState::Lost,
                exit_code: None,
                term_signal: None,
                error: Some("container no longer exists".into()),
            },
        )
        .await?;
    database
        .jobs()
        .record_container_removed(claim.attempt.spec.id(), &container.container_id)
        .await?;
    let first_removed_at = database
        .jobs()
        .container_for_attempt(claim.attempt.spec.id())
        .await?
        .ok_or_else(|| missing("removed container missing"))?
        .removed_at
        .ok_or_else(|| missing("container removal timestamp missing"))?;
    database
        .jobs()
        .record_container_removed(claim.attempt.spec.id(), &container.container_id)
        .await?;
    let removed = database
        .jobs()
        .container_for_attempt(claim.attempt.spec.id())
        .await?
        .ok_or_else(|| missing("idempotently removed container missing"))?;
    assert_eq!(removed.state, DockerContainerState::Removed);
    assert_eq!(
        removed.removed_at.as_deref(),
        Some(first_removed_at.as_str())
    );
    Ok(())
}

#[tokio::test]
async fn scheduler_skips_blocked_jobs_and_preserves_gpu_assignment_during_recovery() -> TestResult {
    let (_directory, database) = database().await?;
    synchronize_test_inventory(
        &database,
        2,
        vec![
            HostGpu {
                identity: "GPU-one".into(),
                display_name: Some("Test GPU".into()),
            },
            HostGpu {
                identity: "GPU-two".into(),
                display_name: Some("Second Test GPU".into()),
            },
        ],
    )
    .await?;
    let project = project();
    database.projects().insert(&project).await?;

    let mut blocked = job(project.id);
    blocked.name = "blocked".into();
    blocked.resources.mode = ResourceMode::Shared;
    blocked.resources.gpu = GpuRequest::Specific("GPU-missing".into());
    let blocked_attempt = attempt(&blocked, 1)?;
    database
        .jobs()
        .submit(
            &blocked,
            &blocked_attempt,
            20,
            &event(EventKind::JobSubmitted, json!({}))?,
            &event(EventKind::AttemptCreated, json!({}))?,
        )
        .await?;
    sqlx::query(
        "UPDATE jobs SET submitted_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-24 hours') WHERE id = ?",
    )
    .bind(blocked.id.to_string())
    .execute(database.pool())
    .await?;

    let mut runnable = job(project.id);
    runnable.name = "runnable".into();
    runnable.resources.mode = ResourceMode::Shared;
    runnable.resources.cpu_threads = Some(2);
    runnable.resources.memory_bytes = Some(4_000);
    runnable.resources.gpu = GpuRequest::Any;
    runnable.resources.gpu_count = 2;
    runnable.resources.named = vec![NamedResourceRequest {
        name: "scratch".into(),
        mode: NamedResourceMode::Exclusive,
    }];
    let runnable_attempt = attempt(&runnable, 1)?;
    database
        .jobs()
        .submit(
            &runnable,
            &runnable_attempt,
            10,
            &event(EventKind::JobSubmitted, json!({}))?,
            &event(EventKind::AttemptCreated, json!({}))?,
        )
        .await?;

    let mut competing = job(project.id);
    competing.name = "competing".into();
    competing.resources.mode = ResourceMode::Shared;
    competing.resources.gpu = GpuRequest::Any;
    let competing_attempt = attempt(&competing, 1)?;
    database
        .jobs()
        .submit(
            &competing,
            &competing_attempt,
            5,
            &event(EventKind::JobSubmitted, json!({}))?,
            &event(EventKind::AttemptCreated, json!({}))?,
        )
        .await?;

    let claim = database
        .jobs()
        .claim_execution("worker-a", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("runnable execution was not claimed"))?;
    assert_eq!(claim.job.spec.id, runnable.id);
    assert_eq!(claim.assigned_gpus, ["GPU-one", "GPU-two"]);
    assert_eq!(claim.resource_leases.len(), 6);
    assert!(
        database
            .jobs()
            .claim_execution("worker-c", Duration::from_secs(30))
            .await?
            .is_none()
    );
    database.jobs().release_execution(&claim).await?;

    let recovered = database
        .jobs()
        .claim_recovery("worker-b", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("released execution was not recovered"))?;
    assert_eq!(recovered.claim.assigned_gpus, claim.assigned_gpus);
    assert!(
        recovered
            .claim
            .resource_leases
            .iter()
            .all(|lease| lease.owner == "worker-b")
    );
    database
        .jobs()
        .finish_execution(
            &recovered.claim,
            &ExecutionOutcome {
                state: AttemptState::Lost,
                exit_code: None,
                term_signal: None,
                error: Some("test recovery complete".into()),
            },
        )
        .await?;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM resource_leases")
            .fetch_one(database.pool())
            .await?,
        0
    );
    let competing_claim = database
        .jobs()
        .claim_execution("worker-c", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("competing GPU execution was not claimed after release"))?;
    assert_eq!(competing_claim.job.spec.id, competing.id);
    assert_eq!(competing_claim.assigned_gpus.len(), 1);
    database
        .jobs()
        .finish_execution(
            &competing_claim,
            &ExecutionOutcome {
                state: AttemptState::Failed,
                exit_code: None,
                term_signal: None,
                error: Some("test complete".into()),
            },
        )
        .await?;
    Ok(())
}

#[tokio::test]
async fn docker_recovery_returns_identity_preserves_leases_and_lists_cleanup() -> TestResult {
    let (_directory, database) = database().await?;
    synchronize_test_inventory(&database, 1, Vec::new()).await?;
    let claim = {
        let (project, _) = insert_project_job(&database).await?;
        let (claim, container) =
            claimed_docker_execution(&database, project.id, "worker-a").await?;
        (claim, container)
    };
    let (claim, container) = claim;
    let lease_ids: BTreeSet<_> = claim.resource_leases.iter().map(|lease| lease.id).collect();
    database.jobs().release_execution(&claim).await?;
    let recovered = database
        .jobs()
        .claim_recovery("worker-b", Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("Docker recovery missing"))?;
    assert_eq!(
        recovered
            .container
            .as_ref()
            .map(|value| value.container_id.as_str()),
        Some(container.container_id.as_str())
    );
    assert_eq!(recovered.process, None);
    assert_eq!(recovered.claim.owner, "worker-b");
    assert_eq!(
        recovered
            .claim
            .resource_leases
            .iter()
            .map(|lease| lease.id)
            .collect::<BTreeSet<_>>(),
        lease_ids
    );
    database
        .jobs()
        .record_container_started(&recovered.claim)
        .await?;
    database
        .jobs()
        .finish_container_execution(
            &recovered.claim,
            &ContainerFinish {
                state: DockerContainerState::Exited,
                docker_status: Some("exited".into()),
                exit_code: Some(0),
                oom_killed: false,
                error: None,
            },
            &ExecutionOutcome {
                state: AttemptState::Succeeded,
                exit_code: Some(0),
                term_signal: None,
                error: None,
            },
        )
        .await?;
    let pending = database.jobs().containers_pending_cleanup().await?;
    let finished = database
        .jobs()
        .container_for_attempt(recovered.claim.attempt.spec.id())
        .await?
        .ok_or_else(|| missing("finished Docker container missing"))?;
    assert_eq!(pending, vec![finished]);
    Ok(())
}

#[tokio::test]
async fn docker_recovery_never_reassigns_missing_resources() -> TestResult {
    let (_directory, database) = database().await?;
    synchronize_test_inventory(&database, 1, Vec::new()).await?;
    let (project, _) = insert_project_job(&database).await?;
    let (claim, _) = claimed_docker_execution(&database, project.id, "worker-a").await?;
    database.jobs().release_execution(&claim).await?;
    sqlx::query("DELETE FROM resource_leases WHERE job_id = ?")
        .bind(claim.job.spec.id.to_string())
        .execute(database.pool())
        .await?;

    assert!(matches!(
        database
            .jobs()
            .claim_recovery("worker-b", Duration::from_secs(30))
            .await,
        Err(PersistenceError::Conflict {
            entity: "recovered Docker execution resources"
        })
    ));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM resource_leases WHERE job_id = ?")
            .bind(claim.job.spec.id.to_string())
            .fetch_one(database.pool())
            .await?,
        0
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn atomic_scheduler_never_overcommits_and_rolls_back_failed_reservations() -> TestResult {
    let (_directory, database) = database().await?;
    synchronize_test_inventory(&database, 1, Vec::new()).await?;
    let project = project();
    database.projects().insert(&project).await?;
    let mut submitted_jobs = Vec::new();
    for name in ["first", "second"] {
        let mut submitted = job(project.id);
        submitted.name = name.into();
        let submitted_attempt = attempt(&submitted, 1)?;
        database
            .jobs()
            .submit(
                &submitted,
                &submitted_attempt,
                0,
                &event(EventKind::JobSubmitted, json!({}))?,
                &event(EventKind::AttemptCreated, json!({}))?,
            )
            .await?;
        submitted_jobs.push(submitted.id);
    }

    let barrier = Arc::new(Barrier::new(3));
    let mut handles = Vec::new();
    for owner in ["worker-a", "worker-b"] {
        let database = database.clone();
        let barrier = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            database
                .jobs()
                .claim_execution(owner, Duration::from_secs(30))
                .await
        }));
    }
    barrier.wait().await;
    let mut claimed = Vec::new();
    for handle in handles {
        if let Some(claim) = handle.await?? {
            claimed.push(claim);
        }
    }
    assert_eq!(claimed.len(), 1);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM resource_leases")
            .fetch_one(database.pool())
            .await?,
        1
    );
    sqlx::query(
        "UPDATE resource_leases SET expires_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-1 second')
         WHERE job_id = ?",
    )
    .bind(claimed[0].job.spec.id.to_string())
    .execute(database.pool())
    .await?;
    let host_id = database
        .resources()
        .status()
        .await?
        .into_iter()
        .find(|status| status.resource.name == "host")
        .map(|status| status.resource.id)
        .ok_or_else(|| missing("host resource missing"))?;
    let queued_job = submitted_jobs
        .iter()
        .copied()
        .find(|job_id| *job_id != claimed[0].job.spec.id)
        .ok_or_else(|| missing("queued job missing"))?;
    assert!(
        database
            .resources()
            .acquire(host_id, queued_job, "worker-c", 1, Duration::from_secs(30),)
            .await?
            .is_none()
    );
    database
        .jobs()
        .record_process_started(
            &claimed[0],
            &ProcessStart {
                pid: 1234,
                process_group_id: 1234,
                process_start_ticks: 5678,
                stdout_path: PathBuf::from("/tmp/igor/atomic-stdout.log"),
                stderr_path: PathBuf::from("/tmp/igor/atomic-stderr.log"),
            },
        )
        .await?;
    database
        .jobs()
        .heartbeat_execution(&claimed[0], Duration::from_secs(30))
        .await?;
    database
        .jobs()
        .finish_execution(
            &claimed[0],
            &ExecutionOutcome {
                state: AttemptState::Failed,
                exit_code: None,
                term_signal: None,
                error: Some("test complete".into()),
            },
        )
        .await?;

    sqlx::query(
        "CREATE TRIGGER reject_resource_reservation BEFORE INSERT ON events
         WHEN NEW.kind = 'resource_reserved'
         BEGIN SELECT RAISE(ABORT, 'reject resource reservation'); END",
    )
    .execute(database.pool())
    .await?;
    assert!(
        database
            .jobs()
            .claim_execution("worker-c", Duration::from_secs(30))
            .await
            .is_err()
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM resource_leases")
            .fetch_one(database.pool())
            .await?,
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM jobs WHERE state = 'queued'")
            .fetch_one(database.pool())
            .await?,
        1
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM attempts WHERE state = 'pending'")
            .fetch_one(database.pool())
            .await?,
        1
    );
    Ok(())
}

#[tokio::test]
async fn host_inventory_is_idempotent_and_removes_stale_unleased_resources() -> TestResult {
    let (_directory, database) = database().await?;
    let first = HostInventory {
        detected_cpu_threads: 16,
        cpu_threads: 8,
        detected_memory_bytes: 32_000,
        memory_bytes: 24_000,
        max_concurrent_jobs: 2,
        gpus: vec![HostGpu {
            identity: "GPU-one".into(),
            display_name: Some("Test GPU".into()),
        }],
        gpu_inventory_authoritative: true,
        named_resources: vec!["scratch".into()],
    };
    database.resources().synchronize_inventory(&first).await?;
    let first_status = database.resources().status().await?;
    assert_eq!(first_status.len(), 5);
    let host_id = first_status
        .iter()
        .find(|status| status.resource.name == "host")
        .map(|status| status.resource.id)
        .ok_or_else(|| missing("host resource was not registered"))?;
    assert_eq!(
        first_status
            .iter()
            .find(|status| status.resource.id == host_id)
            .map(|status| status.resource.capacity),
        Some(2)
    );
    let memory = first_status
        .iter()
        .find(|status| status.resource.name == "memory")
        .ok_or_else(|| missing("memory resource was not registered"))?;
    assert_eq!(memory.resource.capacity, 24_000);
    assert_eq!(memory.resource.metadata["detected_bytes"], 32_000);
    let gpu_id = first_status
        .iter()
        .find(|status| status.resource.name == "gpu:GPU-one")
        .map(|status| status.resource.id)
        .ok_or_else(|| missing("GPU resource was not registered"))?;
    let unavailable = HostInventory {
        gpus: Vec::new(),
        gpu_inventory_authoritative: false,
        ..first.clone()
    };
    database
        .resources()
        .synchronize_inventory(&unavailable)
        .await?;
    let unavailable_status = database.resources().status().await?;
    let unavailable_gpu = unavailable_status
        .iter()
        .find(|status| status.resource.id == gpu_id)
        .ok_or_else(|| missing("GPU identity was removed after failed discovery"))?;
    assert_eq!(unavailable_gpu.resource.metadata["available"], false);
    database.resources().synchronize_inventory(&first).await?;
    let (_project, job) = insert_project_job(&database).await?;
    let lease = database
        .resources()
        .acquire(gpu_id, job.id, "worker", 1, Duration::from_secs(30))
        .await?
        .ok_or_else(|| missing("GPU resource was not leased"))?;

    let second = HostInventory {
        gpus: Vec::new(),
        named_resources: Vec::new(),
        memory_bytes: 20_000,
        ..first
    };
    database.resources().synchronize_inventory(&second).await?;
    let second_status = database.resources().status().await?;
    assert_eq!(second_status.len(), 4);
    assert_eq!(
        second_status
            .iter()
            .find(|status| status.resource.name == "host")
            .map(|status| status.resource.id),
        Some(host_id)
    );
    assert_eq!(
        second_status
            .iter()
            .find(|status| status.resource.name == "memory")
            .map(|status| status.resource.capacity),
        Some(20_000)
    );
    assert!(
        second_status
            .iter()
            .any(|status| status.resource.id == gpu_id
                && status.resource.metadata["available"] == false
                && status.leases == [lease.clone()])
    );
    assert!(database.resources().release(lease.id, "worker").await?);
    database.resources().synchronize_inventory(&second).await?;
    assert_eq!(database.resources().status().await?.len(), 3);
    Ok(())
}

#[tokio::test]
async fn attempt_specifications_are_immutable_in_sqlite() -> TestResult {
    let (_directory, database) = database().await?;
    let (project, job) = insert_project_job(&database).await?;
    let attempt = attempt(&job, 1)?;
    database
        .jobs()
        .insert_attempt_with_event(&attempt, &event(EventKind::AttemptCreated, json!({}))?)
        .await?;
    let changed = sqlx::query("UPDATE attempts SET spec_json = '{}' WHERE id = ?")
        .bind(attempt.id().to_string())
        .execute(database.pool())
        .await;
    assert!(changed.is_err());
    assert_eq!(
        database
            .jobs()
            .get_attempt(attempt.id())
            .await?
            .ok_or_else(|| missing("attempt missing"))?
            .spec,
        attempt
    );
    assert_eq!(project.id, job.project_id);
    Ok(())
}

#[tokio::test]
async fn direct_sqlite_connection_observes_migrated_foreign_keys() -> TestResult {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("direct.db");
    let database = Database::open(&path).await?;
    database.pool().close().await;
    let mut connection = SqliteConnection::connect(&format!("sqlite://{}", path.display())).await?;
    sqlx::query("PRAGMA foreign_keys = ON")
        .execute(&mut connection)
        .await?;
    let result = sqlx::query("INSERT INTO jobs (id, project_id, name, state, priority, submission_order, spec_json) VALUES (?, ?, 'orphan', 'queued', 0, 1, '{}')")
        .bind(JobId::new().to_string()).bind(ProjectId::new().to_string()).execute(&mut connection).await;
    assert!(result.is_err());
    Ok(())
}

const FAMILY_TOML: &str = r#"
schema_version = 1
name = "gnn-frozen"
scientific_configurations = ["configs/shared.toml"]

[execution]
program = "/usr/bin/python3"
args = ["train.py", "--frozen"]

[[members]]
seed = 1
args = ["--seed", "1"]
scientific_configurations = ["configs/seed1.toml"]

[[members]]
seed = 2
args = ["--seed", "2"]
scientific_configurations = ["configs/seed2.toml"]
"#;

fn git(root: &Path, args: &[&str]) -> Result<(), Box<dyn Error>> {
    let status = Command::new("git")
        .arg("-C")
        .arg(root)
        .args(args)
        .status()?;
    if !status.success() {
        return Err(format!("git {args:?} exited with {status}").into());
    }
    Ok(())
}

fn family_repository() -> Result<(TempDir, Project, ProjectConfig, FamilyFile), Box<dyn Error>> {
    let temporary = TempDir::new()?;
    let root = temporary.path().join("project");
    initialize_project(&root, false)?;
    fs::create_dir(root.join("configs"))?;
    for name in ["shared", "seed1", "seed2"] {
        fs::write(
            root.join(format!("configs/{name}.toml")),
            format!("name = '{name}'\n"),
        )?;
    }
    fs::write(root.join("family.toml"), FAMILY_TOML)?;
    git(&root, &["init", "-q"])?;
    git(&root, &["config", "user.email", "igor@example.invalid"])?;
    git(&root, &["config", "user.name", "Igor Test"])?;
    git(&root, &["add", "."])?;
    git(&root, &["commit", "-qm", "baseline"])?;
    let loaded = load_project_config(&root.join(".igor/project.toml"))?;
    let family = load_family_file(&root.join("family.toml"))?;
    let project = Project {
        id: ProjectId::new(),
        name: "family-project".into(),
        root,
        config_path: loaded.config_file,
    };
    Ok((temporary, project, loaded.config, family))
}

struct FamilyFixture {
    _repository: TempDir,
    _database: TempDir,
    database: Database,
    prepared: PreparedFamily,
}

#[path = "persistence/failed_log_retirement.rs"]
mod failed_log_retirement_cases;
#[path = "persistence/success_log_archives.rs"]
mod success_log_archive_cases;
#[path = "persistence/superseded_cleanup.rs"]
mod superseded_cleanup_cases;

async fn family_fixture() -> Result<FamilyFixture, Box<dyn Error>> {
    let (repository, project, config, file) = family_repository()?;
    let (directory, database) = database().await?;
    database.projects().insert(&project).await?;
    let prepared = build_family_generation(&project, &config, file)?;
    prepared.validate()?;
    assert!(
        prepared.submissions.len() >= 2,
        "fixture family must contain at least two seeds"
    );
    Ok(FamilyFixture {
        _repository: repository,
        _database: directory,
        database,
        prepared,
    })
}

async fn row_counts(database: &Database, tables: &[&str]) -> Result<Vec<i64>, Box<dyn Error>> {
    let mut counts = Vec::with_capacity(tables.len());
    for table in tables {
        counts.push(
            sqlx::query_scalar::<_, i64>(&format!("SELECT count(*) FROM {table}"))
                .fetch_one(database.pool())
                .await?,
        );
    }
    Ok(counts)
}

async fn successor_for(fixture: &FamilyFixture) -> Result<PreparedFamily, Box<dyn Error>> {
    let root = fixture._repository.path().join("project");
    fs::write(root.join("train.py"), "print('repaired code')\n")?;
    git(&root, &["add", "train.py"])?;
    git(&root, &["commit", "-qm", "repair"])?;
    let loaded = load_project_config(&root.join(".igor/project.toml"))?;
    let file = load_family_file(&root.join("family.toml"))?;
    let project = Project {
        id: fixture.prepared.family.project_id,
        name: "family-project".into(),
        root,
        config_path: loaded.config_file,
    };
    let prepared = build_family_generation(&project, &loaded.config, file)?
        .for_existing_family(fixture.prepared.family.clone(), 2)?;
    Ok(prepared)
}

#[tokio::test]
async fn superseded_failed_cleanup_preserves_bytes_until_valid_replacement_succeeds() -> TestResult
{
    for policy in ["delete-after-diagnosis", "keep"] {
        let mut fixture = family_fixture().await?;
        let root = fixture._database.path();
        let paths = igor_core::RuntimePaths {
            config_file: root.join("config"),
            state_dir: root.join("state"),
            runtime_dir: root.join("runtime"),
            database: root.join("nested/igor.db"),
            log_dir: root.join("logs"),
            worktree_dir: root.join("worktrees"),
            report_dir: root.join("reports"),
            worker_socket: root.join("worker.sock"),
            supervisor_socket: root.join("supervisor.sock"),
            resource_dir: root.join("resources"),
        };
        let mut extractor = fixture.prepared.submissions[0].job.command.clone();
        extractor.cwd = fixture._repository.path().join("project");
        for submission in &mut fixture.prepared.submissions {
            let mut spec = serde_json::to_value(&submission.attempt)?;
            spec["result"]["failed_artifact_retention"] =
                json!({"policy":policy,"keep_on_failure":[]});
            spec["result"]["publication_root"] =
                json!(fixture._repository.path().join("project/publication"));
            spec["result"]["extractor"] = serde_json::to_value(&extractor)?;
            submission.attempt = serde_json::from_value(spec)?;
        }
        let database = &fixture.database;
        let previous = &fixture.prepared;
        let old_jobs = database.families().submit(previous).await?;
        for job in &old_jobs {
            database
                .jobs()
                .request_cancellation(job.spec.id, Duration::from_secs(1))
                .await?;
        }
        let attempt_id = previous.submissions[0].attempt.id();
        sqlx::query("UPDATE attempts SET state = 'failed' WHERE id = ?")
            .bind(attempt_id.to_string())
            .execute(database.pool())
            .await?;
        let attempt_dir = paths.log_dir.join(attempt_id.to_string());
        fs::create_dir_all(&attempt_dir)?;
        fs::write(attempt_dir.join("stdout.log"), b"stdout diagnostic")?;
        fs::write(attempt_dir.join("stderr.log"), b"stderr diagnostic")?;
        sqlx::query("INSERT INTO attempt_processes (attempt_id, job_id, project_id, pid, process_group_id, process_start_ticks, stdout_path, stderr_path) VALUES (?, ?, ?, 1, 1, 1, ?, ?)")
            .bind(attempt_id.to_string()).bind(old_jobs[0].spec.id.to_string())
            .bind(previous.family.project_id.to_string())
            .bind(attempt_dir.join("stdout.log").to_str()).bind(attempt_dir.join("stderr.log").to_str())
            .execute(database.pool()).await?;
        let id = uuid::Uuid::new_v4();
        let source = attempt_dir.join("partial.bin");
        let staged = paths
            .state_dir
            .join("artifact-staging")
            .join(attempt_id.to_string())
            .join(id.to_string());
        fs::create_dir_all(staged.parent().ok_or("staged parent")?)?;
        let bytes = b"preserved failed checkpoint";
        fs::write(&source, bytes)?;
        fs::write(&staged, bytes)?;
        let artifact = ArtifactRecord {
            id,
            attempt_id,
            path: "partial.bin".into(),
            role: ArtifactRole::Checkpoint,
            sha256: Some(format!("sha256:{:x}", sha2::Sha256::digest(bytes))),
            size_bytes: Some(bytes.len() as u64),
            state: igor_core::ArtifactPublicationState::Staged,
            lifecycle: igor_core::ArtifactLifecycleState::Failed,
            diagnosis_required: true,
            metadata: json!({"staged_path":staged}),
        };
        database.artifacts().insert(&artifact).await?;
        let recovery_id = uuid::Uuid::new_v4().to_string();
        sqlx::query("INSERT INTO recoveries (id, attempt_id, state, diagnosis_json, idempotency_key) VALUES (?, ?, 'proposed', '{}', ?)")
            .bind(&recovery_id).bind(attempt_id.to_string()).bind(&recovery_id)
            .execute(database.pool()).await?;
        sqlx::query("INSERT INTO failed_log_tails (attempt_id, stdout, stderr, limit_kb, complete) VALUES (?, X'', X'', 1, 1)")
            .bind(attempt_id.to_string()).execute(database.pool()).await?;
        let successor = successor_for(&fixture).await?;
        let new_jobs = database
            .families()
            .supersede(previous.generation.identity.id, &successor)
            .await?;
        for state in ["queued", "failed", "succeeded"] {
            sqlx::query("UPDATE jobs SET state = ? WHERE generation_id = ?")
                .bind(state)
                .bind(successor.generation.identity.id.to_string())
                .execute(database.pool())
                .await?;
            // Success counts alone cannot authorize cleanup with invalid membership.
            let original: String = sqlx::query_scalar("SELECT spec_json FROM jobs WHERE id = ?")
                .bind(new_jobs[1].spec.id.to_string())
                .fetch_one(database.pool())
                .await?;
            if state == "succeeded" {
                let mut malformed: serde_json::Value = serde_json::from_str(&original)?;
                malformed["family"]["seed"] = json!(1);
                sqlx::query("UPDATE jobs SET spec_json = ? WHERE id = ?")
                    .bind(malformed.to_string())
                    .bind(new_jobs[1].spec.id.to_string())
                    .execute(database.pool())
                    .await?;
            }
            assert_eq!(
                database
                    .artifacts()
                    .cleanup_failed_artifacts(attempt_id, &paths)
                    .await?,
                0
            );
            assert_eq!(fs::read(&source)?, bytes);
            assert_eq!(fs::read(&staged)?, bytes);
            assert_eq!(database.artifacts().get(id).await?, Some(artifact.clone()));
            sqlx::query("UPDATE jobs SET spec_json = ? WHERE id = ?")
                .bind(original)
                .bind(new_jobs[1].spec.id.to_string())
                .execute(database.pool())
                .await?;
        }
        let removed = policy == "delete-after-diagnosis";
        if removed {
            sqlx::raw_sql(&format!("CREATE TRIGGER replacement_change AFTER INSERT ON failed_cleanup_intents BEGIN UPDATE jobs SET state = 'queued' WHERE generation_id = '{}'; END;", successor.generation.identity.id))
                .execute(database.pool()).await?;
            assert_eq!(
                database
                    .artifacts()
                    .cleanup_failed_artifacts(attempt_id, &paths)
                    .await?,
                0
            );
            assert_eq!(fs::read(&source)?, bytes);
            assert_eq!(fs::read(&staged)?, bytes);
            sqlx::raw_sql("DROP TRIGGER replacement_change; UPDATE jobs SET state = 'succeeded' WHERE state = 'queued'; CREATE TRIGGER failed_event BEFORE INSERT ON events WHEN NEW.kind = 'cleanup_state_changed' BEGIN SELECT RAISE(ABORT, 'fault'); END;")
                .execute(database.pool()).await?;
            assert!(
                database
                    .artifacts()
                    .cleanup_failed_artifacts(attempt_id, &paths)
                    .await
                    .is_err()
            );
            assert!(!source.exists() && !staged.exists());
            sqlx::raw_sql("DROP TRIGGER failed_event;")
                .execute(database.pool())
                .await?;
            sqlx::query("UPDATE jobs SET state = 'queued' WHERE generation_id = ?")
                .bind(successor.generation.identity.id.to_string())
                .execute(database.pool())
                .await?;
            assert_eq!(
                database
                    .artifacts()
                    .cleanup_failed_artifacts(attempt_id, &paths)
                    .await?,
                0
            );
            assert!(
                database
                    .cleanup_tombstone("failed_artifact_retention", &id.to_string())
                    .await?
                    .is_none()
            );
            sqlx::query("UPDATE jobs SET state = 'succeeded' WHERE generation_id = ?")
                .bind(successor.generation.identity.id.to_string())
                .execute(database.pool())
                .await?;
        }
        assert_eq!(
            database
                .artifacts()
                .cleanup_failed_artifacts(attempt_id, &paths)
                .await?,
            usize::from(removed)
        );
        let final_artifact = database.artifacts().get(id).await?.ok_or("artifact")?;
        assert_eq!(
            final_artifact.lifecycle,
            if removed {
                igor_core::ArtifactLifecycleState::Removed
            } else {
                igor_core::ArtifactLifecycleState::Retained
            }
        );
        assert_eq!(source.exists(), !removed);
        assert_eq!(staged.exists(), !removed);
        assert!(attempt_dir.join("stdout.log").exists());
        assert!(attempt_dir.join("stderr.log").exists());
    }
    Ok(())
}

#[tokio::test]
async fn superseded_artifact_barrier_tracks_current_exact_membership() -> TestResult {
    let fixture = family_fixture().await?;
    let database = &fixture.database;
    let previous = &fixture.prepared;
    let old_jobs = database.families().submit(previous).await?;
    let artifact = family_published_artifact(&fixture, 0, "model.bin").await?;
    let retained = family_published_artifact(&fixture, 1, "retained.bin").await?;
    sqlx::query("UPDATE artifacts SET lifecycle_state = 'retained' WHERE id = ?")
        .bind(retained.id.to_string())
        .execute(database.pool())
        .await?;
    assert!(
        !database
            .artifacts()
            .replacement_generation_succeeded(artifact.id)
            .await?
    );
    assert!(matches!(
        database
            .artifacts()
            .replacement_generation_succeeded(uuid::Uuid::new_v4())
            .await,
        Err(PersistenceError::NotFound { entity: "artifact" })
    ));
    for job in &old_jobs {
        database
            .jobs()
            .request_cancellation(job.spec.id, Duration::from_secs(1))
            .await?;
    }
    let successor = successor_for(&fixture).await?;
    let new_jobs = database
        .families()
        .supersede(previous.generation.identity.id, &successor)
        .await?;
    assert_eq!(
        database
            .artifacts()
            .get(artifact.id)
            .await?
            .ok_or("artifact")?
            .lifecycle,
        igor_core::ArtifactLifecycleState::Superseded
    );
    assert_eq!(
        database
            .artifacts()
            .get(retained.id)
            .await?
            .ok_or("artifact")?
            .lifecycle,
        igor_core::ArtifactLifecycleState::Retained
    );
    for id in [artifact.id, retained.id] {
        assert_replacement_blocks_retirement(database, id).await?;
    }
    sqlx::query("UPDATE jobs SET state = 'failed' WHERE generation_id = ?")
        .bind(successor.generation.identity.id.to_string())
        .execute(database.pool())
        .await?;
    assert_replacement_blocks_retirement(database, artifact.id).await?;
    assert_eq!(
        fs::read(artifact.metadata["published_path"].as_str().ok_or("path")?)?,
        b"preserved model"
    );
    sqlx::query("UPDATE jobs SET state = 'succeeded' WHERE generation_id = ?")
        .bind(successor.generation.identity.id.to_string())
        .execute(database.pool())
        .await?;
    assert!(
        database
            .artifacts()
            .replacement_generation_succeeded(artifact.id)
            .await?
    );
    // SQL allows retirement only now; roll back so this test preserves rows/bytes.
    let mut transaction = database.pool().begin().await?;
    sqlx::query("UPDATE artifacts SET state = 'removed', lifecycle_state = 'removed' WHERE id = ?")
        .bind(artifact.id.to_string())
        .execute(&mut *transaction)
        .await?;
    sqlx::query("DELETE FROM artifacts WHERE id = ?")
        .bind(retained.id.to_string())
        .execute(&mut *transaction)
        .await?;
    transaction.rollback().await?;
    // Same succeeded count, but duplicate seeds and a missing required seed.
    let original: String = sqlx::query_scalar("SELECT spec_json FROM jobs WHERE id = ?")
        .bind(new_jobs[1].spec.id.to_string())
        .fetch_one(database.pool())
        .await?;
    for field in ["seed", "source_revision", "protocol_digest"] {
        let mut malformed: serde_json::Value = serde_json::from_str(&original)?;
        if field == "seed" {
            malformed["family"][field] = json!(1);
        } else {
            malformed["family"]["generation"][field] = json!("different");
        }
        sqlx::query("UPDATE jobs SET spec_json = ? WHERE id = ?")
            .bind(malformed.to_string())
            .bind(new_jobs[1].spec.id.to_string())
            .execute(database.pool())
            .await?;
        assert_replacement_blocks_retirement(database, artifact.id).await?;
    }
    sqlx::query("UPDATE jobs SET spec_json = ? WHERE id = ?")
        .bind(original)
        .bind(new_jobs[1].spec.id.to_string())
        .execute(database.pool())
        .await?;
    // An absent required member cannot be hidden by successes in the old generation.
    let mut transaction = database.pool().begin().await?;
    sqlx::query("UPDATE jobs SET generation_id = ? WHERE id = ?")
        .bind(previous.generation.identity.id.to_string())
        .bind(new_jobs[1].spec.id.to_string())
        .execute(&mut *transaction)
        .await?;
    let ready: i64 =
        sqlx::query_scalar("SELECT count(*) FROM successful_current_generations WHERE id = ?")
            .bind(successor.generation.identity.id.to_string())
            .fetch_one(&mut *transaction)
            .await?;
    assert_eq!(ready, 0);
    transaction.rollback().await?;
    let root = fixture._repository.path().join("project");
    fs::write(root.join("train.py"), "print('third revision')\n")?;
    git(&root, &["add", "train.py"])?;
    git(&root, &["commit", "-qm", "third"])?;
    let loaded = load_project_config(&root.join(".igor/project.toml"))?;
    let project = Project {
        id: previous.family.project_id,
        name: "family-project".into(),
        root: root.clone(),
        config_path: loaded.config_file,
    };
    let third = build_family_generation(
        &project,
        &loaded.config,
        load_family_file(&root.join("family.toml"))?,
    )?
    .for_existing_family(previous.family.clone(), 3)?;
    database
        .families()
        .supersede(successor.generation.identity.id, &third)
        .await?;
    assert_replacement_blocks_retirement(database, artifact.id).await?;
    sqlx::query("UPDATE jobs SET state = 'failed' WHERE generation_id = ?")
        .bind(third.generation.identity.id.to_string())
        .execute(database.pool())
        .await?;
    assert_replacement_blocks_retirement(database, retained.id).await?;
    assert_eq!(
        fs::read(artifact.metadata["published_path"].as_str().ok_or("path")?)?,
        b"preserved model"
    );
    Ok(())
}

async fn family_published_artifact(
    fixture: &FamilyFixture,
    member: usize,
    name: &str,
) -> Result<ArtifactRecord, Box<dyn Error>> {
    let path = fixture._database.path().join(name);
    fs::write(&path, b"preserved model")?;
    let artifact = ArtifactRecord {
        id: uuid::Uuid::new_v4(),
        attempt_id: fixture.prepared.submissions[member].attempt.id(),
        path: name.into(),
        role: ArtifactRole::Model,
        sha256: Some(format!(
            "sha256:{:x}",
            sha2::Sha256::digest(b"preserved model")
        )),
        size_bytes: Some(15),
        state: igor_core::ArtifactPublicationState::Published,
        lifecycle: igor_core::ArtifactLifecycleState::Published,
        diagnosis_required: false,
        metadata: json!({"published_path":path,"keep":"evidence"}),
    };
    fixture.database.artifacts().insert(&artifact).await?;
    Ok(artifact)
}

async fn assert_replacement_blocks_retirement(database: &Database, id: uuid::Uuid) -> TestResult {
    assert!(
        !database
            .artifacts()
            .replacement_generation_succeeded(id)
            .await?
    );
    assert!(
        sqlx::query(
            "UPDATE artifacts SET state = 'removed', lifecycle_state = 'removed' WHERE id = ?"
        )
        .bind(id.to_string())
        .execute(database.pool())
        .await
        .is_err()
    );
    assert!(
        sqlx::query("DELETE FROM artifacts WHERE id = ?")
            .bind(id.to_string())
            .execute(database.pool())
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn superseded_artifact_late_extraction_and_retained_replay_preserve_flags() -> TestResult {
    let mut fixture = family_fixture().await?;
    let root = fixture._repository.path().join("project/artifacts");
    for submission in &mut fixture.prepared.submissions {
        let mut spec = serde_json::to_value(&submission.attempt)?;
        spec["result"]["publication_root"] = json!(root);
        spec["result"]["extractor"] = json!({"program":"python3", "args":["extract.py"],
            "cwd":fixture._repository.path().join("project"), "shell":"direct",
            "environment":{"inherit":"none","set":{}}});
        submission.attempt = serde_json::from_value(spec)?;
    }
    let database = &fixture.database;
    let previous = &fixture.prepared;
    let old_jobs = database.families().submit(previous).await?;
    let attempt = &previous.submissions[0].attempt;
    sqlx::query("UPDATE attempts SET state = 'succeeded' WHERE id = ?")
        .bind(attempt.id().to_string())
        .execute(database.pool())
        .await?;
    sqlx::query("UPDATE jobs SET state = 'succeeded' WHERE id = ?")
        .bind(old_jobs[0].spec.id.to_string())
        .execute(database.pool())
        .await?;
    database
        .jobs()
        .request_cancellation(old_jobs[1].spec.id, Duration::from_secs(1))
        .await?;
    let successor = successor_for(&fixture).await?;
    let id = uuid::Uuid::new_v4();
    let published_path = root.join(attempt.id().to_string()).join(id.to_string());
    fs::create_dir_all(published_path.parent().ok_or("parent")?)?;
    fs::write(&published_path, b"model")?;
    let artifact = ArtifactRecord {
        id,
        attempt_id: attempt.id(),
        path: "model.bin".into(),
        role: ArtifactRole::Model,
        sha256: Some(format!("sha256:{:x}", sha2::Sha256::digest(b"model"))),
        size_bytes: Some(5),
        state: igor_core::ArtifactPublicationState::Staged,
        lifecycle: igor_core::ArtifactLifecycleState::Running,
        diagnosis_required: false,
        metadata: json!({"staged_path":"private-staging/model", "keep":"evidence"}),
    };
    database.artifacts().insert(&artifact).await?;
    let action = ActionRecord {
        id: ActionId::new(),
        project_id: previous.family.project_id,
        kind: "extract_metrics".into(),
        state: ActionState::Pending,
        spec: json!({}),
        idempotency_key: "late-family-extraction".into(),
    };
    database.actions().insert(&action).await?;
    sqlx::query("UPDATE actions SET job_id = ?, attempt_id = ? WHERE id = ?")
        .bind(old_jobs[0].spec.id.to_string())
        .bind(attempt.id().to_string())
        .bind(action.id.to_string())
        .execute(database.pool())
        .await?;
    let claim = database
        .actions()
        .claim_extraction("late", Duration::from_secs(60))
        .await?
        .ok_or("claim")?;
    database
        .families()
        .supersede(previous.generation.identity.id, &successor)
        .await?;
    // Files are already group-published, while SQLite still records staging.
    assert_eq!(database.artifacts().get(id).await?, Some(artifact));
    let document = json!({"schema_version":1,"status":"success","metrics":{},
        "artifacts":[{"path":"model.bin","role":"model"}]});
    database
        .actions()
        .complete_extraction(&claim, attempt.id(), &document)
        .await?;
    let published = database.artifacts().get(id).await?.ok_or("artifact")?;
    assert_eq!(
        published.lifecycle,
        igor_core::ArtifactLifecycleState::Superseded
    );
    assert_eq!(
        published.state,
        igor_core::ArtifactPublicationState::Published
    );
    assert_eq!(published.metadata["keep"], "evidence");
    for lifecycle in ["superseded", "retained"] {
        sqlx::query(
            "UPDATE artifacts SET lifecycle_state = ?, diagnosis_required = 1 WHERE id = ?",
        )
        .bind(lifecycle)
        .bind(id.to_string())
        .execute(database.pool())
        .await?;
        let before = database.artifacts().get(id).await?;
        sqlx::query("UPDATE actions SET state = 'pending' WHERE id = ?")
            .bind(action.id.to_string())
            .execute(database.pool())
            .await?;
        let replay = database
            .actions()
            .claim_extraction("replay", Duration::from_secs(60))
            .await?
            .ok_or("claim")?;
        database
            .actions()
            .complete_extraction(&replay, attempt.id(), &document)
            .await?;
        assert_eq!(database.artifacts().get(id).await?, before);
        assert_replacement_blocks_retirement(database, id).await?;
    }
    assert_eq!(fs::read(published_path)?, b"model");
    Ok(())
}

#[tokio::test]
async fn superseded_artifact_migration_backfills_v16_without_losing_metadata() -> TestResult {
    let fixture = family_fixture().await?;
    let database = &fixture.database;
    database.families().submit(&fixture.prepared).await?;
    let published = family_published_artifact(&fixture, 0, "published.bin").await?;
    let retained = family_published_artifact(&fixture, 1, "retained.bin").await?;
    sqlx::query("UPDATE artifacts SET lifecycle_state = 'retained' WHERE id = ?")
        .bind(retained.id.to_string())
        .execute(database.pool())
        .await?;
    let removed = family_published_artifact(&fixture, 0, "removed.bin").await?;
    sqlx::query("UPDATE artifacts SET state = 'removed', lifecycle_state = 'removed' WHERE id = ?")
        .bind(removed.id.to_string())
        .execute(database.pool())
        .await?;
    drop_replacement_barrier(database).await?;
    sqlx::query("DELETE FROM _sqlx_migrations WHERE version IN (17, 18, 19, 20)")
        .execute(database.pool())
        .await?;
    sqlx::query("UPDATE jobs SET state = 'superseded'")
        .execute(database.pool())
        .await?;
    assert_eq!(database.schema_version().await?, 16);
    database.pool().close().await;
    let upgraded = Database::open(fixture._database.path().join("nested/igor.db")).await?;
    assert_eq!(upgraded.schema_version().await?, 26);
    for (original, lifecycle) in [
        (published, igor_core::ArtifactLifecycleState::Superseded),
        (retained, igor_core::ArtifactLifecycleState::Retained),
        (removed, igor_core::ArtifactLifecycleState::Removed),
    ] {
        let actual = upgraded
            .artifacts()
            .get(original.id)
            .await?
            .ok_or("artifact")?;
        assert_eq!(
            actual,
            ArtifactRecord {
                lifecycle,
                state: if lifecycle == igor_core::ArtifactLifecycleState::Removed {
                    igor_core::ArtifactPublicationState::Removed
                } else {
                    original.state
                },
                ..original
            }
        );
    }
    Ok(())
}

#[tokio::test]
async fn family_supersession_cancels_and_preserves_the_previous_generation() -> TestResult {
    let fixture = family_fixture().await?;
    let database = &fixture.database;
    let previous = &fixture.prepared;
    let old_jobs = database.families().submit(previous).await?;
    let successor = successor_for(&fixture).await?;
    assert_eq!(
        previous.generation.identity.protocol_digest,
        successor.generation.identity.protocol_digest
    );
    assert_ne!(
        previous.generation.identity.source_revision,
        successor.generation.identity.source_revision
    );
    let before = row_counts(database, &["generations", "jobs", "attempts", "events"]).await?;

    assert!(
        database
            .families()
            .supersede(previous.generation.identity.id, &successor)
            .await
            .is_err()
    );
    assert_eq!(
        row_counts(database, &["generations", "jobs", "attempts", "events"]).await?,
        before
    );
    for job in &old_jobs {
        assert_eq!(
            database
                .jobs()
                .get_job(job.spec.id)
                .await?
                .ok_or("old job missing")?
                .state,
            JobState::Queued
        );
    }

    for job in &old_jobs {
        database
            .jobs()
            .request_cancellation(job.spec.id, Duration::from_secs(1))
            .await?;
    }
    let mut old_history_lengths = Vec::with_capacity(old_jobs.len());
    for job in &old_jobs {
        old_history_lengths.push(database.events().for_job(job.spec.id).await?.len());
    }
    let old_event_counts = row_counts(database, &["events"]).await?;
    let new_jobs = database
        .families()
        .supersede(previous.generation.identity.id, &successor)
        .await?;

    assert_eq!(new_jobs.len(), successor.submissions.len());
    assert!(new_jobs.iter().all(|job| job.state == JobState::Queued));
    assert_eq!(row_counts(database, &["generations"]).await?, vec![2]);
    assert!(row_counts(database, &["events"]).await?[0] > old_event_counts[0]);
    for (index, old) in old_jobs.iter().enumerate() {
        let detail = database
            .jobs()
            .detail(old.spec.id)
            .await?
            .ok_or("old detail missing")?;
        assert_eq!(detail.job.state, JobState::Superseded);
        assert!(
            detail
                .attempts
                .iter()
                .all(|attempt| attempt.state == AttemptState::Cancelled)
        );
        let events = database.events().for_job(old.spec.id).await?;
        assert_eq!(events.len(), old_history_lengths[index] + 1);
        let superseded = events.last().ok_or("missing supersession event")?;
        assert_eq!(superseded.event.kind, EventKind::JobStateChanged);
        assert_eq!(superseded.event.payload.data["state"], "superseded");
        assert_eq!(superseded.job_id, Some(old.spec.id));
        assert_eq!(superseded.attempt_id, None);
    }
    let family = database
        .families()
        .detail(previous.family.id)
        .await?
        .ok_or("family detail missing")?;
    assert_eq!(family.generations.len(), 2);
    assert_eq!(
        family.current_generation_id,
        Some(successor.generation.identity.id)
    );
    assert_eq!(family.generations[1].identity.number, 2);
    assert_eq!(family.generations[1].jobs, new_jobs);
    assert!(database.jobs().retry(old_jobs[0].spec.id).await.is_err());
    assert!(
        database
            .families()
            .comparable_generation(previous.family.id, previous.generation.identity.id)
            .await
            .is_err()
    );

    let after = row_counts(database, &["generations", "jobs", "attempts", "events"]).await?;
    assert!(
        database
            .families()
            .supersede(previous.generation.identity.id, &successor)
            .await
            .is_err()
    );
    assert!(
        database
            .families()
            .supersede(successor.generation.identity.id, &successor)
            .await
            .is_err()
    );
    assert_eq!(
        row_counts(database, &["generations", "jobs", "attempts", "events"]).await?,
        after
    );
    Ok(())
}

#[tokio::test]
async fn family_supersession_late_event_conflict_rolls_back_everything() -> TestResult {
    let fixture = family_fixture().await?;
    let database = &fixture.database;
    let previous = &fixture.prepared;
    let old_jobs = database.families().submit(previous).await?;
    let artifact = family_published_artifact(&fixture, 0, "rollback.bin").await?;
    for job in &old_jobs {
        database
            .jobs()
            .request_cancellation(job.spec.id, Duration::from_secs(1))
            .await?;
    }
    let mut successor = successor_for(&fixture).await?;
    let duplicate_event_id = database
        .events()
        .for_job(old_jobs[0].spec.id)
        .await?
        .first()
        .ok_or("missing original event")?
        .event
        .id;
    successor.submissions[0].job_event = Event::new(
        duplicate_event_id,
        EventKind::JobSubmitted,
        EventPayload::new(EventKind::JobSubmitted, 1, json!({"injected": true}))?,
    )?;
    successor.validate()?;
    let before = row_counts(database, &["generations", "jobs", "attempts", "events"]).await?;
    assert!(
        database
            .families()
            .supersede(previous.generation.identity.id, &successor)
            .await
            .is_err()
    );
    assert_eq!(
        row_counts(database, &["generations", "jobs", "attempts", "events"]).await?,
        before
    );
    assert_eq!(database.artifacts().get(artifact.id).await?, Some(artifact));
    for old in &old_jobs {
        assert_eq!(
            database
                .jobs()
                .get_job(old.spec.id)
                .await?
                .ok_or("old job missing")?
                .state,
            JobState::Cancelled
        );
    }
    Ok(())
}

#[tokio::test]
async fn family_supersession_rejects_changed_scientific_protocol() -> TestResult {
    let fixture = family_fixture().await?;
    let database = &fixture.database;
    let previous = &fixture.prepared;
    let old_jobs = database.families().submit(previous).await?;
    for job in &old_jobs {
        database
            .jobs()
            .request_cancellation(job.spec.id, Duration::from_secs(1))
            .await?;
    }
    let root = fixture._repository.path().join("project");
    fs::write(
        root.join("configs/seed2.toml"),
        "name = 'changed science'\n",
    )?;
    git(&root, &["add", "configs/seed2.toml"])?;
    git(&root, &["commit", "-qm", "change science"])?;
    let loaded = load_project_config(&root.join(".igor/project.toml"))?;
    let file = load_family_file(&root.join("family.toml"))?;
    let project = Project {
        id: previous.family.project_id,
        name: "family-project".into(),
        root,
        config_path: loaded.config_file,
    };
    let successor = build_family_generation(&project, &loaded.config, file)?
        .for_existing_family(previous.family.clone(), 2)?;
    assert_ne!(
        successor.generation.identity.protocol_digest,
        previous.generation.identity.protocol_digest
    );
    let before = row_counts(database, &["generations", "jobs", "attempts", "events"]).await?;
    assert!(matches!(
        database
            .families()
            .supersede(previous.generation.identity.id, &successor)
            .await,
        Err(PersistenceError::Conflict {
            entity: "family protocol"
        })
    ));
    assert_eq!(
        row_counts(database, &["generations", "jobs", "attempts", "events"]).await?,
        before
    );
    Ok(())
}

#[tokio::test]
async fn family_supersession_requires_a_new_source_revision() -> TestResult {
    let fixture = family_fixture().await?;
    let database = &fixture.database;
    let previous = &fixture.prepared;
    let old_jobs = database.families().submit(previous).await?;
    for job in &old_jobs {
        database
            .jobs()
            .request_cancellation(job.spec.id, Duration::from_secs(1))
            .await?;
    }
    let root = fixture._repository.path().join("project");
    let loaded = load_project_config(&root.join(".igor/project.toml"))?;
    let file = load_family_file(&root.join("family.toml"))?;
    let project = Project {
        id: previous.family.project_id,
        name: "family-project".into(),
        root,
        config_path: loaded.config_file,
    };
    let successor = build_family_generation(&project, &loaded.config, file)?
        .for_existing_family(previous.family.clone(), 2)?;
    let before = row_counts(database, &["generations", "jobs", "attempts", "events"]).await?;
    assert!(matches!(
        database
            .families()
            .supersede(previous.generation.identity.id, &successor)
            .await,
        Err(PersistenceError::Conflict {
            entity: "family source revision"
        })
    ));
    assert_eq!(
        row_counts(database, &["generations", "jobs", "attempts", "events"]).await?,
        before
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn family_supersession_competing_requests_publish_one_successor() -> TestResult {
    let fixture = family_fixture().await?;
    let database = &fixture.database;
    let previous = &fixture.prepared;
    let old_jobs = database.families().submit(previous).await?;
    for job in &old_jobs {
        database
            .jobs()
            .request_cancellation(job.spec.id, Duration::from_secs(1))
            .await?;
    }
    let successor = successor_for(&fixture).await?;
    let families = database.families();
    let (left, right) = tokio::join!(
        families.supersede(previous.generation.identity.id, &successor),
        families.supersede(previous.generation.identity.id, &successor),
    );
    assert_eq!(usize::from(left.is_ok()) + usize::from(right.is_ok()), 1);
    let loser = match (left, right) {
        (Ok(_), Err(error)) | (Err(error), Ok(_)) => error,
        _ => return Err(missing("expected one successful supersession and one conflict").into()),
    };
    assert!(
        matches!(
            loser,
            PersistenceError::Conflict {
                entity: "family generation"
            }
        ),
        "{loser}"
    );
    assert_eq!(
        row_counts(database, &["generations", "jobs", "attempts"]).await?,
        vec![2, 4, 4]
    );
    let detail = database
        .families()
        .detail(previous.family.id)
        .await?
        .ok_or("family missing")?;
    assert_eq!(
        detail.current_generation_id,
        Some(successor.generation.identity.id)
    );
    assert_eq!(detail.generations[0].counts["superseded"], 2);
    assert_eq!(detail.generations[1].jobs.len(), 2);
    Ok(())
}

#[tokio::test]
async fn family_generation_submit_persists_members_attempts_and_events_atomically() -> TestResult {
    let fixture = family_fixture().await?;
    let database = &fixture.database;
    let prepared = &fixture.prepared;

    let stored = database.families().submit(prepared).await?;
    assert_eq!(stored.len(), prepared.submissions.len());
    assert!(
        database
            .families()
            .detail(igor_core::FamilyId::new())
            .await?
            .is_none()
    );
    let detail = database
        .families()
        .detail(prepared.family.id)
        .await?
        .ok_or("missing family detail")?;
    assert_eq!(detail.family, prepared.family);
    assert_eq!(detail.generations.len(), 1);
    assert_eq!(detail.generations[0].identity, prepared.generation.identity);
    assert_eq!(detail.generations[0].jobs, stored);
    assert_eq!(
        detail.generations[0].status,
        igor_core::GenerationStatus::Incomplete
    );
    assert_eq!(detail.counts["queued"], 2);
    assert_eq!(detail.generations[0].counts["queued"], 2);
    assert_eq!(detail.counts["succeeded"], 0);
    assert_eq!(
        database.families().get_family(prepared.family.id).await?,
        Some(prepared.family.clone())
    );
    assert_eq!(
        database
            .families()
            .get_generation(prepared.generation.identity.id)
            .await?,
        Some(prepared.generation.clone())
    );

    let identity = &prepared.generation.identity;
    let mut orders = Vec::with_capacity(stored.len());
    for (index, (submission, job)) in prepared.submissions.iter().zip(&stored).enumerate() {
        assert_eq!(job.spec, submission.job);
        assert_eq!(job.state, JobState::Queued);
        assert_eq!(job.priority, prepared.file.priority);
        orders.push(job.submission_order);

        let membership = submission
            .job
            .family
            .as_ref()
            .ok_or_else(|| missing("submitted family job lost its membership"))?;
        assert_eq!(membership.family_id, prepared.family.id);
        assert_eq!(membership.generation, *identity);
        assert_eq!(membership.seed, prepared.file.members[index].seed);
        assert_eq!(submission.attempt.family(), Some(membership));
        assert!(
            matches!(submission.attempt.source(), SourceIdentity::Git(git)
                if git.revision == identity.source_revision && !git.dirty)
        );

        let (family_id, generation_id): (Option<String>, Option<String>) =
            sqlx::query_as("SELECT family_id, generation_id FROM jobs WHERE id = ?")
                .bind(job.spec.id.to_string())
                .fetch_one(database.pool())
                .await?;
        assert_eq!(family_id, Some(prepared.family.id.to_string()));
        assert_eq!(generation_id, Some(identity.id.to_string()));

        let job_spec: serde_json::Value = serde_json::from_str(
            &sqlx::query_scalar::<_, String>("SELECT spec_json FROM jobs WHERE id = ?")
                .bind(job.spec.id.to_string())
                .fetch_one(database.pool())
                .await?,
        )?;
        assert_eq!(job_spec["family"], serde_json::to_value(membership)?);

        let (attempt_id, sequence, state, attempt_spec): (String, i64, String, String) =
            sqlx::query_as("SELECT id, sequence, state, spec_json FROM attempts WHERE job_id = ?")
                .bind(job.spec.id.to_string())
                .fetch_one(database.pool())
                .await?;
        assert_eq!(attempt_id, submission.attempt.id().to_string());
        assert_eq!((sequence, state.as_str()), (1, "pending"));
        let attempt_spec: serde_json::Value = serde_json::from_str(&attempt_spec)?;
        assert_eq!(attempt_spec["family"], serde_json::to_value(membership)?);
        assert_eq!(attempt_spec["source"]["kind"], "git");
        assert_eq!(
            attempt_spec["source"]["identity"]["revision"],
            identity.source_revision.as_str()
        );
        assert_eq!(attempt_spec["source"]["identity"]["dirty"], false);

        let events = database.events().for_job(job.spec.id).await?;
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].event, submission.job_event);
        assert_eq!(events[1].event, submission.attempt_event);
        assert_eq!(events[0].event.kind, EventKind::JobSubmitted);
        assert_eq!(events[1].event.kind, EventKind::AttemptCreated);
        assert_eq!(events[0].job_id, Some(job.spec.id));
        assert_eq!(events[1].job_id, Some(job.spec.id));
        assert_eq!(events[0].attempt_id, None);
        assert_eq!(events[1].attempt_id, Some(submission.attempt.id()));
        assert!(events[0].sequence < events[1].sequence);
        assert!(
            events
                .iter()
                .all(|stored| stored.project_id == prepared.family.project_id)
        );
    }
    assert_eq!(orders, (1..=stored.len() as i64).collect::<Vec<_>>());
    assert_eq!(
        row_counts(
            database,
            &["families", "generations", "jobs", "attempts", "events"]
        )
        .await?,
        vec![1, 1, 2, 2, 4]
    );
    database
        .jobs()
        .request_cancellation(stored[0].spec.id, Duration::from_secs(1))
        .await?;
    let updated = database
        .families()
        .detail(prepared.family.id)
        .await?
        .ok_or("missing updated family")?;
    assert_eq!(updated.counts["queued"], 1);
    assert_eq!(updated.counts["cancelled"], 1);
    assert_eq!(updated.generations[0].counts, updated.counts);
    assert_eq!(
        updated.generations[0].status,
        igor_core::GenerationStatus::Incomplete
    );
    assert_eq!(updated.generations[0].jobs[0].state, JobState::Cancelled);
    Ok(())
}

#[tokio::test]
async fn comparable_generation_selects_only_successful_members_of_its_generation() -> TestResult {
    let fixture = family_fixture().await?;
    let database = &fixture.database;
    let prepared = &fixture.prepared;
    let jobs = database.families().submit(prepared).await?;
    let family_id = prepared.family.id;
    let generation = &prepared.generation.identity;

    let error = database
        .families()
        .comparable_generation(family_id, generation.id)
        .await
        .err()
        .ok_or_else(|| missing("queued members must not be comparable"))?;
    assert!(matches!(
        error,
        PersistenceError::GenerationNotComparable {
            status: igor_core::GenerationStatus::Incomplete,
            ..
        }
    ));
    for (id, state) in [(jobs[0].spec.id, "failed"), (jobs[1].spec.id, "succeeded")] {
        sqlx::query("UPDATE jobs SET state = ? WHERE id = ?")
            .bind(state)
            .bind(id.to_string())
            .execute(database.pool())
            .await?;
    }
    let error = database
        .families()
        .comparable_generation(family_id, generation.id)
        .await
        .err()
        .ok_or_else(|| missing("a failed required member must not be comparable"))?;
    assert!(matches!(
        error,
        PersistenceError::GenerationNotComparable {
            status: igor_core::GenerationStatus::Complete,
            ..
        }
    ));

    for job in &jobs {
        sqlx::query("UPDATE jobs SET state = 'succeeded' WHERE id = ?")
            .bind(job.spec.id.to_string())
            .execute(database.pool())
            .await?;
    }
    let selected = database
        .families()
        .comparable_generation(family_id, generation.id)
        .await?;
    assert_eq!(selected.family_id(), family_id);
    assert_eq!(selected.identity(), generation);
    assert_eq!(
        selected
            .members()
            .iter()
            .map(|member| member.spec.id)
            .collect::<Vec<_>>(),
        jobs.iter().map(|job| job.spec.id).collect::<Vec<_>>()
    );

    assert!(matches!(
        database
            .families()
            .comparable_generation(igor_core::FamilyId::new(), generation.id)
            .await,
        Err(PersistenceError::NotFound { .. })
    ));
    assert!(matches!(
        database
            .families()
            .comparable_generation(family_id, igor_core::GenerationId::new())
            .await,
        Err(PersistenceError::NotFound { .. })
    ));

    let second_generation = igor_core::Generation {
        family_id,
        identity: igor_core::GenerationIdentity {
            id: igor_core::GenerationId::new(),
            number: generation.number + 1,
            source_revision: format!("{}-second", generation.source_revision),
            protocol_digest: generation.protocol_digest.clone(),
        },
        spec: prepared.generation.spec.clone(),
    };
    database
        .families()
        .insert_generation(&second_generation)
        .await?;
    let error = database
        .families()
        .comparable_generation(family_id, second_generation.identity.id)
        .await
        .err()
        .ok_or_else(|| {
            missing("a generation without its own members cannot borrow successful jobs")
        })?;
    assert!(matches!(
        error,
        PersistenceError::GenerationNotComparable {
            status: igor_core::GenerationStatus::Incomplete,
            ..
        }
    ));
    sqlx::query("UPDATE jobs SET generation_id = ? WHERE id = ?")
        .bind(second_generation.identity.id.to_string())
        .bind(jobs[0].spec.id.to_string())
        .execute(database.pool())
        .await?;
    let error = database
        .families()
        .comparable_generation(family_id, second_generation.identity.id)
        .await
        .err()
        .ok_or_else(|| missing("a mixed-revision member must not belong to the new generation"))?;
    assert!(matches!(
        error,
        PersistenceError::GenerationNotComparable {
            status: igor_core::GenerationStatus::Invalid,
            ..
        }
    ));
    assert!(matches!(
        database
            .families()
            .comparable_generation(family_id, generation.id)
            .await,
        Err(PersistenceError::GenerationNotComparable {
            status: igor_core::GenerationStatus::Incomplete,
            ..
        })
    ));
    Ok(())
}

#[tokio::test]
async fn family_retry_preserves_generation_and_frozen_attempt_spec() -> TestResult {
    let fixture = family_fixture().await?;
    let database = &fixture.database;
    let prepared = &fixture.prepared;
    let jobs = database.families().submit(prepared).await?;
    let failed = &jobs[0];
    let untouched = &jobs[1];
    let original_attempt = &prepared.submissions[0].attempt;
    let generation = &prepared.generation.identity;

    for statement in [
        "UPDATE jobs SET state = 'failed' WHERE id = ?",
        "UPDATE attempts SET state = 'failed' WHERE job_id = ?",
    ] {
        sqlx::query(statement)
            .bind(failed.spec.id.to_string())
            .execute(database.pool())
            .await?;
    }
    sqlx::query("UPDATE jobs SET state = 'succeeded' WHERE id = ?")
        .bind(untouched.spec.id.to_string())
        .execute(database.pool())
        .await?;
    let complete = database
        .families()
        .detail(prepared.family.id)
        .await?
        .ok_or("missing family detail")?;
    assert_eq!(
        complete.generations[0].status,
        igor_core::GenerationStatus::Complete
    );

    let retried = database.jobs().retry(failed.spec.id).await?;
    assert_eq!(retried.attempts.len(), 2);
    assert_eq!(retried.job.state, JobState::Queued);
    assert_ne!(retried.attempts[1].spec.id(), original_attempt.id());
    assert_eq!(retried.attempts[1].spec.sequence(), 2);
    assert_eq!(retried.attempts[0].spec.family(), original_attempt.family());
    assert_eq!(retried.attempts[1].spec.family(), original_attempt.family());
    assert_eq!(retried.attempts[1].spec.source(), original_attempt.source());
    assert_eq!(
        retried.attempts[1].spec.configuration(),
        original_attempt.configuration()
    );
    let retry_job = database
        .jobs()
        .get_job(failed.spec.id)
        .await?
        .ok_or("missing retried job")?;
    assert_eq!(retry_job.spec.family, failed.spec.family);
    assert_eq!(
        retry_job
            .spec
            .family
            .as_ref()
            .ok_or("missing family membership")?
            .generation,
        *generation
    );
    assert_eq!(
        retry_job
            .spec
            .family
            .as_ref()
            .ok_or("missing family membership")?
            .seed,
        failed
            .spec
            .family
            .as_ref()
            .ok_or("missing original membership")?
            .seed
    );
    let unchanged_member = database
        .jobs()
        .get_job(untouched.spec.id)
        .await?
        .ok_or("missing other family job")?;
    assert_eq!(unchanged_member.spec, untouched.spec);
    assert_eq!(unchanged_member.state, JobState::Succeeded);
    assert_eq!(row_counts(database, &["generations"]).await?, vec![1]);
    let incomplete = database
        .families()
        .detail(prepared.family.id)
        .await?
        .ok_or("missing family detail")?;
    assert_eq!(
        incomplete.generations[0].status,
        igor_core::GenerationStatus::Incomplete
    );

    assert!(database.jobs().retry(failed.spec.id).await.is_err());
    assert_eq!(row_counts(database, &["attempts"]).await?, vec![3]);
    sqlx::query("UPDATE attempts SET state = 'succeeded' WHERE id = ?")
        .bind(retried.attempts[1].spec.id().to_string())
        .execute(database.pool())
        .await?;
    sqlx::query("UPDATE jobs SET state = 'succeeded' WHERE id = ?")
        .bind(failed.spec.id.to_string())
        .execute(database.pool())
        .await?;
    let comparable = database
        .families()
        .comparable_generation(prepared.family.id, generation.id)
        .await?;
    assert_eq!(comparable.identity(), generation);
    assert_eq!(row_counts(database, &["attempts"]).await?, vec![3]);
    Ok(())
}

#[tokio::test]
async fn family_retry_rejects_tampered_persisted_membership_without_side_effects() -> TestResult {
    let fixture = family_fixture().await?;
    let database = &fixture.database;
    let jobs = database.families().submit(&fixture.prepared).await?;
    let failed = &jobs[0];
    sqlx::query("UPDATE jobs SET state = 'failed', spec_json = json_set(spec_json, '$.family.generation.number', 99) WHERE id = ?")
        .bind(failed.spec.id.to_string())
        .execute(database.pool())
        .await?;
    sqlx::query("UPDATE attempts SET state = 'failed' WHERE job_id = ?")
        .bind(failed.spec.id.to_string())
        .execute(database.pool())
        .await?;
    let attempts_before = row_counts(database, &["attempts"]).await?;
    let events_before = row_counts(database, &["events"]).await?;

    assert!(database.jobs().retry(failed.spec.id).await.is_err());
    assert_eq!(row_counts(database, &["attempts"]).await?, attempts_before);
    assert_eq!(row_counts(database, &["events"]).await?, events_before);
    assert_eq!(
        database
            .jobs()
            .get_job(failed.spec.id)
            .await?
            .ok_or("missing job")?
            .state,
        JobState::Failed
    );
    Ok(())
}

#[tokio::test]
async fn late_member_event_conflict_rolls_back_the_whole_family_batch() -> TestResult {
    let fixture = family_fixture().await?;
    let database = &fixture.database;
    let prepared = &fixture.prepared;

    // A pre-existing, append-only event reuses the second member's event id, so the
    // conflict surfaces only after the first member has already been written.
    let conflict = prepared.submissions[1].job_event.id;
    assert_ne!(prepared.submissions[0].job_event.id, conflict);
    database
        .events()
        .append(
            prepared.family.project_id,
            None,
            None,
            &Event::new(
                conflict,
                EventKind::JobSubmitted,
                EventPayload::new(EventKind::JobSubmitted, 1, json!({"source": "preexisting"}))?,
            )?,
        )
        .await?;

    let error = database
        .families()
        .submit(prepared)
        .await
        .err()
        .ok_or_else(|| missing("duplicate family event id was accepted"))?;
    let message = error.to_string();
    assert!(message.contains("append transition event"), "{message}");
    assert!(
        message.contains("UNIQUE constraint failed: events.id"),
        "{message}"
    );

    assert_eq!(
        row_counts(database, &["families", "generations", "jobs", "attempts"]).await?,
        vec![0, 0, 0, 0]
    );
    let event_ids: Vec<String> = sqlx::query_scalar("SELECT id FROM events ORDER BY sequence")
        .fetch_all(database.pool())
        .await?;
    assert_eq!(event_ids, vec![conflict.to_string()]);
    let linked: i64 = sqlx::query_scalar("SELECT count(*) FROM events WHERE job_id IS NOT NULL")
        .fetch_one(database.pool())
        .await?;
    assert_eq!(linked, 0);
    Ok(())
}

#[tokio::test]
async fn tampered_mixed_revision_and_protocol_members_are_rejected_before_writes() -> TestResult {
    let fixture = family_fixture().await?;
    let database = &fixture.database;
    let prepared = &fixture.prepared;

    let mut member_revision = prepared.clone();
    member_revision.submissions[1]
        .job
        .family
        .as_mut()
        .ok_or_else(|| missing("missing membership"))?
        .generation
        .source_revision = "tampered-revision".into();

    let mut member_protocol = prepared.clone();
    member_protocol.submissions[1]
        .job
        .family
        .as_mut()
        .ok_or_else(|| missing("missing membership"))?
        .generation
        .protocol_digest = "sha256:tampered-protocol".into();

    let mut generation_protocol = prepared.clone();
    generation_protocol.generation.identity.protocol_digest = "sha256:tampered-protocol".into();

    for tampered in [&member_revision, &member_protocol, &generation_protocol] {
        let error = database
            .families()
            .submit(tampered)
            .await
            .err()
            .ok_or_else(|| missing("tampered family generation was accepted"))?;
        assert!(
            matches!(
                error,
                PersistenceError::Submission(SubmissionError::FamilyFile { .. })
            ),
            "{error}"
        );
    }

    assert_eq!(
        row_counts(
            database,
            &["families", "generations", "jobs", "attempts", "events"]
        )
        .await?,
        vec![0, 0, 0, 0, 0]
    );
    Ok(())
}
