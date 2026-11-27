use std::time::Duration;

use igor_core::{
    AgentCleanupConfig, AgentError, AgentSessionDisposition, AgentSessionId, AgentSessionLease,
    AgentSessionReceipt, Database, ProjectId, RuntimePaths, load_agent_cleanup_config,
};
use tokio::{sync::watch, time};

use crate::{OpenCodeApiAdapter, OpenCodeApiConfig};

const LEASE: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_secs(1);

/// Recovers at most one expired durable intent. Endpoint authority and credentials
/// come from private user configuration; the journal only supplies session scope.
/// Returns false when no authorized work is ready. Never resumes generation.
pub async fn recover_agent_session(
    database: &Database,
    config: &AgentCleanupConfig,
    owner: &str,
) -> Result<bool, AgentError> {
    let mut config = config.clone();
    config.normalize().map_err(|_| AgentError::InvalidRequest {
        field: "agent cleanup configuration",
    })?;
    let endpoints = config
        .opencode
        .iter()
        .map(|peer| peer.endpoint.clone())
        .collect::<Vec<_>>();
    let Some(lease) = database
        .agent_sessions()
        .claim_cleanup_for_endpoints(owner, LEASE, &endpoints)
        .await
        .map_err(|_| AgentError::SessionRecording)?
    else {
        return Ok(false);
    };
    clean(database, &config, lease).await?;
    Ok(true)
}

pub(crate) async fn clean_by_id(
    database: &Database,
    paths: &RuntimePaths,
    id: AgentSessionId,
    project_id: Option<ProjectId>,
) -> Result<crate::AgentCleanupStatus, &'static str> {
    use crate::AgentCleanupStatus;
    let stored = database
        .agent_sessions()
        .get(id)
        .await
        .map_err(|_| "cannot read managed session")?;
    let Some(stored) = stored
        .filter(|row| project_id.is_none_or(|project| project == row.scope.binding.project_id))
    else {
        return Ok(AgentCleanupStatus::NotFound);
    };
    if stored.phase == "retired" {
        return Ok(AgentCleanupStatus::AlreadyRetired);
    }
    let path = paths.config_file.clone();
    let config = tokio::task::spawn_blocking(move || load_agent_cleanup_config(&path))
        .await
        .map_err(|_| "cannot load cleanup configuration")?
        .map_err(|_| "invalid cleanup configuration")?;
    let endpoints: Vec<_> = config
        .opencode
        .iter()
        .map(|peer| peer.endpoint.clone())
        .collect();
    let owner = format!("agent-operator:{}", igor_core::ActionId::new());
    let Some(lease) = database
        .agent_sessions()
        .claim_cleanup_by_id(id, project_id, &owner, LEASE, &endpoints)
        .await
        .map_err(|_| "cannot claim managed session")?
    else {
        return Ok(AgentCleanupStatus::Deferred);
    };
    Ok(AgentCleanupStatus::Attempted {
        receipt: clean(database, &config, lease)
            .await
            .map_err(|_| "cannot finish managed session cleanup")?,
    })
}

async fn clean(
    database: &Database,
    config: &AgentCleanupConfig,
    lease: AgentSessionLease,
) -> Result<AgentSessionReceipt, AgentError> {
    let stored = database
        .agent_sessions()
        .get(lease.claim.record_id)
        .await
        .map_err(|_| AgentError::SessionRecording)?
        .ok_or(AgentError::SessionRecording)?;
    let retry = Duration::from_secs(config.retry_seconds);
    if !stored.creation_started {
        return database
            .agent_sessions()
            .finish(
                &lease,
                &AgentSessionReceipt {
                    creation_confirmed: false,
                    disposition: AgentSessionDisposition::NotRequired,
                },
                retry,
            )
            .await
            .map_err(|_| AgentError::SessionRecording);
    }
    let peer = config
        .opencode
        .iter()
        .find(|peer| peer.endpoint == lease.scope.endpoint)
        .ok_or(AgentError::SessionMismatch)?;
    let api = OpenCodeApiAdapter::new(OpenCodeApiConfig {
        server_url: peer.endpoint.clone(),
        report_directory: lease.scope.directory.clone(),
        report_agent: lease.scope.agent.clone(),
        username: peer.username.clone(),
        password: peer
            .password
            .as_ref()
            .map(|value| value.expose().to_owned()),
        ..OpenCodeApiConfig::default()
    })?;
    if stored.phase == "observed" {
        let recovery = async {
            let output = api.recover_output(&lease.scope).await?;
            database
                .agent_sessions()
                .seal_recovered_output(&lease, &output)
                .await
                .map_err(|_| AgentError::SessionRecording)
        }
        .await;
        if let Err(error) = recovery {
            let error = igor_core::AgentSessionFailure::from_error(&error);
            database
                .agent_sessions()
                .defer_output_recovery(&lease, error.clone(), retry)
                .await
                .map_err(|_| AgentError::SessionRecording)?;
            return Ok(AgentSessionReceipt {
                creation_confirmed: true,
                disposition: AgentSessionDisposition::Pending { error },
            });
        }
    }
    api.cleanup_persisted_session_with_retry(database.clone(), lease, LEASE, retry)
        .await
}

pub(crate) async fn run(
    database: Database,
    paths: RuntimePaths,
    mut shutdown: watch::Receiver<bool>,
) {
    let owner = format!("agent-cleanup:{}", igor_core::ActionId::new());
    loop {
        if *shutdown.borrow() {
            return;
        }
        let path = paths.config_file.clone();
        let config = tokio::task::spawn_blocking(move || load_agent_cleanup_config(&path)).await;
        match config {
            Ok(Ok(config)) => {
                let work = recover_agent_session(&database, &config, &owner);
                tokio::select! {
                    result = work => {
                        if let Err(error) = result {
                            tracing::warn!(%error, "agent session recovery deferred");
                        }
                    },
                    _ = shutdown.changed() => return,
                }
            }
            _ => {
                tracing::warn!("cannot load private agent cleanup configuration; recovery deferred")
            }
        }
        tokio::select! { _ = time::sleep(POLL) => {}, _ = shutdown.changed() => return }
    }
}
