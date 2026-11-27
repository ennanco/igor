use std::{collections::BTreeMap, path::PathBuf, sync::Arc, time::Duration};

use igor_core::{
    ActionId, AgentError, AgentFuture, AgentModel, AgentSession, AgentSessionRecorder, Claim,
    Database, Project, ReportConfig, ReportContext, ReportGenerator, ReportId, RuntimePaths,
    capture_agent_report, load_agent_cleanup_config, load_report_prompt,
    persistence::StoredAgentReportOutput, stage_agent_report_context, validate_agent_markdown,
};

const TIMEOUT: Duration = Duration::from_secs(300);
const LEASE: Duration = Duration::from_secs(30);

pub(crate) enum GenerationError {
    Unavailable,
    OutputRecoveryPending,
    Failed,
}

struct NoSessions;
impl AgentSessionRecorder for NoSessions {
    fn record<'a>(&'a self, _: &'a AgentSession) -> AgentFuture<'a, ()> {
        Box::pin(async { Err(AgentError::InvalidSession) })
    }
}

enum Adapter {
    Pi(Box<crate::PiPrintAdapter>),
    OpenCode(Arc<crate::OpenCodeApiAdapter>),
}

fn operator_adapter(
    paths: &RuntimePaths,
    generator: ReportGenerator,
) -> Result<(Adapter, Option<AgentModel>), GenerationError> {
    let unavailable = |_| GenerationError::Unavailable;
    let model = match std::env::var("IGOR_REPORT_MODEL") {
        Ok(selector) => {
            let (provider, model) = selector
                .split_once('/')
                .ok_or(GenerationError::Unavailable)?;
            if provider.len() > 256 || model.len() > 256 {
                return Err(GenerationError::Unavailable);
            }
            Some(AgentModel::new(provider.into(), model.into()).map_err(unavailable)?)
        }
        Err(std::env::VarError::NotPresent) => None,
        Err(_) => return Err(GenerationError::Unavailable),
    };
    let adapter = match generator {
        ReportGenerator::Pi => {
            let program =
                std::env::var_os("IGOR_REPORT_PI_PROGRAM").ok_or(GenerationError::Unavailable)?;
            let mut credentials = BTreeMap::new();
            if let Some(names) = std::env::var_os("IGOR_REPORT_PI_CREDENTIALS") {
                let names = names.to_str().ok_or(GenerationError::Unavailable)?;
                for name in names.split(',').map(str::trim) {
                    if !crate::pi::credential_name(name) {
                        return Err(GenerationError::Unavailable);
                    }
                    credentials.insert(
                        name.to_owned(),
                        std::env::var(name).map_err(|_| GenerationError::Unavailable)?,
                    );
                }
            }
            Adapter::Pi(Box::new(
                crate::PiPrintAdapter::new(
                    PathBuf::from(program),
                    crate::PiPrintConfig {
                        timeout: Some(TIMEOUT),
                        credentials,
                        ..Default::default()
                    },
                )
                .map_err(unavailable)?,
            ))
        }
        ReportGenerator::Opencode => {
            let endpoint = std::env::var("IGOR_REPORT_OPENCODE_ENDPOINT")
                .map_err(|_| GenerationError::Unavailable)?;
            let directory = std::env::var_os("IGOR_REPORT_OPENCODE_DIRECTORY")
                .ok_or(GenerationError::Unavailable)?;
            let peers = load_agent_cleanup_config(&paths.config_file)
                .map_err(|_| GenerationError::Unavailable)?;
            let peer = peers
                .opencode
                .into_iter()
                .find(|peer| peer.endpoint == endpoint)
                .ok_or(GenerationError::Unavailable)?;
            Adapter::OpenCode(Arc::new(
                crate::OpenCodeApiAdapter::new(crate::OpenCodeApiConfig {
                    server_url: peer.endpoint,
                    report_directory: PathBuf::from(directory),
                    username: peer.username,
                    password: peer.password.map(|secret| secret.expose().to_owned()),
                    generation_timeout: Some(TIMEOUT),
                    ..Default::default()
                })
                .map_err(unavailable)?,
            ))
        }
        ReportGenerator::Deterministic => return Err(GenerationError::Unavailable),
    };
    Ok((adapter, model))
}

pub(crate) async fn generate(
    database: Database,
    claim: Claim<ActionId>,
    paths: RuntimePaths,
    project: Project,
    context: ReportContext,
    config: ReportConfig,
    run: ReportId,
) -> Result<StoredAgentReportOutput, GenerationError> {
    let action = claim.record_id;
    let (adapter, _bundle, request) = tokio::task::spawn_blocking(move || {
        let (adapter, model) = operator_adapter(&paths, config.generator)?;
        let prompt = load_report_prompt(&project, &config).map_err(|_| GenerationError::Failed)?;
        let bundle =
            stage_agent_report_context(&paths.state_dir, action, run, &context, &prompt, None)
                .map_err(|_| GenerationError::Failed)?;
        let request = bundle
            .agent_request(&prompt, model)
            .map_err(|_| GenerationError::Failed)?;
        Ok((adapter, bundle, request))
    })
    .await
    .map_err(|_| GenerationError::Failed)??;
    match adapter {
        Adapter::Pi(adapter) => {
            let output = capture_agent_report(adapter.as_ref(), &request, &NoSessions)
                .await
                .map_err(|_| GenerationError::Failed)?;
            let output = validate_agent_markdown(output).map_err(|_| GenerationError::Failed)?;
            database
                .actions()
                .journal_agent_report(&claim, &output)
                .await
                .map_err(|_| GenerationError::Failed)?;
        }
        Adapter::OpenCode(adapter) => {
            let mut work = adapter
                .start_persisted_report(database.clone(), claim, Arc::new(request), LEASE)
                .await
                .map_err(|_| GenerationError::Failed)?;
            let result = work.wait().await.map_err(|_| GenerationError::Failed)?;
            if result.generation.is_err() {
                let session = database
                    .agent_sessions()
                    .for_report(run)
                    .await
                    .map_err(|_| GenerationError::OutputRecoveryPending)?;
                return Err(
                    if session.is_some_and(|row| row.phase == "observed" && row.output_read_started)
                    {
                        GenerationError::OutputRecoveryPending
                    } else {
                        GenerationError::Failed
                    },
                );
            }
        }
    }
    database
        .actions()
        .agent_report_output(run)
        .await
        .map_err(|_| GenerationError::Failed)?
        .ok_or(GenerationError::Failed)
}
