use std::collections::BTreeMap;

use serde::Serialize;
use serde_json::{Number, Value};

use crate::{
    ActionState, AgentContextError, ArtifactLifecycleState, ArtifactPublicationState, ArtifactRole,
    AttemptId, AttemptState, ContentRole, FamilyId, GenerationId, GenerationStatus, JobId,
    JobState, ProjectId, RecoveryId, RecoveryState, ReportContext, ReportGeneration, Seed,
    SourceIdentity, TransitionState,
};

pub const AGENT_PROJECTION_VERSION: u32 = 1;
const MAX_LABEL_BYTES: usize = 256;
type Result<T> = std::result::Result<T, AgentContextError>;

// Deliberately separate DTOs: no raw ReportContext, Value, path, repository URL,
// command, error body, artifact metadata or repair payload can serialize here.
#[derive(Serialize)]
pub(crate) struct Projection<'a> {
    pub schema_version: u32,
    pub family: Family,
    pub generation: Generation<'a>,
    pub required_seeds: &'a [Seed],
    pub members: Vec<Member<'a>>,
    pub history: Vec<Generation<'a>>,
    pub repairs: Vec<Repair>,
    pub tools: Tools<'a>,
    pub ready: bool,
    pub primary_metrics: Option<Vec<PrimarySeries<'a>>>,
}

#[derive(Serialize)]
pub(crate) struct PrimarySeries<'a> {
    name: &'a str,
    values: Vec<PrimaryValue>,
}
#[derive(Serialize)]
struct PrimaryValue {
    seed: Seed,
    attempt_id: AttemptId,
    value: f64,
}

#[derive(Serialize)]
pub(crate) struct Family {
    id: FamilyId,
    project_id: ProjectId,
}
#[derive(Serialize)]
pub(crate) struct Generation<'a> {
    identity: GenerationIdentity<'a>,
    status: GenerationStatus,
    counts: BTreeMap<&'static str, u64>,
}
#[derive(Serialize)]
struct GenerationIdentity<'a> {
    id: GenerationId,
    number: u32,
    source_revision: Option<&'a str>,
    protocol_digest: Option<&'a str>,
}
#[derive(Serialize)]
pub(crate) struct Member<'a> {
    pub job_id: JobId,
    pub seed: Seed,
    state: JobState,
    pub attempts: Vec<Attempt<'a>>,
}
#[derive(Serialize)]
pub(crate) struct Attempt<'a> {
    pub attempt_id: AttemptId,
    sequence: u32,
    state: AttemptState,
    source: Source<'a>,
    configuration: Configuration<'a>,
    metric_schema_version: u32,
    extractor_sha256: Option<&'a str>,
    metrics: Metrics<'a>,
    pub artifacts: Vec<Artifact<'a>>,
}
#[derive(Serialize)]
struct Source<'a> {
    kind: &'static str,
    revision: Option<&'a str>,
    digest: Option<&'a str>,
    dirty: Option<bool>,
}
#[derive(Serialize)]
struct Configuration<'a> {
    project_digest: Option<&'a str>,
    job_digest: Option<&'a str>,
    contents: Vec<Content<'a>>,
}
#[derive(Serialize)]
struct Content<'a> {
    role: ContentRole,
    sha256: Option<&'a str>,
    size_bytes: u64,
}
#[derive(Serialize)]
struct Metrics<'a> {
    action_state: Option<ActionState>,
    document: Option<MetricDocument<'a>>,
    selection: Option<Selection<'a>>,
    metrics: &'a [(String, f64)],
}
#[derive(Serialize)]
struct MetricDocument<'a> {
    schema_version: u32,
    status: Option<&'static str>,
    metrics: BTreeMap<&'a str, &'a Number>,
    classes: BTreeMap<&'a str, BTreeMap<&'a str, &'a Number>>,
}
#[derive(Serialize)]
struct Selection<'a> {
    split: &'a str,
    metric: &'a str,
    value: &'a Number,
    epoch: Option<u64>,
    trained_epochs: Option<u64>,
}
#[derive(Serialize)]
pub(crate) struct Artifact<'a> {
    id: uuid::Uuid,
    attempt_id: AttemptId,
    role: &'static str,
    sha256: Option<&'a str>,
    size_bytes: Option<u64>,
    state: ArtifactPublicationState,
    lifecycle: ArtifactLifecycleState,
    diagnosis_required: bool,
}
#[derive(Serialize)]
pub(crate) struct Repair {
    recovery_id: RecoveryId,
    generation_id: GenerationId,
    attempt_id: AttemptId,
    state: Option<RecoveryState>,
    diagnosis_recorded: bool,
    patch_recorded: bool,
    validation_recorded: bool,
    decision_recorded: bool,
}
#[derive(Serialize)]
pub(crate) struct Tools<'a> {
    igor_context_builder: Option<&'a str>,
}

pub(crate) fn project(context: &ReportContext) -> Result<Projection<'_>> {
    for series in context.primary_metrics.iter().flatten() {
        label(&series.name, "primary metric name")?;
    }
    let members = context
        .members
        .iter()
        .map(|member| {
            let attempts = member
                .attempts
                .iter()
                .map(|attempt| {
                    for (name, _) in &attempt.metrics.metrics {
                        label(name, "metric name")?;
                    }
                    let source = match &attempt.source {
                        SourceIdentity::Git(git) => Source {
                            kind: "git",
                            revision: git_oid(&git.revision),
                            digest: git.dirty_digest.as_deref().and_then(sha256),
                            dirty: Some(git.dirty),
                        },
                        SourceIdentity::GitRevision(revision) => Source {
                            kind: "git_revision",
                            revision: git_oid(revision),
                            digest: None,
                            dirty: None,
                        },
                        SourceIdentity::SnapshotDigest(digest) => Source {
                            kind: "snapshot_digest",
                            revision: None,
                            digest: sha256(digest),
                            dirty: None,
                        },
                    };
                    let configuration = Configuration {
                        project_digest: sha256(&attempt.configuration.project_digest),
                        job_digest: sha256(&attempt.configuration.job_digest),
                        contents: attempt
                            .configuration
                            .contents
                            .iter()
                            .map(|content| Content {
                                role: content.role,
                                sha256: sha256(&content.sha256),
                                size_bytes: content.size_bytes,
                            })
                            .collect(),
                    };
                    let metrics = Metrics {
                        action_state: attempt.metrics.action_state.as_ref().and_then(|state| {
                            ActionState::ALL
                                .iter()
                                .copied()
                                .find(|known| known.as_str() == state)
                        }),
                        document: attempt
                            .metrics
                            .document
                            .as_ref()
                            .map(metric_document)
                            .transpose()?
                            .flatten(),
                        selection: attempt
                            .metrics
                            .selection
                            .as_ref()
                            .or_else(|| {
                                attempt
                                    .metrics
                                    .document
                                    .as_ref()
                                    .and_then(|value| value.get("selection"))
                            })
                            .map(selection)
                            .transpose()?
                            .flatten(),
                        metrics: &attempt.metrics.metrics,
                    };
                    Ok(Attempt {
                        attempt_id: attempt.attempt_id,
                        sequence: attempt.sequence,
                        state: attempt.state,
                        source,
                        configuration,
                        metric_schema_version: attempt.metric_schema_version,
                        extractor_sha256: attempt
                            .extractor
                            .as_ref()
                            .and_then(|extractor| sha256(&extractor.command_sha256)),
                        metrics,
                        artifacts: attempt
                            .artifacts
                            .iter()
                            .map(|artifact| Artifact {
                                id: artifact.id,
                                attempt_id: artifact.attempt_id,
                                role: artifact_role(&artifact.role),
                                sha256: artifact.sha256.as_deref().and_then(sha256),
                                size_bytes: artifact.size_bytes,
                                state: artifact.state,
                                lifecycle: artifact.lifecycle,
                                diagnosis_required: artifact.diagnosis_required,
                            })
                            .collect(),
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(Member {
                job_id: member.job_id,
                seed: member.seed,
                state: member.state,
                attempts,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Projection {
        schema_version: AGENT_PROJECTION_VERSION,
        family: Family {
            id: context.family.id,
            project_id: context.family.project_id,
        },
        generation: generation(&context.generation),
        required_seeds: &context.required_seeds,
        members,
        history: context.history.iter().map(generation).collect(),
        repairs: context
            .repairs
            .iter()
            .map(|repair| Repair {
                recovery_id: repair.recovery_id,
                generation_id: repair.generation_id,
                attempt_id: repair.attempt_id,
                state: RecoveryState::ALL
                    .iter()
                    .copied()
                    .find(|state| state.as_str() == repair.state),
                diagnosis_recorded: repair.diagnosis.is_some(),
                patch_recorded: repair.patch.is_some(),
                validation_recorded: repair.validation.is_some(),
                decision_recorded: repair.decision.is_some(),
            })
            .collect(),
        tools: Tools {
            igor_context_builder: version(&context.tools.igor_context_builder),
        },
        ready: context.ready,
        primary_metrics: if context.ready
            && context.generation.status == GenerationStatus::Comparable
        {
            context.primary_metrics.as_ref().map(|series| {
                series
                    .iter()
                    .map(|series| PrimarySeries {
                        name: &series.name,
                        values: series
                            .values
                            .iter()
                            .map(|value| PrimaryValue {
                                seed: value.seed,
                                attempt_id: value.attempt_id,
                                value: value.value,
                            })
                            .collect(),
                    })
                    .collect()
            })
        } else {
            None
        },
    })
}

fn generation(value: &ReportGeneration) -> Generation<'_> {
    Generation {
        identity: GenerationIdentity {
            id: value.identity.id,
            number: value.identity.number,
            source_revision: git_oid(&value.identity.source_revision)
                .or_else(|| sha256(&value.identity.source_revision)),
            protocol_digest: sha256(&value.identity.protocol_digest),
        },
        status: value.status,
        counts: JobState::ALL
            .iter()
            .filter_map(|state| {
                value
                    .counts
                    .get(state.as_str())
                    .map(|count| (state.as_str(), *count))
            })
            .collect(),
    }
}

fn metric_document(value: &Value) -> Result<Option<MetricDocument<'_>>> {
    if value.get("schema_version").and_then(Value::as_u64) != Some(1) {
        return Ok(None);
    }
    let mut classes = BTreeMap::new();
    if let Some(values) = value.get("classes").and_then(Value::as_object) {
        for (name, values) in values {
            if values.is_object() {
                label(name, "class name")?;
                classes.insert(name.as_str(), number_map(Some(values))?);
            }
        }
    }
    Ok(Some(MetricDocument {
        schema_version: 1,
        status: match value.get("status").and_then(Value::as_str) {
            Some("success") => Some("success"),
            Some("partial") => Some("partial"),
            Some("failed") => Some("failed"),
            _ => None,
        },
        metrics: number_map(value.get("metrics"))?,
        classes,
    }))
}

fn number_map(value: Option<&Value>) -> Result<BTreeMap<&str, &Number>> {
    let mut result = BTreeMap::new();
    if let Some(values) = value.and_then(Value::as_object) {
        for (name, value) in values {
            if let Value::Number(number) = value {
                label(name, "metric name")?;
                result.insert(name.as_str(), number);
            }
        }
    }
    Ok(result)
}

fn selection(value: &Value) -> Result<Option<Selection<'_>>> {
    let (Some(split), Some(metric), Some(Value::Number(number))) = (
        value.get("split").and_then(Value::as_str),
        value.get("metric").and_then(Value::as_str),
        value.get("value"),
    ) else {
        return Ok(None);
    };
    label(split, "selection split")?;
    label(metric, "selection metric")?;
    let epoch = |key| {
        value
            .get(key)
            .and_then(Value::as_u64)
            .filter(|value| *value <= i64::MAX as u64)
    };
    Ok(Some(Selection {
        split,
        metric,
        value: number,
        epoch: epoch("epoch"),
        trained_epochs: epoch("trained_epochs"),
    }))
}

fn artifact_role(role: &ArtifactRole) -> &'static str {
    match role {
        ArtifactRole::Metrics => "metrics",
        ArtifactRole::Model => "model",
        ArtifactRole::Checkpoint => "checkpoint",
        ArtifactRole::Figure => "figure",
        ArtifactRole::Log => "log",
        ArtifactRole::CrashDump => "crash_dump",
        ArtifactRole::Report => "report",
        ArtifactRole::Other(_) => "other",
    }
}

fn git_oid(value: &str) -> Option<&str> {
    (matches!(value.len(), 40 | 64) && value.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .then_some(value)
}
fn sha256(value: &str) -> Option<&str> {
    value
        .strip_prefix("sha256:")
        .filter(|hash| hash.len() == 64 && hash.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .map(|_| value)
}
fn version(value: &str) -> Option<&str> {
    let core = value.split(['-', '+']).next().unwrap_or("");
    (core.split('.').count() == 3
        && core
            .split('.')
            .all(|part| !part.is_empty() && part.bytes().all(|c| c.is_ascii_digit()))
        && value.len() <= 64
        && value.as_bytes().first().is_some_and(u8::is_ascii_digit)
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b".+-".contains(&byte))
        && !sensitive_name(value)
        && check_text(value, "tool version").is_ok())
    .then_some(value)
}

fn label(value: &str, field: &'static str) -> Result<()> {
    if value.trim().is_empty() || value.len() > MAX_LABEL_BYTES {
        return Err(AgentContextError::InvalidInput {
            reason: "invalid or oversized scientific label",
        });
    }
    if sensitive_name(value) || value.chars().any(char::is_control) {
        return Err(rejected(field));
    }
    check_text(value, field)
}

fn sensitive_name(value: &str) -> bool {
    let name: String = value
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .map(|c| c.to_ascii_lowercase())
        .collect();
    [
        "password",
        "passwd",
        "passphrase",
        "apikey",
        "privatekey",
        "secretkey",
        "accesskey",
        "signingkey",
        "credential",
        "authorization",
        "clientsecret",
        "accesstoken",
        "refreshtoken",
    ]
    .iter()
    .any(|part| name.contains(part))
        || matches!(
            name.as_str(),
            "token" | "secret" | "auth" | "cookie" | "sessionid" | "databaseurl"
        )
        || name.ends_with("token")
        || name.ends_with("cookie")
        || name.ends_with("secret")
        || ["_KEY", "_PAT", "_DSN", "_AUTH"]
            .iter()
            .any(|suffix| value.to_ascii_uppercase().ends_with(suffix))
}

fn credential_path(word: &str) -> bool {
    word.split(['/', '\\']).any(|name| {
        let name = name.to_ascii_lowercase();
        name == ".env"
            || name == ".envrc"
            || name.starts_with(".env.")
            || matches!(
                name.as_str(),
                ".git"
                    | ".ssh"
                    | ".aws"
                    | ".gnupg"
                    | ".docker"
                    | ".kube"
                    | ".azure"
                    | ".config"
                    | ".git-credentials"
                    | ".opencode"
                    | ".pi"
                    | ".netrc"
                    | ".npmrc"
                    | ".pypirc"
                    | "auth.json"
                    | "secrets"
                    | "secrets.toml"
                    | "secrets.json"
                    | "credentials"
                    | "credentials.json"
                    | "credentials.toml"
            )
            || name.starts_with("id_rsa")
            || name.starts_with("id_ed25519")
    })
}

/// Conservative, recognizable-pattern rejection for deliberately supplied text.
/// Not a proof against arbitrary, encoded or semantically private content.
pub(crate) fn check_text(text: &str, field: &'static str) -> Result<()> {
    if text
        .chars()
        .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
    {
        return Err(rejected(field));
    }
    let lower = text.to_ascii_lowercase();
    if (lower.contains("-----begin ") && lower.contains("private key")) || lower.contains("bearer ")
    {
        return Err(rejected(field));
    }
    for (position, character) in text.char_indices() {
        if matches!(character, '=' | ':') {
            let before = text[..position]
                .trim_end_matches(|c: char| c.is_whitespace() || matches!(c, '"' | '\''));
            let name = before
                .rsplit(|c: char| !c.is_ascii_alphanumeric() && !matches!(c, '_' | '-' | '.'))
                .next()
                .unwrap_or("");
            if sensitive_name(name) {
                return Err(rejected(field));
            }
        }
    }
    for word in text.split(|c: char| {
        c.is_whitespace()
            || matches!(
                c,
                '"' | '\'' | '`' | '(' | ')' | '[' | ']' | '{' | '}' | '<' | '>' | ',' | ';' | '='
            )
    }) {
        let unc_path = word.starts_with("\\\\");
        let word = word.trim_start_matches('\\');
        let normalized = word.to_ascii_lowercase();
        if unc_path
            || credential_path(word)
            || (word.starts_with('/') && word.len() > 1)
            || word.starts_with("~/")
            || word.starts_with("../")
            || (word.as_bytes().get(1) == Some(&b':')
                && word
                    .as_bytes()
                    .get(2)
                    .is_some_and(|c| matches!(c, b'/' | b'\\')))
        {
            return Err(rejected(field));
        }
        if let Some((scheme, rest)) = normalized.split_once("://") {
            let authority = rest.split('/').next().unwrap_or("");
            if scheme == "file" || authority.contains('@') || rest.contains(['?', '#']) {
                return Err(rejected(field));
            }
        }
        for prefix in [
            "sk-",
            "ghp_",
            "gho_",
            "ghu_",
            "ghs_",
            "ghr_",
            "github_pat_",
            "glpat-",
            "nvapi-",
            "aiza",
            "xoxb-",
            "xoxp-",
        ] {
            if normalized.match_indices(prefix).any(|(start, _)| {
                (start == 0 || !normalized.as_bytes()[start - 1].is_ascii_alphanumeric())
                    && normalized[start + prefix.len()..]
                        .bytes()
                        .take_while(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
                        .count()
                        >= 16
            }) {
                return Err(rejected(field));
            }
        }
        if (word.starts_with("AKIA") || word.starts_with("ASIA"))
            && word
                .bytes()
                .take_while(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
                .count()
                >= 20
        {
            return Err(rejected(field));
        }
        if word.starts_with("eyJ") && word.split('.').filter(|part| part.len() >= 4).count() >= 3 {
            return Err(rejected(field));
        }
        if let Some((id, token)) = word.split_once(':')
            && (5..=16).contains(&id.len())
            && id.bytes().all(|c| c.is_ascii_digit())
            && token
                .bytes()
                .take_while(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
                .count()
                >= 24
        {
            return Err(rejected(field));
        }
    }
    Ok(())
}

pub(crate) fn check_prompt_path(path: &std::path::Path) -> Result<()> {
    let text = path.to_str().ok_or_else(|| rejected("prompt path"))?;
    if text.chars().any(char::is_control)
        || credential_path(text)
        || path
            .components()
            .any(|part| sensitive_name(&part.as_os_str().to_string_lossy()))
    {
        return Err(rejected("prompt path"));
    }
    check_text(text, "prompt path")
}

fn rejected(field: &'static str) -> AgentContextError {
    AgentContextError::SensitiveContent { field }
}
