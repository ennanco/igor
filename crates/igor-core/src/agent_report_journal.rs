use super::*;
use crate::{
    AgentBackend, AgentModel, AgentReportBinding, AgentSessionModel, ReportId, ValidatedAgentReport,
};

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentReportEvidence {
    pub schema_version: u32,
    pub backend: AgentBackend,
    pub action_id: ActionId,
    pub report_run_id: ReportId,
    pub binding: AgentReportBinding,
    pub input_sha256: String,
    pub output_sha256: String,
    pub output_size_bytes: u64,
    pub requested_model: Option<AgentSessionModel>,
    pub observed_model: Option<AgentSessionModel>,
    pub agent_version: Option<String>,
}

/// Read-back of journaled bytes, not a publication authorization.
pub struct StoredAgentReportOutput {
    pub(super) evidence: AgentReportEvidence,
    pub(super) markdown: String,
    pub(super) recorded_at: String,
}

impl StoredAgentReportOutput {
    pub fn evidence(&self) -> &AgentReportEvidence {
        &self.evidence
    }
    pub fn markdown(&self) -> &str {
        &self.markdown
    }
    pub fn recorded_at(&self) -> &str {
        &self.recorded_at
    }
}

pub(super) fn model(model: Option<&AgentModel>) -> Option<AgentSessionModel> {
    model.map(|m| AgentSessionModel {
        provider: m.provider().into(),
        model: m.model().into(),
    })
}

fn conflict() -> PersistenceError {
    PersistenceError::Conflict {
        entity: "agent report journal",
    }
}

impl ActionRepository<'_> {
    /// Journal a validated Pi or private CLI result under its live report claim.
    /// Managed API sessions must use the independently fenced session method.
    pub async fn journal_agent_report(
        &self,
        claim: &Claim<ActionId>,
        output: &ValidatedAgentReport,
    ) -> PersistenceResult<()> {
        let capture = output.capture();
        if capture.action_id() != claim.record_id {
            return Err(conflict());
        }
        let binding = capture.report_binding();
        let mut tx = self
            .database
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|e| db("journal agent report writer", e))?;
        let source: Option<String> = sqlx::query_scalar("SELECT r.context_json FROM report_runs r JOIN actions a ON a.id=r.action_id JOIN projects p ON p.id=r.project_id WHERE r.id=? AND r.action_id=? AND r.project_id=? AND r.family_id=? AND r.generation_id=? AND r.context_hash=? AND r.state='generating' AND r.lease_id=? AND r.lease_owner=? AND a.kind='generate_report' AND a.state='running' AND a.claim_id=r.lease_id AND a.claim_owner=r.lease_owner AND a.claim_expires_at>strftime('%Y-%m-%dT%H:%M:%fZ','now') AND p.registered=1 AND p.is_alias=0 AND EXISTS (SELECT 1 FROM successful_current_generations g WHERE g.id=r.generation_id) AND NOT EXISTS(SELECT 1 FROM agent_sessions s WHERE s.report_run_id=r.id AND s.scope_json IS NOT NULL)")
            .bind(capture.report_run_id().to_string()).bind(claim.record_id.to_string()).bind(binding.project_id.to_string()).bind(binding.family_id.to_string()).bind(binding.generation_id.to_string()).bind(&binding.source_context_sha256).bind(claim.lease_id.to_string()).bind(&claim.owner)
            .fetch_optional(&mut *tx).await.map_err(|e|db("check agent report owner", e))?;
        if !source.is_some_and(|value| digest(value.as_bytes()) == binding.source_context_sha256) {
            return Err(conflict());
        }
        seal(&mut tx, capture.report_run_id(), Some(output)).await?;
        tx.commit()
            .await
            .map_err(|e| db("commit agent report output", e))
    }

    pub async fn agent_report_output(
        &self,
        run: ReportId,
    ) -> PersistenceResult<Option<StoredAgentReportOutput>> {
        let row = sqlx::query("SELECT o.evidence_json,o.markdown,o.recorded_at,r.action_id,r.project_id,r.family_id,r.generation_id,r.context_hash FROM agent_report_outputs o JOIN agent_report_outcomes t ON t.report_run_id=o.report_run_id AND t.outcome='captured' JOIN report_runs r ON r.id=o.report_run_id WHERE o.report_run_id=?")
            .bind(run.to_string()).fetch_optional(&self.database.pool).await.map_err(|e|db("read agent report output",e))?;
        let Some(row) = row else {
            return Ok(None);
        };
        let evidence: AgentReportEvidence =
            from_json(row.get("evidence_json"), "agent report evidence")?;
        let bytes: Vec<u8> = row.get("markdown");
        if evidence.schema_version != 1
            || evidence.report_run_id != run
            || evidence.output_size_bytes != bytes.len() as u64
            || evidence.output_sha256 != digest(&bytes)
            || row.get::<Option<&str>, _>("action_id") != Some(&evidence.action_id.to_string())
            || row.get::<Option<&str>, _>("project_id")
                != Some(&evidence.binding.project_id.to_string())
            || row.get::<Option<&str>, _>("family_id")
                != Some(&evidence.binding.family_id.to_string())
            || row.get::<&str, _>("generation_id") != evidence.binding.generation_id.to_string()
            || row.get::<&str, _>("context_hash") != evidence.binding.source_context_sha256
        {
            return Err(conflict());
        }
        Ok(Some(StoredAgentReportOutput {
            evidence,
            markdown: String::from_utf8(bytes).map_err(|_| conflict())?,
            recorded_at: row.get("recorded_at"),
        }))
    }
}

pub(super) async fn seal(
    tx: &mut Transaction<'_, Sqlite>,
    run: ReportId,
    output: Option<&ValidatedAgentReport>,
) -> PersistenceResult<()> {
    let run = run.to_string();
    let evidence = output.map(|output| {
        let capture = output.capture();
        AgentReportEvidence {
            schema_version: 1,
            backend: capture.backend(),
            action_id: capture.action_id(),
            report_run_id: capture.report_run_id(),
            binding: capture.report_binding().clone(),
            input_sha256: capture.input_sha256().into(),
            output_sha256: capture.sha256().into(),
            output_size_bytes: capture.size_bytes(),
            requested_model: model(capture.requested_model()),
            observed_model: model(capture.observed_model()),
            agent_version: capture.agent_version().map(str::to_owned),
        }
    });
    if evidence.as_ref().is_some_and(|e| {
        let invalid = |s: &str| s.is_empty() || s.len() > 256 || s.chars().any(char::is_control);
        [&e.requested_model, &e.observed_model]
            .into_iter()
            .flatten()
            .any(|m| invalid(&m.provider) || invalid(&m.model))
            || e.agent_version.as_deref().is_some_and(invalid)
    }) {
        return Err(conflict());
    }
    let encoded = evidence
        .as_ref()
        .map(|e| json(e, "agent report evidence"))
        .transpose()?;
    let outcome = if output.is_some() {
        "captured"
    } else {
        "failed"
    };
    let existing: Option<String> =
        sqlx::query_scalar("SELECT outcome FROM agent_report_outcomes WHERE report_run_id=?")
            .bind(&run)
            .fetch_optional(&mut **tx)
            .await
            .map_err(|e| db("check agent report outcome", e))?;
    if let Some(existing) = existing {
        if existing != outcome {
            return Err(conflict());
        }
        if let (Some(output), Some(encoded)) = (output, &encoded) {
            let identical: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM agent_report_outputs WHERE report_run_id=? AND evidence_json=? AND markdown=?)").bind(&run).bind(encoded).bind(output.capture().markdown().as_bytes()).fetch_one(&mut **tx).await.map_err(|e|db("verify agent report replay",e))?;
            if !identical {
                return Err(conflict());
            }
        }
        return Ok(());
    }
    if let (Some(output), Some(encoded)) = (output, encoded) {
        sqlx::query(
            "INSERT INTO agent_report_outputs(report_run_id,evidence_json,markdown) VALUES(?,?,?)",
        )
        .bind(&run)
        .bind(encoded)
        .bind(output.capture().markdown().as_bytes())
        .execute(&mut **tx)
        .await
        .map_err(|e| db("record agent report bytes", e))?;
    }
    sqlx::query("INSERT INTO agent_report_outcomes(report_run_id,outcome) VALUES(?,?)")
        .bind(&run)
        .bind(outcome)
        .execute(&mut **tx)
        .await
        .map_err(|e| db("record agent report outcome", e))?;
    Ok(())
}

fn digest(bytes: &[u8]) -> String {
    format!("sha256:{:x}", Sha256::digest(bytes))
}
