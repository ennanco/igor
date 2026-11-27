use super::*;
use crate::{
    AgentRequest, AgentSession, AgentSessionDisposition, AgentSessionEffect, AgentSessionFailure,
    AgentSessionId, AgentSessionReceipt, AgentSessionScope,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AgentSessionLease {
    pub claim: Claim<AgentSessionId>,
    pub scope: AgentSessionScope,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
pub struct StoredAgentSession {
    pub id: AgentSessionId,
    pub session: AgentSessionIdentity,
    pub scope: AgentSessionScope,
    pub phase: String,
    pub creation_started: bool,
    pub creation_confirmed: bool,
    pub output_journal_required: bool,
    pub output_read_started: bool,
    pub cleanup_state: String,
    pub lease_id: Option<Uuid>,
    pub lease_owner: Option<String>,
    pub lease_expires_at: Option<String>,
    pub lease_purpose: Option<String>,
    pub cleanup_attempts: u64,
    pub last_error: Option<AgentSessionFailure>,
    pub available_at: String,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
pub struct AgentSessionIdentity {
    pub action_id: ActionId,
    pub report_run_id: crate::ReportId,
    pub external_id: String,
}

pub const AGENT_SESSION_PAGE_SIZE: usize = 64;

/// Operator inventory; deliberately excludes transport identity and provenance payloads.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct AgentSessionSummary {
    pub id: AgentSessionId,
    pub project_id: ProjectId,
    pub report_run_id: crate::ReportId,
    pub phase: String,
    pub cleanup_state: String,
    pub cleanup_attempts: u64,
    pub last_error: Option<AgentSessionFailure>,
    pub output_recovery_required: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct AgentSessionPage {
    pub project_id: Option<ProjectId>,
    pub sessions: Vec<AgentSessionSummary>,
    pub next_after: Option<AgentSessionId>,
}

#[derive(Clone, Copy)]
pub struct AgentSessionRepository<'a> {
    pub(super) database: &'a Database,
}

fn conflict() -> PersistenceError {
    PersistenceError::Conflict {
        entity: "agent session intent/claim",
    }
}

impl AgentSessionRepository<'_> {
    pub async fn list_managed(
        &self,
        project_id: Option<ProjectId>,
        after: Option<AgentSessionId>,
    ) -> PersistenceResult<AgentSessionPage> {
        let rows = sqlx::query("SELECT s.id, s.project_id, s.report_run_id, s.phase, s.cleanup_state, s.cleanup_attempts, s.last_error_json, (s.output_read_started=1 AND NOT EXISTS (SELECT 1 FROM agent_report_outcomes o WHERE o.report_run_id=s.report_run_id)) AS output_recovery_required FROM agent_sessions s WHERE s.scope_json IS NOT NULL AND s.project_id=COALESCE(?,s.project_id) AND s.id>COALESCE(?,'') ORDER BY s.id LIMIT ?")
            .bind(project_id.map(|id|id.to_string())).bind(after.map(|id|id.to_string())).bind(AGENT_SESSION_PAGE_SIZE as i64 + 1)
            .fetch_all(&self.database.pool).await.map_err(|e|db("list managed agent sessions",e))?;
        let more = rows.len() > AGENT_SESSION_PAGE_SIZE;
        let sessions = rows
            .into_iter()
            .take(AGENT_SESSION_PAGE_SIZE)
            .map(|row| {
                Ok(AgentSessionSummary {
                    id: parse_id(row.get("id"), "agent session")?,
                    project_id: parse_id(row.get("project_id"), "agent project")?,
                    report_run_id: parse_id(row.get("report_run_id"), "agent report run")?,
                    phase: row.get("phase"),
                    cleanup_state: row.get("cleanup_state"),
                    cleanup_attempts: u64::try_from(row.get::<i64, _>("cleanup_attempts"))
                        .map_err(|_| conflict())?,
                    last_error: row
                        .get::<Option<&str>, _>("last_error_json")
                        .map(|raw| from_json(raw, "agent cleanup error"))
                        .transpose()?,
                    output_recovery_required: row.get("output_recovery_required"),
                })
            })
            .collect::<PersistenceResult<Vec<_>>>()?;
        let next_after = if more {
            sessions.last().map(|row| row.id)
        } else {
            None
        };
        Ok(AgentSessionPage {
            project_id,
            sessions,
            next_after,
        })
    }
    /// Seals a journal-required API invocation while both of its leases are live.
    pub async fn seal_report_output(
        &self,
        lease: &AgentSessionLease,
        output: Option<&crate::ValidatedAgentReport>,
    ) -> PersistenceResult<()> {
        self.seal_output(lease, output, false).await
    }

    /// Commits the recovered body under a cleanup-only lease. The original
    /// report claim may have expired; publication still requires its own claim.
    pub async fn seal_recovered_output(
        &self,
        lease: &AgentSessionLease,
        output: &crate::ValidatedAgentReport,
    ) -> PersistenceResult<()> {
        self.seal_output(lease, Some(output), true).await
    }

    async fn seal_output(
        &self,
        lease: &AgentSessionLease,
        output: Option<&crate::ValidatedAgentReport>,
        recovering: bool,
    ) -> PersistenceResult<()> {
        let mut tx = self
            .database
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|e| db("seal agent report writer", e))?;
        let row = leased(&mut tx, lease).await?;
        if row.get::<String, _>("lease_purpose") != if recovering { "cleanup" } else { "invoke" }
            || !row.get::<bool, _>("output_journal_required")
            || (output.is_some()
                && (row.get::<String, _>("phase") != "observed"
                    || !row.get::<bool, _>("output_read_started")))
        {
            return Err(conflict());
        }
        if !recovering {
            parent_for_row(&mut tx, &row, &lease.scope).await?;
        }
        if let Some(output) = output {
            let capture = output.capture();
            if capture.backend() != crate::AgentBackend::Opencode
                || capture.action_id() != lease.scope.action_id
                || capture.report_run_id() != lease.scope.report_run_id
                || capture.report_binding() != &lease.scope.binding
                || capture.input_sha256() != lease.scope.input_sha256
                || super::agent_report_journal::model(capture.requested_model())
                    != lease.scope.model
            {
                return Err(conflict());
            }
        }
        super::agent_report_journal::seal(&mut tx, lease.scope.report_run_id, output).await?;
        tx.commit()
            .await
            .map_err(|e| db("commit agent report outcome", e))
    }

    pub async fn defer_output_recovery(
        &self,
        lease: &AgentSessionLease,
        failure: AgentSessionFailure,
        delay: Duration,
    ) -> PersistenceResult<()> {
        let seconds = validate_lease(&lease.claim.owner, delay)?;
        let mut tx = self
            .database
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|e| db("defer output recovery writer", e))?;
        let row = leased(&mut tx, lease).await?;
        if row.get::<String, _>("phase") != "observed"
            || row.get::<String, _>("lease_purpose") != "cleanup"
            || !row.get::<bool, _>("output_read_started")
        {
            return Err(conflict());
        }
        sqlx::query("UPDATE agent_sessions SET cleanup_state='pending',lease_id=NULL,lease_owner=NULL,lease_expires_at=NULL,lease_purpose=NULL,last_error_json=?,available_at=strftime('%Y-%m-%dT%H:%M:%fZ','now',?),updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=?")
            .bind(json(&failure,"agent cleanup error")?).bind(format!("+{seconds} seconds")).bind(lease.claim.record_id.to_string()).execute(&mut *tx).await.map_err(|e|db("defer output recovery",e))?;
        let stored = read_tx(&mut tx, lease.claim.record_id).await?;
        event(
            &mut tx,
            &stored,
            "output_recovery_deferred",
            lease.claim.lease_id,
        )
        .await?;
        tx.commit()
            .await
            .map_err(|e| db("commit output recovery deferral", e))
    }

    pub async fn reserve_report(
        &self,
        report: &Claim<ActionId>,
        request: &AgentRequest,
        scope: &AgentSessionScope,
        duration: Duration,
    ) -> PersistenceResult<AgentSessionLease> {
        self.reserve(report, request, scope, duration, false).await
    }

    pub async fn reserve_journaled_report(
        &self,
        report: &Claim<ActionId>,
        request: &AgentRequest,
        scope: &AgentSessionScope,
        duration: Duration,
    ) -> PersistenceResult<AgentSessionLease> {
        self.reserve(report, request, scope, duration, true).await
    }

    async fn reserve(
        &self,
        report: &Claim<ActionId>,
        request: &AgentRequest,
        scope: &AgentSessionScope,
        duration: Duration,
        journal: bool,
    ) -> PersistenceResult<AgentSessionLease> {
        let seconds = validate_lease(&report.owner, duration)?;
        scope.validate_request(request).map_err(|_| conflict())?;
        if report.record_id != scope.action_id {
            return Err(conflict());
        }
        let spec = json(scope, "agent session scope")?;
        let mut tx = self
            .database
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|e| db("reserve agent intent writer", e))?;
        require_parent(&mut tx, scope, report.lease_id, &report.owner).await?;
        let sealed: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM agent_report_outcomes WHERE report_run_id=?)",
        )
        .bind(scope.report_run_id.to_string())
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| db("check reserved run output", e))?;
        if sealed {
            return Err(conflict());
        }
        let run = sqlx::query(
            "SELECT context_json,context_hash,project_id,generation_id FROM report_runs WHERE id=?",
        )
        .bind(scope.report_run_id.to_string())
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| db("read agent run binding", e))?;
        let context: String = run.get("context_json");
        if format!("sha256:{:x}", Sha256::digest(context.as_bytes()))
            != scope.binding.source_context_sha256
            || run.get::<String, _>("context_hash") != scope.binding.source_context_sha256
            || run.get::<String, _>("project_id") != scope.binding.project_id.to_string()
            || run.get::<String, _>("generation_id") != scope.binding.generation_id.to_string()
        {
            return Err(conflict());
        }
        let parsed: crate::ReportContext = from_json(&context, "agent session source")?;
        if parsed.family.id != scope.binding.family_id
            || !parsed.ready
            || parsed.generation.status != GenerationStatus::Comparable
        {
            return Err(conflict());
        }
        if let Some(row) = sqlx::query(
            "SELECT * FROM agent_sessions WHERE report_run_id=? AND scope_json IS NOT NULL",
        )
        .bind(scope.report_run_id.to_string())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| db("find existing agent intent", e))?
        {
            let stored = decode(&row)?;
            if stored.scope != *scope
                || stored.phase != "reserved"
                || stored.lease_purpose.as_deref() != Some("invoke")
            {
                return Err(conflict());
            }
            let lease = lease_from(&stored)?;
            let row = leased(&mut tx, &lease).await?;
            if row.get::<bool, _>("output_journal_required") != journal
                || row.get::<String, _>("report_lease_id") != report.lease_id.to_string()
                || row.get::<String, _>("report_lease_owner") != report.owner
            {
                return Err(conflict());
            }
            tx.commit()
                .await
                .map_err(|e| db("ack existing agent intent", e))?;
            return Ok(lease);
        }
        let id = AgentSessionId::new();
        let token = Uuid::new_v4();
        let external = scope.session().map_err(|_| conflict())?;
        sqlx::query("INSERT INTO agent_sessions(id,report_run_id,provider,external_session_id,cleanup_state,lease_id,lease_owner,lease_expires_at,action_id,project_id,report_lease_id,report_lease_owner,scope_json,scope_sha256,phase,creation_started,creation_confirmed,lease_purpose,available_at,output_journal_required) VALUES (?,?,'opencode',?,'running',?,?,strftime('%Y-%m-%dT%H:%M:%fZ','now',?),?,?,?,?,?,?,'reserved',0,0,'invoke',strftime('%Y-%m-%dT%H:%M:%fZ','now'),?)")
            .bind(id.to_string()).bind(scope.report_run_id.to_string()).bind(external.external_id())
            .bind(token.to_string()).bind(&report.owner).bind(format!("+{seconds} seconds"))
            .bind(scope.action_id.to_string()).bind(scope.binding.project_id.to_string())
            .bind(report.lease_id.to_string()).bind(&report.owner).bind(&spec)
            .bind(format!("sha256:{:x}",Sha256::digest(spec.as_bytes())))
            .bind(journal)
            .execute(&mut *tx).await.map_err(|e|db("persist pre-create agent intent",e))?;
        let stored = read_tx(&mut tx, id).await?;
        event(&mut tx, &stored, "reserved", token).await?;
        tx.commit()
            .await
            .map_err(|e| db("commit pre-create agent intent", e))?;
        lease_from(&stored)
    }

    pub async fn get(&self, id: AgentSessionId) -> PersistenceResult<Option<StoredAgentSession>> {
        sqlx::query("SELECT * FROM agent_sessions WHERE id=? AND scope_json IS NOT NULL")
            .bind(id.to_string())
            .fetch_optional(&self.database.pool)
            .await
            .map_err(|e| db("read agent intent", e))?
            .map(|row| decode(&row))
            .transpose()
    }

    pub async fn for_report(
        &self,
        run: crate::ReportId,
    ) -> PersistenceResult<Option<StoredAgentSession>> {
        sqlx::query("SELECT * FROM agent_sessions WHERE report_run_id=? AND scope_json IS NOT NULL")
            .bind(run.to_string())
            .fetch_optional(&self.database.pool)
            .await
            .map_err(|e| db("read report session intent", e))?
            .map(|row| decode(&row))
            .transpose()
    }

    pub async fn authorize(
        &self,
        lease: &AgentSessionLease,
        effect: AgentSessionEffect,
    ) -> PersistenceResult<()> {
        let mut tx = self
            .database
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|e| db("authorize agent writer", e))?;
        let row = leased(&mut tx, lease).await?;
        let phase: String = row.get("phase");
        let purpose: String = row.get("lease_purpose");
        match effect {
            AgentSessionEffect::ReadOutput => {
                if phase != "observed" || purpose != "invoke" {
                    return Err(conflict());
                }
                parent_for_row(&mut tx, &row, &lease.scope).await?;
                if row.get::<bool, _>("output_journal_required") {
                    sqlx::query("UPDATE agent_sessions SET output_read_started=1 WHERE id=?")
                        .bind(lease.claim.record_id.to_string())
                        .execute(&mut *tx)
                        .await
                        .map_err(|e| db("protect agent output before read", e))?;
                }
            }
            AgentSessionEffect::Create => {
                if phase != "reserved"
                    || purpose != "invoke"
                    || row.get::<i64, _>("creation_started") != 0
                {
                    return Err(conflict());
                }
                parent_for_row(&mut tx, &row, &lease.scope).await?;
                sqlx::query("UPDATE agent_sessions SET phase='invoking',creation_started=1,updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=?")
                    .bind(lease.claim.record_id.to_string()).execute(&mut *tx).await.map_err(|e|db("commit create authorization",e))?;
            }
            AgentSessionEffect::Prompt => {
                if phase != "observed"
                    || purpose != "invoke"
                    || row.get::<i64, _>("creation_confirmed") != 1
                {
                    return Err(conflict());
                }
                parent_for_row(&mut tx, &row, &lease.scope).await?;
                let sealed: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM agent_report_outcomes WHERE report_run_id=?)",
                )
                .bind(lease.scope.report_run_id.to_string())
                .fetch_one(&mut *tx)
                .await
                .map_err(|e| db("check sealed generation", e))?;
                if sealed {
                    return Err(conflict());
                }
            }
            AgentSessionEffect::Cleanup => {
                sqlx::query("UPDATE agent_sessions SET phase='retiring',lease_purpose='cleanup',cleanup_attempts=cleanup_attempts+?,updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=?")
                    .bind(i64::from(phase!="retiring")).bind(lease.claim.record_id.to_string()).execute(&mut *tx).await.map_err(|e|db("retire agent resource before cleanup",e))?;
            }
            AgentSessionEffect::Delete => {
                if phase != "retiring" || purpose != "cleanup" {
                    return Err(conflict());
                }
            }
        }
        let stored = read_tx(&mut tx, lease.claim.record_id).await?;
        event(
            &mut tx,
            &stored,
            match effect {
                AgentSessionEffect::Create => "create_authorized",
                AgentSessionEffect::ReadOutput => "output_read_authorized",
                AgentSessionEffect::Prompt => "prompt_authorized",
                AgentSessionEffect::Cleanup => "cleanup_authorized",
                AgentSessionEffect::Delete => "delete_authorized",
            },
            lease.claim.lease_id,
        )
        .await?;
        tx.commit()
            .await
            .map_err(|e| db("commit agent authorization", e))
    }

    pub async fn record(
        &self,
        lease: &AgentSessionLease,
        session: &AgentSession,
    ) -> PersistenceResult<()> {
        if lease.scope.session().map_err(|_| conflict())? != *session {
            return Err(conflict());
        }
        let mut tx = self
            .database
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|e| db("record agent writer", e))?;
        let row = leased(&mut tx, lease).await?;
        if row.get::<String, _>("lease_purpose") != "invoke"
            || !matches!(
                row.get::<String, _>("phase").as_str(),
                "invoking" | "observed"
            )
        {
            return Err(conflict());
        }
        parent_for_row(&mut tx, &row, &lease.scope).await?;
        if row.get::<i64, _>("creation_confirmed") == 0 {
            sqlx::query("UPDATE agent_sessions SET phase='observed',creation_confirmed=1,updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=?")
                .bind(lease.claim.record_id.to_string()).execute(&mut *tx).await.map_err(|e|db("record owned create acknowledgement",e))?;
            let stored = read_tx(&mut tx, lease.claim.record_id).await?;
            event(&mut tx, &stored, "observed", lease.claim.lease_id).await?;
        }
        tx.commit()
            .await
            .map_err(|e| db("commit agent observation", e))
    }

    pub async fn heartbeat(
        &self,
        lease: &AgentSessionLease,
        duration: Duration,
    ) -> PersistenceResult<()> {
        let seconds = validate_lease(&lease.claim.owner, duration)?;
        let mut tx = self
            .database
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|e| db("heartbeat agent writer", e))?;
        let row = leased(&mut tx, lease).await?;
        if row.get::<String, _>("lease_purpose") == "invoke" {
            parent_for_row(&mut tx, &row, &lease.scope).await?;
        }
        let report_lease: String = row.get("report_lease_id");
        let report_owner: String = row.get("report_lease_owner");
        let changed=sqlx::query("UPDATE actions SET claim_expires_at=max(claim_expires_at,strftime('%Y-%m-%dT%H:%M:%fZ','now',?)) WHERE id=? AND state='running' AND claim_id=? AND claim_owner=? AND claim_expires_at>strftime('%Y-%m-%dT%H:%M:%fZ','now')")
            .bind(format!("+{seconds} seconds")).bind(lease.scope.action_id.to_string()).bind(&report_lease).bind(report_owner)
            .execute(&mut *tx).await.map_err(|e|db("renew parent report lease",e))?.rows_affected();
        if changed == 1 {
            sqlx::query("UPDATE report_runs SET lease_expires_at=(SELECT claim_expires_at FROM actions WHERE id=?) WHERE id=? AND lease_id=? AND state='generating'")
                .bind(lease.scope.action_id.to_string()).bind(lease.scope.report_run_id.to_string()).bind(report_lease)
                .execute(&mut *tx).await.map_err(|e|db("renew report-run agent lease",e))?;
        }
        sqlx::query("UPDATE agent_sessions SET lease_expires_at=strftime('%Y-%m-%dT%H:%M:%fZ','now',?),updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=?")
            .bind(format!("+{seconds} seconds")).bind(lease.claim.record_id.to_string()).execute(&mut *tx).await.map_err(|e|db("renew agent resource lease",e))?;
        tx.commit()
            .await
            .map_err(|e| db("commit agent heartbeat", e))
    }

    /// Claims cleanup only: it can never reactivate generation in a retired ID.
    pub async fn claim_cleanup(
        &self,
        owner: &str,
        duration: Duration,
    ) -> PersistenceResult<Option<AgentSessionLease>> {
        self.claim_cleanup_filtered(owner, duration, None, None, None)
            .await
    }

    /// Only explicitly authorized endpoints may require network recovery. Intents
    /// with no create authorization can always be retired locally.
    pub async fn claim_cleanup_for_endpoints(
        &self,
        owner: &str,
        duration: Duration,
        endpoints: &[String],
    ) -> PersistenceResult<Option<AgentSessionLease>> {
        if endpoints.len() > 32 {
            return Err(conflict());
        }
        self.claim_cleanup_filtered(owner, duration, Some(endpoints), None, None)
            .await
    }

    /// Use the automatic recovery fence on exactly one managed session.
    pub async fn claim_cleanup_by_id(
        &self,
        id: AgentSessionId,
        project_id: Option<ProjectId>,
        owner: &str,
        duration: Duration,
        endpoints: &[String],
    ) -> PersistenceResult<Option<AgentSessionLease>> {
        if endpoints.len() > 32 {
            return Err(conflict());
        }
        self.claim_cleanup_filtered(owner, duration, Some(endpoints), Some(id), project_id)
            .await
    }

    async fn claim_cleanup_filtered(
        &self,
        owner: &str,
        duration: Duration,
        endpoints: Option<&[String]>,
        target: Option<AgentSessionId>,
        project_id: Option<ProjectId>,
    ) -> PersistenceResult<Option<AgentSessionLease>> {
        let seconds = validate_lease(owner, duration)?;
        let filter = endpoints
            .map(|values| json(&values, "cleanup endpoints"))
            .transpose()?;
        let mut tx = self
            .database
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|e| db("claim agent cleanup writer", e))?;
        let selected:Option<(String,bool)>=sqlx::query_as("SELECT s.id, (s.output_read_started=1 AND NOT EXISTS(SELECT 1 FROM agent_report_outcomes o WHERE o.report_run_id=s.report_run_id)) FROM agent_sessions s WHERE s.scope_json IS NOT NULL AND s.id=COALESCE(?,s.id) AND s.project_id=COALESCE(?,s.project_id) AND s.phase!='retired' AND (? IS NULL OR s.creation_started=0 OR json_extract(s.scope_json,'$.endpoint') IN (SELECT value FROM json_each(?))) AND s.available_at<=strftime('%Y-%m-%dT%H:%M:%fZ','now') AND (s.lease_id IS NULL OR s.lease_expires_at<=strftime('%Y-%m-%dT%H:%M:%fZ','now') OR (s.lease_purpose='invoke' AND NOT EXISTS(SELECT 1 FROM actions a WHERE a.id=s.action_id AND a.state='running' AND a.claim_id=s.report_lease_id AND a.claim_owner=s.report_lease_owner AND a.claim_expires_at>strftime('%Y-%m-%dT%H:%M:%fZ','now')))) ORDER BY s.available_at,s.created_at,s.id LIMIT 1")
            .bind(target.map(|id|id.to_string())).bind(project_id.map(|id|id.to_string()))
            .bind(&filter).bind(&filter)
            .fetch_optional(&mut *tx).await.map_err(|e|db("select agent cleanup",e))?;
        let Some((id, recovering)) = selected else {
            tx.commit()
                .await
                .map_err(|e| db("ack empty agent cleanup", e))?;
            return Ok(None);
        };
        let id: AgentSessionId = parse_id(&id, "agent cleanup")?;
        let token = Uuid::new_v4();
        sqlx::query("INSERT INTO agent_report_outcomes(report_run_id,outcome) SELECT report_run_id,'interrupted' FROM agent_sessions s WHERE id=? AND s.output_journal_required=1 AND s.creation_started=1 AND s.output_read_started=0 AND NOT EXISTS(SELECT 1 FROM agent_report_outcomes o WHERE o.report_run_id=s.report_run_id)")
            .bind(id.to_string()).execute(&mut *tx).await.map_err(|e|db("seal interrupted agent generation",e))?;
        sqlx::query("UPDATE agent_sessions SET cleanup_state='running',phase=CASE WHEN ? THEN phase ELSE 'retiring' END,lease_purpose='cleanup',lease_id=?,lease_owner=?,lease_expires_at=strftime('%Y-%m-%dT%H:%M:%fZ','now',?),cleanup_attempts=cleanup_attempts+?,updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=?")
            .bind(recovering).bind(token.to_string()).bind(owner).bind(format!("+{seconds} seconds")).bind(i64::from(!recovering)).bind(id.to_string())
            .execute(&mut *tx).await.map_err(|e|db("claim agent retirement",e))?;
        let stored = read_tx(&mut tx, id).await?;
        let lease = lease_from(&stored)?;
        event(
            &mut tx,
            &stored,
            if recovering {
                "output_recovery_claimed"
            } else {
                "cleanup_claimed"
            },
            token,
        )
        .await?;
        tx.commit()
            .await
            .map_err(|e| db("commit agent cleanup claim", e))?;
        Ok(Some(lease))
    }

    pub async fn finish(
        &self,
        lease: &AgentSessionLease,
        receipt: &AgentSessionReceipt,
        retry_delay: Duration,
    ) -> PersistenceResult<AgentSessionReceipt> {
        let delay = retry_delay.as_secs();
        if delay > MAX_LEASE_SECONDS
            || matches!(&receipt.disposition,AgentSessionDisposition::Pending{error:AgentSessionFailure::Http{status}} if !(100..=599).contains(status))
        {
            return Err(conflict());
        }
        let input = json(receipt, "agent session receipt")?;
        let mut tx = self
            .database
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|e| db("finish agent writer", e))?;
        let row = sqlx::query("SELECT * FROM agent_sessions WHERE id=? AND scope_json IS NOT NULL")
            .bind(lease.claim.record_id.to_string())
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| db("read agent completion", e))?;
        let stored = decode(&row)?;
        if stored.scope != lease.scope {
            return Err(conflict());
        }
        if stored.lease_id.is_none()
            && row
                .get::<Option<String>, _>("last_finish_lease_id")
                .as_deref()
                == Some(lease.claim.lease_id.to_string().as_str())
        {
            if row.get::<Option<String>, _>("last_finish_json").as_deref() != Some(input.as_str()) {
                return Err(conflict());
            }
            let result = from_json(
                &row.get::<String, _>("last_finish_result_json"),
                "agent session completion",
            )?;
            tx.commit()
                .await
                .map_err(|e| db("ack repeated agent completion", e))?;
            return Ok(result);
        }
        leased(&mut tx, lease).await?;
        let phase = stored.phase.as_str();
        if matches!(receipt.disposition, AgentSessionDisposition::NotRequired)
            && (stored.creation_started || receipt.creation_confirmed)
        {
            return Err(conflict());
        }
        if !matches!(receipt.disposition, AgentSessionDisposition::NotRequired)
            && (phase != "retiring" || stored.lease_purpose.as_deref() != Some("cleanup"))
        {
            return Err(conflict());
        }
        let confirmed = stored.creation_confirmed || receipt.creation_confirmed;
        if confirmed && !stored.creation_started {
            return Err(conflict());
        }
        let mut result = receipt.clone();
        result.creation_confirmed = confirmed;
        if matches!(result.disposition, AgentSessionDisposition::Removed) && !confirmed {
            result.disposition = AgentSessionDisposition::Pending {
                error: AgentSessionFailure::CreationUnconfirmed,
            };
        }
        let terminal = matches!(
            result.disposition,
            AgentSessionDisposition::NotRequired | AgentSessionDisposition::Removed
        );
        let error = match &result.disposition {
            AgentSessionDisposition::Pending { error } => Some(json(error, "agent cleanup error")?),
            _ => None,
        };
        sqlx::query("UPDATE agent_sessions SET phase=?,cleanup_state=?,creation_confirmed=?,lease_id=NULL,lease_owner=NULL,lease_expires_at=NULL,lease_purpose=NULL,available_at=strftime('%Y-%m-%dT%H:%M:%fZ','now',?),last_error_json=?,last_finish_lease_id=?,last_finish_json=?,last_finish_result_json=?,retired_at=CASE WHEN ? THEN strftime('%Y-%m-%dT%H:%M:%fZ','now') ELSE NULL END,updated_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE id=?")
            .bind(if terminal{"retired"}else{"retiring"}).bind(if terminal{"succeeded"}else{"pending"}).bind(i64::from(confirmed))
            .bind(format!("+{} seconds",if terminal{0}else{delay})).bind(error).bind(lease.claim.lease_id.to_string()).bind(input)
            .bind(json(&result,"agent session canonical receipt")?).bind(terminal).bind(lease.claim.record_id.to_string())
            .execute(&mut *tx).await.map_err(|e|db("persist agent cleanup completion",e))?;
        let stored = read_tx(&mut tx, lease.claim.record_id).await?;
        event(
            &mut tx,
            &stored,
            if terminal {
                "retired"
            } else {
                "cleanup_pending"
            },
            lease.claim.lease_id,
        )
        .await?;
        tx.commit()
            .await
            .map_err(|e| db("commit agent cleanup completion", e))?;
        Ok(result)
    }
}

async fn require_parent(
    tx: &mut Transaction<'_, Sqlite>,
    scope: &AgentSessionScope,
    lease: Uuid,
    owner: &str,
) -> PersistenceResult<()> {
    let exists:i64=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM report_runs r JOIN actions a ON a.id=r.action_id JOIN projects p ON p.id=r.project_id WHERE r.id=? AND r.action_id=? AND r.project_id=? AND r.generation_id=? AND r.state='generating' AND r.lease_id=? AND r.lease_owner=? AND a.kind='generate_report' AND a.state='running' AND a.claim_id=? AND a.claim_owner=? AND a.claim_expires_at>strftime('%Y-%m-%dT%H:%M:%fZ','now') AND p.registered=1 AND p.is_alias=0 AND EXISTS(SELECT 1 FROM successful_current_generations g WHERE g.id=r.generation_id))")
        .bind(scope.report_run_id.to_string()).bind(scope.action_id.to_string()).bind(scope.binding.project_id.to_string()).bind(scope.binding.generation_id.to_string())
        .bind(lease.to_string()).bind(owner).bind(lease.to_string()).bind(owner).fetch_one(&mut **tx).await.map_err(|e|db("validate agent report lease",e))?;
    if exists != 1 {
        return Err(conflict());
    }
    Ok(())
}
async fn parent_for_row(
    tx: &mut Transaction<'_, Sqlite>,
    row: &sqlx::sqlite::SqliteRow,
    scope: &AgentSessionScope,
) -> PersistenceResult<()> {
    let lease = parse_id(
        &row.get::<String, _>("report_lease_id"),
        "agent parent lease",
    )?;
    require_parent(
        tx,
        scope,
        lease,
        &row.get::<String, _>("report_lease_owner"),
    )
    .await
}
async fn leased(
    tx: &mut Transaction<'_, Sqlite>,
    lease: &AgentSessionLease,
) -> PersistenceResult<sqlx::sqlite::SqliteRow> {
    let row=sqlx::query("SELECT * FROM agent_sessions WHERE id=? AND scope_json IS NOT NULL AND cleanup_state='running' AND lease_id=? AND lease_owner=? AND lease_expires_at>strftime('%Y-%m-%dT%H:%M:%fZ','now')")
        .bind(lease.claim.record_id.to_string()).bind(lease.claim.lease_id.to_string()).bind(&lease.claim.owner)
        .fetch_optional(&mut **tx).await.map_err(|e|db("validate agent claim",e))?.ok_or_else(conflict)?;
    if decode(&row)?.scope != lease.scope {
        return Err(conflict());
    }
    Ok(row)
}
async fn read_tx(
    tx: &mut Transaction<'_, Sqlite>,
    id: AgentSessionId,
) -> PersistenceResult<StoredAgentSession> {
    decode(
        &sqlx::query("SELECT * FROM agent_sessions WHERE id=? AND scope_json IS NOT NULL")
            .bind(id.to_string())
            .fetch_one(&mut **tx)
            .await
            .map_err(|e| db("read agent transaction state", e))?,
    )
}
fn decode(row: &sqlx::sqlite::SqliteRow) -> PersistenceResult<StoredAgentSession> {
    let spec: String = row.get("scope_json");
    if format!("sha256:{:x}", Sha256::digest(spec.as_bytes()))
        != row.get::<String, _>("scope_sha256")
    {
        return Err(conflict());
    }
    let scope: AgentSessionScope = from_json(&spec, "agent session scope")?;
    scope.validate().map_err(|_| conflict())?;
    let session = scope.session().map_err(|_| conflict())?;
    if row.get::<String, _>("external_session_id") != session.external_id()
        || row.get::<String, _>("action_id") != scope.action_id.to_string()
        || row.get::<String, _>("report_run_id") != scope.report_run_id.to_string()
        || row.get::<String, _>("project_id") != scope.binding.project_id.to_string()
    {
        return Err(conflict());
    }
    Ok(StoredAgentSession {
        id: parse_id(row.get("id"), "agent session")?,
        session: AgentSessionIdentity {
            action_id: scope.action_id,
            report_run_id: scope.report_run_id,
            external_id: session.external_id().into(),
        },
        scope,
        phase: row.get("phase"),
        creation_started: row.get::<i64, _>("creation_started") == 1,
        creation_confirmed: row.get::<i64, _>("creation_confirmed") == 1,
        output_journal_required: row.get("output_journal_required"),
        output_read_started: row.get("output_read_started"),
        cleanup_state: row.get("cleanup_state"),
        lease_id: row
            .get::<Option<String>, _>("lease_id")
            .map(|id| parse_id(&id, "agent lease"))
            .transpose()?,
        lease_owner: row.get("lease_owner"),
        lease_expires_at: row.get("lease_expires_at"),
        lease_purpose: row.get("lease_purpose"),
        cleanup_attempts: u64::try_from(row.get::<i64, _>("cleanup_attempts"))
            .map_err(|_| conflict())?,
        last_error: row
            .get::<Option<String>, _>("last_error_json")
            .map(|value| from_json(&value, "agent cleanup code"))
            .transpose()?,
        available_at: row.get("available_at"),
    })
}
fn lease_from(stored: &StoredAgentSession) -> PersistenceResult<AgentSessionLease> {
    Ok(AgentSessionLease {
        claim: Claim {
            record_id: stored.id,
            lease_id: stored.lease_id.ok_or_else(conflict)?,
            owner: stored.lease_owner.clone().ok_or_else(conflict)?,
            expires_at: stored.lease_expires_at.clone().ok_or_else(conflict)?,
        },
        scope: stored.scope.clone(),
    })
}
async fn event(
    tx: &mut Transaction<'_, Sqlite>,
    stored: &StoredAgentSession,
    reason: &str,
    lease: Uuid,
) -> PersistenceResult<()> {
    let event = state_event(
        EventKind::CleanupStateChanged,
        "agent_session",
        &stored.id.to_string(),
        &stored.cleanup_state,
        Some(lease),
        Some(
            serde_json::json!({"reason":reason,"phase":stored.phase,"action_id":stored.scope.action_id,"report_run_id":stored.scope.report_run_id}),
        ),
    )?;
    insert_event(tx, stored.scope.binding.project_id, None, None, &event).await
}
