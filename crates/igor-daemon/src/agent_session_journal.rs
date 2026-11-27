use igor_core::{
    AgentError, AgentFuture, AgentSession, AgentSessionEffect, AgentSessionLease,
    AgentSessionReceipt, AgentSessionRecorder, AgentSessionScope, Database,
};
use std::time::Duration;

/// A committed resource reservation and its current claim. No credentials or
/// raw model/provider diagnostics are stored in this journal.
#[derive(Clone, Debug)]
pub struct PersistentAgentSessionRecorder {
    database: Database,
    lease: AgentSessionLease,
    duration: Duration,
    retry_delay: Duration,
}

impl PersistentAgentSessionRecorder {
    pub(crate) async fn output_read_started(&self) -> Result<bool, AgentError> {
        self.database
            .agent_sessions()
            .get(self.lease.claim.record_id)
            .await
            .map_err(|_| AgentError::SessionRecording)?
            .map(|session| session.output_read_started)
            .ok_or(AgentError::SessionRecording)
    }

    pub(crate) async fn seal_output(
        &self,
        output: Option<&igor_core::ValidatedAgentReport>,
    ) -> Result<(), AgentError> {
        self.database
            .agent_sessions()
            .seal_report_output(&self.lease, output)
            .await
            .map_err(|_| AgentError::SessionRecording)
    }

    pub fn new(
        database: Database,
        lease: AgentSessionLease,
        duration: Duration,
    ) -> Result<Self, AgentError> {
        lease.scope.validate()?;
        if duration.as_secs() == 0 || duration.as_secs() > 86400 {
            return Err(AgentError::InvalidRequest {
                field: "agent session lease duration",
            });
        }
        Ok(Self {
            database,
            lease,
            duration,
            retry_delay: Duration::from_secs(5),
        })
    }

    pub(crate) fn with_retry_delay(mut self, delay: Duration) -> Self {
        self.retry_delay = delay;
        self
    }
    #[must_use]
    pub fn lease(&self) -> &AgentSessionLease {
        &self.lease
    }
    fn validate(
        &self,
        session: &AgentSession,
        scope: Option<&AgentSessionScope>,
    ) -> Result<(), AgentError> {
        if self.lease.scope.session()? != *session
            || scope.is_some_and(|scope| *scope != self.lease.scope)
        {
            return Err(AgentError::SessionMismatch);
        }
        Ok(())
    }
}

impl AgentSessionRecorder for PersistentAgentSessionRecorder {
    fn record<'a>(&'a self, session: &'a AgentSession) -> AgentFuture<'a, ()> {
        Box::pin(async move {
            self.validate(session, None)?;
            self.database
                .agent_sessions()
                .record(&self.lease, session)
                .await
                .map_err(|_| AgentError::SessionRecording)
        })
    }
    fn authorize<'a>(
        &'a self,
        session: &'a AgentSession,
        scope: &'a AgentSessionScope,
        effect: AgentSessionEffect,
    ) -> AgentFuture<'a, ()> {
        Box::pin(async move {
            self.validate(session, Some(scope))?;
            self.database
                .agent_sessions()
                .authorize(&self.lease, effect)
                .await
                .map_err(|_| AgentError::SessionRecording)
        })
    }
    fn heartbeat_interval(&self) -> Option<Duration> {
        Some(self.duration / 3)
    }
    fn heartbeat<'a>(
        &'a self,
        session: &'a AgentSession,
        scope: &'a AgentSessionScope,
    ) -> AgentFuture<'a, ()> {
        Box::pin(async move {
            self.validate(session, Some(scope))?;
            self.database
                .agent_sessions()
                .heartbeat(&self.lease, self.duration)
                .await
                .map_err(|_| AgentError::SessionRecording)
        })
    }
    fn finish<'a>(
        &'a self,
        session: &'a AgentSession,
        scope: &'a AgentSessionScope,
        receipt: AgentSessionReceipt,
    ) -> AgentFuture<'a, AgentSessionReceipt> {
        Box::pin(async move {
            self.validate(session, Some(scope))?;
            self.database
                .agent_sessions()
                .finish(&self.lease, &receipt, self.retry_delay)
                .await
                .map_err(|_| AgentError::SessionRecording)
        })
    }
}
