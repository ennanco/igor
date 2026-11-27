use std::fmt;

use sha2::{Digest, Sha256};

use crate::{
    ActionId, AgentBackend, AgentError, AgentModel, AgentOutput, AgentReportBinding, AgentRequest,
    AgentSessionRecorder, CodingAgentAdapter, MAX_AGENT_REPORT_INPUT_BYTES, ReportId,
};

/// Bound on the extracted text, independently of each transport's wire limit.
pub const MAX_AGENT_REPORT_OUTPUT_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Clone, Debug, Eq, PartialEq)]
struct RequestBinding {
    action_id: ActionId,
    report_run_id: ReportId,
    report: AgentReportBinding,
    input_sha256: String,
    requested_model: Option<AgentModel>,
}

impl RequestBinding {
    fn capture(request: &AgentRequest) -> Result<Self, AgentError> {
        let report = request.report_binding().ok_or(AgentError::InvalidRequest {
            field: "verified report input",
        })?;
        let input = request
            .serialized_report_input()
            .ok_or(AgentError::InvalidRequest {
                field: "verified report input",
            })?;
        if input.len() as u64 > MAX_AGENT_REPORT_INPUT_BYTES {
            return Err(AgentError::InvalidRequest {
                field: "report input size",
            });
        }
        Ok(Self {
            action_id: request.action_id(),
            report_run_id: request.report_run_id(),
            report: report.clone(),
            input_sha256: digest(input),
            requested_model: request.model().cloned(),
        })
    }

    fn finish(
        self,
        backend: AgentBackend,
        output: AgentOutput,
    ) -> Result<CapturedAgentReport, AgentError> {
        if output.markdown.len() as u64 > MAX_AGENT_REPORT_OUTPUT_BYTES {
            return Err(AgentError::OutputLimitExceeded);
        }
        Ok(CapturedAgentReport {
            backend,
            binding: self,
            sha256: digest(output.markdown.as_bytes()),
            output,
        })
    }
}

/// Immutable in-memory capture, not validated Markdown or publication authority.
/// Contains no destination, filesystem handle or cleanup capability. Construction
/// performs no I/O, normalization, rendering, persistence or session retirement.
/// Observed model/version remain distinct from the requested model.
#[derive(Eq, PartialEq)]
pub struct CapturedAgentReport {
    backend: AgentBackend,
    binding: RequestBinding,
    sha256: String,
    output: AgentOutput,
}

impl CapturedAgentReport {
    /// Rebinds an OpenCode response to a durable scope. The transport must verify
    /// the remote session, exact input digest and prompt/reply history first.
    pub fn recover_opencode(
        scope: &crate::AgentSessionScope,
        output: AgentOutput,
    ) -> Result<Self, AgentError> {
        scope.validate()?;
        RequestBinding {
            action_id: scope.action_id,
            report_run_id: scope.report_run_id,
            report: scope.binding.clone(),
            input_sha256: scope.input_sha256.clone(),
            requested_model: scope
                .model
                .as_ref()
                .map(|m| AgentModel::new(m.provider.clone(), m.model.clone()))
                .transpose()?,
        }
        .finish(AgentBackend::Opencode, output)
    }

    /// Seals an already completed transport result, including SDK lifecycles that
    /// return generation and cleanup outcomes separately. The caller is responsible
    /// for pairing trusted adapter output with its original request/backend.
    pub fn capture(
        request: &AgentRequest,
        backend: AgentBackend,
        output: AgentOutput,
    ) -> Result<Self, AgentError> {
        RequestBinding::capture(request)?.finish(backend, output)
    }

    /// A later validation/publication stage must check its request binding. A
    /// matching path or action alone cannot authorize reusing another run's text.
    pub fn validate_request(&self, request: &AgentRequest) -> Result<(), AgentError> {
        if self.binding != RequestBinding::capture(request)? {
            return Err(AgentError::InvalidRequest {
                field: "captured report request binding",
            });
        }
        Ok(())
    }

    #[must_use]
    pub fn backend(&self) -> AgentBackend {
        self.backend
    }
    #[must_use]
    pub fn action_id(&self) -> ActionId {
        self.binding.action_id
    }
    #[must_use]
    pub fn report_run_id(&self) -> ReportId {
        self.binding.report_run_id
    }
    #[must_use]
    pub fn report_binding(&self) -> &AgentReportBinding {
        &self.binding.report
    }
    #[must_use]
    pub fn input_sha256(&self) -> &str {
        &self.binding.input_sha256
    }
    #[must_use]
    pub fn requested_model(&self) -> Option<&AgentModel> {
        self.binding.requested_model.as_ref()
    }
    #[must_use]
    pub fn observed_model(&self) -> Option<&AgentModel> {
        self.output.model.as_ref()
    }
    #[must_use]
    pub fn agent_version(&self) -> Option<&str> {
        self.output.agent_version.as_deref()
    }
    #[must_use]
    pub fn markdown(&self) -> &str {
        &self.output.markdown
    }
    #[must_use]
    pub fn size_bytes(&self) -> u64 {
        self.output.markdown.len() as u64
    }
    #[must_use]
    pub fn sha256(&self) -> &str {
        &self.sha256
    }
}

impl fmt::Debug for CapturedAgentReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CapturedAgentReport")
            .field("backend", &self.backend)
            .field("action_id", &self.action_id())
            .field("report_run_id", &self.report_run_id())
            .field("size_bytes", &self.size_bytes())
            .field("sha256", &self.sha256)
            .finish_non_exhaustive()
    }
}

/// Captures one trusted adapter result without providing a publication path.
/// Rejects unverified input before invocation. Dropping this future has the
/// adapter's cancellation semantics; session handles remain in the caller's sink.
/// Cleanup remains explicit so the consumer can journal output before retirement.
pub async fn capture_agent_report(
    adapter: &dyn CodingAgentAdapter,
    request: &AgentRequest,
    sessions: &dyn AgentSessionRecorder,
) -> Result<CapturedAgentReport, AgentError> {
    let binding = RequestBinding::capture(request)?;
    let backend = adapter.backend();
    let output = adapter.generate(request, sessions).await?;
    binding.finish(backend, output)
}

fn digest(bytes: &[u8]) -> String {
    format!("sha256:{:x}", Sha256::digest(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{FamilyId, GenerationId, ProjectId};

    fn request() -> Result<AgentRequest, AgentError> {
        Ok(AgentRequest::new(
            ActionId::new(),
            ReportId::new(),
            "/unused/frozen-context".into(),
            "prompt".into(),
            Some(AgentModel::new("requested".into(), "model".into())?),
        )?
        .with_report_input(
            b"frozen envelope".to_vec(),
            AgentReportBinding {
                project_id: ProjectId::new(),
                family_id: FamilyId::new(),
                generation_id: GenerationId::new(),
                source_context_sha256: digest(b"context"),
                prompt_sha256: digest(b"prompt"),
            },
        ))
    }
    fn output(text: String) -> AgentOutput {
        AgentOutput {
            markdown: text,
            model: None,
            agent_version: None,
        }
    }

    #[test]
    fn exact_capture_is_not_markdown_validation_and_does_not_invent_provenance()
    -> Result<(), AgentError> {
        let request = request()?;
        for text in [
            "",
            " \r\n",
            "```text\r\nunchanged\0🧪\r\n",
            "# π\r\n\r\nscore: 0.8\n",
        ] {
            let capture =
                CapturedAgentReport::capture(&request, AgentBackend::Pi, output(text.into()))?;
            assert_eq!(capture.markdown().as_bytes(), text.as_bytes());
            assert_eq!(capture.size_bytes(), text.len() as u64);
            assert_eq!(capture.sha256(), digest(text.as_bytes()));
            assert_eq!(capture.input_sha256(), digest(b"frozen envelope"));
            assert_eq!(capture.requested_model(), request.model());
            assert!(capture.observed_model().is_none() && capture.agent_version().is_none());
            capture.validate_request(&request)?;
        }
        let capture = CapturedAgentReport::capture(
            &request,
            AgentBackend::Opencode,
            AgentOutput {
                markdown: "PRIVATE_OUTPUT".into(),
                model: Some(AgentModel::new("observed".into(), "PRIVATE_MODEL".into())?),
                agent_version: Some("PRIVATE_VERSION".into()),
            },
        )?;
        let debug = format!("{capture:?}");
        assert!(!debug.contains("PRIVATE_") && !debug.contains("unused"));
        assert_eq!(
            capture.observed_model().map(AgentModel::provider),
            Some("observed")
        );
        assert_eq!(capture.agent_version(), Some("PRIVATE_VERSION"));
        Ok(())
    }

    #[test]
    fn capture_binding_rejects_other_attempts_inputs_contexts_and_model_selectors()
    -> Result<(), AgentError> {
        let original = request()?;
        let capture =
            CapturedAgentReport::capture(&original, AgentBackend::Pi, output("text".into()))?;
        let report = original
            .report_binding()
            .ok_or(AgentError::Transport)?
            .clone();
        for dimension in 0..8 {
            let mut binding = report.clone();
            match dimension {
                3 => binding.project_id = ProjectId::new(),
                4 => binding.generation_id = GenerationId::new(),
                5 => binding.source_context_sha256 = digest(b"other context"),
                6 => binding.prompt_sha256 = digest(b"other prompt"),
                _ => {}
            }
            let other = AgentRequest::new(
                if dimension == 0 {
                    ActionId::new()
                } else {
                    original.action_id()
                },
                if dimension == 1 {
                    ReportId::new()
                } else {
                    original.report_run_id()
                },
                original.context_directory().into(),
                original.prompt().into(),
                if dimension == 7 {
                    None
                } else {
                    original.model().cloned()
                },
            )?
            .with_report_input(
                if dimension == 2 {
                    b"other envelope".to_vec()
                } else {
                    b"frozen envelope".to_vec()
                },
                binding,
            );
            assert!(
                capture.validate_request(&other).is_err(),
                "dimension {dimension}"
            );
        }
        Ok(())
    }

    #[test]
    fn capture_limit_counts_exact_utf8_bytes() -> Result<(), AgentError> {
        let request = request()?;
        let text = "a".repeat(MAX_AGENT_REPORT_OUTPUT_BYTES as usize);
        let capture = CapturedAgentReport::capture(&request, AgentBackend::Pi, output(text))?;
        assert_eq!(capture.size_bytes(), MAX_AGENT_REPORT_OUTPUT_BYTES);
        drop(capture);
        let text = "é".repeat(MAX_AGENT_REPORT_OUTPUT_BYTES as usize / 2 + 1);
        assert!(matches!(
            CapturedAgentReport::capture(&request, AgentBackend::Pi, output(text)),
            Err(AgentError::OutputLimitExceeded)
        ));
        Ok(())
    }
}
