-- Durable, immutable record of the exact markdown an agent report run produced.
-- One row per report run: the output bytes and the structured evidence that
-- justifies them. Rows are never updated or deleted; retirement of the
-- publication happens in report_runs/artifacts, not here.
CREATE TABLE agent_report_outputs (
    report_run_id TEXT PRIMARY KEY REFERENCES report_runs(id),
    evidence_json TEXT NOT NULL CHECK (json_valid(evidence_json) AND json_type(evidence_json) = 'object'),
    markdown BLOB NOT NULL CHECK (length(markdown) BETWEEN 1 AND 1048576),
    recorded_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
) STRICT;

CREATE TRIGGER agent_report_outputs_no_update BEFORE UPDATE ON agent_report_outputs
BEGIN SELECT RAISE(ABORT, 'agent report output is immutable'); END;

CREATE TRIGGER agent_report_outputs_no_delete BEFORE DELETE ON agent_report_outputs
BEGIN SELECT RAISE(ABORT, 'agent report output is durable'); END;

CREATE TRIGGER agent_report_outputs_no_replace BEFORE INSERT ON agent_report_outputs
WHEN EXISTS (SELECT 1 FROM agent_report_outputs WHERE report_run_id = NEW.report_run_id)
BEGIN SELECT RAISE(ABORT, 'agent report output already exists'); END;

CREATE TABLE agent_report_outcomes (
    report_run_id TEXT PRIMARY KEY REFERENCES report_runs(id),
    outcome TEXT NOT NULL CHECK (outcome IN ('captured', 'failed', 'interrupted'))
) STRICT;

CREATE TRIGGER agent_report_outcomes_no_insert_conflict BEFORE INSERT ON agent_report_outcomes
WHEN EXISTS (SELECT 1 FROM agent_report_outcomes WHERE report_run_id = NEW.report_run_id)
  OR (NEW.outcome = 'captured') != EXISTS (SELECT 1 FROM agent_report_outputs WHERE report_run_id = NEW.report_run_id)
BEGIN SELECT RAISE(ABORT, 'invalid agent report outcome'); END;

CREATE TRIGGER agent_report_outcomes_no_update BEFORE UPDATE ON agent_report_outcomes
BEGIN SELECT RAISE(ABORT, 'agent report outcome is immutable'); END;

CREATE TRIGGER agent_report_outcomes_no_delete BEFORE DELETE ON agent_report_outcomes
BEGIN SELECT RAISE(ABORT, 'agent report outcome is durable'); END;

ALTER TABLE agent_sessions ADD COLUMN output_journal_required INTEGER NOT NULL DEFAULT 0
    CHECK (output_journal_required IN (0,1));
ALTER TABLE agent_sessions ADD COLUMN output_read_started INTEGER NOT NULL DEFAULT 0
    CHECK (output_read_started IN (0,1));

CREATE TRIGGER agent_session_output_read_monotonic BEFORE UPDATE OF output_read_started ON agent_sessions
WHEN OLD.output_read_started > NEW.output_read_started
BEGIN SELECT RAISE(ABORT, 'agent output read cannot be reset'); END;

CREATE TRIGGER agent_session_journal_policy_immutable BEFORE UPDATE OF output_journal_required ON agent_sessions
WHEN OLD.output_journal_required != NEW.output_journal_required
BEGIN SELECT RAISE(ABORT, 'agent output journal policy is immutable'); END;

CREATE TRIGGER agent_session_require_outcome BEFORE UPDATE OF phase ON agent_sessions
WHEN OLD.output_journal_required = 1 AND NEW.creation_started = 1
  AND NEW.phase IN ('retiring', 'retired')
  AND NOT EXISTS (SELECT 1 FROM agent_report_outcomes WHERE report_run_id = NEW.report_run_id)
BEGIN SELECT RAISE(ABORT, 'agent report outcome must precede session retirement'); END;

CREATE TRIGGER agent_report_interruption_after_read BEFORE INSERT ON agent_report_outcomes
WHEN NEW.outcome = 'interrupted' AND EXISTS (
    SELECT 1 FROM agent_sessions WHERE report_run_id = NEW.report_run_id AND output_read_started = 1
)
BEGIN SELECT RAISE(ABORT, 'agent output may need recovery'); END;

CREATE TRIGGER agent_report_outputs_after_outcome BEFORE INSERT ON agent_report_outputs
WHEN EXISTS (SELECT 1 FROM agent_report_outcomes WHERE report_run_id = NEW.report_run_id)
BEGIN SELECT RAISE(ABORT, 'agent report outcome already sealed'); END;
