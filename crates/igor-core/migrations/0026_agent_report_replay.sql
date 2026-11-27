DROP TRIGGER report_runs_session_rebind;

-- A sealed body permits publication-only replay even while cleanup is pending.
-- The immutable session intent and outcome still forbid another invocation.
CREATE TRIGGER report_runs_session_rebind BEFORE UPDATE OF lease_id ON report_runs
WHEN NEW.lease_id IS NOT OLD.lease_id
 AND EXISTS(SELECT 1 FROM agent_sessions s WHERE s.report_run_id=OLD.id AND s.scope_json IS NOT NULL)
 AND NOT EXISTS(SELECT 1 FROM agent_report_outcomes o WHERE o.report_run_id=OLD.id AND o.outcome='captured')
 AND (OLD.output_hash IS NULL OR EXISTS(SELECT 1 FROM agent_sessions s WHERE s.report_run_id=OLD.id AND s.scope_json IS NOT NULL AND s.phase!='retired'))
BEGIN SELECT RAISE(ABORT,'report session run cannot be reused for generation'); END;
