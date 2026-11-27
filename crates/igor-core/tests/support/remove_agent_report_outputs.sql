-- Disposable downgrade fixtures only, applied to a current v25 test database.
DROP TRIGGER IF EXISTS agent_session_require_outcome;
DROP TRIGGER IF EXISTS agent_session_journal_policy_immutable;
DROP TRIGGER agent_session_output_read_monotonic;
DROP TABLE IF EXISTS agent_report_outputs;
DROP TABLE IF EXISTS agent_report_outcomes;
ALTER TABLE agent_sessions DROP COLUMN output_journal_required;
ALTER TABLE agent_sessions DROP COLUMN output_read_started;
DELETE FROM _sqlx_migrations WHERE version = 25;
