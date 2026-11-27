-- Legacy repair/session rows remain unscoped and are never adopted by this API.
ALTER TABLE agent_sessions ADD COLUMN action_id TEXT REFERENCES actions(id) ON DELETE RESTRICT;
ALTER TABLE agent_sessions ADD COLUMN project_id TEXT REFERENCES projects(id) ON DELETE RESTRICT;
ALTER TABLE agent_sessions ADD COLUMN report_lease_id TEXT;
ALTER TABLE agent_sessions ADD COLUMN report_lease_owner TEXT;
ALTER TABLE agent_sessions ADD COLUMN scope_json TEXT CHECK(scope_json IS NULL OR json_valid(scope_json));
ALTER TABLE agent_sessions ADD COLUMN scope_sha256 TEXT;
ALTER TABLE agent_sessions ADD COLUMN phase TEXT CHECK(phase IN ('reserved','invoking','observed','retiring','retired'));
ALTER TABLE agent_sessions ADD COLUMN creation_started INTEGER CHECK(creation_started IN (0,1));
ALTER TABLE agent_sessions ADD COLUMN creation_confirmed INTEGER CHECK(creation_confirmed IN (0,1));
ALTER TABLE agent_sessions ADD COLUMN lease_purpose TEXT CHECK(lease_purpose IN ('invoke','cleanup'));
ALTER TABLE agent_sessions ADD COLUMN available_at TEXT;
ALTER TABLE agent_sessions ADD COLUMN cleanup_attempts INTEGER NOT NULL DEFAULT 0 CHECK(cleanup_attempts >= 0);
ALTER TABLE agent_sessions ADD COLUMN last_error_json TEXT CHECK(last_error_json IS NULL OR json_valid(last_error_json));
ALTER TABLE agent_sessions ADD COLUMN last_finish_lease_id TEXT;
ALTER TABLE agent_sessions ADD COLUMN last_finish_json TEXT CHECK(last_finish_json IS NULL OR json_valid(last_finish_json));
ALTER TABLE agent_sessions ADD COLUMN last_finish_result_json TEXT CHECK(last_finish_result_json IS NULL OR json_valid(last_finish_result_json));
ALTER TABLE agent_sessions ADD COLUMN retired_at TEXT;

CREATE UNIQUE INDEX agent_sessions_managed_run ON agent_sessions(report_run_id) WHERE scope_json IS NOT NULL;
CREATE INDEX agent_sessions_due ON agent_sessions(available_at, lease_expires_at) WHERE scope_json IS NOT NULL AND phase != 'retired';

CREATE TRIGGER agent_sessions_intent_insert BEFORE INSERT ON agent_sessions
WHEN NEW.scope_json IS NOT NULL AND (
 NEW.provider IS NOT 'opencode' OR NEW.recovery_id IS NOT NULL OR NEW.action_id IS NULL OR NEW.project_id IS NULL OR
 NEW.report_run_id IS NULL OR NEW.report_lease_id IS NULL OR NEW.report_lease_owner IS NULL OR
 NEW.phase IS NOT 'reserved' OR NEW.creation_started IS NOT 0 OR NEW.creation_confirmed IS NOT 0 OR
 NEW.cleanup_state IS NOT 'running' OR NEW.lease_purpose IS NOT 'invoke' OR NEW.lease_id IS NULL OR
 NEW.lease_owner IS NULL OR NEW.lease_expires_at <= strftime('%Y-%m-%dT%H:%M:%fZ','now') OR
 NEW.scope_sha256 IS NULL OR length(NEW.scope_sha256)!=71 OR substr(NEW.scope_sha256,1,7)!='sha256:' OR NEW.available_at IS NULL OR
 NEW.external_session_id IS NOT ('ses_igor_' || replace(NEW.report_run_id,'-','')) OR
 json_extract(NEW.scope_json,'$.schema_version') IS NOT 1 OR
 json_extract(NEW.scope_json,'$.action_id') IS NOT NEW.action_id OR
 json_extract(NEW.scope_json,'$.report_run_id') IS NOT NEW.report_run_id OR
 json_extract(NEW.scope_json,'$.binding.project_id') IS NOT NEW.project_id OR
 NOT EXISTS (SELECT 1 FROM report_runs r JOIN actions a ON a.id=r.action_id WHERE
  r.id=NEW.report_run_id AND r.action_id=NEW.action_id AND r.project_id=NEW.project_id AND r.state='generating' AND
  r.lease_id=NEW.report_lease_id AND r.lease_owner=NEW.report_lease_owner AND
  a.kind='generate_report' AND a.state='running' AND a.claim_id=NEW.report_lease_id AND a.claim_owner=NEW.report_lease_owner AND
  a.claim_expires_at > strftime('%Y-%m-%dT%H:%M:%fZ','now') AND
  r.context_hash=json_extract(NEW.scope_json,'$.binding.source_context_sha256')))
BEGIN SELECT RAISE(ABORT,'invalid report session intent'); END;

CREATE TRIGGER agent_sessions_intent_identity BEFORE UPDATE ON agent_sessions
WHEN (OLD.scope_json IS NULL AND NEW.scope_json IS NOT NULL) OR (OLD.scope_json IS NOT NULL AND (
 NEW.id IS NOT OLD.id OR NEW.report_run_id IS NOT OLD.report_run_id OR NEW.recovery_id IS NOT OLD.recovery_id OR
 NEW.provider IS NOT OLD.provider OR NEW.external_session_id IS NOT OLD.external_session_id OR
 NEW.action_id IS NOT OLD.action_id OR NEW.project_id IS NOT OLD.project_id OR
 NEW.report_lease_id IS NOT OLD.report_lease_id OR NEW.report_lease_owner IS NOT OLD.report_lease_owner OR
 NEW.scope_json IS NOT OLD.scope_json OR NEW.scope_sha256 IS NOT OLD.scope_sha256 OR NEW.created_at IS NOT OLD.created_at OR
 NEW.creation_started < OLD.creation_started OR NEW.creation_confirmed < OLD.creation_confirmed OR
 NEW.creation_started IS NULL OR NEW.creation_confirmed IS NULL OR NEW.phase IS NULL OR
 NEW.creation_confirmed > NEW.creation_started OR
 NOT (NEW.phase=OLD.phase OR (OLD.phase='reserved' AND NEW.phase IN ('invoking','retiring','retired')) OR
      (OLD.phase='invoking' AND NEW.phase IN ('observed','retiring')) OR
      (OLD.phase='observed' AND NEW.phase='retiring') OR (OLD.phase='retiring' AND NEW.phase='retired')) OR
 (NEW.phase='reserved' AND NEW.creation_started != 0) OR
 (NEW.phase IN ('invoking','observed') AND NEW.creation_started != 1) OR
 (NEW.phase='observed' AND NEW.creation_confirmed != 1) OR
 (NEW.phase='retiring' AND NEW.lease_purpose='invoke') OR
 (NEW.phase='retired' AND (NEW.cleanup_state!='succeeded' OR NEW.lease_id IS NOT NULL OR NEW.lease_owner IS NOT NULL OR NEW.lease_expires_at IS NOT NULL OR NEW.lease_purpose IS NOT NULL OR NEW.retired_at IS NULL)) OR
 (NEW.phase!='retired' AND NEW.cleanup_state NOT IN ('pending','running')) OR
 ((NEW.cleanup_state='running') != (NEW.lease_id IS NOT NULL AND NEW.lease_owner IS NOT NULL AND NEW.lease_expires_at IS NOT NULL AND NEW.lease_purpose IS NOT NULL)) OR
 (NEW.cleanup_state!='running' AND (NEW.lease_id IS NOT NULL OR NEW.lease_owner IS NOT NULL OR NEW.lease_expires_at IS NOT NULL OR NEW.lease_purpose IS NOT NULL)) OR
 (OLD.phase='retired' AND (NEW.phase IS NOT OLD.phase OR NEW.cleanup_state IS NOT OLD.cleanup_state OR
   NEW.creation_started IS NOT OLD.creation_started OR NEW.creation_confirmed IS NOT OLD.creation_confirmed OR
   NEW.lease_id IS NOT OLD.lease_id OR NEW.lease_owner IS NOT OLD.lease_owner OR NEW.lease_expires_at IS NOT OLD.lease_expires_at OR
   NEW.last_finish_lease_id IS NOT OLD.last_finish_lease_id OR NEW.last_error_json IS NOT OLD.last_error_json OR
   NEW.cleanup_attempts IS NOT OLD.cleanup_attempts OR NEW.available_at IS NOT OLD.available_at OR
   NEW.last_finish_json IS NOT OLD.last_finish_json OR NEW.last_finish_result_json IS NOT OLD.last_finish_result_json OR NEW.retired_at IS NOT OLD.retired_at))))
BEGIN SELECT RAISE(ABORT,'immutable report session identity or lifecycle'); END;

CREATE TRIGGER agent_sessions_intent_preserved BEFORE DELETE ON agent_sessions
WHEN OLD.scope_json IS NOT NULL BEGIN SELECT RAISE(ABORT,'report session intent is durable'); END;

-- A pre-retirement HTTP DELETE cannot be revoked. Never resume generation with
-- this physical run/session after a report lease changes. A prepared, fully
-- retired run may be rebound ONLY to reconcile/publish its recorded output;
-- the unique immutable session row still forbids a second invocation.
CREATE TRIGGER report_runs_session_rebind BEFORE UPDATE OF lease_id ON report_runs
WHEN NEW.lease_id IS NOT OLD.lease_id AND EXISTS(SELECT 1 FROM agent_sessions s WHERE s.report_run_id=OLD.id AND s.scope_json IS NOT NULL)
 AND (OLD.output_hash IS NULL OR EXISTS(SELECT 1 FROM agent_sessions s WHERE s.report_run_id=OLD.id AND s.scope_json IS NOT NULL AND s.phase!='retired'))
BEGIN SELECT RAISE(ABORT,'report session run cannot be reused for generation'); END;
