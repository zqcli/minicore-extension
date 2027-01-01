-- The routing owner is a property of the recorded action, never a second queue
-- or a caller-settable flag. A virtual column applies to old and new rows alike.
ALTER TABLE events ADD COLUMN consumer TEXT GENERATED ALWAYS AS (
 CASE WHEN kind IN('schedule_execute','external_execute')
   OR (kind IN('schedule_notify','external_notify') AND json_extract(payload,'$.action.target.kind')='worker')
 THEN 'direct' ELSE 'router' END) VIRTUAL;
CREATE TABLE triggers(
 id TEXT PRIMARY KEY, name TEXT NOT NULL, description TEXT NOT NULL DEFAULT '', source_id TEXT NOT NULL,
 task_id TEXT REFERENCES tasks(id), action TEXT NOT NULL, enabled INTEGER NOT NULL,
 revoked INTEGER NOT NULL DEFAULT 0, epoch INTEGER NOT NULL CHECK(epoch>0),
 authorization_event_id TEXT NOT NULL REFERENCES events(id),
 created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, last_checked_at INTEGER, last_outcome TEXT,
 CHECK(json_extract(action,'$.kind')='notify' OR (task_id IS NOT NULL AND json_extract(action,'$.kind')='execute')),
 CHECK(NOT(revoked AND enabled))
);
CREATE INDEX events_external_router_claim ON events(claim_turn) WHERE kind IN('external_candidate','external_notify') AND consumer='router' AND claim_turn IS NOT NULL;
CREATE INDEX events_worker_context ON events(execution_id,seq) WHERE kind='external_notify';
CREATE INDEX triggers_task ON triggers(task_id,id);
PRAGMA user_version=7;
