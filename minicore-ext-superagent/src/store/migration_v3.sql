-- Add individual schedule identity without changing any existing identity or epoch.
DROP INDEX IF EXISTS exec_active_session;
ALTER TABLE schedules RENAME TO schedules_v3;
DROP INDEX schedules_due;
CREATE TABLE schedules(id TEXT PRIMARY KEY,task_id TEXT NOT NULL REFERENCES tasks(id),spec TEXT NOT NULL,enabled INTEGER NOT NULL,epoch INTEGER NOT NULL CHECK(epoch>0),next_due_at INTEGER,last_checked_at INTEGER,last_outcome TEXT,end_at INTEGER,end_requested INTEGER NOT NULL DEFAULT 0);
CREATE INDEX schedules_due ON schedules(enabled,next_due_at);
CREATE INDEX schedules_task ON schedules(task_id,id);
INSERT INTO schedules SELECT * FROM schedules_v3;
-- A recovered pre-upgrade create must not silently create a second timer.
UPDATE operations
SET logical_key=json_insert(logical_key,'$[#]',json_array(json_extract(args,'$.schedule_spec'),json_extract(args,'$.end_at'))||''),
    result=json_set(result,'$.schedule_id',(SELECT id FROM schedules WHERE task_id=json_extract(args,'$.task_id')))
WHERE json_array_length(logical_key)=5 AND json_extract(logical_key,'$[0]')='schedule'
  AND json_extract(logical_key,'$[4]')='set' AND json_extract(args,'$.expected_epoch') IS NULL
  AND EXISTS(SELECT 1 FROM schedules WHERE task_id=json_extract(args,'$.task_id'));
DROP TABLE schedules_v3;
PRAGMA user_version=4;
