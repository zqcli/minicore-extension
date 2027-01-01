CREATE TABLE task_tags(task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,tag TEXT NOT NULL,PRIMARY KEY(task_id,tag));
CREATE INDEX task_tags_by_tag ON task_tags(tag,task_id);
PRAGMA user_version=6;
