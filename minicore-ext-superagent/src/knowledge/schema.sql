CREATE TABLE IF NOT EXISTS k_memory(scope TEXT NOT NULL,key TEXT NOT NULL,category TEXT NOT NULL,value TEXT NOT NULL,revision INTEGER NOT NULL,source TEXT NOT NULL,updated INTEGER NOT NULL,forgotten INTEGER NOT NULL,PRIMARY KEY(scope,key));
CREATE TABLE IF NOT EXISTS k_docs(doc TEXT PRIMARY KEY,scope TEXT NOT NULL,paused INTEGER NOT NULL DEFAULT 0,scan_mark TEXT);
CREATE TABLE IF NOT EXISTS k_sections(doc TEXT NOT NULL REFERENCES k_docs,heading TEXT NOT NULL,revision INTEGER NOT NULL,body TEXT NOT NULL,source TEXT NOT NULL DEFAULT '',updated INTEGER NOT NULL,PRIMARY KEY(doc,heading));
CREATE TABLE IF NOT EXISTS k_guard(scope TEXT NOT NULL,target TEXT NOT NULL,source TEXT NOT NULL,rejected TEXT NOT NULL,kind TEXT NOT NULL,reason_ref TEXT NOT NULL,active INTEGER NOT NULL,PRIMARY KEY(scope,target,source,rejected));
CREATE INDEX IF NOT EXISTS k_guard_source ON k_guard(source,kind);
CREATE TABLE IF NOT EXISTS k_docs_op(id TEXT PRIMARY KEY,doc TEXT NOT NULL,heading TEXT NOT NULL,scope TEXT NOT NULL,before TEXT,after TEXT,base INTEGER NOT NULL,source TEXT NOT NULL,reason TEXT NOT NULL,kind TEXT NOT NULL,status TEXT NOT NULL,created INTEGER NOT NULL,args TEXT);
CREATE INDEX IF NOT EXISTS k_docs_recovery ON k_docs_op(status,doc);
CREATE TABLE IF NOT EXISTS k_receipts(id TEXT PRIMARY KEY,args TEXT,result TEXT NOT NULL,target TEXT NOT NULL,source TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS k_batches(id TEXT PRIMARY KEY,scope TEXT NOT NULL,status TEXT NOT NULL,session_id TEXT,agent_id TEXT,incarnation TEXT,turn_id TEXT,note TEXT NOT NULL DEFAULT '');
CREATE TABLE IF NOT EXISTS k_candidates(id TEXT PRIMARY KEY,report TEXT NOT NULL,scope TEXT NOT NULL,signature TEXT NOT NULL,doc TEXT NOT NULL,heading TEXT NOT NULL,payload TEXT NOT NULL,status TEXT NOT NULL,batch TEXT REFERENCES k_batches,proposal TEXT,UNIQUE(report,scope,signature));
CREATE INDEX IF NOT EXISTS k_pending ON k_candidates(status,scope);
-- A durable context fence for a reused maintenance Session. Old batches without context never lend a Session.
CREATE TABLE IF NOT EXISTS k_maintenance_epoch(id INTEGER PRIMARY KEY CHECK(id=1),epoch INTEGER NOT NULL);
INSERT OR IGNORE INTO k_maintenance_epoch VALUES(1,0);
CREATE TABLE IF NOT EXISTS k_maintenance_context(batch TEXT PRIMARY KEY REFERENCES k_batches(id),domain TEXT NOT NULL,epoch INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS k_maintenance_domain ON k_maintenance_context(domain,epoch);
CREATE TRIGGER IF NOT EXISTS k_fence_task_change AFTER UPDATE OF revision,scope,project_id,current_execution_id,status ON tasks WHEN NEW.revision!=OLD.revision OR NEW.scope!=OLD.scope OR NEW.project_id IS NOT OLD.project_id OR (OLD.current_execution_id IS NOT NULL AND NEW.current_execution_id IS NOT OLD.current_execution_id) OR (NEW.status='cancelled' AND OLD.status!='cancelled') BEGIN UPDATE k_maintenance_epoch SET epoch=epoch+1 WHERE id=1; END;
CREATE TRIGGER IF NOT EXISTS k_fence_project_scope AFTER UPDATE OF scope ON projects WHEN NEW.scope!=OLD.scope BEGIN UPDATE k_maintenance_epoch SET epoch=epoch+1 WHERE id=1; END;

CREATE VIRTUAL TABLE IF NOT EXISTS k_fts USING fts5(ref UNINDEXED,kind UNINDEXED,scope UNINDEXED,stamp UNINDEXED,body,tokenize='trigram');
-- Vocabulary is a virtual window onto the existing index, not another text store.
CREATE VIRTUAL TABLE IF NOT EXISTS k_terms USING fts5vocab(k_fts,'row');
CREATE TRIGGER IF NOT EXISTS k_event_add AFTER INSERT ON events WHEN NEW.direction IN ('user','reply') AND NEW.deleted=0 BEGIN INSERT INTO k_fts VALUES(NEW.id,'event',NEW.visibility_scope,NEW.received_at,NEW.text); END;
CREATE TRIGGER IF NOT EXISTS k_event_del AFTER UPDATE OF deleted,text ON events WHEN NEW.deleted!=OLD.deleted OR NEW.text!=OLD.text BEGIN DELETE FROM k_fts WHERE ref=OLD.id AND kind='event'; INSERT INTO k_fts SELECT NEW.id,'event',NEW.visibility_scope,NEW.received_at,NEW.text WHERE NEW.deleted=0 AND NEW.direction IN ('user','reply'); END;
CREATE TRIGGER IF NOT EXISTS k_report_add AFTER INSERT ON reports BEGIN INSERT INTO k_fts SELECT NEW.id,'report',a.scope,NEW.created_at,NEW.summary FROM executions x JOIN assignments a ON x.assignment_id=a.id WHERE x.id=NEW.execution_id; END;
-- Optional local index. No authoritative source body is duplicated.
CREATE TABLE IF NOT EXISTS k_vectors(model TEXT NOT NULL,ref TEXT NOT NULL,kind TEXT NOT NULL,scope TEXT NOT NULL,stamp INTEGER NOT NULL,fts_row INTEGER NOT NULL,provenance TEXT NOT NULL,vector BLOB NOT NULL,PRIMARY KEY(model,ref,scope));
CREATE INDEX IF NOT EXISTS k_vectors_ref ON k_vectors(ref,scope);
CREATE INDEX IF NOT EXISTS k_vectors_source ON k_vectors(provenance,scope);
CREATE TRIGGER IF NOT EXISTS k_vector_event_change AFTER UPDATE OF deleted,text,visibility_scope ON events WHEN NEW.deleted!=OLD.deleted OR NEW.text!=OLD.text OR NEW.visibility_scope!=OLD.visibility_scope BEGIN DELETE FROM k_vectors WHERE ref=OLD.id; END;
CREATE TRIGGER IF NOT EXISTS k_vector_event_remove AFTER DELETE ON events BEGIN DELETE FROM k_vectors WHERE ref=OLD.id OR provenance=OLD.id; END;
CREATE TRIGGER IF NOT EXISTS k_vector_report_remove AFTER DELETE ON reports BEGIN DELETE FROM k_vectors WHERE ref=OLD.id OR provenance=OLD.id; END;
