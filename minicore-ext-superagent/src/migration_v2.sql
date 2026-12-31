-- Exact legacy schema e03fd77. All live-looking state is imported conservatively.
PRAGMA defer_foreign_keys=ON;
INSERT INTO projects(id,name,scope,updated_at)
SELECT lower(hex(randomblob(16))),scope,scope,max(updated_at) FROM legacy.tasks WHERE lower(scope)!='global' GROUP BY scope;
INSERT INTO projects(id,name,scope,updated_at)
SELECT lower(hex(randomblob(16))),project_scope,project_scope,max(updated_at) FROM legacy.thread_bindings
WHERE lower(project_scope)!='global' AND project_scope NOT IN(SELECT scope FROM projects) GROUP BY project_scope;
INSERT INTO projects(id,name,scope,updated_at)
SELECT lower(hex(randomblob(16))),substr(thread_id,9),substr(thread_id,9),max(updated_at) FROM legacy.thread_meta
WHERE thread_id LIKE 'project:%' AND substr(thread_id,9)!='' AND substr(thread_id,9) NOT IN(SELECT scope FROM projects) GROUP BY substr(thread_id,9);

INSERT INTO events(seq,id,thread_id,direction,kind,text,payload,visibility_scope,source_key,received_at,reply_to,task_id,execution_id,report_id,priority,state)
SELECT m.seq,m.id,'main',CASE WHEN m.direction='report' THEN 'internal' ELSE m.direction END,
CASE WHEN m.direction='report' THEN 'legacy_report' WHEN m.direction='user' THEN 'user' ELSE m.kind END,m.text,
json_object('legacy_thread',m.thread_id,'legacy_state',m.state,'legacy_kind',m.event_kind,'legacy_host_result',m.host_result_message_id),'owner','legacy_chat',m.created_at,
(SELECT id FROM legacy.chat_messages WHERE id=m.reply_to), (SELECT id FROM legacy.tasks WHERE id=m.task_id),
(SELECT id FROM legacy.delegation_runs WHERE id=m.run_id),(SELECT id FROM legacy.reports WHERE id=m.report_id),0,
CASE WHEN m.state='handled' OR m.direction!='user' THEN 'handled' ELSE 'unknown' END FROM legacy.chat_messages m ORDER BY m.seq;
CREATE TEMP TABLE migration_origins(task_id TEXT PRIMARY KEY,event_id TEXT NOT NULL);
INSERT INTO migration_origins
SELECT t.id,coalesce((SELECT m.id FROM legacy.task_chat_sources s JOIN legacy.chat_messages m ON m.id=s.message_id WHERE s.task_id=t.id AND m.direction='user' ORDER BY m.seq LIMIT 1),
(SELECT m.id FROM legacy.chat_messages m WHERE m.id=CASE WHEN json_valid(t.source) THEN json_extract(t.source,'$.source_message_id') END),lower(hex(randomblob(16)))) FROM legacy.tasks t;
CREATE TEMP TABLE migration_missing_origins AS SELECT * FROM migration_origins WHERE event_id NOT IN(SELECT id FROM events);
INSERT INTO events(id,thread_id,direction,kind,text,payload,visibility_scope,source_key,received_at,state,priority)
SELECT m.event_id,'main','internal','legacy_origin','Legacy Task origin unavailable; historical metadata only',json_object('legacy_task',m.task_id),'owner','migration',t.created_at,'handled',0 FROM migration_missing_origins m JOIN legacy.tasks t ON t.id=m.task_id;
INSERT INTO tasks(id,project_id,scope,title,goal,acceptance,constraints,kind,status,revision,origin_event_id,created_at,updated_at)
SELECT t.id,(SELECT p.id FROM projects p WHERE p.scope=t.scope LIMIT 1),CASE WHEN lower(t.scope)='global' THEN 'owner' ELSE t.scope END,t.title,t.goal,
CASE WHEN json_valid(t.acceptance) THEN t.acceptance ELSE json_array(t.acceptance) END,'[]','deliverable',t.status,max(1,t.revision),m.event_id,t.created_at,t.updated_at
FROM legacy.tasks t JOIN migration_origins m ON m.task_id=t.id;
INSERT OR IGNORE INTO task_inputs SELECT t.id,m.event_id,NULL,t.revision,'create',t.created_at FROM tasks t JOIN migration_origins m ON m.task_id=t.id;
INSERT OR IGNORE INTO task_inputs SELECT s.task_id,s.message_id,NULL,t.revision,'context',e.received_at FROM legacy.task_chat_sources s JOIN tasks t ON t.id=s.task_id JOIN events e ON e.id=s.message_id;
INSERT INTO assignments(id,task_id,kind,agent_id,host_session_id,worker_key,scope,workspace,task_revision,origin_event_id,state,updated_at)
SELECT a.id,a.task_id,'worker',a.worker_profile,a.host_session_id,w.worker_key,t.scope,w.workspace,t.revision,coalesce((SELECT id FROM events WHERE id=a.source_user_message_id),t.origin_event_id),
CASE WHEN a.status IN('ended','cancelled') THEN 'ended' ELSE 'retired' END,a.updated_at FROM legacy.assignments a JOIN tasks t ON t.id=a.task_id JOIN legacy.worker_sessions w ON w.id=a.worker_session_id;
CREATE TEMP TABLE migration_runs AS SELECT d.id,coalesce((SELECT id FROM assignments WHERE id=d.assignment_id),lower(hex(randomblob(16)))) AS assignment_id,
coalesce((SELECT id FROM events WHERE id=d.source_user_message_id),(SELECT origin_event_id FROM tasks WHERE id=d.task_id),lower(hex(randomblob(16)))) AS origin FROM legacy.delegation_runs d;
INSERT INTO events(id,thread_id,direction,kind,text,payload,visibility_scope,source_key,received_at,state,priority)
SELECT DISTINCT m.origin,'main','internal','legacy_origin','Legacy execution origin unavailable; historical metadata only',json_object('legacy_execution',d.id),'owner','migration',coalesce(d.accepted_at,d.updated_at),'handled',0 FROM migration_runs m JOIN legacy.delegation_runs d ON d.id=m.id WHERE m.origin NOT IN(SELECT id FROM events);
INSERT INTO assignments(id,task_id,kind,agent_id,host_session_id,scope,task_revision,origin_event_id,state,updated_at)
SELECT m.assignment_id,d.task_id,d.kind,d.target_agent_id,d.target_session_id,coalesce(t.scope,'owner'),d.task_revision,m.origin,'retired',d.updated_at FROM migration_runs m JOIN legacy.delegation_runs d ON d.id=m.id LEFT JOIN tasks t ON t.id=d.task_id WHERE m.assignment_id NOT IN(SELECT id FROM assignments);
INSERT INTO executions(id,assignment_id,origin_event_id,task_id,task_revision,host_id,host_incarnation,router_session_id,router_turn_id,tool_call_id,native_call_id,action_id,task_message_id,target_session_id,execution_turn_id,dispatch_status,execution_status,delivery_status,host_revision,contract,prepared_at,settled_at,diagnostic)
SELECT d.id,m.assignment_id,m.origin,d.task_id,d.task_revision,d.host_id,d.host_incarnation,d.router_session_id,d.router_turn_id,d.tool_call_id,d.tool_call_id,'legacy:'||d.id,d.task_message_id,d.target_session_id,d.execution_turn_id,
CASE WHEN d.execution_status IN('queued','running','unknown') THEN 'unknown' ELSE 'accepted' END,
CASE WHEN d.execution_status IN('queued','running','unknown') THEN 'unknown' ELSE d.execution_status END,
CASE WHEN d.execution_status IN('queued','running','unknown') THEN 'unknown' ELSE d.delivery_status END,d.host_revision,
json_object('legacy',json('true'),'mode','router','allowed_refs',json('[]')),coalesce(d.accepted_at,d.updated_at),d.settled_at,json_object('legacy_execution_status',d.execution_status,'legacy_fault',d.fault_json,'legacy_result_preview',d.result_preview)
FROM legacy.delegation_runs d JOIN migration_runs m ON m.id=d.id;
INSERT INTO reports(id,task_id,execution_id,task_revision,source_event_id,kind,summary,evidence,details,created_at,turn_id,report_call_id)
SELECT r.id,r.task_id,r.run_id,r.task_revision,coalesce((SELECT id FROM events WHERE id=r.source_user_message_id),x.origin_event_id),r.kind,r.summary,
CASE WHEN json_valid(r.evidence) THEN r.evidence ELSE json_array(r.evidence) END,json_object('next_step',r.next_step,'waiting_for',r.waiting_for,'legacy',json('true')),r.created_at,r.turn_id,r.call_id FROM legacy.reports r JOIN executions x ON x.id=r.run_id;
UPDATE tasks SET accepted_report_id=(SELECT r.id FROM legacy.tasks t JOIN reports r ON r.id=t.accepted_report_id AND r.task_id=t.id WHERE t.id=tasks.id);
UPDATE tasks SET current_execution_id=(SELECT execution_id FROM reports WHERE id=tasks.accepted_report_id) WHERE accepted_report_id IS NOT NULL;
UPDATE tasks SET current_execution_id=(SELECT x.id FROM executions x WHERE x.task_id=tasks.id AND x.task_revision=tasks.revision ORDER BY x.prepared_at DESC,x.id LIMIT 1) WHERE current_execution_id IS NULL;
UPDATE tasks SET candidate_report_id=(SELECT r.id FROM reports r WHERE r.execution_id=tasks.current_execution_id AND r.task_revision=tasks.revision AND r.kind='ready' AND EXISTS(SELECT 1 FROM executions x WHERE x.id=r.execution_id AND x.execution_status='completed') ORDER BY r.created_at DESC,r.id LIMIT 1) WHERE status='review';
UPDATE tasks SET status='in_progress' WHERE (status='done' AND accepted_report_id IS NULL) OR (status='review' AND candidate_report_id IS NULL);
INSERT INTO questions(id,task_id,revision,target,state)
SELECT m.id,e.task_id,t.revision,'Migrated question — verify still required','open' FROM legacy.chat_messages m JOIN events e ON e.id=m.id LEFT JOIN tasks t ON t.id=e.task_id WHERE m.direction='reply' AND m.kind='question' AND NOT EXISTS(SELECT 1 FROM legacy.chat_messages answer WHERE answer.direction='user' AND answer.reply_to=m.id);
INSERT INTO events(id,thread_id,direction,kind,text,payload,visibility_scope,source_key,received_at,state,priority)
SELECT d.id,'main','internal','legacy_direct','Legacy direct request (not continuing authorization): '||d.text||CASE WHEN d.reply_text IS NULL THEN '' ELSE char(10)||d.reply_text END,json_object('legacy_target',d.target_id,'legacy_session',d.session_id,'legacy_state',d.state,'legacy_request',d.source_request_id),'owner','legacy_direct',d.created_at,'handled',0 FROM legacy.agent_direct_messages d WHERE NOT EXISTS(SELECT 1 FROM events WHERE id=d.id);
INSERT INTO k_fts SELECT id,'event','owner',received_at,text FROM events WHERE kind='legacy_direct';
