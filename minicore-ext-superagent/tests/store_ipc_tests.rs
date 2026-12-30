use minicore_ext_superagent::{
    ipc::{ChatClient, ChatIpcBackend, ChatIpcServer},
    recall::Recall,
    store::{
        ReadOnlyLedger, StepStage, Store, ThreadKind, adhoc_retention_ttl_ms, format_role_display,
        normalize_report_kind,
    },
};
use rusqlite::Connection;
use serde_json::{Value, json};
use std::{
    fs,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tempfile::tempdir;

const U: &str = "0123456789abcdef0123456789abcdef";
const V: &str = "abcdef0123456789abcdef0123456789";
fn ctx(call: &str) -> Value {
    json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn","call_id":call})
}
#[test]
fn legacy_read_only_then_atomic_migration_and_retry() {
    let d = tempdir().unwrap();
    let path = d.path().join("ledger");
    assert!(ReadOnlyLedger::open(&path).is_err());
    assert!(!path.exists());
    let c = Connection::open(&path).unwrap();
    c.execute_batch("CREATE TABLE chat_messages(seq INTEGER PRIMARY KEY AUTOINCREMENT,id TEXT NOT NULL UNIQUE,direction TEXT NOT NULL,text TEXT NOT NULL,reply_to TEXT,task_id TEXT,report_id TEXT,kind TEXT NOT NULL,created_at INTEGER NOT NULL,state TEXT NOT NULL,claim_session TEXT,claim_turn TEXT,call_id TEXT);
 INSERT INTO chat_messages(id,direction,text,kind,created_at,state) VALUES('0123456789abcdef0123456789abcdef','user','one','input',1,'handled'),('report-foo','report','private','report',2,'handled'),('a','reply','yes','answer',3,'handled'),('abcdef0123456789abcdef0123456789','user','two','input',4,'pending');UPDATE chat_messages SET reply_to='0123456789abcdef0123456789abcdef' WHERE id='a';").unwrap();
    drop(c);
    let bytes = fs::read(&path).unwrap();
    let ui = ReadOnlyLedger::open(&path).unwrap();
    assert!(ui.direct_messages_by_ids(&[U.into()]).unwrap().is_empty());
    let page = ui.chat_page(None, None, 50).unwrap();
    assert_eq!(page.items.len(), 3);
    assert_eq!(page.items[1].parent_user_seq, Some(1));
    assert_eq!(page.items[2].user_seq, Some(2));
    drop(ui);
    assert_eq!(bytes, fs::read(&path).unwrap());
    let db = Store::open(&path).unwrap();
    assert_eq!(
        db.submit("01234567-89AB-CDEF-0123-456789ABCDEF", "one")
            .unwrap()["user_seq"],
        1
    );
    assert_eq!(db.submit(V, "two").unwrap()["user_seq"], 2);
    assert!(db.submit(V, "other").is_err());
    let third = db
        .submit("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "three")
        .unwrap();
    assert_eq!(third["user_seq"], 3);
    assert_eq!(
        db.history(Some(1), None, 1).unwrap()["items"][0]["parent_user_seq"],
        1
    );
}
#[test]
fn direct_message_status_by_id_ignores_missing_and_preserves_order() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    let expected = [
        ("a", "dispatching", None),
        ("c", "unknown", Some("receipt not confirmed")),
        ("b", "failed", Some("rejected")),
        ("e", "direct", None),
        ("d", "queued_effect", None),
    ];
    let mut ids = vec!["missing".to_string()];
    for (id, state, error) in expected {
        db.register_direct_message(id, "worker", "target", None, "hello", None)
            .unwrap();
        if state != "dispatching" {
            db.update_direct_message(id, state, error).unwrap();
        }
        ids.push(id.to_string());
    }
    let ui = ReadOnlyLedger::open(&path).unwrap();
    assert!(ui.direct_messages_by_ids(&[]).unwrap().is_empty());
    let messages = ui.direct_messages_by_ids(&ids).unwrap();
    assert_eq!(messages.len(), expected.len());
    for (message, row) in messages.iter().zip(expected) {
        assert_eq!(
            (
                message.id.as_str(),
                message.state.as_str(),
                message.error.as_deref()
            ),
            row
        );
    }
}
#[test]
fn orphan_wal_never_creates_shm_or_hides_uncheckpointed_commits() {
    let source = tempdir().unwrap();
    let path = source.path().join("ledger");
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;
         CREATE TABLE chat_messages(seq INTEGER PRIMARY KEY);
         PRAGMA wal_checkpoint(TRUNCATE);",
    )
    .unwrap();
    let copy = tempdir().unwrap();
    let ledger = copy.path().join("ledger");
    let wal = copy.path().join("ledger-wal");
    let files = || {
        fs::read_dir(copy.path())
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                (entry.file_name(), fs::read(entry.path()).unwrap())
            })
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    fs::copy(&path, &ledger).unwrap();
    fs::write(&wal, []).unwrap();
    let empty = files();
    drop(ReadOnlyLedger::open(&ledger).unwrap());
    assert_eq!(files(), empty);

    db.execute("INSERT INTO chat_messages VALUES(1)", [])
        .unwrap();
    assert_eq!(fs::read(&path).unwrap(), fs::read(&ledger).unwrap());
    assert!(fs::copy(source.path().join("ledger-wal"), &wal).unwrap() > 0);
    let original = files();
    assert_eq!(original.len(), 2);
    let error = ReadOnlyLedger::open(&ledger).err().unwrap();
    assert!(error.contains("-wal exists without -shm"), "{error}");
    assert_eq!(files(), original);
}
#[test]
fn closed_wal_is_immutable_and_live_wal_is_visible() {
    let dir = tempdir().unwrap();
    let name = if cfg!(windows) {
        "中文 space %23#"
    } else {
        "中文 space %23#?"
    };
    let path = dir.path().join(name);
    let db = Store::open(&path).unwrap();
    db.with_db(|c| {
        c.query_row("PRAGMA journal_mode=WAL", [], |r| r.get::<_, String>(0))
            .map_err(|e| e.to_string())
    })
    .unwrap();
    db.submit(U, "request").unwrap();
    let task = db
        .create_task("first", "goal", &Value::Null, "scope", &Value::Null, "todo")
        .unwrap();
    drop(db);
    let files = || {
        fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                (entry.file_name(), fs::read(entry.path()).unwrap())
            })
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let original = files();
    assert_eq!(original.len(), 1);
    assert_eq!(&fs::read(&path).unwrap()[18..20], &[2, 2]);
    let ui = ReadOnlyLedger::open(&path).unwrap();
    ui.board_projects().unwrap();
    assert_eq!(ui.board_snapshot(None, None, 10).unwrap().counts.total, 1);
    ui.board_task_detail(task["id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(ui.flow_threads().unwrap().len(), 2);
    ui.thread_workflow_detail(&format!("req:{U}"))
        .unwrap()
        .unwrap();
    assert_eq!(files(), original);
    drop(ui);
    assert_eq!(files(), original);
    let writer = Store::open(&path).unwrap();
    writer
        .with_db(|c| {
            c.execute_batch("PRAGMA wal_autocheckpoint=0;")
                .map_err(|e| e.to_string())
        })
        .unwrap();
    let checkpoint = fs::read(&path).unwrap();
    writer
        .create_task(
            "second",
            "goal",
            &Value::Null,
            "scope",
            &Value::Null,
            "todo",
        )
        .unwrap();
    assert_eq!(fs::read(&path).unwrap(), checkpoint);
    assert!(
        dir.path()
            .join(format!("{name}-wal"))
            .metadata()
            .unwrap()
            .len()
            > 0
    );
    let live = ReadOnlyLedger::open(&path).unwrap();
    assert_eq!(live.board_snapshot(None, None, 10).unwrap().counts.total, 2);
}
#[test]
fn handled_internal_results_without_public_reply_remain_in_thread() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.submit(U, "question").unwrap();
    db.enqueue_report("worker-id", "worker result", Some(U), None)
        .unwrap();
    db.enqueue_helper("helper-id", "helper result", U).unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    db.finish(&ctx("finish-1"), "report-worker-id").unwrap();
    db.finish(&ctx("finish-2"), "report-helper-id").unwrap();
    let detail = ReadOnlyLedger::open(&path)
        .unwrap()
        .thread_workflow_detail(&format!("req:{U}"))
        .unwrap()
        .unwrap();
    assert_eq!(detail.runs.len(), 1);
    let report_steps: Vec<_> = detail.runs[0]
        .steps
        .iter()
        .filter(|s| s.stage == StepStage::Report)
        .collect();
    assert_eq!(report_steps.len(), 1);
    assert_eq!(report_steps[0].badge.as_deref(), Some("helper_result"));
    assert_eq!(
        report_steps[0].detail_text.as_deref(),
        Some("helper result")
    );
}
#[test]
fn board_counts_partition_task_statuses() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.with_db(|c|c.execute_batch("WITH data(id,status) AS (VALUES('1','todo'),('2','todo'),('3','todo'),('4','done'),('5','cancelled'))
        INSERT INTO tasks(id,title,goal,acceptance,scope,status,created_at,updated_at) SELECT id,'t','g','[]','p',status,1,1 FROM data;
        INSERT INTO assignments(id,task_id,worker_profile,status,prompt,created_at,updated_at)
        SELECT id,id,'w',CASE id WHEN '1' THEN 'pending' WHEN '2' THEN 'waiting' WHEN '3' THEN 'unknown' WHEN '4' THEN 'dispatched' ELSE 'waiting' END,'work',1,1 FROM tasks;").map_err(|e|e.to_string())).unwrap();
    let counts = ReadOnlyLedger::open(&path)
        .unwrap()
        .board_snapshot(None, None, 10)
        .unwrap()
        .counts;
    assert_eq!(
        (counts.total, counts.todo, counts.done, counts.cancelled),
        (5, 3, 1, 1)
    );
}
#[test]
fn memory_revision_and_snapshot_paging() {
    let d = tempdir().unwrap();
    let db = Store::open(d.path().join("ledger")).unwrap();
    let source = ctx("put");
    for key in ["a", "b"] {
        db.put_memory("project", key, "中文", &source, Some(0), false)
            .unwrap();
    }
    let mut args = json!({"scope":"project","query":"中文","order":"asc","limit":1});
    let page = db.search_page("memory", &args).unwrap();
    assert_eq!(page["items"][0]["key"], "a");
    args["cursor"] = page["next_cursor"].clone();
    assert_eq!(
        db.search_page("memory", &args).unwrap()["items"][0]["key"],
        "b"
    );
    assert!(db.forget_memory("project", "a", Some(0), &source).is_err());
    db.forget_memory("project", "a", Some(1), &source).unwrap();
    assert!(db.search_page("memory", &args).is_err());
    assert!(
        db.put_memory("project", "a", "new", &source, Some(2), false)
            .is_err()
    );
    assert_eq!(
        db.put_memory("project", "a", "new", &source, Some(2), true)
            .unwrap()["revision"],
        3
    );
}
#[test]
fn terminal_closure_effect_receipts_and_startup_repair() {
    let d = tempdir().unwrap();
    let path = d.path().join("db");
    let db = Store::open(&path).unwrap();
    let task = db
        .create_task("t", "g", &Value::Null, "p", &Value::Null, "todo")
        .unwrap();
    let id = task["id"].as_str().unwrap();
    let worker = db
        .create_assignment(id, "worker", &Value::Null, "work")
        .unwrap();
    let aid = worker["id"].as_str().unwrap();
    let effect = db.claim_effect("owner").unwrap();
    db.update_task(id, &json!({"status":"done"}), &Value::Null)
        .unwrap();
    let result = db
        .bind_assignment(
            aid,
            "late",
            Some(effect["id"].as_str().unwrap()),
            Some("owner"),
        )
        .unwrap();
    assert_eq!(result["status"], "ended");
    assert!(result["session_id"].is_null());
    assert!(db.claim_effect("owner").unwrap().is_null());
    drop(db);
    let c = Connection::open(&path).unwrap();
    c.execute_batch("UPDATE tasks SET status='cancelled';UPDATE assignments SET status='waiting';")
        .unwrap();
    drop(c);
    let db = Store::open(&path).unwrap();
    assert_eq!(db.get_assignment(aid).unwrap()["status"], "cancelled");
    assert!(db.queue_send(aid, "bad", &Value::Null).is_err());
}
#[test]
fn helper_preview_strips_delegation_metadata_and_markdown() {
    let d = tempdir().unwrap();
    let path = d.path().join("db");
    let db = Store::open(&path).unwrap();
    db.submit(U, "check version").unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    db.link_helper(
        "child",
        "h",
        "input",
        "hostapi",
        &db.source(&ctx("link"), U).unwrap(),
    )
    .unwrap();
    db.enqueue_helper(
        "helper-output",
        "<delegation-result member=\"hostapi\" outcome=\"completed\" session=\"child\">\n\
         父消息 ID：aj0d251v103kv09rs65d\n\n## 结论\n- **minicore-host** 当前版本 `0.26.12`\n\
         </delegation-result>",
        U,
    )
    .unwrap();
    db.helper_returned("child", "output").unwrap();
    let ui = ReadOnlyLedger::open(&path).unwrap();
    let detail = ui.thread_workflow_detail("helper:child").unwrap().unwrap();
    assert_eq!(
        detail.helpers[0].result_preview.as_deref(),
        Some("结论 minicore-host 当前版本 0.26.12")
    );
}
#[test]
fn execution_thread_tracks_provenance_and_pending_events() {
    let d = tempdir().unwrap();
    let path = d.path().join("db");
    let db = Store::open(&path).unwrap();
    db.submit(U, "do it").unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    let source = db.source(&ctx("task"), U).unwrap();
    let t = db
        .create_task("task", "goal", &Value::Null, "project", &source, "todo")
        .unwrap();
    let id = t["id"].as_str().unwrap();
    let a = db
        .create_assignment(id, "w", &db.source(&ctx("assign"), U).unwrap(), "prompt")
        .unwrap();
    let aid = a["id"].as_str().unwrap();
    let create = db.claim_effect("owner").unwrap();
    db.bind_assignment(aid, "worker", create["id"].as_str(), Some("owner"))
        .unwrap();
    let send = db.claim_effect("owner").unwrap();
    let binding = db
        .report_binding(aid, send["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    assert_eq!(binding["source_message_id"], U);
    db.finish_effect(send["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    let report = db
        .add_report(
            "worker",
            "wturn",
            "wcall",
            "ready",
            "ok",
            &Value::Null,
            None,
            &binding,
            true,
        )
        .unwrap();
    assert_eq!(report["current"], true);
    let rid = report["id"].as_str().unwrap();
    db.link_helper(
        "child",
        "h",
        "input",
        "member",
        &db.source(&ctx("link"), U).unwrap(),
    )
    .unwrap();
    db.reply(&ctx("answer"), U, "received", "ack", None, None, None)
        .unwrap();
    db.finish(&ctx("finish"), U).unwrap();
    db.enqueue_report(rid, "worker result", None, Some(id))
        .unwrap();
    db.enqueue_helper("helper-output", "helper result", U)
        .unwrap();
    db.helper_returned("child", "output").unwrap();
    db.enqueue_report("pending", "awaiting", Some(U), Some(id))
        .unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    db.reply(
        &ctx("worker"),
        &format!("report-{rid}"),
        "ready",
        "answer",
        Some(id),
        Some(rid),
        None,
    )
    .unwrap();
    db.reply(
        &ctx("helper"),
        "report-helper-output",
        "finished",
        "answer",
        None,
        Some("helper-output"),
        None,
    )
    .unwrap();
    let ui = ReadOnlyLedger::open(&path).unwrap();
    let detail = ui
        .thread_workflow_detail(&format!("task:{id}"))
        .unwrap()
        .unwrap();
    assert_eq!(detail.thread.kind, ThreadKind::Project);
    assert_eq!(detail.tasks.len(), 1);
    assert_eq!(detail.helpers[0].source_user_seq, Some(1));
    assert_eq!(
        detail.helpers[0].result_preview.as_deref(),
        Some("helper result")
    );
    assert_eq!(detail.runs.len(), 1);
    let stages: Vec<StepStage> = detail.runs[0].steps.iter().map(|s| s.stage).collect();
    assert!(stages.contains(&StepStage::Trigger));
    assert!(stages.contains(&StepStage::Route));
    assert!(stages.contains(&StepStage::Execute));
    assert!(stages.contains(&StepStage::Report));
    let route_step = detail.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Route)
        .expect("route step");
    assert!(route_step.is_ack);
    assert_eq!(
        detail.runs[0]
            .steps
            .iter()
            .filter(|s| s.stage == StepStage::Deliver)
            .count(),
        2
    );
    let dossier = ui.board_task_detail(id).unwrap().unwrap();
    assert!(dossier.reports[0].current);
    assert_eq!(dossier.sources[0].user_seq, 1);
    assert_eq!(
        ui.board_snapshot(Some("project"), None, 2)
            .unwrap()
            .counts
            .review,
        1
    );
    db.update_task(id, &json!({"goal":"changed"}), &Value::Null)
        .unwrap();
    assert!(!ui.board_task_detail(id).unwrap().unwrap().reports[0].current);
    db.register_direct_message("d", "worker", aid, Some("worker"), "hi", Some("req"))
        .unwrap();
    db.update_direct_message("d", "sent", None).unwrap();
    assert_eq!(
        db.register_direct_message("d", "worker", aid, Some("worker"), "hi", Some("new"))
            .unwrap()["duplicate"],
        true
    );
    assert!(
        db.register_direct_message("d", "worker", aid, Some("worker"), "different", None)
            .is_err()
    );
    assert_eq!(
        ui.board_task_detail(id)
            .unwrap()
            .unwrap()
            .assignment
            .unwrap()
            .last_direct
            .as_ref()
            .unwrap()
            .state,
        "sent"
    );
    assert_eq!(detail.helpers.len(), 1);
}
#[test]
fn recall_offsets_router_isolation_and_native_history() {
    let d = tempdir().unwrap();
    let path = d.path().join("db");
    let db = Store::open(&path).unwrap();
    db.submit(U, "门卡\n   位置").unwrap();
    let c = ctx("answer");
    db.claim(&c, 8).unwrap();
    let body = "ﬃß 🤝 TeSt ＦＯＯ 中文路径/src/lib.rs GATEWAY_TIMEOUT";
    let reply = db.reply(&c, U, body, "answer", None, None, None).unwrap();
    let recall = Recall::open(&path).unwrap();
    let writer = Connection::open(&path).unwrap();
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    for q in ["中文", "路径/src/lib.rs", "lib.rs", "imeou", "test"] {
        let page = recall.search_public(&db, q, 10).unwrap();
        let hit = &page["items"][0];
        assert_eq!(hit["matched_id"], reply["id"]);
        assert_eq!(hit["parent_preview"], "门卡 位置");
        let at = body.to_ascii_lowercase().find(q).unwrap();
        assert_eq!(hit["matched_char_offset"], body[..at].chars().count());
        assert_eq!(hit["matched_char_len"], q.chars().count());
    }
    writer.execute_batch("ROLLBACK").unwrap();
    assert_eq!(
        recall.search_public(&db, "门卡", 1).unwrap()["items"][0]["matched_user_seq"],
        1
    );
    assert!(
        recall.search_public(&db, "foo", 1).unwrap()["items"][0]["matched_char_offset"].is_null()
    );
    let args = json!({"action":"search","query":"中文"});
    assert_eq!(
        recall.run(&db, &c, &args, |_| unreachable!()).unwrap()["items"],
        json!([])
    );
    let mut other = c.clone();
    other["turn_id"] = json!("other");
    assert_eq!(
        recall.run(&db, &other, &args, |_| unreachable!()).unwrap()["items"][0]["message_id"],
        U
    );
    let get = json!({"action":"get","message_id":reply["id"]});
    assert!(recall.run(&db, &c, &get, |_| unreachable!()).unwrap()["item"].is_null());
    assert_eq!(
        recall.run(&db, &other, &get, |_| unreachable!()).unwrap()["item"]["assistant"],
        body
    );
    assert_eq!(
        recall
            .run(
                &db,
                &other,
                &json!({"action":"rebuild"}),
                |_| unreachable!()
            )
            .unwrap()["rebuilt"],
        true
    );
    let history = |_: &Value| {
        Ok(
            json!({"host_id":"host","host_incarnation":"inc","session_id":"router","agent_id":"router-agent","data":{"upper_bound":2,"next_cursor":null,"items":[{"position":0,"recorded_at":12,"turn_id":"old","kind":"user","source":{"kind":"user"},"text":"native"},{"position":1,"recorded_at":13,"turn_id":"turn","kind":"user","source":{"kind":"user"},"text":"native"}]}}),
        )
    };
    let result = recall
        .run(
            &db,
            &c,
            &json!({"history_source":"host","action":"search","query":"native"}),
            history,
        )
        .unwrap();
    assert_eq!(result["items"].as_array().unwrap().len(), 1);
    assert_eq!(result["items"][0]["turn_id"], "old");
}
#[derive(Default)]
struct Backend(AtomicUsize, Option<Arc<std::sync::Barrier>>);
impl ChatIpcBackend for Backend {
    fn rotate_session(&self, kind: &str, target: &str) -> Result<Value, String> {
        Ok(json!([kind, target]))
    }
    fn status_extra(&self) -> Value {
        if let Some(barrier) = &self.1 {
            barrier.wait();
            barrier.wait();
        }
        json!({"router":"ok"})
    }
    fn wake(&self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
    fn search_public(&self, q: &str, n: usize) -> Result<Value, String> {
        Ok(json!([q, n]))
    }
    fn inspect_session(
        &self,
        kind: &str,
        sid: &str,
        cursor: Option<&str>,
        n: usize,
    ) -> Result<Value, String> {
        Ok(json!([kind, sid, cursor, n]))
    }
    fn send_agent(&self, kind: &str, target: &str, id: &str, body: &str) -> Result<Value, String> {
        Ok(json!([kind, target, id, body]))
    }
    fn cancel_target(
        &self,
        target_kind: &str,
        target_id: &str,
        expected_revision: Option<i64>,
        reason: Option<&str>,
    ) -> Result<Value, String> {
        Ok(json!([target_kind, target_id, expected_revision, reason]))
    }
}
#[test]
fn ipc_round_trip() {
    let d = tempdir().unwrap();
    let path = d.path().join("db");
    let db = Store::open(&path).unwrap();
    let backend = Arc::new(Backend::default());
    let server = ChatIpcServer::start(db.clone(), backend.clone()).unwrap();
    let descriptor = d.path().join("db.chat.json");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(&descriptor).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    let client = ChatClient::new(&path);
    assert_eq!(client.status().unwrap()["router"], "ok");
    assert_eq!(
        client.rotate_session("worker", "abcdef").unwrap(),
        json!(["worker", "abcdef"])
    );
    assert_eq!(client.submit(U, "hi").unwrap()["user_seq"], 1);
    assert_eq!(client.locate_public(U).unwrap()["text"], "hi");
    assert_eq!(client.history(None, None, 50).unwrap()["items"][0]["id"], U);
    assert_eq!(client.search("hi", 3).unwrap(), json!(["hi", 3]));
    assert_eq!(
        client
            .inspect_session("worker", "s", Some("cursor"), 8)
            .unwrap(),
        json!(["worker", "s", "cursor", 8])
    );
    assert!(client.pin_thread(&format!("req:{U}"), true).unwrap());
    assert!(!client.pin_thread(&format!("req:{U}"), false).unwrap());
    let promoted = client
        .promote_thread(&format!("req:{U}"), "alpha-proj")
        .unwrap();
    assert_eq!(promoted["thread_id"], "project:alpha-proj");
    assert_eq!(promoted["promoted_scope"], "alpha-proj");
    assert_eq!(
        client
            .cancel_target("task", "t1", Some(2), Some("abort"))
            .unwrap(),
        json!(["task", "t1", 2, "abort"])
    );
    for kind in ["worker", "helper"] {
        assert_eq!(
            client.send_agent(kind, "target", V, "go").unwrap(),
            json!([kind, "target", V, "go"])
        );
    }
    assert_eq!(
        client.send_agent("router", "router", V, "next").unwrap()["user_seq"],
        2
    );
    assert_eq!(backend.0.load(Ordering::SeqCst), 2);
    assert!(client.send_agent("bad", "router", V, "bad").is_err());
    db.claim(&ctx("claim"), 8).unwrap();
    db.link_helper(
        "child",
        "h",
        "input",
        "member",
        &db.source(&ctx("link"), U).unwrap(),
    )
    .unwrap();
    db.recover().unwrap();
    assert!(client.dismiss_helper("child").unwrap());
    assert!(!client.dismiss_helper("child").unwrap());
    assert_eq!(client.status().unwrap()["user_unknown"], 2);
    drop(server);
    assert!(!descriptor.exists());
}

#[test]
fn flow_requests_persists_task_and_helper_counts_across_all_rows() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    let r_none = "00000000000000000000000000000001";
    let r_task = "00000000000000000000000000000002";
    let r_helper = "00000000000000000000000000000003";
    let r_both = "00000000000000000000000000000004";
    for (id, body) in [
        (r_none, "plain question"),
        (r_task, "tasks only"),
        (r_helper, "helpers only"),
        (r_both, "both task and helper"),
    ] {
        db.submit(id, body).unwrap();
    }
    db.claim(&ctx("claim-all"), 8).unwrap();

    let src_task_1 = db.source(&ctx("c-task-1"), r_task).unwrap();
    db.create_task("task one", "g1", &json!([]), "core", &src_task_1, "todo")
        .unwrap();
    let src_task_2 = db.source(&ctx("c-task-2"), r_task).unwrap();
    db.create_task("task two", "g2", &json!([]), "core", &src_task_2, "todo")
        .unwrap();

    let src_h1 = db.source(&ctx("c-h1"), r_helper).unwrap();
    db.link_helper("h-sess-1", "helper-a", "m-h1", "mem1", &src_h1)
        .unwrap();
    let src_h2 = db.source(&ctx("c-h2"), r_helper).unwrap();
    db.link_helper("h-sess-2", "helper-a", "m-h2", "mem2", &src_h2)
        .unwrap();

    let src_both_t = db.source(&ctx("c-both-t"), r_both).unwrap();
    let both_task = db
        .create_task(
            "both task",
            "g3",
            &json!([]),
            "core",
            &src_both_t,
            "in_progress",
        )
        .unwrap();
    let src_both_h1 = db.source(&ctx("c-both-h1"), r_both).unwrap();
    db.link_helper("h-sess-3", "helper-a", "m-h3", "mem3", &src_both_h1)
        .unwrap();
    let src_both_h2 = db.source(&ctx("c-both-h2"), r_both).unwrap();
    db.link_helper("h-sess-4", "helper-a", "m-h4", "mem4", &src_both_h2)
        .unwrap();

    let ui = ReadOnlyLedger::open(&path).unwrap();
    let threads = ui.flow_threads().unwrap();
    assert_eq!(threads.len(), 3);
    let both_tid = format!("task:{}", both_task["id"].as_str().unwrap());
    let both_detail = ui.thread_workflow_detail(&both_tid).unwrap().unwrap();
    assert_eq!(both_detail.thread.id, "project:core");
    assert_eq!(both_detail.tasks.len(), 3);
    assert_eq!(both_detail.helpers.len(), 2);

    let dossier = ui
        .board_task_detail(both_task["id"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(dossier.sources.len(), 1);
    assert_eq!(dossier.sources[0].task_count, 1);
    assert_eq!(dossier.sources[0].helper_count, 2);

    // Legacy ledger missing tasks/task_chat_sources/chat_helpers/thread_meta/triggers must not error.
    let legacy_path = dir.path().join("legacy");
    let c = Connection::open(&legacy_path).unwrap();
    c.execute_batch(
        "CREATE TABLE chat_messages(seq INTEGER PRIMARY KEY AUTOINCREMENT,id TEXT NOT NULL UNIQUE,direction TEXT NOT NULL,text TEXT NOT NULL,reply_to TEXT,task_id TEXT,report_id TEXT,kind TEXT NOT NULL,created_at INTEGER NOT NULL,state TEXT NOT NULL,claim_session TEXT,claim_turn TEXT,call_id TEXT);
         INSERT INTO chat_messages(id,direction,text,kind,created_at,state) VALUES('0123456789abcdef0123456789abcdef','user','legacy req','input',1,'pending');",
    )
    .unwrap();
    drop(c);
    let legacy_ui = ReadOnlyLedger::open(&legacy_path).unwrap();
    let legacy_threads = legacy_ui.flow_threads().unwrap();
    assert_eq!(legacy_threads.len(), 1);
    assert_eq!(legacy_threads[0].kind, ThreadKind::Adhoc);
    assert!(legacy_threads[0].active);
}

#[test]
fn v7_threads_chronological_runs_dynamic_steps_and_project_vs_adhoc() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();

    let u1 = "10000000000000000000000000000001"; // Run #1: creates task t_calc + Worker + report
    let u2 = "10000000000000000000000000000002"; // Run #2: pure acceptance update on t_calc (NO Worker step!)
    let u3 = "10000000000000000000000000000003"; // Multi-task batch -> req:<u3> (Project)
    let u4 = "10000000000000000000000000000004"; // Helper Run #1 -> helper:h-sess-1 (Adhoc)
    let u5 = "10000000000000000000000000000005"; // Helper Run #2 in helper:h-sess-1 -> rotates to h-sess-2
    let u6 = "10000000000000000000000000000006"; // Direct Run #1 -> req:<u6> (Adhoc)
    let u7 = "10000000000000000000000000000007"; // Direct Run #2 in req:<u6>
    let u8 = "10000000000000000000000000000008"; // Custom thread "sprint-42"
    let u9 = "10000000000000000000000000000009"; // Custom thread "thread:sprint-42"
    let u10 = "1000000000000000000000000000000a"; // Active pending in task:<t_calc> -> in-place Run #3

    db.submit(u1, "Build calculator module").unwrap();
    db.submit(u2, "Looks good, approve and close").unwrap();
    db.submit(
        u3,
        "[Project: demo]\nCreate batch demo tasks\nsecond line details",
    )
    .unwrap();
    db.submit(u4, "Inspect codebase layout").unwrap();
    db.submit_in_thread(u5, "Follow up with fresh helper", Some("helper:h-sess-1"))
        .unwrap();
    db.submit(u6, "What is the release schedule?").unwrap();
    db.submit_in_thread(u7, "And what about hotfixes?", Some(&format!("req:{u6}")))
        .unwrap();
    db.submit_in_thread(u8, "Plan sprint tasks", Some("sprint-42"))
        .unwrap();
    db.submit_in_thread(u9, "Finalize sprint tasks", Some("thread:sprint-42"))
        .unwrap();

    db.claim(&ctx("claim-batch-1"), 16).unwrap();

    // u1 creates t_calc + Worker assignment + Worker report
    let t_calc = db
        .create_task(
            "Build calculator",
            "implement calc",
            &json!([]),
            "demo-calc",
            &db.source(&ctx("t-calc-create"), u1).unwrap(),
            "in_progress",
        )
        .unwrap();
    let t_calc_id = t_calc["id"].as_str().unwrap().to_owned();
    let a_calc = db
        .create_assignment(
            &t_calc_id,
            "worker-a",
            &db.source(&ctx("a-calc-create"), u1).unwrap(),
            "implement calc",
        )
        .unwrap();
    let a_calc_id = a_calc["id"].as_str().unwrap().to_owned();
    let create_eff = db.claim_effect("owner").unwrap();
    db.bind_assignment(
        &a_calc_id,
        "w-sess-calc",
        create_eff["id"].as_str(),
        Some("owner"),
    )
    .unwrap();
    let send_eff = db.claim_effect("owner").unwrap();
    let binding = db
        .report_binding(
            &a_calc_id,
            send_eff["payload"]["host_request_id"].as_str().unwrap(),
        )
        .unwrap();
    db.finish_effect(
        send_eff["id"].as_str().unwrap(),
        "owner",
        "sent",
        &json!({}),
    )
    .unwrap();
    let rep_calc = db
        .add_report(
            "w-sess-calc",
            "wturn-1",
            "wcall-1",
            "ready",
            "Calculator implemented and tested",
            &json!(["pytest: 12 passed"]),
            Some("Ready for approval"),
            &binding,
            true,
        )
        .unwrap();
    let rep_calc_id = rep_calc["id"].as_str().unwrap().to_owned();

    // u2 only approves & closes t_calc (no assignment dispatch, no new report)
    db.update_task(
        &t_calc_id,
        &json!({"status": "done"}),
        &db.source(&ctx("t-calc-update"), u2).unwrap(),
    )
    .unwrap();

    // u3 creates two tasks in scope "demo"
    db.create_task(
        "Demo A",
        "goal a",
        &json!([]),
        "demo",
        &db.source(&ctx("t-demo-a"), u3).unwrap(),
        "todo",
    )
    .unwrap();
    db.create_task(
        "Demo B",
        "goal b",
        &json!([]),
        "demo",
        &db.source(&ctx("t-demo-b"), u3).unwrap(),
        "todo",
    )
    .unwrap();

    // u4 links helper h-sess-1, u5 rotates to helper h-sess-2 inside the SAME thread
    db.link_helper(
        "h-sess-1",
        "helper-agent",
        "h-msg-1",
        "scout",
        &db.source(&ctx("h-link-1"), u4).unwrap(),
    )
    .unwrap();
    db.link_helper(
        "h-sess-2",
        "helper-agent",
        "h-msg-2",
        "scout",
        &db.source(&ctx("h-link-2"), u5).unwrap(),
    )
    .unwrap();

    // Reply & finish u1..u9
    for (idx, mid) in [u1, u2, u3, u4, u5, u6, u7, u8, u9].iter().enumerate() {
        db.reply(
            &ctx(&format!("reply-{idx}")),
            mid,
            &format!("reply for {idx}"),
            if idx == 0 { "ack" } else { "answer" },
            None,
            None,
            None,
        )
        .unwrap();
        db.finish(&ctx(&format!("finish-{idx}")), mid).unwrap();
    }

    db.enqueue_report(&rep_calc_id, "worker ready", Some(u1), Some(&t_calc_id))
        .unwrap();
    db.enqueue_helper("helper-res-1", "scout found 3 files", u4)
        .unwrap();
    db.helper_returned("h-sess-1", "res-1").unwrap();
    db.enqueue_helper("helper-res-2", "scout confirmed fix", u5)
        .unwrap();
    db.helper_returned("h-sess-2", "res-2").unwrap();
    db.claim(&ctx("claim-reports"), 8).unwrap();
    db.reply(
        &ctx("reply-rep-calc"),
        &format!("report-{rep_calc_id}"),
        "calculator report summarized",
        "answer",
        Some(&t_calc_id),
        Some(&rep_calc_id),
        None,
    )
    .unwrap();
    db.finish(&ctx("finish-rep-calc"), &format!("report-{rep_calc_id}"))
        .unwrap();
    db.finish(&ctx("finish-helper-res"), "report-helper-res-1")
        .unwrap();
    db.finish(&ctx("finish-helper-res-2"), "report-helper-res-2")
        .unwrap();

    // Submit u10 as pending with explicit thread_id targeting t_calc -> appends in-place as Run #3
    db.submit_in_thread(
        u10,
        "[Project: demo-calc]\nPending follow-up question",
        Some(&format!("task:{t_calc_id}")),
    )
    .unwrap();

    let ui = ReadOnlyLedger::open(&path).unwrap();
    let threads = ui.flow_threads().unwrap();
    assert!(!threads.iter().any(|t| t.id.starts_with("active:")));

    // Active Project thread (with in-place pending Run #3) must be sorted first and never have an expiry.
    let calc_tid = "project:demo-calc".to_owned();
    let calc_alias = format!("task:{t_calc_id}");
    assert_eq!(threads[0].id, calc_tid);
    assert!(threads[0].active);
    assert_eq!(threads[0].kind, ThreadKind::Project);
    assert_eq!(threads[0].status, "pending");
    assert_eq!(threads[0].title, "demo-calc");
    assert_eq!(threads[0].scope.as_deref(), Some("demo-calc"));
    assert_eq!(threads[0].expires_at, None);

    let by_id: std::collections::HashMap<&str, _> =
        threads.iter().map(|t| (t.id.as_str(), t)).collect();

    // 1. Single-task Project thread: Run #1 has Worker+Report, Run #2 is pure acceptance, Run #3 is in-place pending
    let calc_row = by_id[calc_tid.as_str()];
    assert_eq!(calc_row.kind, ThreadKind::Project);
    assert_eq!(calc_row.title, "demo-calc");
    assert_eq!(calc_row.scope.as_deref(), Some("demo-calc"));
    assert_eq!(calc_row.status, "pending");
    assert!(calc_row.active);
    assert_eq!(calc_row.expires_at, None);
    assert_eq!(calc_row.executor_label, "Worker");
    assert_eq!(
        calc_row.primary_task_id.as_deref(),
        Some(t_calc_id.as_str())
    );
    assert_eq!(
        calc_row.primary_worker_id.as_deref(),
        Some(a_calc_id.as_str())
    );
    assert_eq!(
        calc_row.primary_worker_session_id.as_deref(),
        Some("w-sess-calc")
    );
    assert_eq!(calc_row.run_count, 3);
    assert_eq!(calc_row.report_count, 1);
    assert_eq!(calc_row.first_user_seq, 1);
    assert_eq!(calc_row.last_user_seq, 10);
    assert_eq!(calc_row.latest_request_id, u10);
    assert_eq!(
        calc_row.request_ids,
        vec![u1.to_owned(), u2.to_owned(), u10.to_owned()]
    );

    let calc_detail = ui.thread_workflow_detail(&calc_alias).unwrap().unwrap();
    assert_eq!(calc_detail.thread.id, calc_tid);
    assert_eq!(calc_detail.triggers.len(), 1);
    assert_eq!(calc_detail.triggers[0].id, "manual");
    assert_eq!(calc_detail.triggers[0].kind, "manual");
    assert!(calc_detail.task_dossier.is_some());
    assert_eq!(calc_detail.runs.len(), 3);
    assert_eq!(calc_detail.runs[0].run_seq, 1);
    assert_eq!(calc_detail.runs[0].request_id, u1);
    assert_eq!(calc_detail.runs[1].run_seq, 2);
    assert_eq!(calc_detail.runs[1].request_id, u2);
    assert_eq!(calc_detail.runs[2].run_seq, 3);
    assert_eq!(calc_detail.runs[2].request_id, u10);
    assert_eq!(calc_detail.runs[2].status, "running");
    let run1_stages: Vec<StepStage> = calc_detail.runs[0].steps.iter().map(|s| s.stage).collect();
    assert_eq!(
        run1_stages,
        vec![
            StepStage::Trigger,
            StepStage::Route,
            StepStage::Execute,
            StepStage::Report,
            StepStage::Deliver,
        ]
    );
    assert!(calc_detail.runs[0].steps[1].is_ack);
    assert!(!calc_detail.runs[0].steps[4].is_ack);
    assert_eq!(calc_detail.runs[0].steps[1].target_kind, "router");
    assert_eq!(
        calc_detail.runs[0].steps[1].target_ref.as_deref(),
        Some("turn")
    );
    assert_eq!(calc_detail.runs[0].steps[2].target_kind, "worker");
    assert_eq!(
        calc_detail.runs[0].steps[2].target_ref.as_deref(),
        Some("w-sess-calc")
    );
    assert_eq!(
        calc_detail.runs[0].steps[2].secondary_ref.as_deref(),
        Some(a_calc_id.as_str())
    );
    assert_eq!(calc_detail.runs[0].steps[3].target_kind, "report");
    assert_eq!(
        calc_detail.runs[0].steps[3].target_ref.as_deref(),
        Some(rep_calc_id.as_str())
    );
    assert!(
        calc_detail.runs[0].steps[3]
            .detail_text
            .as_deref()
            .unwrap()
            .contains("pytest: 12 passed")
    );
    // Run #2 must NOT duplicate Run #1's Worker or Report!
    let run2_stages: Vec<StepStage> = calc_detail.runs[1].steps.iter().map(|s| s.stage).collect();
    assert_eq!(
        run2_stages,
        vec![StepStage::Trigger, StepStage::Route, StepStage::Deliver]
    );
    // Run #3 is the live in-place pending follow-up with Trigger + pending Route
    let run3_stages: Vec<StepStage> = calc_detail.runs[2].steps.iter().map(|s| s.stage).collect();
    assert_eq!(run3_stages, vec![StepStage::Trigger, StepStage::Route]);
    assert_eq!(calc_detail.runs[2].steps[0].target_kind, "chat");
    assert_eq!(
        calc_detail.runs[2].steps[0].target_ref.as_deref(),
        Some(u10)
    );
    assert_eq!(calc_detail.runs[2].steps[1].status, "pending");
    assert_eq!(calc_detail.runs[2].steps[1].summary, "Queued for Router…");

    // 2. Multi-task batch request (u3 -> project:demo, with req:<u3> alias)
    let batch_tid = "project:demo".to_owned();
    let batch_alias = format!("req:{u3}");
    let batch_row = by_id[batch_tid.as_str()];
    assert_eq!(batch_row.kind, ThreadKind::Project);
    assert_eq!(batch_row.title, "demo");
    assert_eq!(batch_row.scope.as_deref(), Some("demo"));
    assert_eq!(batch_row.expires_at, None);
    assert!(batch_row.primary_task_id.is_some());
    let batch_detail = ui.thread_workflow_detail(&batch_alias).unwrap().unwrap();
    assert_eq!(batch_detail.thread.id, batch_tid);
    assert_eq!(batch_detail.tasks.len(), 2);

    // 3. Helper rotation inside the same Thread (u4 -> h-sess-1, u5 -> h-sess-2)
    let helper_row = by_id["helper:h-sess-1"];
    assert_eq!(helper_row.kind, ThreadKind::Adhoc);
    assert_eq!(helper_row.executor_label, "Helper·mem");
    assert_eq!(helper_row.title, "scout · Inspect codebase layout");
    assert_eq!(helper_row.status, "returned");
    assert_eq!(
        helper_row.primary_helper_session_id.as_deref(),
        Some("h-sess-2")
    );
    assert_eq!(helper_row.run_count, 2);
    assert_eq!(helper_row.report_count, 2);
    assert_eq!(helper_row.request_ids, vec![u4.to_owned(), u5.to_owned()]);
    let ttl_ms = adhoc_retention_ttl_ms();
    if ttl_ms > 0 {
        assert_eq!(helper_row.expires_at, Some(helper_row.updated_at + ttl_ms));
    }
    let helper_detail = ui
        .thread_workflow_detail("helper:h-sess-1")
        .unwrap()
        .unwrap();
    assert_eq!(helper_detail.helpers.len(), 2);
    assert_eq!(helper_detail.helpers[0].session_id, "h-sess-2");
    assert_eq!(helper_detail.helpers[1].session_id, "h-sess-1");
    assert_eq!(helper_detail.runs.len(), 2);
    assert_eq!(
        helper_detail.runs[0].steps[2].target_ref.as_deref(),
        Some("h-sess-1")
    );
    assert_eq!(
        helper_detail.runs[1].steps[2].target_ref.as_deref(),
        Some("h-sess-2")
    );

    // 4. Direct + explicit req:<root> continuation (u6 + u7 -> req:<u6>, dynamic 3-step runs)
    let direct_tid = format!("req:{u6}");
    let direct_row = by_id[direct_tid.as_str()];
    assert_eq!(direct_row.kind, ThreadKind::Adhoc);
    assert_eq!(direct_row.executor_label, "Direct");
    assert_eq!(direct_row.title, "What is the release schedule?");
    assert_eq!(direct_row.status, "handled");
    assert_eq!(direct_row.run_count, 2);
    assert_eq!(direct_row.latest_request_id, u7);
    assert_eq!(direct_row.request_ids, vec![u6.to_owned(), u7.to_owned()]);
    let direct_detail = ui.thread_workflow_detail(&direct_tid).unwrap().unwrap();
    for run in &direct_detail.runs {
        let st: Vec<StepStage> = run.steps.iter().map(|s| s.stage).collect();
        assert_eq!(
            st,
            vec![StepStage::Trigger, StepStage::Route, StepStage::Deliver]
        );
    }

    // 5. Custom thread_id normalization ("sprint-42" & "thread:sprint-42" -> "thread:sprint-42")
    let custom_row = by_id["thread:sprint-42"];
    assert_eq!(custom_row.kind, ThreadKind::Adhoc);
    assert_eq!(custom_row.run_count, 2);
    assert_eq!(custom_row.request_ids, vec![u8.to_owned(), u9.to_owned()]);

    // 6. Unknown thread ID returns None
    assert!(
        ui.thread_workflow_detail("req:does-not-exist")
            .unwrap()
            .is_none()
    );
}

#[test]
fn v7_pin_promote_and_prune_expired_adhoc_protections() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    let backend = Arc::new(Backend::default());
    let _server = ChatIpcServer::start(db.clone(), backend).unwrap();
    let client = ChatClient::new(&path);

    let u_exp_direct = "40000000000000000000000000000001";
    let u_exp_helper = "40000000000000000000000000000002";
    let u_project = "40000000000000000000000000000003";
    let u_promoted = "40000000000000000000000000000004";
    let u_pinned = "40000000000000000000000000000005";
    let u_active = "40000000000000000000000000000006";
    let u_needs_you = "40000000000000000000000000000007";
    let u_trigger = "40000000000000000000000000000008";

    for (id, body) in [
        (u_exp_direct, "old direct"),
        (u_exp_helper, "old helper"),
        (u_project, "project work"),
        (u_promoted, "promoted adhoc"),
        (u_pinned, "pinned adhoc"),
        (u_needs_you, "unknown helper"),
        (u_trigger, "cron monitored"),
    ] {
        db.submit(id, body).unwrap();
    }
    db.claim(&ctx("claim-prune"), 16).unwrap();

    let proj_task = db
        .create_task(
            "Keep me",
            "never prune",
            &json!([]),
            "core",
            &db.source(&ctx("t-keep"), u_project).unwrap(),
            "done",
        )
        .unwrap();
    let proj_tid = proj_task["id"].as_str().unwrap().to_owned();
    db.link_helper(
        "h-exp",
        "helper-a",
        "hm-exp",
        "scout",
        &db.source(&ctx("h-exp"), u_exp_helper).unwrap(),
    )
    .unwrap();
    db.link_helper(
        "h-unk",
        "helper-a",
        "hm-unk",
        "scout",
        &db.source(&ctx("h-unk"), u_needs_you).unwrap(),
    )
    .unwrap();

    for (idx, mid) in [
        u_exp_direct,
        u_exp_helper,
        u_project,
        u_promoted,
        u_pinned,
        u_needs_you,
        u_trigger,
    ]
    .iter()
    .enumerate()
    {
        db.reply(
            &ctx(&format!("rep-{idx}")),
            mid,
            "ok",
            "answer",
            None,
            None,
            None,
        )
        .unwrap();
        db.finish(&ctx(&format!("fin-{idx}")), mid).unwrap();
    }
    db.enqueue_helper("helper-exp-res", "done", u_exp_helper)
        .unwrap();
    db.helper_returned("h-exp", "exp-res").unwrap();
    // Put h-unk into unknown -> needs_you protection
    db.recover().unwrap();
    // Submit u_active as pending -> active protection
    db.submit(u_active, "still pending").unwrap();

    // Backdate all rows to t = 1_000 so everything is old relative to now_ms
    db.with_db(|c| {
        c.execute_batch(
            "UPDATE chat_messages SET created_at=1000;
             UPDATE tasks SET created_at=1000, updated_at=1000;
             UPDATE chat_helpers SET created_at=1000;",
        )
        .map_err(|e| e.to_string())
    })
    .unwrap();

    // IPC pin & promote round-trip + validation
    let pinned_tid = format!("req:{u_pinned}");
    let promoted_tid = format!("req:{u_promoted}");
    let trigger_tid = format!("req:{u_trigger}");
    assert!(client.pin_thread(&pinned_tid, true).unwrap());
    assert!(client.promote_thread(&promoted_tid, "   ").is_err());
    assert!(
        client
            .promote_thread(&promoted_tid, &"s".repeat(129))
            .is_err()
    );
    let prom_res = client.promote_thread(&promoted_tid, "ops-proj").unwrap();
    assert_eq!(prom_res["thread_id"], "project:ops-proj");
    assert_eq!(prom_res["promoted_scope"], "ops-proj");

    // Attach enabled cron trigger to u_trigger
    db.with_db(|c| {
        c.execute(
            "INSERT INTO triggers(id,thread_id,kind,label,spec_json,enabled,next_run_at,last_fired_at,last_status,created_at,updated_at)
             VALUES('tr-1',?1,'cron','Hourly check','{\"cron\":\"0 * * * *\"}',1,5000,1000,'ok',1000,1000)",
            [&trigger_tid],
        )
        .map_err(|e| e.to_string())
    })
    .unwrap();

    let ttl = 10_000i64;
    assert_eq!(db.prune_expired_adhoc_threads(100_000, 0).unwrap(), 0);
    assert_eq!(db.prune_expired_adhoc_threads(5_000, ttl).unwrap(), 0);

    // First expiry pass at t = 12_000: soft-archives ONLY u_exp_direct and u_exp_helper
    assert_eq!(db.prune_expired_adhoc_threads(12_000, ttl).unwrap(), 2);
    let ui = ReadOnlyLedger::open(&path).unwrap();
    let visible: std::collections::HashMap<String, _> = ui
        .flow_threads()
        .unwrap()
        .into_iter()
        .map(|t| (t.id.clone(), t))
        .collect();
    assert!(!visible.contains_key(&format!("req:{u_exp_direct}")));
    assert!(!visible.contains_key("helper:h-exp"));
    assert!(visible.contains_key("project:core"));
    assert_eq!(visible["project:ops-proj"].kind, ThreadKind::Project);
    assert_eq!(
        visible["project:ops-proj"].scope.as_deref(),
        Some("ops-proj")
    );
    assert_eq!(visible["project:ops-proj"].expires_at, None);
    assert!(visible[&pinned_tid].pinned);
    assert_eq!(visible[&pinned_tid].expires_at, None);
    assert!(visible[&format!("req:{u_active}")].active);
    assert!(visible["helper:h-unk"].needs_you);
    assert_eq!(visible[&trigger_tid].trigger_kind, "cron");
    assert_eq!(visible[&trigger_tid].expires_at, None);

    // Still within 2*ttl -> no physical cleanup yet
    assert_eq!(db.prune_expired_adhoc_threads(18_000, ttl).unwrap(), 0);
    assert!(!db.get_helper("h-exp").unwrap().is_null());

    // Second expiry pass at t = 23_000 (>= archived_at + ttl): physically purges chat_helpers & thread_meta
    assert_eq!(db.prune_expired_adhoc_threads(23_000, ttl).unwrap(), 2);
    assert!(db.get_helper("h-exp").unwrap().is_null());
    assert!(!db.get_helper("h-unk").unwrap().is_null());
    assert_eq!(db.get_task(&proj_tid).unwrap()["id"], proj_tid);

    // Purged Ad-hoc threads must NOT resurrect in default or archived thread lists, and a 3rd prune is a no-op.
    let ui_after = ReadOnlyLedger::open(&path).unwrap();
    for list in [
        ui_after.flow_threads().unwrap(),
        ui_after.flow_threads_with_options(true).unwrap(),
    ] {
        assert!(
            !list.iter().any(|t| {
                t.id == format!("req:{u_exp_direct}")
                    || t.id == format!("req:{u_exp_helper}")
                    || t.id == "helper:h-exp"
                    || t.request_ids
                        .iter()
                        .any(|r| r == u_exp_direct || r == u_exp_helper)
            }),
            "purged ad-hoc threads resurrected: {list:#?}"
        );
    }
    assert_eq!(db.prune_expired_adhoc_threads(35_000, ttl).unwrap(), 0);
}

#[test]
fn submit_in_thread_validation_idempotency_and_ipc_round_trip() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    let backend = Arc::new(Backend::default());
    let _server = ChatIpcServer::start(db.clone(), backend.clone()).unwrap();
    let client = ChatClient::new(&path);

    let m1 = "20000000000000000000000000000001";
    let m2 = "20000000000000000000000000000002";
    let m3 = "20000000000000000000000000000003";
    let m4 = "20000000000000000000000000000004";
    let m5 = "20000000000000000000000000000005";

    // Overlong thread_id rejected (> 136 bytes: "project:" + 128-byte scope)
    let too_long = "t".repeat(137);
    let err = db
        .submit_in_thread(m1, "hello", Some(&too_long))
        .unwrap_err();
    assert!(err.contains("invalid thread_id"), "unexpected err: {err}");

    // Whitespace-only thread_id normalized to None
    let blank_row = db
        .submit_in_thread(m1, "blank thread", Some("   "))
        .unwrap();
    assert!(blank_row["thread_id"].is_null());
    // Idempotent retry with None succeeds, different thread_id fails
    assert_eq!(db.submit(m1, "blank thread").unwrap()["id"], m1);
    assert!(
        db.submit_in_thread(m1, "blank thread", Some("req:other"))
            .is_err()
    );

    // IPC submit_in_thread trims & persists thread_id
    let ipc_row = client
        .submit_in_thread(m2, "follow up", Some("  task:abc123  "))
        .unwrap();
    assert_eq!(ipc_row["thread_id"], "task:abc123");
    assert_eq!(
        client
            .submit_in_thread(m2, "follow up", Some("task:abc123"))
            .unwrap()["id"],
        m2
    );
    assert!(
        client
            .submit_in_thread(m2, "follow up", Some("task:different"))
            .is_err()
    );

    // IPC legacy submit (without thread_id) continues to work
    let plain = client.submit(m3, "plain ipc submit").unwrap();
    assert!(plain["thread_id"].is_null());

    // Raw IPC frame omitting thread_id on submit & including thread_id on send_agent(router)
    let descriptor: Value =
        serde_json::from_slice(&fs::read(dir.path().join("ledger.chat.json")).unwrap()).unwrap();
    let port = descriptor["port"].as_u64().unwrap() as u16;
    let token = descriptor["token"].as_str().unwrap();
    let send_raw = |payload: Value| -> Value {
        use std::io::{Read, Write};
        use std::net::{Ipv4Addr, TcpStream};
        let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port)).unwrap();
        let body = serde_json::to_vec(&payload).unwrap();
        stream
            .write_all(&(body.len() as u32).to_be_bytes())
            .unwrap();
        stream.write_all(&body).unwrap();
        let mut hdr = [0u8; 4];
        stream.read_exact(&mut hdr).unwrap();
        let mut buf = vec![0u8; u32::from_be_bytes(hdr) as usize];
        stream.read_exact(&mut buf).unwrap();
        serde_json::from_slice(&buf).unwrap()
    };
    let raw_reply = send_raw(json!({
        "token": token,
        "method": "send_agent",
        "params": {
            "target_kind": "router",
            "target_id": "router",
            "message_id": m4,
            "text": "routed in thread",
            "thread_id": "req:root-99"
        }
    }));
    assert_eq!(raw_reply["ok"], true);
    assert_eq!(raw_reply["result"]["thread_id"], "req:root-99");
    let raw_legacy_submit = send_raw(json!({
        "token": token,
        "method": "submit",
        "params": {
            "message_id": m5,
            "text": "legacy submit without thread_id"
        }
    }));
    assert_eq!(raw_legacy_submit["ok"], true);
    assert!(raw_legacy_submit["result"]["thread_id"].is_null());

    let ui = ReadOnlyLedger::open(&path).unwrap();
    assert_eq!(ui.flow_threads().unwrap().len(), 5);
    assert!(db.chat_get(m1).unwrap()["thread_id"].is_null());
    assert_eq!(db.chat_get(m2).unwrap()["thread_id"], "task:abc123");
    assert!(db.chat_get(m3).unwrap()["thread_id"].is_null());
    assert_eq!(db.chat_get(m4).unwrap()["thread_id"], "req:root-99");
    assert!(db.chat_get(m5).unwrap()["thread_id"].is_null());
}

#[test]
fn legacy_read_only_without_thread_id_column_and_migration() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("legacy_no_thread");
    let c = Connection::open(&path).unwrap();
    c.execute_batch(
        "CREATE TABLE chat_messages(
            seq INTEGER PRIMARY KEY AUTOINCREMENT,
            id TEXT NOT NULL UNIQUE,
            direction TEXT NOT NULL,
            text TEXT NOT NULL,
            reply_to TEXT,
            task_id TEXT,
            report_id TEXT,
            kind TEXT NOT NULL,
            created_at INTEGER NOT NULL,
            state TEXT NOT NULL,
            claim_session TEXT,
            claim_turn TEXT,
            call_id TEXT
        );
        INSERT INTO chat_messages(id,direction,text,kind,created_at,state)
            VALUES('30000000000000000000000000000001','user','older handled','input',10,'handled');
        INSERT INTO chat_messages(id,direction,text,reply_to,kind,created_at,state)
            VALUES('r1','reply','older reply','30000000000000000000000000000001','answer',15,'handled');
        INSERT INTO chat_messages(id,direction,text,kind,created_at,state)
            VALUES('30000000000000000000000000000002','user','live pending','input',20,'pending');",
    )
    .unwrap();
    drop(c);

    let bytes_before = fs::read(&path).unwrap();
    let ui = ReadOnlyLedger::open(&path).unwrap();

    let threads = ui.flow_threads().unwrap();
    assert_eq!(threads.len(), 2);
    assert_eq!(threads[0].id, "req:30000000000000000000000000000002");
    assert!(threads[0].active);
    assert_eq!(threads[0].kind, ThreadKind::Adhoc);
    assert_eq!(threads[1].id, "req:30000000000000000000000000000001");
    assert_eq!(threads[1].kind, ThreadKind::Adhoc);
    assert_eq!(threads[1].run_count, 1);
    assert_eq!(threads[1].updated_at, 15);

    let detail = ui
        .thread_workflow_detail("req:30000000000000000000000000000001")
        .unwrap()
        .unwrap();
    assert_eq!(detail.runs.len(), 1);
    assert!(detail.tasks.is_empty());
    assert!(detail.helpers.is_empty());
    assert_eq!(
        detail.runs[0].steps.last().unwrap().stage,
        StepStage::Deliver
    );
    assert_eq!(
        detail.runs[0].steps.last().unwrap().target_ref.as_deref(),
        Some("r1")
    );
    drop(ui);
    assert_eq!(bytes_before, fs::read(&path).unwrap());

    // Atomic migration via Store::open adds thread_id column, chat_by_thread index, thread_meta, and triggers.
    let db = Store::open(&path).unwrap();
    let added = db
        .submit_in_thread(
            "30000000000000000000000000000003",
            "post-migration",
            Some("req:30000000000000000000000000000001"),
        )
        .unwrap();
    assert_eq!(added["thread_id"], "req:30000000000000000000000000000001");
    let has_v7_schema: (bool, bool, bool) = db
        .with_db(|c| {
            let idx: bool = c
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='index' AND name='chat_by_thread')",
                    [],
                    |r| r.get(0),
                )
                .map_err(|e| e.to_string())?;
            let meta: bool = c
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='thread_meta')",
                    [],
                    |r| r.get(0),
                )
                .map_err(|e| e.to_string())?;
            let trig: bool = c
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='triggers')",
                    [],
                    |r| r.get(0),
                )
                .map_err(|e| e.to_string())?;
            Ok((idx, meta, trig))
        })
        .unwrap();
    assert_eq!(has_v7_schema, (true, true, true));
}

#[test]
fn v8_inplace_run_in_project_thread_never_creates_ghost_or_flips_to_adhoc() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();

    let u_single_1 = "50000000000000000000000000000001";
    let u_single_2 = "50000000000000000000000000000002";
    let u_multi_1 = "50000000000000000000000000000003";
    let u_multi_2 = "50000000000000000000000000000004";
    let u_proj_new = "50000000000000000000000000000005";
    let u_adhoc_new = "50000000000000000000000000000006";
    let u_adhoc_upgrade = "50000000000000000000000000000007";

    // 1. Create two completed Project Threads: single-task (task:<id>) and multi-task (req:<id>).
    db.submit(u_single_1, "[Project: proj-one]\nImplement cache layer")
        .unwrap();
    db.submit(u_multi_1, "[Project: proj-two]\nSplit backend services")
        .unwrap();
    db.claim(&ctx("claim-r1"), 8).unwrap();

    let t_single = db
        .create_task(
            "Cache layer",
            "implement cache",
            &json!([]),
            "proj-one",
            &db.source(&ctx("t-single"), u_single_1).unwrap(),
            "done",
        )
        .unwrap();
    let single_tid = format!("task:{}", t_single["id"].as_str().unwrap());

    db.create_task(
        "Service A",
        "split service a",
        &json!([]),
        "proj-two",
        &db.source(&ctx("t-multi-a"), u_multi_1).unwrap(),
        "done",
    )
    .unwrap();
    db.create_task(
        "Service B",
        "split service b",
        &json!([]),
        "proj-two",
        &db.source(&ctx("t-multi-b"), u_multi_1).unwrap(),
        "done",
    )
    .unwrap();
    let multi_tid = format!("req:{u_multi_1}");

    db.reply(
        &ctx("rep-s1"),
        u_single_1,
        "Cache layer completed.",
        "answer",
        Some(t_single["id"].as_str().unwrap()),
        None,
        None,
    )
    .unwrap();
    db.finish(&ctx("fin-s1"), u_single_1).unwrap();
    db.reply(
        &ctx("rep-m1"),
        u_multi_1,
        "Both services split and verified.",
        "answer",
        None,
        None,
        None,
    )
    .unwrap();
    db.finish(&ctx("fin-m1"), u_multi_1).unwrap();

    let ui = ReadOnlyLedger::open(&path).unwrap();
    assert_eq!(ui.flow_threads().unwrap().len(), 2);

    // 2. Continue both Project Threads via submit_in_thread (including >200-char prompt & plain follow-up).
    let long_prompt = format!(
        "[Project: proj-one]\nFollow-up verification with detailed checklist:\n{}",
        "verify-cache-invalidation-edge-case ".repeat(8)
    );
    assert!(long_prompt.chars().count() > 200);
    let plain_multi_followup = "Can you summarize the rollout order without opening new tasks?";
    db.submit_in_thread(u_single_2, &long_prompt, Some(&single_tid))
        .unwrap();
    db.submit_in_thread(u_multi_2, plain_multi_followup, Some(&multi_tid))
        .unwrap();

    // Phase A: pending -> zero ghost buckets, ThreadKind stays Project, scope intact, Run #2 appended in-place.
    let threads_pending = ui.flow_threads().unwrap();
    assert_eq!(threads_pending.len(), 2);
    assert!(!threads_pending.iter().any(|t| t.id.starts_with("active:")));
    for (alias_tid, canon_tid, expected_scope, req1, req2, expected_text) in [
        (
            single_tid.as_str(),
            "project:proj-one",
            "proj-one",
            u_single_1,
            u_single_2,
            long_prompt.as_str(),
        ),
        (
            multi_tid.as_str(),
            "project:proj-two",
            "proj-two",
            u_multi_1,
            u_multi_2,
            plain_multi_followup,
        ),
    ] {
        let row = threads_pending.iter().find(|t| t.id == canon_tid).unwrap();
        assert_eq!(row.kind, ThreadKind::Project);
        assert_eq!(row.scope.as_deref(), Some(expected_scope));
        assert!(row.active);
        assert_eq!(row.status, "pending");
        assert_eq!(row.run_count, 2);
        assert_eq!(row.expires_at, None);

        let detail = ui.thread_workflow_detail(alias_tid).unwrap().unwrap();
        assert_eq!(detail.thread.id, canon_tid);
        assert_eq!(detail.runs.len(), 2);
        assert_eq!(detail.runs[0].run_seq, 1);
        assert_eq!(detail.runs[0].request_id, req1);
        assert_eq!(detail.runs[1].run_seq, 2);
        assert_eq!(detail.runs[1].request_id, req2);
        assert_eq!(detail.runs[1].status, "running");
        assert_eq!(detail.runs[1].steps.len(), 2);
        assert_eq!(detail.runs[1].steps[0].stage, StepStage::Trigger);
        assert_eq!(detail.runs[1].steps[0].status, "done");
        assert_eq!(detail.runs[1].steps[0].target_kind, "chat");
        assert_eq!(detail.runs[1].steps[0].target_ref.as_deref(), Some(req2));
        assert_eq!(
            detail.runs[1].steps[0].detail_text.as_deref(),
            Some(expected_text)
        );
        assert_eq!(detail.runs[1].steps[1].stage, StepStage::Route);
        assert_eq!(detail.runs[1].steps[1].status, "pending");
        assert_eq!(detail.runs[1].steps[1].summary, "Queued for Router…");
        assert_eq!(detail.runs[1].steps[1].target_kind, "router");
        assert_eq!(detail.runs[1].steps[1].target_ref, None);
    }

    // Phase B: claimed -> still 2 threads, no ghost bucket, Route step live with claim_turn.
    db.claim(&ctx("claim-r2"), 8).unwrap();
    let threads_claimed = ui.flow_threads().unwrap();
    assert_eq!(threads_claimed.len(), 2);
    assert!(!threads_claimed.iter().any(|t| t.id.starts_with("active:")));
    for (alias_tid, canon_tid, expected_scope) in [
        (single_tid.as_str(), "project:proj-one", "proj-one"),
        (multi_tid.as_str(), "project:proj-two", "proj-two"),
    ] {
        let row = threads_claimed.iter().find(|t| t.id == canon_tid).unwrap();
        assert_eq!(row.kind, ThreadKind::Project);
        assert_eq!(row.scope.as_deref(), Some(expected_scope));
        assert!(row.active);
        assert_eq!(row.status, "claimed");
        assert_eq!(row.run_count, 2);

        let detail = ui.thread_workflow_detail(alias_tid).unwrap().unwrap();
        assert_eq!(detail.runs.len(), 2);
        assert_eq!(detail.runs[1].steps[1].stage, StepStage::Route);
        assert_eq!(detail.runs[1].steps[1].status, "running");
        assert_eq!(detail.runs[1].steps[1].summary, "Router routing…");
        assert_eq!(detail.runs[1].steps[1].target_kind, "router");
        assert_eq!(detail.runs[1].steps[1].target_ref.as_deref(), Some("turn"));
    }

    // Phase C: handled via direct Router reply (no new task created) -> stays Project, full Markdown preserved.
    let long_reply = format!(
        "## Verification Summary\n\nAll invariants hold:\n{}",
        "- Verified cache eviction and consistency window across shards.\n".repeat(5)
    );
    assert!(long_reply.chars().count() > 220);
    db.reply(
        &ctx("rep-s2"),
        u_single_2,
        &long_reply,
        "answer",
        None,
        None,
        None,
    )
    .unwrap();
    db.finish(&ctx("fin-s2"), u_single_2).unwrap();
    db.reply(
        &ctx("rep-m2"),
        u_multi_2,
        "Deploy Service A first, then Service B.",
        "answer",
        None,
        None,
        None,
    )
    .unwrap();
    db.finish(&ctx("fin-m2"), u_multi_2).unwrap();

    let threads_handled = ui.flow_threads().unwrap();
    assert_eq!(threads_handled.len(), 2);
    assert!(!threads_handled.iter().any(|t| t.id.starts_with("active:")));
    for (canon_tid, expected_scope) in [
        ("project:proj-one", "proj-one"),
        ("project:proj-two", "proj-two"),
    ] {
        let row = threads_handled.iter().find(|t| t.id == canon_tid).unwrap();
        assert_eq!(row.kind, ThreadKind::Project);
        assert_eq!(row.scope.as_deref(), Some(expected_scope));
        assert!(!row.active);
        assert_eq!(row.status, "done");
        assert_eq!(row.run_count, 2);
        assert_eq!(row.expires_at, None);
    }
    let single_detail = ui.thread_workflow_detail(&single_tid).unwrap().unwrap();
    assert_eq!(single_detail.runs.len(), 2);
    assert_eq!(single_detail.runs[0].run_seq, 1);
    assert_eq!(single_detail.runs[1].run_seq, 2);
    assert_eq!(single_detail.runs[1].status, "done");
    let deliver_step = single_detail.runs[1].steps.last().unwrap();
    assert_eq!(deliver_step.stage, StepStage::Deliver);
    assert_eq!(
        deliver_step.detail_text.as_deref(),
        Some(long_reply.as_str())
    );

    // 3. Brand-new [Project: alpha] message in pending state uses canonical project:alpha and ThreadKind::Project.
    db.submit(u_proj_new, "[Project: alpha]\nOutline migration plan")
        .unwrap();
    let proj_new_tid = format!("req:{u_proj_new}");
    let threads_with_proj = ui.flow_threads().unwrap();
    assert_eq!(threads_with_proj.len(), 3);
    assert!(
        !threads_with_proj
            .iter()
            .any(|t| t.id.starts_with("active:"))
    );
    let proj_new_row = threads_with_proj
        .iter()
        .find(|t| t.id == "project:alpha")
        .unwrap();
    assert_eq!(proj_new_row.kind, ThreadKind::Project);
    assert_eq!(proj_new_row.scope.as_deref(), Some("alpha"));
    assert!(proj_new_row.active);
    assert_eq!(proj_new_row.status, "pending");
    assert_eq!(proj_new_row.expires_at, None);
    // Legacy active:<mid> lookup resolves via alias to canonical project:alpha.
    assert_eq!(
        ui.thread_workflow_detail(&format!("active:{u_proj_new}"))
            .unwrap()
            .unwrap()
            .thread
            .id,
        "project:alpha"
    );
    // Even after direct reply without creating any task, [Project: alpha] stays ThreadKind::Project.
    db.claim(&ctx("claim-proj-new"), 8).unwrap();
    db.reply(
        &ctx("rep-proj-new"),
        u_proj_new,
        "Here is the draft migration plan for alpha.",
        "answer",
        None,
        None,
        None,
    )
    .unwrap();
    db.finish(&ctx("fin-proj-new"), u_proj_new).unwrap();
    let proj_after = ui.thread_workflow_detail(&proj_new_tid).unwrap().unwrap();
    assert_eq!(proj_after.thread.kind, ThreadKind::Project);
    assert_eq!(proj_after.thread.scope.as_deref(), Some("alpha"));

    // 4. Brand-new plain Ad-hoc message uses stable req:<mid> (no active: prefix), including unknown state.
    db.submit(u_adhoc_new, "Quick ad-hoc question").unwrap();
    let adhoc_tid = format!("req:{u_adhoc_new}");
    let threads_with_adhoc = ui.flow_threads().unwrap();
    assert_eq!(threads_with_adhoc.len(), 4);
    assert!(
        !threads_with_adhoc
            .iter()
            .any(|t| t.id.starts_with("active:"))
    );
    let adhoc_row = threads_with_adhoc
        .iter()
        .find(|t| t.id == adhoc_tid)
        .unwrap();
    assert_eq!(adhoc_row.kind, ThreadKind::Adhoc);
    assert_eq!(adhoc_row.scope, None);
    assert!(adhoc_row.active);
    assert_eq!(adhoc_row.status, "pending");

    db.claim(&ctx("claim-adhoc-new"), 8).unwrap();
    db.recover().unwrap();
    let adhoc_unknown = ui.thread_workflow_detail(&adhoc_tid).unwrap().unwrap();
    assert_eq!(adhoc_unknown.thread.id, adhoc_tid);
    assert!(adhoc_unknown.thread.active);
    assert!(adhoc_unknown.thread.needs_you);
    assert_eq!(adhoc_unknown.thread.status, "unknown");
    assert_eq!(adhoc_unknown.runs[0].steps[1].stage, StepStage::Route);
    assert_eq!(adhoc_unknown.runs[0].steps[1].status, "unknown");
    assert_eq!(
        adhoc_unknown.runs[0].steps[1].summary,
        "Delivery unconfirmed — check status"
    );

    // Follow-up carrying [Project: gamma] upgrades the thread in-place by scanning all requests in the bucket.
    db.submit_in_thread(
        u_adhoc_upgrade,
        "[Project: gamma]\nTurn this into a tracked project thread",
        Some(&adhoc_tid),
    )
    .unwrap();
    let upgraded = ui.thread_workflow_detail(&adhoc_tid).unwrap().unwrap();
    assert_eq!(upgraded.thread.kind, ThreadKind::Project);
    assert_eq!(upgraded.thread.scope.as_deref(), Some("gamma"));
    assert_eq!(upgraded.thread.run_count, 2);
    assert_eq!(upgraded.runs.len(), 2);
}

#[test]
fn v81_pending_followup_task_and_helper_never_split_thread_or_lose_meta() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();

    // Scenario A: submit(A) [pending] -> pin/promote/trigger on req:A -> follow-up B(req:A) & C(active:A)
    // -> create Task T1 (source=A) & Task T2 (source=B) -> handled.
    let a_mid = "60000000000000000000000000000001";
    let b_mid = "60000000000000000000000000000002";
    let c_mid = "60000000000000000000000000000003";
    let req_a_tid = format!("req:{a_mid}");
    let active_a_tid = format!("active:{a_mid}");

    db.submit(a_mid, "Build ingestion pipeline").unwrap();
    assert!(db.pin_thread(&req_a_tid, true).unwrap());
    db.promote_thread(&req_a_tid, "proj-merge").unwrap();
    db.with_db(|c| {
        c.execute(
            "INSERT INTO triggers(id,thread_id,kind,label,spec_json,enabled,next_run_at,last_fired_at,last_status,created_at,updated_at)
             VALUES('tr-early',?1,'cron','Early cron','{\"cron\":\"0 * * * *\"}',1,5000,1000,'ok',100,100)",
            [&req_a_tid],
        )
        .map_err(|e| e.to_string())
    })
    .unwrap();

    // Follow-ups arrive while A is still pending (bucketed under req:A).
    db.submit_in_thread(b_mid, "Also add retry metrics", Some(&req_a_tid))
        .unwrap();
    db.submit_in_thread(c_mid, "And alert on dead letters", Some(&active_a_tid))
        .unwrap();

    // Router claims & associates A -> Task T1, B -> Task T2.
    db.claim(&ctx("claim-merge-a"), 8).unwrap();
    let t1 = db
        .create_task(
            "Ingestion pipeline",
            "build pipeline",
            &json!([]),
            "proj-merge",
            &db.source(&ctx("t1-create"), a_mid).unwrap(),
            "in_progress",
        )
        .unwrap();
    let t1_id = t1["id"].as_str().unwrap().to_owned();
    let canonical_task_tid = format!("task:{t1_id}");

    let t2 = db
        .create_task(
            "Retry metrics",
            "add retry metrics",
            &json!([]),
            "proj-merge",
            &db.source(&ctx("t2-create"), b_mid).unwrap(),
            "todo",
        )
        .unwrap();
    let t2_id = t2["id"].as_str().unwrap().to_owned();

    // Add a later trigger directly on the canonical task bucket.
    db.with_db(|c| {
        c.execute(
            "INSERT INTO triggers(id,thread_id,kind,label,spec_json,enabled,next_run_at,last_fired_at,last_status,created_at,updated_at)
             VALUES('tr-late',?1,'webhook','Hook','{}',1,NULL,2000,'ok',200,200)",
            [&canonical_task_tid],
        )
        .map_err(|e| e.to_string())
    })
    .unwrap();

    db.reply(
        &ctx("rep-merge-a"),
        a_mid,
        "Started pipeline task",
        "answer",
        Some(&t1_id),
        None,
        None,
    )
    .unwrap();
    db.finish(&ctx("fin-merge-a"), a_mid).unwrap();
    db.reply(
        &ctx("rep-merge-b"),
        b_mid,
        "Added retry metrics task",
        "answer",
        Some(&t2_id),
        None,
        None,
    )
    .unwrap();
    db.finish(&ctx("fin-merge-b"), b_mid).unwrap();
    db.reply(
        &ctx("rep-merge-c"),
        c_mid,
        "Noted dead-letter alerts",
        "answer",
        None,
        None,
        None,
    )
    .unwrap();
    db.finish(&ctx("fin-merge-c"), c_mid).unwrap();

    // Scenario B: submit(H_A) [pending] -> pin + trigger on req:H_A -> follow-up H_B(req:H_A)
    // -> link Helper S (source=H_A) -> handled.
    let ha_mid = "60000000000000000000000000000011";
    let hb_mid = "60000000000000000000000000000012";
    let req_ha_tid = format!("req:{ha_mid}");

    db.submit(ha_mid, "Check cluster version").unwrap();
    assert!(db.pin_thread(&req_ha_tid, true).unwrap());
    db.with_db(|c| {
        c.execute(
            "INSERT INTO triggers(id,thread_id,kind,label,spec_json,enabled,next_run_at,last_fired_at,last_status,created_at,updated_at)
             VALUES('tr-helper',?1,'cron','Daily version check','{}',1,9000,1000,'ok',150,150)",
            [&req_ha_tid],
        )
        .map_err(|e| e.to_string())
    })
    .unwrap();
    db.submit_in_thread(hb_mid, "Also check node count", Some(&req_ha_tid))
        .unwrap();

    let turn_h = |call: &str| {
        json!({
            "host_id": "host",
            "host_incarnation": "inc",
            "agent_id": "router-agent",
            "session_id": "router",
            "turn_id": "turn-h",
            "call_id": call
        })
    };
    db.claim(&turn_h("claim-h"), 8).unwrap();
    db.link_helper(
        "h-merge-sid",
        "helper-agent",
        "h-merge-msg",
        "scout",
        &db.source(&turn_h("link-h"), ha_mid).unwrap(),
    )
    .unwrap();
    db.enqueue_helper("helper-res-merge", "cluster v3.2", ha_mid)
        .unwrap();
    db.helper_returned("h-merge-sid", "res-merge").unwrap();
    db.reply(
        &turn_h("rep-ha"),
        ha_mid,
        "Cluster is v3.2",
        "answer",
        None,
        None,
        None,
    )
    .unwrap();
    db.finish(&turn_h("fin-ha"), ha_mid).unwrap();

    let ui = ReadOnlyLedger::open(&path).unwrap();
    let threads = ui.flow_threads().unwrap();
    // Exactly 2 canonical threads (project:proj-merge, helper:h-merge-sid); zero residual req:* splits.
    assert_eq!(threads.len(), 2, "unexpected split threads: {threads:#?}");
    assert!(!threads.iter().any(|t| t.id == req_a_tid));
    assert!(!threads.iter().any(|t| t.id == req_ha_tid));

    let task_row = threads
        .iter()
        .find(|t| t.id == "project:proj-merge")
        .expect("canonical task thread present");
    assert_eq!(task_row.kind, ThreadKind::Project);
    assert!(task_row.pinned);
    assert_eq!(task_row.scope.as_deref(), Some("proj-merge"));
    assert_eq!(task_row.request_ids, vec![a_mid, b_mid, c_mid]);
    assert_eq!(task_row.task_ids.len(), 2);
    assert!(task_row.task_ids.contains(&t1_id));
    assert!(task_row.task_ids.contains(&t2_id));

    let task_detail = ui
        .thread_workflow_detail(&canonical_task_tid)
        .unwrap()
        .unwrap();
    assert_eq!(task_detail.thread.id, "project:proj-merge");
    let detail_task_ids: Vec<String> = task_detail.tasks.iter().map(|t| t.id.clone()).collect();
    assert_eq!(task_detail.thread.task_ids, detail_task_ids);
    let trig_ids: Vec<&str> = task_detail
        .triggers
        .iter()
        .map(|tr| tr.id.as_str())
        .collect();
    assert_eq!(trig_ids, vec!["tr-early", "tr-late"]);

    // Alias lookups (req:A and active:A) resolve seamlessly to canonical project:proj-merge.
    assert_eq!(
        ui.thread_workflow_detail(&req_a_tid)
            .unwrap()
            .unwrap()
            .thread
            .id,
        "project:proj-merge"
    );
    assert_eq!(
        ui.thread_workflow_detail(&active_a_tid)
            .unwrap()
            .unwrap()
            .thread
            .id,
        "project:proj-merge"
    );

    let helper_row = threads
        .iter()
        .find(|t| t.id == "helper:h-merge-sid")
        .expect("canonical helper thread present");
    assert!(helper_row.pinned);
    assert_eq!(helper_row.request_ids, vec![ha_mid, hb_mid]);
    assert!(helper_row.task_ids.is_empty());
    let helper_detail = ui.thread_workflow_detail(&req_ha_tid).unwrap().unwrap();
    assert_eq!(helper_detail.thread.id, "helper:h-merge-sid");
    assert_eq!(helper_detail.triggers.len(), 1);
    assert_eq!(helper_detail.triggers[0].id, "tr-helper");

    // Context brief queried by old alias req:H_A resolves to helper:h-merge-sid and includes prior run H_A.
    let brief = db
        .thread_context_brief_for_request(&req_ha_tid, Some(hb_mid))
        .unwrap()
        .unwrap();
    assert_eq!(brief["thread_id"], "helper:h-merge-sid");
    assert_eq!(brief["prior_runs"].as_array().unwrap().len(), 1);
    assert_eq!(brief["prior_runs"][0]["request_id"], ha_mid);
}

#[test]
fn v81_single_task_upgrading_to_multi_task_never_splits_or_loses_meta() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();

    let a_mid = "65000000000000000000000000000001";
    let b_mid = "65000000000000000000000000000002";
    let req_a_tid = format!("req:{a_mid}");

    db.submit(a_mid, "Refactor auth and billing").unwrap();
    db.claim(&ctx("claim-upgrade-a"), 8).unwrap();

    // Step 1: A creates T1 -> canonical bucket is initially task:<t1>.
    let t1 = db
        .create_task(
            "Refactor auth",
            "auth cleanup",
            &json!([]),
            "core",
            &db.source(&ctx("t1-create"), a_mid).unwrap(),
            "in_progress",
        )
        .unwrap();
    let t1_id = t1["id"].as_str().unwrap().to_owned();
    let task1_tid = format!("task:{t1_id}");

    let ui = ReadOnlyLedger::open(&path).unwrap();
    let before = ui.flow_threads().unwrap();
    assert_eq!(before.len(), 1);
    assert_eq!(before[0].id, "project:core");

    // Step 2: Pin, promote, and attach trigger to task:<t1>; follow-up B binds thread_id="task:<t1>".
    assert!(db.pin_thread(&task1_tid, true).unwrap());
    db.promote_thread(&task1_tid, "core").unwrap();
    db.with_db(|c| {
        c.execute(
            "INSERT INTO triggers(id,thread_id,kind,label,spec_json,enabled,next_run_at,last_fired_at,last_status,created_at,updated_at)
             VALUES('tr-task1',?1,'cron','Auth check','{\"cron\":\"0 * * * *\"}',1,5000,1000,'ok',100,100)",
            [&task1_tid],
        )
        .map_err(|e| e.to_string())
    })
    .unwrap();
    db.submit_in_thread(b_mid, "Also verify webhook retries", Some(&task1_tid))
        .unwrap();

    // Step 3: Router creates T2 for the SAME request A -> A upgrades to multi-task bucket req:<A>.
    let t2 = db
        .create_task(
            "Refactor billing",
            "billing cleanup",
            &json!([]),
            "core",
            &db.source(&ctx("t2-create"), a_mid).unwrap(),
            "todo",
        )
        .unwrap();
    let t2_id = t2["id"].as_str().unwrap().to_owned();
    db.reply(
        &ctx("rep-upgrade-a"),
        a_mid,
        "Split into auth and billing tasks",
        "answer",
        None,
        None,
        None,
    )
    .unwrap();
    db.finish(&ctx("fin-upgrade-a"), a_mid).unwrap();

    // Assert single merged thread project:core with both requests, both tasks, and preserved task:<t1> meta/triggers.
    let after = ui.flow_threads().unwrap();
    assert_eq!(after.len(), 1, "unexpected split threads: {after:#?}");
    assert_eq!(after[0].id, "project:core");
    assert_eq!(after[0].request_ids, vec![a_mid, b_mid]);
    assert_eq!(after[0].task_ids.len(), 2);
    assert!(after[0].task_ids.contains(&t1_id));
    assert!(after[0].task_ids.contains(&t2_id));
    assert!(after[0].pinned);
    assert_eq!(after[0].scope.as_deref(), Some("core"));

    let detail = ui.thread_workflow_detail(&req_a_tid).unwrap().unwrap();
    assert_eq!(detail.thread.id, "project:core");
    let detail_task_ids: Vec<String> = detail.tasks.iter().map(|t| t.id.clone()).collect();
    assert_eq!(detail.thread.task_ids, detail_task_ids);
    assert_eq!(detail.triggers.len(), 1);
    assert_eq!(detail.triggers[0].id, "tr-task1");

    // Old task:<t1> alias still resolves to canonical project:core for detail and thread_context_brief.
    assert_eq!(
        ui.thread_workflow_detail(&task1_tid)
            .unwrap()
            .unwrap()
            .thread
            .id,
        "project:core"
    );
    let brief = db
        .thread_context_brief_for_request(&task1_tid, Some(b_mid))
        .unwrap()
        .unwrap();
    assert_eq!(brief["thread_id"], "project:core");
    assert_eq!(brief["prior_runs"].as_array().unwrap().len(), 1);
    assert_eq!(brief["prior_runs"][0]["request_id"], a_mid);
}

#[test]
fn v81_cross_task_batch_update_never_hijacks_existing_task_threads() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();

    let a_mid = "66000000000000000000000000000001";
    let c_mid = "66000000000000000000000000000002";
    let m_mid = "66000000000000000000000000000003";
    let b_mid = "66000000000000000000000000000004";

    // 1. A creates T1 (project:alpha), C creates T2 (project:beta).
    db.submit(a_mid, "[Project: alpha]\nCreate task T1")
        .unwrap();
    db.submit(c_mid, "[Project: beta]\nCreate task T2").unwrap();
    db.claim(&ctx("claim-ac"), 8).unwrap();

    let t1 = db
        .create_task(
            "Task T1",
            "goal t1",
            &json!([]),
            "alpha",
            &db.source(&ctx("t1-create"), a_mid).unwrap(),
            "in_progress",
        )
        .unwrap();
    let t1_id = t1["id"].as_str().unwrap().to_owned();
    let task1_tid = format!("task:{t1_id}");

    let t2 = db
        .create_task(
            "Task T2",
            "goal t2",
            &json!([]),
            "beta",
            &db.source(&ctx("t2-create"), c_mid).unwrap(),
            "in_progress",
        )
        .unwrap();
    let t2_id = t2["id"].as_str().unwrap().to_owned();
    let task2_tid = format!("task:{t2_id}");

    db.reply(
        &ctx("rep-a"),
        a_mid,
        "Created T1",
        "answer",
        Some(&t1_id),
        None,
        None,
    )
    .unwrap();
    db.finish(&ctx("fin-a"), a_mid).unwrap();
    db.reply(
        &ctx("rep-c"),
        c_mid,
        "Created T2",
        "answer",
        Some(&t2_id),
        None,
        None,
    )
    .unwrap();
    db.finish(&ctx("fin-c"), c_mid).unwrap();

    // 2. Later request M batch-updates BOTH T1 and T2 -> M lands in req:<M> without hijacking task:<t1>/task:<t2>.
    db.submit(m_mid, "[Project: alpha]\nBatch update T1 and T2")
        .unwrap();
    let turn_m = |call: &str| {
        json!({
            "host_id": "host",
            "host_incarnation": "inc",
            "agent_id": "router-agent",
            "session_id": "router",
            "turn_id": "turn-m",
            "call_id": call
        })
    };
    db.claim(&turn_m("claim-m"), 8).unwrap();
    db.update_task(
        &t1_id,
        &json!({"title": "Task T1 updated"}),
        &db.source(&turn_m("upd-t1"), m_mid).unwrap(),
    )
    .unwrap();
    db.update_task(
        &t2_id,
        &json!({"title": "Task T2 updated"}),
        &db.source(&turn_m("upd-t2"), m_mid).unwrap(),
    )
    .unwrap();
    db.reply(
        &turn_m("rep-m"),
        m_mid,
        "Batch updated both tasks",
        "answer",
        None,
        None,
        None,
    )
    .unwrap();
    db.finish(&turn_m("fin-m"), m_mid).unwrap();

    // 3. User explicitly follows up in task:<t1> -> must land in task:<t1>, NEVER req:<M>!
    db.submit_in_thread(b_mid, "Follow up specifically on T1", Some(&task1_tid))
        .unwrap();

    let ui = ReadOnlyLedger::open(&path).unwrap();
    let threads = ui.flow_threads().unwrap();
    assert_eq!(
        threads.len(),
        2,
        "expected 2 distinct project threads (alpha & beta): {threads:#?}"
    );

    let t1_row = threads
        .iter()
        .find(|t| t.id == "project:alpha")
        .expect("project:alpha thread present");
    assert_eq!(t1_row.request_ids, vec![a_mid, m_mid, b_mid]);
    assert_eq!(t1_row.task_ids, vec![t1_id.clone()]);

    let t2_row = threads
        .iter()
        .find(|t| t.id == "project:beta")
        .expect("project:beta thread present");
    assert_eq!(t2_row.request_ids, vec![c_mid]);
    assert_eq!(t2_row.task_ids, vec![t2_id.clone()]);
    assert!(!t2_row.request_ids.contains(&b_mid.to_owned()));

    // Lookup by task:<t1> alias hits project:alpha, and task:<t2> hits project:beta without hijacking.
    let t1_detail = ui.thread_workflow_detail(&task1_tid).unwrap().unwrap();
    assert_eq!(t1_detail.thread.id, "project:alpha");
    assert_eq!(t1_detail.thread.request_ids, vec![a_mid, m_mid, b_mid]);
    let t2_detail = ui.thread_workflow_detail(&task2_tid).unwrap().unwrap();
    assert_eq!(t2_detail.thread.id, "project:beta");
    assert_eq!(t2_detail.thread.request_ids, vec![c_mid]);

    let t1_brief = db
        .thread_context_brief_for_request(&task1_tid, Some(b_mid))
        .unwrap()
        .unwrap();
    assert_eq!(t1_brief["thread_id"], "project:alpha");
    assert_eq!(t1_brief["prior_runs"].as_array().unwrap().len(), 2);
    assert_eq!(t1_brief["prior_runs"][0]["request_id"], a_mid);
}

#[test]
fn v81_persistent_worker_reuse_does_not_mark_prior_completed_run_running() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();

    let u1 = "70000000000000000000000000000001";
    let u2 = "70000000000000000000000000000002";
    let u3 = "70000000000000000000000000000003";

    // Run #1: creates task + persistent Worker assignment, receives ready report, delivers reply.
    db.submit(u1, "[Project: ops]\nImplement step 1").unwrap();
    db.claim(&ctx("claim-r1"), 8).unwrap();
    let t1 = db
        .create_task(
            "Ops migration",
            "run migration",
            &json!([]),
            "ops",
            &db.source(&ctx("t1-create"), u1).unwrap(),
            "in_progress",
        )
        .unwrap();
    let t1_id = t1["id"].as_str().unwrap().to_owned();
    let tid = format!("task:{t1_id}");

    let a1 = db
        .create_assignment(
            &t1_id,
            "worker-a",
            &db.source(&ctx("a1-create"), u1).unwrap(),
            "execute step 1",
        )
        .unwrap();
    let a1_id = a1["id"].as_str().unwrap().to_owned();
    let create_eff = db.claim_effect("owner").unwrap();
    db.bind_assignment(
        &a1_id,
        "w-sess-persist",
        create_eff["id"].as_str(),
        Some("owner"),
    )
    .unwrap();
    let send1_eff = db.claim_effect("owner").unwrap();
    let binding1 = db
        .report_binding(
            &a1_id,
            send1_eff["payload"]["host_request_id"].as_str().unwrap(),
        )
        .unwrap();
    db.finish_effect(
        send1_eff["id"].as_str().unwrap(),
        "owner",
        "sent",
        &json!({}),
    )
    .unwrap();
    let rep1 = db
        .add_report(
            "w-sess-persist",
            "wturn-1",
            "wcall-1",
            "ready",
            "Step 1 done",
            &json!([]),
            None,
            &binding1,
            true,
        )
        .unwrap();
    let notify1_eff = db.claim_effect("owner").unwrap();
    assert_eq!(notify1_eff["kind"], "notify");
    db.finish_effect(
        notify1_eff["id"].as_str().unwrap(),
        "owner",
        "done",
        &json!({}),
    )
    .unwrap();
    db.reply(
        &ctx("rep-r1"),
        u1,
        "Step 1 delivered",
        "answer",
        Some(&t1_id),
        None,
        None,
    )
    .unwrap();
    db.finish(&ctx("fin-r1"), u1).unwrap();
    let _ = rep1;

    // Run #2: reuses the SAME persistent Worker assignment, emits a progress report + reply, finished.
    db.submit_in_thread(u2, "Run step 2 check", Some(&tid))
        .unwrap();
    let turn2 = |call: &str| {
        json!({
            "host_id": "host",
            "host_incarnation": "inc",
            "agent_id": "router-agent",
            "session_id": "router",
            "turn_id": "turn-2",
            "call_id": call
        })
    };
    db.claim(&turn2("claim-r2"), 8).unwrap();
    db.update_task(
        &t1_id,
        &json!({"status": "in_progress"}),
        &db.source(&turn2("resume-t1"), u2).unwrap(),
    )
    .unwrap();
    db.queue_send(
        &a1_id,
        "execute step 2",
        &db.source(&turn2("send-r2"), u2).unwrap(),
    )
    .unwrap();
    let send2_eff = db.claim_effect("owner").unwrap();
    assert_eq!(send2_eff["kind"], "send");
    let binding2 = db
        .report_binding(
            &a1_id,
            send2_eff["payload"]["host_request_id"].as_str().unwrap(),
        )
        .unwrap();
    db.finish_effect(
        send2_eff["id"].as_str().unwrap(),
        "owner",
        "sent",
        &json!({}),
    )
    .unwrap();
    db.add_report(
        "w-sess-persist",
        "wturn-2",
        "wcall-2",
        "progress",
        "Step 2 checkpoint saved",
        &json!([]),
        None,
        &binding2,
        true,
    )
    .unwrap();
    db.reply(
        &turn2("rep-r2"),
        u2,
        "Step 2 delivered",
        "answer",
        Some(&t1_id),
        None,
        None,
    )
    .unwrap();
    db.finish(&turn2("fin-r2"), u2).unwrap();

    // Run #3: reuses the SAME persistent Worker assignment and is CURRENTLY RUNNING (dispatched, no report yet).
    db.submit_in_thread(u3, "Run step 3 now", Some(&tid))
        .unwrap();
    let turn3 = |call: &str| {
        json!({
            "host_id": "host",
            "host_incarnation": "inc",
            "agent_id": "router-agent",
            "session_id": "router",
            "turn_id": "turn-3",
            "call_id": call
        })
    };
    db.claim(&turn3("claim-r3"), 8).unwrap();
    db.queue_send(
        &a1_id,
        "execute step 3",
        &db.source(&turn3("send-r3"), u3).unwrap(),
    )
    .unwrap();
    let send3_eff = db.claim_effect("owner").unwrap();
    assert_eq!(send3_eff["kind"], "send");
    db.finish_effect(
        send3_eff["id"].as_str().unwrap(),
        "owner",
        "sent",
        &json!({}),
    )
    .unwrap();
    db.reply(
        &turn3("rep-r3"),
        u3,
        "Dispatched step 3 to persistent worker",
        "answer",
        Some(&t1_id),
        None,
        None,
    )
    .unwrap();
    db.finish(&turn3("fin-r3"), u3).unwrap();

    let ui = ReadOnlyLedger::open(&path).unwrap();
    let detail = ui.thread_workflow_detail(&tid).unwrap().unwrap();
    assert_eq!(detail.runs.len(), 3);

    // Run #1 (completed historical run): must NOT inherit running/dispatched from Run #3.
    assert_eq!(detail.runs[0].status, "done");
    assert!(detail.runs[0].finished_at.is_some());
    let r1_exec = detail.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute)
        .expect("Run #1 execute step");
    assert_eq!(r1_exec.status, "done");
    assert_eq!(r1_exec.badge.as_deref(), Some("ready"));

    // Run #2 (superseded historical run with progress-only report and no settlement):
    // must NOT stay running AND must NOT fabricate done/completed (H4).
    assert_eq!(detail.runs[1].status, "ended");
    assert!(detail.runs[1].finished_at.is_some());
    let r2_exec = detail.runs[1]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute)
        .expect("Run #2 execute step");
    assert_eq!(r2_exec.status, "ended");
    assert_eq!(r2_exec.badge.as_deref(), Some("ended_no_delivery"));
    let r2_rep = detail.runs[1]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Report)
        .expect("Run #2 report step");
    assert_eq!(r2_rep.status, "done");

    // Only Run #3 (the latest active run) shows running + dispatched badge.
    assert_eq!(detail.runs[2].status, "running");
    assert!(detail.runs[2].finished_at.is_none());
    let r3_exec = detail.runs[2]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute)
        .expect("Run #3 execute step");
    assert_eq!(r3_exec.status, "running");
    assert_eq!(r3_exec.badge.as_deref(), Some("dispatched"));
}

#[test]
fn v81_project_scope_stability_promote_validation_and_thread_context_budget() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();

    // 1. [Project: global] is rejected as a project scope; first valid [Project: ...] locks scope.
    let u_global = "80000000000000000000000000000001";
    let u_first = "80000000000000000000000000000002";
    let u_hijack = "80000000000000000000000000000003";

    db.submit(u_global, "[Project: global]\nNot a real project")
        .unwrap();
    db.submit(u_first, "[Project: alpha-stable]\nEstablish scope")
        .unwrap();
    let first_tid = format!("req:{u_first}");
    db.submit_in_thread(
        u_hijack,
        "[Project: beta-hijack]\nShould not hijack scope",
        Some(&first_tid),
    )
    .unwrap();

    let ui = ReadOnlyLedger::open(&path).unwrap();
    let global_detail = ui
        .thread_workflow_detail(&format!("req:{u_global}"))
        .unwrap()
        .unwrap();
    assert_eq!(global_detail.thread.kind, ThreadKind::Adhoc);
    assert_eq!(global_detail.thread.scope, None);

    let stable_detail = ui.thread_workflow_detail(&first_tid).unwrap().unwrap();
    assert_eq!(stable_detail.thread.kind, ThreadKind::Project);
    assert_eq!(stable_detail.thread.scope.as_deref(), Some("alpha-stable"));

    // 2. promote_thread rejects "global" (case-insensitive), blank/invalid chars, and overwriting a locked scope.
    let promote_tid = format!("req:{u_global}");
    for bad in [
        "",
        "   ",
        "global",
        "GLOBAL",
        "  Global  ",
        "bad[scope]",
        "bad|scope",
        "bad\nscope",
    ] {
        assert!(
            db.promote_thread(&promote_tid, bad).is_err(),
            "promote_thread should reject invalid scope {bad:?}"
        );
    }
    let promoted = db.promote_thread(&promote_tid, "locked-proj").unwrap();
    assert_eq!(promoted["promoted_scope"], "locked-proj");
    // Idempotent repeat with same scope succeeds.
    assert_eq!(
        db.promote_thread(&promote_tid, "locked-proj").unwrap()["promoted_scope"],
        "locked-proj"
    );
    // Attempting to silently overwrite with a different scope fails.
    assert!(db.promote_thread(&promote_tid, "other-proj").is_err());

    // 3. thread_context_brief filters current_request_id + incomplete running runs and enforces count/byte budgets.
    let budget_path = dir.path().join("ledger_budget");
    let budget_db = Store::open(&budget_path).unwrap();
    let budget_tid = "thread:budget-check";
    let mut completed_mids = Vec::new();
    for idx in 1..=9usize {
        let mid = format!("810000000000000000000000000000{:02x}", idx);
        let turn_id = format!("turn-b-{idx}");
        let turn_ctx = |call: &str| {
            json!({
                "host_id": "host",
                "host_incarnation": "inc",
                "agent_id": "router-agent",
                "session_id": "router",
                "turn_id": turn_id,
                "call_id": call
            })
        };
        budget_db
            .submit_in_thread(
                &mid,
                &format!("Completed run #{idx}: {}", "detail ".repeat(12)),
                Some(budget_tid),
            )
            .unwrap();
        budget_db.claim(&turn_ctx("claim"), 8).unwrap();
        budget_db
            .reply(
                &turn_ctx("reply"),
                &mid,
                &format!("Reply #{idx}: {}", "summary ".repeat(14)),
                "answer",
                None,
                None,
                None,
            )
            .unwrap();
        budget_db.finish(&turn_ctx("finish"), &mid).unwrap();
        completed_mids.push(mid);
    }

    // Add a handled run whose Worker is STILL actively running (run.status == "running").
    let u_running = "810000000000000000000000000000aa";
    let turn_run = |call: &str| {
        json!({
            "host_id": "host",
            "host_incarnation": "inc",
            "agent_id": "router-agent",
            "session_id": "router",
            "turn_id": "turn-b-running",
            "call_id": call
        })
    };
    budget_db
        .submit_in_thread(u_running, "In-flight worker run", Some(budget_tid))
        .unwrap();
    budget_db.claim(&turn_run("claim"), 8).unwrap();
    let t_run = budget_db
        .create_task(
            "In-flight work",
            "still running",
            &json!([]),
            "budget-proj",
            &budget_db.source(&turn_run("t-create"), u_running).unwrap(),
            "in_progress",
        )
        .unwrap();
    budget_db
        .create_assignment(
            t_run["id"].as_str().unwrap(),
            "worker-a",
            &budget_db.source(&turn_run("a-create"), u_running).unwrap(),
            "still working",
        )
        .unwrap();
    budget_db
        .reply(
            &turn_run("reply"),
            u_running,
            "Dispatched worker",
            "answer",
            Some(t_run["id"].as_str().unwrap()),
            None,
            None,
        )
        .unwrap();
    budget_db.finish(&turn_run("finish"), u_running).unwrap();

    // Add the current pending request being claimed.
    let u_current = "810000000000000000000000000000bb";
    budget_db
        .submit_in_thread(u_current, "Current follow-up", Some(budget_tid))
        .unwrap();

    let budget_ui = ReadOnlyLedger::open(&budget_path).unwrap();
    let brief = budget_db
        .thread_context_brief_for_request(budget_tid, Some(u_current))
        .unwrap()
        .unwrap();
    let ro_brief = budget_ui
        .thread_context_brief(budget_tid, Some(u_current))
        .unwrap()
        .unwrap();
    assert_eq!(brief, ro_brief);

    let prior_runs = brief["prior_runs"].as_array().unwrap();
    assert!(prior_runs.len() <= 6 && !prior_runs.is_empty());
    assert!(serde_json::to_vec(prior_runs).unwrap().len() <= 4096);
    assert!(
        !prior_runs
            .iter()
            .any(|r| r["request_id"] == u_current || r["request_id"] == u_running),
        "current and in-flight running runs must be excluded from prior_runs"
    );
    let omitted = brief["omitted_prior_runs"].as_u64().unwrap() as usize;
    assert_eq!(omitted, 9 - prior_runs.len());
    assert!(omitted >= 3);
    // Most recent completed run (#9) is retained at the tail in chronological order.
    assert_eq!(
        prior_runs.last().unwrap()["request_id"].as_str(),
        completed_mids.last().map(String::as_str)
    );
    assert!(brief["prior_summary"].as_str().unwrap().chars().count() <= 2000);

    // Passing a completed request_id as current_request_id explicitly excludes it too.
    let last_completed = completed_mids.last().unwrap();
    let excluding_last = budget_db
        .thread_context_brief_for_request(budget_tid, Some(last_completed))
        .unwrap()
        .unwrap();
    assert!(
        !excluding_last["prior_runs"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["request_id"] == last_completed.as_str())
    );
}

#[test]
fn v9_review_to_done_and_approve_task_ui_keep_ready_report_current() {
    let d = tempdir().unwrap();
    let path = d.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();

    let u1 = "91000000000000000000000000000001";
    db.submit(u1, "Deliver auth module").unwrap();
    db.claim(&ctx("claim-1"), 8).unwrap();
    let src1 = db.source(&ctx("task-1"), u1).unwrap();
    let task = db
        .create_task(
            "Auth module",
            "Implement OAuth",
            &json!(["tests pass"]),
            "auth",
            &src1,
            "todo",
        )
        .unwrap();
    let tid = task["id"].as_str().unwrap();
    assert_eq!(task["revision"], 1);

    let a = db
        .create_assignment(
            tid,
            "worker-a",
            &db.source(&ctx("assign-1"), u1).unwrap(),
            "build auth",
        )
        .unwrap();
    let aid = a["id"].as_str().unwrap();
    let create_eff = db.claim_effect("owner").unwrap();
    db.bind_assignment(aid, "w-sess-auth", create_eff["id"].as_str(), Some("owner"))
        .unwrap();
    let send_eff = db.claim_effect("owner").unwrap();
    let binding = db
        .report_binding(
            aid,
            send_eff["payload"]["host_request_id"].as_str().unwrap(),
        )
        .unwrap();
    assert_eq!(binding["revision"], 1);
    assert_eq!(binding["source_message_id"], u1);
    db.finish_effect(
        send_eff["id"].as_str().unwrap(),
        "owner",
        "sent",
        &json!({}),
    )
    .unwrap();
    let prog = db
        .add_report(
            "w-sess-auth",
            "wt-1",
            "c-prog",
            "progress",
            "halfway",
            &json!([]),
            None,
            &binding,
            true,
        )
        .unwrap();
    let ready = db
        .add_report(
            "w-sess-auth",
            "wt-2",
            "c-ready",
            "ready",
            "all tests green",
            &json!(["pytest ok"]),
            None,
            &binding,
            true,
        )
        .unwrap();
    assert_eq!(ready["current"], true);
    assert_eq!(db.get_task(tid).unwrap()["status"], "review");
    assert_eq!(db.get_task(tid).unwrap()["revision"], 1);

    // Pure review -> done via update_task must NOT bump task_revisions, and ready report stays current!
    let done_task = db
        .update_task(
            tid,
            &json!({"status": "done"}),
            &db.source(&ctx("done-1"), u1).unwrap(),
        )
        .unwrap();
    assert_eq!(done_task["status"], "done");
    assert_eq!(done_task["revision"], 1);
    assert_eq!(
        db.get_report(ready["id"].as_str().unwrap()).unwrap()["current"],
        true
    );
    assert_eq!(
        db.get_report(prog["id"].as_str().unwrap()).unwrap()["current"],
        false
    );

    let ui = ReadOnlyLedger::open(&path).unwrap();
    let dossier = ui.board_task_detail(tid).unwrap().unwrap();
    let ready_row = dossier
        .reports
        .iter()
        .find(|r| r.id == ready["id"].as_str().unwrap())
        .unwrap();
    assert!(
        ready_row.current,
        "ready report on done task must remain current"
    );
    let prog_row = dossier
        .reports
        .iter()
        .find(|r| r.id == prog["id"].as_str().unwrap())
        .unwrap();
    assert!(
        !prog_row.current,
        "progress report on done task must not stay current"
    );

    // Reopening done -> in_progress MUST bump task_revisions and mark old ready report stale!
    let reopened = db
        .update_task(tid, &json!({"status": "in_progress"}), &Value::Null)
        .unwrap();
    assert_eq!(reopened["revision"], 2);
    assert_eq!(
        db.get_report(ready["id"].as_str().unwrap()).unwrap()["current"],
        false
    );

    // Approve via approve_task_ui on a second task in review
    let t2 = db
        .create_task(
            "Billing",
            "Add invoices",
            &json!(["invoice pdf"]),
            "billing",
            &Value::Null,
            "todo",
        )
        .unwrap();
    let tid2 = t2["id"].as_str().unwrap();
    // Approving a todo task must fail
    assert!(db.approve_task_ui(tid2, 1).is_err());

    let a2 = db
        .create_assignment(tid2, "worker-a", &Value::Null, "build billing")
        .unwrap();
    let aid2 = a2["id"].as_str().unwrap();
    db.bind_assignment(aid2, "w-sess-bill", None, None).unwrap();
    let rep2 = db
        .add_report(
            "w-sess-bill",
            "wt-bill",
            "c-bill",
            "ready",
            "invoices ready",
            &json!([]),
            None,
            &json!({"revision": 1}),
            true,
        )
        .unwrap();
    assert_eq!(db.get_task(tid2).unwrap()["status"], "review");
    // Wrong expected_revision must be rejected
    assert!(db.approve_task_ui(tid2, 2).is_err());

    let approved = db.approve_task_ui(tid2, 1).unwrap();
    assert_eq!(approved["status"], "done");
    assert_eq!(approved["revision"], 1);
    assert_eq!(approved["operator_source"]["kind"], "ui_operator");
    assert_eq!(approved["operator_source"]["action"], "approve_task");
    assert_eq!(db.get_assignment(aid2).unwrap()["status"], "ended");
    assert_eq!(
        db.get_report(rep2["id"].as_str().unwrap()).unwrap()["current"],
        true
    );

    // Changing goal or acceptance on done task bumps revision -> stale
    let edited = db
        .update_task(
            tid2,
            &json!({"acceptance": ["invoice pdf", "tax line"]}),
            &Value::Null,
        )
        .unwrap();
    assert_eq!(edited["revision"], 2);
    assert_eq!(
        db.get_report(rep2["id"].as_str().unwrap()).unwrap()["current"],
        false
    );
}

#[test]
fn v9_thread_rename_archive_memories_and_ipc_round_trip() {
    let d = tempdir().unwrap();
    let path = d.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();

    let u1 = "92000000000000000000000000000001";
    db.submit(u1, "Build payments dashboard").unwrap();
    db.claim(&ctx("c1"), 8).unwrap();
    let src1 = db.source(&ctx("t1"), u1).unwrap();
    let task = db
        .create_task(
            "Payments UI",
            "Ship dashboard",
            &json!([]),
            "payments",
            &src1,
            "todo",
        )
        .unwrap();
    let tid = task["id"].as_str().unwrap();
    let a = db
        .create_assignment(
            tid,
            "worker-a",
            &db.source(&ctx("a1"), u1).unwrap(),
            "ship it",
        )
        .unwrap();
    let aid = a["id"].as_str().unwrap();
    db.bind_assignment(aid, "w-pay", None, None).unwrap();
    db.add_report(
        "w-pay",
        "wt-pay",
        "c-pay",
        "ready",
        "shipped",
        &json!([]),
        None,
        &json!({"revision": 1}),
        true,
    )
    .unwrap();
    db.reply(
        &ctx("r1"),
        u1,
        "Started payments",
        "answer",
        Some(tid),
        None,
        None,
    )
    .unwrap();
    db.put_memory(
        "payments",
        "currency",
        "USD default",
        &db.source(&ctx("mem-1"), u1).unwrap(),
        Some(0),
        true,
    )
    .unwrap();
    db.put_memory(
        "global",
        "tone",
        "concise",
        &db.source(&ctx("mem-2"), u1).unwrap(),
        Some(0),
        true,
    )
    .unwrap();
    db.finish(&ctx("f1"), u1).unwrap();

    let thread_id = format!("task:{tid}");
    let server = ChatIpcServer::start(db.clone(), Arc::new(Backend::default())).unwrap();
    let client = ChatClient::new(&path);

    // Rename thread via IPC
    assert!(
        client
            .rename_thread(&thread_id, Some(&"x".repeat(161)))
            .is_err()
    );
    let meta = client
        .rename_thread(&thread_id, Some("  Q4 Payments Launch  "))
        .unwrap();
    assert_eq!(meta["custom_title"], "Q4 Payments Launch");

    let ui = ReadOnlyLedger::open(&path).unwrap();
    let threads = ui.flow_threads().unwrap();
    assert_eq!(threads.len(), 1);
    assert_eq!(threads[0].title, "Q4 Payments Launch");
    assert_eq!(
        threads[0].custom_title.as_deref(),
        Some("Q4 Payments Launch")
    );
    assert_eq!(threads[0].archived_at, None);

    // Active memories & ThreadWorkflowDetail.memories
    let all_mem = ui.active_memories(None, 20).unwrap();
    assert_eq!(all_mem.len(), 2);
    let scoped_mem = ui.active_memories(Some("payments"), 20).unwrap();
    assert_eq!(scoped_mem.len(), 1);
    assert_eq!(scoped_mem[0].key, "currency");
    assert!(scoped_mem[0].active);
    let detail = ui.thread_workflow_detail(&thread_id).unwrap().unwrap();
    assert_eq!(detail.memories.len(), 1);
    assert_eq!(detail.memories[0].key, "currency");

    // Clear custom title -> falls back to project scope name
    client.rename_thread(&thread_id, Some("   ")).unwrap();
    let after_clear = ui.flow_threads().unwrap();
    assert_eq!(after_clear[0].custom_title, None);
    assert_eq!(after_clear[0].title, "payments");

    // Approve task via IPC
    assert!(client.approve_task(tid, 99).is_err());
    let approved = client.approve_task(tid, 1).unwrap();
    assert_eq!(approved["status"], "done");
    assert_eq!(approved["revision"], 1);

    // Archive thread via IPC -> excluded by default, visible with include_archived=true
    assert!(client.archive_thread(&thread_id, true).unwrap());
    assert!(ui.flow_threads().unwrap().is_empty());
    assert!(ui.flow_threads_with_options(false).unwrap().is_empty());
    let with_arch = ui.flow_threads_with_options(true).unwrap();
    assert_eq!(with_arch.len(), 1);
    assert!(with_arch[0].archived_at.is_some());

    // Unarchive restores default visibility
    assert!(!client.archive_thread(&thread_id, false).unwrap());
    assert_eq!(ui.flow_threads().unwrap().len(), 1);
    assert_eq!(ui.flow_threads().unwrap()[0].archived_at, None);

    // Forget memory via IPC with revision check
    assert!(
        client
            .forget_memory("payments", "currency", Some(99))
            .is_err()
    );
    let forgotten = client
        .forget_memory("payments", "currency", Some(1))
        .unwrap();
    assert_eq!(forgotten["active"], 0);
    assert_eq!(forgotten["revision"], 2);
    assert_eq!(forgotten["source"]["kind"], "ui_operator");
    assert_eq!(forgotten["source"]["action"], "forget_memory");
    assert!(ui.active_memories(Some("payments"), 20).unwrap().is_empty());

    drop(server);
}

#[test]
fn v9_claim_slim_native_helper_result_and_direct_runs_with_turn_id() {
    let d = tempdir().unwrap();
    let path = d.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();

    // 1. Claim slim preview for >400 char native helper_result while preserving full text in DB
    let u1 = "93000000000000000000000000000001";
    db.submit(u1, "Research large topic").unwrap();
    db.claim(&ctx("c-u1"), 8).unwrap();
    db.reply(
        &ctx("r-u1"),
        u1,
        "Working on it",
        "answer",
        None,
        None,
        None,
    )
    .unwrap();
    db.finish(&ctx("f-u1"), u1).unwrap();

    let long_body = "A".repeat(1200);
    db.enqueue_helper("helper-long1", &long_body, u1).unwrap();
    let short_body = "Short helper answer";
    db.enqueue_helper("helper-short1", short_body, u1).unwrap();
    let claimed = db.claim(&ctx("c-hres"), 8).unwrap();
    let long_item = claimed
        .iter()
        .find(|i| i["report_id"] == "helper-long1")
        .expect("long helper result claimed");
    assert_eq!(long_item["full_in_native_delegation_result"], true);
    assert_eq!(long_item["text"].as_str().unwrap().chars().count(), 401);
    assert!(long_item["text"].as_str().unwrap().ends_with('…'));
    // Full text preserved in DB for UI & Recall
    assert_eq!(
        db.chat_get("report-helper-long1").unwrap()["text"]
            .as_str()
            .unwrap()
            .len(),
        1200
    );
    let short_item = claimed
        .iter()
        .find(|i| i["report_id"] == "helper-short1")
        .expect("short helper result claimed");
    assert!(short_item.get("full_in_native_delegation_result").is_none());
    assert_eq!(short_item["text"], short_body);
    db.finish(&ctx("f-hlong"), "report-helper-long1").unwrap();
    db.finish(&ctx("f-hshort"), "report-helper-short1").unwrap();

    // 2. Multi-task thread_context_brief + run_turn_id + Direct Worker Run in build_workflow_runs
    let u2 = "93000000000000000000000000000002";
    db.submit(u2, "Split work across two tasks").unwrap();
    let turn2 = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-2","call_id":c});
    db.claim(&turn2("c-u2"), 8).unwrap();
    let t_a = db
        .create_task(
            "API",
            "Build API",
            &json!([]),
            "platform",
            &db.source(&turn2("ta"), u2).unwrap(),
            "todo",
        )
        .unwrap();
    let t_b = db
        .create_task(
            "CLI",
            "Build CLI",
            &json!([]),
            "platform",
            &db.source(&turn2("tb"), u2).unwrap(),
            "todo",
        )
        .unwrap();
    let tid_a = t_a["id"].as_str().unwrap();
    let tid_b = t_b["id"].as_str().unwrap();
    let a_a = db
        .create_assignment(
            tid_a,
            "worker-a",
            &db.source(&turn2("aa"), u2).unwrap(),
            "implement api",
        )
        .unwrap();
    let aid_a = a_a["id"].as_str().unwrap();
    db.bind_assignment(aid_a, "w-sess-api", None, None).unwrap();
    db.add_report(
        "w-sess-api",
        "worker-turn-1",
        "rep-api-1",
        "ready",
        "API implemented",
        &json!([]),
        None,
        &json!({"revision": 1, "source_message_id": u2}),
        true,
    )
    .unwrap();
    db.reply(
        &turn2("rep-u2"),
        u2,
        "Created both tasks",
        "answer",
        None,
        None,
        None,
    )
    .unwrap();
    db.finish(&turn2("fin-u2"), u2).unwrap();

    // Record a Direct Worker message + reply directly in DB to verify Direct Run projection
    db.register_direct_message(
        "direct-w-1",
        "worker",
        aid_a,
        Some("w-sess-api"),
        "Check latency",
        Some("req-w-1"),
    )
    .unwrap();
    db.with_db(|c| {
        c.execute(
            "UPDATE agent_direct_messages SET state='answered', reply_text='P99 is 12ms', reply_turn_id='worker-turn-direct', answered_at=created_at+500, updated_at=created_at+500 WHERE id='direct-w-1'",
            [],
        )
        .map_err(|e| e.to_string())
    })
    .unwrap();

    let thread_id = format!("req:{u2}");
    let brief = db.thread_context_brief(&thread_id).unwrap().unwrap();
    let tasks_brief = brief["tasks"].as_array().unwrap();
    assert_eq!(tasks_brief.len(), 2);
    assert!(
        tasks_brief
            .iter()
            .any(|t| t["id"] == tid_a && t["scope"] == "platform")
    );
    assert!(
        tasks_brief
            .iter()
            .any(|t| t["id"] == tid_b && t["scope"] == "platform")
    );
    let active_workers = brief["active_workers"].as_array().unwrap();
    assert_eq!(active_workers.len(), 1);
    assert_eq!(active_workers[0]["session_id"], "w-sess-api");

    let ui = ReadOnlyLedger::open(&path).unwrap();
    let detail = ui.thread_workflow_detail(&thread_id).unwrap().unwrap();
    assert_eq!(detail.runs.len(), 2);
    assert_eq!(detail.runs[0].run_seq, 1);
    assert_eq!(detail.runs[0].trigger_kind, "user");
    let worker_exec = detail.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute && s.target_kind == "worker")
        .expect("worker execute step");
    assert_eq!(worker_exec.run_turn_id.as_deref(), Some("worker-turn-1"));

    let direct_run = &detail.runs[1];
    assert_eq!(direct_run.run_seq, 2);
    assert_eq!(direct_run.trigger_kind, "direct");
    assert_eq!(direct_run.trigger_label, "Direct → Worker");
    assert_eq!(direct_run.status, "done");
    assert_eq!(direct_run.steps.len(), 3);
    assert_eq!(direct_run.steps[0].stage, StepStage::Trigger);
    assert_eq!(
        direct_run.steps[0].detail_text.as_deref(),
        Some("Check latency")
    );
    assert_eq!(direct_run.steps[1].stage, StepStage::Execute);
    assert_eq!(direct_run.steps[1].target_kind, "worker");
    assert_eq!(
        direct_run.steps[1].target_ref.as_deref(),
        Some("w-sess-api")
    );
    assert_eq!(
        direct_run.steps[1].run_turn_id.as_deref(),
        Some("worker-turn-direct")
    );
    assert_eq!(direct_run.steps[2].stage, StepStage::Deliver);
    assert_eq!(
        direct_run.steps[2].detail_text.as_deref(),
        Some("P99 is 12ms")
    );
    // L1: ThreadSummaryRow.run_count matches detail.runs.len() including Direct Runs
    let summary = ui
        .flow_threads()
        .unwrap()
        .into_iter()
        .find(|t| t.id == "project:platform")
        .expect("thread summary");
    assert_eq!(summary.run_count, detail.runs.len());
}

#[test]
fn v9_audit_m1_m2_retired_assignment_never_resurrects_and_revision_conflict() {
    let d = tempdir().unwrap();
    let path = d.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();

    let t = db
        .create_task(
            "Storage Engine",
            "Build WAL",
            &json!(["wal passes"]),
            "storage",
            &Value::Null,
            "todo",
        )
        .unwrap();
    let tid = t["id"].as_str().unwrap();

    // First assignment produces a ready report, then is retired before acceptance
    let a1 = db
        .create_assignment(tid, "worker-a", &Value::Null, "attempt 1")
        .unwrap();
    let aid1 = a1["id"].as_str().unwrap();
    db.bind_assignment(aid1, "w-sess-old", None, None).unwrap();
    let rep_old = db
        .add_report(
            "w-sess-old",
            "wt-old",
            "c-old",
            "ready",
            "old attempt ready",
            &json!([]),
            None,
            &json!({"revision": 1}),
            true,
        )
        .unwrap();
    let rep_old_id = rep_old["id"].as_str().unwrap();
    db.transition_assignment(aid1, "ended", &Value::Null)
        .unwrap();
    assert_eq!(db.get_report(rep_old_id).unwrap()["current"], false);

    // Second assignment produces the accepted ready report
    let a2 = db
        .create_assignment(tid, "worker-a", &Value::Null, "attempt 2")
        .unwrap();
    let aid2 = a2["id"].as_str().unwrap();
    db.bind_assignment(aid2, "w-sess-new", None, None).unwrap();
    let rep_new = db
        .add_report(
            "w-sess-new",
            "wt-new",
            "c-new",
            "ready",
            "new attempt ready",
            &json!([]),
            None,
            &json!({"revision": 1}),
            true,
        )
        .unwrap();
    let rep_new_id = rep_new["id"].as_str().unwrap();
    assert_eq!(db.get_task(tid).unwrap()["status"], "review");

    // M2: mismatched expected_revision rejected
    assert!(db.approve_task_ui(tid, 2).is_err());
    let approved = db.approve_task_ui(tid, 1).unwrap();
    assert_eq!(approved["status"], "done");
    assert_eq!(approved["accepted_assignment_id"], aid2);

    // M1: accepted assignment's report stays current=true, retired assignment's report stays current=false!
    assert_eq!(db.get_report(rep_new_id).unwrap()["current"], true);
    assert_eq!(db.get_report(rep_old_id).unwrap()["current"], false);
    let ui = ReadOnlyLedger::open(&path).unwrap();
    let dossier = ui.board_task_detail(tid).unwrap().unwrap();
    let d_old = dossier.reports.iter().find(|r| r.id == rep_old_id).unwrap();
    let d_new = dossier.reports.iter().find(|r| r.id == rep_new_id).unwrap();
    assert!(!d_old.current);
    assert!(d_new.current);

    // Unrevised legacy report (missing report_revisions) becomes stale once task revision > 1
    db.with_db(|c| {
        c.execute(
            "DELETE FROM report_revisions WHERE report_id=?",
            [rep_new_id],
        )
        .map_err(|e| e.to_string())
    })
    .unwrap();
    assert_eq!(db.get_report(rep_new_id).unwrap()["current"], true);
    db.update_task(tid, &json!({"goal": "Build WAL v2"}), &Value::Null)
        .unwrap();
    assert_eq!(db.get_report(rep_new_id).unwrap()["current"], false);
}

#[test]
fn v9_audit_h5_reply_and_finish_atomic_rollback() {
    let d = tempdir().unwrap();
    let path = d.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();

    let u1 = "94000000000000000000000000000001";
    let u2 = "94000000000000000000000000000002";
    db.submit(u1, "First question").unwrap();
    db.submit(u2, "Second question").unwrap();
    let t1 = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-h5-1","call_id":c});
    db.claim(&t1("c1"), 1).unwrap();

    // Missing task relation must fail atomically with zero reply written
    assert!(
        db.reply_and_finish(
            &t1("r-bad-task"),
            u1,
            "Should roll back",
            "answer",
            Some("nonexistent-task"),
            None,
            None,
        )
        .is_err()
    );
    assert!(
        db.all(
            "SELECT id FROM chat_messages WHERE direction='reply' AND reply_to=?",
            [u1],
        )
        .unwrap()
        .is_empty()
    );
    assert_eq!(db.chat_get(u1).unwrap()["state"], "claimed");

    // Valid reply_and_finish commits both reply + handled + remaining_pending=1 in one tx
    let ok = db
        .reply_and_finish(&t1("r-ok"), u1, "Answered u1", "answer", None, None, None)
        .unwrap();
    assert_eq!(ok["finished"], true);
    assert_eq!(ok["remaining_pending"], 1);
    assert_eq!(db.chat_get(u1).unwrap()["state"], "handled");

    // Unclaimed u2 cannot be replied+finished; zero orphaned replies created
    assert!(
        db.reply_and_finish(
            &t1("r-unowned"),
            u2,
            "Should not persist",
            "answer",
            None,
            None,
            None,
        )
        .is_err()
    );
    assert!(
        db.all(
            "SELECT id FROM chat_messages WHERE direction='reply' AND reply_to=?",
            [u2],
        )
        .unwrap()
        .is_empty()
    );
}

#[test]
fn v9_audit_h6_h7_h8_l1_workflow_attribution_and_run_count() {
    let d = tempdir().unwrap();
    let path = d.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();

    // Part A (H6): Reused helper across Run 1 (R1) and Run 2 (R2) + concurrent Helper H2 still running
    let u1 = "95000000000000000000000000000001";
    let u2 = "95000000000000000000000000000002";
    db.submit(u1, "Investigate cache").unwrap();
    let t1 = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-h6-1","call_id":c});
    db.claim(&t1("c1"), 4).unwrap();
    let src1 = db.source(&t1("l1"), u1).unwrap();
    db.link_helper("h-reuse", "helper-agent", "tm-1", "scout", &src1)
        .unwrap();
    db.reply_and_finish(&t1("r1"), u1, "Started scout", "answer", None, None, None)
        .unwrap();
    // R1 returns for U1
    db.enqueue_helper("helper-res1", "Result ONE for cache", u1)
        .unwrap();
    db.with_db(|c| {
        c.execute(
            "UPDATE helper_dispatches SET state='returned', result_message_id='res1' WHERE task_message_id='tm-1'",
            [],
        )
        .unwrap();
        c.execute(
            "UPDATE chat_helpers SET state='returned', result_message_id='res1' WHERE session_id='h-reuse'",
            [],
        )
        .map_err(|e| e.to_string())
    })
    .unwrap();
    let t2 = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-h6-2","call_id":c});
    db.claim(&t2("c2"), 4).unwrap();
    db.reply_and_finish(
        &t2("r2"),
        "report-helper-res1",
        "Delivered R1",
        "answer",
        None,
        Some("helper-res1"),
        None,
    )
    .unwrap();

    // U2 reuses h-reuse via send AND launches concurrent h-other (still running!)
    db.submit_in_thread(
        u2,
        "Follow up cache and check metrics",
        Some(&format!("req:{u1}")),
    )
    .unwrap();
    let t3 = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-h6-3","call_id":c});
    db.claim(&t3("c3"), 4).unwrap();
    let src2_b = db.source(&t3("l2b"), u2).unwrap();
    db.link_helper("h-other", "helper-agent", "tm-other", "metrics", &src2_b)
        .unwrap();
    db.with_db(|c| {
        c.execute(
            "INSERT INTO helper_dispatches(task_message_id,session_id,agent_id,member,source_message_id,kind,state,result_message_id,created_at,parent_task_message_id) VALUES('tm-2','h-reuse','helper-agent','scout',?,'send','returned','res2',?,NULL)",
            rusqlite::params![u2, 9_999_999_999i64],
        )
        .unwrap();
        c.execute(
            "UPDATE chat_helpers SET state='returned', result_message_id='res2' WHERE session_id='h-reuse'",
            [],
        )
        .map_err(|e| e.to_string())
    })
    .unwrap();
    db.enqueue_helper("helper-res2", "Result TWO follow-up", u2)
        .unwrap();
    db.reply_and_finish(&t3("r3"), u2, "Dispatched both", "answer", None, None, None)
        .unwrap();

    let ui = ReadOnlyLedger::open(&path).unwrap();
    let detail = ui
        .thread_workflow_detail(&format!("req:{u1}"))
        .unwrap()
        .unwrap();
    assert_eq!(detail.runs.len(), 2);
    // Run 1 must ONLY contain R1, NEVER steal R2!
    let run1_reports: Vec<&str> = detail.runs[0]
        .steps
        .iter()
        .filter(|s| s.stage == StepStage::Report)
        .filter_map(|s| s.target_ref.as_deref())
        .collect();
    assert_eq!(run1_reports, vec!["report-helper-res1"]);
    let run1_exec = detail.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute && s.target_ref.as_deref() == Some("h-reuse"))
        .unwrap();
    assert_eq!(run1_exec.status, "done");
    assert!(run1_exec.summary.contains("Result ONE"));

    // Run 2 gets R2, h-reuse is done/returned with R2 preview, while concurrent h-other stays running!
    let run2_reports: Vec<&str> = detail.runs[1]
        .steps
        .iter()
        .filter(|s| s.stage == StepStage::Report)
        .filter_map(|s| s.target_ref.as_deref())
        .collect();
    assert_eq!(run2_reports, vec!["report-helper-res2"]);
    let run2_reuse = detail.runs[1]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute && s.target_ref.as_deref() == Some("h-reuse"))
        .unwrap();
    assert_eq!(run2_reuse.status, "done");
    assert!(run2_reuse.summary.contains("Result TWO"));
    let run2_other = detail.runs[1]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute && s.target_ref.as_deref() == Some("h-other"))
        .unwrap();
    assert_eq!(run2_other.status, "running");
    assert_eq!(run2_other.badge.as_deref(), Some("dispatched"));

    // Part B (H7 + H8 + L1): Direct worker report does NOT pollute normal run's run_turn_id,
    // and turn_failed Direct Run renders Direct Turn Failed + accurate run_count.
    let u3 = "95000000000000000000000000000003";
    db.submit(u3, "Build worker service").unwrap();
    let t4 = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-h7","call_id":c});
    db.claim(&t4("c4"), 4).unwrap();
    let task = db
        .create_task(
            "Worker Svc",
            "Implement svc",
            &json!([]),
            "svc",
            &db.source(&t4("t4"), u3).unwrap(),
            "todo",
        )
        .unwrap();
    let tid = task["id"].as_str().unwrap();
    let a = db
        .create_assignment(
            tid,
            "worker-a",
            &db.source(&t4("a4"), u3).unwrap(),
            "implement",
        )
        .unwrap();
    let aid = a["id"].as_str().unwrap();
    let ce = db.claim_effect("owner-1").unwrap();
    db.bind_assignment(aid, "w-sess-h7", ce["id"].as_str(), Some("owner-1"))
        .unwrap();
    let init_send = db.claim_effect("owner-1").unwrap();
    db.finish_effect(
        init_send["id"].as_str().unwrap(),
        "owner-1",
        "sent",
        &json!({"ok": true}),
    )
    .unwrap();
    db.add_report(
        "w-sess-h7",
        "wt-normal",
        "rep-normal",
        "progress",
        "normal progress",
        &json!([]),
        None,
        &json!({"revision": 1, "source_message_id": u3}),
        true,
    )
    .unwrap();
    db.reply_and_finish(
        &t4("r4"),
        u3,
        "Created svc",
        "answer",
        Some(tid),
        None,
        None,
    )
    .unwrap();

    // Direct worker send queued via effect with direct_message_id -> report_binding returns "direct:dm-h7"
    let dm_src = json!({"session_id":"w-sess-h7","turn_id":"direct","call_id":"dm-h7","direct_message_id":"dm-h7"});
    let eff = db.queue_send(aid, "Direct check", &dm_src).unwrap();
    let req_id = eff["payload"]["host_request_id"].as_str().unwrap();
    let claimed_eff = db.claim_effect("owner-1").unwrap();
    assert_eq!(claimed_eff["id"], eff["id"]);
    db.finish_effect(
        claimed_eff["id"].as_str().unwrap(),
        "owner-1",
        "sent",
        &json!({"ok": true}),
    )
    .unwrap();
    let binding = db.report_binding(aid, req_id).unwrap();
    assert_eq!(binding["source_message_id"], "direct:dm-h7");
    db.register_direct_message(
        "dm-h7",
        "worker",
        aid,
        Some("w-sess-h7"),
        "Direct check",
        Some(req_id),
    )
    .unwrap();
    let direct_report = db
        .add_report(
            "w-sess-h7",
            "wt-direct-rep",
            "rep-direct",
            "ready",
            "Direct report ready",
            &json!([]),
            None,
            &binding,
            true,
        )
        .unwrap();
    db.with_db(|c| {
        c.execute(
            "UPDATE agent_direct_messages SET state='turn_failed', reply_text='Worker turn: cancelled', reply_turn_id='wt-direct-rep', answered_at=created_at+200, updated_at=created_at+200 WHERE id='dm-h7'",
            [],
        )
        .map_err(|e| e.to_string())
    })
    .unwrap();

    let task_thread_id = format!("task:{tid}");
    let d2 = ui.thread_workflow_detail(&task_thread_id).unwrap().unwrap();
    assert_eq!(d2.runs.len(), 2);
    let normal_exec = d2.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute && s.target_kind == "worker")
        .unwrap();
    assert_eq!(normal_exec.run_turn_id.as_deref(), Some("wt-normal"));
    let direct_run = &d2.runs[1];
    assert_eq!(direct_run.trigger_kind, "direct");
    assert_eq!(direct_run.status, "failed");
    assert!(
        direct_run
            .steps
            .iter()
            .any(|s| s.stage == StepStage::Report && s.summary.contains("Direct report ready"))
    );
    let deliver = direct_run
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Deliver)
        .unwrap();
    assert_eq!(deliver.title, "Direct Turn Failed");
    assert_eq!(deliver.badge.as_deref(), Some("turn_failed"));
    assert!(deliver.linked_report_id.is_none());
    db.finish(&t4("finish-helper"), "report-helper-res2")
        .unwrap();
    assert_eq!(direct_report["current"], false);
    let direct_rid = direct_report["id"].as_str().unwrap();
    db.enqueue_report(direct_rid, "Direct result", None, Some(tid))
        .unwrap();
    let t5 = json!({"session_id":"router", "turn_id":"turn-h7-2", "call_id":"relay"});
    db.claim(&t5, 8).unwrap();
    db.reply_and_finish(
        &t5,
        &format!("report-{direct_rid}"),
        "Direct result relayed",
        "answer",
        Some(tid),
        Some(direct_rid),
        None,
    )
    .unwrap();
    let detail = ui.thread_workflow_detail(&task_thread_id).unwrap().unwrap();
    let linked: Vec<_> = detail.runs[1]
        .steps
        .iter()
        .filter(|s| s.linked_report_id.is_some())
        .collect();
    assert_eq!(linked.len(), 1);
    assert_eq!(linked[0].stage, StepStage::Deliver);
    assert_eq!(linked[0].linked_report_id.as_deref(), Some(direct_rid));
    assert_eq!(linked[0].secondary_ref.as_deref(), Some(tid));
    // L1: run_count equals detail.runs.len()
    let summary = ui
        .flow_threads()
        .unwrap()
        .into_iter()
        .find(|t| t.id == "project:svc")
        .unwrap();
    assert_eq!(summary.run_count, d2.runs.len());
}

#[test]
fn v9_audit_m4_canonical_meta_m5_prune_tombstone_and_h4_effect_sync() {
    let d = tempdir().unwrap();
    let path = d.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();

    // M4: Pin, rename, and archive req:u1 BEFORE it upgrades to task:tid
    let u1 = "96000000000000000000000000000001";
    db.submit(u1, "Upgrade thread meta test").unwrap();
    let req_tid = format!("req:{u1}");
    db.pin_thread(&req_tid, true).unwrap();
    db.rename_thread(&req_tid, Some("Legacy Title")).unwrap();
    db.archive_thread(&req_tid, true).unwrap();

    let t1 = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-m4","call_id":c});
    db.claim(&t1("c1"), 4).unwrap();
    let task = db
        .create_task(
            "Upgraded Task",
            "Goal",
            &json!([]),
            "upgrade",
            &db.source(&t1("t1"), u1).unwrap(),
            "todo",
        )
        .unwrap();
    let tid = task["id"].as_str().unwrap();
    db.reply_and_finish(&t1("r1"), u1, "Upgraded", "answer", Some(tid), None, None)
        .unwrap();

    let canon_tid = "project:upgrade".to_owned();
    // Clear custom_title and unarchive on canonical ID -> must preserve pinned=true & delete alias req:u1!
    db.rename_thread(&canon_tid, None).unwrap();
    db.archive_thread(&canon_tid, false).unwrap();
    let meta_rows = db
        .all(
            "SELECT thread_id, pinned, custom_title, archived_at FROM thread_meta",
            [],
        )
        .unwrap();
    assert_eq!(meta_rows.len(), 1);
    assert_eq!(meta_rows[0]["thread_id"], canon_tid);
    assert_eq!(meta_rows[0]["pinned"], true);
    assert!(meta_rows[0]["custom_title"].is_null());
    assert!(meta_rows[0]["archived_at"].is_null());
    let ui = ReadOnlyLedger::open(&path).unwrap();
    let th = ui
        .flow_threads()
        .unwrap()
        .into_iter()
        .find(|t| t.id == canon_tid)
        .expect("unarchived canonical thread visible");
    assert!(th.pinned);
    assert!(th.custom_title.is_none());
    assert!(th.archived_at.is_none());

    // M5: Pruned ad-hoc thread's helper is tombstoned so auto_record cannot resurrect it
    let u2 = "96000000000000000000000000000002";
    db.submit(u2, "Ephemeral helper query").unwrap();
    let t2 = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-m5","call_id":c});
    db.claim(&t2("c2"), 4).unwrap();
    let src2 = db.source(&t2("lh"), u2).unwrap();
    db.link_helper("h-prune-1", "helper-agent", "tm-prune-1", "ephem", &src2)
        .unwrap();
    db.helper_returned("h-prune-1", "res-prune-1").unwrap();
    db.with_db(|c| {
        c.execute(
            "UPDATE helper_dispatches SET state='returned', result_message_id='res-prune-1' WHERE task_message_id='tm-prune-1'",
            [],
        )
        .map_err(|e| e.to_string())
    })
    .unwrap();
    db.reply_and_finish(&t2("r2"), u2, "Done ephem", "answer", None, None, None)
        .unwrap();
    db.archive_thread(&format!("req:{u2}"), true).unwrap();
    let pruned = db.prune_expired_adhoc_threads(i64::MAX / 2, 1_000).unwrap();
    assert!(pruned >= 1);
    assert!(db.get_helper("h-prune-1").unwrap().is_null());
    // Tombstone exists with state='pruned'
    let disp = db
        .all(
            "SELECT state FROM helper_dispatches WHERE task_message_id='tm-prune-1'",
            [],
        )
        .unwrap();
    assert_eq!(disp[0]["state"], "pruned");

    // H4: Skipped & unknown worker send effects sync agent_direct_messages atomically
    let a = db
        .create_assignment(tid, "worker-a", &Value::Null, "work")
        .unwrap();
    let aid = a["id"].as_str().unwrap();
    let ce = db.claim_effect("owner-h4").unwrap();
    db.bind_assignment(aid, "w-sess-h4", ce["id"].as_str(), Some("owner-h4"))
        .unwrap();
    let init_se = db.claim_effect("owner-h4").unwrap();
    db.finish_effect(
        init_se["id"].as_str().unwrap(),
        "owner-h4",
        "sent",
        &json!({}),
    )
    .unwrap();
    let e_unk = db
        .queue_send(
            aid,
            "Direct uncertain",
            &json!({"session_id":"w-sess-h4","turn_id":"direct","call_id":"dm-unk","direct_message_id":"dm-unk"}),
        )
        .unwrap();
    db.register_direct_message(
        "dm-unk",
        "worker",
        aid,
        Some("w-sess-h4"),
        "Direct uncertain",
        e_unk["payload"]["host_request_id"].as_str(),
    )
    .unwrap();
    db.update_direct_message("dm-unk", "queued_effect", None)
        .unwrap();
    let claimed_unk = db.claim_effect("owner-h4").unwrap();
    assert_eq!(claimed_unk["id"], e_unk["id"]);
    db.finish_effect(
        claimed_unk["id"].as_str().unwrap(),
        "owner-h4",
        "unknown",
        &json!({"reason": "connection closing"}),
    )
    .unwrap();
    let dm_unk = db
        .all(
            "SELECT state, error FROM agent_direct_messages WHERE id='dm-unk'",
            [],
        )
        .unwrap();
    assert_eq!(dm_unk[0]["state"], "unknown");
    assert_eq!(dm_unk[0]["error"], "connection closing");

    // Now queue a send on a second task, cancel the task, and verify claim_effect skip marks direct message failed!
    let task_c = db
        .create_task(
            "Cancel me",
            "Goal",
            &json!([]),
            "upgrade",
            &Value::Null,
            "todo",
        )
        .unwrap();
    let tid_c = task_c["id"].as_str().unwrap();
    let a_c = db
        .create_assignment(tid_c, "worker-a", &Value::Null, "work")
        .unwrap();
    let aid_c = a_c["id"].as_str().unwrap();
    let ce_c = db.claim_effect("owner-h4").unwrap();
    db.bind_assignment(
        aid_c,
        "w-sess-cancel",
        ce_c["id"].as_str(),
        Some("owner-h4"),
    )
    .unwrap();
    let init_se_c = db.claim_effect("owner-h4").unwrap();
    db.finish_effect(
        init_se_c["id"].as_str().unwrap(),
        "owner-h4",
        "sent",
        &json!({}),
    )
    .unwrap();
    let e_skip = db
        .queue_send(
            aid_c,
            "Direct skipped",
            &json!({"session_id":"w-sess-cancel","turn_id":"direct","call_id":"dm-skip","direct_message_id":"dm-skip"}),
        )
        .unwrap();
    db.register_direct_message(
        "dm-skip",
        "worker",
        aid_c,
        Some("w-sess-cancel"),
        "Direct skipped",
        e_skip["payload"]["host_request_id"].as_str(),
    )
    .unwrap();
    db.update_direct_message("dm-skip", "queued_effect", None)
        .unwrap();
    db.update_task(tid_c, &json!({"status": "cancelled"}), &Value::Null)
        .unwrap();
    let skipped = db.claim_effect("owner-h4").unwrap();
    assert_eq!(skipped["id"], e_skip["id"]);
    assert_eq!(skipped["skipped"], true);
    let dm_skip = db
        .all(
            "SELECT state, error FROM agent_direct_messages WHERE id='dm-skip'",
            [],
        )
        .unwrap();
    assert_eq!(dm_skip[0]["state"], "failed");
    assert_eq!(dm_skip[0]["error"], "inactive");
}

#[test]
fn v9_audit2_h4_atomic_queue_direct_guard_recover_and_resolve() {
    let d = tempdir().unwrap();
    let path = d.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();

    let t = db
        .create_task("Task H4", "Goal", &json!([]), "h4", &Value::Null, "todo")
        .unwrap();
    let tid = t["id"].as_str().unwrap();
    let a = db
        .create_assignment(tid, "worker-a", &Value::Null, "init")
        .unwrap();
    let aid = a["id"].as_str().unwrap();
    let ce = db.claim_effect("owner-1").unwrap();
    db.bind_assignment(aid, "w-sess-h4a", ce["id"].as_str(), Some("owner-1"))
        .unwrap();
    let init_se = db.claim_effect("owner-1").unwrap();
    db.finish_effect(
        init_se["id"].as_str().unwrap(),
        "owner-1",
        "sent",
        &json!({}),
    )
    .unwrap();

    // 1. Atomic queue_direct_worker_send sets host_request_id + state='queued_effect' in ONE tx.
    db.register_direct_message(
        "dm-h4-1",
        "worker",
        aid,
        Some("w-sess-h4a"),
        "Direct 1",
        Some("placeholder-1"),
    )
    .unwrap();
    let src1 = json!({"session_id":"w-sess-h4a","turn_id":"direct","call_id":"dm-h4-1","direct_message_id":"dm-h4-1"});
    let queued = db
        .queue_direct_worker_send("dm-h4-1", aid, "Direct 1", &src1)
        .unwrap();
    assert_eq!(queued["state"], "queued_effect");
    let eff_req1 = queued["host_request_id"].as_str().unwrap().to_owned();
    assert_ne!(eff_req1, "placeholder-1");

    // Simulate Scheduler rejecting effect -> marks dm-h4-1 as 'failed'
    let e1 = db.claim_effect("owner-1").unwrap();
    db.finish_effect(
        e1["id"].as_str().unwrap(),
        "owner-1",
        "done",
        &json!({"rejected": "worker refused"}),
    )
    .unwrap();
    let failed = db
        .all(
            "SELECT state, error FROM agent_direct_messages WHERE id='dm-h4-1'",
            [],
        )
        .unwrap();
    assert_eq!(failed[0]["state"], "failed");
    assert_eq!(failed[0]["error"], "worker refused");

    // Terminal-state guard: stray update_direct_message("queued_effect") MUST NOT regress failed!
    let after_stray = db
        .update_direct_message("dm-h4-1", "queued_effect", None)
        .unwrap();
    assert_eq!(after_stray["state"], "failed");
    assert_eq!(after_stray["error"], "worker refused");

    // 2. recover_effects syncs dispatching direct send -> 'unknown'; resolve_send recovers -> 'queued_effect'
    db.register_direct_message(
        "dm-h4-2",
        "worker",
        aid,
        Some("w-sess-h4a"),
        "Direct 2",
        Some("placeholder-2"),
    )
    .unwrap();
    let src2 = json!({"session_id":"w-sess-h4a","turn_id":"direct","call_id":"dm-h4-2","direct_message_id":"dm-h4-2"});
    let queued2 = db
        .queue_direct_worker_send("dm-h4-2", aid, "Direct 2", &src2)
        .unwrap();
    assert_eq!(queued2["state"], "queued_effect");
    let eff_req2 = queued2["host_request_id"].as_str().unwrap().to_owned();
    let e2 = db.claim_effect("crashed-owner").unwrap();
    let e2_id = e2["id"].as_str().unwrap().to_owned();
    assert_eq!(db.recover_effects("new-owner").unwrap(), 1);

    let dm2_unk = db
        .all(
            "SELECT state, error FROM agent_direct_messages WHERE id='dm-h4-2'",
            [],
        )
        .unwrap();
    assert_eq!(dm2_unk[0]["state"], "unknown");
    assert_eq!(
        dm2_unk[0]["error"],
        "interrupted during send; reconcile required"
    );

    db.resolve_send(&e2_id, &eff_req2, "wt-reconciled").unwrap();
    let dm2_rec = db
        .all(
            "SELECT state, error FROM agent_direct_messages WHERE id='dm-h4-2'",
            [],
        )
        .unwrap();
    assert_eq!(dm2_rec[0]["state"], "queued_effect");
    assert!(dm2_rec[0]["error"].is_null());
}

#[test]
fn v9_audit2_m1_legacy_readonly_db_without_accepted_assignment_id() {
    let d = tempdir().unwrap();
    let path = d.path().join("legacy_ledger");
    // Create an old schema DB that explicitly LACKS tasks.accepted_assignment_id
    {
        let c = rusqlite::Connection::open(&path).unwrap();
        c.execute_batch(
            "PRAGMA journal_mode=WAL;
             CREATE TABLE tasks (
                 id TEXT PRIMARY KEY, title TEXT NOT NULL, goal TEXT NOT NULL,
                 acceptance TEXT NOT NULL, scope TEXT NOT NULL, source TEXT,
                 status TEXT NOT NULL, blocked_reason TEXT,
                 created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL
             );
             CREATE TABLE assignments (
                 id TEXT PRIMARY KEY, task_id TEXT NOT NULL, worker_profile TEXT NOT NULL,
                 session_id TEXT UNIQUE, status TEXT NOT NULL, prompt TEXT NOT NULL,
                 source TEXT, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL
             );
             CREATE TABLE reports (
                 id TEXT PRIMARY KEY, assignment_id TEXT NOT NULL, session_id TEXT NOT NULL,
                 turn_id TEXT NOT NULL, call_id TEXT NOT NULL, kind TEXT NOT NULL,
                 summary TEXT NOT NULL, evidence TEXT, next_step TEXT,
                 created_at INTEGER NOT NULL
             );
             CREATE TABLE task_revisions (task_id TEXT PRIMARY KEY, revision INTEGER NOT NULL);
             CREATE TABLE report_revisions (report_id TEXT PRIMARY KEY, revision INTEGER, source_message_id TEXT);
             CREATE TABLE chat_messages (
                 seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE,
                 direction TEXT NOT NULL, text TEXT NOT NULL, reply_to TEXT,
                 task_id TEXT, report_id TEXT, kind TEXT NOT NULL, created_at INTEGER NOT NULL,
                 state TEXT NOT NULL, claim_session TEXT, claim_turn TEXT, call_id TEXT
             );
             -- Task 1: done with 1 cancelled assignment (a1) + 1 ended assignment (a2)
             INSERT INTO tasks VALUES('t1','T1','G1','[]','s',NULL,'done',NULL,1,2);
             INSERT INTO assignments VALUES('a1','t1','w','s1','cancelled','p',NULL,1,1);
             INSERT INTO assignments VALUES('a2','t1','w','s2','ended','p',NULL,2,2);
             INSERT INTO reports VALUES('r1','a1','s1','t','c1','ready','cancelled attempt','[]',NULL,1);
             INSERT INTO reports VALUES('r2','a2','s2','t','c2','ready','ended attempt','[]',NULL,2);
             INSERT INTO report_revisions VALUES('r1',1,NULL);
             INSERT INTO report_revisions VALUES('r2',1,NULL);
             -- Task 2: done with 2 ended assignments (ambiguous without accepted_assignment_id)
             INSERT INTO tasks VALUES('t2','T2','G2','[]','s',NULL,'done',NULL,1,2);
             INSERT INTO assignments VALUES('b1','t2','w','sb1','ended','p',NULL,1,1);
             INSERT INTO assignments VALUES('b2','t2','w','sb2','ended','p',NULL,2,2);
             INSERT INTO reports VALUES('rb1','b1','sb1','t','cb1','ready','old ended','[]',NULL,1);
             INSERT INTO reports VALUES('rb2','b2','sb2','t','cb2','ready','new ended','[]',NULL,2);
             INSERT INTO report_revisions VALUES('rb1',1,NULL);
             INSERT INTO report_revisions VALUES('rb2',1,NULL);
             -- Task 3: done with retired (ended) A1 + failed replacement A2
             INSERT INTO tasks VALUES('t3','T3','G3','[]','s',NULL,'done',NULL,1,2);
             INSERT INTO assignments VALUES('c1','t3','w','sc1','ended','p',NULL,1,1);
             INSERT INTO assignments VALUES('c2','t3','w','sc2','failed','p',NULL,2,2);
             INSERT INTO reports VALUES('rc1','c1','sc1','t','cc1','ready','retired attempt','[]',NULL,1);
             INSERT INTO report_revisions VALUES('rc1',1,NULL);
             -- Task 4: active review task with waiting assignment -> still current=true!
             INSERT INTO tasks VALUES('t4','T4','G4','[]','s',NULL,'review',NULL,1,2);
             INSERT INTO assignments VALUES('d1','t4','w','sd1','waiting','p',NULL,1,1);
             INSERT INTO reports VALUES('rd1','d1','sd1','t','cd1','ready','active review ready','[]',NULL,1);
             INSERT INTO report_revisions VALUES('rd1',1,NULL);",
        )
        .unwrap();
    }
    let ui = ReadOnlyLedger::open(&path).unwrap();
    // Task 1: without accepted_assignment_id, both cancelled a1 and ended a2 are strictly conservative false
    let d1 = ui.board_task_detail("t1").unwrap().unwrap();
    assert!(!d1.reports.iter().find(|r| r.id == "r1").unwrap().current);
    assert!(!d1.reports.iter().find(|r| r.id == "r2").unwrap().current);
    // Task 2: two ended assignments without accepted_assignment_id -> conservative current=false for both
    let d2 = ui.board_task_detail("t2").unwrap().unwrap();
    assert!(!d2.reports.iter().find(|r| r.id == "rb1").unwrap().current);
    assert!(!d2.reports.iter().find(|r| r.id == "rb2").unwrap().current);
    // Task 3: retired (ended) A1 + failed replacement A2 -> conservative current=false!
    let d3 = ui.board_task_detail("t3").unwrap().unwrap();
    assert!(!d3.reports.iter().find(|r| r.id == "rc1").unwrap().current);
    // Task 4: active review task with waiting assignment -> current=true!
    let d4 = ui.board_task_detail("t4").unwrap().unwrap();
    assert!(d4.reports.iter().find(|r| r.id == "rd1").unwrap().current);
}

#[test]
fn v9_audit3_m7_existing_helper_direct_timeout_and_recover_recompute_state() {
    let d = tempdir().unwrap();
    let path = d.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();

    // Scenario 1: Existing returned Helper gets a follow-up direct send that times out -> unknown,
    // so chat_helpers.state becomes 'unknown' and dismiss_helper succeeds!
    let u1 = "9c000000000000000000000000000001";
    db.submit(u1, "Helper timeout test").unwrap();
    let t1 = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-m7-1","call_id":c});
    db.claim(&t1("c1"), 4).unwrap();
    let src1 = db.source(&t1("l1"), u1).unwrap();
    db.link_helper("h-m7-timeout", "helper-agent", "tm-m7-1", "scout", &src1)
        .unwrap();
    db.helper_returned("h-m7-timeout", "res-m7-1").unwrap();
    db.reply_and_finish(&t1("r1"), u1, "Done 1", "answer", None, None, None)
        .unwrap();
    assert_eq!(db.get_helper("h-m7-timeout").unwrap()["state"], "returned");

    db.register_direct_message(
        "dm-h-timeout",
        "helper",
        "h-m7-timeout",
        Some("h-m7-timeout"),
        "Second direct send",
        Some("req-timeout"),
    )
    .unwrap();
    db.update_direct_message("dm-h-timeout", "unknown", Some("receipt timeout"))
        .unwrap();
    assert_eq!(db.get_helper("h-m7-timeout").unwrap()["state"], "unknown");
    assert!(db.dismiss_helper("h-m7-timeout").unwrap());
    assert_eq!(db.get_helper("h-m7-timeout").unwrap()["state"], "dismissed");

    // Scenario 2: Existing returned Helper registers a direct message ('dispatching'), then crash/restart calls recover()
    // -> Direct becomes 'unknown' AND chat_helpers.state becomes 'unknown'!
    let u2 = "9c000000000000000000000000000002";
    db.submit(u2, "Helper recover test").unwrap();
    let t2 = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-m7-2","call_id":c});
    db.claim(&t2("c2"), 4).unwrap();
    let src2 = db.source(&t2("l2"), u2).unwrap();
    db.link_helper("h-m7-recover", "helper-agent", "tm-m7-2", "scout2", &src2)
        .unwrap();
    db.helper_returned("h-m7-recover", "res-m7-2").unwrap();
    db.reply_and_finish(&t2("r2"), u2, "Done 2", "answer", None, None, None)
        .unwrap();
    assert_eq!(db.get_helper("h-m7-recover").unwrap()["state"], "returned");

    db.register_direct_message(
        "dm-h-recover",
        "helper",
        "h-m7-recover",
        Some("h-m7-recover"),
        "Interrupted direct send",
        Some("req-recover"),
    )
    .unwrap();
    db.recover().unwrap();
    let dm_rec = db
        .all(
            "SELECT state FROM agent_direct_messages WHERE id='dm-h-recover'",
            [],
        )
        .unwrap();
    assert_eq!(dm_rec[0]["state"], "unknown");
    assert_eq!(db.get_helper("h-m7-recover").unwrap()["state"], "unknown");
    assert!(db.dismiss_helper("h-m7-recover").unwrap());
}

#[test]
fn v10_one_project_one_thread_merge_aliases_meta_and_promote() {
    let d = tempdir().unwrap();
    let path = d.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();

    let scope = "小满家庭账本";
    let canonical_id = format!("project:{scope}");

    // Turn 1: standalone request (no thread_id) creates T1 (done)
    let u1 = "a1000000000000000000000000000001";
    db.submit(u1, "初始化家庭账本数据库表结构").unwrap();
    let turn1 = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-v10-1","call_id":c});
    db.claim(&turn1("c1"), 4).unwrap();
    let t1 = db
        .create_task(
            "建表",
            "完成账本核心表",
            &json!(["schema 迁移通过"]),
            scope,
            &db.source(&turn1("t1"), u1).unwrap(),
            "done",
        )
        .unwrap();
    let t1_id = t1["id"].as_str().unwrap().to_owned();
    db.reply_and_finish(
        &turn1("r1"),
        u1,
        "建表完成",
        "answer",
        Some(&t1_id),
        None,
        None,
    )
    .unwrap();

    // Turn 2: another standalone request (no thread_id) creates T2 (in_progress) & T3 (review)
    let u2 = "a1000000000000000000000000000002";
    db.submit(u2, "实现月度汇总和分类统计").unwrap();
    let turn2 = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-v10-2","call_id":c});
    db.claim(&turn2("c2"), 4).unwrap();
    let t2 = db
        .create_task(
            "月度汇总",
            "按月统计收支",
            &json!(["支持按月过滤"]),
            scope,
            &db.source(&turn2("t2"), u2).unwrap(),
            "in_progress",
        )
        .unwrap();
    let t2_id = t2["id"].as_str().unwrap().to_owned();
    let t3 = db
        .create_task(
            "分类统计",
            "按类目统计",
            &json!(["饼图数据准确"]),
            scope,
            &db.source(&turn2("t3"), u2).unwrap(),
            "review",
        )
        .unwrap();
    let t3_id = t3["id"].as_str().unwrap().to_owned();
    db.reply_and_finish(
        &turn2("r2"),
        u2,
        "已创建两个统计任务",
        "answer",
        None,
        None,
        None,
    )
    .unwrap();

    // Unlinked historical task T4 in the SAME project (no chat_messages source)
    let t4 = db
        .create_task(
            "历史导出",
            "支持 CSV 导出",
            &json!(["导出 UTF-8 CSV"]),
            scope,
            &Value::Null,
            "todo",
        )
        .unwrap();
    let t4_id = t4["id"].as_str().unwrap().to_owned();

    // Task-only orphan project with zero chat_messages
    let t_orphan = db
        .create_task(
            "Orphan Task",
            "Standalone project task",
            &json!(["passes"]),
            "orphan-proj",
            &Value::Null,
            "todo",
        )
        .unwrap();
    let t_orphan_id = t_orphan["id"].as_str().unwrap().to_owned();

    // Legacy metadata on merged aliases:
    // - req:u1: pinned=1, archived_at=100, updated_at=1000, custom_title="旧标题"
    // - req:u2: pinned=0, archived_at=NULL, updated_at=2000, custom_title="新标题"
    // Plus triggers on req:u1 and task:<t1_id>
    let req_u1 = format!("req:{u1}");
    let req_u2 = format!("req:{u2}");
    let task_t1 = format!("task:{t1_id}");
    let task_t2 = format!("task:{t2_id}");
    let task_t4 = format!("task:{t4_id}");
    db.with_db(|c| {
        c.execute(
            "INSERT INTO thread_meta(thread_id,pinned,promoted_scope,context_summary,archived_at,expires_at,updated_at,custom_title)
             VALUES(?1,1,NULL,NULL,100,NULL,1000,'旧标题')",
            [&req_u1],
        )
        .map_err(|e| e.to_string())?;
        c.execute(
            "INSERT INTO thread_meta(thread_id,pinned,promoted_scope,context_summary,archived_at,expires_at,updated_at,custom_title)
             VALUES(?1,0,NULL,NULL,NULL,NULL,2000,'新标题')",
            [&req_u2],
        )
        .map_err(|e| e.to_string())?;
        c.execute(
            "INSERT INTO triggers(id,thread_id,kind,label,spec_json,enabled,next_run_at,last_fired_at,last_status,created_at,updated_at)
             VALUES('tr-v10-a',?1,'cron','Daily sync','{}',1,5000,1000,'ok',100,100)",
            [&req_u1],
        )
        .map_err(|e| e.to_string())?;
        c.execute(
            "INSERT INTO triggers(id,thread_id,kind,label,spec_json,enabled,next_run_at,last_fired_at,last_status,created_at,updated_at)
             VALUES('tr-v10-b',?1,'webhook','Bank hook','{}',1,NULL,2000,'ok',200,200)",
            [&task_t1],
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    })
    .unwrap();

    // Separate project where ALL legacy aliases ARE archived -> must inherit latest archived_at
    let ua1 = "a1000000000000000000000000000011";
    let ua2 = "a1000000000000000000000000000012";
    db.submit(ua1, "Archive batch 1").unwrap();
    db.submit(ua2, "Archive batch 2").unwrap();
    let turn_arch = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-v10-arch","call_id":c});
    db.claim(&turn_arch("ca"), 4).unwrap();
    let ta1 = db
        .create_task(
            "Arch 1",
            "g1",
            &json!([]),
            "demo-arch",
            &db.source(&turn_arch("ta1"), ua1).unwrap(),
            "done",
        )
        .unwrap();
    let ta2 = db
        .create_task(
            "Arch 2",
            "g2",
            &json!([]),
            "demo-arch",
            &db.source(&turn_arch("ta2"), ua2).unwrap(),
            "done",
        )
        .unwrap();
    db.reply_and_finish(&turn_arch("ra1"), ua1, "done 1", "answer", None, None, None)
        .unwrap();
    db.reply_and_finish(&turn_arch("ra2"), ua2, "done 2", "answer", None, None, None)
        .unwrap();
    let ta1_alias = format!("task:{}", ta1["id"].as_str().unwrap());
    let ta2_alias = format!("task:{}", ta2["id"].as_str().unwrap());
    db.with_db(|c| {
        c.execute(
            "INSERT INTO thread_meta(thread_id,pinned,promoted_scope,context_summary,archived_at,expires_at,updated_at,custom_title)
             VALUES(?1,0,NULL,NULL,500,NULL,500,NULL)",
            [&ta1_alias],
        )
        .map_err(|e| e.to_string())?;
        c.execute(
            "INSERT INTO thread_meta(thread_id,pinned,promoted_scope,context_summary,archived_at,expires_at,updated_at,custom_title)
             VALUES(?1,0,NULL,NULL,800,NULL,800,NULL)",
            [&ta2_alias],
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    })
    .unwrap();

    let ui = ReadOnlyLedger::open(&path).unwrap();
    let visible = ui.flow_threads().unwrap();
    // project:小满家庭账本 + project:orphan-proj are visible; project:demo-arch is archived!
    assert_eq!(visible.len(), 2, "visible threads: {visible:#?}");
    let ledger_row = visible
        .iter()
        .find(|t| t.id == canonical_id)
        .expect("project:小满家庭账本 present");
    assert_eq!(ledger_row.kind, ThreadKind::Project);
    assert_eq!(ledger_row.scope.as_deref(), Some(scope));
    assert!(ledger_row.pinned);
    assert_eq!(ledger_row.custom_title.as_deref(), Some("新标题"));
    assert_eq!(ledger_row.title, "新标题");
    assert_eq!(ledger_row.archived_at, None);
    assert_eq!(ledger_row.request_ids, vec![u1.to_owned(), u2.to_owned()]);
    // All 4 tasks of 小满家庭账本 sorted by active (in_progress) -> review -> todo -> done
    assert_eq!(
        ledger_row.task_ids,
        vec![t2_id.clone(), t3_id.clone(), t4_id.clone(), t1_id.clone()]
    );

    // Archived project inherits latest archived_at=800 when all legacy aliases were archived
    let all_incl_arch = ui.flow_threads_with_options(true).unwrap();
    let arch_row = all_incl_arch
        .iter()
        .find(|t| t.id == "project:demo-arch")
        .expect("project:demo-arch present when include_archived=true");
    assert_eq!(arch_row.archived_at, Some(800));

    // Historical task-only project works with zero requests
    let orphan_detail = ui
        .thread_workflow_detail("project:orphan-proj")
        .unwrap()
        .expect("orphan project detail");
    assert_eq!(orphan_detail.thread.title, "orphan-proj");
    assert_eq!(orphan_detail.tasks.len(), 1);
    assert_eq!(orphan_detail.tasks[0].id, t_orphan_id);
    assert!(orphan_detail.runs.is_empty());

    // All legacy aliases resolve seamlessly to canonical project:小满家庭账本 with merged triggers
    for lookup in [
        &canonical_id,
        &req_u1,
        &req_u2,
        &task_t1,
        &task_t2,
        &task_t4,
    ] {
        let detail = ui.thread_workflow_detail(lookup).unwrap().unwrap();
        assert_eq!(detail.thread.id, canonical_id);
        assert_eq!(detail.tasks.len(), 4);
        let trig_ids: Vec<&str> = detail.triggers.iter().map(|tr| tr.id.as_str()).collect();
        assert_eq!(trig_ids, vec!["tr-v10-a", "tr-v10-b"]);
    }

    // Clearing custom_title on canonical ID deletes merged alias meta rows and falls back to clean scope title
    db.rename_thread(&canonical_id, None).unwrap();
    let after_clear = ui.thread_workflow_detail(&canonical_id).unwrap().unwrap();
    assert_eq!(after_clear.thread.custom_title, None);
    assert_eq!(after_clear.thread.title, scope);
    assert!(after_clear.thread.pinned);
    let meta_keys: Vec<String> = db
        .all("SELECT thread_id FROM thread_meta ORDER BY thread_id", [])
        .unwrap()
        .into_iter()
        .map(|r| r["thread_id"].as_str().unwrap().to_owned())
        .collect();
    assert!(!meta_keys.contains(&req_u1));
    assert!(!meta_keys.contains(&req_u2));
    assert!(meta_keys.contains(&canonical_id));

    // Promote an Ad-hoc thread into the existing project:小满家庭账本 -> returns canonical thread_id and merges cleanly
    let u_adhoc = "a1000000000000000000000000000099";
    let orig_adhoc = db.submit(u_adhoc, "顺便帮我核对年度预算模板").unwrap();
    let adhoc_tid = format!("req:{u_adhoc}");
    let prom = db.promote_thread(&adhoc_tid, scope).unwrap();
    assert_eq!(prom["thread_id"], canonical_id);
    assert_eq!(prom["promoted_scope"], scope);
    // H1: chat_messages.thread_id stays immutable (NULL) so identical submit retries stay idempotent.
    assert!(db.chat_get(u_adhoc).unwrap()["thread_id"].is_null());
    let retry_adhoc = db.submit(u_adhoc, "顺便帮我核对年度预算模板").unwrap();
    assert_eq!(retry_adhoc["id"], orig_adhoc["id"]);
    assert_eq!(retry_adhoc["seq"], orig_adhoc["seq"]);
    let merged_detail = ui.thread_workflow_detail(&adhoc_tid).unwrap().unwrap();
    assert_eq!(merged_detail.thread.id, canonical_id);
    assert_eq!(
        merged_detail.thread.request_ids,
        vec![u1.to_owned(), u2.to_owned(), u_adhoc.to_owned()]
    );
}

#[test]
fn v10_task_flow_row_goal_acceptance_and_latest_report_m1_semantics() {
    let d = tempdir().unwrap();
    let path = d.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();

    let u1 = "a2000000000000000000000000000001";
    db.submit(u1, "Build release pipeline").unwrap();
    let turn = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-v10-tfr","call_id":c});
    db.claim(&turn("c1"), 4).unwrap();

    // Task 1: array acceptance with blanks + stale report + current active report
    let t1 = db
        .create_task(
            "CI Runner",
            "Configure Linux CI runner",
            &json!(["  pass unit tests  ", "", "   ", "zero warnings"]),
            "spec-proj",
            &db.source(&turn("t1"), u1).unwrap(),
            "in_progress",
        )
        .unwrap();
    let t1_id = t1["id"].as_str().unwrap();
    let a1_old = db
        .create_assignment(t1_id, "worker-a", &Value::Null, "old run")
        .unwrap();
    let a1_old_id = a1_old["id"].as_str().unwrap();
    db.bind_assignment(a1_old_id, "w-t1-old", None, None)
        .unwrap();
    db.add_report(
        "w-t1-old",
        "wt-1",
        "c-1",
        "progress",
        "stale old attempt",
        &json!([]),
        None,
        &json!({"revision": 1}),
        true,
    )
    .unwrap();
    db.transition_assignment(a1_old_id, "ended", &Value::Null)
        .unwrap();
    let a1_cur = db
        .create_assignment(t1_id, "worker-a", &Value::Null, "active run")
        .unwrap();
    let a1_cur_id = a1_cur["id"].as_str().unwrap();
    db.bind_assignment(a1_cur_id, "w-t1-cur", None, None)
        .unwrap();
    let rep_t1_cur = db
        .add_report(
            "w-t1-cur",
            "wt-2",
            "c-2",
            "progress",
            "current active progress",
            &json!({"tests": 42}),
            Some("finish lint"),
            &json!({"revision": 1}),
            true,
        )
        .unwrap();

    // Task 2: single-string acceptance + done task approved via approve_task_ui -> accepted ready report is current
    let t2 = db
        .create_task(
            "Release Binary",
            "Build signed release binary",
            &json!("  ship binary  "),
            "spec-proj",
            &db.source(&turn("t2"), u1).unwrap(),
            "todo",
        )
        .unwrap();
    let t2_id = t2["id"].as_str().unwrap();
    let a2 = db
        .create_assignment(t2_id, "worker-a", &Value::Null, "build")
        .unwrap();
    db.bind_assignment(a2["id"].as_str().unwrap(), "w-t2", None, None)
        .unwrap();
    let rep_t2 = db
        .add_report(
            "w-t2",
            "wt-t2",
            "c-t2",
            "ready",
            "binary signed and verified",
            &json!([]),
            None,
            &json!({"revision": 1}),
            true,
        )
        .unwrap();
    db.approve_task_ui(t2_id, 1).unwrap();

    // Task 3: null acceptance + zero reports
    let t3 = db
        .create_task(
            "Docs",
            "Write release notes",
            &Value::Null,
            "spec-proj",
            &db.source(&turn("t3"), u1).unwrap(),
            "todo",
        )
        .unwrap();
    let t3_id = t3["id"].as_str().unwrap();
    db.reply_and_finish(
        &turn("r1"),
        u1,
        "Created 3 tasks",
        "answer",
        None,
        None,
        None,
    )
    .unwrap();

    let ui = ReadOnlyLedger::open(&path).unwrap();
    let detail = ui
        .thread_workflow_detail("project:spec-proj")
        .unwrap()
        .unwrap();
    assert_eq!(detail.tasks.len(), 3);

    let row1 = detail.tasks.iter().find(|t| t.id == t1_id).unwrap();
    assert_eq!(row1.goal, "Configure Linux CI runner");
    assert_eq!(row1.acceptance, vec!["pass unit tests", "zero warnings"]);
    let r1 = row1.latest_report.as_ref().expect("t1 latest_report");
    assert_eq!(r1.id, rep_t1_cur["id"].as_str().unwrap());
    assert!(r1.current);
    assert_eq!(r1.summary, "current active progress");

    let row2 = detail.tasks.iter().find(|t| t.id == t2_id).unwrap();
    assert_eq!(row2.goal, "Build signed release binary");
    assert_eq!(row2.acceptance, vec!["ship binary"]);
    let r2 = row2.latest_report.as_ref().expect("t2 latest_report");
    assert_eq!(r2.id, rep_t2["id"].as_str().unwrap());
    assert!(r2.current);

    let row3 = detail.tasks.iter().find(|t| t.id == t3_id).unwrap();
    assert_eq!(row3.goal, "Write release notes");
    assert!(row3.acceptance.is_empty());
    assert!(row3.latest_report.is_none());

    // Legacy DB without tasks.accepted_assignment_id: M1 conservative semantics on latest_report.current
    let legacy_path = d.path().join("legacy_m1_tfr");
    {
        let c = Connection::open(&legacy_path).unwrap();
        c.execute_batch(
            "CREATE TABLE tasks(id TEXT PRIMARY KEY,title TEXT NOT NULL,goal TEXT NOT NULL,acceptance TEXT NOT NULL,scope TEXT NOT NULL,source TEXT,status TEXT NOT NULL,blocked_reason TEXT,created_at INTEGER NOT NULL,updated_at INTEGER NOT NULL);
             CREATE TABLE task_revisions(task_id TEXT PRIMARY KEY,revision INTEGER NOT NULL);
             CREATE TABLE assignments(id TEXT PRIMARY KEY,task_id TEXT NOT NULL,worker_profile TEXT NOT NULL,session_id TEXT,status TEXT NOT NULL,prompt TEXT NOT NULL,source TEXT,created_at INTEGER NOT NULL,updated_at INTEGER NOT NULL);
             CREATE TABLE reports(id TEXT PRIMARY KEY,assignment_id TEXT NOT NULL,session_id TEXT NOT NULL,turn_id TEXT NOT NULL,call_id TEXT NOT NULL,kind TEXT NOT NULL,summary TEXT NOT NULL,evidence TEXT,next_step TEXT,created_at INTEGER NOT NULL);
             CREATE TABLE report_revisions(report_id TEXT PRIMARY KEY,revision INTEGER,source_message_id TEXT);
             CREATE TABLE chat_messages(seq INTEGER PRIMARY KEY AUTOINCREMENT,id TEXT NOT NULL UNIQUE,direction TEXT NOT NULL,text TEXT NOT NULL,reply_to TEXT,task_id TEXT,report_id TEXT,kind TEXT NOT NULL,created_at INTEGER NOT NULL,state TEXT NOT NULL,claim_session TEXT,claim_turn TEXT,call_id TEXT);
             INSERT INTO tasks VALUES('td','Done T','Done goal','[\"a1\"]','legacy-p',NULL,'done',NULL,1,2);
             INSERT INTO assignments VALUES('ad','td','w','sd','ended','p',NULL,1,2);
             INSERT INTO reports VALUES('rd','ad','sd','t','cd','ready','legacy done report','[]',NULL,10);
             INSERT INTO report_revisions VALUES('rd',1,NULL);
             INSERT INTO tasks VALUES('tr','Review T','Review goal','\"a2\"','legacy-p',NULL,'review',NULL,1,3);
             INSERT INTO assignments VALUES('ar','tr','w','sr','waiting','p',NULL,1,3);
             INSERT INTO reports VALUES('rr','ar','sr','t','cr','ready','active review report','[]',NULL,11);
             INSERT INTO report_revisions VALUES('rr',1,NULL);",
        )
        .unwrap();
    }
    let legacy_ui = ReadOnlyLedger::open(&legacy_path).unwrap();
    let legacy_detail = legacy_ui
        .thread_workflow_detail("project:legacy-p")
        .unwrap()
        .unwrap();
    let ld = legacy_detail.tasks.iter().find(|t| t.id == "td").unwrap();
    assert_eq!(ld.goal, "Done goal");
    assert_eq!(ld.acceptance, vec!["a1"]);
    let ld_rep = ld.latest_report.as_ref().unwrap();
    assert_eq!(ld_rep.id, "rd");
    assert!(
        !ld_rep.current,
        "M1 conservative false without accepted_assignment_id"
    );

    let lr = legacy_detail.tasks.iter().find(|t| t.id == "tr").unwrap();
    assert_eq!(lr.acceptance, vec!["a2"]);
    let lr_rep = lr.latest_report.as_ref().unwrap();
    assert_eq!(lr_rep.id, "rr");
    assert!(lr_rep.current);
}

#[test]
fn v10_route_ack_vs_final_delivery_and_context_brief_fallback() {
    let d = tempdir().unwrap();
    let path = d.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();

    // Scenario A: Async Helper Run with both Ack (report_id=None) and Final Reply (report_id=Some)
    let u_helper = "a3000000000000000000000000000001";
    db.submit(u_helper, "请复核当前版本").unwrap();
    let th1 = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-ack-1","call_id":c});
    db.claim(&th1("c1"), 4).unwrap();
    let src_h = db.source(&th1("lh"), u_helper).unwrap();
    db.link_helper(
        "h-ack-sid",
        "helper-agent",
        "hm-ack-1",
        "corereview",
        &src_h,
    )
    .unwrap();
    let ack_msg = db
        .reply(
            &th1("rep-ack"),
            u_helper,
            "我会复核当前版本并整理问题清单，稍后回报。",
            "ack",
            None,
            None,
            None,
        )
        .unwrap();
    let ack_id = ack_msg["id"].as_str().unwrap().to_owned();
    db.finish(&th1("fin-1"), u_helper).unwrap();

    // Before final delivery: Route has is_ack=true, Deliver count is 0, context brief falls back to Route Ack!
    let ui = ReadOnlyLedger::open(&path).unwrap();
    let before = ui
        .thread_workflow_detail("helper:h-ack-sid")
        .unwrap()
        .unwrap();
    assert_eq!(before.runs.len(), 1);
    let route_before = before.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Route)
        .unwrap();
    assert!(route_before.is_ack);
    assert_eq!(
        route_before.detail_text.as_deref(),
        Some("我会复核当前版本并整理问题清单，稍后回报。")
    );
    assert!(route_before.summary.contains("Ack:"));
    assert_eq!(route_before.secondary_ref.as_deref(), Some(ack_id.as_str()));
    assert_eq!(
        before.runs[0]
            .steps
            .iter()
            .filter(|s| s.stage == StepStage::Deliver)
            .count(),
        0
    );

    // Helper returns & Router sends final reply (report_id = Some("helper-res-ack"))
    db.enqueue_helper("helper-res-ack", "复核发现 2 个边界问题", u_helper)
        .unwrap();
    db.helper_returned("h-ack-sid", "res-ack").unwrap();
    let th2 = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-ack-2","call_id":c});
    db.claim(&th2("c2"), 4).unwrap();
    db.reply_and_finish(
        &th2("rep-final"),
        "report-helper-res-ack",
        "复核完成：共发现 2 个边界问题，已整理修复建议。",
        "answer",
        None,
        Some("helper-res-ack"),
        None,
    )
    .unwrap();

    let after = ui
        .thread_workflow_detail("helper:h-ack-sid")
        .unwrap()
        .unwrap();
    let delivers: Vec<_> = after.runs[0]
        .steps
        .iter()
        .filter(|s| s.stage == StepStage::Deliver)
        .collect();
    assert_eq!(delivers.len(), 1, "must have exactly 1 final Deliver step");
    assert!(!delivers[0].is_ack);
    assert_eq!(
        delivers[0].detail_text.as_deref(),
        Some("复核完成：共发现 2 个边界问题，已整理修复建议。")
    );

    // Context brief prefers Final Deliver over Route Ack
    let brief = db
        .thread_context_brief("helper:h-ack-sid")
        .unwrap()
        .unwrap();
    assert_eq!(
        brief["prior_runs"][0]["reply"],
        "复核完成：共发现 2 个边界问题，已整理修复建议。"
    );

    // Scenario B: Completed Helper run with Ack ONLY (dismissed before final reply) -> context brief falls back to Ack
    let u_ack_only = "a3000000000000000000000000000002";
    db.submit(u_ack_only, "查一下日志").unwrap();
    let tb = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-ack-only","call_id":c});
    db.claim(&tb("cb"), 4).unwrap();
    db.link_helper(
        "h-ack-only",
        "helper-agent",
        "hm-ack-only",
        "scout",
        &db.source(&tb("lh"), u_ack_only).unwrap(),
    )
    .unwrap();
    db.reply_and_finish(
        &tb("rb"),
        u_ack_only,
        "已派发 scout 查日志",
        "ack",
        None,
        None,
        None,
    )
    .unwrap();
    db.helper_returned("h-ack-only", "res-only").unwrap();
    let brief_ack = db
        .thread_context_brief("helper:h-ack-only")
        .unwrap()
        .unwrap();
    assert_eq!(brief_ack["prior_runs"][0]["reply"], "已派发 scout 查日志");

    // Scenario C: Direct Reply Run (no Worker/Helper dispatch) -> normal Deliver (is_ack = false)
    let u_direct = "a3000000000000000000000000000003";
    db.submit(u_direct, "今天天气怎么样？").unwrap();
    let td = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-direct","call_id":c});
    db.claim(&td("cd"), 4).unwrap();
    db.reply_and_finish(
        &td("rd"),
        u_direct,
        "直接回复结果",
        "answer",
        None,
        None,
        None,
    )
    .unwrap();
    let direct_detail = ui
        .thread_workflow_detail(&format!("req:{u_direct}"))
        .unwrap()
        .unwrap();
    let direct_route = direct_detail.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Route)
        .unwrap();
    assert!(!direct_route.is_ack);
    let direct_delivers: Vec<_> = direct_detail.runs[0]
        .steps
        .iter()
        .filter(|s| s.stage == StepStage::Deliver)
        .collect();
    assert_eq!(direct_delivers.len(), 1);
    assert!(!direct_delivers[0].is_ack);
    assert_eq!(
        direct_delivers[0].detail_text.as_deref(),
        Some("直接回复结果")
    );
}

#[test]
fn v10_cancel_task_ui_atomic_ledger_and_direct_message_sync() {
    let d = tempdir().unwrap();
    let path = d.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();

    let t = db
        .create_task(
            "Long Migration",
            "Migrate tables",
            &json!(["zero downtime"]),
            "migrate",
            &Value::Null,
            "in_progress",
        )
        .unwrap();
    let tid = t["id"].as_str().unwrap();
    let a = db
        .create_assignment(tid, "worker-a", &Value::Null, "run migration")
        .unwrap();
    let aid = a["id"].as_str().unwrap();
    let ce = db.claim_effect("owner-v10").unwrap();
    db.bind_assignment(
        aid,
        "w-sess-cancel-ui",
        ce["id"].as_str(),
        Some("owner-v10"),
    )
    .unwrap();
    // Claim initial send effect so it is in 'dispatching' (running) state
    let inflight = db.claim_effect("owner-v10").unwrap();
    let inflight_id = inflight["id"].as_str().unwrap();

    // Queue a second direct send effect ('pending') linked to agent_direct_messages
    let dm_eff = db
        .queue_send(
            aid,
            "Follow-up direct send",
            &json!({"session_id":"w-sess-cancel-ui","turn_id":"direct","call_id":"dm-v10-cancel","direct_message_id":"dm-v10-cancel"}),
        )
        .unwrap();
    db.register_direct_message(
        "dm-v10-cancel",
        "worker",
        aid,
        Some("w-sess-cancel-ui"),
        "Follow-up direct send",
        dm_eff["payload"]["host_request_id"].as_str(),
    )
    .unwrap();
    db.update_direct_message("dm-v10-cancel", "queued_effect", None)
        .unwrap();

    // Revision mismatch rejected atomically
    assert!(db.cancel_task_ui(tid, Some(99), Some("wrong rev")).is_err());
    assert_eq!(db.get_task(tid).unwrap()["status"], "in_progress");

    // H6: Cancel succeeds atomically: status='cancelled', revision 1->2, assignments='cancelled',
    // ONLY pending effects='skipped', linked direct message='failed' ("task cancelled"),
    // while in-flight 'dispatching' effect remains untouched to record its real Host receipt.
    let res = db
        .cancel_task_ui(tid, Some(1), Some("user requested stop"))
        .unwrap();
    assert_eq!(res["task"]["status"], "cancelled");
    assert_eq!(res["task"]["revision"], 2);
    assert_eq!(res["task"]["cancel_reason"], "user requested stop");
    assert_eq!(res["cancelled_session_ids"], json!(["w-sess-cancel-ui"]));
    assert_eq!(res["skipped_effects"], 1);
    assert_eq!(db.get_assignment(aid).unwrap()["status"], "cancelled");
    assert_eq!(db.get_effect(inflight_id).unwrap()["state"], "dispatching");
    assert_eq!(
        db.get_effect(dm_eff["id"].as_str().unwrap()).unwrap()["state"],
        "skipped"
    );
    let dm = db
        .all(
            "SELECT state, error FROM agent_direct_messages WHERE id='dm-v10-cancel'",
            [],
        )
        .unwrap();
    assert_eq!(dm[0]["state"], "failed");
    assert_eq!(dm[0]["error"], "task cancelled");

    // Mid-flight scheduler persists real Host receipt without reactivating cancelled task/assignment
    let late = db
        .finish_effect(
            inflight_id,
            "owner-v10",
            "sent",
            &json!({"message_id": "m-late", "queue": "next"}),
        )
        .unwrap();
    assert_eq!(late["state"], "sent");
    assert_eq!(late["result"]["message_id"], "m-late");
    assert_eq!(db.get_task(tid).unwrap()["status"], "cancelled");
    assert_eq!(db.get_assignment(aid).unwrap()["status"], "cancelled");

    // Re-cancelling a terminal task returns an explicit error
    assert!(db.cancel_task_ui(tid, None, None).is_err());
}

#[test]
fn v10_audit_h1_legacy_promoted_project_never_detaches_on_meta_writes_or_merge() {
    let seed_legacy = |path: &std::path::Path| -> (Store, &'static str, String, Value) {
        let db = Store::open(path).unwrap();
        let u_a = "c1000000000000000000000000000001";
        let orig_a = db.submit(u_a, "Legacy promoted planning request").unwrap();
        let req_a = format!("req:{u_a}");
        // Simulate pre-V10 promoted project: chat_messages.thread_id IS NULL, only thread_meta("req:A") has promoted_scope="P"
        db.with_db(|c| {
            c.execute(
                "INSERT INTO thread_meta(thread_id,pinned,promoted_scope,context_summary,archived_at,expires_at,updated_at,custom_title)
                 VALUES(?1,0,'P',NULL,NULL,NULL,1000,NULL)",
                [&req_a],
            )
            .map_err(|e| e.to_string())?;
            c.execute(
                "INSERT INTO triggers(id,thread_id,kind,label,spec_json,enabled,next_run_at,last_fired_at,last_status,created_at,updated_at)
                 VALUES('tr-h1',?1,'cron','Legacy cron','{}',1,5000,1000,'ok',100,100)",
                [&req_a],
            )
            .map_err(|e| e.to_string())?;
            Ok(())
        })
        .unwrap();
        assert!(db.chat_get(u_a).unwrap()["thread_id"].is_null());
        (db, u_a, req_a, orig_a)
    };

    let d = tempdir().unwrap();
    // 1. pin / rename / archive on canonical project:P must persist binding in thread_bindings
    //    (without mutating chat_messages.thread_id) before deleting legacy req:A meta.
    for op in ["pin", "rename", "archive"] {
        let path = d.path().join(format!("h1_{op}"));
        let (db, u_a, _req_a, orig_a) = seed_legacy(&path);
        match op {
            "pin" => {
                assert!(db.pin_thread("project:P", true).unwrap());
            }
            "rename" => {
                db.rename_thread("project:P", Some("Renamed P")).unwrap();
            }
            "archive" => {
                assert!(db.archive_thread("project:P", true).unwrap());
            }
            _ => unreachable!(),
        }
        assert!(db.chat_get(u_a).unwrap()["thread_id"].is_null());
        let bindings = db
            .all(
                "SELECT request_id, project_scope FROM thread_bindings ORDER BY request_id",
                [],
            )
            .unwrap();
        assert_eq!(bindings.len(), 1);
        assert_eq!(bindings[0]["request_id"], u_a);
        assert_eq!(bindings[0]["project_scope"], "P");
        // Identical submit retry remains idempotent; mismatched thread_id is still rejected.
        let retry_ok = db.submit(u_a, "Legacy promoted planning request").unwrap();
        assert_eq!(retry_ok["seq"], orig_a["seq"]);
        let retry_err = db
            .submit_in_thread(u_a, "Legacy promoted planning request", Some("project:Q"))
            .unwrap_err();
        assert!(retry_err.contains("different input"), "err={retry_err}");

        let ui = ReadOnlyLedger::open(&path).unwrap();
        let threads = ui.flow_threads_with_options(true).unwrap();
        assert_eq!(
            threads.len(),
            1,
            "op={op} detached legacy promoted request: {threads:#?}"
        );
        assert_eq!(threads[0].id, "project:P");
        assert_eq!(threads[0].kind, ThreadKind::Project);
        assert_eq!(threads[0].request_ids, vec![u_a.to_owned()]);
        let detail = ui.thread_workflow_detail("project:P").unwrap().unwrap();
        assert_eq!(detail.triggers.len(), 1);
        assert_eq!(detail.triggers[0].id, "tr-h1");
    }

    // 2. promote_thread("req:B", "P") merging into existing legacy-promoted target_group project:P
    let merge_path = d.path().join("h1_promote_merge");
    let (db, u_a, _req_a, orig_a) = seed_legacy(&merge_path);
    let u_b = "c1000000000000000000000000000002";
    let orig_b = db.submit(u_b, "Second request promoted into P").unwrap();
    let prom = db.promote_thread(&format!("req:{u_b}"), "P").unwrap();
    assert_eq!(prom["thread_id"], "project:P");
    assert!(db.chat_get(u_a).unwrap()["thread_id"].is_null());
    assert!(db.chat_get(u_b).unwrap()["thread_id"].is_null());
    assert_eq!(
        db.submit(u_a, "Legacy promoted planning request").unwrap()["seq"],
        orig_a["seq"]
    );
    assert_eq!(
        db.submit(u_b, "Second request promoted into P").unwrap()["seq"],
        orig_b["seq"]
    );
    assert!(
        db.submit_in_thread(u_b, "Second request promoted into P", Some("project:Q"))
            .is_err()
    );
    let ui = ReadOnlyLedger::open(&merge_path).unwrap();
    let threads = ui.flow_threads().unwrap();
    assert_eq!(
        threads.len(),
        1,
        "A must stay merged with B in project:P: {threads:#?}"
    );
    assert_eq!(threads[0].id, "project:P");
    assert_eq!(threads[0].request_ids, vec![u_a.to_owned(), u_b.to_owned()]);

    // 3. Direct `[Project: P]` submission (thread_id=None) keeps idempotency across pin/rename/archive/promote.
    let idemp_path = d.path().join("h1_submit_idempotency");
    let db3 = Store::open(&idemp_path).unwrap();
    let u_p = "c1000000000000000000000000000003";
    let orig_p = db3.submit(u_p, "[Project: P]\nhello").unwrap();
    assert!(db3.pin_thread("project:P", true).unwrap());
    db3.rename_thread("project:P", Some("P Custom")).unwrap();
    assert!(db3.archive_thread("project:P", true).unwrap());
    assert!(!db3.archive_thread("project:P", false).unwrap());
    let u_extra = "c1000000000000000000000000000004";
    db3.submit(u_extra, "Promote me into P").unwrap();
    db3.promote_thread(&format!("req:{u_extra}"), "P").unwrap();
    let retry_p = db3.submit(u_p, "[Project: P]\nhello").unwrap();
    assert_eq!(retry_p["id"], orig_p["id"]);
    assert_eq!(retry_p["seq"], orig_p["seq"]);
    assert!(retry_p["thread_id"].is_null());
    let mismatch_err = db3
        .submit_in_thread(u_p, "[Project: P]\nhello", Some("project:Q"))
        .unwrap_err();
    assert!(
        mismatch_err.contains("different input"),
        "err={mismatch_err}"
    );
}

#[test]
fn v10_audit_h2_h3_shared_helper_no_cross_contamination_and_all_task_reports() {
    let d = tempdir().unwrap();
    let path = d.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();

    let u_a = "c2000000000000000000000000000001";
    let u_b = "c2000000000000000000000000000002";
    db.submit(u_a, "[Project: projA]\nBuild module A").unwrap();
    db.submit(u_b, "[Project: projB]\nBuild module B").unwrap();
    let t1 = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-h2-1","call_id":c});
    db.claim(&t1("c1"), 4).unwrap();

    // Project A creates two tasks (for H3 multi-task reports check) and launches Helper H
    let ta1 = db
        .create_task(
            "Task A1",
            "Primary task A1",
            &json!(["ok"]),
            "projA",
            &db.source(&t1("ta1"), u_a).unwrap(),
            "in_progress",
        )
        .unwrap();
    let ta2 = db
        .create_task(
            "Task A2",
            "Secondary task A2",
            &json!(["ok"]),
            "projA",
            &db.source(&t1("ta2"), u_a).unwrap(),
            "todo",
        )
        .unwrap();
    let ta1_id = ta1["id"].as_str().unwrap();
    let ta2_id = ta2["id"].as_str().unwrap();
    let aa1 = db
        .create_assignment(ta1_id, "worker-a", &Value::Null, "work a1")
        .unwrap();
    db.bind_assignment(aa1["id"].as_str().unwrap(), "w-a1", None, None)
        .unwrap();
    let rep_a1 = db
        .add_report(
            "w-a1",
            "wt-a1",
            "ca1",
            "progress",
            "Report on A1",
            &json!([]),
            None,
            &json!({"revision": 1}),
            true,
        )
        .unwrap();
    let aa2 = db
        .create_assignment(ta2_id, "worker-a", &Value::Null, "work a2")
        .unwrap();
    db.bind_assignment(aa2["id"].as_str().unwrap(), "w-a2", None, None)
        .unwrap();
    let rep_a2 = db
        .add_report(
            "w-a2",
            "wt-a2",
            "ca2",
            "ready",
            "Report on secondary task A2",
            &json!([]),
            None,
            &json!({"revision": 1}),
            true,
        )
        .unwrap();

    db.link_helper(
        "h-shared",
        "helper-agent",
        "hm-a",
        "scout",
        &db.source(&t1("lha"), u_a).unwrap(),
    )
    .unwrap();
    db.enqueue_helper("helper-res-a", "Helper answer for A", u_a)
        .unwrap();
    db.helper_returned("h-shared", "res-a").unwrap();
    db.reply_and_finish(&t1("ra"), u_a, "Ack A", "ack", None, None, None)
        .unwrap();

    // Project B creates Task B and reuses the SAME Helper session "h-shared" via agent(send)
    db.create_task(
        "Task B",
        "Goal B",
        &json!([]),
        "projB",
        &db.source(&t1("tb"), u_b).unwrap(),
        "todo",
    )
    .unwrap();
    db.with_db(|c| {
        c.execute(
            "INSERT INTO helper_dispatches(task_message_id,session_id,agent_id,member,source_message_id,kind,state,result_message_id,created_at,parent_task_message_id)
             VALUES('hm-b','h-shared','helper-agent','scout',?1,'send','returned','res-b',200,'hm-a')",
            [u_b],
        )
        .map_err(|e| e.to_string())?;
        // Legacy metadata & trigger on "helper:h-shared"
        c.execute(
            "INSERT INTO thread_meta(thread_id,pinned,promoted_scope,context_summary,archived_at,expires_at,updated_at,custom_title)
             VALUES('helper:h-shared',1,'projA',NULL,NULL,NULL,5000,'Shared Helper Title')",
            [],
        )
        .map_err(|e| e.to_string())?;
        c.execute(
            "INSERT INTO triggers(id,thread_id,kind,label,spec_json,enabled,next_run_at,last_fired_at,last_status,created_at,updated_at)
             VALUES('tr-shared','helper:h-shared','cron','Shared cron','{}',1,5000,1000,'ok',100,100)",
            [],
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    })
    .unwrap();
    db.enqueue_helper("helper-res-b", "Helper answer for B", u_b)
        .unwrap();
    db.reply_and_finish(&t1("rb"), u_b, "Ack B", "ack", None, None, None)
        .unwrap();

    // Direct message on shared Helper h-shared must NOT be poured into both projA and projB
    db.register_direct_message(
        "dm-shared-h",
        "helper",
        "h-shared",
        Some("h-shared"),
        "Direct ping to shared helper",
        Some("req-sh"),
    )
    .unwrap();
    db.with_db(|c| {
        c.execute(
            "UPDATE agent_direct_messages SET state='answered', reply_text='Direct shared answer', answered_at=created_at+100, updated_at=created_at+100 WHERE id='dm-shared-h'",
            [],
        )
        .map_err(|e| e.to_string())
    })
    .unwrap();

    let ui = ReadOnlyLedger::open(&path).unwrap();
    // Ambiguous helper:h-shared must NOT resolve as an alias for either project
    assert!(
        ui.thread_workflow_detail("helper:h-shared")
            .unwrap()
            .is_none()
    );

    let detail_a = ui.thread_workflow_detail("project:projA").unwrap().unwrap();
    let detail_b = ui.thread_workflow_detail("project:projB").unwrap().unwrap();
    // Neither project inherits helper:h-shared's pin, custom_title, triggers, or direct message
    for (name, det) in [("projA", &detail_a), ("projB", &detail_b)] {
        assert!(
            !det.thread.pinned,
            "{name} should not inherit shared helper pin"
        );
        assert_eq!(
            det.thread.custom_title, None,
            "{name} should not inherit shared helper title"
        );
        assert!(
            !det.triggers.iter().any(|tr| tr.id == "tr-shared"),
            "{name} should not inherit shared helper trigger"
        );
        assert!(
            !det.runs.iter().any(|r| r.request_id == "dm-shared-h"),
            "{name} should not cross-contaminate shared helper direct messages"
        );
        // H2a: Shared Helper row must never leak last_direct in either project.
        let shared_helpers: Vec<_> = det
            .helpers
            .iter()
            .filter(|h| h.session_id == "h-shared")
            .collect();
        assert_eq!(shared_helpers.len(), 1, "{name} should list h-shared once");
        assert!(
            shared_helpers.iter().all(|h| h.last_direct.is_none()),
            "{name} must clear last_direct on ambiguous shared helper"
        );
        assert_eq!(det.thread.run_count, det.runs.len());
    }
    // H2a: Verify source_preview & result_preview are strictly scoped to each project's own dispatch.
    let ha = detail_a
        .helpers
        .iter()
        .find(|h| h.session_id == "h-shared")
        .unwrap();
    assert_eq!(ha.source_message_id, u_a);
    assert!(
        ha.source_preview
            .as_deref()
            .is_some_and(|s| s.contains("Build module A") && !s.contains("Build module B")),
        "projA source_preview={:?}",
        ha.source_preview
    );
    assert_eq!(ha.result_message_id.as_deref(), Some("res-a"));
    assert!(
        ha.result_preview.as_deref().is_some_and(
            |s| s.contains("Helper answer for A") && !s.contains("Helper answer for B")
        ),
        "projA result_preview={:?}",
        ha.result_preview
    );
    let hb = detail_b
        .helpers
        .iter()
        .find(|h| h.session_id == "h-shared")
        .unwrap();
    assert_eq!(hb.source_message_id, u_b);
    assert!(
        hb.source_preview
            .as_deref()
            .is_some_and(|s| s.contains("Build module B") && !s.contains("Build module A")),
        "projB source_preview={:?}",
        hb.source_preview
    );
    assert_eq!(hb.result_message_id.as_deref(), Some("res-b"));
    assert!(
        hb.result_preview.as_deref().is_some_and(
            |s| s.contains("Helper answer for B") && !s.contains("Helper answer for A")
        ),
        "projB result_preview={:?}",
        hb.result_preview
    );

    // Writing metadata on project:projA must NOT delete helper:h-shared metadata
    db.rename_thread("project:projA", Some("Title A")).unwrap();
    let shared_meta = db
        .all(
            "SELECT thread_id FROM thread_meta WHERE thread_id='helper:h-shared'",
            [],
        )
        .unwrap();
    assert_eq!(shared_meta.len(), 1);

    // H3: ThreadWorkflowDetail::reports contains ALL reports across BOTH tasks A1 and A2
    let report_ids: Vec<&str> = detail_a.reports.iter().map(|r| r.id.as_str()).collect();
    assert!(report_ids.contains(&rep_a1["id"].as_str().unwrap()));
    assert!(report_ids.contains(&rep_a2["id"].as_str().unwrap()));
    assert_eq!(detail_a.reports.len(), 2);
}

#[test]
fn v10_audit_h2b_unique_helper_alias_followup_merges_without_splitting() {
    let d = tempdir().unwrap();
    let path = d.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();

    let u_a = "c2100000000000000000000000000001";
    let u_b = "c2100000000000000000000000000002";
    db.submit(u_a, "[Project: alpha]\nInvestigate alpha service")
        .unwrap();
    let t1 = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-h2b-1","call_id":c});
    db.claim(&t1("c1"), 4).unwrap();
    db.link_helper(
        "h-unique",
        "helper-agent",
        "hm-u-1",
        "scout",
        &db.source(&t1("lh1"), u_a).unwrap(),
    )
    .unwrap();
    db.enqueue_helper("helper-u-res-1", "Alpha scout result 1", u_a)
        .unwrap();
    db.helper_returned("h-unique", "u-res-1").unwrap();
    db.reply_and_finish(&t1("r1"), u_a, "Ack alpha", "ack", None, None, None)
        .unwrap();

    // Follow-up submitted explicitly via `helper:h-unique` alias (without `[Project: alpha]`)
    // and reusing `h-unique` via helper_dispatches must merge IN-PLACE into `project:alpha`.
    db.submit_in_thread(u_b, "Follow up on alpha details", Some("helper:h-unique"))
        .unwrap();
    db.with_db(|c| {
        c.execute(
            "INSERT INTO helper_dispatches(task_message_id,session_id,agent_id,member,source_message_id,kind,state,result_message_id,created_at,parent_task_message_id)
             VALUES('hm-u-2','h-unique','helper-agent','scout',?1,'send','returned','u-res-2',200,'hm-u-1')",
            [u_b],
        )
        .map_err(|e| e.to_string())
    })
    .unwrap();
    db.enqueue_helper("helper-u-res-2", "Alpha scout result 2", u_b)
        .unwrap();
    db.register_direct_message(
        "dm-unique-h",
        "helper",
        "h-unique",
        Some("h-unique"),
        "Direct ping to unique helper",
        Some("req-uh"),
    )
    .unwrap();
    db.with_db(|c| {
        c.execute(
            "UPDATE agent_direct_messages SET state='answered', reply_text='Direct unique answer', answered_at=created_at+50, updated_at=created_at+50 WHERE id='dm-unique-h'",
            [],
        )
        .map_err(|e| e.to_string())
    })
    .unwrap();

    let ui = ReadOnlyLedger::open(&path).unwrap();
    let threads = ui.flow_threads().unwrap();
    assert_eq!(
        threads.len(),
        1,
        "follow-up via unique helper alias must not split bucket: {threads:#?}"
    );
    assert_eq!(threads[0].id, "project:alpha");
    assert_eq!(threads[0].request_ids, vec![u_a.to_owned(), u_b.to_owned()]);

    let by_alias = ui
        .thread_workflow_detail("helper:h-unique")
        .unwrap()
        .expect("unique helper alias must resolve to project:alpha");
    assert_eq!(by_alias.thread.id, "project:alpha");
    assert_eq!(by_alias.helpers.len(), 1);
    assert!(
        by_alias.helpers[0].last_direct.is_some(),
        "unique non-ambiguous helper must keep last_direct"
    );
    assert!(
        by_alias.runs.iter().any(|r| r.request_id == "dm-unique-h"),
        "unique non-ambiguous helper direct run must remain visible"
    );
}

#[test]
fn v10_audit_h2c_prune_expired_adhoc_preserves_shared_helper_in_project() {
    let d = tempdir().unwrap();
    let path = d.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();

    let u_p = "c2200000000000000000000000000001";
    let u_x = "c2200000000000000000000000000002";
    let u_x2 = "c2200000000000000000000000000003";
    let u_p2 = "c2200000000000000000000000000004";
    db.submit(u_p, "[Project: keep-proj]\nLong-lived project work")
        .unwrap();
    db.submit(u_x, "Temporary adhoc question 1").unwrap();
    db.submit(u_x2, "Temporary adhoc question 2").unwrap();
    db.submit(u_p2, "[Project: keep-proj]\nSecond project turn")
        .unwrap();

    let t1 = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-h2c-1","call_id":c});
    db.claim(&t1("c1"), 8).unwrap();
    // Case 1: Project creates h-ttl-shared, expired Ad-hoc X reuses it.
    db.link_helper(
        "h-ttl-shared",
        "helper-agent",
        "hm-ttl-p",
        "scout",
        &db.source(&t1("lhp"), u_p).unwrap(),
    )
    .unwrap();
    db.helper_returned("h-ttl-shared", "ttl-res-p").unwrap();
    // Case 2: Expired Ad-hoc X2 creates h-ttl-rev, Project reuses it.
    db.link_helper(
        "h-ttl-rev",
        "helper-agent",
        "hm-ttl-x2",
        "scout2",
        &db.source(&t1("lhx2"), u_x2).unwrap(),
    )
    .unwrap();
    db.helper_returned("h-ttl-rev", "ttl-res-x2").unwrap();
    for (idx, mid) in [u_p, u_x, u_x2, u_p2].iter().enumerate() {
        db.reply_and_finish(
            &t1(&format!("fin-{idx}")),
            mid,
            "Done",
            "answer",
            None,
            None,
            None,
        )
        .unwrap();
    }
    db.with_db(|c| {
        c.execute(
            "INSERT INTO helper_dispatches(task_message_id,session_id,agent_id,member,source_message_id,kind,state,result_message_id,created_at,parent_task_message_id)
             VALUES('hm-ttl-x','h-ttl-shared','helper-agent','scout',?1,'send','returned','ttl-res-x',1000,'hm-ttl-p')",
            [u_x],
        )
        .map_err(|e| e.to_string())?;
        c.execute(
            "INSERT INTO helper_dispatches(task_message_id,session_id,agent_id,member,source_message_id,kind,state,result_message_id,created_at,parent_task_message_id)
             VALUES('hm-ttl-p2','h-ttl-rev','helper-agent','scout2',?1,'send','returned','ttl-res-p2',1000,'hm-ttl-x2')",
            [u_p2],
        )
        .map_err(|e| e.to_string())?;
        // Legacy metadata on helper:<sid> that MUST NEVER leak into project:keep-proj before or after TTL prune.
        c.execute(
            "INSERT INTO thread_meta(thread_id,pinned,promoted_scope,context_summary,archived_at,expires_at,updated_at,custom_title)
             VALUES('helper:h-ttl-shared',1,NULL,NULL,NULL,NULL,5000,'Leaked Shared Title 1'),
                   ('helper:h-ttl-rev',1,NULL,NULL,NULL,NULL,5000,'Leaked Shared Title 2')",
            [],
        )
        .map_err(|e| e.to_string())?;
        // Unattributed Direct messages on both shared helpers that MUST stay isolated even after X/X2 are pruned.
        c.execute(
            "INSERT INTO agent_direct_messages(id,target_kind,target_id,session_id,text,state,host_request_id,error,created_at,updated_at,reply_text,reply_turn_id,answered_at)
             VALUES('dm-ttl-x','helper','h-ttl-shared','h-ttl-shared','Direct ping on shared 1','answered','req-dx',NULL,1000,1050,'private-x-direct-answer','turn-dx',1050),
                   ('dm-ttl-x2','helper','h-ttl-rev','h-ttl-rev','Direct ping on shared 2','answered','req-dx2',NULL,1000,1050,'private-x2-direct-answer','turn-dx2',1050)",
            [],
        )
        .map_err(|e| e.to_string())?;
        // Backdate all rows so Ad-hoc X and X2 are clearly expired relative to a test clock.
        c.execute("UPDATE chat_messages SET created_at=1000", [])
            .map_err(|e| e.to_string())?;
        c.execute("UPDATE chat_helpers SET created_at=1000", [])
            .map_err(|e| e.to_string())?;
        c.execute("UPDATE helper_dispatches SET created_at=1000", [])
            .map_err(|e| e.to_string())?;
        Ok(())
    })
    .unwrap();
    db.enqueue_helper("helper-ttl-res-x2", "Adhoc X2 private answer", u_x2)
        .unwrap();
    db.enqueue_helper("helper-ttl-res-p2", "Project P2 helper answer", u_p2)
        .unwrap();
    db.with_db(|c| {
        c.execute("UPDATE chat_messages SET created_at=1000", [])
            .map_err(|e| e.to_string())
    })
    .unwrap();

    // Before TTL prune: both shared helpers are isolated in project:keep-proj.
    {
        let ui_before = ReadOnlyLedger::open(&path).unwrap();
        let det_before = ui_before
            .thread_workflow_detail("project:keep-proj")
            .unwrap()
            .expect("project:keep-proj before prune");
        assert_eq!(det_before.helpers.len(), 2);
        assert!(det_before.helpers.iter().all(|h| h.last_direct.is_none()));
        assert!(
            !det_before
                .runs
                .iter()
                .any(|r| r.request_id == "dm-ttl-x" || r.request_id == "dm-ttl-x2")
        );
    }

    let ttl_ms = 60_000;
    // Pass 1: archive expired Ad-hoc threads X and X2.
    assert!(db.prune_expired_adhoc_threads(100_000, ttl_ms).unwrap() >= 2);
    // Pass 2: physically purge archived Ad-hoc threads after another TTL window.
    assert!(db.prune_expired_adhoc_threads(200_000, ttl_ms).unwrap() >= 2);

    // Ad-hoc dispatches must be marked 'pruned', while Project dispatches & chat_helpers stay intact!
    let states: std::collections::HashMap<String, String> = db
        .all("SELECT task_message_id, state FROM helper_dispatches", [])
        .unwrap()
        .into_iter()
        .map(|r| {
            (
                r["task_message_id"].as_str().unwrap().to_owned(),
                r["state"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    assert_eq!(states.get("hm-ttl-x").map(String::as_str), Some("pruned"));
    assert_eq!(states.get("hm-ttl-x2").map(String::as_str), Some("pruned"));
    assert_eq!(states.get("hm-ttl-p").map(String::as_str), Some("returned"));
    assert_eq!(
        states.get("hm-ttl-p2").map(String::as_str),
        Some("returned")
    );

    let live_helpers: Vec<String> = db
        .all(
            "SELECT session_id FROM chat_helpers ORDER BY session_id",
            [],
        )
        .unwrap()
        .into_iter()
        .map(|r| r["session_id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(live_helpers, vec!["h-ttl-rev", "h-ttl-shared"]);

    let ui = ReadOnlyLedger::open(&path).unwrap();
    // 1. Neither default nor archived thread lists resurrect X or X2 (nor any helper:<sid> bucket).
    for list in [
        ui.flow_threads().unwrap(),
        ui.flow_threads_with_options(true).unwrap(),
    ] {
        assert_eq!(
            list.len(),
            1,
            "only project:keep-proj should remain visible after TTL purge: {list:#?}"
        );
        assert_eq!(list[0].id, "project:keep-proj");
        assert!(!list[0].request_ids.iter().any(|r| r == u_x || r == u_x2));
    }
    // 2. Public chat history still preserves X and X2 messages intact.
    let hist = db.history(None, None, 50).unwrap();
    let hist_ids: Vec<&str> = hist["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["id"].as_str())
        .collect();
    assert!(hist_ids.contains(&u_x));
    assert!(hist_ids.contains(&u_x2));

    // 3. project:keep-proj still holds both helpers, permanently isolated from Direct/legacy meta.
    let proj_det = ui
        .thread_workflow_detail("project:keep-proj")
        .unwrap()
        .expect("project:keep-proj must remain intact");
    let proj_sids: Vec<&str> = proj_det
        .helpers
        .iter()
        .map(|h| h.session_id.as_str())
        .collect();
    assert!(proj_sids.contains(&"h-ttl-shared"));
    assert!(proj_sids.contains(&"h-ttl-rev"));
    assert!(
        proj_det.helpers.iter().all(|h| h.last_direct.is_none()),
        "shared helpers must stay isolated from unattributed Direct messages after TTL prune"
    );
    assert!(!proj_det.thread.pinned);
    assert_eq!(proj_det.thread.custom_title, None);
    assert!(
        !proj_det
            .runs
            .iter()
            .any(|r| r.request_id == "dm-ttl-x" || r.request_id == "dm-ttl-x2")
    );
    let det_json = serde_json::to_string(&proj_det).unwrap();
    assert!(!det_json.contains("private-x-direct-answer"));
    assert!(!det_json.contains("private-x2-direct-answer"));
    assert!(!det_json.contains("Leaked Shared Title"));

    let brief = ui
        .thread_context_brief("project:keep-proj", None)
        .unwrap()
        .expect("project:keep-proj brief");
    let brief_json = brief.to_string();
    assert!(!brief_json.contains("private-x-direct-answer"));
    assert!(!brief_json.contains("private-x2-direct-answer"));

    // 4. Reverse-shared helper h-ttl-rev in project:keep-proj must bind to project P's u_p2, NEVER pruned X2.
    let h_rev = proj_det
        .helpers
        .iter()
        .find(|h| h.session_id == "h-ttl-rev")
        .unwrap();
    assert_eq!(h_rev.source_message_id, u_p2);
    assert!(
        h_rev.source_preview.as_deref().is_some_and(
            |s| s.contains("Second project turn") && !s.contains("Temporary adhoc question 2")
        ),
        "h_rev source_preview={:?}",
        h_rev.source_preview
    );
    assert_eq!(h_rev.result_message_id.as_deref(), Some("ttl-res-p2"));
    assert!(
        h_rev
            .result_preview
            .as_deref()
            .is_some_and(|s| s.contains("Project P2 helper answer")
                && !s.contains("Adhoc X2 private answer")),
        "h_rev result_preview={:?}",
        h_rev.result_preview
    );

    // 5. Third TTL prune pass is completely idempotent (returns 0).
    assert_eq!(db.prune_expired_adhoc_threads(300_000, ttl_ms).unwrap(), 0);
}

#[test]
fn v10_audit_h6_inflight_dispatching_effect_preserves_real_sent_receipt_after_cancel() {
    let d = tempdir().unwrap();
    let path = d.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();

    let t = db
        .create_task(
            "Streaming ETL",
            "Process stream",
            &json!(["no loss"]),
            "etl",
            &Value::Null,
            "in_progress",
        )
        .unwrap();
    let tid = t["id"].as_str().unwrap();
    let a = db
        .create_assignment(tid, "worker-a", &Value::Null, "init")
        .unwrap();
    let aid = a["id"].as_str().unwrap();
    let ce = db.claim_effect("owner-h6").unwrap();
    db.bind_assignment(aid, "w-sess-h6", ce["id"].as_str(), Some("owner-h6"))
        .unwrap();
    let init_send = db.claim_effect("owner-h6").unwrap();
    db.finish_effect(
        init_send["id"].as_str().unwrap(),
        "owner-h6",
        "sent",
        &json!({}),
    )
    .unwrap();

    // Queue a Worker direct send and let scheduler claim it into 'dispatching'
    let dm_eff = db
        .queue_send(
            aid,
            "Direct status check",
            &json!({"session_id":"w-sess-h6","turn_id":"direct","call_id":"dm-h6-live","direct_message_id":"dm-h6-live"}),
        )
        .unwrap();
    let dm_eff_id = dm_eff["id"].as_str().unwrap();
    db.register_direct_message(
        "dm-h6-live",
        "worker",
        aid,
        Some("w-sess-h6"),
        "Direct status check",
        dm_eff["payload"]["host_request_id"].as_str(),
    )
    .unwrap();
    db.update_direct_message("dm-h6-live", "queued_effect", None)
        .unwrap();
    let claimed = db.claim_effect("owner-h6").unwrap();
    assert_eq!(claimed["id"], dm_eff_id);
    assert_eq!(claimed["state"], "dispatching");

    // Cancel task while dm_eff is in-flight ('dispatching')
    let res = db.cancel_task_ui(tid, Some(1), Some("abort")).unwrap();
    assert_eq!(res["task"]["status"], "cancelled");
    assert_eq!(res["skipped_effects"], 0);
    assert_eq!(db.get_effect(dm_eff_id).unwrap()["state"], "dispatching");
    let dm_before = db
        .all(
            "SELECT state, error FROM agent_direct_messages WHERE id='dm-h6-live'",
            [],
        )
        .unwrap();
    assert_eq!(dm_before[0]["state"], "queued_effect");
    assert!(dm_before[0]["error"].is_null());

    // Scheduler completes with genuine Host "sent" receipt
    let finished = db
        .finish_effect(
            dm_eff_id,
            "owner-h6",
            "sent",
            &json!({"message_id": "host-msg-99", "queue": "follow_up"}),
        )
        .unwrap();
    assert_eq!(finished["state"], "sent");
    assert_eq!(finished["result"]["message_id"], "host-msg-99");
    // Direct message remains pollable (NOT falsely marked failed), and task/assignment stay cancelled!
    let dm_after = db
        .all(
            "SELECT state, error FROM agent_direct_messages WHERE id='dm-h6-live'",
            [],
        )
        .unwrap();
    assert_eq!(dm_after[0]["state"], "queued_effect");
    assert!(dm_after[0]["error"].is_null());
    assert_eq!(db.get_task(tid).unwrap()["status"], "cancelled");
    assert_eq!(db.get_assignment(aid).unwrap()["status"], "cancelled");
}

#[test]
fn v10_audit_m1_missing_report_revisions_table_still_checks_task_revisions() {
    let d = tempdir().unwrap();
    let path = d.path().join("legacy_no_rr");
    {
        let c = Connection::open(&path).unwrap();
        // Legacy DB: has task_revisions (revision=2) and waiting assignment, but NO report_revisions table
        c.execute_batch(
            "CREATE TABLE tasks(id TEXT PRIMARY KEY,title TEXT NOT NULL,goal TEXT NOT NULL,acceptance TEXT NOT NULL,scope TEXT NOT NULL,source TEXT,status TEXT NOT NULL,blocked_reason TEXT,created_at INTEGER NOT NULL,updated_at INTEGER NOT NULL,accepted_assignment_id TEXT);
             CREATE TABLE task_revisions(task_id TEXT PRIMARY KEY,revision INTEGER NOT NULL);
             CREATE TABLE assignments(id TEXT PRIMARY KEY,task_id TEXT NOT NULL,worker_profile TEXT NOT NULL,session_id TEXT,status TEXT NOT NULL,prompt TEXT NOT NULL,source TEXT,created_at INTEGER NOT NULL,updated_at INTEGER NOT NULL);
             CREATE TABLE reports(id TEXT PRIMARY KEY,assignment_id TEXT NOT NULL,session_id TEXT NOT NULL,turn_id TEXT NOT NULL,call_id TEXT NOT NULL,kind TEXT NOT NULL,summary TEXT NOT NULL,evidence TEXT,next_step TEXT,created_at INTEGER NOT NULL);
             CREATE TABLE chat_messages(seq INTEGER PRIMARY KEY AUTOINCREMENT,id TEXT NOT NULL UNIQUE,direction TEXT NOT NULL,text TEXT NOT NULL,reply_to TEXT,task_id TEXT,report_id TEXT,kind TEXT NOT NULL,created_at INTEGER NOT NULL,state TEXT NOT NULL,claim_session TEXT,claim_turn TEXT,call_id TEXT);
             INSERT INTO chat_messages(id,direction,text,kind,created_at,state) VALUES('c3000000000000000000000000000001','user','Check legacy rev','input',1,'handled');
             INSERT INTO tasks VALUES('t-rev2','Rev2 Task','Goal','[]','rev-proj','{\"chat_message_id\":\"c3000000000000000000000000000001\"}','review',NULL,1,2,NULL);
             INSERT INTO task_revisions VALUES('t-rev2',2);
             INSERT INTO assignments VALUES('a-rev2','t-rev2','worker','w-rev2','waiting','work',NULL,1,2);
             INSERT INTO reports VALUES('r-rev2','a-rev2','w-rev2','wt','c','ready','Rev1 unversioned report','[]',NULL,10);",
        )
        .unwrap();
    }
    let ui = ReadOnlyLedger::open(&path).unwrap();
    let detail = ui
        .thread_workflow_detail("project:rev-proj")
        .unwrap()
        .unwrap();
    assert!(!detail.tasks[0].latest_report.as_ref().unwrap().current);
    assert!(!detail.reports[0].current);
    assert!(!detail.task_dossier.as_ref().unwrap().reports[0].current);
    let rep_step = detail.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Report)
        .unwrap();
    assert_eq!(rep_step.badge.as_deref(), Some("stale"));

    // Also verify extreme legacy DB missing BOTH `task_revisions` AND `report_revisions` tables.
    let path_no_revs = d.path().join("legacy_no_revs.sqlite3");
    {
        let conn = rusqlite::Connection::open(&path_no_revs).unwrap();
        conn.execute_batch(
            "CREATE TABLE chat_messages(seq INTEGER PRIMARY KEY AUTOINCREMENT,id TEXT UNIQUE NOT NULL,direction TEXT NOT NULL,text TEXT NOT NULL,reply_to TEXT,task_id TEXT,report_id TEXT,kind TEXT NOT NULL,created_at INTEGER NOT NULL,state TEXT NOT NULL,claim_session TEXT,claim_turn TEXT,call_id TEXT);
             CREATE TABLE tasks(id TEXT PRIMARY KEY,title TEXT NOT NULL,goal TEXT NOT NULL,acceptance TEXT NOT NULL,scope TEXT NOT NULL,source TEXT NOT NULL,status TEXT NOT NULL,blocked_reason TEXT,created_at INTEGER NOT NULL,updated_at INTEGER NOT NULL);
             CREATE TABLE assignments(id TEXT PRIMARY KEY,task_id TEXT NOT NULL,worker_profile TEXT NOT NULL,session_id TEXT,status TEXT NOT NULL,prompt TEXT NOT NULL,source TEXT,created_at INTEGER NOT NULL,updated_at INTEGER NOT NULL);
             CREATE TABLE reports(id TEXT PRIMARY KEY,assignment_id TEXT NOT NULL,session_id TEXT NOT NULL,turn_id TEXT NOT NULL,call_id TEXT NOT NULL,kind TEXT NOT NULL,summary TEXT NOT NULL,evidence TEXT NOT NULL,next_step TEXT,created_at INTEGER NOT NULL);
             INSERT INTO chat_messages(id,direction,text,kind,created_at,state) VALUES('c3000000000000000000000000000002','user','Legacy no revisions','input',1,'handled');
             INSERT INTO tasks VALUES('t-norev','NoRev Task','Goal','[]','norev-proj','{\"chat_message_id\":\"c3000000000000000000000000000002\"}','review',NULL,1,2);
             INSERT INTO assignments VALUES('a-norev','t-norev','worker','w-norev','waiting','work',NULL,1,2);
             INSERT INTO reports VALUES('r-norev','a-norev','w-norev','wt','c','ready','Unversioned ready report','[]',NULL,10);",
        )
        .unwrap();
    }
    let ui_nr = ReadOnlyLedger::open(&path_no_revs).unwrap();
    let threads_nr = ui_nr.flow_threads().unwrap();
    assert_eq!(threads_nr.len(), 1);
    assert_eq!(threads_nr[0].id, "project:norev-proj");
    let snap_nr = ui_nr.board_snapshot(None, None, 10).unwrap();
    assert_eq!(snap_nr.counts.review, 1);
    let review_col = snap_nr
        .columns
        .iter()
        .find(|col| col.status == "review")
        .expect("review column");
    assert_eq!(review_col.total, 1);
    assert_eq!(review_col.tasks[0].revision, 1);
    let dossier_nr = ui_nr.board_task_detail("t-norev").unwrap().unwrap();
    assert_eq!(dossier_nr.task.revision, 1);
    assert!(dossier_nr.reports[0].current);
    let detail_nr = ui_nr
        .thread_workflow_detail("project:norev-proj")
        .unwrap()
        .unwrap();
    assert_eq!(detail_nr.tasks[0].revision, 1);
    assert!(detail_nr.tasks[0].latest_report.as_ref().unwrap().current);
    assert!(detail_nr.reports[0].current);
}

#[test]
fn v10_audit_m3_max_utf8_scope_125_bytes_promote_submit_pin_rename() {
    let d = tempdir().unwrap();
    let path = d.path().join("ledger");
    let db = Store::open(&path).unwrap();

    // 41 Chinese characters (123 UTF-8 bytes) + "ab" = 125 bytes <= 128; "project:" + 125 = 133 <= 136
    let scope = format!("{}ab", "账".repeat(41));
    assert_eq!(scope.len(), 125);
    let canon = format!("project:{scope}");
    assert_eq!(canon.len(), 133);

    let u1 = "c4000000000000000000000000000001";
    let u2 = "c4000000000000000000000000000002";
    db.submit(u1, "Initial message for long utf8 project")
        .unwrap();
    let prom = db.promote_thread(&format!("req:{u1}"), &scope).unwrap();
    assert_eq!(prom["thread_id"], canon);

    let sub = db
        .submit_in_thread(u2, "Follow-up in long utf8 project", Some(&canon))
        .unwrap();
    assert_eq!(sub["thread_id"], canon);
    assert!(db.pin_thread(&canon, true).unwrap());
    let renamed = db.rename_thread(&canon, Some("短标题")).unwrap();
    assert_eq!(renamed["thread_id"], canon);
    assert_eq!(renamed["custom_title"], "短标题");

    let ui = ReadOnlyLedger::open(&path).unwrap();
    let detail = ui.thread_workflow_detail(&canon).unwrap().unwrap();
    assert_eq!(detail.thread.id, canon);
    assert_eq!(
        detail.thread.request_ids,
        vec![u1.to_owned(), u2.to_owned()]
    );
    assert!(detail.thread.pinned);
    assert_eq!(detail.thread.title, "短标题");
}

#[test]
fn v10_audit_m5_conservative_ack_and_explicit_ack_kind() {
    let d = tempdir().unwrap();
    let path = d.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();

    // 1. Legacy async Helper Run with TWO consecutive report_id=None public replies:
    //    1st -> Route Ack, 2nd (independent substantive answer) -> preserved as StepStage::Deliver!
    let u1 = "c5000000000000000000000000000001";
    db.submit(u1, "分析内存占用").unwrap();
    let t1 = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-m5-1","call_id":c});
    db.claim(&t1("c1"), 4).unwrap();
    db.link_helper(
        "h-m5-two",
        "helper-agent",
        "hm-m5-1",
        "profiler",
        &db.source(&t1("lh"), u1).unwrap(),
    )
    .unwrap();
    db.reply(
        &t1("r-ack"),
        u1,
        "已派发 profiler 开始排查内存。",
        "ack",
        None,
        None,
        None,
    )
    .unwrap();
    db.reply_and_finish(
        &t1("r-substantive"),
        u1,
        "补充结论：缓存池上限设置偏高，建议先下调至 256MB。",
        "answer",
        None,
        None,
        None,
    )
    .unwrap();
    db.helper_returned("h-m5-two", "res-m5").unwrap();

    let ui = ReadOnlyLedger::open(&path).unwrap();
    let detail = ui
        .thread_workflow_detail("helper:h-m5-two")
        .unwrap()
        .unwrap();
    let route = detail.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Route)
        .unwrap();
    assert!(route.is_ack);
    assert_eq!(
        route.detail_text.as_deref(),
        Some("已派发 profiler 开始排查内存。")
    );
    let delivers: Vec<_> = detail.runs[0]
        .steps
        .iter()
        .filter(|s| s.stage == StepStage::Deliver)
        .collect();
    assert_eq!(delivers.len(), 1);
    assert!(!delivers[0].is_ack);
    assert_eq!(
        delivers[0].detail_text.as_deref(),
        Some("补充结论：缓存池上限设置偏高，建议先下调至 256MB。")
    );
    let brief = db.thread_context_brief("helper:h-m5-two").unwrap().unwrap();
    assert_eq!(
        brief["prior_runs"][0]["reply"],
        "补充结论：缓存池上限设置偏高，建议先下调至 256MB。"
    );

    // 2. Explicit kind="ack" always merges into Route Ack
    let u2 = "c5000000000000000000000000000002";
    db.submit(u2, "检查磁盘空间").unwrap();
    let t2 = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-m5-2","call_id":c});
    db.claim(&t2("c2"), 4).unwrap();
    db.link_helper(
        "h-m5-explicit",
        "helper-agent",
        "hm-m5-2",
        "disk",
        &db.source(&t2("lh2"), u2).unwrap(),
    )
    .unwrap();
    db.reply_and_finish(
        &t2("r-explicit-ack"),
        u2,
        "收到，正在检查磁盘空间。",
        "ack",
        None,
        None,
        None,
    )
    .unwrap();
    let det2 = ui
        .thread_workflow_detail("helper:h-m5-explicit")
        .unwrap()
        .unwrap();
    let r2 = det2.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Route)
        .unwrap();
    assert!(r2.is_ack);
    assert_eq!(r2.detail_text.as_deref(), Some("收到，正在检查磁盘空间。"));
    assert_eq!(
        det2.runs[0]
            .steps
            .iter()
            .filter(|s| s.stage == StepStage::Deliver)
            .count(),
        0
    );

    // 3. Legacy Helper Run where enqueue_helper (seq) precedes a report_id=None reply -> stays Deliver!
    let u3 = "c5000000000000000000000000000003";
    db.submit(u3, "快速核对配置").unwrap();
    let t3 = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-m5-3","call_id":c});
    db.claim(&t3("c3"), 4).unwrap();
    db.link_helper(
        "h-m5-post-res",
        "helper-agent",
        "hm-m5-3",
        "fast_scout",
        &db.source(&t3("lh3"), u3).unwrap(),
    )
    .unwrap();
    db.enqueue_helper("helper-m5-post", "配置核对通过", u3)
        .unwrap();
    db.helper_returned("h-m5-post-res", "m5-post").unwrap();
    db.reply_and_finish(
        &t3("r-post"),
        u3,
        "核对结果：所有配置项均已通过。",
        "answer",
        None,
        None,
        None,
    )
    .unwrap();
    let det3 = ui
        .thread_workflow_detail("helper:h-m5-post-res")
        .unwrap()
        .unwrap();
    let r3 = det3.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Route)
        .unwrap();
    assert!(!r3.is_ack);
    let delivers3: Vec<_> = det3.runs[0]
        .steps
        .iter()
        .filter(|s| s.stage == StepStage::Deliver)
        .collect();
    assert_eq!(delivers3.len(), 1);
    assert!(!delivers3[0].is_ack);
    assert_eq!(
        delivers3[0].detail_text.as_deref(),
        Some("核对结果：所有配置项均已通过。")
    );
    let t3b = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-m5-3b","call_id":c});
    db.claim(&t3b("c3b"), 4).unwrap();
    db.finish(&t3b("f3b"), "report-helper-m5-post").unwrap();

    // 4. Fast Worker writes reports BEFORE Router writes initial Ack, while enqueue_report comes AFTER Ack:
    //    initial reply (reply.seq < enqueue_report.seq) MUST still merge into Route Ack!
    let u4 = "c5000000000000000000000000000004";
    db.submit(u4, "运行单元测试").unwrap();
    let t4 = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-m5-4","call_id":c});
    db.claim(&t4("c4"), 4).unwrap();
    let task4 = db
        .create_task(
            "Unit Tests",
            "Run test suite",
            &json!(["all green"]),
            "m5-worker-proj",
            &db.source(&t4("t4"), u4).unwrap(),
            "in_progress",
        )
        .unwrap();
    let tid4 = task4["id"].as_str().unwrap();
    let a4 = db
        .create_assignment(tid4, "worker-a", &db.source(&t4("a4"), u4).unwrap(), "test")
        .unwrap();
    db.bind_assignment(a4["id"].as_str().unwrap(), "w-m5-fast", None, None)
        .unwrap();
    // Worker writes report FIRST (earlier reports.created_at)
    let rep4 = db
        .add_report(
            "w-m5-fast",
            "wt-m5-fast",
            "cm5",
            "ready",
            "20 tests passed",
            &json!([]),
            None,
            &json!({"revision": 1, "source_message_id": u4}),
            true,
        )
        .unwrap();
    let rep4_id = rep4["id"].as_str().unwrap();
    // Router writes initial Ack reply (report_id=None) BEFORE enqueue_report enters chat_messages
    db.reply(
        &t4("r4-ack"),
        u4,
        "已派发 Worker 运行测试。",
        "ack",
        Some(tid4),
        None,
        None,
    )
    .unwrap();
    db.finish(&t4("f4-u"), u4).unwrap();
    // Later, enqueue_report enters chat_messages with a higher seq, followed by final Deliver reply
    db.enqueue_report(rep4_id, "20 tests passed", Some(u4), Some(tid4))
        .unwrap();
    let t4b = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-m5-4b","call_id":c});
    db.claim(&t4b("c4b"), 4).unwrap();
    db.reply_and_finish(
        &t4b("r4-final"),
        &format!("report-{rep4_id}"),
        "测试全部通过（20/20）。",
        "answer",
        Some(tid4),
        Some(rep4_id),
        None,
    )
    .unwrap();
    let det4 = ui
        .thread_workflow_detail("project:m5-worker-proj")
        .unwrap()
        .unwrap();
    let r4 = det4.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Route)
        .unwrap();
    assert!(r4.is_ack);
    assert_eq!(r4.detail_text.as_deref(), Some("已派发 Worker 运行测试。"));
    let delivers4: Vec<_> = det4.runs[0]
        .steps
        .iter()
        .filter(|s| s.stage == StepStage::Deliver)
        .collect();
    assert_eq!(delivers4.len(), 1);
    assert!(!delivers4[0].is_ack);
    assert_eq!(delivers4[0].linked_report_id.as_deref(), Some(rep4_id));
    assert_eq!(delivers4[0].secondary_ref.as_deref(), Some(tid4));
    assert!(
        det4.runs[0]
            .steps
            .iter()
            .all(|s| { s.stage == StepStage::Deliver || s.linked_report_id.is_none() })
    );
    assert_eq!(
        delivers4[0].detail_text.as_deref(),
        Some("测试全部通过（20/20）。")
    );

    // 5. Explicit `kind="ack"` followed immediately by `kind="answer"` (report_id=None) in the same Run:
    //    MUST stop legacy Ack inference so only `kind="ack"` merges into Route Ack and `answer` stays Deliver!
    let u5 = "c5000000000000000000000000000005";
    db.submit(u5, "检查服务健康状态").unwrap();
    let t5 = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-m5-5","call_id":c});
    db.claim(&t5("c5"), 4).unwrap();
    db.link_helper(
        "h-m5-exp-ans",
        "helper-agent",
        "hm-m5-5",
        "health_scout",
        &db.source(&t5("lh5"), u5).unwrap(),
    )
    .unwrap();
    db.reply(
        &t5("r5-ack"),
        u5,
        "已派发健康检查 Helper。",
        "ack",
        None,
        None,
        None,
    )
    .unwrap();
    db.reply_and_finish(
        &t5("r5-ans"),
        u5,
        "初步状态：主节点在线，正在等待从节点指标。",
        "answer",
        None,
        None,
        None,
    )
    .unwrap();
    let det5 = ui
        .thread_workflow_detail("helper:h-m5-exp-ans")
        .unwrap()
        .unwrap();
    let r5 = det5.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Route)
        .unwrap();
    assert!(r5.is_ack);
    assert_eq!(r5.detail_text.as_deref(), Some("已派发健康检查 Helper。"));
    let delivers5: Vec<_> = det5.runs[0]
        .steps
        .iter()
        .filter(|s| s.stage == StepStage::Deliver)
        .collect();
    assert_eq!(delivers5.len(), 1);
    assert!(!delivers5[0].is_ack);
    assert_eq!(
        delivers5[0].detail_text.as_deref(),
        Some("初步状态：主节点在线，正在等待从节点指标。")
    );

    // 6. Explicit `kind="ack"` + enqueue_helper result event + final `kind="answer"` -> 1 Route Ack + 1 Deliver.
    let u6 = "c5000000000000000000000000000006";
    db.submit(u6, "验证证书有效期").unwrap();
    let t6 = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-m5-6","call_id":c});
    db.claim(&t6("c6"), 4).unwrap();
    db.link_helper(
        "h-m5-exp-res",
        "helper-agent",
        "hm-m5-6",
        "cert_scout",
        &db.source(&t6("lh6"), u6).unwrap(),
    )
    .unwrap();
    db.reply_and_finish(
        &t6("r6-ack"),
        u6,
        "正在核验 TLS 证书有效期。",
        "ack",
        None,
        None,
        None,
    )
    .unwrap();
    db.enqueue_helper("helper-m5-cert", "证书剩余 87 天有效", u6)
        .unwrap();
    db.helper_returned("h-m5-exp-res", "m5-cert").unwrap();
    let t6b = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-m5-6b","call_id":c});
    db.claim(&t6b("c6b"), 4).unwrap();
    db.reply_and_finish(
        &t6b("r6-final"),
        "report-helper-m5-cert",
        "证书健康，剩余 87 天有效。",
        "answer",
        None,
        Some("helper-m5-cert"),
        None,
    )
    .unwrap();
    let det6 = ui
        .thread_workflow_detail("helper:h-m5-exp-res")
        .unwrap()
        .unwrap();
    let r6 = det6.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Route)
        .unwrap();
    assert!(r6.is_ack);
    assert_eq!(r6.detail_text.as_deref(), Some("正在核验 TLS 证书有效期。"));
    let delivers6: Vec<_> = det6.runs[0]
        .steps
        .iter()
        .filter(|s| s.stage == StepStage::Deliver)
        .collect();
    assert_eq!(delivers6.len(), 1);
    assert!(!delivers6[0].is_ack);
    assert_eq!(
        delivers6[0].linked_report_id.as_deref(),
        Some("helper-m5-cert")
    );
    assert_eq!(
        delivers6[0].detail_text.as_deref(),
        Some("证书健康，剩余 87 天有效。")
    );
}

#[test]
fn v11_consultation_reply_projects_without_mutating_thread_or_task_sources() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    let task = |scope: &str| {
        db.create_task(scope, "goal", &json!([]), scope, &Value::Null, "todo")
            .unwrap()["id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let a = task("A");
    let b = task("B");
    let explicit = "11000000000000000000000000000003";
    let prefixed = "11000000000000000000000000000004";
    db.submit(U, "How is A?").unwrap();
    db.submit(V, "Compare two projects").unwrap();
    db.submit_in_thread(explicit, "Compare", Some("project:A"))
        .unwrap();
    db.submit(prefixed, "[Project: A] Status?").unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    db.reply_checked(&ctx("v-a"), V, "A status", "answer", Some(&a), None, None)
        .unwrap();
    for (mid, tid) in [(U, &a), (V, &b), (explicit, &b), (prefixed, &b)] {
        db.reply_and_finish(
            &ctx(mid),
            mid,
            "Current status",
            "answer",
            Some(tid),
            None,
            None,
        )
        .unwrap();
    }
    let alias = format!("req:{U}");
    let follow = "11000000000000000000000000000005";
    let related = "11000000000000000000000000000006";
    db.submit_in_thread(follow, "More?", Some(&alias)).unwrap();
    db.submit_related(related, "And?", Some(U)).unwrap();
    let ui = ReadOnlyLedger::open(&path).unwrap();
    let detail = ui.thread_workflow_detail(&alias).unwrap().unwrap();
    assert_eq!(detail.thread.id, "project:A");
    assert_eq!(
        detail.thread.request_ids,
        [U, explicit, prefixed, follow, related]
    );
    assert_eq!(detail.thread.task_ids, [a.as_str()]);
    let steps = &detail.runs[0].steps;
    assert_eq!(steps.len(), 3);
    assert_eq!(steps[1].stage, StepStage::Route);
    assert!(!steps[1].is_ack);
    assert_eq!(steps[2].stage, StepStage::Deliver);
    assert_eq!(steps[2].secondary_ref.as_deref(), Some(a.as_str()));
    assert!(steps.iter().all(|s| s.linked_report_id.is_none()));
    assert!(db.chat_get(U).unwrap()["thread_id"].is_null());
    assert_eq!(db.submit(U, "How is A?").unwrap()["id"], U);
    assert!(!db.task_chat_source(&a, U).unwrap());
    let mixed = ui
        .thread_workflow_detail(&format!("req:{V}"))
        .unwrap()
        .unwrap();
    assert_eq!(mixed.thread.kind, ThreadKind::Adhoc);
    assert_eq!(mixed.thread.request_ids, [V]);
    assert_eq!(
        mixed.runs[0]
            .steps
            .iter()
            .filter(|s| s.stage == StepStage::Deliver)
            .count(),
        2
    );
}

#[test]
fn v11_worker_alert_correlation_post_alert_delivery_and_continuation() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.submit(U, "Run tests").unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    let src = |call| db.source(&ctx(call), U).unwrap();
    let task = db
        .create_task("Tests", "run", &json!([]), "CI", &src("task"), "todo")
        .unwrap();
    let tid = task["id"].as_str().unwrap();
    let assignment = db
        .create_assignment(tid, "worker", &src("assign"), "run")
        .unwrap();
    let aid = assignment["id"].as_str().unwrap();
    let create = db.claim_effect("owner").unwrap();
    db.bind_assignment(aid, "ws", create["id"].as_str(), Some("owner"))
        .unwrap();
    let targets = |turn: &str, send: &Value, outcome: &str| {
        let host_mid = send["payload"]["host_request_id"]
            .as_str()
            .unwrap()
            .to_owned();
        db.worker_turn_alert_targets("ws", turn, &[host_mid], outcome)
            .unwrap()
    };
    let pending = db.list_effects(Some("pending"), 8).unwrap();
    assert!(targets("wt", &pending[0], "failed").is_empty());
    let send = db.claim_effect("owner").unwrap();
    assert!(targets("wt", &send, "failed").is_empty());
    db.finish_effect(send["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    let mut body = targets("wt", &send, "failed").pop().unwrap();
    assert_eq!(body["parent"], U);
    body["session_id"] = "ws".into();
    body["turn_id"] = "wt".into();
    body["outcome"] = "failed".into();
    let body = body.to_string();
    let rid = format!("worker-alert-{aid}-wt");
    let alert = db
        .enqueue_worker_alert(&rid, &body, Some(U), Some(tid))
        .unwrap();
    assert_eq!(
        alert,
        db.enqueue_worker_alert(&rid, &body, Some(U), Some(tid))
            .unwrap()
    );
    let mid = alert["id"].as_str().unwrap();
    assert!(
        db.enqueue_worker_alert("worker-alert-bad", &body, Some(mid), Some(tid))
            .is_err()
    );
    db.reply_and_finish(
        &ctx("post"),
        U,
        "Worker stopped",
        "answer",
        Some(tid),
        None,
        None,
    )
    .unwrap();
    assert_eq!(
        db.claim(&ctx("claim-alert"), 8).unwrap()[0]["kind"],
        "worker_alert"
    );
    assert!(db.source(&ctx("unauthorized"), mid).is_err());
    assert!(
        db.reply_checked(
            &ctx("bad"),
            mid,
            "wrong",
            "answer",
            Some("other"),
            Some(&rid),
            None
        )
        .is_err()
    );
    db.reply_and_finish(
        &ctx("relay"),
        mid,
        "Blocked",
        "answer",
        Some(tid),
        Some(&rid),
        None,
    )
    .unwrap();
    let ui = ReadOnlyLedger::open(&path).unwrap();
    let workflow = || ui.thread_workflow_detail("project:CI").unwrap().unwrap();
    let before = workflow();
    let steps = &before.runs[0].steps;
    assert!(steps.iter().all(|s| !s.is_ack));
    let deliveries: Vec<_> = steps
        .iter()
        .filter(|s| s.stage == StepStage::Deliver)
        .collect();
    assert_eq!(deliveries.len(), 2);
    assert_eq!(deliveries[0].detail_text.as_deref(), Some("Worker stopped"));
    assert!(deliveries[0].linked_report_id.is_none());
    assert_eq!(
        deliveries[1].linked_report_id.as_deref(),
        Some(rid.as_str())
    );
    let execute = || {
        workflow().runs[0]
            .steps
            .iter()
            .find(|s| s.stage == StepStage::Execute)
            .unwrap()
            .status
            .clone()
    };
    assert_eq!(execute(), "failed");
    let exec_turn = || {
        workflow().runs[0]
            .steps
            .iter()
            .find(|s| s.stage == StepStage::Execute)
            .unwrap()
            .run_turn_id
            .clone()
    };
    assert_eq!(exec_turn().as_deref(), Some("wt"));
    let pending = db.queue_send(aid, "Continue", &Value::Null).unwrap();
    assert!(targets("wt-silent", &pending, "failed").is_empty());
    let next = db.claim_effect("owner").unwrap();
    assert!(targets("wt-silent", &next, "failed").is_empty());
    db.finish_effect(next["id"].as_str().unwrap(), "owner", "sent", &json!({}))
        .unwrap();
    assert_eq!(execute(), "running");
    let mut silent = targets("wt-silent", &next, "completed").pop().unwrap();
    silent["session_id"] = "ws".into();
    silent["turn_id"] = "wt-silent".into();
    silent["outcome"] = "completed".into();
    db.enqueue_worker_alert(
        &format!("worker-alert-{aid}-wt-silent"),
        &silent.to_string(),
        Some(U),
        Some(tid),
    )
    .unwrap();
    assert_eq!(execute(), "ended");
    assert_eq!(exec_turn().as_deref(), Some("wt-silent"));
    let mut stale = targets("wt-ready", &next, "failed").pop().unwrap();
    stale["session_id"] = "ws".into();
    stale["turn_id"] = "wt-ready".into();
    stale["outcome"] = "failed".into();
    db.add_report(
        "ws",
        "wt-ready",
        "ready",
        "ready",
        "passed",
        &json!([]),
        None,
        &json!({"revision":1,"source_message_id":U}),
        true,
    )
    .unwrap();
    for outcome in ["failed", "cancelled", "completed"] {
        assert!(targets("wt-ready", &next, outcome).is_empty());
    }
    let skipped = db
        .enqueue_worker_alert("worker-alert-stale", &stale.to_string(), Some(U), Some(tid))
        .unwrap();
    assert!(skipped["skipped"].is_string());
    assert!(db.chat_get("report-worker-alert-stale").is_err());
    assert_eq!(execute(), "done");
    assert_eq!(exec_turn().as_deref(), Some("wt-ready"));
}

#[test]
fn v11_exact_worker_binding_isolates_queued_direct_and_reused_turns() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.submit(U, "A").unwrap();
    db.submit(V, "B").unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    let task = db
        .create_task(
            "Work",
            "run",
            &json!([]),
            "CI",
            &db.source(&ctx("task"), U).unwrap(),
            "todo",
        )
        .unwrap();
    let tid = task["id"].as_str().unwrap();
    let a = db
        .create_assignment(tid, "worker", &db.source(&ctx("assign"), U).unwrap(), "A")
        .unwrap();
    let aid = a["id"].as_str().unwrap();
    let create = db.claim_effect("owner").unwrap();
    db.bind_assignment(aid, "session", create["id"].as_str(), Some("owner"))
        .unwrap();
    let accept = || {
        let send = db.claim_effect("owner").unwrap();
        assert_eq!(send["kind"], "send");
        db.finish_effect(send["id"].as_str().unwrap(), "owner", "sent", &json!({}))
            .unwrap();
        send["payload"]["host_request_id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let targets = |turn: &str, mid: &String, outcome: &str| {
        db.worker_turn_alert_targets("session", turn, std::slice::from_ref(mid), outcome)
            .unwrap()
    };
    let first = accept();
    db.register_direct_message("dm", "worker", aid, Some("session"), "private", None)
        .unwrap();
    db.queue_direct_worker_send(
        "dm",
        aid,
        "private",
        &json!({"session_id":"session","turn_id":"direct","call_id":"dm","direct_message_id":"dm"}),
    )
    .unwrap();
    let direct = accept();
    // A is still running while the Direct follow-up has already been accepted.
    assert_eq!(targets("A", &first, "failed")[0]["parent"], U);
    let send_b = db
        .queue_send(aid, "B", &db.source(&ctx("follow"), V).unwrap())
        .unwrap();
    let second = accept();
    assert!(targets("D", &direct, "failed").is_empty());
    assert!(
        db.worker_turn_alert_targets("session", "D", &[], "failed")
            .unwrap()
            .is_empty()
    );
    assert_eq!(targets("A", &first, "failed")[0]["parent"], U);
    for (call, mid) in [("ack-a", U), ("ack-b", V)] {
        db.reply_and_finish(&ctx(call), mid, "Dispatched", "ack", Some(tid), None, None)
            .unwrap();
    }
    // A's progress can land after B's acceptance, even with exactly equal timestamps.
    db.add_report(
        "session",
        "A",
        "progress",
        "progress",
        "partial",
        &json!([]),
        None,
        &json!({"revision":1,"source_message_id":U}),
        true,
    )
    .unwrap();
    assert_eq!(targets("B", &second, "completed")[0]["parent"], V);
    db.with_db(|c| c.execute("UPDATE reports SET created_at=(SELECT updated_at FROM effects WHERE id=?) WHERE turn_id='A'", [send_b["id"].as_str().unwrap()]).map_err(|e|e.to_string())).unwrap();
    assert!(targets("A", &first, "completed").is_empty());
    for (turn, mid, outcome, parent) in [("A", &first, "failed", U), ("B", &second, "completed", V)]
    {
        let mut alert = targets(turn, mid, outcome).pop().unwrap();
        assert_eq!(alert["parent"], parent);
        alert["session_id"] = "session".into();
        alert["turn_id"] = turn.into();
        alert["outcome"] = outcome.into();
        let event = db
            .enqueue_worker_alert(
                &format!("worker-alert-{aid}-{turn}"),
                &alert.to_string(),
                Some(parent),
                Some(tid),
            )
            .unwrap();
        assert_eq!(event["reply_to"], parent);
    }
    let ui = ReadOnlyLedger::open(&path).unwrap();
    let workflow = || ui.thread_workflow_detail("project:CI").unwrap().unwrap();
    let detail = workflow();
    for (run, turn, status) in [(0, "A", "failed"), (1, "B", "ended")] {
        let exec = detail.runs[run]
            .steps
            .iter()
            .find(|s| s.stage == StepStage::Execute)
            .unwrap();
        assert_eq!(exec.run_turn_id.as_deref(), Some(turn));
        assert_eq!(exec.status, status);
    }
    // A later failed Turn on A's Run must override the older progress Turn identity.
    db.queue_send(
        aid,
        "resume A",
        &json!({"session_id":"router","turn_id":"resume","call_id":"send","chat_message_id":U}),
    )
    .unwrap();
    let resume = accept();
    let mut alert = targets("resume-A", &resume, "failed").pop().unwrap();
    alert["session_id"] = "session".into();
    alert["turn_id"] = "resume-A".into();
    alert["outcome"] = "failed".into();
    db.enqueue_worker_alert(
        &format!("worker-alert-{aid}-resume-A"),
        &alert.to_string(),
        Some(U),
        Some(tid),
    )
    .unwrap();
    assert_eq!(
        workflow().runs[0]
            .steps
            .iter()
            .find(|s| s.stage == StepStage::Execute)
            .unwrap()
            .run_turn_id
            .as_deref(),
        Some("resume-A")
    );
}

#[test]
fn v11_direct_binding_and_reconciliation_expose_live_turn_before_settlement() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.submit(U, "Build").unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    let src = |call| db.source(&ctx(call), U).unwrap();
    let task = db
        .create_task("Build", "goal", &json!([]), "CI", &src("task"), "todo")
        .unwrap();
    let tid = task["id"].as_str().unwrap();
    let assignment = db
        .create_assignment(tid, "worker", &src("assign"), "build")
        .unwrap();
    let aid = assignment["id"].as_str().unwrap();
    let create = db.claim_effect("owner").unwrap();
    db.bind_assignment(aid, "ws", create["id"].as_str(), Some("owner"))
        .unwrap();
    let task_send = db.claim_effect("owner").unwrap();
    db.finish_effect(
        task_send["id"].as_str().unwrap(),
        "owner",
        "sent",
        &json!({}),
    )
    .unwrap();
    db.reply_and_finish(&ctx("ack"), U, "Dispatched", "ack", Some(tid), None, None)
        .unwrap();
    let ui = ReadOnlyLedger::open(&path).unwrap();
    for dm in ["by-request", "by-id", "resolved", "receipt"] {
        db.register_direct_message(dm, "worker", aid, Some("ws"), "private", None)
            .unwrap();
        let queued = db
            .queue_direct_worker_send(
                dm,
                aid,
                "private",
                &json!({
                    "session_id":"ws","turn_id":"direct","call_id":dm,"direct_message_id":dm
                }),
            )
            .unwrap();
        let request = queued["host_request_id"].as_str().unwrap();
        let effect = db.claim_effect("owner").unwrap();
        let id = effect["id"].as_str().unwrap();
        let turn = format!("turn-direct-live-{dm}");
        let read = || {
            db.all("SELECT state,reply_turn_id,reply_text,answered_at FROM agent_direct_messages WHERE id=?", [dm]).unwrap().remove(0)
        };
        let execute = || {
            ui.thread_workflow_detail("project:CI")
                .unwrap()
                .unwrap()
                .runs
                .into_iter()
                .find(|run| run.request_id == dm)
                .unwrap()
                .steps
                .into_iter()
                .find(|s| s.stage == StepStage::Execute)
                .unwrap()
        };
        assert!(
            !db.bind_direct_message_turn(
                task_send["payload"]["host_request_id"].as_str().unwrap(),
                "unrelated-task"
            )
            .unwrap()
        );
        assert!(execute().run_turn_id.is_none());
        if dm == "resolved" {
            db.finish_effect(id, "owner", "unknown", &json!({"reason":"receipt missing"}))
                .unwrap();
            db.resolve_send(id, request, &turn).unwrap();
        } else if dm == "receipt" {
            db.finish_effect(id, "owner", "sent", &json!({"bound_turn_id":turn}))
                .unwrap();
        } else {
            db.finish_effect(id, "owner", "sent", &json!({})).unwrap();
            assert!(
                db.bind_direct_message_turn(if dm == "by-id" { dm } else { request }, &turn)
                    .unwrap()
            );
        }
        assert!(!db.bind_direct_message_turn(request, &turn).unwrap());
        assert!(!db.bind_direct_message_turn(dm, "wrong-turn").unwrap());
        let live = read();
        assert_eq!(live["state"], "queued_effect");
        assert_eq!(live["reply_turn_id"], turn);
        assert!(live["reply_text"].is_null() && live["answered_at"].is_null());
        assert_eq!(execute().run_turn_id.as_deref(), Some(turn.as_str()));
        assert_eq!(execute().status, "running");
        if dm == "resolved" {
            // A pre-upgrade ledger can have the binding only in effects.result.
            db.with_db(|c| {
                c.execute(
                    "UPDATE agent_direct_messages SET reply_turn_id=NULL WHERE id=?",
                    [dm],
                )
                .map_err(|e| e.to_string())
            })
            .unwrap();
            assert_eq!(execute().run_turn_id.as_deref(), Some(turn.as_str()));
            assert!(read()["reply_turn_id"].is_null());
            assert!(db.bind_direct_message_turn(dm, &turn).unwrap());
        }
        assert!(
            !db.complete_direct_worker(dm, "answered", Some("wrong"), Some("other"), None)
                .unwrap()
        );
        assert!(
            db.complete_direct_worker(dm, "answered", Some("done"), Some(&turn), None)
                .unwrap()
        );
        assert_eq!(read()["state"], "answered");
        assert_eq!(read()["reply_text"], "done");
        assert!(read()["answered_at"].is_i64());
        assert!(!db.bind_direct_message_turn(dm, "late").unwrap());
        assert_eq!(execute().status, "done");
    }
}

#[test]
fn v11_direct_delivery_failures_do_not_change_task_execution_or_alerts() {
    for mode in ["rejected", "unknown", "restart"] {
        let dir = tempdir().unwrap();
        let path = dir.path().join("ledger");
        let db = Store::open(&path).unwrap();
        db.submit(U, "Task A").unwrap();
        db.claim(&ctx("claim"), 8).unwrap();
        let src = |call| db.source(&ctx(call), U).unwrap();
        let task = db
            .create_task("Task A", "goal", &json!([]), "CI", &src("task"), "todo")
            .unwrap();
        let tid = task["id"].as_str().unwrap();
        let assignment = db
            .create_assignment(tid, "worker", &src("assign"), "A")
            .unwrap();
        let aid = assignment["id"].as_str().unwrap();
        let create = db.claim_effect("owner").unwrap();
        db.bind_assignment(aid, "ws", create["id"].as_str(), Some("owner"))
            .unwrap();
        let task_send = db.claim_effect("owner").unwrap();
        db.finish_effect(
            task_send["id"].as_str().unwrap(),
            "owner",
            "sent",
            &json!({}),
        )
        .unwrap();
        let bound = [task_send["payload"]["host_request_id"]
            .as_str()
            .unwrap()
            .to_owned()];
        db.reply_and_finish(&ctx("ack"), U, "Dispatched", "ack", Some(tid), None, None)
            .unwrap();
        let before_task = db.get_task(tid).unwrap();
        let before_assignment = db.get_assignment(aid).unwrap();
        assert_eq!(before_assignment["status"], "dispatched");
        db.register_direct_message("D", "worker", aid, Some("ws"), "private", None)
            .unwrap();
        let dm = db
            .queue_direct_worker_send(
                "D",
                aid,
                "private",
                &json!({
                    "session_id":"ws","turn_id":"direct","call_id":"D","direct_message_id":"D"
                }),
            )
            .unwrap();
        let direct = db.claim_effect("owner").unwrap();
        let eid = direct["id"].as_str().unwrap();
        assert_eq!(dm["host_request_id"], direct["payload"]["host_request_id"]);
        match mode {
            "rejected" => {
                db.finish_effect(eid, "owner", "done", &json!({"rejected":"refused"}))
                    .unwrap();
            }
            "unknown" => {
                db.finish_effect(
                    eid,
                    "owner",
                    "unknown",
                    &json!({"reason":"connection closing"}),
                )
                .unwrap();
            }
            _ => assert_eq!(db.recover_effects("next-owner").unwrap(), 1),
        }
        assert_eq!(db.get_assignment(aid).unwrap(), before_assignment, "{mode}");
        assert_eq!(db.get_task(tid).unwrap(), before_task, "{mode}");
        let direct_row = || {
            db.all(
                "SELECT state,error FROM agent_direct_messages WHERE id='D'",
                [],
            )
            .unwrap()
            .remove(0)
        };
        let rejected = mode == "rejected";
        assert_eq!(
            direct_row()["state"],
            if rejected { "failed" } else { "unknown" }
        );
        assert!(direct_row()["error"].is_string());
        let effect = db.get_effect(eid).unwrap();
        assert_eq!(effect["state"], if rejected { "done" } else { "unknown" });
        if rejected {
            assert_eq!(effect["result"]["rejected"], "refused");
        }
        let detail = ReadOnlyLedger::open(&path)
            .unwrap()
            .thread_workflow_detail("project:CI")
            .unwrap()
            .unwrap();
        let run = detail.runs.iter().find(|r| r.request_id == U).unwrap();
        assert_eq!(run.status, "running");
        assert!(
            run.steps
                .iter()
                .any(|s| s.stage == StepStage::Execute && s.status == "running")
        );
        for outcome in ["completed", "failed", "cancelled"] {
            let targets = db
                .worker_turn_alert_targets("ws", "TA", &bound, outcome)
                .unwrap();
            assert_eq!(targets.len(), 1, "{mode} / {outcome}");
            assert_eq!(targets[0]["send_id"], task_send["id"]);
            assert_eq!(targets[0]["parent"], U);
        }
        assert!(db.claim_effect("next-owner").unwrap().is_null());
        if !rejected {
            let follow = db.queue_send(aid, "follow up", &Value::Null).unwrap();
            assert!(db.claim_effect("next-owner").unwrap().is_null());
            db.resolve_send(eid, dm["host_request_id"].as_str().unwrap(), "TD")
                .unwrap();
            assert_eq!(db.get_assignment(aid).unwrap(), before_assignment);
            assert_eq!(db.get_task(tid).unwrap(), before_task);
            assert_eq!(direct_row()["state"], "queued_effect");
            assert_eq!(db.claim_effect("next-owner").unwrap()["id"], follow["id"]);
        }
    }
}

fn check_delayed_worker_alert(latest_ready: bool) {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.submit(U, "Build").unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    let src = |call| db.source(&ctx(call), U).unwrap();
    let task = db
        .create_task("work", "goal", &json!([]), "CI", &src("task"), "todo")
        .unwrap();
    let tid = task["id"].as_str().unwrap();
    let assignment = db
        .create_assignment(tid, "worker", &src("assign"), "A")
        .unwrap();
    let aid = assignment["id"].as_str().unwrap();
    let create = db.claim_effect("owner").unwrap();
    db.bind_assignment(aid, "ws", create["id"].as_str(), Some("owner"))
        .unwrap();
    let accept = || {
        let send = db.claim_effect("owner").unwrap();
        db.finish_effect(send["id"].as_str().unwrap(), "owner", "sent", &json!({}))
            .unwrap();
        send["payload"]["host_request_id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let fail = |turn: &str, host_mid: String| {
        let mut alert = db
            .worker_turn_alert_targets("ws", turn, &[host_mid], "failed")
            .unwrap()
            .pop()
            .unwrap();
        alert["session_id"] = "ws".into();
        alert["turn_id"] = turn.into();
        alert["outcome"] = "failed".into();
        let rid = format!("worker-alert-{aid}-{turn}");
        let event = db
            .enqueue_worker_alert(&rid, &alert.to_string(), Some(U), Some(tid))
            .unwrap();
        assert_eq!(event["report_id"], rid);
        rid
    };
    let first = accept();
    db.queue_send(aid, "continue", &src("resume")).unwrap();
    let next = accept();
    // Dispatch order must be stable even when both sends have the same timestamp.
    db.with_db(|c| {
        c.execute("UPDATE effects SET created_at=1 WHERE kind='send'", [])
            .map_err(|e| e.to_string())
    })
    .unwrap();
    db.reply_and_finish(&ctx("ack"), U, "Dispatched", "ack", Some(tid), None, None)
        .unwrap();
    if latest_ready {
        let binding = db.report_binding(aid, &next).unwrap();
        db.add_report(
            "ws",
            "TC",
            "report",
            "ready",
            "success",
            &json!([]),
            None,
            &binding,
            true,
        )
        .unwrap();
    } else {
        fail("TB", next);
    }
    let rid = fail("TA", first);
    db.claim(&ctx("results"), 8).unwrap();
    db.reply_and_finish(
        &ctx("relay"),
        &format!("report-{rid}"),
        "Earlier issue",
        "answer",
        Some(tid),
        Some(&rid),
        None,
    )
    .unwrap();
    let detail = ReadOnlyLedger::open(&path)
        .unwrap()
        .thread_workflow_detail("project:CI")
        .unwrap()
        .unwrap();
    let steps = &detail.runs[0].steps;
    let exec = steps
        .iter()
        .find(|s| s.stage == StepStage::Execute)
        .unwrap();
    assert_eq!(
        exec.run_turn_id.as_deref(),
        Some(if latest_ready { "TC" } else { "TB" })
    );
    assert_eq!(exec.status, if latest_ready { "done" } else { "failed" });
    assert!(
        steps.iter().any(|s| s.stage == StepStage::Deliver
            && s.linked_report_id.as_deref() == Some(rid.as_str()))
    );
}

#[test]
fn v11_recovered_failure_cannot_replace_newer_ready_turn() {
    check_delayed_worker_alert(true);
}

#[test]
fn v11_recovered_failure_cannot_replace_newer_failed_turn() {
    check_delayed_worker_alert(false);
}

#[test]
fn v11_cancelled_progress_never_remains_running() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.submit(U, "Build").unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    let task = db
        .create_task(
            "Build",
            "build",
            &json!([]),
            "CI",
            &db.source(&ctx("task"), U).unwrap(),
            "todo",
        )
        .unwrap();
    let tid = task["id"].as_str().unwrap();
    let a = db
        .create_assignment(
            tid,
            "worker",
            &db.source(&ctx("assign"), U).unwrap(),
            "build",
        )
        .unwrap();
    let create = db.claim_effect("seed").unwrap();
    db.bind_assignment(
        a["id"].as_str().unwrap(),
        "session",
        create["id"].as_str(),
        Some("seed"),
    )
    .unwrap();
    let send = db.claim_effect("seed").unwrap();
    db.finish_effect(send["id"].as_str().unwrap(), "seed", "sent", &json!({}))
        .unwrap();
    db.reply_and_finish(&ctx("ack"), U, "Dispatched", "ack", Some(tid), None, None)
        .unwrap();
    db.add_report(
        "session",
        "work",
        "progress",
        "progress",
        "partial",
        &json!([]),
        None,
        &json!({"revision":1,"source_message_id":U}),
        true,
    )
    .unwrap();
    let ui = ReadOnlyLedger::open(&path).unwrap();
    let run = || {
        ui.thread_workflow_detail("project:CI")
            .unwrap()
            .unwrap()
            .runs
            .remove(0)
    };
    assert!(
        run()
            .steps
            .iter()
            .any(|s| s.stage == StepStage::Report && s.status == "running")
    );
    db.cancel_task_ui(tid, Some(1), None).unwrap();
    let cancelled = run();
    assert_eq!(cancelled.status, "cancelled");
    assert_eq!(cancelled.rollup.cancelled, 1);
    assert_eq!(cancelled.rollup.failed, 0);
    let step_status = |stage| {
        cancelled
            .steps
            .iter()
            .find(|s| s.stage == stage)
            .unwrap()
            .status
            .as_str()
    };
    assert_eq!(step_status(StepStage::Execute), "cancelled");
    assert_ne!(step_status(StepStage::Report), "running");
}

#[test]
fn v11_unique_legacy_helper_promotion_beats_conflicting_reply_project() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    let b = db
        .create_task("B", "other", &json!([]), "B", &Value::Null, "todo")
        .unwrap();
    db.submit(U, "Investigate").unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    db.link_helper(
        "H",
        "helper",
        "msg",
        "scout",
        &db.source(&ctx("link"), U).unwrap(),
    )
    .unwrap();
    db.reply_and_finish(
        &ctx("reply"),
        U,
        "related",
        "answer",
        b["id"].as_str(),
        None,
        None,
    )
    .unwrap();
    db.with_db(|c| {
        c.execute(
            "INSERT INTO thread_meta(thread_id,promoted_scope,updated_at) VALUES('helper:H','A',1)",
            [],
        )
        .map_err(|e| e.to_string())
    })
    .unwrap();
    db.submit_in_thread(V, "Follow up", Some("helper:H"))
        .unwrap();
    let ui = ReadOnlyLedger::open(&path).unwrap();
    for alias in [
        "helper:H".to_owned(),
        format!("req:{U}"),
        format!("req:{V}"),
    ] {
        let detail = ui.thread_workflow_detail(&alias).unwrap().unwrap();
        assert_eq!(detail.thread.id, "project:A");
        assert_eq!(detail.thread.request_ids, [U, V]);
    }
}

#[test]
fn v12_settlement_facts_prevent_false_running_for_paused_progress_and_legacy_waiting() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();
    db.submit(U, "[Project: ledger-app]\nRun backup and sync")
        .unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    let src = |call| db.source(&ctx(call), U).unwrap();

    // Task 1: Worker reports paused + Turn settles completed
    let t1 = db
        .create_task(
            "Backup",
            "backup db",
            &json!([]),
            "ledger-app",
            &src("t1"),
            "todo",
        )
        .unwrap();
    let tid1 = t1["id"].as_str().unwrap();
    let a1 = db
        .create_assignment(tid1, "w-prof-1", &src("a1"), "implement backup")
        .unwrap();
    let aid1 = a1["id"].as_str().unwrap();
    let c1 = db.claim_effect("own").unwrap();
    db.bind_assignment(aid1, "ws-1", c1["id"].as_str(), Some("own"))
        .unwrap();
    let s1 = db.claim_effect("own").unwrap();
    db.finish_effect(s1["id"].as_str().unwrap(), "own", "sent", &json!({}))
        .unwrap();
    let hreq1 = s1["payload"]["host_request_id"]
        .as_str()
        .unwrap()
        .to_owned();

    // Task 2: Worker reports progress-only + Turn settles completed -> ended_no_delivery
    let t2 = db
        .create_task(
            "Sync",
            "sync db",
            &json!([]),
            "ledger-app",
            &src("t2"),
            "todo",
        )
        .unwrap();
    let tid2 = t2["id"].as_str().unwrap();
    let a2 = db
        .create_assignment(tid2, "w-prof-2", &src("a2"), "implement sync")
        .unwrap();
    let aid2 = a2["id"].as_str().unwrap();
    let c2 = db.claim_effect("own").unwrap();
    db.bind_assignment(aid2, "ws-2", c2["id"].as_str(), Some("own"))
        .unwrap();
    let s2 = db.claim_effect("own").unwrap();
    db.finish_effect(s2["id"].as_str().unwrap(), "own", "sent", &json!({}))
        .unwrap();
    let hreq2 = s2["payload"]["host_request_id"]
        .as_str()
        .unwrap()
        .to_owned();

    db.reply_and_finish(
        &ctx("ack"),
        U,
        "Dispatched both",
        "ack",
        Some(tid1),
        None,
        None,
    )
    .unwrap();

    db.add_report_with_waiting(
        "ws-1",
        "wt-1",
        "rc-1",
        "paused",
        "Need target bucket path",
        &json!([]),
        Some("Confirm path"),
        Some("coordinator"),
        &json!({"revision": 1, "source_message_id": U}),
        true,
    )
    .unwrap();
    assert_eq!(
        db.record_send_turn_settlement("ws-1", "wt-1", &[hreq1], "completed", 10_000)
            .unwrap(),
        1
    );

    db.add_report(
        "ws-2",
        "wt-2",
        "rc-2",
        "progress",
        "Halfway through sync",
        &json!([]),
        None,
        &json!({"revision": 1, "source_message_id": U}),
        true,
    )
    .unwrap();
    assert_eq!(
        db.record_send_turn_settlement("ws-2", "wt-2", &[hreq2], "completed", 10_050)
            .unwrap(),
        1
    );

    let ui = ReadOnlyLedger::open(&path).unwrap();
    let threads = ui.flow_threads().unwrap();
    let thread = threads
        .iter()
        .find(|t| t.id == "project:ledger-app")
        .unwrap();
    assert!(
        !thread.active,
        "paused + ended_no_delivery thread must NOT be active"
    );

    let detail = ui
        .thread_workflow_detail("project:ledger-app")
        .unwrap()
        .unwrap();
    let run = &detail.runs[0];
    assert_eq!(run.status, "paused");
    assert_eq!(run.rollup.running, 0);
    assert_eq!(run.rollup.paused, 1);
    assert_eq!(run.rollup.ended_no_delivery, 1);
    assert_eq!(run.rollup.done, 0);

    let exec1 = run
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute && s.secondary_ref.as_deref() == Some(aid1))
        .unwrap();
    assert_eq!(exec1.status, "paused");
    assert_eq!(exec1.badge.as_deref(), Some("paused"));
    let exec2 = run
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute && s.secondary_ref.as_deref() == Some(aid2))
        .unwrap();
    assert_eq!(exec2.status, "ended");
    assert_eq!(exec2.badge.as_deref(), Some("ended_no_delivery"));
    let rep_prog = run
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Report && s.semantic_kind.as_deref() == Some("progress"))
        .unwrap();
    assert_eq!(rep_prog.to_label.as_deref(), Some("Router"));
    let rep_paused = run
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Report && s.semantic_kind.as_deref() == Some("paused"))
        .unwrap();
    assert_eq!(rep_paused.to_label.as_deref(), Some("Router"));

    // Legacy DB without send_executions row + raw 'waiting' report -> still paused and active=false!
    db.with_db(|c| {
        c.execute("DELETE FROM send_executions", [])
            .map_err(|e| e.to_string())?;
        c.execute(
            "UPDATE reports SET kind='waiting' WHERE assignment_id=?1",
            [aid1],
        )
        .map_err(|e| e.to_string())?;
        c.execute("UPDATE tasks SET blocked_reason=NULL WHERE id=?1", [tid1])
            .map_err(|e| e.to_string())?;
        c.execute("UPDATE tasks SET status='done' WHERE id=?1", [tid2])
            .map_err(|e| e.to_string())?;
        Ok(())
    })
    .unwrap();
    let legacy_ui = ReadOnlyLedger::open(&path).unwrap();
    let legacy_thread = legacy_ui
        .flow_threads()
        .unwrap()
        .into_iter()
        .find(|t| t.id == "project:ledger-app")
        .unwrap();
    assert!(!legacy_thread.active);
    let legacy_detail = legacy_ui
        .thread_workflow_detail("project:ledger-app")
        .unwrap()
        .unwrap();
    let legacy_exec1 = legacy_detail.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute && s.secondary_ref.as_deref() == Some(aid1))
        .unwrap();
    assert_eq!(legacy_exec1.status, "paused");
    let legacy_rep = legacy_detail
        .reports
        .iter()
        .find(|r| r.assignment_id == aid1)
        .unwrap();
    assert_eq!(legacy_rep.kind, "paused");
    assert_eq!(legacy_rep.raw_kind.as_deref(), Some("waiting"));
    assert_eq!(legacy_rep.waiting_for.as_deref(), Some("coordinator"));
}

#[test]
fn v12_same_run_redispatch_ignores_old_ready_and_ready_to_paused_reverts_review() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();
    db.submit(U, "[Project: ship]\nDeliver release").unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    let src = |call| db.source(&ctx(call), U).unwrap();
    let task = db
        .create_task("Release", "ship v1", &json!([]), "ship", &src("t1"), "todo")
        .unwrap();
    let tid = task["id"].as_str().unwrap();
    let a = db
        .create_assignment(tid, "w-ship", &src("a1"), "build v1")
        .unwrap();
    let aid = a["id"].as_str().unwrap();
    let ce = db.claim_effect("own").unwrap();
    db.bind_assignment(aid, "ws-ship", ce["id"].as_str(), Some("own"))
        .unwrap();
    let s1 = db.claim_effect("own").unwrap();
    db.finish_effect(s1["id"].as_str().unwrap(), "own", "sent", &json!({}))
        .unwrap();
    db.reply_and_finish(&ctx("ack"), U, "Started", "ack", Some(tid), None, None)
        .unwrap();

    // 1. Worker submits ready -> task enters review, Execute is done/ready, approvable=true
    let r1 = db
        .add_report(
            "ws-ship",
            "wt-1",
            "c1",
            "ready",
            "Build v1 ready",
            &json!(["build.log"]),
            None,
            &json!({"revision": 1, "source_message_id": U}),
            true,
        )
        .unwrap();
    let r1_id = r1["id"].as_str().unwrap();
    assert_eq!(db.get_task(tid).unwrap()["status"], "review");

    let ui = ReadOnlyLedger::open(&path).unwrap();
    let d1 = ui.thread_workflow_detail("project:ship").unwrap().unwrap();
    assert_eq!(d1.runs[0].rollup.ready, 1);
    assert!(
        d1.reports
            .iter()
            .find(|r| r.id == r1_id)
            .unwrap()
            .approvable
    );

    // 2. Worker later reports paused on same revision -> task reverts to in_progress & approvable becomes false!
    db.add_report(
        "ws-ship",
        "wt-2",
        "c2",
        "paused",
        "Found regression before merge",
        &json!([]),
        None,
        &json!({"revision": 1, "source_message_id": U}),
        true,
    )
    .unwrap();
    assert_eq!(db.get_task(tid).unwrap()["status"], "in_progress");
    assert_eq!(
        db.get_task(tid).unwrap()["blocked_reason"],
        "Found regression before merge"
    );
    let d2 = ui.thread_workflow_detail("project:ship").unwrap().unwrap();
    assert!(
        !d2.reports
            .iter()
            .find(|r| r.id == r1_id)
            .unwrap()
            .approvable
    );
    assert!(db.approve_task_with_report(tid, 1, Some(r1_id)).is_err());

    // 3. Re-dispatch within the SAME Run: old ready must NOT mark the new dispatch done!
    let r2 = db
        .add_report(
            "ws-ship",
            "wt-3",
            "c3",
            "ready",
            "Fixed regression",
            &json!([]),
            None,
            &json!({"revision": 1, "source_message_id": U}),
            true,
        )
        .unwrap();
    let r2_id = r2["id"].as_str().unwrap();
    assert_eq!(db.get_task(tid).unwrap()["status"], "review");

    db.queue_send(
        aid,
        "Also run smoke test",
        &json!({"session_id":"router","turn_id":"re-dispatch","call_id":"re-send","chat_message_id":U}),
    )
    .unwrap();
    let d_queued = ui.thread_workflow_detail("project:ship").unwrap().unwrap();
    let exec_q = d_queued.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute)
        .unwrap();
    assert_eq!(exec_q.status, "queued");
    assert_eq!(d_queued.runs[0].status, "queued");
    assert_eq!(d_queued.runs[0].rollup.queued, 1);

    loop {
        let eff = db.claim_effect("own").unwrap();
        if eff.is_null() {
            break;
        }
        let st = if eff["kind"] == "notify" {
            "done"
        } else {
            "sent"
        };
        db.finish_effect(eff["id"].as_str().unwrap(), "own", st, &json!({}))
            .unwrap();
    }
    let d_run = ui.thread_workflow_detail("project:ship").unwrap().unwrap();
    let exec_r = d_run.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute)
        .unwrap();
    assert_eq!(exec_r.status, "running");
    assert_eq!(d_run.runs[0].status, "running");

    // 4. Multiple ready reports on same revision -> ONLY latest valid ready is approvable!
    let r3 = db
        .add_report(
            "ws-ship",
            "wt-4",
            "c4",
            "ready",
            "Smoke test passed",
            &json!([]),
            None,
            &json!({"revision": 1, "source_message_id": U}),
            true,
        )
        .unwrap();
    let r3_id = r3["id"].as_str().unwrap();
    let d_ready = ui.thread_workflow_detail("project:ship").unwrap().unwrap();
    assert!(
        !d_ready
            .reports
            .iter()
            .find(|r| r.id == r1_id)
            .unwrap()
            .approvable
    );
    assert!(
        !d_ready
            .reports
            .iter()
            .find(|r| r.id == r2_id)
            .unwrap()
            .approvable
    );
    assert!(
        d_ready
            .reports
            .iter()
            .find(|r| r.id == r3_id)
            .unwrap()
            .approvable
    );

    // Approving with stale report_id MUST fail; approving with latest report_id succeeds!
    assert!(db.approve_task_with_report(tid, 1, Some(r1_id)).is_err());
    assert!(db.approve_task_with_report(tid, 1, Some(r2_id)).is_err());
    let approved = db.approve_task_with_report(tid, 1, Some(r3_id)).unwrap();
    assert_eq!(approved["status"], "done");
    assert_eq!(approved["approved_report_id"], r3_id);
}

#[test]
fn v12_report_4_kinds_reply_3_kinds_legacy_normalization_and_decision_needed() {
    assert_eq!(normalize_report_kind("completed"), "ready");
    assert_eq!(normalize_report_kind("ready"), "ready");
    assert_eq!(normalize_report_kind("waiting"), "paused");
    assert_eq!(normalize_report_kind("question"), "paused");
    assert_eq!(normalize_report_kind("blocked"), "paused");
    assert_eq!(normalize_report_kind("paused"), "paused");
    assert_eq!(normalize_report_kind("failed"), "failed");
    assert_eq!(normalize_report_kind("progress"), "progress");
    assert_eq!(normalize_report_kind("unknown_legacy"), "progress");

    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();
    db.submit(U, "[Project: norm]\nCheck types").unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    let src = |call| db.source(&ctx(call), U).unwrap();
    let t = db
        .create_task("Types", "check", &json!([]), "norm", &src("t1"), "todo")
        .unwrap();
    let tid = t["id"].as_str().unwrap();
    let a = db
        .create_assignment(tid, "worker-id-1", &src("a1"), "work")
        .unwrap();
    let aid = a["id"].as_str().unwrap();
    db.bind_assignment(aid, "ws-norm", None, None).unwrap();

    // Old report kinds rejected on new writes
    for bad in ["completed", "waiting", "blocked", "question", "invalid"] {
        assert!(
            db.add_report(
                "ws-norm",
                "wt",
                bad,
                bad,
                "x",
                &json!([]),
                None,
                &json!({}),
                false
            )
            .is_err(),
            "legacy report kind {bad} must be rejected on new writes"
        );
    }
    // Invalid waiting_for rejected
    assert!(
        db.add_report_with_waiting(
            "ws-norm",
            "wt",
            "bad-wf",
            "paused",
            "x",
            &json!([]),
            None,
            Some("bogus"),
            &json!({}),
            false
        )
        .is_err()
    );
    // Old reply kind 'progress' and bogus reply kinds rejected on new writes
    assert!(
        db.reply(
            &ctx("r-prog"),
            U,
            "Working...",
            "progress",
            Some(tid),
            None,
            None
        )
        .is_err()
    );
    assert!(
        db.reply(
            &ctx("r-bogus"),
            U,
            "Working...",
            "bogus",
            Some(tid),
            None,
            None
        )
        .is_err()
    );

    // Explicit ack merges into Route Ack; explicit question stays Deliver with decision_needed=true!
    db.reply(
        &ctx("r-ack"),
        U,
        "Dispatched worker",
        "ack",
        Some(tid),
        None,
        None,
    )
    .unwrap();
    db.reply_and_finish(
        &ctx("r-q"),
        U,
        "Should we keep v1 compatibility?",
        "question",
        Some(tid),
        None,
        None,
    )
    .unwrap();

    // Inject legacy 'progress' reply directly via SQLite to test legacy read normalization
    db.with_db(|c| {
        c.execute(
            "INSERT INTO chat_messages(id,direction,text,reply_to,task_id,report_id,kind,created_at,state)
             VALUES('legacy-prog-reply','reply','Still working...',?1,?2,NULL,'progress',100,'handled')",
            [U, tid],
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    })
    .unwrap();

    // Persist readable agent profile
    db.upsert_agent_profile("worker-id-1", "sa-worker").unwrap();

    let ui = ReadOnlyLedger::open(&path).unwrap();
    let thread = ui
        .flow_threads()
        .unwrap()
        .into_iter()
        .find(|t| t.id == "project:norm")
        .unwrap();
    assert!(
        thread.needs_you,
        "unanswered question must set needs_you=true"
    );

    let detail = ui.thread_workflow_detail("project:norm").unwrap().unwrap();
    let run = &detail.runs[0];
    assert!(run.rollup.decision_needed);

    let route = run
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Route)
        .unwrap();
    assert!(route.is_ack);
    assert_eq!(route.executor_name.as_deref(), Some("Router"));
    assert_eq!(route.semantic_kind.as_deref(), Some("ack"));

    let exec = run
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute)
        .unwrap();
    assert_eq!(exec.parent_executor_id.as_deref(), Some(aid));
    assert_eq!(exec.executor_short_id.as_deref(), Some(&aid[..6]));
    assert_eq!(exec.executor_name.as_deref(), Some("sa-worker"));
    assert_eq!(exec.task_title.as_deref(), Some("Types"));
    assert_eq!(exec.semantic_kind.as_deref(), Some("worker"));

    let delivers: Vec<_> = run
        .steps
        .iter()
        .filter(|s| s.stage == StepStage::Deliver)
        .collect();
    assert_eq!(delivers.len(), 2);
    assert_eq!(delivers[0].semantic_kind.as_deref(), Some("question"));
    assert_eq!(delivers[0].to_label.as_deref(), Some("User"));
    assert_eq!(
        delivers[1].semantic_kind.as_deref(),
        Some("legacy_progress")
    );
    assert_eq!(delivers[1].to_label.as_deref(), Some("User"));
}

#[test]
fn v123_peer_messages_isolation_unlimited_and_bidirectional_projection() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();
    db.submit(U, "[Project: alpha]\nBuild API and UI").unwrap();
    db.submit(V, "[Project: beta]\nOther project").unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    let src_u = |call| db.source(&ctx(call), U).unwrap();
    let src_v = |call| db.source(&ctx(call), V).unwrap();

    let t_api = db
        .create_task(
            "API Service",
            "build api",
            &json!([]),
            "alpha",
            &src_u("t1"),
            "todo",
        )
        .unwrap();
    let t_ui = db
        .create_task(
            "UI Client",
            "build ui",
            &json!([]),
            "alpha",
            &src_u("t2"),
            "todo",
        )
        .unwrap();
    let t_other = db
        .create_task(
            "Other Work",
            "other",
            &json!([]),
            "beta",
            &src_v("t3"),
            "todo",
        )
        .unwrap();

    let a_api = db
        .create_assignment(t_api["id"].as_str().unwrap(), "w-prof", &src_u("a1"), "api")
        .unwrap();
    let a_ui = db
        .create_assignment(t_ui["id"].as_str().unwrap(), "w-prof", &src_u("a2"), "ui")
        .unwrap();
    let a_other = db
        .create_assignment(
            t_other["id"].as_str().unwrap(),
            "w-prof",
            &src_v("a3"),
            "other",
        )
        .unwrap();
    let aid_api = a_api["id"].as_str().unwrap();
    let aid_ui = a_ui["id"].as_str().unwrap();
    let aid_other = a_other["id"].as_str().unwrap();

    // Bind and dispatch all 3 assignments
    for (aid, sid) in [
        (aid_api, "ws-api"),
        (aid_ui, "ws-ui"),
        (aid_other, "ws-other"),
    ] {
        let ce = db.claim_effect("own").unwrap();
        db.bind_assignment(aid, sid, ce["id"].as_str(), Some("own"))
            .unwrap();
    }
    for _ in 0..3 {
        let se = db.claim_effect("own").unwrap();
        db.finish_effect(se["id"].as_str().unwrap(), "own", "sent", &json!({}))
            .unwrap();
    }
    db.upsert_agent_profile("w-prof", "sa-worker").unwrap();

    // 1. list_project_peers returns only same-project active peers (excludes self & beta)
    let peers = db.list_project_peers(aid_api).unwrap();
    assert_eq!(peers.len(), 1);
    assert_eq!(peers[0]["assignment_id"], aid_ui);
    assert_eq!(peers[0]["task_title"], "UI Client");

    // 2. Self-send and cross-project send rejected
    assert!(
        db.send_peer_message(
            aid_api,
            aid_api,
            "hi me",
            "question",
            None,
            Some(U),
            "ws-api",
            "t1",
            "c-self"
        )
        .is_err()
    );
    assert!(
        db.send_peer_message(
            aid_api,
            aid_other,
            "cross",
            "question",
            None,
            Some(U),
            "ws-api",
            "t1",
            "c-cross"
        )
        .is_err()
    );

    // 3. Valid same-project send by task title + idempotency
    let pm1 = db
        .send_peer_message(
            aid_api,
            "UI Client",
            "What endpoint path do you expect?",
            "question",
            None,
            Some(U),
            "ws-api",
            "t1",
            "c-1",
        )
        .unwrap();
    assert_eq!(pm1["state"], "queued");
    let pm1_id = pm1["id"].as_str().unwrap();
    let pm1_dup = db
        .send_peer_message(
            aid_api,
            "UI Client",
            "What endpoint path do you expect?",
            "question",
            None,
            Some(U),
            "ws-api",
            "t1",
            "c-1",
        )
        .unwrap();
    assert_eq!(pm1_dup["id"], pm1_id);
    assert_eq!(pm1_dup["duplicate"], true);

    // Deliver pm1 -> peer_messages.state becomes 'delivered'
    let eff1 = db.claim_effect("own").unwrap();
    assert_eq!(eff1["payload"]["peer_message_id"], pm1_id);
    db.finish_effect(eff1["id"].as_str().unwrap(), "own", "sent", &json!({}))
        .unwrap();

    // 4. Delivery failure isolation: a rejected peer send must NEVER mutate target assignment/task!
    let before_ui_a = db.get_assignment(aid_ui).unwrap();
    let before_ui_t = db.get_task(t_ui["id"].as_str().unwrap()).unwrap();
    let pm2 = db
        .send_peer_message(
            aid_api,
            &aid_ui[..6],
            "Follow-up note",
            "note",
            Some(pm1_id),
            Some(U),
            "ws-api",
            "t1",
            "c-2",
        )
        .unwrap();
    let eff2 = db.claim_effect("own").unwrap();
    db.finish_effect(
        eff2["id"].as_str().unwrap(),
        "own",
        "done",
        &json!({"rejected": "peer busy"}),
    )
    .unwrap();
    assert_eq!(
        db.get_assignment(aid_ui).unwrap()["status"],
        before_ui_a["status"]
    );
    assert_eq!(
        db.get_task(t_ui["id"].as_str().unwrap()).unwrap()["blocked_reason"],
        before_ui_t["blocked_reason"]
    );
    let pm2_row = db
        .all(
            "SELECT state FROM peer_messages WHERE id=?",
            [pm2["id"].as_str().unwrap()],
        )
        .unwrap();
    assert_eq!(pm2_row[0]["state"], "failed");

    // 5. The same assignment can continue coordinating past twelve messages.
    for i in 3..=12 {
        db.send_peer_message(
            aid_api,
            aid_ui,
            &format!("msg {i}"),
            "note",
            None,
            Some(U),
            "ws-api",
            "t1",
            &format!("c-{i}"),
        )
        .unwrap();
    }
    db.send_peer_message(
        aid_api,
        aid_ui,
        "msg 13",
        "note",
        None,
        Some(U),
        "ws-api",
        "t1",
        "c-13",
    )
    .unwrap();

    // 6. StepStage::Peer projection into PROCESS with all 6 WorkflowStepRow fields
    let ui = ReadOnlyLedger::open(&path).unwrap();
    let detail = ui.thread_workflow_detail("project:alpha").unwrap().unwrap();
    let peer_steps: Vec<_> = detail.runs[0]
        .steps
        .iter()
        .filter(|s| s.stage == StepStage::Peer && s.direction.as_deref() == Some("out"))
        .collect();
    assert_eq!(peer_steps.len(), 13);
    for step in &peer_steps {
        let inbound = detail.runs[0]
            .steps
            .iter()
            .find(|s| s.id == format!("peer-in:{}", step.target_ref.as_deref().unwrap()))
            .unwrap();
        assert_eq!(inbound.direction.as_deref(), Some("in"));
        assert_eq!(inbound.parent_executor_id.as_deref(), Some(aid_ui));
        assert_eq!(
            inbound.from_label.as_deref(),
            Some(format!("API Service #{}", &aid_api[..6]).as_str())
        );
        assert_eq!(inbound.peer_task_title.as_deref(), Some("API Service"));
        assert_eq!(inbound.to_label, step.to_label);
        assert_eq!(inbound.status, step.status);
        assert_eq!(inbound.detail_text, step.detail_text);
    }
    assert_eq!(peer_steps[0].status, "done");
    assert_eq!(peer_steps[0].parent_executor_id.as_deref(), Some(aid_api));
    assert_eq!(
        peer_steps[0].executor_short_id.as_deref(),
        Some(&aid_api[..6])
    );
    assert_eq!(peer_steps[0].executor_name.as_deref(), Some("sa-worker"));
    assert_eq!(peer_steps[0].task_title.as_deref(), Some("API Service"));
    assert_eq!(
        peer_steps[0].to_label.as_deref(),
        Some(format!("UI Client #{}", &aid_ui[..6]).as_str())
    );
    assert_eq!(peer_steps[0].peer_task_title.as_deref(), Some("UI Client"));
    assert_eq!(peer_steps[0].semantic_kind.as_deref(), Some("question"));
    assert_eq!(peer_steps[1].status, "failed");
}

#[test]
fn v123_autonomous_clarify_checks_paused_report_without_quota() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();
    db.submit(U, "[Project: auto]\nImplement parser").unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    let src = |call| db.source(&ctx(call), U).unwrap();
    let task = db
        .create_task(
            "Parser",
            "parse csv",
            &json!([]),
            "auto",
            &src("t1"),
            "todo",
        )
        .unwrap();
    let tid = task["id"].as_str().unwrap();
    let a = db
        .create_assignment(tid, "w-prof", &src("a1"), "build parser")
        .unwrap();
    let aid = a["id"].as_str().unwrap();
    let ce = db.claim_effect("own").unwrap();
    db.bind_assignment(aid, "ws-auto", ce["id"].as_str(), Some("own"))
        .unwrap();
    let se = db.claim_effect("own").unwrap();
    db.finish_effect(se["id"].as_str().unwrap(), "own", "sent", &json!({}))
        .unwrap();
    db.reply_and_finish(&ctx("ack"), U, "Dispatched", "ack", Some(tid), None, None)
        .unwrap();

    // Non-paused report (ready) MUST be rejected by clarify
    let r_ready = db
        .add_report(
            "ws-auto",
            "wt-0",
            "c0",
            "ready",
            "Done early",
            &json!([]),
            None,
            &json!({"revision": 1, "source_message_id": U,"origin_kind":"formal"}),
            true,
        )
        .unwrap();
    let rid_ready = r_ready["id"].as_str().unwrap();
    db.enqueue_report(rid_ready, "ready", Some(U), Some(tid))
        .unwrap();
    let t_ready = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-ready","call_id":c});
    db.claim(&t_ready("cl"), 8).unwrap();
    assert!(
        db.queue_clarify_send(aid, rid_ready, "keep going", &t_ready("cl-bad"))
            .is_err()
    );
    db.finish(&t_ready("fin"), &format!("report-{rid_ready}"))
        .unwrap();

    // Each new pause is independently authorized, including the fourth.
    for i in 1..=4 {
        let rep = db
            .add_report_with_waiting(
                "ws-auto",
                &format!("wt-{i}"),
                &format!("cp-{i}"),
                "paused",
                &format!("Need clarification #{i}"),
                &json!([]),
                None,
                Some("coordinator"),
                &json!({"revision": 1, "source_message_id": U,"origin_kind":"formal"}),
                true,
            )
            .unwrap();
        let rid = rep["id"].as_str().unwrap();
        db.enqueue_report(rid, "paused", Some(U), Some(tid))
            .unwrap();
        let rt = |c: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":format!("turn-c-{i}"),"call_id":c});
        // Before claiming report, clarify MUST fail
        assert!(
            db.queue_clarify_send(aid, rid, "answer", &rt("before-claim"))
                .is_err()
        );
        db.claim(&rt("claim"), 8).unwrap();
        let res = db.queue_clarify_send(aid, rid, &format!("Clarification #{i}"), &rt("clarify"));
        let eff = res.unwrap();
        assert_eq!(eff["kind"], "send");
        assert_eq!(eff["payload"]["clarified_report_id"], rid);
        assert_eq!(eff["payload"]["source"]["chat_message_id"], U);
        // Drain send & notify effects cleanly
        loop {
            let e = db.claim_effect("own").unwrap();
            if e.is_null() {
                break;
            }
            let st = if e["kind"] == "notify" {
                "done"
            } else {
                "sent"
            };
            db.finish_effect(e["id"].as_str().unwrap(), "own", st, &json!({}))
                .unwrap();
        }
        db.finish(&rt("fin"), &format!("report-{rid}")).unwrap();
    }
    let ui = ReadOnlyLedger::open(&path).unwrap();
    let detail = ui.thread_workflow_detail("project:auto").unwrap().unwrap();
    let run = &detail.runs[0];
    assert_eq!(run.rollup.paused, 0);
    let prompts: Vec<_> = run
        .steps
        .iter()
        .filter(|s| s.target_kind == "clarify")
        .collect();
    assert_eq!(prompts.len(), 4);
    for prompt in prompts {
        assert_eq!(prompt.from_label.as_deref(), Some("Router"));
        assert_eq!(prompt.direction.as_deref(), Some("in"));
        assert_eq!(prompt.status, "done");
        assert!(run.steps.iter().any(|s| s.target_kind == "report"
            && s.target_ref == prompt.linked_report_id
            && s.resolved
            && s.status == "done"
            && s.badge.as_deref() == Some("resolved")));
    }
}

#[test]
fn v12_ipc_approve_task_report_and_send_rejected_status() {
    struct NoopBackend;
    impl ChatIpcBackend for NoopBackend {
        fn rotate_session(&self, kind: &str, target: &str) -> Result<Value, String> {
            Ok(json!([kind, target]))
        }
        fn status_extra(&self) -> Value {
            json!({})
        }
        fn wake(&self) {}
        fn search_public(&self, _query: &str, _limit: usize) -> Result<Value, String> {
            Ok(json!([]))
        }
        fn inspect_session(
            &self,
            _kind: &str,
            _session_id: &str,
            _cursor: Option<&str>,
            _limit: usize,
        ) -> Result<Value, String> {
            Ok(json!({}))
        }
        fn send_agent(
            &self,
            _target_kind: &str,
            _target_id: &str,
            _message_id: &str,
            _text: &str,
        ) -> Result<Value, String> {
            Ok(json!({}))
        }
        fn cancel_target(
            &self,
            _target_kind: &str,
            _target_id: &str,
            _expected_revision: Option<i64>,
            _reason: Option<&str>,
        ) -> Result<Value, String> {
            Ok(json!({}))
        }
    }
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();
    db.submit(U, "[Project: ipc-v12]\nShip feature").unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    let src = |call| db.source(&ctx(call), U).unwrap();
    let t = db
        .create_task("Feature", "ship", &json!([]), "ipc-v12", &src("t1"), "todo")
        .unwrap();
    let tid = t["id"].as_str().unwrap();
    let a = db
        .create_assignment(tid, "w-prof", &src("a1"), "ship")
        .unwrap();
    let aid = a["id"].as_str().unwrap();
    let ce = db.claim_effect("own").unwrap();
    db.bind_assignment(aid, "ws-ipc", ce["id"].as_str(), Some("own"))
        .unwrap();

    // Rejected send sets assignment status to 'send_rejected' (not 'waiting')
    let s1 = db.claim_effect("own").unwrap();
    db.finish_effect(
        s1["id"].as_str().unwrap(),
        "own",
        "done",
        &json!({"rejected": "session busy"}),
    )
    .unwrap();
    assert_eq!(db.get_assignment(aid).unwrap()["status"], "send_rejected");

    // Subsequent send succeeds from send_rejected
    db.queue_send(aid, "retry", &src("s2")).unwrap();
    let s2 = db.claim_effect("own").unwrap();
    db.finish_effect(s2["id"].as_str().unwrap(), "own", "sent", &json!({}))
        .unwrap();
    assert_eq!(db.get_assignment(aid).unwrap()["status"], "dispatched");

    let r1 = db
        .add_report(
            "ws-ipc",
            "wt-1",
            "c1",
            "ready",
            "v1",
            &json!([]),
            None,
            &json!({"revision":1,"source_message_id":U}),
            true,
        )
        .unwrap();
    let r2 = db
        .add_report(
            "ws-ipc",
            "wt-2",
            "c2",
            "ready",
            "v2",
            &json!([]),
            None,
            &json!({"revision":1,"source_message_id":U}),
            true,
        )
        .unwrap();
    let r1_id = r1["id"].as_str().unwrap();
    let r2_id = r2["id"].as_str().unwrap();

    let _srv = ChatIpcServer::start(db.clone(), Arc::new(NoopBackend)).unwrap();
    let client = ChatClient::new(&path);
    let submitted = client
        .submit_in_thread_reply(V, "Follow-up", None, Some(U))
        .unwrap();
    assert_eq!(submitted["thread_id"], "project:ipc-v12");
    assert_eq!(submitted["reply_to"], U);
    assert!(client.approve_task_report(tid, 1, Some(r1_id)).is_err());
    let approved = client.approve_task_report(tid, 1, Some(r2_id)).unwrap();
    assert_eq!(approved["status"], "done");
    assert_eq!(approved["approved_report_id"], r2_id);
}

#[test]
fn v123_clarify_authority_boundaries_across_redispatch() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();
    db.submit(U, "[Project: auth-b1]\nImplement sync").unwrap();
    db.submit(V, "[Project: auth-b1]\nUnrelated user msg")
        .unwrap();
    db.claim(&ctx("claim-u"), 8).unwrap();
    let src_u = |call| db.source(&ctx(call), U).unwrap();
    let task = db
        .create_task(
            "Sync",
            "sync data",
            &json!([]),
            "auth-b1",
            &src_u("t1"),
            "todo",
        )
        .unwrap();
    let tid = task["id"].as_str().unwrap();
    let a = db
        .create_assignment(tid, "w-prof", &src_u("a1"), "start sync")
        .unwrap();
    let aid = a["id"].as_str().unwrap();
    let ce = db.claim_effect("own").unwrap();
    db.bind_assignment(aid, "ws-b1", ce["id"].as_str(), Some("own"))
        .unwrap();
    let se = db.claim_effect("own").unwrap();
    db.finish_effect(se["id"].as_str().unwrap(), "own", "sent", &json!({}))
        .unwrap();
    db.reply_and_finish(&ctx("ack"), U, "Dispatched", "ack", Some(tid), None, None)
        .unwrap();
    db.reply_and_finish(&ctx("fin-v"), V, "Noted", "answer", None, None, None)
        .unwrap();

    // B1-a: Missing provenance (NULL revision/source_message_id) MUST be rejected (no fallback to reply_to/tasks.source).
    let r_unverified = db
        .add_report_with_waiting(
            "ws-b1",
            "wt-unv",
            "c-unv",
            "paused",
            "Unverified pause",
            &json!([]),
            None,
            Some("coordinator"),
            &Value::Null,
            true,
        )
        .unwrap();
    let rid_unv = r_unverified["id"].as_str().unwrap();
    db.enqueue_report(rid_unv, "unverified", Some(U), Some(tid))
        .unwrap();
    let rt = |turn: &str, call: &str| {
        json!({
            "host_id": "host",
            "host_incarnation": "inc",
            "agent_id": "router-agent",
            "session_id": "router",
            "turn_id": turn,
            "call_id": call
        })
    };
    db.claim(&rt("t-unv", "cl"), 8).unwrap();
    assert!(
        db.queue_clarify_send(aid, rid_unv, "try clarify", &rt("t-unv", "clar"))
            .is_err()
    );
    db.finish(&rt("t-unv", "fin"), &format!("report-{rid_unv}"))
        .unwrap();

    // B1-b: direct:* provenance MUST be rejected (no fallback).
    let r_direct = db
        .add_report_with_waiting(
            "ws-b1",
            "wt-dir",
            "c-dir",
            "paused",
            "Direct pause",
            &json!([]),
            None,
            Some("coordinator"),
            &json!({"revision": 1, "source_message_id": "direct:dm-1"}),
            true,
        )
        .unwrap();
    let rid_dir = r_direct["id"].as_str().unwrap();
    db.enqueue_report(rid_dir, "direct", Some(U), Some(tid))
        .unwrap();
    db.claim(&rt("t-dir", "cl"), 8).unwrap();
    assert!(
        db.queue_clarify_send(aid, rid_dir, "try clarify", &rt("t-dir", "clar"))
            .is_err()
    );
    db.finish(&rt("t-dir", "fin"), &format!("report-{rid_dir}"))
        .unwrap();

    // B1-c: source_message_id = V with NO authorized task send for V on aid MUST be rejected.
    let r_nosend = db
        .add_report_with_waiting(
            "ws-b1",
            "wt-nosend",
            "c-nosend",
            "paused",
            "No send for V",
            &json!([]),
            None,
            Some("coordinator"),
            &json!({"revision": 1, "source_message_id": V,"origin_kind":"formal"}),
            true,
        )
        .unwrap();
    let rid_nosend = r_nosend["id"].as_str().unwrap();
    db.enqueue_report(rid_nosend, "nosend", Some(V), Some(tid))
        .unwrap();
    db.claim(&rt("t-nosend", "cl"), 8).unwrap();
    assert!(
        db.queue_clarify_send(aid, rid_nosend, "try clarify", &rt("t-nosend", "clar"))
            .is_err()
    );
    db.finish(&rt("t-nosend", "fin"), &format!("report-{rid_nosend}"))
        .unwrap();

    // B1-d: Non-latest report MUST be rejected when superseded by a newer report on same revision.
    let r_old = db
        .add_report_with_waiting(
            "ws-b1",
            "wt-1",
            "c-1",
            "paused",
            "Old pause",
            &json!([]),
            None,
            Some("coordinator"),
            &json!({"revision": 1, "source_message_id": U,"origin_kind":"formal"}),
            true,
        )
        .unwrap();
    let rid_old = r_old["id"].as_str().unwrap();
    let _r_newer = db
        .add_report(
            "ws-b1",
            "wt-1",
            "c-1b",
            "progress",
            "Newer progress",
            &json!([]),
            None,
            &json!({"revision": 1, "source_message_id": U,"origin_kind":"formal"}),
            true,
        )
        .unwrap();
    db.enqueue_report(rid_old, "old", Some(U), Some(tid))
        .unwrap();
    db.claim(&rt("t-old", "cl"), 8).unwrap();
    assert!(
        db.queue_clarify_send(aid, rid_old, "clarify stale", &rt("t-old", "clar"))
            .is_err()
    );
    db.finish(&rt("t-old", "fin"), &format!("report-{rid_old}"))
        .unwrap();

    // B1-e: Handled report MUST be rejected for a new call_id in the SAME Router turn,
    // while exact (sid, tid, cid) idempotent replay still succeeds.
    let r_ok1 = db
        .add_report_with_waiting(
            "ws-b1",
            "wt-ok1",
            "c-ok1",
            "paused",
            "Pause #1",
            &json!([]),
            None,
            Some("coordinator"),
            &json!({"revision": 1, "source_message_id": U,"origin_kind":"formal"}),
            true,
        )
        .unwrap();
    let rid_ok1 = r_ok1["id"].as_str().unwrap();
    db.enqueue_report(rid_ok1, "ok1", Some(U), Some(tid))
        .unwrap();
    db.claim(&rt("t-ok1", "cl"), 8).unwrap();
    let eff1 = db
        .queue_clarify_send(aid, rid_ok1, "Clarify #1", &rt("t-ok1", "clar-1"))
        .unwrap();
    db.finish(&rt("t-ok1", "fin"), &format!("report-{rid_ok1}"))
        .unwrap();
    // Idempotent replay with exact same call_id succeeds
    let eff1_dup = db
        .queue_clarify_send(aid, rid_ok1, "Clarify #1", &rt("t-ok1", "clar-1"))
        .unwrap();
    assert_eq!(eff1_dup["id"], eff1["id"]);
    assert_eq!(eff1_dup["duplicate"], true);
    // Different call_id in the SAME turn after finish (state == 'handled') MUST fail!
    assert!(
        db.queue_clarify_send(aid, rid_ok1, "Clarify #1 again", &rt("t-ok1", "clar-1b"))
            .is_err()
    );

    // Ordinary sends do not prevent another independently authorized clarification.
    // Clarify #2
    let r_ok2 = db
        .add_report_with_waiting(
            "ws-b1",
            "wt-ok2",
            "c-ok2",
            "paused",
            "Pause #2",
            &json!([]),
            None,
            Some("coordinator"),
            &json!({"revision": 1, "source_message_id": U,"origin_kind":"formal"}),
            true,
        )
        .unwrap();
    let rid_ok2 = r_ok2["id"].as_str().unwrap();
    db.enqueue_report(rid_ok2, "ok2", Some(U), Some(tid))
        .unwrap();
    db.claim(&rt("t-ok2", "cl"), 8).unwrap();
    db.queue_clarify_send(aid, rid_ok2, "Clarify #2", &rt("t-ok2", "clar-2"))
        .unwrap();
    db.finish(&rt("t-ok2", "fin"), &format!("report-{rid_ok2}"))
        .unwrap();

    // Insert an ordinary non-clarify send under the SAME user input U!
    db.queue_send(
        aid,
        "Ordinary follow-up under U",
        &json!({"session_id":"router","turn_id":"t-ord","call_id":"ord-1","chat_message_id":U}),
    )
    .unwrap();

    // Clarify #3 still succeeds
    let r_ok3 = db
        .add_report_with_waiting(
            "ws-b1",
            "wt-ok3",
            "c-ok3",
            "paused",
            "Pause #3",
            &json!([]),
            None,
            Some("coordinator"),
            &json!({"revision": 1, "source_message_id": U,"origin_kind":"formal"}),
            true,
        )
        .unwrap();
    let rid_ok3 = r_ok3["id"].as_str().unwrap();
    db.enqueue_report(rid_ok3, "ok3", Some(U), Some(tid))
        .unwrap();
    db.claim(&rt("t-ok3", "cl"), 8).unwrap();
    db.queue_clarify_send(aid, rid_ok3, "Clarify #3", &rt("t-ok3", "clar-3"))
        .unwrap();
    db.finish(&rt("t-ok3", "fin"), &format!("report-{rid_ok3}"))
        .unwrap();

    // A new pause allows a fourth clarification under U.
    let r_ok4 = db
        .add_report_with_waiting(
            "ws-b1",
            "wt-ok4",
            "c-ok4",
            "paused",
            "Pause #4",
            &json!([]),
            None,
            Some("coordinator"),
            &json!({"revision": 1, "source_message_id": U,"origin_kind":"formal"}),
            true,
        )
        .unwrap();
    let rid_ok4 = r_ok4["id"].as_str().unwrap();
    db.enqueue_report(rid_ok4, "ok4", Some(U), Some(tid))
        .unwrap();
    db.claim(&rt("t-ok4", "cl"), 8).unwrap();
    db.queue_clarify_send(aid, rid_ok4, "Clarify #4", &rt("t-ok4", "clar-4"))
        .unwrap();
    db.finish(&rt("t-ok4", "fin"), &format!("report-{rid_ok4}"))
        .unwrap();

    // B1-f: Bumping task revision invalidates rev-1 paused report for clarify.
    let u_new = "cccccccccccccccccccccccccccccccc";
    db.submit(u_new, "[Project: auth-b1]\nChange scope")
        .unwrap();
    db.claim(&rt("t-rev", "cl"), 8).unwrap();
    let src_upd = db.source(&rt("t-rev", "src-upd"), u_new).unwrap();
    let src_send = db.source(&rt("t-rev", "src-send"), u_new).unwrap();
    db.update_task(tid, &json!({"goal": "sync data v2"}), &src_upd)
        .unwrap();
    db.queue_send(aid, "Re-run for v2", &src_send).unwrap();
    db.reply_and_finish(
        &rt("t-rev", "fin"),
        u_new,
        "Updated to v2",
        "ack",
        Some(tid),
        None,
        None,
    )
    .unwrap();
    let r_oldrev = db
        .add_report_with_waiting(
            "ws-b1",
            "wt-oldrev",
            "c-oldrev",
            "paused",
            "Stale rev 1 pause",
            &json!([]),
            None,
            Some("coordinator"),
            &json!({"revision": 1, "source_message_id": U,"origin_kind":"formal"}),
            true,
        )
        .unwrap();
    let rid_oldrev = r_oldrev["id"].as_str().unwrap();
    db.enqueue_report(rid_oldrev, "oldrev", Some(U), Some(tid))
        .unwrap();
    db.claim(&rt("t-oldrev", "cl"), 8).unwrap();
    assert!(
        db.queue_clarify_send(aid, rid_oldrev, "stale rev", &rt("t-oldrev", "clar"))
            .is_err()
    );
    db.finish(&rt("t-oldrev", "fin"), &format!("report-{rid_oldrev}"))
        .unwrap();

    // New authorization still requires proof of delivery for revision 2.
    let r_v2 = db
        .add_report_with_waiting(
            "ws-b1",
            "wt-v2",
            "c-v2",
            "paused",
            "Need rev2 detail",
            &json!([]),
            None,
            Some("coordinator"),
            &json!({"revision": 2, "source_message_id": u_new,"origin_kind":"formal"}),
            true,
        )
        .unwrap();
    let rid_v2 = r_v2["id"].as_str().unwrap();
    db.enqueue_report(rid_v2, "v2", Some(u_new), Some(tid))
        .unwrap();
    db.claim(&rt("t-v2", "cl"), 8).unwrap();
    // B1-③: While the rev-2 send is still 'pending' (not yet dispatched), clarify MUST fail!
    assert!(
        db.queue_clarify_send(aid, rid_v2, "Use v2 format", &rt("t-v2", "clar-v2-pending"))
            .is_err(),
        "B1: pending-only send must not authorize clarify"
    );
    // Dispatch the pending rev-2 send to 'sent' (draining earlier notify effects first).
    loop {
        let eff = db.claim_effect("own").unwrap();
        if eff.is_null() {
            break;
        }
        let st = if eff["kind"] == "notify" {
            "done"
        } else {
            "sent"
        };
        db.finish_effect(eff["id"].as_str().unwrap(), "own", st, &json!({}))
            .unwrap();
    }
    let eff_v2 = db
        .queue_clarify_send(aid, rid_v2, "Use v2 format", &rt("t-v2", "clar-v2"))
        .unwrap();
    assert_eq!(eff_v2["payload"]["source"]["chat_message_id"], u_new);
}

#[test]
fn v12_audit_h1_h2_redispatch_revokes_approvable_and_persists_accepted_report_id() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();
    db.submit(U, "[Project: h1h2]\nDeliver artifact").unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    let src = |call| db.source(&ctx(call), U).unwrap();
    let t = db
        .create_task("Artifact", "build", &json!([]), "h1h2", &src("t1"), "todo")
        .unwrap();
    let tid = t["id"].as_str().unwrap();
    let a = db
        .create_assignment(tid, "w-prof", &src("a1"), "build")
        .unwrap();
    let aid = a["id"].as_str().unwrap();
    let ce = db.claim_effect("own").unwrap();
    db.bind_assignment(aid, "ws-h1", ce["id"].as_str(), Some("own"))
        .unwrap();
    let se = db.claim_effect("own").unwrap();
    db.finish_effect(se["id"].as_str().unwrap(), "own", "sent", &json!({}))
        .unwrap();

    // Submit ready r0 -> task enters review, r0 is approvable.
    let r0 = db
        .add_report(
            "ws-h1",
            "wt-0",
            "c0",
            "ready",
            "Draft ready",
            &json!([]),
            None,
            &json!({"revision": 1, "source_message_id": U}),
            true,
        )
        .unwrap();
    let r0_id = r0["id"].as_str().unwrap();
    assert_eq!(db.get_task(tid).unwrap()["status"], "review");

    // H1: Re-dispatch via queue_send immediately reverts task from review -> in_progress!
    db.queue_send(aid, "Add missing edge-case test", &src("send-2"))
        .unwrap();
    assert_eq!(db.get_task(tid).unwrap()["status"], "in_progress");

    // H1: Even if tasks.status is forced back to 'review' while a newer send exists,
    // resolve_approvable_report_id and approve_task_with_report MUST reject r0!
    db.with_db(|c| {
        c.execute("UPDATE tasks SET status='review' WHERE id=?1", [tid])
            .map_err(|e| e.to_string())?;
        Ok(())
    })
    .unwrap();
    let ui = ReadOnlyLedger::open(&path).unwrap();
    let dossier_blocked = ui.board_task_detail(tid).unwrap().unwrap();
    assert!(
        !dossier_blocked
            .reports
            .iter()
            .find(|r| r.id == r0_id)
            .unwrap()
            .approvable
    );
    assert!(db.approve_task_with_report(tid, 1, Some(r0_id)).is_err());

    // Deliver send-2 and submit newer ready r1 -> r1 IS approvable, r0 is NOT.
    loop {
        let eff = db.claim_effect("own").unwrap();
        if eff.is_null() {
            break;
        }
        let st = if eff["kind"] == "notify" {
            "done"
        } else {
            "sent"
        };
        db.finish_effect(eff["id"].as_str().unwrap(), "own", st, &json!({}))
            .unwrap();
    }
    let r1 = db
        .add_report(
            "ws-h1",
            "wt-1",
            "c1",
            "ready",
            "Final ready",
            &json!([]),
            None,
            &json!({"revision": 1, "source_message_id": U}),
            true,
        )
        .unwrap();
    let r1_id = r1["id"].as_str().unwrap();
    assert_eq!(db.get_task(tid).unwrap()["status"], "review");

    // H2: Approve r1 -> tasks.accepted_report_id persisted; ONLY r1 has accepted=true & current=true!
    let approved = db.approve_task_with_report(tid, 1, Some(r1_id)).unwrap();
    assert_eq!(approved["status"], "done");
    assert_eq!(approved["accepted_report_id"], r1_id);

    let dossier_done = ui.board_task_detail(tid).unwrap().unwrap();
    let d_r1 = dossier_done.reports.iter().find(|r| r.id == r1_id).unwrap();
    let d_r0 = dossier_done.reports.iter().find(|r| r.id == r0_id).unwrap();
    assert!(d_r1.accepted);
    assert!(d_r1.current);
    assert!(!d_r0.accepted);
    assert!(!d_r0.current);

    let detail = ui.thread_workflow_detail("project:h1h2").unwrap().unwrap();
    let wf_r1 = detail.reports.iter().find(|r| r.id == r1_id).unwrap();
    let wf_r0 = detail.reports.iter().find(|r| r.id == r0_id).unwrap();
    assert!(wf_r1.accepted);
    assert!(!wf_r0.accepted);

    // H2 legacy fallback: when accepted_report_id is NULL on a done task:
    // 2 ready reports -> conservative accepted=false on both; 1 ready report -> accepted=true!
    db.with_db(|c| {
        c.execute(
            "UPDATE tasks SET accepted_report_id=NULL WHERE id=?1",
            [tid],
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    })
    .unwrap();
    let dossier_ambig = ui.board_task_detail(tid).unwrap().unwrap();
    assert!(dossier_ambig.reports.iter().all(|r| !r.accepted));
    db.with_db(|c| {
        c.execute("DELETE FROM report_revisions WHERE report_id=?1", [r0_id])
            .map_err(|e| e.to_string())?;
        c.execute("DELETE FROM reports WHERE id=?1", [r0_id])
            .map_err(|e| e.to_string())?;
        Ok(())
    })
    .unwrap();
    let dossier_uniq = ui.board_task_detail(tid).unwrap().unwrap();
    assert!(
        dossier_uniq
            .reports
            .iter()
            .find(|r| r.id == r1_id)
            .unwrap()
            .accepted
    );

    // H1: create_assignment on a review task also reverts status -> in_progress.
    loop {
        let eff = db.claim_effect("own").unwrap();
        if eff.is_null() {
            break;
        }
        db.finish_effect(eff["id"].as_str().unwrap(), "own", "done", &json!({}))
            .unwrap();
    }
    let t2 = db
        .create_task(
            "Artifact2",
            "build2",
            &json!([]),
            "h1h2",
            &src("t2"),
            "todo",
        )
        .unwrap();
    let tid2 = t2["id"].as_str().unwrap();
    let a2 = db
        .create_assignment(tid2, "w-prof", &src("a2"), "build2")
        .unwrap();
    let aid2 = a2["id"].as_str().unwrap();
    let ce2 = db.claim_effect("own").unwrap();
    db.bind_assignment(aid2, "ws-h1-2", ce2["id"].as_str(), Some("own"))
        .unwrap();
    db.add_report(
        "ws-h1-2",
        "wt-2",
        "c2",
        "ready",
        "Ready v1",
        &json!([]),
        None,
        &json!({"revision": 1, "source_message_id": U}),
        true,
    )
    .unwrap();
    assert_eq!(db.get_task(tid2).unwrap()["status"], "review");
    db.transition_assignment(aid2, "ended", &src("retire-a2"))
        .unwrap();
    assert_eq!(db.get_task(tid2).unwrap()["status"], "review");
    db.create_assignment(tid2, "w-prof", &src("a2-re"), "re-assign")
        .unwrap();
    assert_eq!(db.get_task(tid2).unwrap()["status"], "in_progress");
    assert!(
        ui.board_task_detail(tid2)
            .unwrap()
            .unwrap()
            .reports
            .iter()
            .all(|r| !r.approvable)
    );
}

#[test]
fn v12_audit_h4_h5_m1_m3_settlement_priority_unknown_rejected_alerts_and_direct_queued() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();
    db.upsert_agent_profile("w-prof", "sa-worker").unwrap();

    // --- H4 + M1: Superseded Run #1 with exact settlement (progress-only completed) + historical alert ---
    db.submit(U, "[Project: h4m1]\nRun 1 work").unwrap();
    db.claim(&ctx("cl1"), 8).unwrap();
    let src_u = |call| db.source(&ctx(call), U).unwrap();
    let t = db
        .create_task("Pipeline", "run", &json!([]), "h4m1", &src_u("t1"), "todo")
        .unwrap();
    let tid = t["id"].as_str().unwrap();
    let a = db
        .create_assignment(tid, "w-prof", &src_u("a1"), "step 1")
        .unwrap();
    let aid = a["id"].as_str().unwrap();
    let ce = db.claim_effect("own").unwrap();
    db.bind_assignment(aid, "ws-h4", ce["id"].as_str(), Some("own"))
        .unwrap();
    let s1 = db.claim_effect("own").unwrap();
    let s1_id = s1["id"].as_str().unwrap();
    let s1_hreq = s1["payload"]["host_request_id"].as_str().unwrap();
    db.finish_effect(s1_id, "own", "sent", &json!({})).unwrap();
    db.record_send_turn_binding(s1_id, aid, "ws-h4", Some(s1_hreq), "wt-1")
        .unwrap();
    db.add_report(
        "ws-h4",
        "wt-1",
        "c1",
        "progress",
        "Halfway done",
        &json!([]),
        None,
        &json!({"revision": 1, "source_message_id": U}),
        true,
    )
    .unwrap();
    db.record_send_turn_settlement("ws-h4", "wt-1", &[s1_hreq.to_owned()], "completed", 1000)
        .unwrap();
    // Also record a worker_alert on Run #1 (which will be superseded by Run #2!)
    let alert_body = json!({
        "assignment_id": aid,
        "task_id": tid,
        "send_id": s1_id,
        "turn_id": "wt-1",
        "outcome": "failed",
        "reason": "OOM killed worker"
    });
    db.enqueue_worker_alert("alert-h4-1", &alert_body.to_string(), Some(U), Some(tid))
        .unwrap();
    // Second task in Run #1 with NO alert: only send_executions.outcome='completed' + progress report,
    // also superseded by Run #2 -> MUST remain ('ended', 'ended_no_delivery')!
    let t_prog = db
        .create_task(
            "ProgressOnly",
            "run prog",
            &json!([]),
            "h4m1",
            &src_u("t1p"),
            "todo",
        )
        .unwrap();
    let tid_p = t_prog["id"].as_str().unwrap();
    let a_p = db
        .create_assignment(tid_p, "w-prof", &src_u("a1p"), "prog step 1")
        .unwrap();
    let aid_p = a_p["id"].as_str().unwrap();
    let ce_p = db.claim_effect("own").unwrap();
    db.bind_assignment(aid_p, "ws-h4-p", ce_p["id"].as_str(), Some("own"))
        .unwrap();
    let s1_p = db.claim_effect("own").unwrap();
    let s1_p_id = s1_p["id"].as_str().unwrap();
    let s1_p_hreq = s1_p["payload"]["host_request_id"].as_str().unwrap();
    db.finish_effect(s1_p_id, "own", "sent", &json!({}))
        .unwrap();
    db.record_send_turn_binding(s1_p_id, aid_p, "ws-h4-p", Some(s1_p_hreq), "wt-p1")
        .unwrap();
    db.add_report(
        "ws-h4-p",
        "wt-p1",
        "cp1",
        "progress",
        "Only progress",
        &json!([]),
        None,
        &json!({"revision": 1, "source_message_id": U}),
        true,
    )
    .unwrap();
    db.record_send_turn_settlement(
        "ws-h4-p",
        "wt-p1",
        &[s1_p_hreq.to_owned()],
        "completed",
        1050,
    )
    .unwrap();
    db.reply_and_finish(&ctx("r1"), U, "Ack 1", "ack", Some(tid), None, None)
        .unwrap();

    // Run #2 supersedes the same assignment with a fresh send + ready report
    db.submit(V, "[Project: h4m1]\nRun 2 retry").unwrap();
    let t2_ctx = |call: &str| {
        json!({
            "host_id": "host",
            "host_incarnation": "inc",
            "agent_id": "router-agent",
            "session_id": "router",
            "turn_id": "turn-2",
            "call_id": call
        })
    };
    db.claim(&t2_ctx("cl2"), 8).unwrap();
    let src_v = db.source(&t2_ctx("src2"), V).unwrap();
    db.queue_send(aid, "step 2", &src_v).unwrap();
    db.queue_send(
        aid_p,
        "prog step 2",
        &db.source(&t2_ctx("src2p"), V).unwrap(),
    )
    .unwrap();
    let s2 = db.claim_effect("own").unwrap();
    let s2_id = s2["id"].as_str().unwrap();
    db.finish_effect(s2_id, "own", "sent", &json!({})).unwrap();
    let s2_p = db.claim_effect("own").unwrap();
    db.finish_effect(s2_p["id"].as_str().unwrap(), "own", "sent", &json!({}))
        .unwrap();
    db.add_report(
        "ws-h4",
        "wt-2",
        "c2",
        "ready",
        "All green",
        &json!([]),
        None,
        &json!({"revision": 1, "source_message_id": V}),
        true,
    )
    .unwrap();
    db.add_report(
        "ws-h4-p",
        "wt-p2",
        "cp2",
        "ready",
        "Prog ready",
        &json!([]),
        None,
        &json!({"revision": 1, "source_message_id": V}),
        true,
    )
    .unwrap();
    db.reply_and_finish(&t2_ctx("r2"), V, "Done", "answer", Some(tid), None, None)
        .unwrap();
    db.finish(&t2_ctx("fin-alert"), "report-alert-h4-1")
        .unwrap();

    // M3: Register an unbound Direct message (queued_effect, reply_turn_id=None) on this Worker
    db.register_direct_message(
        "dm-m3",
        "worker",
        aid,
        Some("ws-h4"),
        "Quick status check",
        Some("hreq-dm-m3"),
    )
    .unwrap();
    db.update_direct_message("dm-m3", "queued_effect", None)
        .unwrap();

    let ui = ReadOnlyLedger::open(&path).unwrap();
    let detail = ui.thread_workflow_detail("project:h4m1").unwrap().unwrap();
    // Run #1 MUST remain failed (from alert) and NEVER overwritten to done/completed by superseded_by_later_run!
    let r1_exec = detail.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute && s.secondary_ref.as_deref() == Some(aid))
        .unwrap();
    assert_eq!(r1_exec.status, "failed");
    let r1_exec_p = detail.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute && s.secondary_ref.as_deref() == Some(aid_p))
        .unwrap();
    assert_eq!(r1_exec_p.status, "ended");
    assert_eq!(r1_exec_p.badge.as_deref(), Some("ended_no_delivery"));
    // M1: Alert step emitted as StepStage::Report with full metadata!
    let alert_step = detail.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Report && s.semantic_kind.as_deref() == Some("alert"))
        .expect("M1 alert step must be emitted");
    assert_eq!(alert_step.status, "alert");
    assert_eq!(alert_step.target_kind, "alert");
    assert_eq!(alert_step.target_ref.as_deref(), Some("alert-h4-1"));
    assert_eq!(alert_step.secondary_ref.as_deref(), Some(tid));
    assert_eq!(alert_step.parent_executor_id.as_deref(), Some(aid));
    assert_eq!(alert_step.executor_short_id.as_deref(), Some(&aid[..6]));
    assert_eq!(alert_step.executor_name.as_deref(), Some("sa-worker"));
    assert_eq!(alert_step.task_title.as_deref(), Some("Pipeline"));
    assert_eq!(alert_step.to_label.as_deref(), Some("Router"));
    assert!(alert_step.summary.contains("OOM killed worker"));
    assert!(
        alert_step
            .detail_text
            .as_deref()
            .unwrap()
            .contains("OOM killed worker")
    );

    // M3: Unbound Direct message projects queued (not running) with rollup.queued=1!
    let dm_run = detail
        .runs
        .iter()
        .find(|r| r.request_id == "dm-m3")
        .expect("M3 direct run present");
    assert_eq!(dm_run.status, "queued");
    assert_eq!(dm_run.rollup.queued, 1);
    assert_eq!(dm_run.rollup.running, 0);
    assert!(dm_run.finished_at.is_none());
    let dm_exec = dm_run
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute)
        .unwrap();
    assert_eq!(dm_exec.status, "queued");

    // --- H5: Latest task send unknown / rejected MUST NOT fall back to older ready/sent send ---
    loop {
        let eff = db.claim_effect("own").unwrap();
        if eff.is_null() {
            break;
        }
        db.finish_effect(eff["id"].as_str().unwrap(), "own", "done", &json!({}))
            .unwrap();
    }
    let u_unk = "dddddddddddddddddddddddddddddddd";
    let u_rej = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
    db.submit(u_unk, "[Project: h5unk]\nTask unk").unwrap();
    db.submit(u_rej, "[Project: h5rej]\nTask rej").unwrap();
    let t3_ctx = |call: &str| {
        json!({
            "host_id": "host",
            "host_incarnation": "inc",
            "agent_id": "router-agent",
            "session_id": "router",
            "turn_id": "turn-3",
            "call_id": call
        })
    };
    db.claim(&t3_ctx("cl3"), 8).unwrap();
    for (
        proj,
        u_id,
        sid,
        final_state,
        final_res,
        expected_exec,
        expected_badge,
        expected_thread_status,
    ) in [
        (
            "h5unk",
            u_unk,
            "ws-h5-unk",
            "unknown",
            json!({"reason": "receipt lost"}),
            "unknown",
            "unknown",
            "unknown",
        ),
        (
            "h5rej",
            u_rej,
            "ws-h5-rej",
            "done",
            json!({"rejected": "worker overloaded"}),
            "blocked",
            "send_rejected",
            "blocked",
        ),
    ] {
        let src_t = db.source(&t3_ctx(&format!("src-t-{proj}")), u_id).unwrap();
        let src_a = db.source(&t3_ctx(&format!("src-a-{proj}")), u_id).unwrap();
        let tk = db
            .create_task(proj, "work", &json!([]), proj, &src_t, "todo")
            .unwrap();
        let tk_id = tk["id"].as_str().unwrap();
        let asg = db
            .create_assignment(tk_id, "w-prof", &src_a, "first")
            .unwrap();
        let asg_id = asg["id"].as_str().unwrap();
        let ce = db.claim_effect("own").unwrap();
        db.bind_assignment(asg_id, sid, ce["id"].as_str(), Some("own"))
            .unwrap();
        // Send 1 succeeds + submits ready report + settles completed
        let e1 = db.claim_effect("own").unwrap();
        let e1_id = e1["id"].as_str().unwrap();
        let e1_hreq = e1["payload"]["host_request_id"].as_str().unwrap();
        db.finish_effect(e1_id, "own", "sent", &json!({})).unwrap();
        db.record_send_turn_binding(e1_id, asg_id, sid, Some(e1_hreq), "wt-first")
            .unwrap();
        db.add_report(
            sid,
            "wt-first",
            "c-first",
            "ready",
            "First ready",
            &json!([]),
            None,
            &json!({"revision": 1, "source_message_id": u_id}),
            true,
        )
        .unwrap();
        db.record_send_turn_settlement(sid, "wt-first", &[e1_hreq.to_owned()], "completed", 2000)
            .unwrap();
        // Drain notify
        let n1 = db.claim_effect("own").unwrap();
        if !n1.is_null() {
            db.finish_effect(n1["id"].as_str().unwrap(), "own", "done", &json!({}))
                .unwrap();
        }
        // Send 2 in the SAME Run becomes unknown or rejected!
        db.queue_send(
            asg_id,
            "second",
            &json!({"session_id":"router","turn_id":"turn-3","call_id":format!("s2-{proj}"),"chat_message_id":u_id}),
        )
        .unwrap();
        let e2 = db.claim_effect("own").unwrap();
        db.finish_effect(e2["id"].as_str().unwrap(), "own", final_state, &final_res)
            .unwrap();
        db.reply_and_finish(
            &t3_ctx(&format!("ack-{proj}")),
            u_id,
            "Ack",
            "ack",
            Some(tk_id),
            None,
            None,
        )
        .unwrap();

        let d = ui
            .thread_workflow_detail(&format!("project:{proj}"))
            .unwrap()
            .unwrap();
        let ex = d.runs[0]
            .steps
            .iter()
            .find(|s| s.stage == StepStage::Execute)
            .unwrap();
        assert_eq!(ex.status, expected_exec, "H5 execute status for {proj}");
        assert_eq!(ex.badge.as_deref(), Some(expected_badge));

        let thread = ui
            .flow_threads()
            .unwrap()
            .into_iter()
            .find(|row| row.id == format!("project:{proj}"))
            .unwrap();
        assert!(!thread.active, "H5 thread must not show active for {proj}");
        assert!(thread.needs_you, "H5 thread must flag needs_you for {proj}");
        assert_eq!(thread.status, expected_thread_status);
    }
}

#[test]
fn v12_audit_h6_h7_m6_l1_l2_resolve_send_peer_boundaries_and_normalization() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();
    db.submit(U, "[Project: boundary]\nCoordinate A and B")
        .unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    let src = |call| db.source(&ctx(call), U).unwrap();

    let ta = db
        .create_task("TaskA", "do A", &json!([]), "boundary", &src("ta"), "todo")
        .unwrap();
    let tb = db
        .create_task("TaskB", "do B", &json!([]), "boundary", &src("tb"), "todo")
        .unwrap();
    let tid_a = ta["id"].as_str().unwrap();
    let tid_b = tb["id"].as_str().unwrap();
    let aa = db
        .create_assignment(tid_a, "w-prof", &src("aa"), "run A")
        .unwrap();
    let ab = db
        .create_assignment(tid_b, "w-prof", &src("ab"), "run B")
        .unwrap();
    let aid_a = aa["id"].as_str().unwrap();
    let aid_b = ab["id"].as_str().unwrap();
    for (aid, sid) in [(aid_a, "ws-a"), (aid_b, "ws-b")] {
        let ce = db.claim_effect("own").unwrap();
        db.bind_assignment(aid, sid, ce["id"].as_str(), Some("own"))
            .unwrap();
    }

    // H6: resolve_send on unknown task send persists send_executions turn binding!
    let sa = db.claim_effect("own").unwrap();
    let sa_id = sa["id"].as_str().unwrap();
    let sa_hreq = sa["payload"]["host_request_id"].as_str().unwrap();
    db.finish_effect(sa_id, "own", "unknown", &json!({"reason": "timeout"}))
        .unwrap();
    db.resolve_send(sa_id, sa_hreq, "wt-a-reconciled").unwrap();
    let sx = db
        .all(
            "SELECT send_id, assignment_id, session_id, turn_id, outcome FROM send_executions WHERE send_id=?1",
            [sa_id],
        )
        .unwrap();
    assert_eq!(sx.len(), 1);
    assert_eq!(sx[0]["turn_id"], "wt-a-reconciled");
    assert!(sx[0]["outcome"].is_null());

    // Finish B's task send
    let sb = db.claim_effect("own").unwrap();
    db.finish_effect(sb["id"].as_str().unwrap(), "own", "sent", &json!({}))
        .unwrap();

    // H7 + L1 + M6: Peer message payload omits 'revision', report_binding inherits only the earlier formal send,
    // reused call identity with different target is rejected, and validate_peer_delivery checks scope/revision/active!
    let pm = db
        .send_peer_message(
            aid_a,
            aid_b,
            "Check schema?",
            "question",
            None,
            Some(U),
            "ws-a",
            "wt-a",
            "call-peer-1",
        )
        .unwrap();
    let pm_id = pm["id"].as_str().unwrap();
    let pe = db.claim_effect("own").unwrap();
    assert!(
        pe["payload"].get("revision").is_none(),
        "H7: peer send payload must not carry task delivery revision"
    );
    assert_eq!(pe["payload"]["peer_from_revision"], 1);
    assert_eq!(pe["payload"]["peer_to_revision"], 1);
    let pe_hreq = pe["payload"]["host_request_id"].as_str().unwrap();
    db.finish_effect(pe["id"].as_str().unwrap(), "own", "sent", &json!({}))
        .unwrap();
    let inherited = db.report_binding(aid_b, pe_hreq).unwrap();
    assert_eq!(
        inherited,
        json!({"send_id":sb["id"],"revision":1,"source_message_id":U,"host_request_id":pe_hreq,"origin_kind":"peer"})
    );
    assert!(db.report_binding(aid_a, pe_hreq).unwrap().is_null());

    // L1: Reusing (ws-a, wt-a, call-peer-1) with a DIFFERENT target MUST fail!
    let tc = db
        .create_task("TaskC", "do C", &json!([]), "boundary", &src("tc"), "todo")
        .unwrap();
    let ac = db
        .create_assignment(tc["id"].as_str().unwrap(), "w-prof", &src("ac"), "run C")
        .unwrap();
    let aid_c = ac["id"].as_str().unwrap();
    let ce_c = db.claim_effect("own").unwrap();
    db.bind_assignment(aid_c, "ws-c", ce_c["id"].as_str(), Some("own"))
        .unwrap();
    let sc = db.claim_effect("own").unwrap();
    db.finish_effect(sc["id"].as_str().unwrap(), "own", "sent", &json!({}))
        .unwrap();
    assert!(
        db.send_peer_message(
            aid_a,
            aid_c,
            "Check schema?",
            "question",
            None,
            Some(U),
            "ws-a",
            "wt-a",
            "call-peer-1",
        )
        .is_err(),
        "L1: peer call id reused with different target must error"
    );

    // M6: validate_peer_delivery succeeds initially, then fails on revision bump or scope change!
    assert!(db.validate_peer_delivery(pm_id).is_ok());
    db.update_task(tid_b, &json!({"goal": "do B v2"}), &src("upd-b"))
        .unwrap();
    assert!(db.report_binding(aid_b, pe_hreq).unwrap().is_null());
    assert!(
        db.validate_peer_delivery(pm_id).is_err(),
        "M6: target task revision bump must fail validate_peer_delivery"
    );
    let pm2 = db
        .send_peer_message(
            aid_a,
            aid_b,
            "After rev2",
            "note",
            None,
            Some(U),
            "ws-a",
            "wt-a",
            "call-peer-2",
        )
        .unwrap();
    let pm2_id = pm2["id"].as_str().unwrap();
    assert!(db.validate_peer_delivery(pm2_id).is_ok());
    db.update_task(tid_b, &json!({"scope": "other-proj"}), &src("upd-scope"))
        .unwrap();
    assert!(
        db.validate_peer_delivery(pm2_id).is_err(),
        "M6: target task scope change must fail validate_peer_delivery"
    );

    // L2: waiting_for rejected when kind != paused; get_report / list_reports / search_page normalize legacy kinds;
    // alert_targets suppresses alerts for legacy waiting/question reports!
    assert!(
        db.add_report_with_waiting(
            "ws-a",
            "wt-l2",
            "c-l2",
            "progress",
            "Progress with waiting_for",
            &json!([]),
            None,
            Some("coordinator"),
            &json!({}),
            false,
        )
        .is_err(),
        "L2: waiting_for must be rejected when kind != paused"
    );
    db.with_db(|c| {
        c.execute(
            "INSERT INTO reports(id,assignment_id,session_id,turn_id,call_id,kind,summary,evidence,next_step,created_at)
             VALUES('legacy-wait-1',?1,'ws-a','wt-a-reconciled','leg-c1','waiting','Legacy wait summary','[]',NULL,500)",
            [aid_a],
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    })
    .unwrap();
    let got = db.get_report("legacy-wait-1").unwrap();
    assert_eq!(got["kind"], "paused");
    assert_eq!(got["raw_kind"], "waiting");
    let listed = db.list_reports(tid_a, 10).unwrap();
    let lr = listed.iter().find(|r| r["id"] == "legacy-wait-1").unwrap();
    assert_eq!(lr["kind"], "paused");
    assert_eq!(lr["raw_kind"], "waiting");
    let searched = db
        .search_page(
            "report",
            &json!({"task_id": tid_a, "query": "Legacy wait summary", "limit": 10}),
        )
        .unwrap();
    let sr = searched["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["id"] == "legacy-wait-1")
        .unwrap();
    assert_eq!(sr["kind"], "paused");
    assert_eq!(sr["raw_kind"], "waiting");
    // alert_targets suppresses failed/completed alert when turn has legacy 'waiting' report!
    assert!(
        db.worker_turn_alert_targets("ws-a", "wt-a-reconciled", &[sa_hreq.to_owned()], "failed")
            .unwrap()
            .is_empty()
    );
    assert!(
        db.worker_turn_alert_targets(
            "ws-a",
            "wt-a-reconciled",
            &[sa_hreq.to_owned()],
            "completed"
        )
        .unwrap()
        .is_empty()
    );
}

#[test]
fn v12_audit2_b1_cross_project_and_old_rev_clarify_rejected() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();

    let u_alpha = "a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1";
    let u_beta = "b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2";
    db.submit(u_alpha, "[Project: alpha]\nWork on alpha")
        .unwrap();
    db.submit(u_beta, "[Project: beta]\nWork on beta").unwrap();
    let rt = |turn: &str, call: &str| {
        json!({
            "host_id": "host",
            "host_incarnation": "inc",
            "agent_id": "router-agent",
            "session_id": "router",
            "turn_id": turn,
            "call_id": call
        })
    };
    db.claim(&rt("t1", "cl"), 8).unwrap();
    let src_b1 = db.source(&rt("t1", "sb1"), u_beta).unwrap();
    let src_b2 = db.source(&rt("t1", "sb2"), u_beta).unwrap();
    let tb = db
        .create_task("BetaWork", "do beta", &json!([]), "beta", &src_b1, "todo")
        .unwrap();
    let tid_b = tb["id"].as_str().unwrap();
    let ab = db
        .create_assignment(tid_b, "w-prof", &src_b2, "run beta")
        .unwrap();
    let aid_b = ab["id"].as_str().unwrap();
    let ce = db.claim_effect("own").unwrap();
    db.bind_assignment(aid_b, "ws-beta", ce["id"].as_str(), Some("own"))
        .unwrap();
    let se1 = db.claim_effect("own").unwrap();
    db.finish_effect(se1["id"].as_str().unwrap(), "own", "sent", &json!({}))
        .unwrap();

    // B1-①: Even if an effect on aid_b carries source_message_id = u_alpha (explicitly [Project: alpha]),
    // queue_clarify_send MUST reject cross-project user authorization!
    let src_cross = db.source(&rt("t1", "scross"), u_alpha).unwrap();
    db.queue_send(aid_b, "cross send", &src_cross).unwrap();
    let se_cross = db.claim_effect("own").unwrap();
    db.finish_effect(se_cross["id"].as_str().unwrap(), "own", "sent", &json!({}))
        .unwrap();
    db.reply_and_finish(
        &rt("t1", "ra"),
        u_alpha,
        "Ack alpha",
        "ack",
        None,
        None,
        None,
    )
    .unwrap();
    db.reply_and_finish(
        &rt("t1", "rb"),
        u_beta,
        "Ack beta",
        "ack",
        Some(tid_b),
        None,
        None,
    )
    .unwrap();

    let r_cross = db
        .add_report_with_waiting(
            "ws-beta",
            "wt-cross",
            "c-cross",
            "paused",
            "Cross pause",
            &json!([]),
            None,
            Some("coordinator"),
            &json!({"revision": 1, "source_message_id": u_alpha,"origin_kind":"formal"}),
            true,
        )
        .unwrap();
    let rid_cross = r_cross["id"].as_str().unwrap();
    db.enqueue_report(rid_cross, "cross", Some(u_alpha), Some(tid_b))
        .unwrap();
    db.claim(&rt("t2", "cl"), 8).unwrap();
    assert!(
        db.queue_clarify_send(aid_b, rid_cross, "answer", &rt("t2", "clar-cross"))
            .is_err(),
        "B1: cross-project user message must be rejected for clarify"
    );
    db.finish(&rt("t2", "fin"), &format!("report-{rid_cross}"))
        .unwrap();

    // B1-②: Bump task beta to revision 2 (NO rev-2 send yet, only rev-1 send exists for u_beta).
    // A rev-2 paused report citing u_beta MUST be rejected because u_beta only had a rev-1 send!
    let u_beta2 = "b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3";
    db.submit(u_beta2, "[Project: beta]\nUpdate goal").unwrap();
    db.claim(&rt("t3", "cl"), 8).unwrap();
    let src_upd = db.source(&rt("t3", "supd"), u_beta2).unwrap();
    db.update_task(tid_b, &json!({"goal": "do beta v2"}), &src_upd)
        .unwrap();
    db.reply_and_finish(
        &rt("t3", "rb2"),
        u_beta2,
        "Updated goal",
        "ack",
        Some(tid_b),
        None,
        None,
    )
    .unwrap();
    let r_rev2_oldsend = db
        .add_report_with_waiting(
            "ws-beta",
            "wt-rev2",
            "c-rev2",
            "paused",
            "Rev2 pause citing rev1 send",
            &json!([]),
            None,
            Some("coordinator"),
            &json!({"revision": 2, "source_message_id": u_beta,"origin_kind":"formal"}),
            true,
        )
        .unwrap();
    let rid_rev2 = r_rev2_oldsend["id"].as_str().unwrap();
    db.enqueue_report(rid_rev2, "rev2", Some(u_beta), Some(tid_b))
        .unwrap();
    db.claim(&rt("t4", "cl"), 8).unwrap();
    assert!(
        db.queue_clarify_send(aid_b, rid_rev2, "answer", &rt("t4", "clar-oldrev-send"))
            .is_err(),
        "B1: rev-1 send must not authorize rev-2 clarify"
    );
}

#[test]
fn v12_audit2_h1_late_ready_h2_done_no_deliverable_h7_peer_pollute_blocked_rollup_m3_m6() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();
    db.upsert_agent_profile("w-prof", "sa-worker").unwrap();

    let rt = |turn: &str, call: &str| {
        json!({
            "host_id": "host",
            "host_incarnation": "inc",
            "agent_id": "router-agent",
            "session_id": "router",
            "turn_id": turn,
            "call_id": call
        })
    };
    let drain_effects = |db: &Store| {
        loop {
            let eff = db.claim_effect("own").unwrap();
            if eff.is_null() {
                break;
            }
            let st = if eff["kind"] == "notify" {
                "done"
            } else {
                "sent"
            };
            db.finish_effect(eff["id"].as_str().unwrap(), "own", st, &json!({}))
                .unwrap();
        }
    };

    // === H1: T1 -> R0(ready) -> queue_send S2(pending) -> T1 late submits Rlate(ready) ===
    let u_h1 = "11111111111111111111111111111111";
    db.submit(u_h1, "[Project: r2h1]\nShip feature").unwrap();
    db.claim(&rt("th1", "cl"), 8).unwrap();
    let t_h1 = db
        .create_task(
            "Feature",
            "ship",
            &json!([]),
            "r2h1",
            &db.source(&rt("th1", "t"), u_h1).unwrap(),
            "todo",
        )
        .unwrap();
    let tid_h1 = t_h1["id"].as_str().unwrap();
    let a_h1 = db
        .create_assignment(
            tid_h1,
            "w-prof",
            &db.source(&rt("th1", "a"), u_h1).unwrap(),
            "initial",
        )
        .unwrap();
    let aid_h1 = a_h1["id"].as_str().unwrap();
    let ce_h1 = db.claim_effect("own").unwrap();
    db.bind_assignment(aid_h1, "ws-h1-late", ce_h1["id"].as_str(), Some("own"))
        .unwrap();
    let s1 = db.claim_effect("own").unwrap();
    let s1_id = s1["id"].as_str().unwrap();
    let s1_hreq = s1["payload"]["host_request_id"].as_str().unwrap();
    db.finish_effect(s1_id, "own", "sent", &json!({})).unwrap();
    db.record_send_turn_binding(s1_id, aid_h1, "ws-h1-late", Some(s1_hreq), "wt-t1")
        .unwrap();
    let b1 = db.report_binding(aid_h1, s1_hreq).unwrap();
    assert_eq!(b1["send_id"], s1_id);

    // T1 submits R0(ready) -> task enters review
    let r0 = db
        .add_report(
            "ws-h1-late",
            "wt-t1",
            "c-r0",
            "ready",
            "Initial ready",
            &json!([]),
            None,
            &b1,
            true,
        )
        .unwrap();
    assert_eq!(db.get_task(tid_h1).unwrap()["status"], "review");
    let _ = r0;

    // Router queues S2(pending) -> task reverts to in_progress
    db.queue_send(
        aid_h1,
        "Need additional check",
        &db.source(&rt("th1", "s2"), u_h1).unwrap(),
    )
    .unwrap();
    assert_eq!(db.get_task(tid_h1).unwrap()["status"], "in_progress");

    // T1 LATE submits Rlate(ready) AFTER S2(pending) was queued (rowid > S2.after_report_rowid)!
    let r_late = db
        .add_report(
            "ws-h1-late",
            "wt-t1",
            "c-rlate",
            "ready",
            "Late ready from T1",
            &json!([]),
            None,
            &b1,
            true,
        )
        .unwrap();
    let r_late_id = r_late["id"].as_str().unwrap();
    assert_eq!(r_late["current"], false);
    assert_eq!(
        db.get_task(tid_h1).unwrap()["status"],
        "in_progress",
        "H1: late ready from superseded turn T1 must NOT flip task back to review"
    );
    // Also test late report without send_id in binding (resolved via send_executions fallback)
    let r_late2 = db
        .add_report(
            "ws-h1-late",
            "wt-t1",
            "c-rlate2",
            "ready",
            "Late ready 2 from T1",
            &json!([]),
            None,
            &json!({"revision": 1, "source_message_id": u_h1}),
            true,
        )
        .unwrap();
    let r_late2_id = r_late2["id"].as_str().unwrap();
    assert_eq!(db.get_task(tid_h1).unwrap()["status"], "in_progress");
    assert!(
        db.approve_task_with_report(tid_h1, 1, Some(r_late_id))
            .is_err()
    );
    assert!(
        db.approve_task_with_report(tid_h1, 1, Some(r_late2_id))
            .is_err()
    );

    db.reply_and_finish(
        &rt("th1", "fin"),
        u_h1,
        "Queued S2",
        "ack",
        Some(tid_h1),
        None,
        None,
    )
    .unwrap();
    let ui = ReadOnlyLedger::open(&path).unwrap();
    let dossier_h1 = ui.board_task_detail(tid_h1).unwrap().unwrap();
    assert!(dossier_h1.reports.iter().all(|r| !r.approvable));
    let wf_h1 = ui.thread_workflow_detail("project:r2h1").unwrap().unwrap();
    let exec_h1 = wf_h1.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute)
        .unwrap();
    assert_eq!(exec_h1.status, "queued");
    // M3: Queued Execute MUST NOT borrow T1's old turn_id!
    assert_eq!(exec_h1.run_turn_id, None);
    drain_effects(&db);

    // === H2: ready R0 -> paused -> update_task(done) MUST NOT mark R0 as accepted ===
    let u_h2 = "22222222222222222222222222222222";
    db.submit(u_h2, "[Project: r2h2]\nClose without deliverable")
        .unwrap();
    db.claim(&rt("th2", "cl"), 8).unwrap();
    let t_h2 = db
        .create_task(
            "CloseTask",
            "do",
            &json!([]),
            "r2h2",
            &db.source(&rt("th2", "t"), u_h2).unwrap(),
            "todo",
        )
        .unwrap();
    let tid_h2 = t_h2["id"].as_str().unwrap();
    let a_h2 = db
        .create_assignment(
            tid_h2,
            "w-prof",
            &db.source(&rt("th2", "a"), u_h2).unwrap(),
            "work",
        )
        .unwrap();
    let aid_h2 = a_h2["id"].as_str().unwrap();
    let ce_h2 = db.claim_effect("own").unwrap();
    db.bind_assignment(aid_h2, "ws-h2-close", ce_h2["id"].as_str(), Some("own"))
        .unwrap();
    drain_effects(&db);
    let r0_h2 = db
        .add_report(
            "ws-h2-close",
            "wt-h2",
            "c1",
            "ready",
            "Early ready",
            &json!([]),
            None,
            &json!({"revision": 1, "source_message_id": u_h2}),
            true,
        )
        .unwrap();
    let r0_h2_id = r0_h2["id"].as_str().unwrap();
    db.add_report_with_waiting(
        "ws-h2-close",
        "wt-h2",
        "c2",
        "paused",
        "Wait, found issue",
        &json!([]),
        None,
        Some("coordinator"),
        &json!({"revision": 1, "source_message_id": u_h2}),
        true,
    )
    .unwrap();
    let done_h2 = db
        .update_task(
            tid_h2,
            &json!({"status": "done"}),
            &db.source(&rt("th2", "done"), u_h2).unwrap(),
        )
        .unwrap();
    assert!(done_h2["accepted_assignment_id"].is_null());
    assert!(done_h2["accepted_report_id"].is_null());
    db.reply_and_finish(
        &rt("th2", "fin"),
        u_h2,
        "Closed",
        "answer",
        Some(tid_h2),
        None,
        None,
    )
    .unwrap();
    let dossier_h2 = ui.board_task_detail(tid_h2).unwrap().unwrap();
    let d_r0_h2 = dossier_h2
        .reports
        .iter()
        .find(|r| r.id == r0_h2_id)
        .unwrap();
    assert!(
        !d_r0_h2.accepted,
        "H2: invalidated ready must not become accepted"
    );
    assert!(!d_r0_h2.approvable);
    drain_effects(&db);

    // === H7: Task Turn T1 (progress + completed -> ended_no_delivery) + Peer Turn ready MUST stay ended ===
    let u_h7 = "33333333333333333333333333333333";
    db.submit(u_h7, "[Project: r2h7]\nIsolate peer reports")
        .unwrap();
    db.claim(&rt("th7", "cl"), 8).unwrap();
    let t_h7 = db
        .create_task(
            "PeerIso",
            "work",
            &json!([]),
            "r2h7",
            &db.source(&rt("th7", "t"), u_h7).unwrap(),
            "todo",
        )
        .unwrap();
    let tid_h7 = t_h7["id"].as_str().unwrap();
    let a_h7 = db
        .create_assignment(
            tid_h7,
            "w-prof",
            &db.source(&rt("th7", "a"), u_h7).unwrap(),
            "run",
        )
        .unwrap();
    let aid_h7 = a_h7["id"].as_str().unwrap();
    let ce_h7 = db.claim_effect("own").unwrap();
    db.bind_assignment(aid_h7, "ws-h7-iso", ce_h7["id"].as_str(), Some("own"))
        .unwrap();
    let s_h7 = db.claim_effect("own").unwrap();
    let s_h7_id = s_h7["id"].as_str().unwrap();
    let s_h7_hreq = s_h7["payload"]["host_request_id"].as_str().unwrap();
    db.finish_effect(s_h7_id, "own", "sent", &json!({}))
        .unwrap();
    db.record_send_turn_binding(s_h7_id, aid_h7, "ws-h7-iso", Some(s_h7_hreq), "wt-task1")
        .unwrap();
    db.add_report(
        "ws-h7-iso",
        "wt-task1",
        "c-prog",
        "progress",
        "Still checking",
        &json!([]),
        None,
        &db.report_binding(aid_h7, s_h7_hreq).unwrap(),
        true,
    )
    .unwrap();
    db.record_send_turn_settlement(
        "ws-h7-iso",
        "wt-task1",
        &[s_h7_hreq.to_owned()],
        "completed",
        3000,
    )
    .unwrap();
    // Peer turn submits ready with binding=Null (explicitly_unverified in report_revisions)
    let r_peer = db
        .add_report(
            "ws-h7-iso",
            "wt-peer",
            "c-peer-ready",
            "ready",
            "Peer turn ready",
            &json!([]),
            None,
            &Value::Null,
            true,
        )
        .unwrap();
    let r_peer_id = r_peer["id"].as_str().unwrap();
    db.reply_and_finish(
        &rt("th7", "fin"),
        u_h7,
        "Ack",
        "ack",
        Some(tid_h7),
        None,
        None,
    )
    .unwrap();
    assert_eq!(db.get_task(tid_h7).unwrap()["status"], "in_progress");
    let dossier_h7 = ui.board_task_detail(tid_h7).unwrap().unwrap();
    assert!(
        !dossier_h7
            .reports
            .iter()
            .find(|r| r.id == r_peer_id)
            .unwrap()
            .approvable
    );
    let wf_h7 = ui.thread_workflow_detail("project:r2h7").unwrap().unwrap();
    let exec_h7 = wf_h7.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute)
        .unwrap();
    assert_eq!(exec_h7.status, "ended");
    assert_eq!(exec_h7.badge.as_deref(), Some("ended_no_delivery"));
    assert_eq!(wf_h7.runs[0].rollup.ended_no_delivery, 1);
    assert_eq!(wf_h7.runs[0].rollup.done, 0);
    assert_eq!(wf_h7.runs[0].rollup.ready, 0);
    let th_h7 = ui
        .flow_threads()
        .unwrap()
        .into_iter()
        .find(|t| t.id == "project:r2h7")
        .unwrap();
    assert_eq!(th_h7.status, "ended");
    drain_effects(&db);

    // === Blocked rollup + M3 cross-run queued turn isolation + M6 requested_to rename-proof idempotency ===
    let u_mix = "44444444444444444444444444444444";
    db.submit(u_mix, "[Project: r2mix]\nMixed workers").unwrap();
    db.claim(&rt("tmix", "cl"), 8).unwrap();
    let t_blk = db
        .create_task(
            "BlockedW",
            "blk",
            &json!([]),
            "r2mix",
            &db.source(&rt("tmix", "t1"), u_mix).unwrap(),
            "todo",
        )
        .unwrap();
    let t_ok = db
        .create_task(
            "UI Client",
            "ok",
            &json!([]),
            "r2mix",
            &db.source(&rt("tmix", "t2"), u_mix).unwrap(),
            "todo",
        )
        .unwrap();
    let tid_blk = t_blk["id"].as_str().unwrap();
    let tid_ok = t_ok["id"].as_str().unwrap();
    let a_blk = db
        .create_assignment(
            tid_blk,
            "w-prof",
            &db.source(&rt("tmix", "a1"), u_mix).unwrap(),
            "go1",
        )
        .unwrap();
    let a_ok = db
        .create_assignment(
            tid_ok,
            "w-prof",
            &db.source(&rt("tmix", "a2"), u_mix).unwrap(),
            "go2",
        )
        .unwrap();
    let aid_blk = a_blk["id"].as_str().unwrap();
    let aid_ok = a_ok["id"].as_str().unwrap();
    let ce1 = db.claim_effect("own").unwrap();
    db.bind_assignment(aid_blk, "ws-mix-1", ce1["id"].as_str(), Some("own"))
        .unwrap();
    let ce2 = db.claim_effect("own").unwrap();
    db.bind_assignment(aid_ok, "ws-mix-2", ce2["id"].as_str(), Some("own"))
        .unwrap();
    // Worker A send rejected -> blocked; Worker B send succeeds -> ready & approved done!
    let e_blk = db.claim_effect("own").unwrap();
    db.finish_effect(
        e_blk["id"].as_str().unwrap(),
        "own",
        "done",
        &json!({"rejected": "host busy"}),
    )
    .unwrap();
    let e_ok = db.claim_effect("own").unwrap();
    db.finish_effect(e_ok["id"].as_str().unwrap(), "own", "sent", &json!({}))
        .unwrap();

    // M6 Low: Peer message by task title -> rename target task -> replay with original title succeeds!
    let pm_ren = db
        .send_peer_message(
            aid_blk,
            "UI Client",
            "Ping before rename",
            "question",
            None,
            Some(u_mix),
            "ws-mix-1",
            "wt-ren",
            "call-ren-1",
        )
        .unwrap();
    db.update_task(
        tid_ok,
        &json!({"title": "Frontend Client"}),
        &db.source(&rt("tmix", "ren"), u_mix).unwrap(),
    )
    .unwrap();
    let pm_ren_dup = db
        .send_peer_message(
            aid_blk,
            "UI Client",
            "Ping before rename",
            "question",
            None,
            Some(u_mix),
            "ws-mix-1",
            "wt-ren",
            "call-ren-1",
        )
        .unwrap();
    assert_eq!(pm_ren_dup["id"], pm_ren["id"]);
    assert_eq!(pm_ren_dup["duplicate"], true);
    assert!(
        db.send_peer_message(
            aid_blk,
            "Other",
            "Ping before rename",
            "question",
            None,
            Some(u_mix),
            "ws-mix-1",
            "wt-ren",
            "call-ren-1",
        )
        .is_err()
    );
    drain_effects(&db);

    // Worker B finishes Run #1 with turn_id = "wt-run1" (title rename does not bump revision -> stays rev 1) and gets approved (done)
    let r_ok = db
        .add_report(
            "ws-mix-2",
            "wt-run1",
            "c-ok",
            "ready",
            "Done B",
            &json!([]),
            None,
            &json!({"revision": 1, "source_message_id": u_mix}),
            true,
        )
        .unwrap();
    db.approve_task_with_report(tid_ok, 1, Some(r_ok["id"].as_str().unwrap()))
        .unwrap();
    db.reply_and_finish(&rt("tmix", "fin"), u_mix, "Status", "ack", None, None, None)
        .unwrap();

    let wf_mix = ui.thread_workflow_detail("project:r2mix").unwrap().unwrap();
    assert_eq!(wf_mix.runs[0].status, "blocked");
    assert_eq!(wf_mix.runs[0].rollup.blocked, 1);
    assert_eq!(wf_mix.runs[0].rollup.done, 1);

    // M3 cross-Run: Run #1 on persistent Worker produces report with turn_id="wt-1";
    // Run #2 queues a pending send on the same assignment -> Run #2 Execute is queued with run_turn_id=None!
    drain_effects(&db);
    let u_m3_1 = "55555555555555555555555555555555";
    let u_m3_2 = "66666666666666666666666666666666";
    db.submit(u_m3_1, "[Project: r2m3]\nRun 1").unwrap();
    db.claim(&rt("tm3-1", "cl"), 8).unwrap();
    let t_m3 = db
        .create_task(
            "M3Task",
            "run",
            &json!([]),
            "r2m3",
            &db.source(&rt("tm3-1", "t"), u_m3_1).unwrap(),
            "todo",
        )
        .unwrap();
    let tid_m3 = t_m3["id"].as_str().unwrap();
    let a_m3 = db
        .create_assignment(
            tid_m3,
            "w-prof",
            &db.source(&rt("tm3-1", "a"), u_m3_1).unwrap(),
            "run 1",
        )
        .unwrap();
    let aid_m3 = a_m3["id"].as_str().unwrap();
    let ce_m3 = db.claim_effect("own").unwrap();
    db.bind_assignment(aid_m3, "ws-m3", ce_m3["id"].as_str(), Some("own"))
        .unwrap();
    drain_effects(&db);
    db.add_report(
        "ws-m3",
        "wt-1",
        "c-m3-1",
        "ready",
        "Run 1 done",
        &json!([]),
        None,
        &json!({"revision": 1, "source_message_id": u_m3_1}),
        true,
    )
    .unwrap();
    db.reply_and_finish(
        &rt("tm3-1", "fin"),
        u_m3_1,
        "Run 1 done",
        "answer",
        Some(tid_m3),
        None,
        None,
    )
    .unwrap();
    drain_effects(&db);

    db.submit(u_m3_2, "[Project: r2m3]\nRun 2 follow-up")
        .unwrap();
    db.claim(&rt("tm3-2", "cl"), 8).unwrap();
    db.queue_send(
        aid_m3,
        "run 2 follow-up",
        &db.source(&rt("tm3-2", "s2"), u_m3_2).unwrap(),
    )
    .unwrap();
    db.reply_and_finish(
        &rt("tm3-2", "fin"),
        u_m3_2,
        "Queued run 2",
        "ack",
        Some(tid_m3),
        None,
        None,
    )
    .unwrap();
    let wf_m3 = ui.thread_workflow_detail("project:r2m3").unwrap().unwrap();
    assert_eq!(wf_m3.runs.len(), 2);
    let r1_ex = wf_m3.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute)
        .unwrap();
    assert_eq!(r1_ex.run_turn_id.as_deref(), Some("wt-1"));
    let r2_ex = wf_m3.runs[1]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute)
        .unwrap();
    assert_eq!(r2_ex.status, "queued");
    assert_eq!(r2_ex.run_turn_id, None);
}

#[test]
fn v12_audit3_b1_thread_inheritance_chain_clarify() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();

    let rt = |turn: &str, call: &str| {
        json!({
            "host_id": "host",
            "host_incarnation": "inc",
            "agent_id": "router-agent",
            "session_id": "router",
            "turn_id": turn,
            "call_id": call
        })
    };
    let drain = |db: &Store| {
        loop {
            let eff = db.claim_effect("own").unwrap();
            if eff.is_null() {
                break;
            }
            let st = if eff["kind"] == "notify" {
                "done"
            } else {
                "sent"
            };
            db.finish_effect(eff["id"].as_str().unwrap(), "own", st, &json!({}))
                .unwrap();
        }
    };

    let req_a = "aaaa1111aaaa1111aaaa1111aaaa1111";
    let req_b = "bbbb2222bbbb2222bbbb2222bbbb2222";
    let follow_req = "cccc3333cccc3333cccc3333cccc3333";
    let follow_reply = "dddd4444dddd4444dddd4444dddd4444";

    db.submit(req_a, "[Project: alpha]\nStart alpha").unwrap();
    db.submit(req_b, "[Project: beta]\nStart beta").unwrap();
    db.claim(&rt("t1", "cl"), 8).unwrap();
    let ta = db
        .create_task(
            "AlphaTask",
            "work alpha",
            &json!([]),
            "alpha",
            &db.source(&rt("t1", "ta"), req_a).unwrap(),
            "todo",
        )
        .unwrap();
    let tid_a = ta["id"].as_str().unwrap();
    let aa = db
        .create_assignment(
            tid_a,
            "w-prof",
            &db.source(&rt("t1", "aa"), req_a).unwrap(),
            "alpha run",
        )
        .unwrap();
    let aid_a = aa["id"].as_str().unwrap();
    let ce_a = db.claim_effect("own").unwrap();
    db.bind_assignment(aid_a, "ws-alpha", ce_a["id"].as_str(), Some("own"))
        .unwrap();
    drain(&db);

    let tb = db
        .create_task(
            "BetaTask",
            "work beta",
            &json!([]),
            "beta",
            &db.source(&rt("t1", "tb"), req_b).unwrap(),
            "todo",
        )
        .unwrap();
    let tid_b = tb["id"].as_str().unwrap();
    let ab = db
        .create_assignment(
            tid_b,
            "w-prof",
            &db.source(&rt("t1", "ab"), req_b).unwrap(),
            "beta run",
        )
        .unwrap();
    let aid_b = ab["id"].as_str().unwrap();
    let ce_b = db.claim_effect("own").unwrap();
    db.bind_assignment(aid_b, "ws-beta", ce_b["id"].as_str(), Some("own"))
        .unwrap();
    drain(&db);

    let ack_a = db
        .reply_and_finish(
            &rt("t1", "fa"),
            req_a,
            "Ack A",
            "ack",
            Some(tid_a),
            None,
            None,
        )
        .unwrap();
    db.reply_and_finish(
        &rt("t1", "fb"),
        req_b,
        "Ack B",
        "ack",
        Some(tid_b),
        None,
        None,
    )
    .unwrap();

    // Submit prefix-less follow-up in req:<req_a> (inherits project:alpha)
    db.submit_in_thread(follow_req, "follow up", Some(&format!("req:{req_a}")))
        .unwrap();
    // Submit prefix-less follow-up linked via reply_to = Ack A -> req_a (inherits project:alpha)
    db.submit(follow_reply, "follow up by reply_to").unwrap();
    db.with_db(|c| {
        c.execute(
            "UPDATE chat_messages SET reply_to=?1, thread_id=NULL WHERE id=?2",
            [ack_a["id"].as_str().unwrap(), follow_reply],
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    })
    .unwrap();

    // Router sends follow_req to BOTH alpha (legit) and beta (mistaken cross-project),
    // and sends follow_reply to beta (mistaken cross-project).
    db.claim(&rt("t2", "cl"), 8).unwrap();
    let s_alpha = db
        .queue_send(
            aid_a,
            "continue alpha",
            &db.source(&rt("t2", "sa"), follow_req).unwrap(),
        )
        .unwrap();
    let s_beta_req = db
        .queue_send(
            aid_b,
            "mistaken beta from req",
            &db.source(&rt("t2", "sb1"), follow_req).unwrap(),
        )
        .unwrap();
    drain(&db);
    let b_alpha = db
        .report_binding(
            aid_a,
            s_alpha["payload"]["host_request_id"].as_str().unwrap(),
        )
        .unwrap();
    let b_beta_req = db
        .report_binding(
            aid_b,
            s_beta_req["payload"]["host_request_id"].as_str().unwrap(),
        )
        .unwrap();
    db.reply_and_finish(
        &rt("t2", "f1"),
        follow_req,
        "Dispatched follow_req",
        "ack",
        Some(tid_a),
        None,
        None,
    )
    .unwrap();

    // Negative 1: req:<req_a> follow-up (alpha) attempting to clarify beta assignment MUST be rejected!
    let r_beta1 = db
        .add_report_with_waiting(
            "ws-beta",
            "wt-b1",
            "c-b1",
            "paused",
            "Need beta clarification",
            &json!([]),
            None,
            Some("coordinator"),
            &b_beta_req,
            true,
        )
        .unwrap();
    let rid_b1 = r_beta1["id"].as_str().unwrap();
    db.enqueue_report(rid_b1, "paused b1", Some(follow_req), Some(tid_b))
        .unwrap();
    db.reply_and_finish(
        &rt("t2", "f2"),
        follow_reply,
        "Noted reply_to",
        "ack",
        None,
        None,
        None,
    )
    .unwrap();
    db.claim(&rt("t3", "cl"), 8).unwrap();
    let err_b1 = db
        .queue_clarify_send(aid_b, rid_b1, "clarify beta", &rt("t3", "cl-b1"))
        .unwrap_err();
    assert!(
        err_b1.contains("alpha") && err_b1.contains("beta"),
        "B1: req:<alpha> follow-up must fail with cross-project error, got: {err_b1}"
    );
    db.finish(&rt("t3", "fin-b1"), &format!("report-{rid_b1}"))
        .unwrap();

    // Negative 2: reply_to = req_a follow-up (alpha) attempting to clarify beta assignment MUST be rejected!
    let s_beta_rep = db
        .queue_send(
            aid_b,
            "mistaken beta from reply_to",
            &json!({"session_id":"router","turn_id":"t3","call_id":"sb2","chat_message_id":follow_reply}),
        )
        .unwrap();
    drain(&db);
    let b_beta_rep = db
        .report_binding(
            aid_b,
            s_beta_rep["payload"]["host_request_id"].as_str().unwrap(),
        )
        .unwrap();
    let r_beta2 = db
        .add_report_with_waiting(
            "ws-beta",
            "wt-b2",
            "c-b2",
            "paused",
            "Need beta clarification 2",
            &json!([]),
            None,
            Some("coordinator"),
            &b_beta_rep,
            true,
        )
        .unwrap();
    let rid_b2 = r_beta2["id"].as_str().unwrap();
    db.enqueue_report(rid_b2, "paused b2", Some(follow_reply), Some(tid_b))
        .unwrap();
    db.claim(&rt("t4", "cl"), 8).unwrap();
    let err_b2 = db
        .queue_clarify_send(aid_b, rid_b2, "clarify beta 2", &rt("t4", "cl-b2"))
        .unwrap_err();
    assert!(
        err_b2.contains("alpha") && err_b2.contains("beta"),
        "B1: reply_to=<alpha> follow-up must fail with cross-project error, got: {err_b2}"
    );
    db.finish(&rt("t4", "fin-b2"), &format!("report-{rid_b2}"))
        .unwrap();

    // Positive: same project:alpha req:<req_a> follow-up clarifying alpha assignment SUCCEEDS!
    let r_alpha = db
        .add_report_with_waiting(
            "ws-alpha",
            "wt-a1",
            "c-a1",
            "paused",
            "Need alpha clarification",
            &json!([]),
            None,
            Some("coordinator"),
            &b_alpha,
            true,
        )
        .unwrap();
    let rid_a = r_alpha["id"].as_str().unwrap();
    db.enqueue_report(rid_a, "paused a1", Some(follow_req), Some(tid_a))
        .unwrap();
    db.claim(&rt("t5", "cl"), 8).unwrap();
    let ok_eff = db
        .queue_clarify_send(aid_a, rid_a, "Use alpha rule", &rt("t5", "cl-a1"))
        .unwrap();
    assert_eq!(ok_eff["kind"], "send");
    assert_eq!(ok_eff["payload"]["source"]["chat_message_id"], follow_req);
    db.finish(&rt("t5", "fin-a1"), &format!("report-{rid_a}"))
        .unwrap();
    drain(&db);

    // Depth-15 req: chain (U0(project:alpha) <- U1 <- ... <- U15): same-project succeeds, cross-project fails!
    // Depth-16 req: chain (U0 <- ... <- U16): fails closed with depth limit exceeded!
    let chain_ids: Vec<String> = (0..=16)
        .map(|i| format!("100000000000000000000000000000{i:02x}"))
        .collect();
    db.submit(&chain_ids[0], "[Project: alpha]\nChain root")
        .unwrap();
    for i in 1..=16 {
        db.submit_in_thread(
            &chain_ids[i],
            &format!("Chain hop {i}"),
            Some(&format!("req:{}", chain_ids[i - 1])),
        )
        .unwrap();
    }
    // Claim and finish the 17 chain user messages in two batches (claim max limit is 16).
    for (batch_idx, turn_name) in ["t-ch1", "t-ch2"].into_iter().enumerate() {
        let claimed = db.claim(&rt(turn_name, "cl"), 16).unwrap();
        for (idx, msg) in claimed.iter().enumerate() {
            db.reply_and_finish(
                &rt(turn_name, &format!("fch-{batch_idx}-{idx}")),
                msg["id"].as_str().unwrap(),
                "ok",
                "ack",
                None,
                None,
                None,
            )
            .unwrap();
        }
    }
    let u15 = chain_ids[15].as_str();
    let u16 = chain_ids[16].as_str();

    // Positive 15-hop: alpha task authorized by u15 -> clarify succeeds!
    let s_a15 = db
        .queue_send(
            aid_a,
            "alpha hop 15",
            &json!({"session_id":"router","turn_id":"t5","call_id":"sa15","chat_message_id":u15}),
        )
        .unwrap();
    drain(&db);
    let b_a15 = db
        .report_binding(aid_a, s_a15["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    let r_a15 = db
        .add_report_with_waiting(
            "ws-alpha",
            "wt-a15",
            "c-a15",
            "paused",
            "Pause at hop 15",
            &json!([]),
            None,
            Some("coordinator"),
            &b_a15,
            true,
        )
        .unwrap();
    let rid_a15 = r_a15["id"].as_str().unwrap();
    db.enqueue_report(rid_a15, "paused a15", Some(u15), Some(tid_a))
        .unwrap();
    db.claim(&rt("t6", "cl"), 8).unwrap();
    let ok15 = db
        .queue_clarify_send(aid_a, rid_a15, "Hop 15 answer", &rt("t6", "cl-a15"))
        .unwrap();
    assert_eq!(ok15["payload"]["source"]["chat_message_id"], u15);
    db.finish(&rt("t6", "fin-a15"), &format!("report-{rid_a15}"))
        .unwrap();
    drain(&db);

    // Negative 15-hop: cross-project beta task authorized by u15 -> rejected!
    let s_b15 = db
        .queue_send(
            aid_b,
            "beta hop 15",
            &json!({"session_id":"router","turn_id":"t6","call_id":"sb15","chat_message_id":u15}),
        )
        .unwrap();
    drain(&db);
    let b_b15 = db
        .report_binding(aid_b, s_b15["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    let r_b15 = db
        .add_report_with_waiting(
            "ws-beta",
            "wt-b15",
            "c-b15",
            "paused",
            "Beta pause hop 15",
            &json!([]),
            None,
            Some("coordinator"),
            &b_b15,
            true,
        )
        .unwrap();
    let rid_b15 = r_b15["id"].as_str().unwrap();
    db.enqueue_report(rid_b15, "paused b15", Some(u15), Some(tid_b))
        .unwrap();
    db.claim(&rt("t7", "cl"), 8).unwrap();
    let err_b15 = db
        .queue_clarify_send(aid_b, rid_b15, "no cross 15", &rt("t7", "cl-b15"))
        .unwrap_err();
    assert!(
        err_b15.contains("alpha") && err_b15.contains("beta"),
        "B1 15-hop cross-project must fail, got: {err_b15}"
    );
    db.finish(&rt("t7", "fin-b15"), &format!("report-{rid_b15}"))
        .unwrap();

    // Negative 16-hop: exceeds depth limit -> fail-closed error!
    let s_b16 = db
        .queue_send(
            aid_b,
            "beta hop 16",
            &json!({"session_id":"router","turn_id":"t7","call_id":"sb16","chat_message_id":u16}),
        )
        .unwrap();
    drain(&db);
    let b_b16 = db
        .report_binding(aid_b, s_b16["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    let r_b16 = db
        .add_report_with_waiting(
            "ws-beta",
            "wt-b16",
            "c-b16",
            "paused",
            "Beta pause hop 16",
            &json!([]),
            None,
            Some("coordinator"),
            &b_b16,
            true,
        )
        .unwrap();
    let rid_b16 = r_b16["id"].as_str().unwrap();
    db.enqueue_report(rid_b16, "paused b16", Some(u16), Some(tid_b))
        .unwrap();
    db.claim(&rt("t8", "cl"), 8).unwrap();
    let err_b16 = db
        .queue_clarify_send(aid_b, rid_b16, "no hop 16", &rt("t8", "cl-b16"))
        .unwrap_err();
    assert!(
        err_b16.contains("depth limit"),
        "B1 16-hop chain must fail closed with depth limit, got: {err_b16}"
    );
    db.finish(&rt("t8", "fin-b16"), &format!("report-{rid_b16}"))
        .unwrap();

    // Negative cycle: U_cyc1 <-> U_cyc2 -> fail-closed cycle error!
    let u_cyc1 = "20000000000000000000000000000001";
    let u_cyc2 = "20000000000000000000000000000002";
    db.submit(u_cyc1, "Cycle node 1").unwrap();
    db.submit(u_cyc2, "Cycle node 2").unwrap();
    db.with_db(|c| {
        c.execute(
            "UPDATE chat_messages SET reply_to=?1, thread_id=NULL WHERE id=?2",
            [u_cyc2, u_cyc1],
        )
        .map_err(|e| e.to_string())?;
        c.execute(
            "UPDATE chat_messages SET reply_to=?1, thread_id=NULL WHERE id=?2",
            [u_cyc1, u_cyc2],
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    })
    .unwrap();
    let s_cyc = db
        .queue_send(
            aid_a,
            "cycle send",
            &json!({"session_id":"router","turn_id":"t8","call_id":"scyc","chat_message_id":u_cyc1}),
        )
        .unwrap();
    drain(&db);
    let b_cyc = db
        .report_binding(aid_a, s_cyc["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    let r_cyc = db
        .add_report_with_waiting(
            "ws-alpha",
            "wt-cyc",
            "c-cyc",
            "paused",
            "Pause on cycle",
            &json!([]),
            None,
            Some("coordinator"),
            &b_cyc,
            true,
        )
        .unwrap();
    let rid_cyc = r_cyc["id"].as_str().unwrap();
    db.enqueue_report(rid_cyc, "paused cyc", Some(u_cyc1), Some(tid_a))
        .unwrap();
    db.claim(&rt("t9", "cl"), 8).unwrap();
    let err_cyc = db
        .queue_clarify_send(aid_a, rid_cyc, "no cycle", &rt("t9", "cl-cyc"))
        .unwrap_err();
    assert!(
        err_cyc.contains("cycle"),
        "B1 parent cycle must fail closed, got: {err_cyc}"
    );
}

#[test]
fn v12_audit3_h1_superseded_readback_replay_clarify_and_sidebar() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();

    let rt = |turn: &str, call: &str| {
        json!({
            "host_id": "host",
            "host_incarnation": "inc",
            "agent_id": "router-agent",
            "session_id": "router",
            "turn_id": turn,
            "call_id": call
        })
    };
    let u1 = "eeee5555eeee5555eeee5555eeee5555";
    db.submit(u1, "[Project: r3h1]\nBuild module").unwrap();
    db.claim(&rt("t1", "cl"), 8).unwrap();
    let tk = db
        .create_task(
            "Module",
            "build",
            &json!([]),
            "r3h1",
            &db.source(&rt("t1", "tk"), u1).unwrap(),
            "todo",
        )
        .unwrap();
    let tid = tk["id"].as_str().unwrap();
    let asg = db
        .create_assignment(
            tid,
            "w-prof",
            &db.source(&rt("t1", "asg"), u1).unwrap(),
            "initial",
        )
        .unwrap();
    let aid = asg["id"].as_str().unwrap();
    let ce = db.claim_effect("own").unwrap();
    db.bind_assignment(aid, "ws-r3h1", ce["id"].as_str(), Some("own"))
        .unwrap();
    let s1 = db.claim_effect("own").unwrap();
    let s1_id = s1["id"].as_str().unwrap();
    let s1_hreq = s1["payload"]["host_request_id"].as_str().unwrap();
    db.finish_effect(s1_id, "own", "sent", &json!({})).unwrap();
    let b1 = db.report_binding(aid, s1_hreq).unwrap();
    assert_eq!(b1["send_id"], s1_id);

    // Queue newer dispatch S2(pending)
    db.queue_send(
        aid,
        "Follow-up S2",
        &db.source(&rt("t1", "s2"), u1).unwrap(),
    )
    .unwrap();
    db.reply_and_finish(
        &rt("t1", "fin"),
        u1,
        "Queued S2",
        "ack",
        Some(tid),
        None,
        None,
    )
    .unwrap();

    // 1. Late ready report from superseded Turn T1 (send_id = S1)
    let r_late_ready = db
        .add_report(
            "ws-r3h1",
            "wt-1",
            "c-late-ready",
            "ready",
            "Late ready from S1",
            &json!([]),
            None,
            &b1,
            true,
        )
        .unwrap();
    let r_late_ready_id = r_late_ready["id"].as_str().unwrap();
    assert_eq!(r_late_ready["current"], false);
    assert_eq!(db.get_report(r_late_ready_id).unwrap()["current"], false);
    assert!(!db.report_current(r_late_ready_id).unwrap());
    // Duplicate replay with identical (session_id, turn_id, call_id) MUST still return current == false!
    let r_late_ready_dup = db
        .add_report(
            "ws-r3h1",
            "wt-1",
            "c-late-ready",
            "ready",
            "Late ready from S1",
            &json!([]),
            None,
            &b1,
            true,
        )
        .unwrap();
    assert_eq!(r_late_ready_dup["duplicate"], true);
    assert_eq!(r_late_ready_dup["current"], false);

    // 2. Late paused report from superseded Turn T1 (send_id = S1)
    let r_late_paused = db
        .add_report_with_waiting(
            "ws-r3h1",
            "wt-1",
            "c-late-paused",
            "paused",
            "Late paused from S1",
            &json!([]),
            None,
            Some("coordinator"),
            &b1,
            true,
        )
        .unwrap();
    let r_late_paused_id = r_late_paused["id"].as_str().unwrap();
    assert_eq!(r_late_paused["current"], false);
    assert_eq!(db.get_report(r_late_paused_id).unwrap()["current"], false);
    assert!(!db.report_current(r_late_paused_id).unwrap());

    let ui = ReadOnlyLedger::open(&path).unwrap();
    let dossier = ui.board_task_detail(tid).unwrap().unwrap();
    for rid in [r_late_ready_id, r_late_paused_id] {
        let row = dossier.reports.iter().find(|r| r.id == rid).unwrap();
        assert!(
            !row.current,
            "H1: {rid} must stay current=false on readback"
        );
        assert!(!row.approvable);
    }

    // 3. Even if late paused report is enqueued & claimed, queue_clarify_send MUST reject it!
    db.enqueue_report(r_late_paused_id, "late paused", Some(u1), Some(tid))
        .unwrap();
    db.claim(&rt("t2", "cl"), 8).unwrap();
    assert!(
        db.queue_clarify_send(aid, r_late_paused_id, "try clarify", &rt("t2", "clar"))
            .is_err(),
        "H1: superseded late paused report must not trigger clarify"
    );
    db.finish(&rt("t2", "fin"), &format!("report-{r_late_paused_id}"))
        .unwrap();

    // 4. Sidebar flow_threads must NOT be polluted into 'paused' by late paused from S1!
    let wf = ui.thread_workflow_detail("project:r3h1").unwrap().unwrap();
    let exec = wf.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute)
        .unwrap();
    assert_eq!(exec.status, "queued");
    let thread = ui
        .flow_threads()
        .unwrap()
        .into_iter()
        .find(|t| t.id == "project:r3h1")
        .unwrap();
    assert_ne!(
        thread.status, "paused",
        "H1: sidebar must not be polluted by superseded late paused report"
    );
    assert!(thread.active);

    // 5. Advance S2 to dispatching -> finish_effect('done', rejected): superseded Rlate MUST stay current=false everywhere!
    let s2_claimed = loop {
        let eff = db.claim_effect("own").unwrap();
        assert!(!eff.is_null(), "expected S2 effect");
        if eff["kind"] == "send" {
            break eff;
        }
        db.finish_effect(eff["id"].as_str().unwrap(), "own", "done", &json!({}))
            .unwrap();
    };
    db.finish_effect(
        s2_claimed["id"].as_str().unwrap(),
        "own",
        "done",
        &json!({"rejected": "Host busy"}),
    )
    .unwrap();
    assert_eq!(db.get_report(r_late_ready_id).unwrap()["current"], false);
    assert!(!db.report_current(r_late_ready_id).unwrap());
    let r_late_ready_dup2 = db
        .add_report(
            "ws-r3h1",
            "wt-1",
            "c-late-ready",
            "ready",
            "Late ready from S1",
            &json!([]),
            None,
            &b1,
            true,
        )
        .unwrap();
    assert_eq!(r_late_ready_dup2["duplicate"], true);
    assert_eq!(r_late_ready_dup2["current"], false);
    let dossier_rej = ui.board_task_detail(tid).unwrap().unwrap();
    for rid in [r_late_ready_id, r_late_paused_id] {
        assert!(
            !dossier_rej
                .reports
                .iter()
                .find(|r| r.id == rid)
                .unwrap()
                .current
        );
    }
    let wf_rej = ui.thread_workflow_detail("project:r3h1").unwrap().unwrap();
    for rid in [r_late_ready_id, r_late_paused_id] {
        assert!(!wf_rej.reports.iter().find(|r| r.id == rid).unwrap().current);
    }
    let exec_rej = wf_rej.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute)
        .unwrap();
    assert_eq!(exec_rej.status, "blocked");
    let thread_rej = ui
        .flow_threads()
        .unwrap()
        .into_iter()
        .find(|t| t.id == "project:r3h1")
        .unwrap();
    assert_eq!(thread_rej.status, "blocked");
    assert!(!thread_rej.active);
}

#[test]
fn v12_audit3_m3_followup_pending_dispatching_waiting_turn_lifecycle() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();

    let rt = |turn: &str, call: &str| {
        json!({
            "host_id": "host",
            "host_incarnation": "inc",
            "agent_id": "router-agent",
            "session_id": "router",
            "turn_id": turn,
            "call_id": call
        })
    };
    let u1 = "ffff6666ffff6666ffff6666ffff6666";
    let u2 = "77778888777788887777888877778888";

    // Run #1: S1 sent and bound to wt-1 (actively running, outcome = NULL)
    db.submit(u1, "[Project: r3m3]\nStart long job").unwrap();
    db.claim(&rt("t1", "cl"), 8).unwrap();
    let tk = db
        .create_task(
            "LongJob",
            "run long job",
            &json!([]),
            "r3m3",
            &db.source(&rt("t1", "tk"), u1).unwrap(),
            "todo",
        )
        .unwrap();
    let tid = tk["id"].as_str().unwrap();
    let asg = db
        .create_assignment(
            tid,
            "w-prof",
            &db.source(&rt("t1", "asg"), u1).unwrap(),
            "step 1",
        )
        .unwrap();
    let aid = asg["id"].as_str().unwrap();
    let ce = db.claim_effect("own").unwrap();
    db.bind_assignment(aid, "ws-r3m3", ce["id"].as_str(), Some("own"))
        .unwrap();
    let s1 = db.claim_effect("own").unwrap();
    let s1_id = s1["id"].as_str().unwrap();
    let s1_hreq = s1["payload"]["host_request_id"].as_str().unwrap();
    db.finish_effect(s1_id, "own", "sent", &json!({})).unwrap();
    db.record_send_turn_binding(s1_id, aid, "ws-r3m3", Some(s1_hreq), "wt-1")
        .unwrap();
    db.reply_and_finish(
        &rt("t1", "fin"),
        u1,
        "Started",
        "ack",
        Some(tid),
        None,
        None,
    )
    .unwrap();

    // Run #2: queue follow-up S2 (pending -> dispatching -> sent unbound -> bound wt-2)
    db.submit(u2, "[Project: r3m3]\nFollow-up step 2").unwrap();
    db.claim(&rt("t2", "cl"), 8).unwrap();
    let s2 = db
        .queue_send(aid, "step 2", &db.source(&rt("t2", "s2"), u2).unwrap())
        .unwrap();
    let s2_id = s2["id"].as_str().unwrap();
    let s2_hreq = s2["payload"]["host_request_id"].as_str().unwrap();
    db.reply_and_finish(
        &rt("t2", "fin"),
        u2,
        "Queued step 2",
        "ack",
        Some(tid),
        None,
        None,
    )
    .unwrap();

    let ui = ReadOnlyLedger::open(&path).unwrap();
    let check_queued_stage = |expected_badge: &str| {
        let wf = ui.thread_workflow_detail("project:r3m3").unwrap().unwrap();
        assert_eq!(wf.runs.len(), 2);
        // Run #1 stays honestly running on wt-1 (not prematurely superseded!)
        let r1_exec = wf.runs[0]
            .steps
            .iter()
            .find(|s| s.stage == StepStage::Execute)
            .unwrap();
        assert_eq!(r1_exec.status, "running");
        assert_eq!(r1_exec.run_turn_id.as_deref(), Some("wt-1"));
        // Run #2 is queued with exact phase badge and NO borrowed turn_id!
        let r2_exec = wf.runs[1]
            .steps
            .iter()
            .find(|s| s.stage == StepStage::Execute)
            .unwrap();
        assert_eq!(r2_exec.status, "queued");
        assert_eq!(r2_exec.badge.as_deref(), Some(expected_badge));
        assert_eq!(r2_exec.run_turn_id, None);
        assert_eq!(wf.runs[1].rollup.queued, 1);
        assert_eq!(wf.runs[1].rollup.running, 0);
    };

    // Stage 1: S2 = pending -> queued_effect
    check_queued_stage("queued_effect");

    // Stage 2: S2 = dispatching -> dispatching
    let claimed_s2 = db.claim_effect("own").unwrap();
    assert_eq!(claimed_s2["id"], s2_id);
    check_queued_stage("dispatching");

    // Stage 3: S2 = sent (accepted by Host, wt-1 still running, wt-2 not bound yet) -> waiting_turn
    db.finish_effect(s2_id, "own", "sent", &json!({})).unwrap();
    check_queued_stage("waiting_turn");

    // Stage 3.5: wt-1 settles completed, S2 NOT yet bound to wt-2 -> Run #1 ended, Run #2 STAYS queued/waiting_turn!
    db.record_send_turn_settlement("ws-r3m3", "wt-1", &[s1_hreq.to_owned()], "completed", 4000)
        .unwrap();
    let wf_s35 = ui.thread_workflow_detail("project:r3m3").unwrap().unwrap();
    let r1_s35 = wf_s35.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute)
        .unwrap();
    assert_ne!(r1_s35.status, "running");
    let r2_s35 = wf_s35.runs[1]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute)
        .unwrap();
    assert_eq!(r2_s35.status, "queued");
    assert_eq!(r2_s35.badge.as_deref(), Some("waiting_turn"));
    assert_eq!(r2_s35.run_turn_id, None);
    assert_eq!(wf_s35.runs[1].rollup.running, 0);
    assert_eq!(wf_s35.runs[1].rollup.queued, 1);

    // Stage 4: S2 binds wt-2 -> Run #2 transitions to running on wt-2!
    db.record_send_turn_binding(s2_id, aid, "ws-r3m3", Some(s2_hreq), "wt-2")
        .unwrap();
    let wf_final = ui.thread_workflow_detail("project:r3m3").unwrap().unwrap();
    let r1_final = wf_final.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute)
        .unwrap();
    assert_eq!(r1_final.status, "ended");
    let r2_final = wf_final.runs[1]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute)
        .unwrap();
    assert_eq!(r2_final.status, "running");
    assert_eq!(r2_final.badge.as_deref(), Some("dispatched"));
    assert_eq!(r2_final.run_turn_id.as_deref(), Some("wt-2"));
    assert_eq!(wf_final.runs[1].rollup.running, 1);
    assert_eq!(wf_final.runs[1].rollup.queued, 0);
}

#[test]
fn v122_peer_ready_inherits_only_unsuperseded_project_send() {
    for case in [
        "approve",
        "paused",
        "cross-project",
        "revision",
        "newer",
        "rejected",
        "no-send",
        "retired",
        "rotated",
        "cancelled",
        "replacement",
    ] {
        let dir = tempdir().unwrap();
        let path = dir.path().join("ledger");
        let db = Store::open(&path).unwrap();
        db.bind_router("router").unwrap();
        db.submit(U, "[Project: peer-test]\nBuild and test")
            .unwrap();
        db.claim(&ctx("claim"), 8).unwrap();
        let src = |call: &str| db.source(&ctx(call), U).unwrap();
        let make = |sid: &str| {
            let task = db
                .create_task(
                    sid,
                    "goal",
                    &json!([]),
                    "peer-test",
                    &src(&format!("t-{sid}")),
                    "todo",
                )
                .unwrap();
            let tid = task["id"].as_str().unwrap();
            let a = db
                .create_assignment(tid, "worker", &src(&format!("a-{sid}")), "work")
                .unwrap();
            let aid = a["id"].as_str().unwrap();
            let ce = db.claim_effect("own").unwrap();
            db.bind_assignment(aid, sid, ce["id"].as_str(), Some("own"))
                .unwrap();
            let se = db.claim_effect("own").unwrap();
            db.finish_effect(se["id"].as_str().unwrap(), "own", "sent", &json!({}))
                .unwrap();
            (tid.to_owned(), aid.to_owned(), se)
        };
        let (sender, from, _) = make("worker-a");
        let (tid, aid, formal) = make("worker-c");
        db.send_peer_message(
            &from,
            &aid,
            "test now",
            "note",
            None,
            Some(U),
            "worker-a",
            "turn-a",
            "peer",
        )
        .unwrap();
        let peer = db.claim_effect("own").unwrap();
        let mid = peer["payload"]["host_request_id"].as_str().unwrap();
        db.finish_effect(peer["id"].as_str().unwrap(), "own", "sent", &json!({}))
            .unwrap();
        // Simulate a lifecycle change after history resolution but before the
        // report transaction. The old binding must not confer authority.
        let observed = db.report_binding(&aid, mid).unwrap();
        assert_eq!(observed["send_id"], formal["id"]);
        let pm_id = peer["payload"]["peer_message_id"].as_str().unwrap();
        assert!(db.validate_peer_delivery(pm_id).is_ok());
        match case {
            "retired" | "replacement" => {
                db.transition_assignment(&from, "ended", &src("retire"))
                    .unwrap();
                if case == "replacement" {
                    db.create_assignment(&sender, "worker", &src("replacement"), "continue")
                        .unwrap();
                }
            }
            "rotated" => {
                Connection::open(&path)
                    .unwrap()
                    .execute(
                        "UPDATE assignments SET session_id='rotated-a' WHERE id=?",
                        [&from],
                    )
                    .unwrap();
            }
            "cancelled" => {
                // Isolate task liveness from the revision and assignment fences.
                Connection::open(&path)
                    .unwrap()
                    .execute("UPDATE tasks SET status='cancelled' WHERE id=?", [&sender])
                    .unwrap();
                assert_eq!(db.task_revision(&sender).unwrap(), 1);
            }

            "cross-project" => {
                db.update_task(&sender, &json!({"scope":"other-project"}), &src("move"))
                    .unwrap();
            }
            "revision" => {
                db.update_task(&tid, &json!({"goal":"new goal"}), &src("update"))
                    .unwrap();
            }
            "newer" | "rejected" => {
                db.queue_send(&aid, "new request", &src("resend")).unwrap();
                assert!(db.report_binding(&aid, mid).unwrap().is_null());
                let send = db.claim_effect("own").unwrap();
                if case == "newer" {
                    db.finish_effect(send["id"].as_str().unwrap(), "own", "sent", &json!({}))
                        .unwrap();
                } else {
                    db.finish_effect(
                        send["id"].as_str().unwrap(),
                        "own",
                        "done",
                        &json!({"rejected":"busy"}),
                    )
                    .unwrap();
                }
            }
            "no-send" => {
                Connection::open(&path)
                    .unwrap()
                    .execute(
                        "UPDATE effects SET state='done' WHERE id=?",
                        [formal["id"].as_str().unwrap()],
                    )
                    .unwrap();
            }
            _ => {}
        }
        let binding = db.report_binding(&aid, mid).unwrap();
        let expected = matches!(case, "approve" | "paused");
        if expected {
            assert_eq!(
                binding,
                json!({"send_id":formal["id"],"revision":1,"source_message_id":U,"host_request_id":mid,"origin_kind":"peer"})
            );
        } else {
            assert!(binding.is_null(), "{case}: {binding}");
        }
        if matches!(
            case,
            "retired" | "rotated" | "cancelled" | "replacement" | "cross-project" | "revision"
        ) {
            assert!(db.validate_peer_delivery(pm_id).is_err(), "{case}");
        }
        let report = db
            .add_report(
                "worker-c",
                "peer-turn",
                "report",
                if case == "paused" { "paused" } else { "ready" },
                "test result",
                &json!([]),
                None,
                &observed,
                true,
            )
            .unwrap();
        assert_eq!(report["current"], expected, "{case}");
        if case == "approve" {
            assert_eq!(db.get_task(&tid).unwrap()["status"], "review");
            db.approve_task_ui(&tid, 1).unwrap();
            assert_eq!(db.get_task(&tid).unwrap()["status"], "done");
        } else if case == "paused" {
            assert_eq!(db.get_task(&tid).unwrap()["blocked_reason"], "test result");
        } else {
            assert!(db.approve_task_ui(&tid, 1).is_err());
            assert_ne!(db.get_task(&tid).unwrap()["status"], "review");
            let rid = report["id"].as_str().unwrap();
            assert!(!db.report_current(rid).unwrap());
            assert_eq!(db.get_report(rid).unwrap()["summary"], "test result");
            assert!(db.report_provenance(rid).unwrap()["send_id"].is_null());
            assert!(
                ReadOnlyLedger::open(&path)
                    .unwrap()
                    .board_task_detail(&tid)
                    .unwrap()
                    .unwrap()
                    .reports
                    .iter()
                    .all(|r| !r.approvable)
            );
            if matches!(case, "newer" | "rejected" | "no-send") {
                let unverified = db
                    .send_peer_message(
                        &aid,
                        &from,
                        "unverified",
                        "note",
                        None,
                        None,
                        "worker-c",
                        "turn-u",
                        "note",
                    )
                    .unwrap();
                assert!(unverified["run_request_id"].is_null(), "{case}");
                let correlated = db
                    .send_peer_message(
                        &aid,
                        &from,
                        "reply",
                        "reply",
                        Some(pm_id),
                        None,
                        "worker-c",
                        "turn-u",
                        "reply",
                    )
                    .unwrap();
                assert_eq!(correlated["run_request_id"], U);
            }
        }
    }
}

#[test]
fn v122_cancelled_rollup_and_single_snapshot_projections() {
    let d = tempdir().unwrap();
    let path = d.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();
    db.submit(U, "[Project: cancel-me]\nBuild").unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    let src = |call| db.source(&ctx(call), U).unwrap();
    let t = db
        .create_task(
            "Build",
            "goal",
            &json!([]),
            "cancel-me",
            &src("task"),
            "todo",
        )
        .unwrap();
    let tid = t["id"].as_str().unwrap();
    db.create_assignment(tid, "worker", &src("assign"), "build")
        .unwrap();
    db.reply_and_finish(&ctx("finish"), U, "Assigned", "ack", Some(tid), None, None)
        .unwrap();
    db.cancel_task_ui(tid, Some(1), None).unwrap();
    db.submit(V, "Another question").unwrap();
    db.wal_checkpoint_passive().unwrap();
    let ui = ReadOnlyLedger::open(&path).unwrap();
    let all = ui.all_project_task_counts().unwrap();
    assert_eq!(
        json!(all["cancel-me"]),
        json!(
            ui.board_snapshot(Some("cancel-me"), None, 10)
                .unwrap()
                .counts
        )
    );
    let id = "project:cancel-me";
    let (threads, detail) = ui.flow_threads_and_detail(false, Some(id)).unwrap();
    assert_eq!(threads, ui.flow_threads().unwrap());
    assert_eq!(json!(detail), json!(ui.thread_workflow_detail(id).unwrap()));
    let detail = detail.unwrap();
    let run = &detail.runs[0];
    assert_eq!(run.status, "cancelled");
    assert_eq!(run.rollup.cancelled, 1);
    assert_eq!(run.rollup.failed, 0);
    assert_eq!(
        run.steps
            .iter()
            .find(|r| r.stage == StepStage::Execute)
            .unwrap()
            .status,
        "cancelled"
    );
    let (_, fallback) = ui.flow_threads_and_detail(false, Some("missing")).unwrap();
    assert_eq!(fallback.unwrap().thread.latest_request_id, V);
    let recall = Recall::open(&path).unwrap();
    recall.warm_public(&db).unwrap();
    assert!(
        !recall.search_public(&db, "Another question", 5).unwrap()["items"]
            .as_array()
            .unwrap()
            .is_empty()
    );
}

#[test]
fn v122_ipc_handler_limit_returns_busy_frame() {
    let d = tempdir().unwrap();
    let path = d.path().join("ledger");
    let db = Store::open(&path).unwrap();
    use std::{
        sync::Barrier,
        thread,
        time::{Duration, Instant},
    };
    let gate = Arc::new(Barrier::new(33));
    let server = ChatIpcServer::start(
        db,
        Arc::new(Backend(AtomicUsize::new(0), Some(gate.clone()))),
    )
    .unwrap();
    let client = ChatClient::new(&path);
    let requests: Vec<_> = (0..32)
        .map(|_| {
            let c = client.clone();
            thread::spawn(move || c.status())
        })
        .collect();
    gate.wait();
    let start = Instant::now();
    let burst: Vec<_> = (0..16)
        .map(|_| {
            let c = client.clone();
            thread::spawn(move || c.status())
        })
        .collect();
    let results: Vec<_> = burst.into_iter().map(|h| h.join().unwrap()).collect();
    let elapsed = start.elapsed();
    let large = client.submit(U, &"x".repeat(1536 * 1024));
    gate.wait();
    for h in requests {
        assert_eq!(h.join().unwrap().unwrap()["router"], "ok");
    }
    for result in results.into_iter().chain([large]) {
        assert_eq!(
            result.unwrap_err(),
            "chat IPC busy: concurrent handler limit reached"
        );
    }
    assert!(
        elapsed < Duration::from_millis(800),
        "busy replies serialized: {elapsed:?}"
    );
    drop(server);
}

#[test]
fn v122_ipc_slow_clients_do_not_block_accept_or_shutdown() {
    use std::time::{Duration, Instant};
    let d = tempdir().unwrap();
    let path = d.path().join("ledger");
    let db = Store::open(&path).unwrap();
    let server = ChatIpcServer::start(db, Arc::new(Backend::default())).unwrap();
    let desc: Value =
        serde_json::from_slice(&fs::read(d.path().join("ledger.chat.json")).unwrap()).unwrap();
    let port = desc["port"].as_u64().unwrap() as u16;
    let sockets: Vec<_> = (0..48)
        .map(|_| std::net::TcpStream::connect(("127.0.0.1", port)).unwrap())
        .collect();
    let start = Instant::now();
    assert!(
        ChatClient::new(&path)
            .status()
            .unwrap_err()
            .contains("chat IPC busy")
    );
    drop(server);
    assert!(start.elapsed() < Duration::from_millis(900));
    assert!(!d.path().join("ledger.chat.json").exists());
    drop(sockets);
}

#[test]
fn v122_direct_reports_are_evidence_only_and_keep_original_receipts() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.submit(U, "[Project: isolate]\nBuild").unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    let src = |call: &str| db.source(&ctx(call), U).unwrap();
    let t = db
        .create_task("Build", "goal", &json!([]), "isolate", &src("task"), "todo")
        .unwrap();
    let tid = t["id"].as_str().unwrap();
    let a = db
        .create_assignment(tid, "worker", &src("assign"), "build")
        .unwrap();
    let aid = a["id"].as_str().unwrap();
    let ce = db.claim_effect("o").unwrap();
    db.bind_assignment(aid, "old", ce["id"].as_str(), Some("o"))
        .unwrap();
    let formal = db.claim_effect("o").unwrap();
    db.finish_effect(formal["id"].as_str().unwrap(), "o", "sent", &json!({}))
        .unwrap();
    let binding = db
        .report_binding(aid, formal["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    db.register_direct_message("dm", "worker", aid, Some("old"), "check", None)
        .unwrap();
    let src =
        json!({"session_id":"old","turn_id":"direct","call_id":"dm","direct_message_id":"dm"});
    let queued = db
        .queue_direct_worker_send("dm", aid, "check", &src)
        .unwrap();
    let eff = db.claim_effect("o").unwrap();
    db.finish_effect(eff["id"].as_str().unwrap(), "o", "sent", &json!({}))
        .unwrap();
    let direct = db
        .report_binding(aid, queued["host_request_id"].as_str().unwrap())
        .unwrap();
    assert_eq!(direct["source_message_id"], "direct:dm");
    assert!(direct["send_id"].is_null());
    for kind in ["ready", "paused", "failed"] {
        let report = db
            .add_report(
                "old",
                "direct-turn",
                kind,
                kind,
                "evidence",
                &json!([]),
                None,
                &direct,
                true,
            )
            .unwrap();
        assert_eq!(report["current"], false);
        assert!(!db.report_current(report["id"].as_str().unwrap()).unwrap());
        let t = db.get_task(tid).unwrap();
        assert_eq!(t["status"], "in_progress");
        assert!(t["blocked_reason"].is_null());
        assert!(db.approve_task_ui(tid, 1).is_err());
    }
    let ready = db
        .add_report(
            "old",
            "formal",
            "ready",
            "ready",
            "deliver",
            &json!([]),
            None,
            &binding,
            true,
        )
        .unwrap();
    let later = db
        .add_report(
            "old",
            "direct-turn",
            "late",
            "ready",
            "late evidence",
            &json!([]),
            None,
            &direct,
            true,
        )
        .unwrap();
    let dossier = ReadOnlyLedger::open(&path)
        .unwrap()
        .board_task_detail(tid)
        .unwrap()
        .unwrap();
    assert_eq!(dossier.reports.len(), 5);
    for r in dossier.reports {
        assert_eq!(r.approvable, ready["id"] == r.id);
        assert_eq!(r.current, ready["id"] == r.id);
    }
    assert!(
        db.approve_task_with_report(tid, 1, later["id"].as_str())
            .is_err()
    );
    assert_eq!(
        db.approve_task_ui(tid, 1).unwrap()["approved_report_id"],
        ready["id"]
    );
    assert!(
        db.complete_direct_worker("dm", "answered", Some("receipt"), Some("direct-turn"), None)
            .unwrap()
    );
    assert_eq!(
        db.all(
            "SELECT reply_text FROM agent_direct_messages WHERE id='dm'",
            []
        )
        .unwrap()[0]["reply_text"],
        "receipt"
    );
}

#[test]
fn v122_rotation_preserves_run_sessions_and_rejects_stale_direct_enqueue() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.submit(U, "[Project: rotate]\nFirst").unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    let t = db
        .create_task(
            "Build",
            "goal",
            &json!([]),
            "rotate",
            &db.source(&ctx("task"), U).unwrap(),
            "todo",
        )
        .unwrap();
    let tid = t["id"].as_str().unwrap();
    let a = db
        .create_assignment(tid, "worker", &db.source(&ctx("a"), U).unwrap(), "build")
        .unwrap();
    let aid = a["id"].as_str().unwrap();
    let ce = db.claim_effect("o").unwrap();
    db.bind_assignment(aid, "sB", ce["id"].as_str(), Some("o"))
        .unwrap();
    let accept = || {
        let se = db.claim_effect("o").unwrap();
        db.finish_effect(se["id"].as_str().unwrap(), "o", "sent", &json!({}))
            .unwrap();
        se["payload"]["host_request_id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let first = accept();
    assert_eq!(
        db.record_send_turn_settlement("sB", "tb", &[first], "completed", 0)
            .unwrap(),
        1
    );
    db.reply_and_finish(&ctx("ack"), U, "ok", "ack", Some(tid), None, None)
        .unwrap();
    db.register_direct_message("dm", "worker", aid, Some("sB"), "check", None)
        .unwrap();
    // Deterministic stale read: registration captured sB, but the enqueue sees newB.
    let conn = Connection::open(&path).unwrap();
    conn.execute("UPDATE assignments SET session_id='newB' WHERE id=?", [aid])
        .unwrap();
    assert!(
        db.queue_direct_worker_send(
            "dm",
            aid,
            "check",
            &json!({"session_id":"sB","turn_id":"direct","call_id":"dm","direct_message_id":"dm"})
        )
        .is_err()
    );
    assert!(
        db.register_direct_message("late", "worker", aid, Some("sB"), "check", None)
            .is_err()
    );
    assert!(db.claim_effect("o").unwrap().is_null());
    db.update_direct_message("dm", "failed", Some("session changed"))
        .unwrap();
    db.submit(V, "[Project: rotate]\nSecond").unwrap();
    db.claim(&ctx("claim2"), 8).unwrap();
    db.queue_send(aid, "follow-up", &db.source(&ctx("next"), V).unwrap())
        .unwrap();
    let _ = accept();
    let detail = ReadOnlyLedger::open(&path)
        .unwrap()
        .thread_workflow_detail("project:rotate")
        .unwrap()
        .unwrap();
    let exec = |mid: &str| {
        detail
            .runs
            .iter()
            .find(|r| r.request_id == mid)
            .unwrap()
            .steps
            .iter()
            .find(|s| s.stage == StepStage::Execute)
            .unwrap()
    };
    assert_eq!(exec(U).target_ref.as_deref(), Some("sB"));
    assert_eq!(exec(U).run_turn_id.as_deref(), Some("tb"));
    assert_eq!(exec(V).target_ref.as_deref(), Some("newB"));
    assert_eq!(exec(V).status, "running");
    assert!(exec(V).run_turn_id.is_none());
}

fn seed_bound_worker(db: &Store, sid: &str) -> (String, Value) {
    let src = |call: &str| db.source(&ctx(&format!("{sid}-{call}")), U).unwrap();
    let task = db
        .create_task(sid, "build", &json!([]), "rotation", &src("task"), "todo")
        .unwrap();
    let assignment = db
        .create_assignment(
            task["id"].as_str().unwrap(),
            "worker",
            &src("assign"),
            "build",
        )
        .unwrap();
    let aid = assignment["id"].as_str().unwrap();
    let create = db.claim_effect("seed").unwrap();
    db.bind_assignment(aid, sid, create["id"].as_str(), Some("seed"))
        .unwrap();
    let send = db.claim_effect("seed").unwrap();
    let id = send["id"].as_str().unwrap();
    db.finish_effect(id, "seed", "sent", &json!({})).unwrap();
    db.record_send_turn_binding(
        id,
        aid,
        sid,
        send["payload"]["host_request_id"].as_str(),
        "tb",
    )
    .unwrap();
    (aid.to_owned(), send)
}

#[test]
fn v122_last_direct_is_scoped_to_rotated_worker_session() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.submit(U, "[Project: rotation]\nBuild").unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    let (aid, send) = seed_bound_worker(&db, "sB");
    let assignment = db.get_assignment(&aid).unwrap();
    let tid = assignment["task_id"].as_str().unwrap();
    let ui = ReadOnlyLedger::open(&path).unwrap();
    let worker = || {
        ui.board_task_detail(tid)
            .unwrap()
            .unwrap()
            .assignment
            .unwrap()
    };
    let answer = |id: &str, sid: &str, reply: &str| {
        db.register_direct_message(id, "worker", &aid, Some(sid), "check", None)
            .unwrap();
        db.update_direct_message(id, "direct", None).unwrap();
        assert!(
            db.complete_direct_worker(id, "answered", Some(reply), Some(id), None)
                .unwrap()
        );
    };
    answer("old-dm", "sB", "old reply");
    assert_eq!(
        worker().last_direct.unwrap().reply_text.as_deref(),
        Some("old reply")
    );
    assert_eq!(
        db.record_send_turn_settlement("sB", "tb", &[], "completed", 0)
            .unwrap(),
        1
    );
    db.rotate_worker(&aid, "sB", send["id"].as_str()).unwrap();
    let create = db.claim_effect("seed").unwrap();
    db.bind_assignment(&aid, "newB", create["id"].as_str(), Some("seed"))
        .unwrap();
    let current = worker();
    assert_eq!(current.session_id.as_deref(), Some("newB"));
    assert!(current.last_direct.is_none());
    db.register_direct_message("legacy", "worker", &aid, None, "legacy check", None)
        .unwrap();
    assert_eq!(worker().last_direct.unwrap().id, "legacy");
    answer("new-dm", "newB", "new reply");
    let latest = worker().last_direct.unwrap();
    assert_eq!(latest.session_id.as_deref(), Some("newB"));
    assert_eq!(latest.reply_text.as_deref(), Some("new reply"));
}

#[test]
fn v122_peer_terminal_report_never_settles_formal_turn_for_rotation() {
    for kind in ["ready", "paused", "failed"] {
        let dir = tempdir().unwrap();
        let db = Store::open(dir.path().join("ledger")).unwrap();
        db.submit(U, "[Project: rotation]\nBuild").unwrap();
        db.claim(&ctx("claim"), 8).unwrap();
        let (sender, _) = seed_bound_worker(&db, "sA");
        let (aid, formal) = seed_bound_worker(&db, "sB");
        db.send_peer_message(
            &sender,
            &aid,
            "handoff",
            "note",
            None,
            Some(U),
            "sA",
            "ta",
            "handoff",
        )
        .unwrap();
        let peer = db.claim_effect("seed").unwrap();
        db.finish_effect(peer["id"].as_str().unwrap(), "seed", "sent", &json!({}))
            .unwrap();
        let binding = db
            .report_binding(&aid, peer["payload"]["host_request_id"].as_str().unwrap())
            .unwrap();
        assert_eq!(binding["send_id"], formal["id"]);
        let report = db
            .add_report(
                "sB",
                "peerTurn",
                "report",
                kind,
                "peer evidence",
                &json!([]),
                None,
                &binding,
                true,
            )
            .unwrap();
        assert_eq!(report["current"], true);
        let notify = db.claim_effect("seed").unwrap();
        assert_eq!(notify["kind"], "notify");
        db.finish_effect(notify["id"].as_str().unwrap(), "seed", "done", &json!({}))
            .unwrap();
        let rotate = || db.rotate_worker(&aid, "sB", peer["id"].as_str());
        assert!(
            rotate().unwrap_err().contains("unsettled task send"),
            "{kind}"
        );
        assert_eq!(db.get_assignment(&aid).unwrap()["session_id"], "sB");
        let event =
            json!({"agent_id":"worker","session_id":"sB","turn_id":"tb","outcome":"completed"});
        // The persisted message.bound record identifies the formal turn.
        assert!(
            db.settle_worker_turn_and_enqueue_alerts(&event, &[])
                .unwrap()
        );
        rotate().unwrap();
        assert!(db.get_assignment(&aid).unwrap()["session_id"].is_null());
    }
}

#[test]
fn v122_settlement_and_alert_commit_atomically_before_rotation() {
    for outcome in ["failed", "cancelled", "completed"] {
        let dir = tempdir().unwrap();
        let path = dir.path().join("ledger");
        let db = Store::open(&path).unwrap();
        let rotator = Store::open(&path).unwrap();
        db.submit(U, "[Project: rotation]\nBuild").unwrap();
        db.claim(&ctx("claim"), 8).unwrap();
        let (aid, send) = seed_bound_worker(&db, "sB");
        let request = send["payload"]["host_request_id"]
            .as_str()
            .unwrap()
            .to_owned();
        let rotate = || rotator.rotate_worker(&aid, "sB", send["id"].as_str());
        let event = json!({"agent_id":"worker","session_id":"sB","turn_id":"tb","outcome":outcome});
        let settle =
            || db.settle_worker_turn_and_enqueue_alerts(&event, std::slice::from_ref(&request));
        assert!(rotate().unwrap_err().contains("unsettled task send"));
        // Abort the last write: a separate connection must still observe an
        // unsettled send and must not be able to rotate the session.
        db.with_db(|c| {
            c.execute_batch(
                "CREATE TEMP TRIGGER reject_alert BEFORE INSERT ON chat_messages
            WHEN NEW.kind='worker_alert' BEGIN SELECT RAISE(ABORT,'forced alert failure'); END;",
            )
            .map_err(|e| e.to_string())
        })
        .unwrap();
        assert!(settle().unwrap_err().contains("forced alert failure"));
        assert!(rotate().unwrap_err().contains("unsettled task send"));
        db.with_db(|c| {
            c.execute_batch("DROP TRIGGER reject_alert")
                .map_err(|e| e.to_string())
        })
        .unwrap();
        assert!(settle().unwrap());
        rotate().unwrap();
        assert!(!settle().unwrap());
        let rows = rotator
            .all(
                "SELECT text,reply_to,state,task_id FROM chat_messages WHERE kind='worker_alert'",
                [],
            )
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["state"], "pending");
        assert_eq!(rows[0]["reply_to"], U);
        let alert: Value = serde_json::from_str(rows[0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(alert["session_id"], "sB");
        assert_eq!(alert["turn_id"], "tb");
        assert_eq!(alert["send_id"], send["id"]);
        assert_eq!(alert["host_request_id"], request);
        assert_eq!(alert["assignment_id"], aid);
        assert_eq!(alert["outcome"], outcome);
        assert_eq!(alert["task_id"], rows[0]["task_id"]);
        assert_eq!(
            rotator
                .all(
                    "SELECT outcome FROM send_executions WHERE session_id='sB' AND turn_id='tb'",
                    []
                )
                .unwrap(),
            [json!({"outcome":outcome})]
        );
    }
}

#[test]
fn v123_public_quotes_inherit_thread_claim_and_run_labels() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();
    db.submit(U, "[Project: quotes]\nOriginal").unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    let mut parents = vec![(U.to_owned(), "input", "#U1")];
    for (kind, label) in [
        ("ack", "Router · Ack"),
        ("question", "Router · Decision"),
        ("answer", "Router · Final"),
    ] {
        let reply = db
            .reply(&ctx(kind), U, "quoted\n  text", kind, None, None, None)
            .unwrap();
        parents.push((reply["id"].as_str().unwrap().to_owned(), kind, label));
    }
    db.finish(&ctx("finish"), U).unwrap();
    for (i, (id, _, _)) in parents.iter().enumerate() {
        let mid = format!("{i:032x}");
        for _ in 0..2 {
            let row = db
                .submit_in_thread_reply(&mid, "Follow up", None, Some(id))
                .unwrap();
            assert_eq!(row["thread_id"], "project:quotes");
        }
        assert!(
            db.submit_in_thread_reply(
                &format!("{:032x}", 100 + i),
                "Follow up",
                Some("project:elsewhere"),
                Some(id)
            )
            .is_err()
        );
    }
    let batch = db.claim(&ctx("next"), 8).unwrap();
    assert_eq!(batch.len(), 4);
    let ui = ReadOnlyLedger::open(&path).unwrap();
    let page = ui.chat_page(None, None, 50).unwrap();
    let detail = ui
        .thread_workflow_detail("project:quotes")
        .unwrap()
        .unwrap();
    for (row, (id, kind, label)) in batch.iter().zip(parents) {
        assert_eq!(row["quoted"]["id"], id);
        assert_eq!(row["quoted"]["kind"], kind);
        assert_eq!(row["quoted"]["thread_id"], "project:quotes");
        let m = page.items.iter().find(|m| row["id"] == m.id).unwrap();
        assert_eq!(m.parent_kind.as_deref(), Some(kind));
        assert_eq!(m.thread_id.as_deref(), Some("project:quotes"));
        let run = detail.runs.iter().find(|r| r.request_id == m.id).unwrap();
        assert_eq!(run.reply_to.as_deref(), Some(id.as_str()));
        assert_eq!(run.reply_to_label.as_deref(), Some(label));
        if kind != "input" {
            assert_eq!(run.reply_to_preview.as_deref(), Some("quoted text"));
        }
        assert!(
            db.broadcast(
                &ctx("cross"),
                &json!({"scope":"elsewhere","prompt":"bad","source_message_id":m.id}),
                true
            )
            .is_err()
        );
    }
    db.enqueue_helper("helper-test", "private", U).unwrap();
    for id in ["report-helper-test", "missing"] {
        assert!(db.submit_in_thread_reply(V, "no", None, Some(id)).is_err());
    }
}

#[test]
fn v123_project_fanout_replay_and_review_isolation() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();
    db.submit(U, "[Project: rotation]\nBuild").unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    let (sender, _) = seed_bound_worker(&db, "sa");
    let group = |body: &str| {
        db.send_peer_with_mode(
            &sender,
            "peers",
            body,
            "note",
            None,
            Some(U),
            "sa",
            "ta",
            "all",
            "steer",
        )
    };
    assert!(group("hello").is_err());
    let (b, _) = seed_bound_worker(&db, "sb");
    let (review, formal) = seed_bound_worker(&db, "sc");
    let binding = db
        .report_binding(
            &review,
            formal["payload"]["host_request_id"].as_str().unwrap(),
        )
        .unwrap();
    db.add_report(
        "sc",
        "tb",
        "ready",
        "ready",
        "done",
        &json!([]),
        None,
        &binding,
        true,
    )
    .unwrap();
    let first = group("hello").unwrap();
    assert_eq!(first["sent"].as_array().unwrap().len(), 2);
    assert_eq!(group("hello").unwrap()["sent"], first["sent"]);
    assert!(group("changed").is_err());
    for pm in first["sent"].as_array().unwrap() {
        assert_ne!(pm["to_assignment_id"], sender);
        assert_eq!(
            db.get_effect(pm["effect_id"].as_str().unwrap()).unwrap()["payload"]["mode"],
            "steer"
        );
    }
    let args = json!({"scope":"rotation","prompt":"sync","mode":"steer","source_message_id":U});
    let out = db.broadcast(&ctx("group"), &args, true).unwrap();
    assert_eq!(out["sent"].as_array().unwrap().len(), 2);
    assert_eq!(out["skipped"][0]["assignment_id"], review);
    assert_eq!(out["skipped"][0]["reason"], "review");
    assert_eq!(
        db.broadcast(&ctx("group"), &args, true).unwrap()["sent"],
        out["sent"]
    );
    let detail = ReadOnlyLedger::open(&path)
        .unwrap()
        .thread_workflow_detail("project:rotation")
        .unwrap()
        .unwrap();
    let prompts: Vec<_> = detail.runs[0]
        .steps
        .iter()
        .filter(|s| s.target_kind == "broadcast")
        .collect();
    assert_eq!(prompts.len(), 2);
    assert!(
        prompts
            .iter()
            .any(|s| s.parent_executor_id.as_ref() == Some(&b)
                && s.direction.as_deref() == Some("in")
                && s.detail_text.as_deref() == Some("sync"))
    );
}

#[test]
fn v123_pause_resolves_on_report_formal_send_or_terminal_task() {
    for end in ["report", "send", "terminal"] {
        let dir = tempdir().unwrap();
        let path = dir.path().join("ledger");
        let db = Store::open(&path).unwrap();
        db.submit(U, "[Project: rotation]\nBuild").unwrap();
        db.claim(&ctx("claim"), 8).unwrap();
        let (aid, formal) = seed_bound_worker(&db, "worker");
        let binding = db
            .report_binding(&aid, formal["payload"]["host_request_id"].as_str().unwrap())
            .unwrap();
        let report = db
            .add_report(
                "worker",
                "tb",
                "p",
                "paused",
                "blocked",
                &json!([]),
                None,
                &binding,
                true,
            )
            .unwrap();
        let read = || {
            ReadOnlyLedger::open(&path)
                .unwrap()
                .thread_workflow_detail("project:rotation")
                .unwrap()
                .unwrap()
                .runs
                .remove(0)
        };
        let pause = || {
            read()
                .steps
                .into_iter()
                .find(|s| s.target_ref.as_deref() == report["id"].as_str())
                .unwrap()
        };
        assert!(!pause().resolved);
        match end {
            "report" => {
                db.add_report(
                    "worker",
                    "tc",
                    "r",
                    "progress",
                    "resumed",
                    &json!([]),
                    None,
                    &binding,
                    true,
                )
                .unwrap();
            }
            "send" => {
                db.queue_send(&aid, "continue", &db.source(&ctx("continue"), U).unwrap())
                    .unwrap();
            }
            _ => {
                let a = db.get_assignment(&aid).unwrap();
                db.update_task(
                    a["task_id"].as_str().unwrap(),
                    &json!({"status":"cancelled"}),
                    &db.source(&ctx("stop"), U).unwrap(),
                )
                .unwrap();
            }
        }
        assert!(pause().resolved, "{end}");
        assert_eq!(pause().status, "done");
        assert_eq!(read().rollup.paused, 0);
    }
}

#[test]
fn v123_peer_inbound_belongs_to_receivers_run() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.submit(U, "[Project: rotation]\nFirst").unwrap();
    db.submit(V, "[Project: rotation]\nSecond").unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    let (sender, _) = seed_bound_worker(&db, "sa");
    let task = db
        .create_task(
            "Receiver",
            "review",
            &json!([]),
            "rotation",
            &db.source(&ctx("task-v"), V).unwrap(),
            "todo",
        )
        .unwrap();
    let receiver = db
        .create_assignment(
            task["id"].as_str().unwrap(),
            "worker",
            &db.source(&ctx("assign-v"), V).unwrap(),
            "review",
        )
        .unwrap();
    let aid = receiver["id"].as_str().unwrap();
    let ce = db.claim_effect("seed").unwrap();
    db.bind_assignment(aid, "sb", ce["id"].as_str(), Some("seed"))
        .unwrap();
    let pm = db
        .send_peer_message(
            &sender,
            aid,
            "handoff",
            "note",
            None,
            Some(U),
            "sa",
            "ta",
            "handoff",
        )
        .unwrap();
    let detail = ReadOnlyLedger::open(&path)
        .unwrap()
        .thread_workflow_detail("project:rotation")
        .unwrap()
        .unwrap();
    assert_eq!(detail.runs.len(), 2);
    for (run, expected, parent) in [
        (&detail.runs[0], "out", sender.as_str()),
        (&detail.runs[1], "in", aid),
    ] {
        let steps: Vec<_> = run
            .steps
            .iter()
            .filter(|s| s.target_ref.as_deref() == pm["id"].as_str())
            .collect();
        assert_eq!(steps.len(), 1);
        assert_eq!(steps[0].direction.as_deref(), Some(expected));
        assert_eq!(steps[0].parent_executor_id.as_deref(), Some(parent));
    }
}

#[test]
fn v123_audit_quote_does_not_authorize_consulted_task_and_survives_promotion() {
    let dir = tempdir().unwrap();
    let db = Store::open(dir.path().join("ledger")).unwrap();
    db.bind_router("router").unwrap();
    let task = db
        .create_task("B", "consult", &json!([]), "B", &Value::Null, "todo")
        .unwrap();
    db.submit(U, "[Project: A]\nCompare with B").unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    let reply = db
        .reply_and_finish(
            &ctx("answer"),
            U,
            "[Project: B]\nStatus",
            "answer",
            task["id"].as_str(),
            None,
            None,
        )
        .unwrap();
    let pid = reply["id"].as_str();
    assert!(
        db.submit_in_thread_reply(V, "more", Some("project:B"), pid)
            .is_err()
    );
    let row = db.submit_in_thread_reply(V, "more", None, pid).unwrap();
    assert_eq!(row["thread_id"], "project:A");
    db.claim(&ctx("claim2"), 8).unwrap();
    assert!(
        db.broadcast(
            &ctx("bad"),
            &json!({"source_message_id":V,"scope":"B","prompt":"no"}),
            true
        )
        .is_err()
    );
    db.broadcast(
        &ctx("ok"),
        &json!({"source_message_id":V,"scope":"A","prompt":"yes"}),
        true,
    )
    .unwrap();
    let root = "10000000000000000000000000000000";
    let next = "20000000000000000000000000000000";
    db.submit(root, "adhoc").unwrap();
    assert!(
        db.submit_in_thread_reply(next, "more", Some(&format!("req:{U}")), Some(root))
            .is_err()
    );
    let first = db
        .submit_in_thread_reply(next, "more", None, Some(root))
        .unwrap();
    assert_eq!(first["thread_id"], format!("req:{root}"));
    db.promote_thread(&format!("req:{root}"), "promoted")
        .unwrap();
    let replay = db
        .submit_in_thread_reply(next, "more", None, Some(root))
        .unwrap();
    assert_eq!(first["seq"], replay["seq"]);
    assert_eq!(first["thread_id"], replay["thread_id"]);
    assert!(
        db.submit_in_thread_reply(next, "changed", None, Some(root))
            .is_err()
    );
}

fn claimed_pause(db: &Store, peer: bool) -> (String, String, Value) {
    db.bind_router("router").unwrap();
    db.submit(U, "[Project: rotation]\nProject").unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    let (a, formal) = seed_bound_worker(db, "sA");
    let (b, _) = seed_bound_worker(db, "sB");
    db.reply_and_finish(&ctx("ack"), U, "working", "ack", None, None, None)
        .unwrap();
    let trigger = if peer {
        db.send_peer_message(&b, &a, "check", "note", None, Some(U), "sB", "tb", "peer")
            .unwrap();
        let e = db.claim_effect("seed").unwrap();
        db.finish_effect(e["id"].as_str().unwrap(), "seed", "sent", &json!({}))
            .unwrap();
        e
    } else {
        formal.clone()
    };
    let binding = db
        .report_binding(&a, trigger["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    let origin = if peer { "peer" } else { "formal" };
    assert_eq!(binding["origin_kind"], origin);
    assert_eq!(binding["send_id"], formal["id"]);
    let rep = db
        .add_report(
            "sA",
            if peer { "peer-turn" } else { "tb" },
            "pause",
            "paused",
            "why?",
            &json!([]),
            None,
            &binding,
            true,
        )
        .unwrap();
    assert_eq!(rep["current"], true);
    let rid = rep["id"].as_str().unwrap().to_owned();
    assert_eq!(db.report_provenance(&rid).unwrap()["origin_kind"], origin);
    let notify = db.claim_effect("seed").unwrap();
    db.finish_effect(notify["id"].as_str().unwrap(), "seed", "done", &json!({}))
        .unwrap();
    let task = db.get_assignment(&a).unwrap();
    db.enqueue_report(&rid, "paused", Some(U), task["task_id"].as_str())
        .unwrap();
    db.claim(&ctx("claim-pause"), 8).unwrap();
    (a, rid, formal)
}

#[test]
fn v123_audit_peer_paused_is_current_without_coordination_authority() {
    let dir = tempdir().unwrap();
    let db = Store::open(dir.path().join("ledger")).unwrap();
    let (aid, rid, _) = claimed_pause(&db, true);
    assert!(
        db.queue_clarify_send(&aid, &rid, "go", &ctx("clarify"))
            .unwrap_err()
            .contains("peer")
    );
    assert!(
        db.broadcast(
            &ctx("broadcast"),
            &json!({"report_id":rid,"scope":"rotation","prompt":"go"}),
            true
        )
        .unwrap_err()
        .contains("peer")
    );
    assert!(db.claim_effect("seed").unwrap().is_null());
}

#[test]
fn v123_audit_worker_rotation_fences_claimed_helper_result() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    let (aid, rid, formal) = claimed_pause(&db, false);
    let conn = Connection::open(&path).unwrap();
    conn.execute("INSERT INTO chat_helpers(session_id,agent_id,message_id,source_message_id,member,state,created_at,paused_report_id) VALUES('h','helper','question',?,'reviewer','dispatched',1,?)",[U,rid.as_str()]).unwrap();
    db.finish(&ctx("finish"), &format!("report-{rid}")).unwrap();
    db.record_send_turn_settlement(
        "sA",
        "tb",
        &[formal["payload"]["host_request_id"]
            .as_str()
            .unwrap()
            .to_owned()],
        "completed",
        0,
    )
    .unwrap();
    db.rotate_worker(&aid, "sA", formal["id"].as_str()).unwrap();
    let ce = db.claim_effect("seed").unwrap();
    db.bind_assignment(&aid, "sA-new", ce["id"].as_str(), Some("seed"))
        .unwrap();
    db.helper_returned("h", "answer").unwrap();
    db.enqueue_helper("helper-answer", "verified", U).unwrap();
    let mut next = ctx("continue");
    next["turn_id"] = "second".into();
    assert_eq!(db.claim(&next, 8).unwrap()[0]["paused_report_id"], rid);
    assert!(
        db.queue_clarify_send(&aid, &rid, "go", &next)
            .unwrap_err()
            .contains("session")
    );
    assert!(
        db.broadcast(
            &next,
            &json!({"report_id":rid,"scope":"rotation","prompt":"go"}),
            true
        )
        .unwrap_err()
        .contains("session")
    );
    // Even matching report metadata cannot authorize a send from another session.
    conn.execute("UPDATE reports SET session_id='sA-new' WHERE id=?", [&rid])
        .unwrap();
    assert!(
        db.queue_clarify_send(&aid, &rid, "go", &next)
            .unwrap_err()
            .contains("authorized task send")
    );
}

#[test]
fn v123_audit_unrelated_reports_and_rejected_continuations_keep_pause() {
    for case in ["direct", "unverified", "broadcast", "clarify"] {
        let dir = tempdir().unwrap();
        let path = dir.path().join("ledger");
        let db = Store::open(&path).unwrap();
        let (aid, rid, _) = claimed_pause(&db, false);
        match case {
            "direct" | "unverified" => {
                let source = if case == "direct" {
                    json!({"source_message_id":"direct:follow-up","revision":1})
                } else {
                    Value::Null
                };
                db.add_report(
                    "sA",
                    "side",
                    "side",
                    "progress",
                    "note",
                    &json!([]),
                    None,
                    &source,
                    true,
                )
                .unwrap();
            }
            "broadcast" => {
                let result = db
                    .broadcast(
                        &ctx("broadcast"),
                        &json!({"scope":"rotation","prompt":"continue","report_id":rid}),
                        true,
                    )
                    .unwrap();
                assert_eq!(result["sent"].as_array().unwrap().len(), 2);
            }
            _ => {
                db.queue_clarify_send(&aid, &rid, "answer", &ctx("clarify"))
                    .unwrap();
            }
        }
        loop {
            let e = db.claim_effect("seed").unwrap();
            if e.is_null() {
                break;
            }
            let (state, result) = if e["assignment_id"] == aid {
                ("done", json!({"rejected":"busy"}))
            } else {
                ("sent", json!({}))
            };
            db.finish_effect(e["id"].as_str().unwrap(), "seed", state, &result)
                .unwrap();
        }
        let detail = ReadOnlyLedger::open(&path)
            .unwrap()
            .thread_workflow_detail("project:rotation")
            .unwrap()
            .unwrap();
        let run = &detail.runs[0];
        let pause = run
            .steps
            .iter()
            .find(|s| s.target_ref.as_ref() == Some(&rid))
            .unwrap();
        assert!(!pause.resolved, "{case}");
        assert_eq!(pause.status, "paused", "{case}");
        assert_eq!(run.rollup.paused, 1, "{case}");
        if matches!(case, "broadcast" | "clarify") {
            assert!(run.rollup.blocked >= 1, "{case}");
            assert!(run.steps.iter().any(|s| s.stage == StepStage::Execute
                && s.secondary_ref.as_ref() == Some(&aid)
                && s.status == "blocked"));
        }
    }
}

#[test]
fn v123_audit_receiver_redispatch_outlives_sender_run() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.submit(U, "[Project: rotation]\nInitial").unwrap();
    db.submit(V, "[Project: rotation]\nContinue B").unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    let (a, _) = seed_bound_worker(&db, "sA");
    let (b, _) = seed_bound_worker(&db, "sB");
    db.queue_send(&b, "continue", &db.source(&ctx("second"), V).unwrap())
        .unwrap();
    let e = db.claim_effect("seed").unwrap();
    db.finish_effect(e["id"].as_str().unwrap(), "seed", "sent", &json!({}))
        .unwrap();
    for (call, origin) in [("known", Some(U)), ("unattributed", None)] {
        db.send_peer_message(&a, &b, "note", "note", None, origin, "sA", "tb", call)
            .unwrap();
    }
    let detail = ReadOnlyLedger::open(&path)
        .unwrap()
        .thread_workflow_detail("project:rotation")
        .unwrap()
        .unwrap();
    let inbound = |idx: usize| {
        detail.runs[idx]
            .steps
            .iter()
            .filter(|s| s.id.starts_with("peer-in:") && s.parent_executor_id.as_ref() == Some(&b))
            .count()
    };
    assert_eq!(inbound(0), 0);
    assert_eq!(inbound(1), 2);
}

#[test]
fn v123_legacy_origin_migration_requires_matching_formal_turn() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    let (a, formal_id, _) = claimed_pause(&db, false);
    let worker = db.assignment_for_session("sB").unwrap();
    let b = worker["id"].as_str().unwrap();
    db.send_peer_message(
        &a,
        b,
        "coordinate",
        "note",
        None,
        Some(U),
        "sA",
        "tb",
        "peer",
    )
    .unwrap();
    let peer = db.claim_effect("seed").unwrap();
    db.finish_effect(peer["id"].as_str().unwrap(), "seed", "sent", &json!({}))
        .unwrap();
    let binding = db
        .report_binding(b, peer["payload"]["host_request_id"].as_str().unwrap())
        .unwrap();
    assert_eq!(binding["origin_kind"], "peer");
    assert!(binding["send_id"].is_string());
    let report = db
        .add_report(
            "sB",
            "peer-turn",
            "report",
            "paused",
            "pause",
            &json!([]),
            None,
            &binding,
            true,
        )
        .unwrap();
    let peer_id = report["id"].as_str().unwrap();
    db.enqueue_report(peer_id, "paused", Some(U), worker["task_id"].as_str())
        .unwrap();
    drop(db);
    // Rebuild the provenance table using the previous schema. Both reports
    // reference a formal send, but only sA's turn matches its execution.
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch("ALTER TABLE report_revisions RENAME TO seed_revisions;
        CREATE TABLE report_revisions(report_id TEXT PRIMARY KEY REFERENCES reports(id),
            revision INTEGER,source_message_id TEXT,send_id TEXT);
        INSERT INTO report_revisions SELECT report_id,revision,source_message_id,send_id FROM seed_revisions;
        DROP TABLE seed_revisions;").unwrap();
    drop(conn);
    let db = Store::open(&path).unwrap();
    assert_eq!(
        db.report_provenance(&formal_id).unwrap()["origin_kind"],
        "formal"
    );
    let old_peer = db.report_provenance(peer_id).unwrap();
    assert_eq!(old_peer["send_id"], binding["send_id"]);
    assert!(old_peer.get("origin_kind").unwrap().is_null());
    assert_eq!(db.get_report(peer_id).unwrap()["current"], true);
    db.queue_clarify_send(&a, &formal_id, "resume", &ctx("formal"))
        .unwrap();
    db.finish(&ctx("finish"), &format!("report-{formal_id}"))
        .unwrap();
    db.claim(&ctx("peer-claim"), 8).unwrap();
    let err = db
        .queue_clarify_send(b, peer_id, "no", &ctx("reject"))
        .unwrap_err();
    assert!(err.contains("unverified"), "{err}");
}

#[test]
fn v123_quote_project_aliases_canonicalize_and_reject_conflicting_prefixes() {
    let dir = tempdir().unwrap();
    let db = Store::open(dir.path().join("ledger")).unwrap();
    db.bind_router("router").unwrap();
    db.submit(U, "[Project: A]\nInitial").unwrap();
    for (idx, alias) in [format!("req:{U}"), format!("active:{U}")]
        .iter()
        .enumerate()
    {
        let mid = format!("{:032x}", idx + 100);
        assert!(
            db.submit_in_thread_reply(&mid, "[Project: B]\nContinue", Some(alias), Some(U))
                .is_err()
        );
        assert!(db.chat_get(&mid).is_err());
        let body = "[Project: A]\nContinue";
        let first = db
            .submit_in_thread_reply(&mid, body, Some(alias), Some(U))
            .unwrap();
        assert_eq!(first["thread_id"], "project:A");
        let again = db
            .submit_in_thread_reply(&mid, body, Some("project:A"), Some(U))
            .unwrap();
        assert_eq!(first["seq"], again["seq"]);
    }
    assert!(
        db.submit_in_thread_reply(V, "[Project: B]\nContinue", None, Some(U))
            .is_err()
    );
    // Persisted legacy aliases must not allow a conflicting prefix to win.
    db.submit_in_thread(V, "[Project: B]\nContinue", Some(&format!("req:{U}")))
        .unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    assert!(
        db.broadcast(
            &ctx("deny"),
            &json!({"scope":"B","source_message_id":V,"prompt":"no"}),
            true
        )
        .is_err()
    );
}

#[test]
fn v123_results_quotes_preserve_natural_project_and_helper_ownership() {
    for display in ["project:p", "helper:h1"] {
        let dir = tempdir().unwrap();
        let path = dir.path().join("ledger");
        let db = Store::open(&path).unwrap();
        db.submit(U, "Initial").unwrap();
        db.claim(&ctx("claim"), 8).unwrap();
        let source = db.source(&ctx("dispatch"), U).unwrap();
        if display == "project:p" {
            db.create_task("task", "goal", &json!([]), "p", &source, "todo")
                .unwrap();
        } else {
            db.link_helper("h1", "helper", "task-h1", "scout", &source)
                .unwrap();
        }
        let reply = db
            .reply_and_finish(&ctx("ack"), U, "noted", "ack", None, None, None)
            .unwrap();
        assert_eq!(
            db.thread_id_for_message(U).unwrap().as_deref(),
            Some(display)
        );
        for (id, parent) in [
            (V, U),
            (
                "30000000000000000000000000000000",
                reply["id"].as_str().unwrap(),
            ),
        ] {
            for wrong in ["project:other", "helper:other"] {
                assert!(
                    db.submit_in_thread_reply(id, "more", Some(wrong), Some(parent))
                        .is_err()
                );
            }
            if display == "project:p" {
                assert!(
                    db.submit_in_thread_reply(
                        id,
                        "[Project: other]\nmore",
                        Some(display),
                        Some(parent)
                    )
                    .is_err()
                );
            }
            let row = db
                .submit_in_thread_reply(id, "more", Some(display), Some(parent))
                .unwrap();
            assert_eq!(row["thread_id"], format!("req:{U}"));
            assert_eq!(
                row,
                db.submit_in_thread_reply(id, "more", Some(display), Some(parent))
                    .unwrap()
            );
            assert_eq!(
                db.thread_id_for_message(id).unwrap().as_deref(),
                Some(display)
            );
            assert!(
                db.all("SELECT * FROM thread_bindings WHERE request_id=?", [id])
                    .unwrap()
                    .is_empty()
            );
        }
        let detail = ReadOnlyLedger::open(&path)
            .unwrap()
            .thread_workflow_detail(display)
            .unwrap()
            .unwrap();
        assert_eq!(detail.runs.len(), 3);
        assert_eq!(detail.thread.id, display);
    }
}

fn reject_natural_quote_conflicts(db: &Store, parent: &str, mid: &str) {
    let alias = format!("req:{parent}");
    for thread in [None, Some(alias.as_str())] {
        let err = db
            .submit_in_thread_reply(mid, "[Project: B]\n继续", thread, Some(parent))
            .unwrap_err();
        assert_eq!(err, "project prefix conflicts with quoted message thread");
        assert!(db.chat_get(mid).is_err());
    }
}

#[test]
fn v123_natural_task_quote_rejects_conflicting_chat_prefix() {
    let dir = tempdir().unwrap();
    let db = Store::open(dir.path().join("ledger")).unwrap();
    db.submit(U, "Initial").unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    let source = db.source(&ctx("create"), U).unwrap();
    db.create_task("task", "goal", &json!([]), "A", &source, "todo")
        .unwrap();
    // Exercise a legacy creation link with only tasks.source present.
    db.with_db(|c| {
        c.execute("DELETE FROM task_chat_sources WHERE message_id=?", [U])
            .map_err(|e| e.to_string())
    })
    .unwrap();
    assert_eq!(
        db.thread_id_for_message(U).unwrap().as_deref(),
        Some("project:A")
    );
    reject_natural_quote_conflicts(&db, U, V);
}

#[test]
fn v123_redispatch_quote_accepts_results_alias_without_expanding_authority() {
    let dir = tempdir().unwrap();
    let db = Store::open(dir.path().join("ledger")).unwrap();
    db.submit(U, "Initial").unwrap();
    db.submit(V, "Continue").unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    let (aid, _) = seed_bound_worker(&db, "worker");
    db.queue_send(&aid, "Continue", &db.source(&ctx("redispatch"), V).unwrap())
        .unwrap();
    let assignment = db.get_assignment(&aid).unwrap();
    let tid = assignment["task_id"].as_str().unwrap();
    assert_eq!(db.get_task(tid).unwrap()["source"]["chat_message_id"], U);
    assert!(db.task_chat_source(tid, V).unwrap());
    let display = "project:rotation";
    assert_eq!(
        db.thread_id_for_message(V).unwrap().as_deref(),
        Some(display)
    );
    let mid = "40000000000000000000000000000000";
    reject_natural_quote_conflicts(&db, V, mid);
    let submit = || db.submit_in_thread_reply(mid, "more", Some(display), Some(V));
    let row = submit().unwrap();
    assert_eq!(row["thread_id"], format!("req:{V}"));
    assert_eq!(submit().unwrap(), row);
    assert_eq!(
        db.thread_id_for_message(mid).unwrap().as_deref(),
        Some(display)
    );
    assert!(!db.task_chat_source(tid, mid).unwrap());
    assert!(
        db.all("SELECT * FROM thread_bindings WHERE request_id=?", [mid])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn v123_nested_quote_uses_child_dispatch_without_inheriting_authority() {
    let initial = "10000000000000000000000000000000";
    let follow = "20000000000000000000000000000000";
    let rejected = "30000000000000000000000000000000";
    let root = format!("req:{U}");
    for display in ["project:A", "helper:H"] {
        let dir = tempdir().unwrap();
        let db = Store::open(dir.path().join("ledger")).unwrap();
        db.submit(initial, "[Project: A]\nStart").unwrap();
        db.claim(&ctx("claim-task"), 8).unwrap();
        let src = |call| db.source(&ctx(call), initial).unwrap();
        let task = db
            .create_task("task", "goal", &json!([]), "A", &src("create"), "todo")
            .unwrap();
        let tid = task["id"].as_str().unwrap();
        let assignment = db
            .create_assignment(tid, "worker", &src("assign"), "start")
            .unwrap();
        let aid = assignment["id"].as_str().unwrap();
        let create = db.claim_effect("seed").unwrap();
        db.bind_assignment(aid, "ws", create["id"].as_str(), Some("seed"))
            .unwrap();
        let send = db.claim_effect("seed").unwrap();
        db.finish_effect(send["id"].as_str().unwrap(), "seed", "sent", &json!({}))
            .unwrap();
        db.reply_and_finish(
            &ctx("finish-task"),
            initial,
            "started",
            "ack",
            Some(tid),
            None,
            None,
        )
        .unwrap();
        db.submit(U, "New request").unwrap();
        let child = db
            .submit_in_thread_reply(V, "Continue", None, Some(U))
            .unwrap();
        assert_eq!(child["thread_id"], root);
        db.claim(&ctx("claim"), 8).unwrap();
        let source = db.source(&ctx("dispatch"), V).unwrap();
        assert!(!db.task_chat_source(tid, U).unwrap());
        if display == "project:A" {
            db.queue_send(aid, "Continue", &source).unwrap();
            assert!(db.task_chat_source(tid, V).unwrap());
            for parent in [U, V] {
                assert_eq!(
                    db.thread_id_for_message(parent).unwrap().as_deref(),
                    Some(display)
                );
                for thread in [None, Some(root.as_str())] {
                    let err = db
                        .submit_in_thread_reply(
                            rejected,
                            "[Project: B]\n继续",
                            thread,
                            Some(parent),
                        )
                        .unwrap_err();
                    assert_eq!(err, "project prefix conflicts with quoted message thread");
                    assert!(db.chat_get(rejected).is_err());
                }
            }
        } else {
            db.link_helper("H", "helper", "helper-task", "scout", &source)
                .unwrap();
        }
        let row = db
            .submit_in_thread_reply(follow, "more", Some(display), Some(V))
            .unwrap();
        assert_eq!(row["thread_id"], root);
        assert_eq!(
            db.thread_id_for_message(follow).unwrap(),
            db.thread_id_for_message(U).unwrap()
        );
        assert!(!db.task_chat_source(tid, follow).unwrap());
        assert!(
            db.all("SELECT * FROM thread_bindings WHERE request_id=?", [follow])
                .unwrap()
                .is_empty()
        );
    }
}

#[test]
fn v123_multiple_acks_keep_individual_public_ids_and_bodies() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.submit(U, "Check both").unwrap();
    db.claim(&ctx("claim"), 8).unwrap();
    db.link_helper(
        "h1",
        "helper",
        "task-h1",
        "scout",
        &db.source(&ctx("dispatch"), U).unwrap(),
    )
    .unwrap();
    let first = db
        .reply(&ctx("ack1"), U, "first\nrequest", "ack", None, None, None)
        .unwrap();
    let second = db
        .reply_and_finish(&ctx("ack2"), U, "second\nrequest", "ack", None, None, None)
        .unwrap();
    let detail = ReadOnlyLedger::open(&path)
        .unwrap()
        .thread_workflow_detail("helper:h1")
        .unwrap()
        .unwrap();
    let acks: Vec<_> = detail.runs[0]
        .steps
        .iter()
        .filter(|step| step.is_ack)
        .collect();
    assert_eq!(acks.len(), 2);
    assert_eq!(acks[0].stage, StepStage::Route);
    assert_eq!(acks[1].stage, StepStage::Deliver);
    assert_eq!(acks[1].target_kind, "chat_reply");
    assert_eq!(acks[1].target_ref.as_deref(), second["id"].as_str());
    for (step, msg) in acks.into_iter().zip([first, second]) {
        assert_eq!(step.secondary_ref.as_deref(), msg["id"].as_str());
        assert_eq!(step.detail_text.as_deref(), msg["text"].as_str());
        assert_eq!(
            step.summary,
            msg["text"].as_str().unwrap().replace('\n', " ")
        );
        assert_eq!(step.timestamp_ms, msg["created_at"].as_i64());
    }
}

#[test]
fn v124_paused_waiting_dependency_silent_vs_coordinator_escalation() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();
    db.submit(U, "[Project: v124-wait]\nBuild feature and coordinate")
        .unwrap();
    db.claim(&ctx("claim-u"), 8).unwrap();
    let src = |call| db.source(&ctx(call), U).unwrap();

    let t_dep = db
        .create_task(
            "Calendar UI",
            "Build calendar module",
            &json!(["tests pass"]),
            "v124-wait",
            &src("t-dep"),
            "todo",
        )
        .unwrap();
    let tid_dep = t_dep["id"].as_str().unwrap();
    let a_dep = db
        .create_assignment_with_identity(
            tid_dep,
            "w-prof",
            &src("a-dep"),
            "implement calendar",
            Some("dev"),
            Some("Dev·日历"),
        )
        .unwrap();
    let aid_dep = a_dep["id"].as_str().unwrap();
    let eff_create = db.claim_effect("own").unwrap();
    db.bind_assignment(aid_dep, "ws-dep", eff_create["id"].as_str(), Some("own"))
        .unwrap();
    let eff_send = db.claim_effect("own").unwrap();
    let eff_send_id = eff_send["id"].as_str().unwrap();
    let host_req_dep = eff_send["payload"]["host_request_id"]
        .as_str()
        .unwrap()
        .to_owned();
    db.finish_effect(eff_send_id, "own", "sent", &json!({}))
        .unwrap();
    db.record_send_turn_binding(
        eff_send_id,
        aid_dep,
        "ws-dep",
        Some(&host_req_dep),
        "wt-dep-1",
    )
    .unwrap();
    db.reply_and_finish(
        &ctx("ack-u"),
        U,
        "Dispatched calendar",
        "ack",
        Some(tid_dep),
        None,
        None,
    )
    .unwrap();

    // Worker submits paused(waiting_for="dependency") on a clean in_progress task:
    // must be persisted silently without notify/blocker or touching tasks.updated_at.
    let before_dep_task = db.get_task(tid_dep).unwrap();
    let binding_dep = db.report_binding(aid_dep, &host_req_dep).unwrap();
    let rep_dep = db
        .add_report_with_waiting(
            "ws-dep",
            "wt-dep-1",
            "rep-dep-1",
            "paused",
            "Waiting for Reviewer feedback on calendar PR",
            &json!(["peer:sent"]),
            Some("Resume once Reviewer responds"),
            Some("dependency"),
            &binding_dep,
            true,
        )
        .unwrap();
    let rid_dep = rep_dep["id"].as_str().unwrap();
    assert_eq!(rep_dep["kind"], "paused");
    assert_eq!(rep_dep["waiting_for"], "dependency");
    assert_eq!(rep_dep["current"], true);

    // 1. No notify effect generated, task row completely untouched (status, blocked_reason, updated_at).
    assert!(
        db.all(
            "SELECT id FROM effects WHERE kind='notify' AND assignment_id=?",
            [aid_dep]
        )
        .unwrap()
        .is_empty(),
        "paused(waiting_for=dependency) must NOT generate a notify effect"
    );
    let t_after_dep = db.get_task(tid_dep).unwrap();
    assert_eq!(t_after_dep["status"], "in_progress");
    assert_eq!(t_after_dep["updated_at"], before_dep_task["updated_at"]);
    assert!(
        t_after_dep["blocked_reason"].is_null(),
        "paused(waiting_for=dependency) must never set blocked_reason"
    );

    // 2. Completing the Worker turn must NOT generate a worker_alert.
    db.record_send_turn_settlement(
        "ws-dep",
        "wt-dep-1",
        std::slice::from_ref(&host_req_dep),
        "completed",
        1_000,
    )
    .unwrap();
    let alert_targets = db
        .worker_turn_alert_targets(
            "ws-dep",
            "wt-dep-1",
            std::slice::from_ref(&host_req_dep),
            "completed",
        )
        .unwrap();
    assert!(
        alert_targets.is_empty(),
        "paused(waiting_for=dependency) satisfies turn reporting and must not trigger worker_alert"
    );

    // 3. Projection: semantic_kind="waiting_peer", to_label=None, status="waiting", resolved=false,
    //    Execute step status="waiting" + badge="waiting_peer", rollup.paused == 0, rollup.blocked == 0,
    //    thread.needs_you == false, status != blocked/paused.
    let ui = ReadOnlyLedger::open(&path).unwrap();
    let detail = ui
        .thread_workflow_detail("project:v124-wait")
        .unwrap()
        .unwrap();
    assert!(!detail.thread.needs_you);
    assert_eq!(detail.thread.status, "in_progress");
    let run = &detail.runs[0];
    assert_eq!(run.rollup.paused, 0);
    assert_eq!(run.rollup.blocked, 0);
    assert_eq!(run.status, "waiting");
    let exec_wait = run
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute && s.secondary_ref.as_deref() == Some(aid_dep))
        .unwrap();
    assert_eq!(exec_wait.status, "waiting");
    assert_eq!(exec_wait.badge.as_deref(), Some("waiting_peer"));
    let wait_step = run
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Report && s.target_ref.as_deref() == Some(rid_dep))
        .unwrap();
    assert_eq!(wait_step.semantic_kind.as_deref(), Some("waiting_peer"));
    assert_eq!(wait_step.to_label, None);
    assert_eq!(wait_step.status, "waiting");
    assert!(!wait_step.resolved);
    assert_eq!(wait_step.executor_role.as_deref(), Some("dev"));
    assert_eq!(wait_step.executor_label.as_deref(), Some("Dev·日历"));
    let overview = ui.flow_threads().unwrap();
    let proj_row = overview
        .iter()
        .find(|t| t.id == "project:v124-wait")
        .unwrap();
    assert!(!proj_row.needs_you);
    assert_eq!(proj_row.status, "in_progress");

    // 4. paused_authority (clarify) must explicitly reject waiting_for="dependency" even if enqueued.
    db.enqueue_report(rid_dep, "Synthetic report event", Some(U), Some(tid_dep))
        .unwrap();
    db.claim(&ctx("claim-synth"), 8).unwrap();
    let clarify_err = db
        .queue_clarify_send(aid_dep, rid_dep, "Should be rejected", &ctx("clarify-dep"))
        .unwrap_err();
    assert!(
        clarify_err.contains("dependency") || clarify_err.contains("peer"),
        "unexpected clarify error: {clarify_err}"
    );
    db.finish(&ctx("fin-synth"), &format!("report-{rid_dep}"))
        .unwrap();

    // 5. Once a newer report (ready) arrives on the same assignment, waiting_peer becomes resolved=true + status="done".
    db.add_report_with_waiting(
        "ws-dep",
        "wt-dep-2",
        "rep-dep-ready",
        "ready",
        "Calendar module reviewed and ready",
        &json!(["tests:ok"]),
        None,
        None,
        &binding_dep,
        true,
    )
    .unwrap();
    let detail_after = ui
        .thread_workflow_detail("project:v124-wait")
        .unwrap()
        .unwrap();
    let wait_step_after = detail_after.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Report && s.target_ref.as_deref() == Some(rid_dep))
        .unwrap();
    assert!(wait_step_after.resolved);
    assert_eq!(wait_step_after.status, "done");
    assert_eq!(wait_step_after.badge.as_deref(), Some("resolved"));
    let notify_ready = db.claim_effect("own").unwrap();
    assert_eq!(notify_ready["kind"], "notify");
    db.finish_effect(
        notify_ready["id"].as_str().unwrap(),
        "own",
        "done",
        &json!({}),
    )
    .unwrap();

    // 5b. H2 + M1 on review task: silent paused(waiting_for="dependency") after ready must NEVER
    //     downgrade review status, NEVER clear an existing blocked_reason, and MUST keep ready approvable!
    db.with_db(|c| {
        c.execute(
            "UPDATE tasks SET blocked_reason='manual review note', updated_at=77777 WHERE id=?",
            [tid_dep],
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    })
    .unwrap();
    db.add_report_with_waiting(
        "ws-dep",
        "wt-dep-3",
        "rep-dep-review-wait",
        "paused",
        "Waiting for Reviewer final sign-off",
        &json!([]),
        None,
        Some("dependency"),
        &binding_dep,
        true,
    )
    .unwrap();
    let t_review_after_wait = db.get_task(tid_dep).unwrap();
    assert_eq!(t_review_after_wait["status"], "review");
    assert_eq!(t_review_after_wait["blocked_reason"], "manual review note");
    assert_eq!(t_review_after_wait["updated_at"], 77777);
    let dossier_review = ui.board_task_detail(tid_dep).unwrap().unwrap();
    assert!(
        dossier_review
            .reports
            .iter()
            .any(|r| r.kind == "ready" && r.approvable),
        "M1: ready report must remain approvable after silent paused(waiting_for=dependency)"
    );

    // M1 contrast: a real paused(waiting_for="coordinator") immediately blocks approval.
    db.add_report_with_waiting(
        "ws-dep",
        "wt-dep-4",
        "rep-dep-coord-block",
        "paused",
        "Found regression requiring coordinator decision",
        &json!([]),
        None,
        Some("coordinator"),
        &binding_dep,
        true,
    )
    .unwrap();
    let notify_coord_dep = db.claim_effect("own").unwrap();
    assert_eq!(notify_coord_dep["kind"], "notify");
    db.finish_effect(
        notify_coord_dep["id"].as_str().unwrap(),
        "own",
        "done",
        &json!({}),
    )
    .unwrap();
    assert_eq!(db.get_task(tid_dep).unwrap()["status"], "in_progress");
    assert_eq!(
        db.get_task(tid_dep).unwrap()["blocked_reason"],
        "Found regression requiring coordinator decision"
    );
    // H2 on in_progress with real blocked_reason: subsequent silent dependency wait must preserve it!
    let before_inprog_ts = db.get_task(tid_dep).unwrap()["updated_at"]
        .as_i64()
        .unwrap();
    db.add_report_with_waiting(
        "ws-dep",
        "wt-dep-5",
        "rep-dep-preserve-blocker",
        "paused",
        "Waiting for peer helper note",
        &json!([]),
        None,
        Some("dependency"),
        &binding_dep,
        true,
    )
    .unwrap();
    let after_preserve = db.get_task(tid_dep).unwrap();
    assert_eq!(after_preserve["status"], "in_progress");
    assert_eq!(
        after_preserve["blocked_reason"],
        "Found regression requiring coordinator decision"
    );
    assert_eq!(after_preserve["updated_at"], before_inprog_ts);

    // 6. Contrast: paused(waiting_for="coordinator") still wakes Router, sets blocked_reason,
    //    sets rollup.paused == 1, and allows clarify.
    db.submit(V, "[Project: v124-coord]\nBuild payment module")
        .unwrap();
    db.claim(&ctx("claim-v"), 8).unwrap();
    let src_v = |call| db.source(&ctx(call), V).unwrap();
    let t_coord = db
        .create_task(
            "Payment API",
            "Build payment endpoints",
            &json!([]),
            "v124-coord",
            &src_v("t-coord"),
            "todo",
        )
        .unwrap();
    let tid_coord = t_coord["id"].as_str().unwrap();
    let a_coord = db
        .create_assignment(tid_coord, "w-prof", &src_v("a-coord"), "build payment")
        .unwrap();
    let aid_coord = a_coord["id"].as_str().unwrap();
    let ec = db.claim_effect("own").unwrap();
    db.bind_assignment(aid_coord, "ws-coord", ec["id"].as_str(), Some("own"))
        .unwrap();
    let es = db.claim_effect("own").unwrap();
    let es_id = es["id"].as_str().unwrap();
    let host_req_coord = es["payload"]["host_request_id"]
        .as_str()
        .unwrap()
        .to_owned();
    db.finish_effect(es_id, "own", "sent", &json!({})).unwrap();
    db.record_send_turn_binding(
        es_id,
        aid_coord,
        "ws-coord",
        Some(&host_req_coord),
        "wt-coord-1",
    )
    .unwrap();
    db.reply_and_finish(
        &ctx("ack-v"),
        V,
        "Dispatched payment",
        "ack",
        Some(tid_coord),
        None,
        None,
    )
    .unwrap();

    let binding_coord = db.report_binding(aid_coord, &host_req_coord).unwrap();
    let rep_coord = db
        .add_report_with_waiting(
            "ws-coord",
            "wt-coord-1",
            "rep-coord-1",
            "paused",
            "Need currency decision from coordinator",
            &json!([]),
            Some("Confirm USD vs EUR"),
            Some("coordinator"),
            &binding_coord,
            true,
        )
        .unwrap();
    let rid_coord = rep_coord["id"].as_str().unwrap();
    assert!(
        !db.all(
            "SELECT id FROM effects WHERE kind='notify' AND assignment_id=?",
            [aid_coord]
        )
        .unwrap()
        .is_empty(),
        "paused(waiting_for=coordinator) must generate notify effect"
    );
    assert_eq!(
        db.get_task(tid_coord).unwrap()["blocked_reason"],
        "Need currency decision from coordinator"
    );
    let detail_coord = ui
        .thread_workflow_detail("project:v124-coord")
        .unwrap()
        .unwrap();
    assert_eq!(detail_coord.runs[0].rollup.paused, 1);
    assert!(detail_coord.thread.needs_you);
    assert_eq!(detail_coord.thread.status, "blocked");
    let coord_step = detail_coord.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Report && s.target_ref.as_deref() == Some(rid_coord))
        .unwrap();
    assert_eq!(coord_step.semantic_kind.as_deref(), Some("paused"));
    assert_eq!(coord_step.to_label.as_deref(), Some("Router"));
    assert_eq!(coord_step.status, "paused");
    assert!(!coord_step.resolved);

    db.enqueue_report(rid_coord, "Coordinator pause", Some(V), Some(tid_coord))
        .unwrap();
    db.claim(&ctx("claim-coord"), 8).unwrap();
    db.queue_clarify_send(aid_coord, rid_coord, "Use USD", &ctx("clarify-coord"))
        .unwrap();
    let detail_clarified = ui
        .thread_workflow_detail("project:v124-coord")
        .unwrap()
        .unwrap();
    let clarify_step = detail_clarified.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Peer && s.target_kind == "clarify")
        .unwrap();
    assert_eq!(clarify_step.from_label.as_deref(), Some("Router"));
    assert_eq!(
        clarify_step.to_label.as_deref(),
        Some(format!("Payment API #{}", &aid_coord[..6]).as_str())
    );
    assert_eq!(clarify_step.peer_task_title.as_deref(), Some("Payment API"));
}

#[test]
fn v124_assignment_identity_validation_legacy_compat_and_peer_formatting() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();
    db.submit(U, "[Project: v124-id]\nBuild and review calendar")
        .unwrap();
    db.claim(&ctx("claim-u"), 8).unwrap();
    let src = |call| db.source(&ctx(call), U).unwrap();

    let t_dev = db
        .create_task(
            "日历模块实现",
            "build calendar",
            &json!([]),
            "v124-id",
            &src("t1"),
            "todo",
        )
        .unwrap();
    let t_rev = db
        .create_task(
            "独立评审任务",
            "review calendar",
            &json!([]),
            "v124-id",
            &src("t2"),
            "todo",
        )
        .unwrap();
    let t_long = db
        .create_task(
            "Very Long Task Title Exceeding Fourteen",
            "extra task",
            &json!([]),
            "v124-id",
            &src("t3"),
            "todo",
        )
        .unwrap();
    let tid_dev = t_dev["id"].as_str().unwrap();
    let tid_rev = t_rev["id"].as_str().unwrap();
    let tid_long = t_long["id"].as_str().unwrap();

    // Validation failures: overlong and control chars
    let role_33 = "r".repeat(33);
    let label_49 = "L".repeat(49);
    assert!(
        db.create_assignment_with_identity(
            tid_dev,
            "w-prof",
            &src("bad-role-len"),
            "work",
            Some(&role_33),
            None,
        )
        .is_err()
    );
    assert!(
        db.create_assignment_with_identity(
            tid_dev,
            "w-prof",
            &src("bad-label-len"),
            "work",
            None,
            Some(&label_49),
        )
        .is_err()
    );
    assert!(
        db.create_assignment_with_identity(
            tid_dev,
            "w-prof",
            &src("bad-role-nl"),
            "work",
            Some("dev\n2"),
            None,
        )
        .is_err()
    );
    assert!(
        db.create_assignment_with_identity(
            tid_dev,
            "w-prof",
            &src("bad-label-ctrl"),
            "work",
            None,
            Some("Dev\tCalendar"),
        )
        .is_err()
    );

    // Valid trimmed role & label + idempotency fingerprint check
    let a_dev = db
        .create_assignment_with_identity(
            tid_dev,
            "w-prof",
            &src("a-dev"),
            "build cal",
            Some("  dev  "),
            Some("  Dev·日历  "),
        )
        .unwrap();
    assert_eq!(a_dev["role"], "dev");
    assert_eq!(a_dev["label"], "Dev·日历");
    // Same call_id with same normalized values -> idempotent duplicate
    let a_dev_dupe = db
        .create_assignment_with_identity(
            tid_dev,
            "w-prof",
            &src("a-dev"),
            "build cal",
            Some("dev"),
            Some("Dev·日历"),
        )
        .unwrap();
    assert_eq!(a_dev_dupe["duplicate"], true);
    assert_eq!(a_dev_dupe["id"], a_dev["id"]);
    // Same call_id with different role/label -> rejected!
    assert!(
        db.create_assignment_with_identity(
            tid_dev,
            "w-prof",
            &src("a-dev"),
            "build cal",
            Some("reviewer"),
            Some("Dev·日历"),
        )
        .is_err()
    );
    assert!(
        db.create_assignment_with_identity(
            tid_dev,
            "w-prof",
            &src("a-dev"),
            "build cal",
            Some("dev"),
            Some("OtherLabel"),
        )
        .is_err()
    );

    // Role only (whitespace label normalized to None)
    let a_rev = db
        .create_assignment_with_identity(
            tid_rev,
            "w-prof",
            &src("a-rev"),
            "review cal",
            Some("reviewer"),
            Some("   "),
        )
        .unwrap();
    assert_eq!(a_rev["role"], "reviewer");
    assert!(a_rev["label"].is_null());

    // Neither role nor label (legacy/default fallback)
    let a_long = db
        .create_assignment(tid_long, "w-prof", &src("a-long"), "build long")
        .unwrap();
    assert!(a_long["role"].is_null());
    assert!(a_long["label"].is_null());

    let aid_dev = a_dev["id"].as_str().unwrap();
    let aid_rev = a_rev["id"].as_str().unwrap();
    let aid_long = a_long["id"].as_str().unwrap();

    for (aid, sid) in [
        (aid_dev, "ws-dev"),
        (aid_rev, "ws-rev"),
        (aid_long, "ws-long"),
    ] {
        let ec = db.claim_effect("own").unwrap();
        assert_eq!(ec["kind"], "create");
        assert_eq!(ec["assignment_id"], aid);
        db.bind_assignment(aid, sid, ec["id"].as_str(), Some("own"))
            .unwrap();
    }
    let mut host_req_dev = String::new();
    for aid in [aid_dev, aid_rev, aid_long] {
        let es = db.claim_effect("own").unwrap();
        assert_eq!(es["kind"], "send");
        assert_eq!(es["assignment_id"], aid);
        if aid == aid_dev {
            host_req_dev = es["payload"]["host_request_id"]
                .as_str()
                .unwrap()
                .to_owned();
        }
        db.finish_effect(es["id"].as_str().unwrap(), "own", "sent", &json!({}))
            .unwrap();
    }
    db.reply_and_finish(
        &ctx("ack-id"),
        U,
        "Dispatched all",
        "ack",
        Some(tid_dev),
        None,
        None,
    )
    .unwrap();

    // Dev sends silent paused(waiting_for="dependency") and peer message to Reviewer
    let binding_dev = db.report_binding(aid_dev, &host_req_dev).unwrap();
    db.add_report_with_waiting(
        "ws-dev",
        "wt-dev-1",
        "rep-dev-dep",
        "paused",
        "Waiting on Reviewer after sending PR",
        &json!([]),
        None,
        Some("dependency"),
        &binding_dev,
        true,
    )
    .unwrap();
    let pm_ab = db
        .send_peer_message(
            aid_dev,
            aid_rev,
            "Please review calendar module",
            "question",
            None,
            Some(U),
            "ws-dev",
            "wt-dev-1",
            "pm-ab",
        )
        .unwrap();
    let eff_ab = db.claim_effect("own").unwrap();
    db.finish_effect(eff_ab["id"].as_str().unwrap(), "own", "sent", &json!({}))
        .unwrap();
    let pm_bc = db
        .send_peer_message(
            aid_rev,
            aid_long,
            "Checking integration",
            "note",
            None,
            Some(U),
            "ws-rev",
            "wt-rev-1",
            "pm-bc",
        )
        .unwrap();
    let eff_bc = db.claim_effect("own").unwrap();
    db.finish_effect(eff_bc["id"].as_str().unwrap(), "own", "sent", &json!({}))
        .unwrap();

    // list_project_peers returns role, label, last_report_kind, waiting_for
    let peers_for_rev = db.list_project_peers(aid_rev).unwrap();
    let dev_peer = peers_for_rev
        .iter()
        .find(|p| p["assignment_id"] == aid_dev)
        .unwrap();
    assert_eq!(dev_peer["role"], "dev");
    assert_eq!(dev_peer["label"], "Dev·日历");
    assert_eq!(dev_peer["last_report_kind"], "paused");
    assert_eq!(dev_peer["waiting_for"], "dependency");

    // active_assignments_brief and summarize_tasks expose live situational summary & peer_msg_count
    let active_brief = db.active_assignments_brief(24).unwrap();
    let dev_brief = active_brief
        .iter()
        .find(|a| a["assignment_id"] == aid_dev)
        .unwrap();
    assert_eq!(dev_brief["short_id"], &aid_dev[..6]);
    assert_eq!(dev_brief["role"], "dev");
    assert_eq!(dev_brief["label"], "Dev·日历");
    assert_eq!(dev_brief["last_report_kind"], "paused");
    assert_eq!(dev_brief["waiting_for"], "dependency");
    assert_eq!(
        dev_brief["last_report_summary"],
        "Waiting on Reviewer after sending PR"
    );
    assert_eq!(dev_brief["peer_msg_count"], 1);
    let rev_brief = active_brief
        .iter()
        .find(|a| a["assignment_id"] == aid_rev)
        .unwrap();
    assert_eq!(rev_brief["peer_msg_count"], 2);

    let summary = db.summarize_tasks(Some("v124-id")).unwrap();
    assert_eq!(summary["active_assignments"].as_array().unwrap().len(), 3);
    let task_got = db.get_task(tid_dev).unwrap();
    assert_eq!(task_got["role"], "dev");
    assert_eq!(task_got["label"], "Dev·日历");
    assert_eq!(task_got["last_report_kind"], "paused");
    assert_eq!(task_got["waiting_for"], "dependency");
    assert_eq!(task_got["peer_msg_count"], 1);

    // WorkflowStepRow, TaskFlowRow, WorkerFlowRow identity & peer formatting checks
    let ui = ReadOnlyLedger::open(&path).unwrap();
    let detail = ui
        .thread_workflow_detail("project:v124-id")
        .unwrap()
        .unwrap();
    let dev_task_row = detail.tasks.iter().find(|t| t.id == tid_dev).unwrap();
    assert_eq!(dev_task_row.worker_role.as_deref(), Some("dev"));
    assert_eq!(dev_task_row.worker_label.as_deref(), Some("Dev·日历"));
    let dossier = ui.board_task_detail(tid_dev).unwrap().unwrap();
    let wf_row = dossier.assignment.as_ref().unwrap();
    assert_eq!(wf_row.role.as_deref(), Some("dev"));
    assert_eq!(wf_row.label.as_deref(), Some("Dev·日历"));

    let steps = &detail.runs[0].steps;
    let exec_dev = steps
        .iter()
        .find(|s| s.stage == StepStage::Execute && s.secondary_ref.as_deref() == Some(aid_dev))
        .unwrap();
    assert_eq!(exec_dev.executor_role.as_deref(), Some("dev"));
    assert_eq!(exec_dev.executor_label.as_deref(), Some("Dev·日历"));

    let expected_dev_id = format!("Dev·日历 #{}", &aid_dev[..6]);
    let expected_rev_id = format!("Reviewer #{}", &aid_rev[..6]);
    let expected_long_id = format!("Very Long Tas… #{}", &aid_long[..6]);

    let peer_ab_out = steps
        .iter()
        .find(|s| s.id == format!("peer:{}", pm_ab["id"].as_str().unwrap()))
        .unwrap();
    assert_eq!(
        peer_ab_out.from_label.as_deref(),
        Some(expected_dev_id.as_str())
    );
    assert_eq!(
        peer_ab_out.to_label.as_deref(),
        Some(expected_rev_id.as_str())
    );
    assert_eq!(peer_ab_out.peer_task_title.as_deref(), Some("独立评审任务"));
    assert_eq!(peer_ab_out.executor_role.as_deref(), Some("dev"));
    assert_eq!(peer_ab_out.executor_label.as_deref(), Some("Dev·日历"));

    let peer_ab_in = steps
        .iter()
        .find(|s| s.id == format!("peer-in:{}", pm_ab["id"].as_str().unwrap()))
        .unwrap();
    assert_eq!(
        peer_ab_in.from_label.as_deref(),
        Some(expected_dev_id.as_str())
    );
    assert_eq!(
        peer_ab_in.to_label.as_deref(),
        Some(expected_rev_id.as_str())
    );
    assert_eq!(peer_ab_in.peer_task_title.as_deref(), Some("日历模块实现"));
    assert_eq!(peer_ab_in.executor_role.as_deref(), Some("reviewer"));
    assert_eq!(peer_ab_in.executor_label, None);

    let peer_bc_out = steps
        .iter()
        .find(|s| s.id == format!("peer:{}", pm_bc["id"].as_str().unwrap()))
        .unwrap();
    assert_eq!(
        peer_bc_out.from_label.as_deref(),
        Some(expected_rev_id.as_str())
    );
    assert_eq!(
        peer_bc_out.to_label.as_deref(),
        Some(expected_long_id.as_str())
    );
    assert_eq!(
        peer_bc_out.peer_task_title.as_deref(),
        Some("Very Long Task Title Exceeding Fourteen")
    );

    // Legacy DB without assignments.role/label and reports.waiting_for opens cleanly in ReadOnlyLedger
    let legacy_path = dir.path().join("legacy_no_identity.sqlite3");
    {
        let conn = Connection::open(&legacy_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE chat_messages(seq INTEGER PRIMARY KEY AUTOINCREMENT,id TEXT UNIQUE NOT NULL,direction TEXT NOT NULL,text TEXT NOT NULL,reply_to TEXT,task_id TEXT,report_id TEXT,kind TEXT NOT NULL,created_at INTEGER NOT NULL,state TEXT NOT NULL,claim_session TEXT,claim_turn TEXT,call_id TEXT);
             CREATE TABLE tasks(id TEXT PRIMARY KEY,title TEXT NOT NULL,goal TEXT NOT NULL,acceptance TEXT NOT NULL,scope TEXT NOT NULL,source TEXT,status TEXT NOT NULL,blocked_reason TEXT,created_at INTEGER NOT NULL,updated_at INTEGER NOT NULL);
             CREATE TABLE assignments(id TEXT PRIMARY KEY,task_id TEXT NOT NULL,worker_profile TEXT NOT NULL,session_id TEXT,status TEXT NOT NULL,prompt TEXT NOT NULL,source TEXT,created_at INTEGER NOT NULL,updated_at INTEGER NOT NULL);
             CREATE TABLE reports(id TEXT PRIMARY KEY,assignment_id TEXT NOT NULL,session_id TEXT NOT NULL,turn_id TEXT NOT NULL,call_id TEXT NOT NULL,kind TEXT NOT NULL,summary TEXT NOT NULL,evidence TEXT,next_step TEXT,created_at INTEGER NOT NULL);
             INSERT INTO chat_messages(id,direction,text,kind,created_at,state) VALUES('c4000000000000000000000000000001','user','[Project: old-p]\nRun task','input',1,'handled');
             INSERT INTO tasks VALUES('t-old','Old Task','Goal','[]','old-p','{\"chat_message_id\":\"c4000000000000000000000000000001\"}','in_progress',NULL,1,2);
             INSERT INTO assignments VALUES('a-old-123456','t-old','worker','ws-old','dispatched','work',NULL,1,2);
             INSERT INTO reports VALUES('r-old','a-old-123456','ws-old','wt','c','progress','Working','[]',NULL,10);",
        )
        .unwrap();
    }
    let legacy_ui = ReadOnlyLedger::open(&legacy_path).unwrap();
    let legacy_detail = legacy_ui
        .thread_workflow_detail("project:old-p")
        .unwrap()
        .unwrap();
    assert_eq!(legacy_detail.tasks[0].worker_role, None);
    assert_eq!(legacy_detail.tasks[0].worker_label, None);
    let legacy_exec = legacy_detail.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute)
        .unwrap();
    assert_eq!(legacy_exec.executor_role, None);
    assert_eq!(legacy_exec.executor_label, None);
}

#[test]
fn v124_h3_h4_l2_strict_resolution_authoritative_summaries_and_role_display() {
    // L2: format_role_display abbreviations & capitalization
    assert_eq!(format_role_display("qa"), "QA");
    assert_eq!(format_role_display("QA"), "QA");
    assert_eq!(format_role_display("ui"), "UI");
    assert_eq!(format_role_display("ux"), "UX");
    assert_eq!(format_role_display("reviewer"), "Reviewer");
    assert_eq!(format_role_display("dev"), "Dev");
    assert_eq!(format_role_display("  "), "");

    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();
    db.submit(U, "[Project: v124-strict]\nStrict revision & summary test")
        .unwrap();
    db.claim(&ctx("claim-u"), 8).unwrap();
    let src = |call| db.source(&ctx(call), U).unwrap();

    let t1 = db
        .create_task(
            "Core API",
            "v1 goal",
            &json!([]),
            "v124-strict",
            &src("t1"),
            "todo",
        )
        .unwrap();
    let t2 = db
        .create_task(
            "QA Suite",
            "qa goal",
            &json!([]),
            "v124-strict",
            &src("t2"),
            "todo",
        )
        .unwrap();
    let tid1 = t1["id"].as_str().unwrap();
    let tid2 = t2["id"].as_str().unwrap();

    // L2: control chars at start/end MUST be rejected BEFORE trim
    for bad in ["\ndev", "dev\n", "\tdev", "dev\t", "\r\n"] {
        assert!(
            db.create_assignment_with_identity(
                tid1,
                "w-prof",
                &src("bad-ctrl-role"),
                "work",
                Some(bad),
                None,
            )
            .is_err(),
            "leading/trailing control char in role {bad:?} must be rejected"
        );
        assert!(
            db.create_assignment_with_identity(
                tid1,
                "w-prof",
                &src("bad-ctrl-label"),
                "work",
                None,
                Some(bad),
            )
            .is_err(),
            "leading/trailing control char in label {bad:?} must be rejected"
        );
    }

    let a1 = db
        .create_assignment_with_identity(
            tid1,
            "w-prof",
            &src("a1"),
            "work v1",
            Some("dev"),
            Some("Dev·API"),
        )
        .unwrap();
    let a2 = db
        .create_assignment_with_identity(tid2, "w-prof", &src("a2"), "run qa", Some("qa"), None)
        .unwrap();
    let aid1 = a1["id"].as_str().unwrap();
    let aid2 = a2["id"].as_str().unwrap();
    for (aid, sid) in [(aid1, "ws-1"), (aid2, "ws-2")] {
        let ec = db.claim_effect("own").unwrap();
        db.bind_assignment(aid, sid, ec["id"].as_str(), Some("own"))
            .unwrap();
    }
    let mut host_req_1_v1 = String::new();
    let mut host_req_2 = String::new();
    for aid in [aid1, aid2] {
        let es = db.claim_effect("own").unwrap();
        let hreq = es["payload"]["host_request_id"]
            .as_str()
            .unwrap()
            .to_owned();
        if aid == aid1 {
            host_req_1_v1 = hreq;
        } else {
            host_req_2 = hreq;
        }
        db.finish_effect(es["id"].as_str().unwrap(), "own", "sent", &json!({}))
            .unwrap();
    }
    // Bump t1 to revision 2 and send a newer formal send on aid1
    db.update_task(tid1, &json!({"goal": "v2 updated goal"}), &src("bump-t1"))
        .unwrap();
    assert_eq!(db.task_revision(tid1).unwrap(), 2);
    db.queue_send(aid1, "work v2", &src("send-v2")).unwrap();
    let es_v2 = db.claim_effect("own").unwrap();
    let host_req_1_v2 = es_v2["payload"]["host_request_id"]
        .as_str()
        .unwrap()
        .to_owned();
    db.finish_effect(es_v2["id"].as_str().unwrap(), "own", "sent", &json!({}))
        .unwrap();
    db.reply_and_finish(
        &ctx("ack-strict"),
        U,
        "Dispatched",
        "ack",
        Some(tid1),
        None,
        None,
    )
    .unwrap();

    // Current rev-2 silent paused(waiting_for="dependency") on aid1
    let binding_v2 = db.report_binding(aid1, &host_req_1_v2).unwrap();
    let rep_wait = db
        .add_report_with_waiting(
            "ws-1",
            "wt-v2",
            "rep-wait-v2",
            "paused",
            "Waiting on QA schema confirmation",
            &json!([]),
            None,
            Some("dependency"),
            &binding_v2,
            true,
        )
        .unwrap();
    let rid_wait = rep_wait["id"].as_str().unwrap();

    // Peer message aid1 -> aid2 to also verify L2 role="qa" -> "QA #<short>"
    let pm = db
        .send_peer_message(
            aid1,
            aid2,
            "Ready for QA check",
            "question",
            None,
            Some(U),
            "ws-1",
            "wt-v2",
            "pm-qa",
        )
        .unwrap();
    let eff_pm = db.claim_effect("own").unwrap();
    db.finish_effect(eff_pm["id"].as_str().unwrap(), "own", "sent", &json!({}))
        .unwrap();

    // Now inject 4 negative-case reports AFTER rep_wait:
    // (a) Late old-revision (rev 1, superseded send) ready report on aid1
    let binding_v1 = db.report_binding(aid1, &host_req_1_v1).unwrap();
    db.add_report_with_waiting(
        "ws-1",
        "wt-v1-late",
        "rep-late-v1",
        "ready",
        "Stale rev-1 ready",
        &json!([]),
        None,
        None,
        &binding_v1,
        true,
    )
    .unwrap();
    // (b) Direct failed report on aid1
    db.register_direct_message("DM1", "worker", aid1, Some("ws-1"), "direct ping", None)
        .unwrap();
    let dm_eff = db
        .queue_direct_worker_send(
            "DM1",
            aid1,
            "direct ping",
            &json!({"session_id":"ws-1","turn_id":"direct","call_id":"DM1","direct_message_id":"DM1"}),
        )
        .unwrap();
    let ce_dm = db.claim_effect("own").unwrap();
    db.finish_effect(ce_dm["id"].as_str().unwrap(), "own", "sent", &json!({}))
        .unwrap();
    let binding_dm = db
        .report_binding(aid1, dm_eff["host_request_id"].as_str().unwrap())
        .unwrap();
    db.add_report_with_waiting(
        "ws-1",
        "wt-dm",
        "rep-dm-fail",
        "failed",
        "Direct failure should never pollute formal summary",
        &json!([]),
        None,
        None,
        &binding_dm,
        true,
    )
    .unwrap();
    // (c) Unverified report on aid1 (null binding in strict mode)
    db.add_report_with_waiting(
        "ws-1",
        "wt-unv",
        "rep-unv",
        "failed",
        "Unverified failure",
        &json!([]),
        None,
        None,
        &Value::Null,
        true,
    )
    .unwrap();
    // (d) Cross-assignment report on aid2
    let binding_2 = db.report_binding(aid2, &host_req_2).unwrap();
    db.add_report_with_waiting(
        "ws-2",
        "wt-qa",
        "rep-qa-prog",
        "progress",
        "QA in progress",
        &json!([]),
        None,
        None,
        &binding_2,
        true,
    )
    .unwrap();

    // H3: None of those 4 reports may resolve rep_wait on aid1!
    let ui = ReadOnlyLedger::open(&path).unwrap();
    let detail = ui
        .thread_workflow_detail("project:v124-strict")
        .unwrap()
        .unwrap();
    let wait_step = detail.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Report && s.target_ref.as_deref() == Some(rid_wait))
        .unwrap();
    assert!(
        !wait_step.resolved,
        "H3: stale/direct/unverified/cross-assignment reports must not resolve waiting_peer"
    );
    assert_eq!(wait_step.status, "waiting");
    // L2: Verify QA peer identity formatting
    let peer_step = detail.runs[0]
        .steps
        .iter()
        .find(|s| s.id == format!("peer:{}", pm["id"].as_str().unwrap()))
        .unwrap();
    assert_eq!(
        peer_step.to_label.as_deref(),
        Some(format!("QA #{}", &aid2[..6]).as_str())
    );

    // H4: All live summary endpoints MUST still reflect the authoritative paused(dependency) report!
    let check_auth_fields = |v: &Value, label: &str| {
        assert_eq!(v["last_report_kind"], "paused", "{label}: {v}");
        assert_eq!(v["waiting_for"], "dependency", "{label}: {v}");
        assert_eq!(
            v["last_report_summary"], "Waiting on QA schema confirmation",
            "{label}: {v}"
        );
        assert_eq!(v["peer_msg_count"], 1, "{label}: {v}");
    };
    let brief = db.active_assignments_brief(24).unwrap();
    check_auth_fields(
        brief.iter().find(|r| r["assignment_id"] == aid1).unwrap(),
        "active_assignments_brief",
    );
    check_auth_fields(&db.get_assignment(aid1).unwrap(), "get_assignment");
    check_auth_fields(
        &db.list_assignments(tid1, 10).unwrap()[0],
        "list_assignments",
    );
    check_auth_fields(&db.get_task(tid1).unwrap(), "get_task");
    let listed_tasks = db.list_tasks(None, None, 20, Some("v124-strict")).unwrap();
    check_auth_fields(
        listed_tasks.iter().find(|r| r["id"] == tid1).unwrap(),
        "list_tasks",
    );
    let summary = db.summarize_tasks(Some("v124-strict")).unwrap();
    check_auth_fields(
        summary["active_assignments"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["assignment_id"] == aid1)
            .unwrap(),
        "summarize_tasks",
    );
    let mut effs = db.list_effects(None, 20).unwrap();
    db.enrich_effects_assignment_status(&mut effs).unwrap();
    check_auth_fields(
        effs.iter().find(|e| e["assignment_id"] == aid1).unwrap(),
        "enrich_effects_assignment_status",
    );
    let peers_for_qa = db.list_project_peers(aid2).unwrap();
    let p1 = peers_for_qa
        .iter()
        .find(|p| p["assignment_id"] == aid1)
        .unwrap();
    assert_eq!(p1["last_report_kind"], "paused");
    assert_eq!(p1["waiting_for"], "dependency");

    // H3 positive: submitting a valid current rev-2 progress report on aid1 DOES resolve waiting_peer!
    db.add_report_with_waiting(
        "ws-1",
        "wt-v2-resumed",
        "rep-v2-prog",
        "progress",
        "Resumed after QA reply",
        &json!([]),
        None,
        None,
        &binding_v2,
        true,
    )
    .unwrap();
    let detail2 = ui
        .thread_workflow_detail("project:v124-strict")
        .unwrap()
        .unwrap();
    let wait_step2 = detail2.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Report && s.target_ref.as_deref() == Some(rid_wait))
        .unwrap();
    assert!(wait_step2.resolved);
    assert_eq!(wait_step2.status, "done");
}

#[test]
fn v124_h1_review_grants_authorize_revoke_consume_and_security_fences() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();
    db.submit(
        U,
        "[Project: v124-grant]\nImplement API and UI, and auto-release once Reviewer passes",
    )
    .unwrap();
    db.claim(&ctx("claim-u"), 8).unwrap();
    let src = |call| db.source(&ctx(call), U).unwrap();

    let t_dev1 = db
        .create_task(
            "API",
            "build api",
            &json!([]),
            "v124-grant",
            &src("t1"),
            "todo",
        )
        .unwrap();
    let t_dev2 = db
        .create_task(
            "UI",
            "build ui",
            &json!([]),
            "v124-grant",
            &src("t2"),
            "todo",
        )
        .unwrap();
    let t_rev = db
        .create_task(
            "Review",
            "review api+ui",
            &json!([]),
            "v124-grant",
            &src("t3"),
            "todo",
        )
        .unwrap();
    let tid1 = t_dev1["id"].as_str().unwrap();
    let tid2 = t_dev2["id"].as_str().unwrap();
    let tid_rev = t_rev["id"].as_str().unwrap();

    let a_dev1 = db
        .create_assignment_with_identity(
            tid1,
            "w-prof",
            &src("a1"),
            "build api",
            Some("dev"),
            Some("Dev·API"),
        )
        .unwrap();
    let a_dev2 = db
        .create_assignment_with_identity(
            tid2,
            "w-prof",
            &src("a2"),
            "build ui",
            Some("dev"),
            Some("Dev·UI"),
        )
        .unwrap();
    let a_rev = db
        .create_assignment_with_identity(
            tid_rev,
            "w-prof",
            &src("a3"),
            "review all",
            Some("reviewer"),
            Some("Reviewer"),
        )
        .unwrap();
    let aid1 = a_dev1["id"].as_str().unwrap();
    let aid2 = a_dev2["id"].as_str().unwrap();
    let aid_rev = a_rev["id"].as_str().unwrap();

    // Reject non-reviewer role in authorize_review
    assert!(
        db.authorize_review(&ctx("auth-bad-role"), tid1, aid2, &src("auth-bad-role"))
            .is_err()
    );

    // Authorize all 3 tasks (2 dev + 1 independent review task) with idempotency check
    let g1 = db
        .authorize_review(&ctx("auth-1"), tid1, aid_rev, &src("auth-1"))
        .unwrap();
    assert_eq!(g1["status"], "active");
    assert_eq!(g1["authorized_revision"], 1);
    assert_eq!(g1["reviewer_assignment_id"], aid_rev);
    let g1_dupe = db
        .authorize_review(&ctx("auth-1"), tid1, aid_rev, &src("auth-1"))
        .unwrap();
    assert_eq!(g1_dupe["duplicate"], true);
    assert!(
        db.authorize_review(&ctx("auth-1"), tid2, aid_rev, &src("auth-1"))
            .is_err(),
        "same call_id with different task_id must be rejected"
    );

    db.authorize_review(&ctx("auth-2"), tid2, aid_rev, &src("auth-2"))
        .unwrap();
    db.authorize_review(&ctx("auth-rev"), tid_rev, aid_rev, &src("auth-rev"))
        .unwrap();

    // Revoke and re-authorize tid2
    let rev_res = db
        .revoke_review(&ctx("revoke-2"), tid2, &src("revoke-2"))
        .unwrap();
    assert_eq!(rev_res["revoked"], true);
    assert_eq!(rev_res["grant"]["status"], "revoked");
    db.authorize_review(&ctx("reauth-2"), tid2, aid_rev, &src("reauth-2"))
        .unwrap();

    // Bind and dispatch all 3 assignments
    for (aid, sid) in [(aid1, "ws-g1"), (aid2, "ws-g2"), (aid_rev, "ws-grev")] {
        let ec = db.claim_effect("own").unwrap();
        db.bind_assignment(aid, sid, ec["id"].as_str(), Some("own"))
            .unwrap();
    }
    let mut hreq1 = String::new();
    let mut hreq2 = String::new();
    let mut hreq_rev = String::new();
    for aid in [aid1, aid2, aid_rev] {
        let es = db.claim_effect("own").unwrap();
        let hreq = es["payload"]["host_request_id"]
            .as_str()
            .unwrap()
            .to_owned();
        if aid == aid1 {
            hreq1 = hreq;
        } else if aid == aid2 {
            hreq2 = hreq;
        } else {
            hreq_rev = hreq;
        }
        db.finish_effect(es["id"].as_str().unwrap(), "own", "sent", &json!({}))
            .unwrap();
    }

    // Turn 1 ends: U is now 'handled' (no longer claimable for normal source())!
    db.reply_and_finish(
        &ctx("ack-t1"),
        U,
        "Dispatched with review grant",
        "ack",
        Some(tid1),
        None,
        None,
    )
    .unwrap();
    assert!(db.source(&ctx("stale-src"), U).is_err());

    // All 3 workers deliver ready reports
    let b1 = db.report_binding(aid1, &hreq1).unwrap();
    let b2 = db.report_binding(aid2, &hreq2).unwrap();
    let b_rev = db.report_binding(aid_rev, &hreq_rev).unwrap();
    let r1 = db
        .add_report_with_waiting(
            "ws-g1",
            "t1",
            "c1",
            "ready",
            "API ready",
            &json!([]),
            None,
            None,
            &b1,
            true,
        )
        .unwrap();
    let r2 = db
        .add_report_with_waiting(
            "ws-g2",
            "t2",
            "c2",
            "ready",
            "UI ready",
            &json!([]),
            None,
            None,
            &b2,
            true,
        )
        .unwrap();
    let r_rev = db
        .add_report_with_waiting(
            "ws-grev",
            "tr",
            "cr",
            "ready",
            "Both API and UI passed review",
            &json!([]),
            None,
            None,
            &b_rev,
            true,
        )
        .unwrap();
    let rid1 = r1["id"].as_str().unwrap();
    let rid2 = r2["id"].as_str().unwrap();
    let rid_rev = r_rev["id"].as_str().unwrap();
    // Drain notify effects
    for _ in 0..3 {
        let ne = db.claim_effect("own").unwrap();
        db.finish_effect(ne["id"].as_str().unwrap(), "own", "done", &json!({}))
            .unwrap();
    }

    // Without claiming report_id or reviewer_report_id in current Router turn -> rejected!
    let turn2_ctx = |call: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-2","call_id":call});
    assert!(
        db.approve_task_via_review_grant(
            &turn2_ctx("no-claim"),
            tid1,
            rid1,
            rid_rev,
            &json!({"status":"done"}),
        )
        .is_err()
    );

    // Turn 2: ONLY Reviewer's ready report is enqueued and claimed (no user message claimed!)
    db.enqueue_report(rid_rev, "Reviewer passed", Some(U), Some(tid_rev))
        .unwrap();
    db.claim(&turn2_ctx("claim-rev"), 8).unwrap();

    // Security fence: extra changes fields rejected
    assert!(
        db.approve_task_via_review_grant(
            &turn2_ctx("bad-changes"),
            tid1,
            rid1,
            rid_rev,
            &json!({"status":"done","title":"tampered"}),
        )
        .is_err()
    );
    // Security fence: cannot close independent review task before covered dev tasks are done
    assert!(
        db.approve_task_via_review_grant(
            &turn2_ctx("early-rev"),
            tid_rev,
            rid_rev,
            rid_rev,
            &json!({"status":"done"}),
        )
        .is_err()
    );

    // Approve dev1 via review grant -> succeeds!
    let done1 = db
        .approve_task_via_review_grant(
            &turn2_ctx("go-1"),
            tid1,
            rid1,
            rid_rev,
            &json!({"status":"done"}),
        )
        .unwrap();
    assert_eq!(done1["status"], "done");
    assert_eq!(done1["accepted_report_id"], rid1);
    assert_eq!(done1["review_grant_consumed"], true);
    assert_eq!(db.get_assignment(aid1).unwrap()["status"], "ended");
    assert_eq!(db.get_assignment(aid_rev).unwrap()["status"], "dispatched");

    // Still cannot close review task because dev2 is not yet consumed/done
    assert!(
        db.approve_task_via_review_grant(
            &turn2_ctx("mid-rev"),
            tid_rev,
            rid_rev,
            rid_rev,
            &json!({"status":"done"}),
        )
        .is_err()
    );

    // Approve dev2 -> succeeds!
    let done2 = db
        .approve_task_via_review_grant(
            &turn2_ctx("go-2"),
            tid2,
            rid2,
            rid_rev,
            &json!({"status":"done"}),
        )
        .unwrap();
    assert_eq!(done2["status"], "done");

    // Now all covered dev tasks are consumed & done -> closing independent review task succeeds!
    let done_rev = db
        .approve_task_via_review_grant(
            &turn2_ctx("go-rev"),
            tid_rev,
            rid_rev,
            rid_rev,
            &json!({"status":"done"}),
        )
        .unwrap();
    assert_eq!(done_rev["status"], "done");
    assert_eq!(done_rev["accepted_report_id"], rid_rev);
    assert_eq!(db.get_assignment(aid_rev).unwrap()["status"], "ended");
    // Idempotent replay of go-rev succeeds with duplicate=true
    let done_rev_dupe = db
        .approve_task_via_review_grant(
            &turn2_ctx("go-rev"),
            tid_rev,
            rid_rev,
            rid_rev,
            &json!({"status":"done"}),
        )
        .unwrap();
    assert_eq!(done_rev_dupe["duplicate"], true);
    db.finish(&turn2_ctx("fin-rev"), &format!("report-{rid_rev}"))
        .unwrap();

    // Security fence: standalone single-task reviewer grant (no dev tasks) CANNOT self-approve,
    // and revision bump / reviewer retirement auto-revokes active grants!
    db.submit(V, "[Project: v124-solo]\nSolo check").unwrap();
    let turn3_ctx = |call: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-3","call_id":call});
    db.claim(&turn3_ctx("claim-v"), 8).unwrap();
    let src_v = |call| db.source(&turn3_ctx(call), V).unwrap();
    let t_solo = db
        .create_task(
            "Solo Rev",
            "self check",
            &json!([]),
            "v124-solo",
            &src_v("ts"),
            "todo",
        )
        .unwrap();
    let tid_solo = t_solo["id"].as_str().unwrap();
    let a_solo = db
        .create_assignment_with_identity(
            tid_solo,
            "w-prof",
            &src_v("as"),
            "review self",
            Some("reviewer"),
            Some("SoloRev"),
        )
        .unwrap();
    let aid_solo = a_solo["id"].as_str().unwrap();
    db.authorize_review(
        &turn3_ctx("auth-solo"),
        tid_solo,
        aid_solo,
        &src_v("auth-solo"),
    )
    .unwrap();
    let ec_s = db.claim_effect("own").unwrap();
    db.bind_assignment(aid_solo, "ws-solo", ec_s["id"].as_str(), Some("own"))
        .unwrap();
    let es_s = db.claim_effect("own").unwrap();
    let hreq_s = es_s["payload"]["host_request_id"]
        .as_str()
        .unwrap()
        .to_owned();
    db.finish_effect(es_s["id"].as_str().unwrap(), "own", "sent", &json!({}))
        .unwrap();
    db.reply_and_finish(
        &turn3_ctx("ack-v"),
        V,
        "Dispatched solo",
        "ack",
        Some(tid_solo),
        None,
        None,
    )
    .unwrap();
    let b_s = db.report_binding(aid_solo, &hreq_s).unwrap();
    let r_s = db
        .add_report_with_waiting(
            "ws-solo",
            "ts1",
            "cs1",
            "ready",
            "Self approved",
            &json!([]),
            None,
            None,
            &b_s,
            true,
        )
        .unwrap();
    let rid_s = r_s["id"].as_str().unwrap();
    db.enqueue_report(rid_s, "Solo ready", Some(V), Some(tid_solo))
        .unwrap();
    let turn4_ctx = |call: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-4","call_id":call});
    db.claim(&turn4_ctx("claim-s"), 8).unwrap();
    assert!(
        db.approve_task_via_review_grant(
            &turn4_ctx("self-approve"),
            tid_solo,
            rid_s,
            rid_s,
            &json!({"status":"done"}),
        )
        .is_err(),
        "standalone reviewer task with zero covered dev tasks must NEVER self-approve"
    );
    // Retiring reviewer assignment auto-revokes active grant
    db.transition_assignment(aid_solo, "ended", &Value::Null)
        .unwrap();
    let g_after_retire = db
        .all(
            "SELECT status FROM task_review_grants WHERE task_id=?",
            [tid_solo],
        )
        .unwrap();
    assert_eq!(g_after_retire[0]["status"], "revoked");
}

#[test]
fn v124_round2_audit_h1abc_h4a_h3a_edge_cases() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();

    // --- H1-A & H1-B (auto-revocation on revision bump, formal rework send, dev rotate_worker,
    //     stale pre-grant R-ok, dev-v1 < R-ok < dev-v2 mismatch, and grant < R-ok < first_dev_ready) ---
    db.submit(U, "[Project: r2-audit]\nBuild and auto-approve on review")
        .unwrap();
    db.claim(&ctx("claim-u"), 8).unwrap();
    let src = |call| db.source(&ctx(call), U).unwrap();

    let t_dev = db
        .create_task(
            "DevTask",
            "v1",
            &json!([]),
            "r2-audit",
            &src("t-dev"),
            "todo",
        )
        .unwrap();
    let t_conc = db
        .create_task(
            "ConcDev",
            "v1",
            &json!([]),
            "r2-audit",
            &src("t-conc"),
            "todo",
        )
        .unwrap();
    let t_rev = db
        .create_task(
            "RevTask",
            "review",
            &json!([]),
            "r2-audit",
            &src("t-rev"),
            "todo",
        )
        .unwrap();
    let tid_dev = t_dev["id"].as_str().unwrap();
    let tid_conc = t_conc["id"].as_str().unwrap();
    let tid_rev = t_rev["id"].as_str().unwrap();

    let a_dev = db
        .create_assignment_with_identity(
            tid_dev,
            "w-prof",
            &src("a-dev"),
            "build",
            Some("dev"),
            Some("Dev"),
        )
        .unwrap();
    let a_conc = db
        .create_assignment_with_identity(
            tid_conc,
            "w-prof",
            &src("a-conc"),
            "build conc",
            Some("dev"),
            Some("Conc"),
        )
        .unwrap();
    let a_rev = db
        .create_assignment_with_identity(
            tid_rev,
            "w-prof",
            &src("a-rev"),
            "review",
            Some("reviewer"),
            Some("Reviewer"),
        )
        .unwrap();
    let aid_dev = a_dev["id"].as_str().unwrap();
    let aid_conc = a_conc["id"].as_str().unwrap();
    let aid_rev = a_rev["id"].as_str().unwrap();

    for (aid, sid) in [(aid_dev, "ws-d1"), (aid_conc, "ws-c1"), (aid_rev, "ws-r1")] {
        let ec = db.claim_effect("own").unwrap();
        db.bind_assignment(aid, sid, ec["id"].as_str(), Some("own"))
            .unwrap();
    }
    let mut send_id_dev = String::new();
    let mut hreq_dev = String::new();
    let mut hreq_conc = String::new();
    let mut hreq_rev = String::new();
    for aid in [aid_dev, aid_conc, aid_rev] {
        let es = db.claim_effect("own").unwrap();
        let eid = es["id"].as_str().unwrap().to_owned();
        let hreq = es["payload"]["host_request_id"]
            .as_str()
            .unwrap()
            .to_owned();
        if aid == aid_dev {
            send_id_dev = eid.clone();
            hreq_dev = hreq;
        } else if aid == aid_conc {
            hreq_conc = hreq;
        } else {
            hreq_rev = hreq;
        }
        db.finish_effect(&eid, "own", "sent", &json!({})).unwrap();
    }

    // H1-B(1): task revision bump (changing goal) auto-revokes active grant
    db.authorize_review(&ctx("auth-revbump"), tid_dev, aid_rev, &src("auth-revbump"))
        .unwrap();
    db.update_task(tid_dev, &json!({"goal": "v2 goal"}), &src("bump-goal"))
        .unwrap();
    assert_eq!(
        db.all(
            "SELECT status FROM task_review_grants WHERE task_id=?",
            [tid_dev]
        )
        .unwrap()[0]["status"],
        "revoked"
    );

    // H1-B(2): formal rework send via queue_send auto-revokes active grant
    db.authorize_review(&ctx("auth-rework"), tid_dev, aid_rev, &src("auth-rework"))
        .unwrap();
    db.queue_send(aid_dev, "rework v2", &src("send-rework"))
        .unwrap();
    assert_eq!(
        db.all(
            "SELECT status FROM task_review_grants WHERE task_id=?",
            [tid_dev]
        )
        .unwrap()[0]["status"],
        "revoked"
    );
    let es_rw = db.claim_effect("own").unwrap();
    let send_id_rw = es_rw["id"].as_str().unwrap().to_owned();
    let hreq_rw = es_rw["payload"]["host_request_id"]
        .as_str()
        .unwrap()
        .to_owned();
    db.finish_effect(&send_id_rw, "own", "sent", &json!({}))
        .unwrap();

    // H1-B(3) + H4-A(1): dev assignment rotate_worker auto-revokes active grant AND hides old session report while pending
    let b_rw = db.report_binding(aid_dev, &hreq_rw).unwrap();
    db.add_report_with_waiting(
        "ws-d1",
        "wt-d1-rw",
        "rep-d1-dep",
        "paused",
        "Old session waiting peer",
        &json!([]),
        None,
        Some("dependency"),
        &b_rw,
        true,
    )
    .unwrap();
    db.record_send_turn_binding(&send_id_rw, aid_dev, "ws-d1", Some(&hreq_rw), "wt-d1-rw")
        .unwrap();
    db.record_send_turn_settlement(
        "ws-d1",
        "wt-d1-rw",
        std::slice::from_ref(&hreq_rw),
        "completed",
        1_000,
    )
    .unwrap();
    assert_eq!(
        db.get_assignment(aid_dev).unwrap()["last_report_kind"],
        "paused"
    );
    db.authorize_review(&ctx("auth-rot"), tid_dev, aid_rev, &src("auth-rot"))
        .unwrap();
    db.record_send_turn_binding(
        &send_id_dev,
        aid_dev,
        "ws-d1",
        Some(&hreq_dev),
        "wt-d1-init",
    )
    .unwrap();
    db.record_send_turn_settlement(
        "ws-d1",
        "wt-d1-init",
        std::slice::from_ref(&hreq_dev),
        "completed",
        900,
    )
    .unwrap();
    db.rotate_worker(aid_dev, "ws-d1", Some(&send_id_rw))
        .unwrap();
    assert_eq!(
        db.all(
            "SELECT status FROM task_review_grants WHERE task_id=?",
            [tid_dev]
        )
        .unwrap()[0]["status"],
        "revoked"
    );
    // H4-A(1): while aid_dev is pending rotation (session_id IS NULL), no stale report leaks!
    let brief_rot = db.active_assignments_brief(24).unwrap();
    let dev_brief_rot = brief_rot
        .iter()
        .find(|r| r["assignment_id"] == aid_dev)
        .unwrap();
    assert!(dev_brief_rot["last_report_kind"].is_null());
    assert!(dev_brief_rot["waiting_for"].is_null());
    let peers_rot = db.list_project_peers(aid_rev).unwrap();
    let dev_peer_rot = peers_rot
        .iter()
        .find(|p| p["assignment_id"] == aid_dev)
        .unwrap();
    assert!(dev_peer_rot["last_report_kind"].is_null());
    assert!(dev_peer_rot["waiting_for"].is_null());

    // Re-bind aid_dev to new session ws-d2 and send fresh task prompt
    let ec_rot = db.claim_effect("own").unwrap();
    db.bind_assignment(aid_dev, "ws-d2", ec_rot["id"].as_str(), Some("own"))
        .unwrap();
    db.queue_send(aid_dev, "continue on ws-d2", &src("send-d2"))
        .unwrap();
    let es_d2 = db.claim_effect("own").unwrap();
    let hreq_d2 = es_d2["payload"]["host_request_id"]
        .as_str()
        .unwrap()
        .to_owned();
    db.finish_effect(es_d2["id"].as_str().unwrap(), "own", "sent", &json!({}))
        .unwrap();

    // Reviewer produces an OLD R-ok BEFORE tid_dev/tid_conc are re-authorized (H1-B(4))
    let b_rev = db.report_binding(aid_rev, &hreq_rev).unwrap();
    let r_old_ok = db
        .add_report_with_waiting(
            "ws-r1",
            "wt-r1-old",
            "rep-r-old-ok",
            "ready",
            "Old review pass before re-auth",
            &json!([]),
            None,
            None,
            &b_rev,
            true,
        )
        .unwrap();
    let rid_old_ok = r_old_ok["id"].as_str().unwrap();
    let ne_old = db.claim_effect("own").unwrap();
    db.finish_effect(ne_old["id"].as_str().unwrap(), "own", "done", &json!({}))
        .unwrap();

    // Re-authorize tid_dev & tid_conc AFTER r_old_ok
    let stale_src_captured = src("captured-before-finish");
    db.authorize_review(
        &ctx("auth-final-dev"),
        tid_dev,
        aid_rev,
        &src("auth-final-dev"),
    )
    .unwrap();
    db.authorize_review(
        &ctx("auth-final-conc"),
        tid_conc,
        aid_rev,
        &src("auth-final-conc"),
    )
    .unwrap();

    // Finish U -> U is now 'handled'
    db.reply_and_finish(
        &ctx("fin-u"),
        U,
        "Dispatched",
        "ack",
        Some(tid_dev),
        None,
        None,
    )
    .unwrap();

    // H1-A: Reusing stale_src_captured after U is 'handled' MUST be rejected inside write tx!
    assert!(
        db.authorize_review(&ctx("late-auth"), tid_rev, aid_rev, &stale_src_captured)
            .is_err(),
        "H1-A: authorize_review must reject stale source after user input is handled"
    );
    assert!(
        db.revoke_review(&ctx("late-revoke"), tid_dev, &stale_src_captured)
            .is_err(),
        "H1-A: revoke_review must reject stale source after user input is handled"
    );

    // H1-B(4) & H1-B(5):
    // Dev submits dev-v1 -> Reviewer submits new R-ok -> Dev submits dev-v2 (unreviewed!)
    let b_d2 = db.report_binding(aid_dev, &hreq_d2).unwrap();
    let _r_dev_v1 = db
        .add_report_with_waiting(
            "ws-d2",
            "wt-d2-1",
            "rep-dev-v1",
            "ready",
            "dev v1 delivery",
            &json!([]),
            None,
            None,
            &b_d2,
            true,
        )
        .unwrap();
    let r_new_ok = db
        .add_report_with_waiting(
            "ws-r1",
            "wt-r1-new",
            "rep-r-new-ok",
            "ready",
            "Reviewed dev-v1 and conc",
            &json!([]),
            None,
            None,
            &b_rev,
            true,
        )
        .unwrap();
    let rid_new_ok = r_new_ok["id"].as_str().unwrap();
    let r_dev_v2 = db
        .add_report_with_waiting(
            "ws-d2",
            "wt-d2-2",
            "rep-dev-v2",
            "ready",
            "dev v2 unreviewed change",
            &json!([]),
            None,
            None,
            &b_d2,
            true,
        )
        .unwrap();
    let rid_dev_v2 = r_dev_v2["id"].as_str().unwrap();
    let b_conc = db.report_binding(aid_conc, &hreq_conc).unwrap();
    let r_conc_first = db
        .add_report_with_waiting(
            "ws-c1",
            "wt-c1-1",
            "rep-conc-first",
            "ready",
            "Conc first ready after peer review",
            &json!([]),
            None,
            None,
            &b_conc,
            true,
        )
        .unwrap();
    let rid_conc_first = r_conc_first["id"].as_str().unwrap();
    for _ in 0..4 {
        let ne = db.claim_effect("own").unwrap();
        db.finish_effect(ne["id"].as_str().unwrap(), "own", "done", &json!({}))
            .unwrap();
    }

    db.enqueue_report(rid_old_ok, "old rev", Some(U), Some(tid_rev))
        .unwrap();
    db.enqueue_report(rid_new_ok, "new rev", Some(U), Some(tid_rev))
        .unwrap();
    let t2_ctx = |call: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":"turn-r2","call_id":call});
    db.claim(&t2_ctx("claim-r2"), 8).unwrap();

    // H1-B(4): pre-grant rid_old_ok MUST be rejected
    assert!(
        db.approve_task_via_review_grant(
            &t2_ctx("use-old-ok"),
            tid_conc,
            rid_conc_first,
            rid_old_ok,
            &json!({"status":"done"}),
        )
        .is_err(),
        "H1-B: Reviewer report predating authorization must be rejected"
    );
    // H1-B(5) negative: dev-v1 < rid_new_ok < dev-v2 mismatch MUST be rejected
    assert!(
        db.approve_task_via_review_grant(
            &t2_ctx("mismatch-v2"),
            tid_dev,
            rid_dev_v2,
            rid_new_ok,
            &json!({"status":"done"}),
        )
        .is_err(),
        "H1-B: dev-v1 < R-ok < dev-v2 mismatch must be rejected"
    );
    // H1-B(5) positive: grant < rid_new_ok < first_conc_ready (no earlier conc ready) MUST SUCCEED
    let conc_done = db
        .approve_task_via_review_grant(
            &t2_ctx("conc-pass"),
            tid_conc,
            rid_conc_first,
            rid_new_ok,
            &json!({"status":"done"}),
        )
        .unwrap();
    assert_eq!(conc_done["status"], "done");
    db.finish(&t2_ctx("fin-old"), &format!("report-{rid_old_ok}"))
        .unwrap();
    db.finish(&t2_ctx("fin-new"), &format!("report-{rid_new_ok}"))
        .unwrap();

    // --- H1-C: Cross-source_message_id Reviewer closing fence ---
    let u1 = "11111111111111111111111111111111";
    let u2 = "22222222222222222222222222222222";
    let c_ctx = |turn: &str, call: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":turn,"call_id":call});
    db.submit(u1, "[Project: r2-cross]\nBatch 1 with D1 and R")
        .unwrap();
    db.claim(&c_ctx("tc1", "cl1"), 8).unwrap();
    let src1 = |call| db.source(&c_ctx("tc1", call), u1).unwrap();
    let td1 = db
        .create_task("D1", "d1", &json!([]), "r2-cross", &src1("td1"), "todo")
        .unwrap();
    let tr = db
        .create_task("R", "rev", &json!([]), "r2-cross", &src1("tr"), "todo")
        .unwrap();
    let tid_d1 = td1["id"].as_str().unwrap();
    let tid_r = tr["id"].as_str().unwrap();
    let ad1 = db
        .create_assignment_with_identity(
            tid_d1,
            "w-prof",
            &src1("ad1"),
            "d1",
            Some("dev"),
            Some("D1"),
        )
        .unwrap();
    let ar = db
        .create_assignment_with_identity(
            tid_r,
            "w-prof",
            &src1("ar"),
            "rev",
            Some("reviewer"),
            Some("R"),
        )
        .unwrap();
    let aid_d1 = ad1["id"].as_str().unwrap();
    let aid_r = ar["id"].as_str().unwrap();
    db.authorize_review(&c_ctx("tc1", "gd1"), tid_d1, aid_r, &src1("gd1"))
        .unwrap();
    db.authorize_review(&c_ctx("tc1", "gr"), tid_r, aid_r, &src1("gr"))
        .unwrap();
    for (aid, sid) in [(aid_d1, "ws-xd1"), (aid_r, "ws-xr")] {
        let ec = db.claim_effect("own").unwrap();
        db.bind_assignment(aid, sid, ec["id"].as_str(), Some("own"))
            .unwrap();
    }
    let mut hreq_xd1 = String::new();
    let mut hreq_xr = String::new();
    for aid in [aid_d1, aid_r] {
        let es = db.claim_effect("own").unwrap();
        let hreq = es["payload"]["host_request_id"]
            .as_str()
            .unwrap()
            .to_owned();
        if aid == aid_d1 {
            hreq_xd1 = hreq;
        } else {
            hreq_xr = hreq;
        }
        db.finish_effect(es["id"].as_str().unwrap(), "own", "sent", &json!({}))
            .unwrap();
    }
    db.reply_and_finish(
        &c_ctx("tc1", "ack1"),
        u1,
        "ok",
        "ack",
        Some(tid_d1),
        None,
        None,
    )
    .unwrap();

    db.submit(u2, "[Project: r2-cross]\nBatch 2 adds D2 to same R")
        .unwrap();
    db.claim(&c_ctx("tc2", "cl2"), 8).unwrap();
    let src2 = |call| db.source(&c_ctx("tc2", call), u2).unwrap();
    let td2 = db
        .create_task("D2", "d2", &json!([]), "r2-cross", &src2("td2"), "todo")
        .unwrap();
    let tid_d2 = td2["id"].as_str().unwrap();
    let ad2 = db
        .create_assignment_with_identity(
            tid_d2,
            "w-prof",
            &src2("ad2"),
            "d2",
            Some("dev"),
            Some("D2"),
        )
        .unwrap();
    let aid_d2 = ad2["id"].as_str().unwrap();
    db.authorize_review(&c_ctx("tc2", "gd2"), tid_d2, aid_r, &src2("gd2"))
        .unwrap();
    let ec_d2 = db.claim_effect("own").unwrap();
    db.bind_assignment(aid_d2, "ws-xd2", ec_d2["id"].as_str(), Some("own"))
        .unwrap();
    let es_xd2 = db.claim_effect("own").unwrap();
    let hreq_xd2 = es_xd2["payload"]["host_request_id"]
        .as_str()
        .unwrap()
        .to_owned();
    db.finish_effect(es_xd2["id"].as_str().unwrap(), "own", "sent", &json!({}))
        .unwrap();
    db.reply_and_finish(
        &c_ctx("tc2", "ack2"),
        u2,
        "ok",
        "ack",
        Some(tid_d2),
        None,
        None,
    )
    .unwrap();

    let b_xd1 = db.report_binding(aid_d1, &hreq_xd1).unwrap();
    let b_xd2 = db.report_binding(aid_d2, &hreq_xd2).unwrap();
    let b_xr = db.report_binding(aid_r, &hreq_xr).unwrap();
    let rd1 = db
        .add_report_with_waiting(
            "ws-xd1",
            "tx1",
            "cx1",
            "ready",
            "d1 ready",
            &json!([]),
            None,
            None,
            &b_xd1,
            true,
        )
        .unwrap();
    let rd2 = db
        .add_report_with_waiting(
            "ws-xd2",
            "tx2",
            "cx2",
            "ready",
            "d2 ready",
            &json!([]),
            None,
            None,
            &b_xd2,
            true,
        )
        .unwrap();
    let rr = db
        .add_report_with_waiting(
            "ws-xr",
            "txr",
            "cxr",
            "ready",
            "all reviewed",
            &json!([]),
            None,
            None,
            &b_xr,
            true,
        )
        .unwrap();
    let rid_d1 = rd1["id"].as_str().unwrap();
    let rid_d2 = rd2["id"].as_str().unwrap();
    let rid_r = rr["id"].as_str().unwrap();
    for _ in 0..3 {
        let ne = db.claim_effect("own").unwrap();
        db.finish_effect(ne["id"].as_str().unwrap(), "own", "done", &json!({}))
            .unwrap();
    }
    db.enqueue_report(rid_r, "R ready", Some(u1), Some(tid_r))
        .unwrap();
    db.claim(&c_ctx("tc3", "cl3"), 8).unwrap();
    db.approve_task_via_review_grant(
        &c_ctx("tc3", "app-d1"),
        tid_d1,
        rid_d1,
        rid_r,
        &json!({"status":"done"}),
    )
    .unwrap();
    assert!(
        db.approve_task_via_review_grant(
            &c_ctx("tc3", "early-r"),
            tid_r,
            rid_r,
            rid_r,
            &json!({"status":"done"}),
        )
        .is_err(),
        "H1-C: cannot close R while another user turn's D2 grant is still active"
    );
    assert_eq!(
        db.all(
            "SELECT status FROM task_review_grants WHERE task_id=?",
            [tid_d2]
        )
        .unwrap()[0]["status"],
        "active"
    );
    db.approve_task_via_review_grant(
        &c_ctx("tc3", "app-d2"),
        tid_d2,
        rid_d2,
        rid_r,
        &json!({"status":"done"}),
    )
    .unwrap();
    let done_r = db
        .approve_task_via_review_grant(
            &c_ctx("tc3", "app-r"),
            tid_r,
            rid_r,
            rid_r,
            &json!({"status":"done"}),
        )
        .unwrap();
    assert_eq!(done_r["status"], "done");
    db.finish(&c_ctx("tc3", "fin-r"), &format!("report-{rid_r}"))
        .unwrap();

    // --- H4-A(2): Legacy unversioned (no report_revisions) rev-1 report superseded by newer send ---
    let u3 = "33333333333333333333333333333333";
    db.submit(u3, "[Project: r2-leg]\nLegacy supersede + clock rollback")
        .unwrap();
    db.claim(&c_ctx("tc4", "cl4"), 8).unwrap();
    let src4 = |call| db.source(&c_ctx("tc4", call), u3).unwrap();
    let t_leg = db
        .create_task("LegTask", "g", &json!([]), "r2-leg", &src4("tleg"), "todo")
        .unwrap();
    let t_clk = db
        .create_task("ClkTask", "g", &json!([]), "r2-leg", &src4("tclk"), "todo")
        .unwrap();
    let tid_leg = t_leg["id"].as_str().unwrap();
    let tid_clk = t_clk["id"].as_str().unwrap();
    let a_leg = db
        .create_assignment_with_identity(
            tid_leg,
            "w-prof",
            &src4("aleg"),
            "work",
            Some("dev"),
            Some("Leg"),
        )
        .unwrap();
    let a_clk = db
        .create_assignment_with_identity(
            tid_clk,
            "w-prof",
            &src4("aclk"),
            "work",
            Some("dev"),
            Some("Clk"),
        )
        .unwrap();
    let aid_leg = a_leg["id"].as_str().unwrap();
    let aid_clk = a_clk["id"].as_str().unwrap();
    for (aid, sid) in [(aid_leg, "ws-leg"), (aid_clk, "ws-clk")] {
        let ec = db.claim_effect("own").unwrap();
        db.bind_assignment(aid, sid, ec["id"].as_str(), Some("own"))
            .unwrap();
    }
    let mut hreq_clk = String::new();
    let mut clk_send_ts = 0_i64;
    for aid in [aid_leg, aid_clk] {
        let es = db.claim_effect("own").unwrap();
        if aid == aid_clk {
            hreq_clk = es["payload"]["host_request_id"]
                .as_str()
                .unwrap()
                .to_owned();
            clk_send_ts = es["created_at"].as_i64().unwrap();
        }
        db.finish_effect(es["id"].as_str().unwrap(), "own", "sent", &json!({}))
            .unwrap();
    }
    db.add_report_with_waiting(
        "ws-leg",
        "wt-leg-1",
        "c-leg-1",
        "paused",
        "Legacy rev1 wait",
        &json!([]),
        None,
        Some("dependency"),
        &Value::Null,
        false,
    )
    .unwrap();
    assert_eq!(
        db.get_assignment(aid_leg).unwrap()["last_report_kind"],
        "paused"
    );
    db.queue_send(aid_leg, "new formal send", &src4("leg-send-2"))
        .unwrap();
    let es_leg2 = db.claim_effect("own").unwrap();
    db.finish_effect(es_leg2["id"].as_str().unwrap(), "own", "sent", &json!({}))
        .unwrap();
    db.reply_and_finish(
        &c_ctx("tc4", "ack4"),
        u3,
        "ok",
        "ack",
        Some(tid_leg),
        None,
        None,
    )
    .unwrap();
    assert!(
        db.get_assignment(aid_leg).unwrap()["last_report_kind"].is_null(),
        "H4-A: legacy report superseded by newer send must not appear in summary"
    );
    let peers_from_clk = db.list_project_peers(aid_clk).unwrap();
    let leg_peer = peers_from_clk
        .iter()
        .find(|p| p["assignment_id"] == aid_leg)
        .unwrap();
    assert!(leg_peer["last_report_kind"].is_null());

    // --- H3-A: Clock rollback between two consecutive dependency waits on same send/revision ---
    let b_clk = db.report_binding(aid_clk, &hreq_clk).unwrap();
    let r_clk1 = db
        .add_report_with_waiting(
            "ws-clk",
            "wt-clk-1",
            "c-clk-1",
            "paused",
            "First wait",
            &json!([]),
            None,
            Some("dependency"),
            &b_clk,
            true,
        )
        .unwrap();
    let r_clk2 = db
        .add_report_with_waiting(
            "ws-clk",
            "wt-clk-2",
            "c-clk-2",
            "paused",
            "Second wait after clock rollback",
            &json!([]),
            None,
            Some("dependency"),
            &b_clk,
            true,
        )
        .unwrap();
    let rid_clk1 = r_clk1["id"].as_str().unwrap();
    let rid_clk2 = r_clk2["id"].as_str().unwrap();
    db.with_db(|c| {
        c.execute(
            "UPDATE reports SET created_at=?1 WHERE id=?2",
            rusqlite::params![clk_send_ts + 100, rid_clk1],
        )
        .map_err(|e| e.to_string())?;
        c.execute(
            "UPDATE reports SET created_at=?1 WHERE id=?2",
            rusqlite::params![clk_send_ts + 99, rid_clk2],
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    })
    .unwrap();

    let ui = ReadOnlyLedger::open(&path).unwrap();
    let detail_leg = ui
        .thread_workflow_detail("project:r2-leg")
        .unwrap()
        .unwrap();
    let step_clk1 = detail_leg.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Report && s.target_ref.as_deref() == Some(rid_clk1))
        .unwrap();
    let step_clk2 = detail_leg.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Report && s.target_ref.as_deref() == Some(rid_clk2))
        .unwrap();
    assert!(
        step_clk1.resolved,
        "H3-A: earlier rowid r1 must be resolved"
    );
    assert_eq!(step_clk1.status, "done");
    assert!(
        !step_clk2.resolved,
        "H3-A: later rowid r2 must NOT be mutually resolved despite clock rollback"
    );
    assert_eq!(step_clk2.status, "waiting");
    let exec_clk = detail_leg.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute && s.secondary_ref.as_deref() == Some(aid_clk))
        .unwrap();
    assert_eq!(exec_clk.status, "waiting");
    assert_eq!(exec_clk.badge.as_deref(), Some("waiting_peer"));
}

#[test]
fn v124_round3_audit_h1b123_and_h3a_cross_send_clock_rollback() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router").unwrap();

    let rctx = |turn: &str, call: &str| json!({"host_id":"host","host_incarnation":"inc","agent_id":"router-agent","session_id":"router","turn_id":turn,"call_id":call});

    // --- H1-B.1 (grant < R-ok < D1 < D2 rejected) & H1-B.2 (R-ok(ts+101) -> D1 -> R-fail(ts+99, higher rowid) rejected) ---
    db.submit(
        U,
        "[Project: r3-b12]\nTest R-ok->D1->D2 and clock rollback fail",
    )
    .unwrap();
    db.claim(&rctx("t1", "c1"), 8).unwrap();
    let src1 = |call| db.source(&rctx("t1", call), U).unwrap();

    let td_a = db
        .create_task("DevA", "goal a", &json!([]), "r3-b12", &src1("ta"), "todo")
        .unwrap();
    let td_b = db
        .create_task("DevB", "goal b", &json!([]), "r3-b12", &src1("tb"), "todo")
        .unwrap();
    let tr = db
        .create_task("Rev", "review", &json!([]), "r3-b12", &src1("tr"), "todo")
        .unwrap();
    let tid_a = td_a["id"].as_str().unwrap();
    let tid_b = td_b["id"].as_str().unwrap();
    let tid_r = tr["id"].as_str().unwrap();

    let aa = db
        .create_assignment_with_identity(
            tid_a,
            "w-prof",
            &src1("aa"),
            "a",
            Some("dev"),
            Some("DevA"),
        )
        .unwrap();
    let ab = db
        .create_assignment_with_identity(
            tid_b,
            "w-prof",
            &src1("ab"),
            "b",
            Some("dev"),
            Some("DevB"),
        )
        .unwrap();
    let ar = db
        .create_assignment_with_identity(
            tid_r,
            "w-prof",
            &src1("ar"),
            "rev",
            Some("reviewer"),
            Some("Rev"),
        )
        .unwrap();
    let aid_a = aa["id"].as_str().unwrap();
    let aid_b = ab["id"].as_str().unwrap();
    let aid_r = ar["id"].as_str().unwrap();

    db.authorize_review(&rctx("t1", "ga"), tid_a, aid_r, &src1("ga"))
        .unwrap();
    db.authorize_review(&rctx("t1", "gb"), tid_b, aid_r, &src1("gb"))
        .unwrap();
    for (aid, sid) in [(aid_a, "ws-a"), (aid_b, "ws-b"), (aid_r, "ws-r")] {
        let ec = db.claim_effect("own").unwrap();
        db.bind_assignment(aid, sid, ec["id"].as_str(), Some("own"))
            .unwrap();
    }
    let mut hreq_a = String::new();
    let mut hreq_b = String::new();
    let mut hreq_r = String::new();
    for aid in [aid_a, aid_b, aid_r] {
        let es = db.claim_effect("own").unwrap();
        let hreq = es["payload"]["host_request_id"]
            .as_str()
            .unwrap()
            .to_owned();
        if aid == aid_a {
            hreq_a = hreq;
        } else if aid == aid_b {
            hreq_b = hreq;
        } else {
            hreq_r = hreq;
        }
        db.finish_effect(es["id"].as_str().unwrap(), "own", "sent", &json!({}))
            .unwrap();
    }
    db.reply_and_finish(&rctx("t1", "ack1"), U, "ok", "ack", Some(tid_a), None, None)
        .unwrap();

    let ba = db.report_binding(aid_a, &hreq_a).unwrap();
    let bb = db.report_binding(aid_b, &hreq_b).unwrap();
    let br = db.report_binding(aid_r, &hreq_r).unwrap();

    // H1-B.1: grant < R-ok < D1 < D2 on DevA
    let r_ok = db
        .add_report_with_waiting(
            "ws-r",
            "wr1",
            "cr1",
            "ready",
            "R-ok",
            &json!([]),
            None,
            None,
            &br,
            true,
        )
        .unwrap();
    let rid_ok = r_ok["id"].as_str().unwrap();
    let _da1 = db
        .add_report_with_waiting(
            "ws-a",
            "wa1",
            "ca1",
            "ready",
            "D1",
            &json!([]),
            None,
            None,
            &ba,
            true,
        )
        .unwrap();
    let da2 = db
        .add_report_with_waiting(
            "ws-a",
            "wa2",
            "ca2",
            "ready",
            "D2 unreviewed",
            &json!([]),
            None,
            None,
            &ba,
            true,
        )
        .unwrap();
    let rid_da2 = da2["id"].as_str().unwrap();
    let db1 = db
        .add_report_with_waiting(
            "ws-b",
            "wb1",
            "cb1",
            "ready",
            "DevB D1",
            &json!([]),
            None,
            None,
            &bb,
            true,
        )
        .unwrap();
    let rid_db1 = db1["id"].as_str().unwrap();
    for _ in 0..4 {
        let ne = db.claim_effect("own").unwrap();
        db.finish_effect(ne["id"].as_str().unwrap(), "own", "done", &json!({}))
            .unwrap();
    }
    db.enqueue_report(rid_ok, "R-ok", Some(U), Some(tid_r))
        .unwrap();
    db.claim(&rctx("t2", "c2"), 8).unwrap();
    assert!(
        db.approve_task_via_review_grant(
            &rctx("t2", "app-a2"),
            tid_a,
            rid_da2,
            rid_ok,
            &json!({"status":"done"}),
        )
        .is_err(),
        "H1-B.1: grant < R-ok < D1 < D2 must be rejected"
    );

    // H1-B.2: R-ok(ts=base+101) -> DevB D1 -> R-fail(ts=base+99, higher rowid!) MUST reject DevB approval!
    let r_fail = db
        .add_report_with_waiting(
            "ws-r",
            "wr2",
            "cr2",
            "failed",
            "R-fail after rollback",
            &json!([]),
            None,
            None,
            &br,
            true,
        )
        .unwrap();
    let rid_fail = r_fail["id"].as_str().unwrap();
    let ne_fail = db.claim_effect("own").unwrap();
    db.finish_effect(ne_fail["id"].as_str().unwrap(), "own", "done", &json!({}))
        .unwrap();
    let base_ts = r_ok["created_at"].as_i64().unwrap();
    db.with_db(|c| {
        c.execute(
            "UPDATE reports SET created_at=?1 WHERE id=?2",
            rusqlite::params![base_ts + 101, rid_ok],
        )
        .map_err(|e| e.to_string())?;
        c.execute(
            "UPDATE reports SET created_at=?1 WHERE id=?2",
            rusqlite::params![base_ts + 99, rid_fail],
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    })
    .unwrap();
    assert_eq!(
        db.get_assignment(aid_r).unwrap()["last_report_kind"],
        "failed",
        "H1-B.2: latest_authoritative_report must pick higher rowid R-fail even under clock rollback"
    );
    assert!(
        db.approve_task_via_review_grant(
            &rctx("t2", "app-b-after-fail"),
            tid_b,
            rid_db1,
            rid_ok,
            &json!({"status":"done"}),
        )
        .is_err(),
        "H1-B.2: R-fail with higher rowid and rolled-back created_at must block approval"
    );
    db.finish(&rctx("t2", "fin-ok"), &format!("report-{rid_ok}"))
        .unwrap();

    // --- H1-B.3: Fail-closed migration when legacy task_review_grants lacks watermark column ---
    let mig_path = dir.path().join("legacy_grant_mig.sqlite3");
    {
        let mig_db = Store::open(&mig_path).unwrap();
        mig_db.bind_router("router").unwrap();
        mig_db
            .submit(U, "[Project: mig-p]\nLegacy grant migration")
            .unwrap();
        mig_db.claim(&rctx("tm1", "cm1"), 8).unwrap();
        let srcm = |call| mig_db.source(&rctx("tm1", call), U).unwrap();
        let td = mig_db
            .create_task("MigDev", "g", &json!([]), "mig-p", &srcm("td"), "todo")
            .unwrap();
        let tr = mig_db
            .create_task("MigRev", "g", &json!([]), "mig-p", &srcm("tr"), "todo")
            .unwrap();
        let tid_d = td["id"].as_str().unwrap();
        let tid_rm = tr["id"].as_str().unwrap();
        let ad = mig_db
            .create_assignment_with_identity(
                tid_d,
                "w-prof",
                &srcm("ad"),
                "d",
                Some("dev"),
                Some("D"),
            )
            .unwrap();
        let arm = mig_db
            .create_assignment_with_identity(
                tid_rm,
                "w-prof",
                &srcm("ar"),
                "r",
                Some("reviewer"),
                Some("R"),
            )
            .unwrap();
        let aid_d = ad["id"].as_str().unwrap();
        let aid_rm = arm["id"].as_str().unwrap();
        for (aid, sid) in [(aid_d, "ws-md"), (aid_rm, "ws-mr")] {
            let ec = mig_db.claim_effect("own").unwrap();
            mig_db
                .bind_assignment(aid, sid, ec["id"].as_str(), Some("own"))
                .unwrap();
        }
        let mut hreq_md = String::new();
        let mut hreq_mr = String::new();
        for aid in [aid_d, aid_rm] {
            let es = mig_db.claim_effect("own").unwrap();
            let hreq = es["payload"]["host_request_id"]
                .as_str()
                .unwrap()
                .to_owned();
            if aid == aid_d {
                hreq_md = hreq;
            } else {
                hreq_mr = hreq;
            }
            mig_db
                .finish_effect(es["id"].as_str().unwrap(), "own", "sent", &json!({}))
                .unwrap();
        }
        let bmd = mig_db.report_binding(aid_d, &hreq_md).unwrap();
        let bmr = mig_db.report_binding(aid_rm, &hreq_mr).unwrap();
        let r_md = mig_db
            .add_report_with_waiting(
                "ws-md",
                "wmd1",
                "cmd1",
                "ready",
                "dev ready",
                &json!([]),
                None,
                None,
                &bmd,
                true,
            )
            .unwrap();
        let r_mr = mig_db
            .add_report_with_waiting(
                "ws-mr",
                "wmr1",
                "cmr1",
                "ready",
                "pre-existing rev ready",
                &json!([]),
                None,
                None,
                &bmr,
                true,
            )
            .unwrap();
        let rid_md = r_md["id"].as_str().unwrap().to_owned();
        let rid_mr = r_mr["id"].as_str().unwrap().to_owned();
        mig_db
            .reply_and_finish(
                &rctx("tm1", "ackm"),
                U,
                "ok",
                "ack",
                Some(tid_d),
                None,
                None,
            )
            .unwrap();
        mig_db
            .enqueue_report(&rid_mr, "pre-existing rev", Some(U), Some(tid_rm))
            .unwrap();
        drop(mig_db);

        // Simulate an older DB whose task_review_grants lacks authorized_after_reviewer_report_rowid
        let raw = Connection::open(&mig_path).unwrap();
        raw.execute_batch(&format!(
            "DROP TABLE task_review_grants;
             CREATE TABLE task_review_grants(
                 task_id TEXT PRIMARY KEY,
                 scope TEXT NOT NULL,
                 authorized_revision INTEGER NOT NULL,
                 reviewer_assignment_id TEXT NOT NULL,
                 reviewer_task_id TEXT NOT NULL,
                 reviewer_revision INTEGER NOT NULL,
                 source_message_id TEXT NOT NULL,
                 status TEXT NOT NULL,
                 consumed_report_id TEXT,
                 consumed_reviewer_report_id TEXT,
                 created_at INTEGER NOT NULL,
                 updated_at INTEGER NOT NULL
             );
             INSERT INTO task_review_grants VALUES('{tid_d}','mig-p',1,'{aid_rm}','{tid_rm}',1,'{U}','active',NULL,NULL,1,1);"
        ))
        .unwrap();
        drop(raw);

        // Re-opening via Store::open migrates column AND fail-closes old active grant to 'revoked'
        let reopened = Store::open(&mig_path).unwrap();
        let rows = reopened
            .all(
                "SELECT status, authorized_after_reviewer_report_rowid FROM task_review_grants WHERE task_id=?",
                [tid_d],
            )
            .unwrap();
        assert_eq!(rows[0]["status"], "revoked");
        assert_eq!(rows[0]["authorized_after_reviewer_report_rowid"], 0);
        reopened.claim(&rctx("tm2", "cm2"), 8).unwrap();
        assert!(
            reopened
                .approve_task_via_review_grant(
                    &rctx("tm2", "try-consume"),
                    tid_d,
                    &rid_md,
                    &rid_mr,
                    &json!({"status":"done"}),
                )
                .is_err(),
            "H1-B.3: migrated legacy active grant must be fail-closed and unconsumable"
        );
    }

    // --- H3-A: Dedicated single-worker project for both intra-send and cross-send clock rollback ---
    db.submit(V, "[Project: r3-clk]\nSingle worker clock rollback checks")
        .unwrap();
    db.claim(&rctx("t3", "c3"), 8).unwrap();
    let src3 = |call| db.source(&rctx("t3", call), V).unwrap();
    let t_clk = db
        .create_task("SoloClk", "g", &json!([]), "r3-clk", &src3("tc"), "todo")
        .unwrap();
    let tid_clk = t_clk["id"].as_str().unwrap();
    let a_clk = db
        .create_assignment_with_identity(
            tid_clk,
            "w-prof",
            &src3("ac"),
            "work",
            Some("dev"),
            Some("SoloClk"),
        )
        .unwrap();
    let aid_clk = a_clk["id"].as_str().unwrap();
    let ec_c = db.claim_effect("own").unwrap();
    db.bind_assignment(aid_clk, "ws-r3clk", ec_c["id"].as_str(), Some("own"))
        .unwrap();
    let es_c = db.claim_effect("own").unwrap();
    let hreq_c = es_c["payload"]["host_request_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let send_ts = es_c["created_at"].as_i64().unwrap();
    db.finish_effect(es_c["id"].as_str().unwrap(), "own", "sent", &json!({}))
        .unwrap();
    db.reply_and_finish(
        &rctx("t3", "ack3"),
        V,
        "ok",
        "ack",
        Some(tid_clk),
        None,
        None,
    )
    .unwrap();

    let bc = db.report_binding(aid_clk, &hreq_c).unwrap();
    let rc1 = db
        .add_report_with_waiting(
            "ws-r3clk",
            "wc1",
            "cc1",
            "paused",
            "Wait 1",
            &json!([]),
            None,
            Some("dependency"),
            &bc,
            true,
        )
        .unwrap();
    let rc2 = db
        .add_report_with_waiting(
            "ws-r3clk",
            "wc2",
            "cc2",
            "paused",
            "Wait 2",
            &json!([]),
            None,
            Some("dependency"),
            &bc,
            true,
        )
        .unwrap();
    let rid_c1 = rc1["id"].as_str().unwrap();
    let rid_c2 = rc2["id"].as_str().unwrap();
    let ui = ReadOnlyLedger::open(&path).unwrap();

    for (ts1, ts2, label) in [
        (send_ts + 100, send_ts + 99, "intra-send clock rollback"),
        (send_ts - 50, send_ts - 60, "cross-send clock rollback"),
    ] {
        db.with_db(|c| {
            c.execute(
                "UPDATE reports SET created_at=?1 WHERE id=?2",
                rusqlite::params![ts1, rid_c1],
            )
            .map_err(|e| e.to_string())?;
            c.execute(
                "UPDATE reports SET created_at=?1 WHERE id=?2",
                rusqlite::params![ts2, rid_c2],
            )
            .map_err(|e| e.to_string())?;
            Ok(())
        })
        .unwrap();
        let detail = ui
            .thread_workflow_detail("project:r3-clk")
            .unwrap()
            .unwrap();
        let run = &detail.runs[0];
        let s1 = run
            .steps
            .iter()
            .find(|s| s.stage == StepStage::Report && s.target_ref.as_deref() == Some(rid_c1))
            .unwrap();
        let s2 = run
            .steps
            .iter()
            .find(|s| s.stage == StepStage::Report && s.target_ref.as_deref() == Some(rid_c2))
            .unwrap();
        let ex = run
            .steps
            .iter()
            .find(|s| s.stage == StepStage::Execute && s.secondary_ref.as_deref() == Some(aid_clk))
            .unwrap();
        assert!(s1.resolved, "{label}: r1 must be resolved");
        assert_eq!(s1.status, "done", "{label}");
        assert!(!s2.resolved, "{label}: r2 must NOT be resolved");
        assert_eq!(s2.status, "waiting", "{label}");
        assert_eq!(ex.status, "waiting", "{label}: Execute must stay waiting");
        assert_eq!(ex.badge.as_deref(), Some("waiting_peer"), "{label}");
        assert_eq!(run.status, "waiting", "{label}: Run status must be waiting");
        assert!(
            run.finished_at.is_none(),
            "{label}: Run finished_at must be None"
        );
    }
}

#[test]
fn v124_round4_audit_h3a_dual_send_clock_rollback() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("r4-dual-clk.sqlite");
    let db = Store::open(&path).unwrap();
    db.bind_router("rs-r4").unwrap();
    let rctx = |turn: &str, call: &str| {
        json!({
            "host_id": "h",
            "host_incarnation": "inc",
            "agent_id": "a",
            "session_id": "rs-r4",
            "turn_id": turn,
            "call_id": call
        })
    };
    db.submit(U, "[Project: r4-dual]\nDual send clock rollback check")
        .unwrap();
    db.claim(&rctx("t1", "cl1"), 8).unwrap();
    let src1 = |call| db.source(&rctx("t1", call), U).unwrap();
    let t = db
        .create_task("DualSend", "g", &json!([]), "r4-dual", &src1("tc"), "todo")
        .unwrap();
    let tid = t["id"].as_str().unwrap();
    let a = db
        .create_assignment_with_identity(
            tid,
            "w-prof",
            &src1("ac"),
            "initial work",
            Some("dev"),
            Some("DevDual"),
        )
        .unwrap();
    let aid = a["id"].as_str().unwrap();

    // Bind worker session and dispatch S1
    let ec = db.claim_effect("own").unwrap();
    db.bind_assignment(aid, "ws-r4", ec["id"].as_str(), Some("own"))
        .unwrap();
    let es1 = db.claim_effect("own").unwrap();
    assert_eq!(es1["kind"], "send");
    let s1_id = es1["id"].as_str().unwrap().to_owned();
    let hreq1 = es1["payload"]["host_request_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let base_ts = es1["created_at"].as_i64().unwrap();
    db.finish_effect(&s1_id, "own", "sent", &json!({})).unwrap();
    db.reply_and_finish(
        &rctx("t1", "ack1"),
        U,
        "Dispatched",
        "ack",
        Some(tid),
        None,
        None,
    )
    .unwrap();

    // R1: paused(coordinator) under S1 -> wakes router
    let b1 = db.report_binding(aid, &hreq1).unwrap();
    let r1 = db
        .add_report_with_waiting(
            "ws-r4",
            "wt1",
            "c1",
            "paused",
            "Need router decision",
            &json!([]),
            None,
            Some("coordinator"),
            &b1,
            true,
        )
        .unwrap();
    let rid1 = r1["id"].as_str().unwrap();
    let en = db.claim_effect("own").unwrap();
    assert_eq!(en["kind"], "notify");
    db.finish_effect(en["id"].as_str().unwrap(), "own", "sent", &json!({}))
        .unwrap();
    db.enqueue_report(rid1, "Need router decision", Some(U), Some(tid))
        .unwrap();

    // S2: router clarifies R1 -> dispatches second formal send
    db.claim(&rctx("t2", "cl2"), 8).unwrap();
    let clar = db
        .queue_clarify_send(
            aid,
            rid1,
            "Use option A and wait for peer",
            &rctx("t2", "clar1"),
        )
        .unwrap();
    assert_eq!(clar["kind"], "send");
    let es2 = db.claim_effect("own").unwrap();
    assert_eq!(es2["kind"], "send");
    let s2_id = es2["id"].as_str().unwrap().to_owned();
    assert_eq!(s2_id, clar["id"].as_str().unwrap());
    let hreq2 = es2["payload"]["host_request_id"]
        .as_str()
        .unwrap()
        .to_owned();
    db.finish_effect(&s2_id, "own", "sent", &json!({})).unwrap();
    db.finish(&rctx("t2", "fin2"), &format!("report-{rid1}"))
        .unwrap();

    // R2: paused(dependency) under S2
    let b2 = db.report_binding(aid, &hreq2).unwrap();
    let r2 = db
        .add_report_with_waiting(
            "ws-r4",
            "wt2",
            "c2",
            "paused",
            "Waiting on Reviewer peer",
            &json!([]),
            None,
            Some("dependency"),
            &b2,
            true,
        )
        .unwrap();
    let rid2 = r2["id"].as_str().unwrap();

    // Simulate clock rollback on S2 + R2 relative to S1 + R1:
    // S1(ts=+100) -> R1(ts=+110) -> S2(ts=+50) -> R2(ts=+60)
    db.with_db(|c| {
        c.execute(
            "UPDATE effects SET created_at=?1 WHERE id=?2",
            rusqlite::params![base_ts + 100, s1_id],
        )
        .map_err(|e| e.to_string())?;
        c.execute(
            "UPDATE reports SET created_at=?1 WHERE id=?2",
            rusqlite::params![base_ts + 110, rid1],
        )
        .map_err(|e| e.to_string())?;
        c.execute(
            "UPDATE effects SET created_at=?1 WHERE id=?2",
            rusqlite::params![base_ts + 50, s2_id],
        )
        .map_err(|e| e.to_string())?;
        c.execute(
            "UPDATE reports SET created_at=?1 WHERE id=?2",
            rusqlite::params![base_ts + 60, rid2],
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    })
    .unwrap();

    let ui = ReadOnlyLedger::open(&path).unwrap();
    let detail = ui
        .thread_workflow_detail("project:r4-dual")
        .unwrap()
        .unwrap();
    let run = &detail.runs[0];
    let step_r1 = run
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Report && s.target_ref.as_deref() == Some(rid1))
        .unwrap();
    let step_r2 = run
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Report && s.target_ref.as_deref() == Some(rid2))
        .unwrap();
    let exec = run
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Execute && s.secondary_ref.as_deref() == Some(aid))
        .unwrap();

    assert!(step_r1.resolved, "R1 must be resolved by S2 clarify");
    assert_eq!(step_r1.status, "done");
    assert!(!step_r2.resolved, "R2 must remain unresolved waiting_peer");
    assert_eq!(step_r2.status, "waiting");
    assert_eq!(step_r2.semantic_kind.as_deref(), Some("waiting_peer"));
    assert_eq!(exec.status, "waiting", "Execute must reflect S2/R2 waiting");
    assert_eq!(exec.badge.as_deref(), Some("waiting_peer"));
    assert_eq!(run.status, "waiting");
    assert!(run.finished_at.is_none());
    assert_ne!(
        detail.thread.status, "blocked",
        "Thread detail must not be blocked after S2/R2 rollback"
    );
    assert!(!detail.thread.needs_you);

    let threads = ui.flow_threads().unwrap();
    let th = threads.iter().find(|t| t.id == "project:r4-dual").unwrap();
    assert_ne!(
        th.status, "blocked",
        "Thread overview must not be blocked after S2/R2 rollback"
    );
    assert!(!th.needs_you);

    let active = db.active_assignments_brief(24).unwrap();
    let entry = active
        .iter()
        .find(|row| row["assignment_id"].as_str() == Some(aid))
        .unwrap();
    assert_eq!(entry["last_report_kind"], "paused");
    assert_eq!(entry["waiting_for"], "dependency");
    assert_eq!(entry["last_report_summary"], "Waiting on Reviewer peer");
}
