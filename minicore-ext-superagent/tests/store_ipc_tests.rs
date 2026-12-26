use minicore_ext_superagent::{
    ipc::{ChatClient, ChatIpcBackend, ChatIpcServer},
    recall::Recall,
    store::{ReadOnlyLedger, StepStage, Store, ThreadKind, adhoc_retention_ttl_ms},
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
    assert_eq!(ui.flow_threads().unwrap().len(), 1);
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
    db.reply(&ctx("answer"), U, "received", "answer", None, None, None)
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
    assert_eq!(
        detail.runs[0]
            .steps
            .iter()
            .filter(|s| s.stage == StepStage::Deliver)
            .count(),
        3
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
struct Backend(AtomicUsize);
impl ChatIpcBackend for Backend {
    fn status_extra(&self) -> Value {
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
    assert_eq!(promoted["promoted_scope"], "alpha-proj");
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
    assert_eq!(threads.len(), 4);
    let both_tid = format!("task:{}", both_task["id"].as_str().unwrap());
    let both_detail = ui.thread_workflow_detail(&both_tid).unwrap().unwrap();
    assert_eq!(both_detail.tasks.len(), 1);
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
            "answer",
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
    let calc_tid = format!("task:{t_calc_id}");
    assert_eq!(threads[0].id, calc_tid);
    assert!(threads[0].active);
    assert_eq!(threads[0].kind, ThreadKind::Project);
    assert_eq!(threads[0].status, "pending");
    assert_eq!(threads[0].title, "demo-calc · Build calculator");
    assert_eq!(threads[0].scope.as_deref(), Some("demo-calc"));
    assert_eq!(threads[0].expires_at, None);

    let by_id: std::collections::HashMap<&str, _> =
        threads.iter().map(|t| (t.id.as_str(), t)).collect();

    // 1. Single-task Project thread: Run #1 has Worker+Report, Run #2 is pure acceptance, Run #3 is in-place pending
    let calc_row = by_id[calc_tid.as_str()];
    assert_eq!(calc_row.kind, ThreadKind::Project);
    assert_eq!(calc_row.title, "demo-calc · Build calculator");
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

    let calc_detail = ui.thread_workflow_detail(&calc_tid).unwrap().unwrap();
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
            StepStage::Deliver,
        ]
    );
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

    // 2. Multi-task batch request (u3 -> req:<u3>, Project)
    let batch_tid = format!("req:{u3}");
    let batch_row = by_id[batch_tid.as_str()];
    assert_eq!(batch_row.kind, ThreadKind::Project);
    assert_eq!(batch_row.title, "demo · Create batch demo tasks");
    assert_eq!(batch_row.scope.as_deref(), Some("demo"));
    assert_eq!(batch_row.expires_at, None);
    assert!(batch_row.primary_task_id.is_some());
    let batch_detail = ui.thread_workflow_detail(&batch_tid).unwrap().unwrap();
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
    assert!(visible.contains_key(&format!("task:{proj_tid}")));
    assert_eq!(visible[&promoted_tid].kind, ThreadKind::Project);
    assert_eq!(visible[&promoted_tid].scope.as_deref(), Some("ops-proj"));
    assert_eq!(visible[&promoted_tid].expires_at, None);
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

    // Overlong thread_id rejected (> 128 bytes)
    let too_long = "t".repeat(129);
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
    for (tid, expected_scope, req1, req2, expected_text) in [
        (
            single_tid.as_str(),
            "proj-one",
            u_single_1,
            u_single_2,
            long_prompt.as_str(),
        ),
        (
            multi_tid.as_str(),
            "proj-two",
            u_multi_1,
            u_multi_2,
            plain_multi_followup,
        ),
    ] {
        let row = threads_pending.iter().find(|t| t.id == tid).unwrap();
        assert_eq!(row.kind, ThreadKind::Project);
        assert_eq!(row.scope.as_deref(), Some(expected_scope));
        assert!(row.active);
        assert_eq!(row.status, "pending");
        assert_eq!(row.run_count, 2);
        assert_eq!(row.expires_at, None);

        let detail = ui.thread_workflow_detail(tid).unwrap().unwrap();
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
    for (tid, expected_scope) in [
        (single_tid.as_str(), "proj-one"),
        (multi_tid.as_str(), "proj-two"),
    ] {
        let row = threads_claimed.iter().find(|t| t.id == tid).unwrap();
        assert_eq!(row.kind, ThreadKind::Project);
        assert_eq!(row.scope.as_deref(), Some(expected_scope));
        assert!(row.active);
        assert_eq!(row.status, "claimed");
        assert_eq!(row.run_count, 2);

        let detail = ui.thread_workflow_detail(tid).unwrap().unwrap();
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
    for (tid, expected_scope) in [
        (single_tid.as_str(), "proj-one"),
        (multi_tid.as_str(), "proj-two"),
    ] {
        let row = threads_handled.iter().find(|t| t.id == tid).unwrap();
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

    // 3. Brand-new [Project: alpha] message in pending state uses stable req:<mid> and ThreadKind::Project.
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
        .find(|t| t.id == proj_new_tid)
        .unwrap();
    assert_eq!(proj_new_row.kind, ThreadKind::Project);
    assert_eq!(proj_new_row.scope.as_deref(), Some("alpha"));
    assert!(proj_new_row.active);
    assert_eq!(proj_new_row.status, "pending");
    assert_eq!(proj_new_row.expires_at, None);
    // Legacy active:<mid> lookup normalizes to req:<mid>.
    assert_eq!(
        ui.thread_workflow_detail(&format!("active:{u_proj_new}"))
            .unwrap()
            .unwrap()
            .thread
            .id,
        proj_new_tid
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
