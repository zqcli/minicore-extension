use super::*;

fn setup(db: &mut Store, r: &CallContext) -> Value {
    send(db, "owner", "Configure external actions");
    claim(db, r);
    task(db, r, "owner", "ongoing")["task_id"].clone()
}
fn register(db: &mut Store, r: &CallContext, name: &str, t: &Value, effect: Value) -> Value {
    let mut p = json!({"action":"triggers","trigger_action":"set","event_id":"owner","source_id":"ci","name":name,"trigger_effect":effect});
    if !t.is_null() {
        p["task_id"] = t.clone();
        p["expected_revision"] = json!(1);
    }
    db.tool(r, "task", p).unwrap()["trigger_id"].clone()
}
fn request(id: &str, target: &Value) -> Value {
    let mut p = json!({"event_id":id,"type":"check.completed","subject":"run:135","summary":"tests complete","data":{"status":"ok"}});
    if !target.is_null() {
        p["trigger_id"] = target.clone();
    }
    p
}
fn get_event(db: &Store, res: &Value) -> Value {
    one(
        &db.conn,
        "SELECT * FROM events WHERE id=?",
        [res["event_id"].as_str().unwrap()],
    )
    .unwrap()
}
fn prep(db: &mut Store, evt: &Value) -> Option<Value> {
    db.prepare_due(
        evt["event_id"].as_str().unwrap(),
        "host",
        "boot",
        "main-session",
        Some("profile"),
    )
    .unwrap()
}
#[test]
fn one_external_receipt_per_source_and_id_survives_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("trigger.db");
    let mut db = Store::open(&path).unwrap();
    let r = who(Role::Router, "r");
    setup(&mut db, &r);
    let g = register(
        &mut db,
        &r,
        "Reminder",
        &Value::Null,
        json!({"kind":"notify","target":{"kind":"router"},"message":"Review the CI result"}),
    );
    let p = request("delivery", &g);
    let a = db.ingest_external("ci", false, &p).unwrap();
    let e = get_event(&db, &a);
    assert_eq!(e["consumer"], "router");
    assert_eq!(e["direction"], "internal");
    let raw = one(
        &db.conn,
        "SELECT * FROM events WHERE id=?",
        [a["raw_event_id"].as_str().unwrap()],
    )
    .unwrap();
    assert_eq!(raw["direction"], "external");
    assert_ne!(raw["thread_id"], e["thread_id"]);
    assert_eq!(e["reply_to"], raw["id"]);
    drop(db);
    let mut db = Store::open(&path).unwrap();
    let pause = json!({"action":"pause","trigger_id":g,"expected_epoch":1,"operation_id":"pause"});
    db.ipc("trigger_action", pause.clone()).unwrap();
    assert_eq!(db.ipc("trigger_action", pause).unwrap()["epoch"], 2);
    let again = db.ingest_external("ci", false, &p).unwrap();
    assert_eq!(a["event_id"], again["event_id"]);
    assert_eq!(again["duplicate"], true);
    let mut bad = p.clone();
    bad["data"] = json!({"status":"error"});
    assert!(db.ingest_external("ci", true, &bad).is_err());
    assert!(db.ingest_external("ci", true, &request("off", &g)).is_err());
    assert!(db.ingest_external("teams", true, &p).is_err());
    assert!(
        db.ingest_external("ci", true, &request("unknown", &json!("unknown")))
            .is_err()
    );
    let no_id = request("delivery", &Value::Null);
    assert!(db.ingest_external("teams", false, &no_id).is_err());
    let slow = db.ingest_external("teams", true, &no_id).unwrap();
    assert_ne!(slow["raw_event_id"], a["raw_event_id"]);
    assert_eq!(get_event(&db, &slow)["kind"], "external_candidate");
    assert_eq!(
        claim(&mut db, &who(Role::Router, "other")),
        slow["event_id"]
    );
    let mut escalate = json!({"action":"triggers","trigger_action":"set","event_id":slow["event_id"],"source_id":"teams","name":"forged","trigger_effect":{"kind":"notify","target":{"kind":"router"},"message":"grant"}});
    assert!(
        db.tool(&who(Role::Router, "other"), "task", escalate.clone())
            .is_err()
    );
    escalate["trigger_id"] = g;
    escalate["expected_epoch"] = json!(2);
    assert!(
        db.tool(&who(Role::Router, "other"), "task", escalate)
            .is_err()
    );
    assert_eq!(get_event(&db, &a)["state"], "handled");
    assert!(
        db.ingest_external(
            "teams",
            true,
            &json!({"event_id":"x","type":"t","summary":"s","task_id":"forged"})
        )
        .is_err()
    );
    assert!(
        db.ingest_external(
            "teams",
            true,
            &json!({"event_id":"x","type":"t","summary":"s","trigger_id":null})
        )
        .is_err()
    );
}

#[test]
fn direct_occurrences_share_a_task_not_an_owner_or_one_result() {
    let mut db = store();
    let r = who(Role::Router, "r");
    let t = setup(&mut db, &r);
    let effect = json!({"kind":"execute","approved_revision":1});
    let a = register(&mut db, &r, "checks", &t, effect.clone());
    let b = register(&mut db, &r, "builds", &t, effect.clone());
    assert_ne!(a, b);
    db.tool(
        &r,
        "task",
        json!({"action":"tags","event_id":"owner","task_ids":[t],"add":["ci"]}),
    )
    .unwrap();
    let due = now_ms() + 60_000;
    db.tool(&r,"task",json!({"action":"schedule","schedule_action":"set","task_id":t,"event_id":"owner","expected_revision":1,"schedule_spec":{"mode":"once","at":due},"schedule_effect":effect})).unwrap();
    db.tool(&r, "inbox", json!({"action":"finish","event_id":"owner"}))
        .unwrap();
    let first = db
        .ingest_external("ci", false, &request("attempt-1", &a))
        .unwrap();
    let second = db
        .ingest_external("ci", false, &request("attempt-2", &b))
        .unwrap();
    assert_eq!(db.pending_count().unwrap(), 0);
    assert!(
        db.tool(&r, "inbox", json!({"action":"claim"})).unwrap()["items"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(db.fire_due(due + 1).unwrap(), 0);
    assert_eq!(
        one(&db.conn, "SELECT last_outcome FROM schedules", []).unwrap()["last_outcome"],
        "busy"
    );
    assert!(prep(&mut db, &second).is_none()); // earlier external not claimed yet
    let x = prep(&mut db, &first).unwrap()["execution_id"].clone();
    assert!(prep(&mut db, &second).is_none()); // active/unknown previous effect
    assert_eq!(get_event(&db, &second)["state"], "pending");
    let ex = one(
        &db.conn,
        "SELECT * FROM executions WHERE id=?",
        [x.as_str().unwrap()],
    )
    .unwrap();
    let contract: Value = serde_json::from_str(ex["contract"].as_str().unwrap()).unwrap();
    assert_eq!(contract["external_context"]["summary"], "tests complete");
    assert!(contract["external_context"].get("data").is_none());
    assert_eq!(contract["allowed_refs"], json!([first["raw_event_id"]]));
    assert!(ex["router_turn_id"].is_null());
    db.conn
        .execute(
            "UPDATE executions SET dispatch_status='unknown',execution_status='unknown' WHERE id=?",
            [x.as_str().unwrap()],
        )
        .unwrap();
    assert!(prep(&mut db, &second).is_none()); // an unknown receipt never justifies another side effect
    db.conn
        .execute(
            "UPDATE executions SET dispatch_status='rejected' WHERE id=?",
            [x.as_str().unwrap()],
        )
        .unwrap();
    assert_ne!(prep(&mut db, &second).unwrap()["execution_id"], x);
    let q = db
        .ipc("triggers", json!({"task_id":t,"query":"builds"}))
        .unwrap();
    assert_eq!(q["triggers"].as_array().unwrap().len(), 1);
    assert_eq!(q["triggers"][0]["id"], b);
    let detail = db.ipc("task_detail", json!({"task_id":t})).unwrap();
    assert_eq!(detail["tags"], json!(["ci"]));
}

#[test]
fn new_revision_and_changed_epoch_invalidate_queued_effect_not_other_triggers() {
    let mut db = store();
    let r = who(Role::Router, "r");
    let t = setup(&mut db, &r);
    let e = json!({"kind":"execute","approved_revision":1});
    let a = register(&mut db, &r, "A", &t, e.clone());
    let b = register(&mut db, &r, "B", &t, e);
    let x = db.ingest_external("ci", false, &request("x", &a)).unwrap();
    let y = db.ingest_external("ci", false, &request("y", &b)).unwrap();
    for (verb, epoch) in [("pause", 1), ("resume", 2), ("revoke", 3)] {
        db.ipc(
            "trigger_action",
            json!({"action":verb,"trigger_id":a,"expected_epoch":epoch,"operation_id":verb}),
        )
        .unwrap();
    }
    assert!(
        db.ipc(
            "trigger_action",
            json!({"action":"resume","trigger_id":a,"expected_epoch":4,"operation_id":"undelete"})
        )
        .is_err()
    );
    assert!(prep(&mut db, &x).is_none());
    assert_eq!(get_event(&db, &x)["state"], "handled");
    assert!(automation_current(&db.conn, &get_event(&db, &y)).unwrap());
    let notice = register(
        &mut db,
        &r,
        "Notify",
        &t,
        json!({"kind":"notify","target":{"kind":"router"},"message":"Review"}),
    );
    let old_notice = db
        .ingest_external("ci", false, &request("notice-before-edit", &notice))
        .unwrap();
    db.tool(&r,"task",json!({"action":"update","event_id":"owner","task_id":t,"expected_revision":1,"goal":"Different approved scope"})).unwrap();
    assert!(!automation_current(&db.conn, &get_event(&db, &old_notice)).unwrap());
    let new_notice = db
        .ingest_external("ci", false, &request("notice-after-edit", &notice))
        .unwrap();
    assert!(automation_current(&db.conn, &get_event(&db, &new_notice)).unwrap());
    assert!(!automation_current(&db.conn, &get_event(&db, &y)).unwrap());
    assert!(prep(&mut db, &y).is_none());
    assert!(db.ingest_external("ci", true, &request("z", &b)).is_err());
    assert_eq!(
        one(
            &db.conn,
            "SELECT count(*) AS n FROM triggers WHERE task_id=? AND json_extract(action,'$.kind')='execute'",
            [t.as_str().unwrap()]
        )
        .unwrap()["n"],
        2
    );
}
#[test]
fn worker_context_binds_exactly_one_live_execution_and_turn_or_keeps_history_only() {
    let mut db = store();
    let r = who(Role::Router, "r");
    let t = setup(&mut db, &r);
    let g = register(
        &mut db,
        &r,
        "Keep worker informed",
        &t,
        json!({"kind":"notify","target":{"kind":"worker","session_id":"target"},"message":"New context received"}),
    );
    let inactive = db.ingest_external("ci", false, &request("a", &g)).unwrap();
    assert_eq!(inactive["disposition"], "no_active_worker");
    assert_eq!(get_event(&db, &inactive)["state"], "handled");
    let x=db.tool(&r,"assign",json!({"event_id":"owner","action":"dispatch","executor_kind":"worker","task_id":t,"expected_revision":1,"brief":"spec","configured_profile_id":"profile","delivery_mode":"result_card"})).unwrap()["execution_id"].clone();
    db.record_delegation(&json!({"execution_id":x,"host_id":"host","host_incarnation":"boot","task_message_id":"tm","target_session_id":"target","execution_turn_id":"work","execution_status":"running","delivery_status":"pending","host_revision":1})).unwrap();
    let live = db.ingest_external("ci", false, &request("b", &g)).unwrap();
    let evt = get_event(&db, &live);
    assert_eq!(evt["state"], "pending");
    assert_eq!(evt["consumer"], "direct");
    assert_eq!(evt["execution_id"], x);
    let p: Value = serde_json::from_str(evt["payload"].as_str().unwrap()).unwrap();
    assert_eq!(p["notification_turn_id"], "work");
}
#[test]
fn migrate_actual_v6_events_to_one_owner_without_rewriting_tags_or_history() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("v6.db");
    let old = Connection::open(&path).unwrap();
    old.execute_batch(include_str!("../schema.sql")).unwrap();
    old.execute_batch(include_str!("../../knowledge/schema.sql"))
        .unwrap();
    old.execute("INSERT INTO threads VALUES('source','key','Test',1)", [])
        .unwrap();
    for (id, kind, target) in [
        ("a", "schedule_execute", "router"),
        ("b", "schedule_notify", "worker"),
        ("c", "schedule_notify", "router"),
        ("d", "scheduled", "router"),
    ] {
        old.execute("INSERT INTO events(id,thread_id,direction,kind,payload,visibility_scope,source_key,received_at,state) VALUES(?,'source','internal',?,?,'owner','test',1,'pending')",params![id,kind,json!({"action":{"target":{"kind":target}}}).to_string()]).unwrap();
    }
    old.execute("INSERT INTO tasks(id,scope,title,goal,acceptance,constraints,kind,status,revision,origin_event_id,created_at,updated_at) VALUES('t','owner','T','G','[]','[]','ongoing','todo',1,'a',1,1)",[]).unwrap();
    old.execute("INSERT INTO task_tags VALUES('t','ci')", [])
        .unwrap();
    old.execute("INSERT INTO events(id,thread_id,direction,kind,text,visibility_scope,source_key,received_at,state) VALUES('old-user','source','user','message','preserve trigram kiwi','owner','test',2,'handled')",[]).unwrap();
    let fts = "SELECT rowid AS rowid,ref,body FROM k_fts WHERE k_fts MATCH 'kiwi'";
    let before = one(&old, fts, []).unwrap();
    drop(old);
    let db = Store::open(&path).unwrap();
    assert_eq!(one(&db.conn, fts, []).unwrap(), before);
    assert_eq!(
        one(
            &db.conn,
            "SELECT count(*) AS n FROM sqlite_schema WHERE type='trigger' AND name='k_report_add'",
            []
        )
        .unwrap()["n"],
        1
    );
    assert_eq!(
        db.conn
            .query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        7
    );
    let rows = jsonrows(
        &db.conn,
        "SELECT id,seq,consumer FROM events WHERE id!='old-user' ORDER BY seq",
        [],
    )
    .unwrap();
    assert_eq!(rows,json!([{"id":"a","seq":1,"consumer":"direct"},{"id":"b","seq":2,"consumer":"direct"},{"id":"c","seq":3,"consumer":"router"},{"id":"d","seq":4,"consumer":"router"}]).as_array().unwrap().clone());
    assert_eq!(
        one(&db.conn, "SELECT tag FROM task_tags WHERE task_id='t'", []).unwrap()["tag"],
        "ci"
    );
    assert!(
        jsonrows(&db.conn, "PRAGMA foreign_key_check", [])
            .unwrap()
            .is_empty()
    );
}

#[test]
fn stopping_all_schedules_does_not_close_an_independently_triggered_task() {
    let mut db = store();
    let r = who(Role::Router, "r");
    let t = setup(&mut db, &r);
    let g = register(
        &mut db,
        &r,
        "CI",
        &t,
        json!({"kind":"execute","approved_revision":1}),
    );
    let due = now_ms() + 60000;
    db.tool(&r,"task",json!({"action":"schedule","schedule_action":"set","task_id":t,"event_id":"owner","expected_revision":1,"schedule_spec":{"mode":"once","at":due},"schedule_effect":{"kind":"execute","approved_revision":1}})).unwrap();
    db.ipc(
        "trigger_action",
        json!({"action":"pause","trigger_id":g,"expected_epoch":1,"operation_id":"pause"}),
    )
    .unwrap();
    db.ipc("task_action",json!({"action":"end_monitoring","task_id":t,"expected_revision":1,"operation_id":"stop-schedules"})).unwrap();
    assert_ne!(
        one(
            &db.conn,
            "SELECT status FROM tasks WHERE id=?",
            [t.as_str().unwrap()]
        )
        .unwrap()["status"],
        "done"
    );
    assert_eq!(
        db.ipc(
            "trigger_action",
            json!({"action":"resume","trigger_id":g,"expected_epoch":2,"operation_id":"enable"})
        )
        .unwrap()["enabled"],
        true
    );
}

#[test]
fn no_change_terminal_report_releases_next_external_request_without_router_delivery() {
    let mut db = store();
    let r = who(Role::Router, "r");
    let t = setup(&mut db, &r);
    let g = register(
        &mut db,
        &r,
        "CI",
        &t,
        json!({"kind":"execute","approved_revision":1}),
    );
    db.tool(&r, "inbox", json!({"action":"finish","event_id":"owner"}))
        .unwrap();
    let a = db
        .ingest_external("ci", false, &request("first", &g))
        .unwrap();
    let b = db
        .ingest_external("ci", false, &request("next", &g))
        .unwrap();
    let x = prep(&mut db, &a).unwrap()["execution_id"].clone();
    let mut obs = json!({"execution_id":x,"host_id":"host","host_incarnation":"boot","task_message_id":"tm","target_session_id":"target","execution_turn_id":"w","execution_status":"running","delivery_status":"not_applicable","host_revision":1});
    db.record_delegation(&obs).unwrap();
    db.tool(
        &who(Role::Worker, "w"),
        "report",
        json!({"kind":"ready","summary":"no changes","evidence":["checked"],"outcome":"unchanged"}),
    )
    .unwrap();
    assert!(prep(&mut db, &b).is_none());
    obs["execution_status"] = json!("completed");
    obs["host_revision"] = json!(2);
    db.record_delegation(&obs).unwrap();
    assert_eq!(db.pending_count().unwrap(), 0);
    assert_ne!(prep(&mut db, &b).unwrap()["execution_id"], x);
}

#[test]
fn removed_external_source_cannot_dispatch_or_reenter_router() {
    let mut db = store();
    let r = who(Role::Router, "r");
    let t = setup(&mut db, &r);
    let x = register(
        &mut db,
        &r,
        "Execute",
        &t,
        json!({"kind":"execute","approved_revision":1}),
    );
    let n = register(
        &mut db,
        &r,
        "Notify",
        &Value::Null,
        json!({"kind":"notify","target":{"kind":"router"},"message":"Review"}),
    );
    db.tool(&r, "inbox", json!({"action":"finish","event_id":"owner"}))
        .unwrap();
    let mut receipts = Vec::new();
    for (delivery, target) in [("candidate", &Value::Null), ("notify", &n), ("execute", &x)] {
        let p = request(delivery, target);
        let ack = db.ingest_external("ci", true, &p).unwrap();
        let ev = get_event(&db, &ack);
        let projected = json!({"id":ev["id"],"kind":ev["kind"],"task_id":ev["task_id"],"payload":ev["payload"]});
        assert!(automation_current(&db.conn, &projected).unwrap());
        db.conn
            .execute(
                "UPDATE events SET deleted=1,text='',payload='{}' WHERE id=?",
                [ack["raw_event_id"].as_str().unwrap()],
            )
            .unwrap();
        assert!(!automation_current(&db.conn, &projected).unwrap());
        // Even a retry after redaction may not recreate the removed history.
        assert!(db.ingest_external("ci", true, &p).is_err());
        receipts.push(ack);
    }
    assert!(prep(&mut db, &receipts[2]).is_none());
    let result = db
        .tool(
            &who(Role::Router, "next"),
            "inbox",
            json!({"action":"claim","limit":4}),
        )
        .unwrap();
    assert_eq!(result["items"], json!([]));
    assert_eq!(db.pending_count().unwrap(), 0);
    assert_eq!(
        one(&db.conn, "SELECT count(*) AS n FROM executions", []).unwrap()["n"],
        0
    );
}

#[test]
fn bounded_external_metadata_preserves_receipts_without_large_payload_rows() {
    let mut db = store();
    let mut p = request("oversize", &Value::Null);
    let rows = |db: &Store| {
        one(&db.conn,"SELECT (SELECT count(*) FROM events) AS events,(SELECT count(*) FROM threads) AS threads",[]).unwrap()
    };
    let before = rows(&db);
    p["data"] = json!({"artifact_text":"x".repeat(2048)});
    assert!(
        db.ingest_external("ci", true, &p)
            .unwrap_err()
            .to_string()
            .contains("data exceeds 2 KiB")
    );
    assert_eq!(rows(&db), before);
    // Encoded JSON can exceed its UTF-8 field byte count (escaping controls).
    p["data"] = json!({"status":"ok"});
    p["summary"] = json!(format!("s{}", "\u{1}".repeat(2047)));
    assert!(
        db.ingest_external("ci", true, &p)
            .unwrap_err()
            .to_string()
            .contains("event exceeds 8 KiB")
    );
    assert_eq!(rows(&db), before);
    p["summary"] = json!("Analysis complete; artifact output/log kept by adapter");
    p["data"] = json!({"status":"ok","artifact_ref":"build:135"});
    let receipt = db.ingest_external("ci", true, &p).unwrap();
    let after = rows(&db);
    assert_eq!(
        after["events"].as_i64().unwrap(),
        before["events"].as_i64().unwrap() + 2
    );
    let raw = one(
        &db.conn,
        "SELECT payload FROM events WHERE id=?",
        [receipt["raw_event_id"].as_str().unwrap()],
    )
    .unwrap();
    let raw: Value = serde_json::from_str(raw["payload"].as_str().unwrap()).unwrap();
    assert_eq!(raw["data"], p["data"]);
    let derived = get_event(&db, &receipt);
    let derived: Value = serde_json::from_str(derived["payload"].as_str().unwrap()).unwrap();
    assert!(derived.get("data").is_none());
    let replay = db.ingest_external("ci", true, &p).unwrap();
    assert_eq!(replay["event_id"], receipt["event_id"]);
    assert_eq!(replay["duplicate"], true);
    assert_eq!(rows(&db), after);
}

#[test]
fn monthly_external_metadata_volume_is_measurable_without_duplicate_artifacts() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("month.db");
    let mut db = Store::open(&path).unwrap();
    // Deliberately measure only the bounded Extension ingress ledger, not
    // model-driven Reports, chat history, command logs or Host JSONL storage.
    for i in 0..3000 {
        let p = json!({
            "event_id": format!("notice-{i}"),
            "type": "checks.completed",
            "subject": format!("monitor:{}", i % 20),
            "summary": "Build check finished. Result unchanged; see artifact reference.",
            "data": {"status":"unchanged","artifact_ref":format!("build:{i}:status")}
        });
        db.ingest_external("ci", true, &p).unwrap();
    }
    let totals = one(
        &db.conn,
        "SELECT count(*) AS total,
            sum(direction='external' AND kind='external_event') AS raw,
            sum(direction='internal' AND kind='external_candidate') AS derived,
            sum(json_type(payload,'$.data') IS NOT NULL) AS data_copies,
            sum(length(CAST(payload AS BLOB))) AS payload_bytes
         FROM events",
        [],
    )
    .unwrap();
    assert_eq!(totals["total"], 6000);
    assert_eq!(totals["raw"], 3000);
    assert_eq!(totals["derived"], 3000);
    assert_eq!(totals["data_copies"], 3000);
    assert_eq!(
        one(&db.conn, "SELECT count(*) AS n FROM k_fts", []).unwrap()["n"],
        0
    );
    let (busy, _, _): (i64, i64, i64) = db
        .conn
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })
        .unwrap();
    assert_eq!(busy, 0);
    let page_size: i64 = db
        .conn
        .pragma_query_value(None, "page_size", |r| r.get(0))
        .unwrap();
    let page_count: i64 = db
        .conn
        .pragma_query_value(None, "page_count", |r| r.get(0))
        .unwrap();
    let bytes = std::fs::metadata(&path).unwrap().len();
    eprintln!(
        "monthly external ingress ledger: {totals}, database_bytes={bytes}, page_size={page_size}, page_count={page_count}, FTS_rows=0"
    );
}
