use super::*;
fn store() -> Store {
    Store::open(Path::new(":memory:")).unwrap()
}
fn who(role: Role, turn: &str) -> CallContext {
    CallContext {
        role,
        host_id: "host".into(),
        host_incarnation: "boot".into(),
        agent_id: if role == Role::Router {
            "router"
        } else {
            "profile"
        }
        .into(),
        session_id: if role == Role::Router {
            "main-session"
        } else {
            "target"
        }
        .into(),
        turn_id: turn.into(),
        tool_call_id: "call".into(),
        task_message_id: (role != Role::Router).then(|| "tm".into()),
        scope: "owner".into(),
    }
}
fn send(db: &mut Store, e: &str, txt: &str) -> Value {
    db.ipc(
        "chat_send",
        json!({"message_id":e,"operation_id":format!("receive-{e}"),"text":txt}),
    )
    .unwrap()
}
fn claim(db: &mut Store, ctx: &CallContext) -> String {
    db.tool(ctx, "inbox", json!({"action":"claim"})).unwrap()["items"][0]["event_id"]
        .as_str()
        .unwrap()
        .to_owned()
}
fn task(db: &mut Store, ctx: &CallContext, e: &str, kind: &str) -> Value {
    db.tool(ctx,"task",json!({"action":"create","event_id":e,"title":"Check output","goal":"produce verified result","kind":kind})).unwrap()
}
#[test]
fn burst_claim_recovery_and_idempotent_slots() {
    let mut db = store();
    let a = who(Role::Router, "a");
    let mut b = a.clone();
    b.turn_id = "b".into();
    for i in 0..100 {
        send(&mut db, &format!("m{i}"), "same words, different request");
    }
    assert_eq!(db.pending_count().unwrap(), 100);
    assert_eq!(claim(&mut db, &a), "m0");
    let answer = json!({"event_id":"m0","kind":"answer","text":"first only"});
    let orig = db.tool(&a, "reply", answer.clone()).unwrap();
    db.release_turn("boot", "main-session", "a").unwrap();
    assert_eq!(claim(&mut db, &b), "m0");
    assert_eq!(orig, db.tool(&b, "reply", answer).unwrap());
    assert!(
        db.tool(
            &b,
            "reply",
            json!({"event_id":"m0","kind":"answer","text":"different"})
        )
        .is_err()
    );
    db.tool(&b, "inbox", json!({"action":"finish","event_id":"m0"}))
        .unwrap();
    assert_eq!(
        db.ipc("chat_page", json!({"limit":1})).unwrap()["rows"][0]["reply_to"],
        "m0"
    );
    assert_eq!(db.pending_count().unwrap(), 99);
    assert_eq!(
        db.ipc("work_page", json!({"mode":"tasks"})).unwrap()["total"],
        0
    );
    assert_eq!(
        db.ipc("chat_page", json!({"limit":1})).unwrap()["rows"][0]["seq"],
        101
    );
}
#[test]
fn explicit_questions_independent_of_final() {
    let mut db = store();
    let r = who(Role::Router, "r");
    send(&mut db, "e", "two matters");
    claim(&mut db, &r);
    let plan=db.tool(&r,"inbox",json!({"action":"plan","event_id":"e","items":[{"intent":"question","label":"work"},{"intent":"question","label":"family"}]})).unwrap();
    let ids = &plan["items"];
    let mut qs = Vec::new();
    for i in 0..2 {
        let q=db.tool(&r,"reply",json!({"event_id":"e","item_id":ids[i]["item_id"],"kind":"question","text":"Confirm?","question":{"target":"specific","choices":["yes","no"]}})).unwrap();
        qs.push(q["event_id"].clone());
    }
    db.tool(&r,"reply",json!({"event_id":"e","item_id":ids[1]["item_id"],"kind":"answer","text":"Independent answer"})).unwrap();
    db.tool(&r, "inbox", json!({"event_id":"e","action":"finish"}))
        .unwrap();
    assert_eq!(
        db.ipc("work_page", json!({"mode":"attention"})).unwrap()["total"],
        2
    );
    db.ipc(
        "decide",
        json!({"question_id":qs[1],"operation_id":"decision","decision":"yes"}),
    )
    .unwrap();
    assert_eq!(
        db.ipc("work_page", json!({"mode":"attention"})).unwrap()["rows"][0]["id"],
        qs[0]
    );
}
#[test]
fn worker_ready_requires_native_completion_and_current_revision() {
    let mut db = store();
    let r = who(Role::Router, "r");
    send(&mut db, "e", "Build");
    claim(&mut db, &r);
    let t = task(&mut db, &r, "e", "deliverable")["task_id"].clone();
    let prep=db.tool(&r,"assign",json!({"event_id":"e","action":"prepare","executor_kind":"worker","task_id":t,"expected_revision":1,"brief":"spec","configured_profile_id":"profile","delivery_mode":"result_card"})).unwrap();
    assert!(
        db.tool(
            &r,
            "reply",
            json!({"event_id":"e","kind":"answer","text":"premature completion"})
        )
        .is_err()
    );
    let mut observation = json!({"execution_id":prep["execution_id"],"host_id":"host","host_incarnation":"boot","task_message_id":"tm","target_session_id":"target","execution_turn_id":"work","execution_status":"running","delivery_status":"pending","host_revision":1});
    db.record_delegation(&observation).unwrap();
    let w = who(Role::Worker, "work");
    let report = db
        .tool(
            &w,
            "report",
            json!({"kind":"ready","summary":"Built","evidence":["log:build"]}),
        )
        .unwrap();
    let approval = json!({"action":"approve","task_id":t,"expected_revision":1,"report_id":report["report_id"],"operation_id":"done"});
    assert!(db.ipc("task_action", approval.clone()).is_err());
    observation["execution_status"] = json!("completed");
    observation["delivery_status"] = json!("accepted");
    observation["host_revision"] = json!(2);
    db.record_delegation(&observation).unwrap();
    let msgs = db.ipc("chat_page", json!({})).unwrap();
    assert_eq!(msgs["rows"].as_array().unwrap().len(), 2);
    assert_eq!(msgs["rows"][1]["kind"], "result_card");
    assert_eq!(
        db.ipc("task_action", approval.clone()).unwrap()["status"],
        "done"
    );
    assert_eq!(db.ipc("task_action", approval).unwrap()["status"], "done");
}
#[test]
fn stale_revision_blocked_without_losing_report() {
    let mut db = store();
    let r = who(Role::Router, "r");
    send(&mut db, "a", "start");
    claim(&mut db, &r);
    let t = task(&mut db, &r, "a", "deliverable")["task_id"].clone();
    let d=db.tool(&r,"assign",json!({"event_id":"a","task_id":t,"expected_revision":1,"action":"prepare","executor_kind":"worker","brief":"v1","configured_profile_id":"profile"})).unwrap();
    db.record_delegation(&json!({"execution_id":d["execution_id"],"host_id":"host","host_incarnation":"boot","task_message_id":"tm","target_session_id":"target","execution_turn_id":"w","execution_status":"running","delivery_status":"pending","host_revision":1})).unwrap();
    db.tool(&r, "inbox", json!({"action":"finish","event_id":"a"}))
        .unwrap();
    send(&mut db, "b", "change");
    claim(&mut db, &r);
    db.tool(
        &r,
        "task",
        json!({"event_id":"b","action":"update","task_id":t,"expected_revision":1,"goal":"v2"}),
    )
    .unwrap();
    let w = who(Role::Worker, "w");
    db.tool(
        &w,
        "report",
        json!({"kind":"ready","summary":"Old","evidence":["old"]}),
    )
    .unwrap();
    let t = db.ipc("task_detail", json!({"task_id":t})).unwrap();
    assert_eq!(t["revision"], 2);
    assert!(t["candidate_report_id"].is_null());
    assert_eq!(t["status"], "todo");
}
#[test]
fn receipts_survive_process_restart_unknown_schema_unmodified() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path().join("data");
    {
        let mut db = Store::open(&p).unwrap();
        send(&mut db, "a", "word");
    }
    let mut b = Store::open(&p).unwrap();
    let v = send(&mut b, "a", "word");
    assert_eq!(v["seq"], 1);
    assert!(
        b.ipc(
            "chat_send",
            json!({"message_id":"a","operation_id":"receive-a","text":"changed"})
        )
        .is_err()
    );
    drop(b);
    let bad = d.path().join("old");
    let conn = Connection::open(&bad).unwrap();
    conn.execute_batch("PRAGMA user_version=999;CREATE TABLE old(v)")
        .unwrap();
    drop(conn);
    let before = std::fs::read(&bad).unwrap();
    assert!(Store::open(&bad).is_err());
    assert_eq!(before, std::fs::read(&bad).unwrap());
}
#[test]
fn once_naturally_exhausted_is_still_current_manual_pause_invalidates() {
    let mut db = store();
    let r = who(Role::Router, "r");
    send(&mut db, "e", "remind tomorrow");
    claim(&mut db, &r);
    let tid = task(&mut db, &r, "e", "ongoing")["task_id"].clone();
    let due = now_ms() + 10000;
    db.tool(&r,"task",json!({"action":"schedule","schedule_action":"set","task_id":tid,"event_id":"e","expected_revision":1,"schedule_spec":{"mode":"once","at":due}})).unwrap();
    db.tool(&r, "inbox", json!({"action":"finish","event_id":"e"}))
        .unwrap();
    assert_eq!(db.fire_due(due + 1000).unwrap(), 1);
    assert_eq!(db.fire_due(due + 2000).unwrap(), 0);
    let due_evt = claim(&mut db, &r);
    assert_ne!(due_evt, "e");
    db.ipc("task_action",json!({"action":"pause_schedule","task_id":tid,"expected_revision":1,"expected_epoch":1,"operation_id":"pause"})).unwrap();
    let evt = one(&db.conn, "SELECT * FROM events WHERE id=?", [&due_evt]).unwrap();
    assert!(!schedule::current(&db.conn, &evt).unwrap());
}
#[test]
fn calendar_dst_gap_and_fold() {
    use jiff::Timestamp;
    let parse = |s: &str| s.parse::<Timestamp>().unwrap().as_millisecond();
    let spec = serde_json::from_value(
        json!({"mode":"daily","local_time":"02:30","timezone":"America/New_York"}),
    )
    .unwrap();
    assert_eq!(
        schedule::next(&spec, parse("2026-03-08T05:00Z"))
            .unwrap()
            .unwrap(),
        parse("2026-03-08T07:00Z")
    );
    let spec = serde_json::from_value(
        json!({"mode":"daily","local_time":"01:30","timezone":"America/New_York"}),
    )
    .unwrap();
    assert_eq!(
        schedule::next(&spec, parse("2026-11-01T04:00Z"))
            .unwrap()
            .unwrap(),
        parse("2026-11-01T05:30Z")
    );
}
#[test]
fn helper_direct_and_late_router_share_slot_in_both_orders() {
    for host_first in [true, false] {
        let mut db = store();
        let r = who(Role::Router, "route");
        send(&mut db, "original", "Look this up and answer here");
        claim(&mut db, &r);
        let reference = seed_retrievable_fact(&db);
        let x=db.tool(&r,"assign",json!({"event_id":"original","action":"prepare","executor_kind":"helper","configured_profile_id":"profile","brief":"Only reply with the requested answer","delivery_mode":"user_facing_result","expected_result_type":"text","allowed_refs":[reference]})).unwrap()["execution_id"].clone();
        db.tool(
            &r,
            "inbox",
            json!({"action":"finish","event_id":"original"}),
        )
        .unwrap();
        let mut snap = json!({"execution_id":x,"host_id":"host","host_incarnation":"boot","task_message_id":"tm","target_session_id":"target","execution_turn_id":"actual","execution_status":"running","delivery_status":"pending","host_revision":1});
        db.record_delegation(&snap).unwrap();
        snap["execution_status"] = json!("completed");
        snap["delivery_status"] = json!("accepted");
        snap["host_revision"] = json!(2);
        let h = who(Role::Helper, "actual");
        let report = json!({"kind":"helper_result","summary":"Answer found","evidence":[reference],"evidence_refs":[{"source_ref":reference,"revision":1}],"user_facing_answer":"Exact requested result"});
        if host_first {
            db.record_delegation(&snap).unwrap();
        }
        let first = db.tool(&h, "report", report.clone()).unwrap();
        assert_eq!(first, db.tool(&h, "report", report).unwrap());
        if !host_first {
            db.record_delegation(&snap).unwrap();
        }
        db.record_delegation(&snap).unwrap();
        assert!(
            db.tool(
                &r,
                "reply",
                json!({"event_id":"original","kind":"answer","text":"second answer"})
            )
            .is_err()
        );
        let page = db.ipc("chat_page", json!({})).unwrap();
        assert_eq!(page["rows"].as_array().unwrap().len(), 2);
        assert_eq!(page["rows"][1]["text"], "Exact requested result");
        assert_eq!(page["rows"][1]["kind"], "answer");
        let stored = one(
            &db.conn,
            "SELECT payload FROM events WHERE direction='reply' AND reply_to='original'",
            [],
        )
        .unwrap();
        let payload: Value = serde_json::from_str(s(&stored, "payload").unwrap()).unwrap();
        assert_eq!(
            payload["evidence_refs"],
            json!([{"source_ref":reference,"revision":1}])
        );
        assert_eq!(db.pending_count().unwrap(), 0);
    }
}
#[test]
fn task_revision_does_not_authorize_superseded_execution() {
    let mut db = store();
    let r = who(Role::Router, "route");
    send(&mut db, "first", "Do it");
    claim(&mut db, &r);
    let t = task(&mut db, &r, "first", "deliverable")["task_id"].clone();
    let prepare = |db: &mut Store, e: &str, i: Option<Value>| {
        let mut p = json!({"event_id":e,"task_id":t,"expected_revision":1,"action":"prepare","executor_kind":"worker","brief":"current request","configured_profile_id":"profile"});
        if let Some(i) = i {
            p["item_id"] = i;
        }
        db.tool(&r, "assign", p).unwrap()["execution_id"].clone()
    };
    let observe = |db: &mut Store,
                   x: Value,
                   tm: &str,
                   sess: &str,
                   tr: &str,
                   rev: i64,
                   state: &str| {
        db.record_delegation(&json!({"execution_id":x,"host_id":"host","host_incarnation":"boot","task_message_id":tm,"target_session_id":sess,"execution_turn_id":tr,"execution_status":state,"delivery_status":"pending","host_revision":rev})).unwrap()
    };
    let x1 = prepare(&mut db, "first", None);
    observe(&mut db, x1.clone(), "tm", "old", "old-turn", 1, "running");
    db.tool(&r, "inbox", json!({"event_id":"first","action":"finish"}))
        .unwrap();
    send(&mut db, "second", "Use the other worker instead");
    claim(&mut db, &r);
    let i=db.tool(&r,"inbox",json!({"event_id":"second","action":"plan","items":[{"intent":"task","label":"Reassign","target_task_id":t}]})).unwrap()["items"][0]["item_id"].clone();
    let x2 = prepare(&mut db, "second", Some(i));
    observe(&mut db, x2.clone(), "tm2", "new", "new-turn", 1, "running");
    let mut worker = who(Role::Worker, "new-turn");
    worker.session_id = "new".into();
    worker.task_message_id = Some("tm2".into());
    let newer = db
        .tool(
            &worker,
            "report",
            json!({"kind":"ready","summary":"new","evidence":["new result"]}),
        )
        .unwrap();
    let mut old = who(Role::Worker, "old-turn");
    old.session_id = "old".into();
    db.tool(
        &old,
        "report",
        json!({"kind":"ready","summary":"old","evidence":["old result"]}),
    )
    .unwrap();
    observe(&mut db, x1, "tm", "old", "old-turn", 7, "completed");
    let got = db.ipc("task_detail", json!({"task_id":t})).unwrap();
    assert_eq!(got["current_execution_id"], x2);
    assert_eq!(got["candidate_report_id"], newer["report_id"]);
    assert_eq!(got["revision"], 1);
}
#[test]
fn watch_stops_future_checks_but_keeps_unresolved_user_decision() {
    let mut db = store();
    let r = who(Role::Router, "route");
    send(&mut db, "e", "Track this");
    claim(&mut db, &r);
    let t = task(&mut db, &r, "e", "ongoing")["task_id"].clone();
    db.tool(&r,"task",json!({"action":"schedule","schedule_action":"set","task_id":t,"event_id":"e","expected_revision":1,"schedule_spec":{"mode":"interval","interval_seconds":60}})).unwrap();
    let q=db.tool(&r,"reply",json!({"event_id":"e","task_id":t,"kind":"question","text":"Which account?","question":{"target":"account","choices":["only mine"]}})).unwrap()["event_id"].clone();
    let end=db.ipc("task_action",json!({"action":"end_monitoring","task_id":t,"expected_revision":1,"operation_id":"stop-watch"})).unwrap();
    assert_eq!(end["future_checks"], false);
    assert_ne!(end["status"], "done");
    assert_eq!(
        db.ipc("work_page", json!({"mode":"attention"})).unwrap()["total"],
        1
    );
    assert_eq!(db.ipc("decide",json!({"question_id":q,"operation_id":"d1","decision":"Can we change scope first?","expected_task_revision":1})).unwrap()["state"],"pending");
    assert_eq!(
        db.ipc("work_page", json!({"mode":"attention"})).unwrap()["total"],
        1
    );
    db.ipc("decide",json!({"question_id":q,"operation_id":"d2","decision":"only mine","expected_task_revision":1})).unwrap();
    assert_eq!(
        db.ipc("task_detail", json!({"task_id":t})).unwrap()["status"],
        "done"
    );
    assert_eq!(db.fire_due(now_ms() + 9_999_999).unwrap(), 0);
}
#[test]
fn original_visibility_is_not_executor_authority() {
    let mut db = store();
    let r = who(Role::Router, "r");
    send(&mut db, "multi", "work AND private family detail");
    claim(&mut db, &r);
    let plan=db.tool(&r,"inbox",json!({"action":"plan","event_id":"multi","items":[{"intent":"helper","label":"work","relevant_scope":"office"},{"intent":"helper","label":"home","relevant_scope":"family"}]})).unwrap();
    assert!(db.tool(&r,"assign",json!({"action":"prepare","event_id":"multi","item_id":plan["items"][0]["item_id"],"executor_kind":"helper","brief":"work only","allowed_refs":["event:multi"]})).is_err());
    // Another event in the same scope is not a loophole for full mixed-source text.
    let mut prior = store();
    let r2 = who(Role::Router, "r2");
    send(&mut prior, "historical", "private canary + ordinary work");
    claim(&mut prior, &r2);
    prior.tool(&r2,"inbox",json!({"event_id":"historical","action":"plan","items":[{"intent":"ignore","label":"one"},{"intent":"ignore","label":"two"}]})).unwrap();
    prior
        .tool(
            &r2,
            "inbox",
            json!({"event_id":"historical","action":"finish"}),
        )
        .unwrap();
    send(&mut prior, "new", "later task");
    claim(&mut prior, &r2);
    assert!(prior.tool(&r2,"assign",json!({"event_id":"new","action":"prepare","executor_kind":"helper","brief":"scoped request","allowed_visible_refs":["event:historical"]})).is_err());
    let h = who(Role::Helper, "other");
    assert!(db.tool(&h, "inbox", json!({"action":"claim"})).is_err());
    assert!(db.tool(&h, "task", json!({"action":"search"})).is_err());
}

#[test]
fn stable_cursor_rejects_different_filters() {
    let mut db = store();
    let r = who(Role::Router, "turn");
    for e in ["a", "b", "c"] {
        send(&mut db, e, "make one");
        claim(&mut db, &r);
        task(&mut db, &r, e, "deliverable");
        db.tool(&r, "inbox", json!({"action":"finish","event_id":e}))
            .unwrap();
    }
    let p = db
        .ipc("work_page", json!({"view":"open","limit":1}))
        .unwrap();
    assert_eq!(p["total"], 3);
    let c = p["next_cursor"].clone();
    assert!(c.is_string());
    let next = db
        .ipc("work_page", json!({"view":"open","limit":1,"cursor":c}))
        .unwrap();
    assert_ne!(next["rows"][0]["id"], p["rows"][0]["id"]);
    assert!(
        db.ipc(
            "work_page",
            json!({"view":"scheduled","limit":1,"cursor":c})
        )
        .is_err()
    );
}
#[test]
fn fairness_keeps_due_semantic_result_in_front_of_fourth_new_request() {
    let mut db = store();
    let r = who(Role::Router, "turn");
    let (x, mut snap) = one_shot(&mut db, &r, "original", "router", None);
    finish_host(&mut db, &mut snap);
    let due = one(
        &db.conn,
        "SELECT id FROM events WHERE kind='trigger_result' AND execution_id=?",
        [x.as_str()],
    )
    .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    db.conn
        .execute("UPDATE queue_state SET p1_count=0", [])
        .unwrap();
    for i in 0..9 {
        send(&mut db, &format!("u{i}"), "new");
    }
    for i in 0..3 {
        let e = claim(&mut db, &r);
        assert_eq!(e, format!("u{i}"));
        db.tool(
            &r,
            "reply",
            json!({"event_id":e,"kind":"answer","text":"done","finish_input":true}),
        )
        .unwrap();
    }
    assert_eq!(claim(&mut db, &r), due);
}

#[test]
fn deletion_must_match_the_previewed_derivatives() {
    let mut db = store();
    send(&mut db, "e", "original");
    let preview = db
        .ipc("event_delete_preview", json!({"event_id":"e"}))
        .unwrap();
    db.conn.execute("INSERT INTO k_memory(scope,key,category,value,revision,source,updated,forgotten) VALUES('owner','key','fact','value',1,'e',1,0)",[]).unwrap();
    assert!(
        db.ipc(
            "event_delete",
            json!({"event_id":"e","preview_token":preview["preview_token"],"operation_id":"delete"})
        )
        .is_err()
    );
    assert_eq!(
        db.ipc("chat_page", json!({})).unwrap()["rows"][0]["text"],
        "original"
    );
    let new_preview = db
        .ipc("event_delete_preview", json!({"event_id":"e"}))
        .unwrap();
    let delete = json!({"event_id":"e","preview_token":new_preview["preview_token"],"operation_id":"delete"});
    assert_eq!(
        db.ipc("event_delete", delete.clone()).unwrap()["deleted"],
        true
    );
    assert!(db.ipc("event_delete", delete).is_ok());
    assert_eq!(
        db.ipc("chat_page", json!({})).unwrap()["rows"][0]["text"],
        ""
    );
}

#[test]
fn distinct_unknowns_are_visible_until_confirmed_not_merely_prepared_or_queued() {
    let mut db = store();
    let r = who(Role::Router, "router");
    send(&mut db, "mixed", "Five unrelated requests");
    claim(&mut db, &r);
    let plan = db
        .tool(
            &r,
            "inbox",
            json!({"action":"plan","event_id":"mixed","items":[
                {"intent":"helper","label":"Dispatch unknown"},
                {"intent":"helper","label":"Execution unknown"},
                {"intent":"helper","label":"Delivery unknown"},
                {"intent":"helper","label":"Just prepared"},
                {"intent":"helper","label":"Just queued"}
            ]}),
        )
        .unwrap();
    let mut xs = vec![];
    for item in plan["items"].as_array().unwrap() {
        xs.push(db.tool(&r, "assign", json!({"action":"prepare","event_id":"mixed","item_id":item["item_id"],"executor_kind":"helper","brief":"Specific unrelated request"})).unwrap()["execution_id"].as_str().unwrap().to_owned());
    }
    let observe = |db: &mut Store, i: usize, execution: &str, delivery: &str, rev: i64| {
        db.record_delegation(&json!({"execution_id":xs[i],"host_id":"host","host_incarnation":"boot","task_message_id":format!("task-message-{i}"),"target_session_id":format!("session-{i}"),"execution_status":execution,"delivery_status":delivery,"host_revision":rev})).unwrap();
    };
    db.dispatch_outcome(&xs[0], "unknown", "no receipt")
        .unwrap();
    observe(&mut db, 1, "running", "pending", 1);
    // The Extension's persisted observation field may be unknown even after an
    // exact native dispatch receipt. Host does not itself expose an Unknown enum.
    db.conn
        .execute(
            "UPDATE executions SET execution_status='unknown' WHERE id=?",
            [&xs[1]],
        )
        .unwrap();
    observe(&mut db, 2, "completed", "unknown", 1);
    observe(&mut db, 4, "queued", "pending", 1);
    let query = json!({"mode":"attention","scope":"owner"});
    let attention = db.ipc("work_page", query.clone()).unwrap();
    let rows = attention["rows"].as_array().unwrap();
    assert_eq!(attention["total"], 3);
    for i in 0..3 {
        let row = rows.iter().find(|row| row["id"] == xs[i]).unwrap();
        assert_eq!(row["item_id"], plan["items"][i]["item_id"]);
        assert_eq!(row["execution_id"], xs[i]);
        assert_eq!(row["source_event_id"], "mixed");
    }
    db.dispatch_outcome(&xs[0], "rejected", "Host rejection confirmed")
        .unwrap();
    observe(&mut db, 1, "running", "pending", 2);
    let remaining = db.ipc("work_page", query.clone()).unwrap();
    assert_eq!(remaining["total"], 1);
    assert_eq!(remaining["rows"][0]["execution_id"], xs[2]);
    observe(&mut db, 2, "completed", "accepted", 2);
    assert_eq!(db.ipc("work_page", query.clone()).unwrap()["total"], 0);
    // A late repeated observation of the earlier Host revision cannot resurrect it.
    observe(&mut db, 2, "completed", "unknown", 1);
    assert_eq!(db.ipc("work_page", query).unwrap()["total"], 0);
}

#[test]
fn projects_are_paginated_without_hidden_rows() {
    let mut db = store();
    for i in 0..83 {
        db.conn
            .execute(
                "INSERT INTO projects VALUES(?,?,?,?)",
                params![format!("p{i:03}"), format!("Project {i}"), "owner", i],
            )
            .unwrap();
    }
    let mut cursor = Value::Null;
    let mut ids = std::collections::HashSet::new();
    loop {
        let page = db
            .ipc("projects", json!({"limit":7,"cursor":cursor}))
            .unwrap();
        assert_eq!(page["total"], 83);
        for row in page["rows"].as_array().unwrap() {
            assert!(ids.insert(row["id"].as_str().unwrap().to_owned()));
        }
        cursor = page["next_cursor"].clone();
        if cursor.is_null() {
            break;
        }
    }
    assert_eq!(ids.len(), 83);
}

fn seed_retrievable_fact(db: &Store) -> String {
    let reference = r#"["memory","owner","fact"]"#;
    db.conn.execute("INSERT INTO k_memory(scope,key,category,value,revision,source,updated,forgotten) VALUES('owner','fact','fact','Current fact',1,'original',1,0)",[]).unwrap();
    db.conn
        .execute(
            "INSERT INTO k_fts VALUES(?,'memory','owner',1,'Current fact')",
            [reference],
        )
        .unwrap();
    reference.into()
}
fn one_shot(
    db: &mut Store,
    r: &CallContext,
    eid: &str,
    mode: &str,
    reference: Option<&str>,
) -> (String, Value) {
    send(db, eid, "Current user request");
    assert_eq!(claim(db, r), eid);
    let x=db.tool(r,"assign",json!({"event_id":eid,"action":"prepare","executor_kind":"helper","configured_profile_id":"profile","brief":"Specific bounded action","delivery_mode":mode,"expected_result_type":"text","allowed_refs":reference.into_iter().collect::<Vec<_>>() })).unwrap()["execution_id"].as_str().unwrap().to_owned();
    db.tool(r, "inbox", json!({"event_id":eid,"action":"finish"}))
        .unwrap();
    let snap = json!({"execution_id":x,"host_id":"host","host_incarnation":"boot","task_message_id":"tm","target_session_id":"target","execution_turn_id":"actual","execution_status":"running","delivery_status":"pending","host_revision":1});
    db.record_delegation(&snap).unwrap();
    (x, snap)
}
fn finish_host(db: &mut Store, snap: &mut Value) {
    snap["host_revision"] = json!(2);
    snap["execution_status"] = json!("completed");
    snap["delivery_status"] = json!("accepted");
    snap["native_result_preview"] = json!("private native preview must never surface in P2");
    db.record_delegation(snap).unwrap();
}
fn linked_change(db: &mut Store, r: &CallContext) {
    db.ipc("chat_send",json!({"message_id":"change","operation_id":"send-change","text":"Use updated value instead","reply_to":"original"})).unwrap();
    assert_eq!(claim(db, r), "change");
    let i=db.tool(r,"inbox",json!({"event_id":"change","action":"plan","items":[{"intent":"change","label":"Supersede the previous lookup"}]})).unwrap()["items"][0]["item_id"].clone();
    db.tool(r,"reply",json!({"event_id":"change","item_id":i,"kind":"answer","text":"Changed as requested","finish_input":true})).unwrap();
}
#[test]
fn direct_requires_exact_evidence_and_current_knowledge_revision() {
    for stale in [false, true] {
        let mut db = store();
        let r = who(Role::Router, "router");
        let ref_id = seed_retrievable_fact(&db);
        let (_, mut snap) = one_shot(&mut db, &r, "original", "user_facing_result", Some(&ref_id));
        let h = who(Role::Helper, "actual");
        let report = if stale {
            db.tool(&h,"report",json!({"kind":"helper_result","summary":"old private fact","evidence":[ref_id],"evidence_refs":[{"source_ref":ref_id,"revision":1}],"user_facing_answer":"old answer"})).unwrap()
        } else {
            db.tool(&h,"report",json!({"kind":"helper_result","summary":"private draft without cited proof","evidence":[],"user_facing_answer":"unverified answer"})).unwrap()
        };
        if stale {
            db.conn
                .execute(
                    "UPDATE k_memory SET value='Corrected fact',revision=2 WHERE key='fact'",
                    [],
                )
                .unwrap();
        }
        finish_host(&mut db, &mut snap);
        assert_eq!(
            db.ipc("chat_page", json!({})).unwrap()["rows"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        let claimed = db.tool(&r, "inbox", json!({"action":"claim"})).unwrap()["items"][0].clone();
        let expected = if stale {
            Value::Null
        } else {
            report["report_id"].clone()
        };
        assert_eq!(claimed["payload"]["report_id"], expected);
        assert_eq!(claimed["payload"]["report_available"], !stale);
        assert_eq!(
            claimed["text"],
            "执行结果待检查，请按实际来源与报告核对后处理"
        );
        assert!(!claimed.to_string().contains("private"));
        assert!(!claimed.to_string().contains("old answer"));
        if stale {
            assert!(db.tool(&r,"reply",json!({"event_id":claimed["event_id"],"kind":"answer","text":"stale","report_id":report["report_id"]})).is_err());
        }
        let mut answer = json!({"event_id":claimed["event_id"],"kind":"answer","text":"Result requires review","finish_input":true});
        if !stale {
            answer["report_id"] = expected;
        }
        db.tool(&r, "reply", answer).unwrap();
        assert_eq!(db.pending_count().unwrap(), 0);
        assert_eq!(
            db.ipc("chat_page", json!({})).unwrap()["rows"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
    }
}
#[test]
fn explicitly_linked_change_precedes_and_retires_old_one_shot_result() {
    let mut db = store();
    let r = who(Role::Router, "router");
    let (_, mut snap) = one_shot(&mut db, &r, "original", "router", None);
    let h = who(Role::Helper, "actual");
    let report = db
        .tool(
            &h,
            "report",
            json!({"kind":"helper_result","summary":"old result","evidence":[]}),
        )
        .unwrap();
    finish_host(&mut db, &mut snap);
    let old = claim(&mut db, &r);
    // Race: correction comes in after Router has already claimed the result.
    db.ipc("chat_send",json!({"message_id":"change","operation_id":"send-change","text":"Use updated value instead","reply_to":"original"})).unwrap();
    let out=db.tool(&r,"reply",json!({"event_id":old,"kind":"answer","text":"obsolete","report_id":report["report_id"]})).unwrap();
    assert_eq!(out["deferred"], true);
    linked_change(&mut db, &r);
    assert_eq!(
        db.tool(&r, "inbox", json!({"action":"claim"})).unwrap()["items"],
        json!([])
    );
    let replies = db.ipc("chat_page", json!({})).unwrap()["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|v| v["direction"] == "reply")
        .count();
    assert_eq!(replies, 1);
    assert_eq!(db.pending_count().unwrap(), 0);
}
#[test]
fn same_task_user_change_precedes_earlier_queued_result_without_starving_unlinked() {
    let mut db = store();
    let r = who(Role::Router, "route");
    send(&mut db, "original", "Work");
    claim(&mut db, &r);
    let tid = task(&mut db, &r, "original", "deliverable")["task_id"].clone();
    let x=db.tool(&r,"assign",json!({"event_id":"original","action":"prepare","executor_kind":"worker","configured_profile_id":"profile","brief":"work","task_id":tid,"expected_revision":1,"delivery_mode":"router"})).unwrap()["execution_id"].clone();
    db.tool(
        &r,
        "inbox",
        json!({"event_id":"original","action":"finish"}),
    )
    .unwrap();
    let mut snap = json!({"execution_id":x,"host_id":"host","host_incarnation":"boot","task_message_id":"tm","target_session_id":"target","execution_turn_id":"actual","execution_status":"running","delivery_status":"pending","host_revision":1});
    db.record_delegation(&snap).unwrap();
    let h = who(Role::Worker, "actual");
    db.tool(
        &h,
        "report",
        json!({"kind":"ready","summary":"old result","evidence":["artifact"]}),
    )
    .unwrap();
    finish_host(&mut db, &mut snap);
    db.ipc("chat_send",json!({"message_id":"change","operation_id":"send-change","text":"Change task","task_id":tid})).unwrap();
    db.conn
        .execute("UPDATE queue_state SET p1_count=3", [])
        .unwrap();
    assert_eq!(claim(&mut db, &r), "change");
    db.tool(&r,"task",json!({"event_id":"change","action":"update","task_id":tid,"expected_revision":1,"goal":"Updated work"})).unwrap();
    db.tool(&r, "inbox", json!({"event_id":"change","action":"finish"}))
        .unwrap();
    assert_eq!(
        db.tool(&r, "inbox", json!({"action":"claim"})).unwrap()["items"],
        json!([])
    );
    assert_eq!(db.pending_count().unwrap(), 0);
}
#[test]
fn retirement_releases_only_exact_old_unknown_assignment_without_changing_outcome() {
    let mut db = store();
    let r = who(Role::Router, "route");
    send(&mut db, "original", "Work");
    claim(&mut db, &r);
    let tid = task(&mut db, &r, "original", "deliverable")["task_id"].clone();
    let x=db.tool(&r,"assign",json!({"event_id":"original","action":"prepare","executor_kind":"worker","brief":"work","task_id":tid,"expected_revision":1})).unwrap()["execution_id"].as_str().unwrap().to_owned();
    db.conn.execute("UPDATE executions SET native_call_id='old-native',dispatch_status='unknown' WHERE id=?",[&x]).unwrap();
    assert!(!db.can_retire_unknown_execution(&x, "host", "boot").unwrap());
    assert!(
        !db.can_retire_unknown_execution(&x, "other", "later")
            .unwrap()
    );
    assert!(
        db.can_retire_unknown_execution(&x, "host", "later")
            .unwrap()
    );
    let result = db.retire_unknown_execution(&x, "host", "later").unwrap();
    assert_eq!(result["execution_status"], "unknown");
    assert_eq!(result["dispatch_status"], "unknown");
    let row=one(&db.conn,"SELECT a.state,x.execution_status,x.dispatch_status FROM assignments a JOIN executions x ON x.assignment_id=a.id WHERE x.id=?",[&x]).unwrap();
    assert_eq!(row["state"], "retired");
    assert_eq!(row["execution_status"], "unknown");
    assert_eq!(row["dispatch_status"], "unknown");
    assert!(
        !db.can_retire_unknown_execution(&x, "host", "later")
            .unwrap()
    );
    assert!(db.retire_unknown_execution(&x, "host", "later").is_err());
    assert_eq!(
        db.ipc("work_page", json!({"mode":"attention"})).unwrap()["total"],
        0
    );
}

#[test]
fn exact_helper_memory_creation_cannot_outlive_a_linked_withdrawal() {
    let mut db = store();
    let r = who(Role::Router, "route");
    send(&mut db, "original", "Remember a new fixture fact");
    assert_eq!(claim(&mut db, &r), "original");
    let p = json!({"event_id":"original","action":"prepare","executor_kind":"helper","configured_profile_id":"profile","brief":"Remember specific new fact","memory_mutation":{"action":"put","scope":"owner","source_event_id":"original","expected_revision":0,"key":"new-key","category":"fact","value":"new fixture value"}});
    let prep = db.tool(&r, "assign", p).unwrap();
    assert_eq!(prep["delivery_mode"], "router");
    let x = prep["execution_id"].as_str().unwrap();
    db.tool(
        &r,
        "inbox",
        json!({"event_id":"original","action":"finish"}),
    )
    .unwrap();
    db.record_delegation(&json!({"execution_id":x,"host_id":"host","host_incarnation":"boot","task_message_id":"tm","target_session_id":"target","execution_turn_id":"actual","execution_status":"running","delivery_status":"pending","host_revision":1})).unwrap();
    assert!(Store::memory_mutation_current(&db.conn, x).unwrap());
    send(&mut db, "unrelated", "A question about something else");
    assert!(Store::memory_mutation_current(&db.conn, x).unwrap());
    assert_eq!(claim(&mut db, &r), "unrelated");
    db.tool(&r,"reply",json!({"event_id":"unrelated","kind":"answer","text":"Independent answer","finish_input":true})).unwrap();
    db.ipc("chat_send",json!({"message_id":"change","operation_id":"send-change","text":"Use updated value instead","reply_to":"original"})).unwrap();
    assert!(!Store::memory_mutation_current(&db.conn, x).unwrap());
    linked_change(&mut db, &r);
    assert!(!Store::memory_mutation_current(&db.conn, x).unwrap());
}
