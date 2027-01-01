use super::*;
#[test]
fn defaulting_a_model_supplied_role_is_forbidden() {
    let v = json!({"ext_protocol_version":4,"grants":["tools","automation","hooks.before_toolcall"],"host_capabilities":["automation"],"extension_id":"superagent","instance_id":42,"settings":{"router_agent":"router","router_session":"s","worker_agents":["w"],"helper_agents":["h"]}});
    let cfg = Config::parse(&v).unwrap();
    assert!(cfg.check_ready(&json!({"host_id":"host","host_incarnation":"inc","automation":{"id":"superagent","agents":["router","w"]}})).is_err());
    let ready = json!({"host_id":"host","host_incarnation":"inc","automation":{"id":"superagent","agents":["router","w","h"],"permissions":{"allow_message_events":true}}});
    assert!(cfg.check_ready(&ready).is_err());
    let mut ready = ready;
    ready["automation"]["permissions"]["allow_delegate"] = json!(true);
    assert!(cfg.check_ready(&ready).is_err());
    ready["automation"]["permissions"]["allow_root_delegate"] = json!(true);
    assert!(cfg.check_ready(&ready).is_ok());
    let mut v = v;
    v["settings"]["helper_agents"] = json!(["w"]);
    assert!(Config::parse(&v).is_err());
}
#[test]
fn process_tools_cannot_inherit_unsafe_router_auto() {
    let safe = json!({"execution":{"approval":"auto"},"tools":[{"name":"agent"},{"name":"read"}],"web_search":"off"});
    assert!(safe_tools(&safe, Role::Helper).is_ok());
    let mut tools = safe.clone();
    tools["tools"][1]["name"] = json!("bash");
    assert!(safe_tools(&tools, Role::Helper).is_err());
    assert!(safe_tools(&tools, Role::Worker).is_err());
    assert!(safe_tools(&safe, Role::Router).is_err());
}
#[test]
fn maintenance_profile_has_no_general_tools_and_can_propose() {
    let mut c = json!({"execution":{"approval":"auto"},"tools":[{"name":"superagent_memory"},{"name":"superagent_recall"}],"web_search":"off"});
    assert!(safe_tools(&c, Role::Maintenance).is_ok());
    c["tools"][1]["name"] = json!("read");
    assert!(safe_tools(&c, Role::Maintenance).is_err());
    c["tools"] = json!([]);
    assert!(safe_tools(&c, Role::Maintenance).is_err());
}
#[test]
fn unknown_write_is_not_replayed() {
    let c = rusqlite::Connection::open_in_memory().unwrap();
    ledger::init(&c, "h", "r", "s").unwrap();
    assert!(ledger::init(&c, "different", "r", "s").is_err());
    assert!(ledger::reserve(&c, "op", "one").unwrap());
    assert!(!ledger::reserve(&c, "op", "two").unwrap());
    assert_eq!(
        ledger::effect(&c, "op").unwrap().unwrap()["status"],
        "unknown"
    );
    assert!(ledger::settle(&c, "op", "two", &json!("x")).is_err());
    ledger::settle(&c, "op", "one", &json!("y")).unwrap();
}
#[test]
fn host_id_shape() {
    for _ in 0..64 {
        let s = host_id().unwrap();
        assert_eq!(s.len(), 20);
        assert!(
            s.bytes()
                .all(|b| b"0123456789abcdefghjkmnpqrstvwxyz".contains(&b))
        );
    }
}
#[test]
fn peer_scope_requires_an_entrusted_relationship() {
    let a = json!({"scope":"shared","origin":"one","contract":"{\"allowed_refs\":[\"r\"]}"});
    let mut b = a.clone();
    b["origin"] = json!("two");
    assert!(ledger::peers(&a, &b));
    b["contract"] = json!("{\"allowed_refs\":[]}");
    assert!(!ledger::peers(&a, &b));
    b["origin"] = a["origin"].clone();
    assert!(ledger::peers(&a, &b));
    b["scope"] = json!("else");
    assert!(!ledger::peers(&a, &b));
}
#[test]
fn native_receipt_requires_exact_origin_and_singular_association() {
    let mut a = json!({"turn_id":"t","records":[{"kind":"tool_result","name":"agent","tool_call_id":"c","result":{"outcome":"success"},"delegations":[{"parent":{"agent_id":"r","session_id":"s"},"origin":{"turn_id":"t","tool_call_id":"c"},"task_message_id":"m"}]}]});
    assert_eq!(
        recovery::association(&a, "s", "r", "c").as_deref(),
        Some("m")
    );
    assert!(recovery::association(&a, "other", "r", "c").is_none());
    a["records"][0]["name"] = json!("superagent_assign");
    assert_eq!(
        recovery::association(&a, "s", "r", "c").as_deref(),
        Some("m")
    );
    a["records"][0]["name"] = json!("agent");
    let x = a["records"][0]["delegations"][0].clone();
    a["records"][0]["delegations"]
        .as_array_mut()
        .unwrap()
        .push(x);
    assert!(recovery::association(&a, "s", "r", "c").is_none());
    assert!(!recovery::denied_call(&a, "c"));
    a["records"][0]["result"]["outcome"] = json!("denied");
    assert!(recovery::denied_call(&a, "c"));
}
#[test]
fn observation_subscribes_only_to_consumed_pushes_and_preserves_resync_reason() {
    // The same request builder is used for first subscription and resubscription.
    let request = scheduler::observation_request("host");
    assert_eq!(
        request,
        json!({
            "scope":{"kind":"host","host_id":"host"},
            "categories":["state","completion","message"],
            "push_kinds":["session.state","delegation.state","turn.finished","message.bound"]
        })
    );
    let mut status = json!({});
    let note = json!({"subscription_id":"actual-sub","fault":{"code":1503,"message":"automation subscription queue limit exceeded"}});
    scheduler::note_observation_resync(&mut status, &note);
    assert_eq!(
        status["observation_error"],
        "events.resync_required: Host fault 1503: automation subscription queue limit exceeded"
    );
    status["observation_error"] = Value::Null; // the next successful refresh
    assert_eq!(status["last_observation_resync"]["code"], 1503);
    assert_eq!(
        status["last_observation_resync"]["reason"],
        note["fault"]["message"]
    );
    assert_eq!(
        status["last_observation_resync"]["subscription_id"],
        "actual-sub"
    );
}

#[test]
fn wake_must_be_bound_to_the_exact_native_input() {
    let r = json!({"records":[{"kind":"user","message_id":"first","source":{"kind":"automation","automation_id":"sa"}}]});
    assert!(scheduler::has_bound_input(&r, "first", "sa"));
    assert!(!scheduler::has_bound_input(&r, "second", "sa"));
    assert!(!scheduler::has_bound_input(&r, "first", "other"));
}
#[test]
fn inspectors_exclude_reasoning_and_keep_stable_pages() {
    let r = json!({"records":[{"position":0,"kind":"assistant","response":{"content":[{"type":"reasoning","data":"secret"},{"type":"text","data":"visible"}]}},{"position":2,"kind":"tool_result","name":"read","result":{"outcome":"success","output":"secret"}}]});
    let p = scheduler::inspect_records(&r, &json!({"limit":1})).unwrap();
    assert_eq!(p["rows"][0]["title"], "visible");
    assert_eq!(p["next_cursor"], 0);
    let next = scheduler::inspect_records(&r, &json!({"limit":1,"cursor":0})).unwrap();
    assert_eq!(next["rows"][0]["position"], 2);
    assert!(next["next_cursor"].is_null());
    assert!(!next.to_string().contains("secret"));
}
#[cfg(unix)]
#[test]
fn database_alias_cannot_acquire_an_independent_writer_lease() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let t = tempfile::tempdir().unwrap();
    std::fs::set_permissions(t.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let db = t.path().join("db");
    std::fs::write(&db, b"test").unwrap();
    assert!(canonical_db(&db).is_ok());
    let alias = t.path().join("link");
    symlink(&db, &alias).unwrap();
    assert!(canonical_db(&alias).is_err());
    std::fs::hard_link(&db, t.path().join("hard")).unwrap();
    assert!(canonical_db(&db).is_err());
}

#[test]
fn queued_stop_is_delegation_specific_and_never_picks_another_active_turn() {
    let mut v = json!({"task_message_id":"m","target":{"session_id":"s","agent_id":"w"},"execution":{"status":"queued"}});
    assert!(scheduler::queued_for(&v, "s", "w", "m"));
    assert!(!scheduler::queued_for(&v, "s", "w", "different"));
    v["execution"]["turn_id"] = json!("new-running");
    assert!(!scheduler::queued_for(&v, "s", "w", "m"));
}
#[test]
fn one_active_native_writer_per_real_workspace_not_per_title() {
    let c = rusqlite::Connection::open_in_memory().unwrap();
    c.execute_batch("CREATE TABLE assignments(id TEXT,state TEXT); INSERT INTO assignments VALUES('A','active'); CREATE TABLE executions(id TEXT,native_call_id TEXT,dispatch_status TEXT,execution_status TEXT,contract TEXT,assignment_id TEXT,native_operation_id TEXT)").unwrap();
    let json = json!({"native_policy":{"write_root":"/worktree/a"}}).to_string();
    c.execute(
        "INSERT INTO executions VALUES ('X',NULL,'prepared','unknown',?,'A',NULL)",
        [json],
    )
    .unwrap();
    assert!(ledger::check_write_slot(&c, "Y", "/worktree/a").is_ok());
    c.execute_batch("UPDATE executions SET native_call_id='native',dispatch_status='accepted',execution_status='running'").unwrap();
    assert!(ledger::check_write_slot(&c, "Y", "/worktree/a").is_err());
    assert!(ledger::check_write_slot(&c, "Y", "/worktree/b").is_ok());
    assert!(ledger::check_write_slot(&c, "X", "/worktree/a").is_ok());
    c.execute_batch("UPDATE assignments SET state='retired'")
        .unwrap();
    assert!(ledger::check_write_slot(&c, "Y", "/worktree/a").is_ok());
    c.execute_batch(
        "UPDATE assignments SET state='active'; UPDATE executions SET execution_status='completed'",
    )
    .unwrap();
    assert!(ledger::check_write_slot(&c, "Y", "/worktree/a").is_ok());
}

#[test]
fn queued_work_never_grants_an_unrelated_ordinary_turn_its_scope() {
    let mut r = json!({"task_message_id":"m","turn_id":Value::Null});
    assert!(!runtime::bound_turn(&r, "old", None));
    r["turn_id"] = json!("new");
    assert!(!runtime::bound_turn(&r, "old", None));
    assert!(!runtime::bound_turn(&r, "new", Some("other")));
    assert!(runtime::bound_turn(&r, "new", Some("m")));
}

#[test]
fn fixed_maintenance_profile_is_dedicated_not_a_business_helper() {
    let mut input = json!({"ext_protocol_version":4,"grants":["tools","automation","hooks.before_toolcall"],"host_capabilities":["automation"],"extension_id":"superagent","instance_id":42,
      "settings":{"router_agent":"r","router_session":"s","worker_agents":["w"],"helper_agents":["h"],"knowledge_maintenance":{"mode":"idle","helper_agent":"m"}}});
    let cfg = Config::parse(&input).unwrap();
    assert!(matches!(cfg.agents.get("m"), Some(Role::Maintenance)));
    assert_eq!(cfg.hook_id("m").unwrap(), "sa-maintenance-m");
    input["settings"]["knowledge_maintenance"]["helper_agent"] = json!("w");
    assert!(Config::parse(&input).is_err());
}

#[test]
fn maintenance_binding_requires_original_input_in_exact_host_turn() {
    let history = json!({"data":{"items":[{"kind":"user","turn_id":"T","message_id":"M","source":{"kind":"automation","automation_id":"SA"}}]}});
    assert!(maintenance::maintenance_input(&history, "T", "M", "SA"));
    assert!(!maintenance::maintenance_input(
        &history, "old-turn", "M", "SA"
    ));
    assert!(!maintenance::maintenance_input(
        &history,
        "T",
        "wrong-message",
        "SA"
    ));
    assert!(!maintenance::maintenance_input(
        &history,
        "T",
        "M",
        "foreign-extension"
    ));
    let mut wrong = history;
    wrong["data"]["items"][0]["source"]["kind"] = json!("user");
    assert!(!maintenance::maintenance_input(&wrong, "T", "M", "SA"));
}

#[test]
fn direct_dispatch_receipt_and_reservation_never_replay_or_erase_native_acceptance() {
    let mut db = Store::open(Path::new(":memory:")).unwrap();
    let caller = CallContext {
        role: Role::Router,
        host_id: "host".into(),
        host_incarnation: "boot".into(),
        agent_id: "router".into(),
        session_id: "parent".into(),
        turn_id: "turn".into(),
        tool_call_id: "dispatch-call".into(),
        task_message_id: None,
        scope: "owner".into(),
    };
    db.ipc(
        "chat_send",
        json!({"message_id":"source","operation_id":"receive-source","text":"Inspect the records"}),
    )
    .unwrap();
    db.tool(&caller, "inbox", json!({"action":"claim"}))
        .unwrap();
    let args = json!({"action":"dispatch","event_id":"source","executor_kind":"helper","configured_profile_id":"helper","brief":"Inspect the relevant record only"});
    let intent = db.tool(&caller, "assign", args.clone()).unwrap();
    let eid = intent["execution_id"].as_str().unwrap();
    assert_eq!(
        ledger::dispatch_receipt(&db, eid).unwrap().0["dispatch_status"],
        "prepared"
    );
    let policy = json!({"approval":"ask","tools":["read","superagent_report"],"workspace":"/work","write_root":"/work"});
    let mut duplicate = caller.clone();
    duplicate.tool_call_id = "concurrent-duplicate".into();
    assert!(ledger::check_dispatch_intent(&db.conn, Some(&duplicate), eid).is_err());
    ledger::reject_unreserved(&db, &duplicate, eid, "not original invocation").unwrap();
    assert_eq!(
        ledger::dispatch_receipt(&db, eid).unwrap().0["dispatch_status"],
        "prepared"
    );
    let brief = ledger::bind_expected(
        &mut db,
        &caller,
        eid,
        "helper",
        None,
        Some("/work"),
        &policy,
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&brief).unwrap()["origin_event_id"],
        "source"
    );
    let mut replay = caller.clone();
    replay.tool_call_id = "retry-in-same-turn".into();
    assert_eq!(
        db.tool(&replay, "assign", args).unwrap()["execution_id"],
        eid
    );
    assert!(
        ledger::bind_expected(
            &mut db,
            &replay,
            eid,
            "helper",
            None,
            Some("/work"),
            &policy
        )
        .unwrap()
        .is_none()
    );
    assert!(ledger::check_write_slot(&db.conn, "other", "/work").is_err());
    assert!(
        !ledger::dispatch_receipt(&db, eid)
            .unwrap()
            .0
            .to_string()
            .contains("Inspect the relevant record only")
    );
    ledger::dispatch_uncertain(&db, eid, "lost response").unwrap();
    assert_eq!(
        ledger::dispatch_receipt(&db, eid).unwrap().0["dispatch_status"],
        "unknown"
    );
    let snapshot = json!({"host_id":"host","host_incarnation":"boot","caller":{"agent_id":"router","session_id":"parent"},"origin":{"turn_id":"turn","tool_call_id":"dispatch-call"},"target":{"agent_id":"helper","session_id":"child"},"task_message_id":"delegated","revision":1,"execution":{"status":"running","turn_id":"child-turn"},"delivery":{"status":"pending"}});
    ledger::merge(&mut db, "host", "boot", "router", "parent", &snapshot).unwrap();
    ledger::dispatch_uncertain(&db, eid, "late receipt loss").unwrap();
    let (receipt, reserved) = ledger::dispatch_receipt(&db, eid).unwrap();
    assert!(reserved);
    assert_eq!(receipt["dispatch_status"], "accepted");
    assert_eq!(receipt["task_message_id"], "delegated");
    assert_eq!(receipt["target_session_id"], "child");
    assert_eq!(receipt["execution_status"], "running");
    // A transient current Host lookup error cannot revoke a proven input
    // acceptance or block the exact executor's subsequent legitimate report.
    ledger::note_recovery_problem(&db, eid, false, "native read timed out").unwrap();
    assert_eq!(
        ledger::dispatch_receipt(&db, eid).unwrap().0["dispatch_status"],
        "accepted"
    );
    let executor = CallContext {
        role: Role::Helper,
        agent_id: "helper".into(),
        session_id: "child".into(),
        turn_id: "child-turn".into(),
        task_message_id: Some("delegated".into()),
        tool_call_id: "actual-report".into(),
        ..caller.clone()
    };
    assert_eq!(
        db.tool(
            &executor,
            "report",
            json!({"kind":"helper_result","summary":"verified","evidence":[]})
        )
        .unwrap()["recorded"],
        true
    );
    // Proven loss of the original native generation still requires explicit
    // recovery. There is no new dispatch or automatic replay.
    ledger::note_recovery_problem(&db, eid, true, "old Host incarnation; not replayed").unwrap();
    assert_eq!(
        ledger::dispatch_receipt(&db, eid).unwrap().0["dispatch_status"],
        "unknown"
    );
    assert!(ledger::dispatch_receipt(&db, eid).unwrap().1);
}

#[test]
fn exact_terminal_receipt_settles_once_after_sparse_observation_gap() {
    let mut db = Store::open(Path::new(":memory:")).unwrap();
    let caller = CallContext {
        role: Role::Router,
        host_id: "host".into(),
        host_incarnation: "boot".into(),
        agent_id: "router".into(),
        session_id: "parent".into(),
        turn_id: "turn".into(),
        tool_call_id: "dispatch-call".into(),
        task_message_id: None,
        scope: "owner".into(),
    };
    db.ipc(
        "chat_send",
        json!({"message_id":"source","operation_id":"receive-source","text":"Inspect the records"}),
    )
    .unwrap();
    db.tool(&caller, "inbox", json!({"action":"claim"}))
        .unwrap();
    let intent = db.tool(&caller, "assign", json!({"action":"dispatch","event_id":"source","executor_kind":"helper","configured_profile_id":"helper","brief":"Inspect the relevant record only","delivery_mode":"router"})).unwrap();
    let eid = intent["execution_id"].as_str().unwrap();
    let policy = json!({"approval":"ask","tools":["read","superagent_report"],"workspace":"/work","write_root":"/work"});
    ledger::bind_expected(
        &mut db,
        &caller,
        eid,
        "helper",
        None,
        Some("/work"),
        &policy,
    )
    .unwrap()
    .unwrap();
    let running = json!({"host_id":"host","host_incarnation":"boot","caller":{"agent_id":"router","session_id":"parent"},"origin":{"turn_id":"turn","tool_call_id":"dispatch-call"},"target":{"agent_id":"helper","session_id":"child"},"task_message_id":"delegated","revision":1,"execution":{"status":"running","turn_id":"child-turn"},"delivery":{"status":"pending"}});
    ledger::merge(&mut db, "host", "boot", "router", "parent", &running).unwrap();
    db.tool(
        &caller,
        "inbox",
        json!({"action":"finish","event_id":"source"}),
    )
    .unwrap();
    let executor = CallContext {
        role: Role::Helper,
        agent_id: "helper".into(),
        session_id: "child".into(),
        turn_id: "child-turn".into(),
        task_message_id: Some("delegated".into()),
        tool_call_id: "actual-report".into(),
        ..caller.clone()
    };
    let report = db
        .tool(
            &executor,
            "report",
            json!({"kind":"helper_result","summary":"Verified result","evidence":[]}),
        )
        .unwrap();
    // Model a gap in observation: both terminal pushes are missed, and the new
    // current baseline has no settled delegation. Its absence cannot settle anything.
    assert_eq!(db.pending_count().unwrap(), 0);
    assert_eq!(
        ledger::dispatch_receipt(&db, eid).unwrap().0["execution_status"],
        "running"
    );
    // Pass the exact native delegation receipt to the same merger used by
    // reconcile_calls. This is a ledger test, not a simulated RPC success.
    let mut terminal = running.clone();
    terminal["revision"] = json!(3);
    terminal["execution"]["status"] = json!("completed");
    terminal["delivery"]["status"] = json!("accepted");
    for receipt in [&terminal, &running, &terminal] {
        ledger::merge(&mut db, "host", "boot", "router", "parent", receipt).unwrap();
    }
    assert_eq!(
        ledger::dispatch_receipt(&db, eid).unwrap().0["execution_status"],
        "completed"
    );
    assert_eq!(db.pending_count().unwrap(), 1);
    let next = CallContext {
        turn_id: "result-turn".into(),
        tool_call_id: "result-call".into(),
        ..caller
    };
    let claimed = db.tool(&next, "inbox", json!({"action":"claim"})).unwrap();
    let item = &claimed["items"][0];
    assert_eq!(item["payload"]["execution_id"], eid);
    assert_eq!(item["payload"]["report_id"], report["report_id"]);
    db.tool(&next, "reply", json!({"event_id":item["event_id"],"kind":"answer","text":"Verified result","report_id":report["report_id"],"finish_input":true})).unwrap();
    ledger::merge(&mut db, "host", "boot", "router", "parent", &terminal).unwrap();
    assert_eq!(db.pending_count().unwrap(), 0);
    let triggers: i64 = db
        .conn
        .query_row(
            "SELECT count(*) FROM events WHERE kind='trigger_result' AND execution_id=?",
            [eid],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(triggers, 1);
    assert_eq!(
        db.ipc("chat_page", json!({})).unwrap()["rows"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn direct_dispatch_denial_releases_only_exact_workspace_and_does_not_resend() {
    let mut db = Store::open(Path::new(":memory:")).unwrap();
    let caller = CallContext {
        role: Role::Router,
        host_id: "host".into(),
        host_incarnation: "boot".into(),
        agent_id: "router".into(),
        session_id: "parent".into(),
        turn_id: "turn".into(),
        tool_call_id: "dispatch-call".into(),
        task_message_id: None,
        scope: "owner".into(),
    };
    db.ipc(
        "chat_send",
        json!({"message_id":"source","operation_id":"receive-source","text":"Inspect file"}),
    )
    .unwrap();
    db.tool(&caller, "inbox", json!({"action":"claim"}))
        .unwrap();
    let args = json!({"action":"dispatch","event_id":"source","executor_kind":"helper","configured_profile_id":"helper","brief":"Inspect file"});
    let intent = db.tool(&caller, "assign", args.clone()).unwrap();
    let eid = intent["execution_id"].as_str().unwrap();
    let policy = json!({"approval":"ask","tools":["read","superagent_report"],"workspace":"/work","write_root":"/work"});
    assert!(
        ledger::bind_expected(
            &mut db,
            &caller,
            eid,
            "helper",
            None,
            Some("/work"),
            &policy
        )
        .unwrap()
        .is_some()
    );
    assert!(ledger::check_write_slot(&db.conn, "other", "/work").is_err());
    db.dispatch_outcome(eid, "rejected", "Authoritative Host rejection")
        .unwrap();
    assert!(ledger::check_write_slot(&db.conn, "other", "/work").is_ok());
    assert!(
        ledger::bind_expected(
            &mut db,
            &caller,
            eid,
            "helper",
            None,
            Some("/work"),
            &policy
        )
        .unwrap()
        .is_none()
    );
    assert_eq!(
        ledger::dispatch_receipt(&db, eid).unwrap().0["dispatch_status"],
        "rejected"
    );
    assert_eq!(
        db.tool(&caller, "assign", args).unwrap()["execution_id"],
        eid
    );
}

#[test]
fn direct_dispatch_old_claim_cannot_reserve_native_effect() {
    let mut db = Store::open(Path::new(":memory:")).unwrap();
    let caller = CallContext {
        role: Role::Router,
        host_id: "host".into(),
        host_incarnation: "boot".into(),
        agent_id: "router".into(),
        session_id: "parent".into(),
        turn_id: "turn".into(),
        tool_call_id: "dispatch-call".into(),
        task_message_id: None,
        scope: "owner".into(),
    };
    db.ipc(
        "chat_send",
        json!({"message_id":"source","operation_id":"receive-source","text":"Inspect file"}),
    )
    .unwrap();
    db.tool(&caller, "inbox", json!({"action":"claim"}))
        .unwrap();
    let intent = db.tool(&caller,"assign",json!({"action":"dispatch","event_id":"source","executor_kind":"helper","configured_profile_id":"helper","brief":"Inspect file"})).unwrap();
    let eid = intent["execution_id"].as_str().unwrap();
    db.release_turn("boot", "parent", "turn").unwrap();
    let policy = json!({"approval":"ask","tools":["read","superagent_report"],"workspace":"/work","write_root":"/work"});
    assert!(
        ledger::bind_expected(
            &mut db,
            &caller,
            eid,
            "helper",
            None,
            Some("/work"),
            &policy
        )
        .is_err()
    );
    ledger::reject_unreserved(&db, &caller, eid, "claim expired").unwrap();
    assert!(!ledger::dispatch_receipt(&db, eid).unwrap().1);
    assert_eq!(
        ledger::dispatch_receipt(&db, eid).unwrap().0["dispatch_status"],
        "rejected"
    );
}

#[test]
fn abandoned_preparation_releases_only_proven_unsent_old_host_effect() {
    let mut db = Store::open(Path::new(":memory:")).unwrap();
    let caller = CallContext {
        role: Role::Router,
        host_id: "host".into(),
        host_incarnation: "old".into(),
        agent_id: "router".into(),
        session_id: "parent".into(),
        turn_id: "turn".into(),
        tool_call_id: "dispatch-call".into(),
        task_message_id: None,
        scope: "owner".into(),
    };
    let mut ids = Vec::new();
    for source in ["abandoned", "reserved"] {
        db.ipc("chat_send", json!({"message_id":source,"operation_id":format!("receive-{source}"),"text":"Inspect the records"})).unwrap();
        db.tool(&caller, "inbox", json!({"action":"claim"}))
            .unwrap();
        let intent = db.tool(&caller,"assign",json!({"action":"dispatch","event_id":source,"executor_kind":"helper","configured_profile_id":"helper","brief":"Inspect the relevant record only"})).unwrap();
        ids.push(intent["execution_id"].as_str().unwrap().to_owned());
        if source == "reserved" {
            let policy = json!({"approval":"ask","tools":["read","superagent_report"],"workspace":"/work","write_root":"/work"});
            ledger::bind_expected(
                &mut db,
                &caller,
                &ids[1],
                "helper",
                None,
                Some("/work"),
                &policy,
            )
            .unwrap()
            .unwrap();
        }
        db.tool(
            &caller,
            "inbox",
            json!({"action":"finish","event_id":source}),
        )
        .unwrap();
    }
    assert_eq!(
        ledger::reject_abandoned_intents(&db, "host", "old").unwrap(),
        0
    );
    assert_eq!(
        ledger::reject_abandoned_intents(&db, "other", "new").unwrap(),
        0
    );
    assert_eq!(
        ledger::reject_abandoned_intents(&db, "host", "new").unwrap(),
        1
    );
    assert_eq!(
        ledger::dispatch_receipt(&db, &ids[0]).unwrap().0["dispatch_status"],
        "rejected"
    );
    let (reserved, state) = ledger::dispatch_receipt(&db, &ids[1]).unwrap();
    assert!(state);
    assert_eq!(reserved["dispatch_status"], "prepared");
    assert_eq!(
        ledger::reject_abandoned_intents(&db, "host", "new").unwrap(),
        0
    );
}

#[test]
fn native_member_profiles_require_distinct_explicit_grants() {
    let mut config = json!({"ext_protocol_version":4,"grants":["tools","automation","hooks.before_toolcall"],"host_capabilities":["automation"],"extension_id":"superagent","instance_id":42,
        "settings":{"router_agent":"r","router_session":"s","worker_agents":["w"],"helper_agents":["h"],"worker_member_agents":["member"]}});
    let parsed = Config::parse(&config).unwrap();
    assert!(!parsed.agents.contains_key("member"));
    assert_eq!(parsed.hook_id("member").unwrap(), "sa-member-member");
    assert_eq!(parsed.declarations()["hooks"].as_array().unwrap().len(), 4);
    let mut ready = json!({"host_id":"host","host_incarnation":"inc","automation":{"id":"superagent","agents":["r","w","h"],"permissions":{"allow_message_events":true,"allow_delegate":true,"allow_root_delegate":true}}});
    assert!(parsed.check_ready(&ready).is_err());
    ready["automation"]["agents"]
        .as_array_mut()
        .unwrap()
        .push(json!("member"));
    assert!(parsed.check_ready(&ready).is_ok());
    config["settings"]["worker_member_agents"] = json!(["w"]);
    assert!(Config::parse(&config).is_err());
    config["settings"]["worker_member_agents"] = json!(["member", "member"]);
    assert!(Config::parse(&config).is_err());
    config["settings"]
        .as_object_mut()
        .unwrap()
        .remove("worker_member_agents");
    assert!(Config::parse(&config).unwrap().worker_members.is_empty());
}

#[test]
fn automation_root_requires_exact_extension_operation_message_and_target() {
    let mut db = Store::open(Path::new(":memory:")).unwrap();
    let caller = CallContext {
        role: Role::Router,
        host_id: "host".into(),
        host_incarnation: "boot".into(),
        agent_id: "router".into(),
        session_id: "parent".into(),
        turn_id: "turn".into(),
        tool_call_id: "dispatch-call".into(),
        task_message_id: None,
        scope: "owner".into(),
    };
    db.ipc(
        "chat_send",
        json!({"message_id":"source","operation_id":"send","text":"work"}),
    )
    .unwrap();
    db.tool(&caller, "inbox", json!({"action":"claim"}))
        .unwrap();
    let task = db
        .tool(
            &caller,
            "task",
            json!({"action":"create","event_id":"source","title":"work","goal":"work"}),
        )
        .unwrap()["task_id"]
        .clone();
    let out=db.tool(&caller,"assign",json!({"action":"dispatch","event_id":"source","task_id":task,"expected_revision":1,"configured_profile_id":"worker","executor_kind":"worker","brief":"work"})).unwrap();
    let eid = out["execution_id"].as_str().unwrap();
    let policy = json!({"tools":["read","superagent_report"],"approval":"auto","member_agents":[]});
    ledger::bind_dispatch(
        &mut db,
        Some(&caller),
        eid,
        "worker",
        Some("worker-session"),
        None,
        &policy,
        Some(("operation", "message")),
    )
    .unwrap()
    .unwrap();
    ledger::dispatch_uncertain(&db, eid, "lost receipt").unwrap();
    let actual = json!({"host_id":"host","host_incarnation":"boot","operation_id":"operation","task_message_id":"message","automation_id":"superagent","target":{"agent_id":"worker","session_id":"worker-session"},"revision":1,"execution":{"status":"running","turn_id":"work-turn"},"delivery":{"status":"not_applicable"}});
    for (key, value) in [
        ("automation_id", json!("other-extension")),
        ("operation_id", json!("other-op")),
        ("task_message_id", json!("other-message")),
        (
            "target",
            json!({"agent_id":"worker","session_id":"other-session"}),
        ),
        ("caller", json!({"agent_id":"router","session_id":"parent"})),
    ] {
        let mut foreign = actual.clone();
        foreign[key] = value;
        ledger::merge_root(&mut db, "host", "boot", "superagent", &foreign).unwrap();
        assert_eq!(
            ledger::dispatch_receipt(&db, eid).unwrap().0["dispatch_status"],
            "unknown"
        );
    }
    ledger::merge_root(&mut db, "host", "boot", "superagent", &actual).unwrap();
    let (receipt, reserved) = ledger::dispatch_receipt(&db, eid).unwrap();
    assert!(reserved);
    assert_eq!(receipt["dispatch_status"], "accepted");
    assert_eq!(receipt["task_message_id"], "message");
    assert_eq!(receipt["execution_turn_id"], "work-turn");
    assert!(
        ledger::bind_dispatch(
            &mut db,
            Some(&caller),
            eid,
            "worker",
            Some("worker-session"),
            None,
            &policy,
            Some(("new-op", "new-message"))
        )
        .unwrap()
        .is_none()
    );
}
