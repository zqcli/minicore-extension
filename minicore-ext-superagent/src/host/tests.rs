use super::*;
#[test]
fn defaulting_a_model_supplied_role_is_forbidden() {
    let v = json!({"ext_protocol_version":4,"grants":["tools","automation","hooks.before_toolcall"],"host_capabilities":["automation"],"extension_id":"superagent","instance_id":42,"settings":{"router_agent":"router","router_session":"s","worker_agents":["w"],"helper_agents":["h"]}});
    let cfg = Config::parse(&v).unwrap();
    assert!(cfg.check_ready(&json!({"host_id":"host","host_incarnation":"inc","automation":{"id":"superagent","agents":["router","w"]}})).is_err());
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
    c.execute_batch("CREATE TABLE assignments(id TEXT,state TEXT); INSERT INTO assignments VALUES('A','active'); CREATE TABLE executions(id TEXT,native_call_id TEXT,dispatch_status TEXT,execution_status TEXT,contract TEXT,assignment_id TEXT)").unwrap();
    let json = json!({"native_policy":{"write_root":"/worktree/a"}}).to_string();
    c.execute(
        "INSERT INTO executions VALUES ('X',NULL,'prepared','unknown',?,'A')",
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
