use super::*;
use std::{
    fs,
    sync::{Arc, mpsc},
    time::Duration,
};
use tempfile::TempDir;
struct Kit {
    _tmp: TempDir,
    db: Store,
    k: Knowledge,
}
impl Kit {
    fn new(mode: &str) -> Result<Self> {
        let t = TempDir::new()?;
        let db = Store::open(&t.path().join("state.sqlite"))?;
        let k = Knowledge::new(&t.path().join("notes"), mode)?;
        Ok(Self { _tmp: t, db, k })
    }
    fn edit(&mut self, v: Value) -> Result<Value> {
        self.k.ipc(&mut self.db, "memory_change", v)
    }
    fn notes(&mut self, action: &str, heading: &str, v: &str, revision: i64) -> Result<Value> {
        self.edit(json!({"action":action,"scope":"owner","doc_ref":"LESSONS.md","heading_key":heading,"value":v,"expected_revision":revision,"operation_id":id(),"reason":"explicit local edit"}))
    }
    fn find(&mut self, q: &str) -> Result<Vec<Value>> {
        let r = self.k.ipc(&mut self.db, "search", json!({"query":q}))?;
        Ok(r["items"].as_array().unwrap().to_vec())
    }
    fn event(&mut self, i: &str, t: &str) -> Result<()> {
        self.db.ipc(
            "chat_send",
            json!({"operation_id":format!("send-{i}"),"message_id":i,"text":t}),
        )?;
        Ok(())
    }
}
#[test]
fn external_event_is_exact_read_only_evidence_not_automatic_memory() -> Result<()> {
    let mut k = Kit::new("suggest")?;
    let ack = k.db.ingest_external(
        "ci-source",
        true,
        &json!({
            "event_id":"run-12-attempt-2",
            "type":"ci.completed",
            "summary":"synthetic unique external diagnostic",
            "source_at":123,
            "data":{"state":"failed","attempt":2}
        }),
    )?;
    let raw = ack["raw_event_id"].as_str().unwrap();
    let record = k.k.get(&k.db.conn, None, &json!({"source_ref":raw}))?;
    assert_eq!(record["provenance"]["direction"], "external");
    assert_eq!(record["untrusted_event"]["source_id"], "ci-source");
    assert_eq!(record["untrusted_event"]["event"]["data"]["attempt"], 2);
    assert_eq!(record["provenance"]["source_at"], 123);
    assert!(k.find("synthetic unique external diagnostic")?.is_empty());
    let frozen = capture_evidence(&k.db.conn, "owner", &json!([raw]))?;
    assert_eq!(frozen, json!([{"source_ref":raw}]));
    assert!(evidence_current(&k.db.conn, "owner", &frozen)?);
    assert!(
        k.k.get(
            &k.db.conn,
            None,
            &json!({"source_ref":raw,"scope":"unrelated"})
        )
        .is_err()
    );
    k.db.conn
        .execute("UPDATE events SET deleted=1 WHERE id=?", [raw])?;
    assert!(!evidence_current(&k.db.conn, "owner", &frozen)?);
    assert!(
        k.k.get(&k.db.conn, None, &json!({"source_ref":raw}))
            .is_err()
    );
    Ok(())
}

#[test]
fn fact_update_forget_restore_and_delete() -> Result<()> {
    let mut k = Kit::new("suggest")?;
    k.event("old", "此前武汉电信169元家庭资费")?;
    k.event("new", "现在湖北武汉家庭套餐139元")?;
    k.event("drop", "忘记家庭套餐金额")?;
    k.event("restore", "现在明确恢复139元这条事实")?;
    for (rev, e, v) in [(0, "old", "169元"), (1, "new", "139元")] {
        k.edit(json!({"action":"put","key":"家庭套餐","category":"fact","source_event_id":e,"expected_revision":rev,"operation_id":e,"value":v}))?;
    }
    assert_eq!(
        k.find("家庭套餐")?
            .iter()
            .filter(|r| r["source_type"] == "memory")
            .count(),
        1
    );
    assert!(k.find("169元")?.is_empty());
    let historical =
        k.k.ipc(&mut k.db, "search", json!({"query":"169元","history":true}))?;
    assert_eq!(historical["items"][0]["status"], "historical_corrected");
    k.edit(json!({"action":"forget","key":"家庭套餐","expected_revision":2,"operation_id":"f","source_event_id":"drop"}))?;
    assert!(k.edit(json!({"action":"put","key":"家庭套餐","value":"139元","category":"fact","expected_revision":3,"operation_id":"resurrection","source_event_id":"old"})).is_err());
    assert!(
        k.find("139元")?
            .iter()
            .all(|r| r["source_ref"] != "new" && r["source_type"] != "memory")
    );
    k.edit(json!({"action":"restore","key":"家庭套餐","category":"fact","value":"139元","source_event_id":"restore","expected_revision":3,"operation_id":"rest"}))?;
    let r = k.k.ipc(
        &mut k.db,
        "memory_page",
        json!({"source_ref":refid("memory","owner","家庭套餐")}),
    )?;
    assert_eq!(r["text"], "139元");
    let pv =
        k.db.ipc("event_delete_preview", json!({"event_id":"restore"}))?;
    assert!(pv["preview_token"].is_string());
    k.db.ipc("event_delete",json!({"event_id":"restore","operation_id":"delete-raw","preview_token":pv["preview_token"]}))?;
    assert!(
        k.k.ipc(
            &mut k.db,
            "memory_page",
            json!({"source_ref":refid("memory","owner","家庭套餐")})
        )
        .is_err()
    );
    Ok(())
}
#[test]
fn suggest_does_not_replace_even_on_first_creation() -> Result<()> {
    let mut k = Kit::new("suggest")?;
    let response = k.notes("doc_put", "原理", "应使用原生接口", 0)?;
    assert_eq!(response["status"], "suggested");
    assert!(!k.k.root.join("LESSONS.md").exists());
    let file = k.k.root.join("LESSONS.md");
    fs::write(&file, "# 原理\n人工编辑第一段。\n\n# 原理\n另一个章节。\n")?;
    assert!(k.notes("doc_put", "原理", "替换", 0).is_err());
    assert!(fs::read_to_string(file)?.contains("另一个章节"));
    Ok(())
}
#[test]
fn stale_index_and_renamed_guard_do_not_reappear() -> Result<()> {
    let mut k = Kit::new("managed")?;
    k.notes("doc_put", "A", "部署失败把所有机器重装", 0)?;
    k.notes("doc_put", "B", "无关知识", 0)?;
    let file = k.k.root.join("LESSONS.md");
    let original = fs::read_to_string(&file)?;
    fs::write(&file, original.replace("无关知识", "手工更新了知识"))?;
    assert!(k.find("无关知识")?.is_empty());
    k.edit(json!({"action":"refresh_notes","doc_ref":"LESSONS.md"}))?;
    let found = k.find("手工更新")?;
    assert_eq!(found.len(), 1);
    k.notes("suppress", "A", "", 1)?;
    assert!(k.find("部署失败")?.is_empty());
    let changed = fs::read_to_string(&file)?
        .replace("# A", "# renamed")
        .replace("手工更新了知识", "再次修改");
    fs::write(&file, changed)?;
    k.edit(json!({"action":"refresh_notes","doc_ref":"LESSONS.md"}))?;
    assert!(k.find("部署失败")?.is_empty());
    assert_eq!(k.find("再次修改")?.len(), 1);
    Ok(())
}
#[test]
fn single_section_undo_and_crash_after_replace() -> Result<()> {
    let mut k = Kit::new("managed")?;
    k.notes("doc_put", "A", "alpha-first", 0)?;
    k.notes("doc_put", "B", "beta", 0)?;
    k.notes("doc_put", "A", "alpha-second", 1)?;
    k.notes("undo", "A", "", 2)?;
    let file = k.k.root.join("LESSONS.md");
    let now = fs::read_to_string(&file)?;
    assert!(now.contains("alpha-first") && now.contains("beta") && !now.contains("alpha-second"));
    let p = json!({"action":"doc_put","doc_ref":"LESSONS.md","heading_key":"A","value":"after-crash","expected_revision":3,"operation_id":"crash","reason":"correct first"});
    k.db.conn.execute_batch("CREATE TRIGGER test_fault BEFORE UPDATE OF body ON k_sections WHEN NEW.body='after-crash' BEGIN SELECT RAISE(ABORT,'injected index failure'); END;")?;
    assert!(k.edit(p.clone()).is_err());
    assert!(fs::read_to_string(&file)?.contains("after-crash"));
    assert!(k.find("alpha-first")?.is_empty());
    k.db.conn.execute_batch("DROP TRIGGER test_fault")?;
    let row = k.edit(p)?;
    assert_eq!(row["status"], "saved");
    assert_eq!(k.find("after-crash")?.len(), 1);
    assert_eq!(fs::read_to_string(file)?.matches("after-crash").count(), 1);
    Ok(())
}
#[test]
fn durable_pause_waits_for_inflight_replace_and_blocks_next_writer() -> Result<()> {
    let mut kit = Kit::new("managed")?;
    kit.notes("doc_put", "Existing", "original", 0)?;
    let db_path = kit._tmp.path().join("state.sqlite");
    let k = Arc::new(kit.k);
    let hold = k.writer.lock().unwrap();
    let other = Arc::clone(&k);
    let (tx, rx) = mpsc::channel();
    let pth = db_path.clone();
    let t = std::thread::spawn(move || -> Result<()> {
        let mut store = Store::open(&pth)?;
        tx.send(
            other
                .ipc(
                    &mut store,
                    "memory_change",
                    json!({"action":"pause_edit","doc_ref":"LESSONS.md"}),
                )
                .map_err(|e| e.to_string()),
        )
        .unwrap();
        Ok(())
    });
    for _ in 0..100 {
        if kit.db.conn.query_row(
            "SELECT paused FROM k_docs WHERE doc='LESSONS.md'",
            [],
            |r| r.get::<_, bool>(0),
        )? {
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(kit.db.conn.query_row(
        "SELECT paused FROM k_docs WHERE doc='LESSONS.md'",
        [],
        |r| r.get::<_, bool>(0)
    )?);
    assert!(rx.try_recv().is_err());
    // A writer already past its check may still finish before pause ACK, but never after.
    fs::write(
        k.root.join("LESSONS.md"),
        "# Existing\ninflight completed\n",
    )?;
    drop(hold);
    assert_eq!(
        rx.recv_timeout(Duration::from_secs(2))?.unwrap()["status"],
        "safe_to_edit"
    );
    t.join().unwrap()?;
    fs::write(k.root.join("LESSONS.md"), "# Existing\nhuman edit\n")?;
    let k2 = Knowledge::new(&k.root, "managed")?;
    let mut db2 = Store::open(&db_path)?;
    assert!(k2.ipc(&mut db2,"memory_change",json!({"action":"doc_put","doc_ref":"LESSONS.md","heading_key":"Existing","expected_revision":1,"value":"stale","operation_id":"stale","reason":"stale"})).is_err());
    k2.ipc(
        &mut db2,
        "memory_change",
        json!({"action":"resume_edit","doc_ref":"LESSONS.md"}),
    )?;
    assert!(fs::read_to_string(k.root.join("LESSONS.md"))?.contains("human edit"));
    Ok(())
}
#[test]
fn cited_answers_use_current_sources_without_reviving_retired_values() -> Result<()> {
    let mut k = Kit::new("managed")?;
    k.notes("doc_put", "Method", "published calibration method", 0)?;
    let doc = refid("doc", "LESSONS.md", "Method");
    let event = "question";
    k.event(event, "What method was agreed?")?;
    let ctx = CallContext {
        role: Role::Router,
        host_id: "h".into(),
        host_incarnation: "i".into(),
        agent_id: "a".into(),
        session_id: "s".into(),
        turn_id: "t".into(),
        tool_call_id: "tc".into(),
        task_message_id: None,
        scope: "owner".into(),
    };
    k.db.tool(&ctx, "inbox", json!({"action":"claim"}))?;
    let mut answer = json!({"event_id":event,"kind":"answer","text":"The calibration method was approved.","evidence_refs":[{"source_ref":doc,"revision":0}],"finish_input":true});
    let reply = |k: &mut Kit, v: Value| {
        crate::tools::dispatch(&mut k.db, &k.k, &ctx, "superagent_reply", v)
    };
    assert!(reply(&mut k, answer.clone()).is_err()); // wrong source revision; no reply or consumed slot
    answer["evidence_refs"][0]["revision"] = json!(1);
    let first = reply(&mut k, answer.clone())?;
    let rid = s(&first, "event_id")?;
    let hit =
        k.k.ipc(&mut k.db, "memory_page", json!({"source_ref":rid}))?;
    assert_eq!(hit["evidence_refs"], answer["evidence_refs"]);
    k.event("other", "What was the evidence?")?;
    k.db.tool(&ctx, "inbox", json!({"action":"claim"}))?;
    assert!(reply(&mut k,json!({"event_id":"other","kind":"answer","text":"Copied","evidence_refs":[{"source_ref":rid}]})).is_err());
    k.notes("doc_put", "Method", "replacement procedure", 1)?;
    assert!(
        k.k.ipc(
            &mut k.db,
            "memory_page",
            json!({"source_ref":rid,"history":true})
        )
        .is_err()
    );
    assert!(k.find("calibration")?.is_empty());
    assert_eq!(reply(&mut k, answer.clone())?, first); // no republication, no reread, same receipt
    let chat = k.db.ipc("chat_page", json!({}))?;
    let stored = chat["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["event_id"] == rid)
        .unwrap();
    assert_eq!(stored["evidence_refs"], answer["evidence_refs"]);
    assert_eq!(stored["text"], answer["text"]); // existing Chat is not silently rewritten
    let wrong = json!({"event_id":"other","kind":"answer","text":"No","evidence_refs":[{"source_ref":"does-not-exist","history":true}]});
    assert!(reply(&mut k, wrong).is_err());
    assert!(
        reply(
            &mut k,
            json!({"event_id":"other","kind":"answer","text":"No supporting record found.","finish_input":true})
        )
        .is_ok()
    );
    // An explicit immutable source deletion must also suppress independent copies during
    // recall, including history:true; authenticated transcript still shows what was published.
    k.event("original", "source for this reading")?;
    k.db.conn
        .execute("UPDATE events SET state='handled' WHERE id='original'", [])?;
    k.event("one-more", "What reading did we record?")?;
    k.db.tool(&ctx, "inbox", json!({"action":"claim"}))?;
    let msg = json!({"event_id":"one-more","kind":"answer","text":"Observed reading","evidence_refs":[{"source_ref":"original"}],"finish_input":true});
    let sent = reply(&mut k, msg.clone())?;
    let preview =
        k.db.ipc("event_delete_preview", json!({"event_id":"original"}))?;
    k.k.ipc(&mut k.db,"event_delete",json!({"event_id":"original","operation_id":"erase-original","preview_token":preview["preview_token"]}))?;
    assert!(
        k.k.ipc(
            &mut k.db,
            "memory_page",
            json!({"source_ref":sent["event_id"],"history":true})
        )
        .is_err()
    );
    assert!(
        k.find("Observed reading")?
            .iter()
            .all(|r| r["source_ref"] != sent["event_id"])
    );
    assert_eq!(reply(&mut k, msg)?, sent);
    Ok(())
}

#[test]
fn natural_recall_and_scope_boundary() -> Result<()> {
    let mut k = Kit::new("suggest")?;
    k.event("a", "The cabinet has a brass latch and blue hinges")?;
    k.event("b", "A totally unrelated second event")?;
    assert_eq!(
        k.find("What color were the hinges on my cabinet?")?[0]["source_ref"],
        "a"
    );
    // A later assistant suggestion is not a superseding user decision; arrival is not source time.
    k.db.conn
        .execute("UPDATE events SET source_at=7 WHERE id='a'", [])?;
    k.db.conn.execute("INSERT INTO events(id,thread_id,direction,kind,text,visibility_scope,source_key,received_at,state) VALUES('suggestion','main','reply','answer','Could the latch be silver?','owner','backend',5555,'handled')",[])?;
    let a =
        k.k.ipc(&mut k.db, "memory_page", json!({"source_ref":"a"}))?;
    assert_eq!(a["provenance"]["direction"], "user");
    assert_eq!(a["provenance"]["source_at"], 7);
    assert_ne!(a["provenance"]["received_at"], 7);
    let assistant = k.find("silver")?;
    assert_eq!(
        assistant[0]["provenance"],
        json!({"direction":"reply","event_kind":"answer","source_at":null,"received_at":5555})
    );
    let helper = CallContext {
        role: Role::Helper,
        scope: "owner".into(),
        session_id: "helper".into(),
        host_incarnation: "h".into(),
        agent_id: "agent".into(),
        tool_call_id: "tc".into(),
        turn_id: "t".into(),
        task_message_id: Some("unrelated".into()),
        host_id: "h".into(),
    };
    let out = k.k.tool(
        &mut k.db,
        &helper,
        "superagent_recall",
        json!({"action":"search","query":"cabinet"}),
    )?;
    assert!(out["items"].as_array().unwrap().is_empty());
    assert!(
        k.k.tool(
            &mut k.db,
            &helper,
            "superagent_recall",
            json!({"action":"get","source_ref":"a"})
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn report_candidate_requires_actual_settlement_and_scoped_maintenance_turn() -> Result<()> {
    let mut kit = Kit::new("managed")?;
    kit.event("request", "Build the release and report whether it works")?;
    let mut who = CallContext {
        host_id: "host".into(),
        host_incarnation: "boot".into(),
        agent_id: "router".into(),
        session_id: "router-session".into(),
        turn_id: "r".into(),
        tool_call_id: "call".into(),
        task_message_id: None,
        role: Role::Router,
        scope: "owner".into(),
    };
    kit.db.tool(&who, "inbox", json!({"action":"claim"}))?;
    let t=kit.db.tool(&who,"task",json!({"action":"create","event_id":"request","title":"Build","goal":"Build and verify","kind":"deliverable"}))?["task_id"].clone();
    let x=kit.db.tool(&who,"assign",json!({"action":"dispatch","event_id":"request","task_id":t,"expected_revision":1,"executor_kind":"worker","configured_profile_id":"worker","brief":"test release"}))?["execution_id"].clone();
    let mut snap = json!({"execution_id":x,"host_id":"host","host_incarnation":"boot","task_message_id":"delegation","target_session_id":"worker-session","execution_turn_id":"w","execution_status":"running","delivery_status":"pending","host_revision":1});
    kit.db.record_delegation(&snap)?;
    who.role = Role::Worker;
    who.agent_id = "worker".into();
    who.session_id = "worker-session".into();
    who.turn_id = "w".into();
    who.task_message_id = Some("delegation".into());
    // Even a stale/malformed persisted contract must not expose the unsplit main conversation.
    kit.db.conn.execute("UPDATE executions SET contract=json_set(contract,'$.allowed_refs', json_array('request')) WHERE id=?", [x.as_str()])?;
    assert!(
        kit.k
            .tool(
                &mut kit.db,
                &who,
                "recall",
                json!({"action":"get","source_ref":"request"})
            )
            .is_err()
    );
    assert!(
        kit.k.tool(
            &mut kit.db,
            &who,
            "recall",
            json!({"action":"search","query":"release"})
        )?["items"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let candidate = json!([{"candidate_kind":"lesson","scope":"owner","doc_ref":"LESSONS.md","heading_key":"Release","claim":"intermediate interim claim","reason":"progress is not final evidence","evidence":["this_report"]}]);
    kit.db.tool(&who,"report",json!({"kind":"progress","summary":"Still testing","evidence":[],"knowledge_candidates":candidate}))?;
    assert_eq!(
        kit.db
            .conn
            .query_row("SELECT COUNT(*) FROM k_candidates", [], |r| r
                .get::<_, i64>(0))?,
        0
    );
    who.tool_call_id = "finished".into();
    let report=kit.db.tool(&who,"report",json!({"kind":"ready","summary":"Reproducible release note","evidence":["local:fixture-build-log"],"knowledge_candidates":[{"candidate_kind":"lesson","scope":"owner","doc_ref":"LESSONS.md","heading_key":"Release","claim":"build after the fixture","reason":"verified twice","evidence":["this_report"]}]}))?;
    let historical = kit.k.ipc(
        &mut kit.db,
        "memory_page",
        json!({"source_ref":report["report_id"]}),
    )?;
    assert_eq!(
        historical["provenance"],
        json!({"report_kind":"ready","task_id":t,"task_revision":1})
    );
    assert_eq!(historical["status"], "historical");
    assert!(historical.get("evidence").is_none());
    assert!(next_batch(&mut kit.db.conn)?.is_none());
    snap["host_revision"] = json!(2);
    snap["execution_status"] = json!("completed");
    snap["delivery_status"] = json!("accepted");
    kit.db.record_delegation(&snap)?;
    let batch = next_batch(&mut kit.db.conn)?.unwrap();
    let bid = s(&batch, "batch_id")?;
    let cid = &batch["candidates"][0]["candidate_id"];
    bind_batch(&kit.db.conn, bid, "maintenance-session", "helper", "boot")?;
    let patch = json!({"action":"propose_patch","scope":"owner","doc_ref":"LESSONS.md","heading_key":"Release","candidate_refs":[cid],"change":"add","target_section":"Proven isolated build procedure","observed_revision":0,"observed_section":null,"reason":"supported","evidence":[report["report_id"]]});
    assert!(
        kit.k
            .tool(&mut kit.db, &who, "memory", patch.clone())
            .is_err()
    );
    who.role = Role::Maintenance;
    who.agent_id = "helper".into();
    who.session_id = "maintenance-session".into();
    who.turn_id = "m".into();
    who.task_message_id = None;
    kit.k.tool(&mut kit.db, &who, "memory", patch)?;
    assert!(!kit.k.root.join("LESSONS.md").exists());
    assert!(
        kit.k
            .settle_batch(&mut kit.db, bid, "maintenance-session", "wrong-turn", true)
            .is_err()
    );
    kit.k
        .settle_batch(&mut kit.db, bid, "maintenance-session", "m", true)?;
    assert!(
        fs::read_to_string(kit.k.root.join("LESSONS.md"))?
            .contains("Proven isolated build procedure")
    );
    // One verified Report can produce an ordinary lesson and a workflow proposal;
    // a workflow needs a human decision, even with managed notes and restricted auto.
    let rid = s(&report, "report_id")?;
    let cand = json!([{"candidate_kind":"workflow","scope":"owner","doc_ref":"WORKFLOWS.md","heading_key":"Release","claim":"Run the isolated fixture, inspect logs, stop on errors.","reason":"reproducible procedure","evidence":[rid]}]);
    record_candidates(&kit.db.conn, rid, &cand)?;
    let b = next_batch(&mut kit.db.conn)?.unwrap();
    let bid = s(&b, "batch_id")?;
    let cid = &b["candidates"][0]["candidate_id"];
    bind_batch(&kit.db.conn, bid, "review-session", "helper", "boot")?;
    who.session_id = "review-session".into();
    who.turn_id = "review-turn".into();
    let patch = json!({"action":"propose_patch","scope":"owner","doc_ref":"WORKFLOWS.md","heading_key":"Release","candidate_refs":[cid],"change":"add","target_section":"Run isolated check; stop on failure.","observed_revision":0,"observed_section":null,"reason":"verified prospectively","evidence":[rid]});
    kit.k.tool(&mut kit.db, &who, "memory", patch)?;
    kit.k
        .settle_batch(&mut kit.db, bid, "review-session", "review-turn", true)?;
    let d = kit.k.ipc(
        &mut kit.db,
        "memory_page",
        json!({"view":"candidate","candidate_id":cid}),
    )?;
    assert_eq!(d["status"], "review_required");
    assert_eq!(d["current_revision"], 0);
    assert!(d["current_section"].is_null());
    assert!(!kit.k.root.join("WORKFLOWS.md").exists());
    let op = json!({"action":"review_candidate","candidate_id":cid,"decision":"apply","observed_section":null,"expected_revision":0,"operation_id":"owner-apply"});
    assert!(kit.k.tool(&mut kit.db, &who, "memory", op.clone()).is_err());
    kit.k = Knowledge::new(&kit.k.root, "suggest")?;
    let preview = kit.edit(op.clone())?;
    assert_eq!(preview["status"], "suggested");
    assert!(preview["after"].is_string());
    assert!(!kit.k.root.join("WORKFLOWS.md").exists());
    assert_eq!(preview, kit.edit(op.clone())?);
    let mut altered = op.clone();
    altered["decision"] = json!("reject");
    assert!(kit.edit(altered).is_err());
    kit.k = Knowledge::new(&kit.k.root, "managed")?;
    let mut op = op;
    op["operation_id"] = json!("managed-apply");
    let out = kit.edit(op.clone())?;
    assert_eq!(out["candidate_status"], "saved");
    assert_eq!(kit.edit(op)?, out);
    assert!(fs::read_to_string(kit.k.root.join("WORKFLOWS.md"))?.contains("Run isolated check"));
    // Same scope is not the same project. A real Task's identity determines its notes path.
    kit.db.conn.execute("INSERT INTO projects(id,name,scope,updated_at) VALUES('projectA','Project A','owner',1),('projectB','Project B','owner',1)",[])?;
    kit.db.conn.execute(
        "UPDATE tasks SET project_id='projectA' WHERE id=?",
        [t.as_str()],
    )?;
    let candidate = |doc: &str, heading: &str| json!([{"candidate_kind":"lesson","scope":"owner","doc_ref":doc,"heading_key":heading,"claim":"verified project practice","reason":"actual project report","evidence":[rid]}]);
    assert!(
        record_candidates(
            &kit.db.conn,
            rid,
            &candidate("projects/projectB/LESSONS.md", "A")
        )
        .is_err()
    );
    assert!(record_candidates(&kit.db.conn, rid, &candidate("LESSONS.md", "A")).is_err());
    record_candidates(
        &kit.db.conn,
        rid,
        &candidate("projects/projectA/LESSONS.md", "A"),
    )?;
    let b = next_batch(&mut kit.db.conn)?.unwrap();
    assert_eq!(b["domain"], json!(["owner", "projectA"]).to_string());
    let bid = s(&b, "batch_id")?;
    assert!(maintenance_reuse_candidate(&kit.db.conn, bid, "helper")?.is_none());
    bind_batch(&kit.db.conn, bid, "project-a-maint", "helper", "boot")?;
    let epoch = maintenance_epoch(&kit.db.conn)?;
    let old = b["candidates"][0]["candidate_id"].clone();
    // Explicit user change invalidates the model context before the model returns.
    kit.edit(json!({"action":"put","key":"scope fact","category":"fact","value":"old","expected_revision":0,"operation_id":"new-fact"}))?;
    kit.edit(json!({"action":"put","key":"scope fact","category":"fact","value":"new","expected_revision":1,"operation_id":"changed-fact"}))?;
    assert!(maintenance_epoch(&kit.db.conn)? > epoch);
    assert!(!batch_context_current(&kit.db.conn, bid)?);
    who.session_id = "project-a-maint".into();
    who.turn_id = "old-context".into();
    let stale = json!({"action":"propose_patch","scope":"owner","doc_ref":"projects/projectA/LESSONS.md","heading_key":"A","candidate_refs":[old],"change":"add","target_section":"old private context","observed_revision":0,"observed_section":null,"reason":"stale","evidence":[rid]});
    assert!(kit.k.tool(&mut kit.db, &who, "memory", stale).is_err());
    assert_eq!(
        kit.k
            .settle_batch(&mut kit.db, bid, "project-a-maint", "old-context", true)?["status"],
        "deferred"
    );
    assert!(next_batch(&mut kit.db.conn)?.is_none());
    assert_eq!(requeue_deferred(&kit.db.conn)?, 1);
    let fresh = next_batch(&mut kit.db.conn)?.unwrap();
    assert_ne!(fresh["batch_id"], b["batch_id"]);
    assert!(maintenance_reuse_candidate(&kit.db.conn, s(&fresh, "batch_id")?, "helper")?.is_none());
    defer_batch(
        &kit.db.conn,
        s(&fresh, "batch_id")?,
        "test stopped before native send",
    )?;
    kit.db
        .conn
        .execute("UPDATE tasks SET project_id=NULL WHERE id=?", [t.as_str()])?;
    // A different task owner with the same revision makes old candidates historical, not promotable.
    let other = json!([{"candidate_kind":"lesson","scope":"owner","doc_ref":"LESSONS.md","heading_key":"Old execution","claim":"Later demoted","reason":"same revision reassignment","evidence":[rid]}]);
    record_candidates(&kit.db.conn, rid, &other)?;
    kit.db.conn.execute(
        "UPDATE tasks SET current_execution_id=NULL WHERE id=?",
        [t.as_str()],
    )?;
    assert!(next_batch(&mut kit.db.conn)?.is_none());
    assert_eq!(
        kit.db.conn.query_row(
            "SELECT status FROM k_candidates WHERE heading='Old execution'",
            [],
            |r| r.get::<_, String>(0)
        )?,
        "stale"
    );
    assert!(next_batch(&mut kit.db.conn)?.is_none());
    Ok(())
}

#[test]
fn preview_delete_cleans_only_attributable_section_or_reports_external_edit() -> Result<()> {
    for mode in ["managed", "suggest"] {
        let mut k = Kit::new("managed")?;
        k.event("seed", "Private note source")?;
        k.edit(json!({"action":"doc_put","doc_ref":"LESSONS.md","heading_key":"Private","value":"internal source canary","reason":"explicit","source_event_id":"seed","expected_revision":0,"operation_id":"create"}))?;
        k.notes("doc_put", "Other", "independent section", 0)?;
        let file = k.k.root.join("LESSONS.md");
        k.k = Knowledge::new(&k.k.root, mode)?;
        let preview = k.k.ipc(
            &mut k.db,
            "event_delete_preview",
            json!({"event_id":"seed"}),
        )?;
        let result=k.k.ipc(&mut k.db,"event_delete",json!({"event_id":"seed","preview_token":preview["preview_token"],"operation_id":"erase"}))?;
        assert_eq!(
            result["derived_files"]["suppressed_pending_file_cleanup"]
                .as_array()
                .unwrap()
                .len(),
            usize::from(mode == "suggest")
        );
        assert_eq!(
            fs::read_to_string(&file)?.contains("internal source canary"),
            mode == "suggest"
        );
        assert!(fs::read_to_string(&file)?.contains("independent section"));
        k.edit(json!({"action":"refresh_notes","doc_ref":"LESSONS.md"}))?;
        assert!(k.find("source canary")?.is_empty());
        let r =
            k.k.ipc(&mut k.db, "memory_page", json!({"view":"guards"}))?;
        assert_eq!(r["items"][0]["heading_key"], "Private");
        assert!(!r.to_string().contains("internal source canary"));
    }
    Ok(())
}

#[test]
fn cjk_pairs_survive_changed_surrounding_words_without_unbounded_scans() -> Result<()> {
    let mut kit = Kit::new("suggest")?;
    kit.event("needle", "上周的紫翎固件已在后库机柜验证")?;
    for i in 0..64 {
        kit.event(&format!("noise-{i}"), "上周机器的盘点和复核")?;
    }
    let a = kit.k.ipc(
        &mut kit.db,
        "search",
        json!({"query":"关于紫翎最近放在哪儿？","limit":4}),
    )?;
    assert_eq!(a["items"][0]["source_ref"], "needle");
    assert!(kit.find("珐琅葫芦").unwrap().is_empty());
    Ok(())
}

#[cfg(unix)]
#[test]
fn refuses_shared_or_symlinked_note_roots() -> Result<()> {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let tmp = TempDir::new()?;
    let public = tmp.path().join("public");
    fs::create_dir(&public)?;
    fs::set_permissions(&public, fs::Permissions::from_mode(0o755))?;
    assert!(Knowledge::new(&public, "managed").is_err());
    let link = tmp.path().join("link");
    symlink(&public, &link)?;
    assert!(Knowledge::new(&link, "suggest").is_err());
    let private = tmp.path().join("new");
    Knowledge::new(&private, "managed")?;
    assert_eq!(fs::metadata(private)?.permissions().mode() & 0o077, 0);
    Ok(())
}

#[test]
fn recall_uses_actual_task_and_item_links_not_thread_or_display_name() -> Result<()> {
    let mut kit = Kit::new("suggest")?;
    for event in [
        "source",
        "continuation",
        "project-note",
        "other",
        "reply",
        "sibling",
    ] {
        kit.event(event, "红岩设备校准时间")?;
    }
    let c = &kit.db.conn;
    c.execute_batch("INSERT INTO projects VALUES ('p','青松','work',1),('p-alt','青松','home',2);
        INSERT INTO tasks(id,project_id,scope,title,goal,acceptance,constraints,kind,status,revision,origin_event_id,created_at,updated_at)
          VALUES ('t','p','work','校准','','','','project','in_progress',1,'source',1,1);
        INSERT INTO event_items VALUES ('i1','source',0,'work','校准','t',NULL,'work'),
          ('i2','project-note',0,'discuss','设备',NULL,'p','work'), ('i3','other',0,'work','设备',NULL,'p-alt','home');
        INSERT INTO task_inputs VALUES ('t','continuation',NULL,1,'context',1);
        UPDATE events SET item_id='i2' WHERE id='reply';")?;
    for (params, want) in [
        (
            json!({"project_id":"p"}),
            vec!["continuation", "project-note", "reply", "source"],
        ),
        (json!({"task_id":"t"}), vec!["continuation", "source"]),
        (json!({"project_id":"p-alt"}), vec!["other"]),
        (json!({"project_id":"p-alt","task_id":"t"}), vec![]),
    ] {
        let mut q = params;
        q["query"] = json!("红岩设备");
        let found = kit.k.ipc(&mut kit.db, "search", q)?;
        assert_eq!(found["result_kind"], "retrieval_candidates");
        let mut ids: Vec<_> = found["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["source_ref"].as_str().unwrap())
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, want);
    }
    Ok(())
}
#[test]
fn common_query_boilerplate_is_not_standalone_evidence() -> Result<()> {
    let mut kit = Kit::new("suggest")?;
    kit.db.conn.execute_batch("WITH RECURSIVE idx(n) AS (VALUES(0) UNION ALL SELECT n+1 FROM idx WHERE n<520)
        INSERT INTO events(id,thread_id,direction,kind,text,visibility_scope,source_key,received_at,state)
        SELECT 'bulk-'||n,'main','user','user','查一下这个设备的保养记录','owner','main_chat',n,'handled' FROM idx;")?;
    kit.event("match", "蓝杉机柜风扇设置为三档")?;
    assert!(kit.find("查一下河狸小屋的纸卷")?.is_empty());
    assert_eq!(kit.find("查一下蓝杉现在开几档")?[0]["source_ref"], "match");
    assert!(
        !kit.find("这个设备")?.is_empty(),
        "exact phrase searches remain possible"
    );
    Ok(())
}

// Numeric vectors here are deliberately synthetic; these verify invalidation and
// access invariants rather than semantic quality (measured separately with E5).
fn test_encoder(scopes: &[&str], model: &str) -> Result<semantic::Encoder> {
    semantic::Encoder::from_settings(
        &json!({"command":std::env::current_exe()?,"args":[],"model_id":model,"scopes":scopes}),
    )?
    .ok_or_else(|| anyhow!("missing test encoder"))
}
fn unit_vector() -> Vec<f32> {
    let mut v = vec![0.0; semantic::DIM];
    v[0] = 1.0;
    v
}
fn index_test_batch(kit: &mut Kit, encoder: &semantic::Encoder) -> Result<()> {
    let (_, batch, _) = kit.k.semantic_batch(&kit.db.conn, encoder, 0)?;
    let vectors = vec![unit_vector(); batch.len()];
    kit.k
        .semantic_commit(&mut kit.db.conn, encoder, batch, vectors)
}
#[test]
fn semantic_scope_and_source_race_invariants() -> Result<()> {
    let mut kit = Kit::new("suggest")?;
    let encoder = test_encoder(&["owner"], "test-model-v1")?;
    kit.event("old", "Cold source with one set of facts")?;
    kit.db.conn.execute("INSERT INTO events(id,thread_id,direction,kind,text,visibility_scope,source_key,received_at,state) VALUES('other','main','user','user','Private project secret','separate','main_chat',1,'handled')",[])?;
    let (_, batch, _) = kit.k.semantic_batch(&kit.db.conn, &encoder, 0)?;
    assert_eq!(
        batch.len(),
        1,
        "only an authorized scope may enter the encoder"
    );
    // Simulate a user edit while the CPU service was outside the database lock.
    kit.db.conn.execute(
        "UPDATE events SET text='Corrected new fact' WHERE id='old'",
        [],
    )?;
    kit.k
        .semantic_commit(&mut kit.db.conn, &encoder, batch, vec![unit_vector()])?;
    let count: i64 = kit
        .db
        .conn
        .query_row("SELECT count(*) FROM k_vectors", [], |r| r.get(0))?;
    assert_eq!(count, 0, "a stale computation cannot be published");
    index_test_batch(&mut kit, &encoder)?;
    let result = kit.k.hybrid_search(
        &kit.db.conn,
        None,
        &json!({"query":"unrelated wording","scope":"owner","limit":10}),
        &encoder,
        &[unit_vector()],
    )?;
    assert_eq!(result["items"][0]["source_ref"], "old");
    let unrelated = CallContext {
        role: Role::Helper,
        scope: "owner".into(),
        session_id: "unrelated-helper".into(),
        host_incarnation: "h".into(),
        agent_id: "helper".into(),
        tool_call_id: "c".into(),
        turn_id: "t".into(),
        task_message_id: Some("unrelated-delegation".into()),
        host_id: "h".into(),
    };
    let invisible = kit.k.hybrid_search(
        &kit.db.conn,
        Some(&unrelated),
        &json!({"query":"Corrected new fact","scope":"owner","limit":10}),
        &encoder,
        &[unit_vector()],
    )?;
    assert!(
        invisible["items"].as_array().unwrap().is_empty(),
        "matching owner scope alone is not executor authorization"
    );
    assert!(
        result["items"][0]["snippet"]
            .as_str()
            .unwrap()
            .contains("Corrected new fact")
    );
    assert!(
        encoder
            .restrict_query(None, &json!({"scope":"separate","query":"secret"}))
            .is_err()
    );
    assert!(
        encoder
            .restrict_query(
                None,
                &json!({"scopes":["owner","separate"],"query":"secret"})
            )
            .is_err()
    );
    assert_eq!(
        encoder.restrict_query(None, &json!({"query":"safe"}))?["scopes"],
        json!(["owner"])
    );
    let new = test_encoder(&["owner"], "test-model-v2")?;
    semantic::clean_model(&kit.db.conn, Some(&new))?;
    assert_eq!(
        semantic::counts(&kit.db.conn, &new)?.0,
        0,
        "no mixing models"
    );
    Ok(())
}

#[test]
fn semantic_forget_invalidates_derivatives_and_cannot_reindex_old_work() -> Result<()> {
    let mut kit = Kit::new("suggest")?;
    let encoder = test_encoder(&["owner"], "test-model-v1")?;
    kit.event("source", "Uniquely sensitive remembered fact")?;
    kit.edit(json!({"action":"put","key":"credential_clue","category":"fact","source_event_id":"source","expected_revision":0,"operation_id":"learn","value":"Uniquely sensitive remembered fact"}))?;
    index_test_batch(&mut kit, &encoder)?;
    assert_eq!(semantic::counts(&kit.db.conn, &encoder)?.0, 2);
    kit.event("forget", "Forget this specific fact")?;
    kit.edit(json!({"action":"forget","key":"credential_clue","expected_revision":1,"operation_id":"forget","source_event_id":"forget"}))?;
    let remaining: i64 = kit.db.conn.query_row(
        "SELECT count(*) FROM k_vectors WHERE ref='source' OR provenance='source'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(
        remaining, 0,
        "derivatives of forgotten source are removed transactionally"
    );
    let (_, batch, _) = kit.k.semantic_batch(&kit.db.conn, &encoder, 0)?;
    assert!(
        batch
            .iter()
            .all(|s| !s.passage().contains("Uniquely sensitive remembered fact"))
    );
    let vectors = vec![unit_vector(); batch.len()];
    kit.k
        .semantic_commit(&mut kit.db.conn, &encoder, batch, vectors)?;
    let result = kit.k.hybrid_search(
        &kit.db.conn,
        None,
        &json!({"query":"sensitive remembered fact","scope":"owner","limit":10}),
        &encoder,
        &[unit_vector()],
    )?;
    assert!(
        result["items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|v| v["source_ref"] != "source" && v["source_type"] != "memory")
    );
    Ok(())
}

#[test]
fn query_variants_keep_one_bounded_candidate_set_and_deduplicate() -> Result<()> {
    let mut kit = Kit::new("suggest")?;
    let encoder = test_encoder(&["owner"], "test-model-v1")?;
    kit.event("source", "The ceramic vase was left at the eastern desk")?;
    kit.event("distractor", "A separate topic with no fact about the vase")?;
    index_test_batch(&mut kit, &encoder)?;
    let p = json!({"query":"花瓶摆在哪里","query_variants":["where was the ceramic vase left","花瓶摆在哪里"],"scope":"owner","limit":1});
    let texts = query_inputs(&p)?;
    assert_eq!(texts.len(), 2);
    let result = kit.k.hybrid_search(
        &kit.db.conn,
        None,
        &p,
        &encoder,
        &[unit_vector(), unit_vector()],
    )?;
    assert_eq!(result["queries_used"], 2);
    assert_eq!(result["items"].as_array().unwrap().len(), 1);
    assert!(query_inputs(&json!({"query":"x","query_variants":["a","b","c"]})).is_err());
    Ok(())
}

#[test]
fn lexical_rewrites_share_one_scoped_bm25_page() -> Result<()> {
    let mut kit = Kit::new("suggest")?;
    kit.event("a-rewrite", "An alabaster vessel was left on the sill.")?;
    kit.event("z-original", "水槽旁放着青瓷器皿。")?;
    let refs = |v: &Value| {
        v["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["source_ref"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    let p = json!({"query":"青瓷器皿","query_variants":["alabaster vessel","alabaster vessel"],"limit":2,"scope":"owner"});
    let alias =
        json!({"query":"青瓷器皿","aliases":["alabaster vessel"],"limit":2,"scope":"owner"});
    let result = kit.k.ipc(&mut kit.db, "search", p.clone())?;
    assert_eq!(result["queries_used"], 2);
    assert_eq!(result["search_mode"], "lexical");
    assert!(result["cursor"].is_null());
    assert_eq!(refs(&result).len(), 2);
    assert_eq!(
        refs(&result),
        refs(&kit.k.ipc(&mut kit.db, "search", alias)?)
    );
    // A rewrite can repeat a term already extracted from the original sentence.
    // It must not double its BM25 weight.
    kit.event("one", "I chose zircon")?;
    kit.event("two", "I chose cobalt")?;
    let bare = json!({"query":"zircon? cobalt!"});
    let mut duplicate = bare.clone();
    duplicate["query_variants"] = json!(["zircon"]);
    let bare = refs(&kit.k.ipc(&mut kit.db, "search", bare)?);
    assert_eq!(bare.len(), 2);
    assert_eq!(bare, refs(&kit.k.ipc(&mut kit.db, "search", duplicate)?));
    let mut other_scope = p.clone();
    other_scope["scope"] = json!("private-other");
    assert_eq!(
        kit.k.ipc(&mut kit.db, "search", other_scope)?["items"],
        json!([])
    );
    let mut cursor = p;
    cursor["cursor"] = json!("unrelated");
    assert!(kit.k.ipc(&mut kit.db, "search", cursor).is_err());
    Ok(())
}

#[test]
fn lexical_identifiers_survive_mixed_scripts_and_exact_full_width_spelling() -> Result<()> {
    let mut kit = Kit::new("suggest")?;
    kit.event("similar", "The work order is ORION-40; the straps arrived.")?;
    kit.event("match", "The work order is ORION-47; bolts arrived.")?;
    kit.event("full", "Model ＴＫ－９１７ has a brass tag.")?;
    assert_eq!(
        kit.find("查ＯＲＩＯＮ－４７安排")?[0]["source_ref"],
        "match"
    );
    assert_eq!(kit.find("查orion-47安排")?[0]["source_ref"], "match");
    assert_eq!(
        kit.find("Which shelf holds ORION-47?")?[0]["source_ref"],
        "match"
    );
    assert_eq!(kit.find("ＴＫ－９１７")?[0]["source_ref"], "full");
    Ok(())
}

#[test]
fn evidence_revisions_and_memory_status_are_authoritative() -> Result<()> {
    let mut k = Kit::new("managed")?;
    let _ = k.notes("doc_put", "Actual lesson", "private known text", 0)?;
    let page = k.k.ipc(&mut k.db, "memory_page", json!({}))?;
    assert_eq!(
        page["maintenance_summary"]["last_change"]["status"],
        "saved"
    );
    assert_eq!(
        page["maintenance_summary"]["last_change"]["heading_key"],
        "Actual lesson"
    );
    assert!(
        !page["maintenance_summary"]
            .to_string()
            .contains("private known text")
    );
    let p = json!({"action":"put","key":"receipt fact","category":"fact","value":"old value","expected_revision":0,"operation_id":"initial"});
    k.edit(p)?;
    let reference = refid("memory", "owner", "receipt fact");
    let captured = capture_evidence(&k.db.conn, "owner", &json!([reference]))?;
    assert_eq!(captured, json!([{"source_ref":reference,"revision":1}]));
    assert!(evidence_current(&k.db.conn, "owner", &captured)?);
    assert!(!evidence_current(&k.db.conn, "other", &captured)?);
    k.edit(json!({"action":"forget","key":"receipt fact","expected_revision":1,"operation_id":"erase"}))?;
    assert!(!evidence_current(&k.db.conn, "owner", &captured)?);
    assert!(
        capture_evidence(&k.db.conn, "owner", &json!([reference]))?
            .as_array()
            .unwrap()
            .is_empty()
    );
    let page = k.k.ipc(&mut k.db, "memory_page", json!({}))?;
    assert_eq!(
        page["maintenance_summary"]["last_change"]["status"],
        "forgotten"
    );
    assert!(
        !page["maintenance_summary"]
            .to_string()
            .contains("old value")
    );
    Ok(())
}

#[test]
fn exact_user_delegated_memory_mutation() -> Result<()> {
    let mut k = Kit::new("managed")?;
    k.event(
        "memory-request",
        "Remember my explicit preference for short reports.",
    )?;
    let router = CallContext {
        role: Role::Router,
        host_id: "host".into(),
        host_incarnation: "boot".into(),
        agent_id: "router".into(),
        session_id: "router-session".into(),
        turn_id: "r".into(),
        tool_call_id: "prepare".into(),
        task_message_id: None,
        scope: "owner".into(),
    };
    k.db.tool(&router, "inbox", json!({"action":"claim"}))?;
    let mutation = json!({"action":"put","scope":"owner","source_event_id":"memory-request","key":"report style","category":"preference","value":"short reports","expected_revision":0});
    let prep=k.db.tool(&router,"assign",json!({"action":"dispatch","event_id":"memory-request","executor_kind":"helper","configured_profile_id":"helper","brief":"Store precisely this preference","memory_mutation":mutation}))?;
    let x = &prep["execution_id"];
    k.db.record_delegation(&json!({"execution_id":x,"host_id":"host","host_incarnation":"boot","task_message_id":"memory-job","target_session_id":"helper-session","execution_turn_id":"helper-turn","execution_status":"running","delivery_status":"pending","host_revision":1}))?;
    let helper = CallContext {
        role: Role::Helper,
        agent_id: "helper".into(),
        session_id: "helper-session".into(),
        turn_id: "helper-turn".into(),
        task_message_id: Some("memory-job".into()),
        tool_call_id: "actual-tool".into(),
        ..router.clone()
    };
    let mut other = mutation.clone();
    other["value"] = json!("invented preference");
    assert!(k.k.tool(&mut k.db, &helper, "memory", other).is_err());
    let mut wrong_scope = mutation.clone();
    wrong_scope["scope"] = json!("other");
    assert!(k.k.tool(&mut k.db, &helper, "memory", wrong_scope).is_err());
    let mut wrong_turn = helper.clone();
    wrong_turn.turn_id = "other-turn".into();
    assert!(
        k.k.tool(&mut k.db, &wrong_turn, "memory", mutation.clone())
            .is_err()
    );
    let done = k.k.tool(&mut k.db, &helper, "memory", mutation.clone())?;
    assert_eq!(done["status"], "saved");
    assert_eq!(
        k.k.tool(&mut k.db, &helper, "memory", mutation.clone())?,
        done
    );
    k.edit(json!({"action":"put","key":"report style","category":"preference","value":"detailed reports","expected_revision":1,"operation_id":"new-edit"}))?;
    let result = k.k.tool(&mut k.db, &helper, "memory", mutation);
    // A replay may return its prior receipt, but must not rewrite current authority.
    if let Ok(result) = result {
        assert_eq!(result, done);
    }
    let current = k.k.ipc(
        &mut k.db,
        "memory_page",
        json!({"source_ref":refid("memory","owner","report style")}),
    )?;
    assert_eq!(current["text"], "detailed reports");
    assert_eq!(current["revision"], 2);
    Ok(())
}
