//! Exercise the actual process, including reverse RPCs while IPC is in flight.
use minicore_ext_superagent::{
    ipc::ChatClient,
    store::{ReadOnlyLedger, StepStage, Store},
};
use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader, Write},
    process::{ChildStdin, Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};
const BIN: &str = env!("CARGO_BIN_EXE_minicore-ext-superagent");
const HELPER: &str = "0123456789abcdefghjk";
const USER: &str = "00112233445566778899aabbccddeeff";
const TIMEOUT: Duration = Duration::from_secs(10);

#[test]
fn cli_version_and_board_are_read_only() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("ledger");
    for flag in ["--version", "-V"] {
        let out = Command::new(BIN).arg(flag).output().unwrap();
        assert!(out.status.success());
        assert_eq!(
            String::from_utf8(out.stdout).unwrap().trim(),
            format!("minicore-ext-superagent {}", env!("CARGO_PKG_VERSION"))
        )
    }
    let board = || {
        Command::new(BIN)
            .args(["board", "--db"])
            .arg(&db)
            .output()
            .unwrap()
    };
    assert!(!board().status.success());
    assert!(!db.exists());
    Store::open(&db)
        .unwrap()
        .create_task("visible", "goal", &json!([]), "scope", &Value::Null, "todo")
        .unwrap();
    let bytes = fs::read(&db).unwrap();
    let out = board();
    assert!(out.status.success(), "{:?}", out.stderr);
    assert!(String::from_utf8(out.stdout).unwrap().contains("visible"));
    assert_eq!(bytes, fs::read(db).unwrap());
}
struct Server(std::process::Child);
impl Drop for Server {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}
fn emit(stdin: &Mutex<ChildStdin>, v: Value) {
    let mut input = stdin.lock().unwrap();
    writeln!(input, "{v}").unwrap();
    input.flush().unwrap()
}
fn launch(path: &std::path::Path) -> (Server, Arc<Mutex<ChildStdin>>, std::process::ChildStdout) {
    let mut child = Command::new(BIN)
        .args(["serve", "--db"])
        .arg(path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let stdin = Arc::new(Mutex::new(child.stdin.take().unwrap()));
    let stdout = child.stdout.take().unwrap();
    (Server(child), stdin, stdout)
}
#[test]
fn cancelled_host_calls_hold_budget_until_late_receipts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger");
    Store::open(&path)
        .unwrap()
        .bind_router("router-session")
        .unwrap();
    let (mut server, stdin, stdout) = launch(&path);
    let (tx, rx) = mpsc::channel::<Value>();
    let reader = thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            tx.send(serde_json::from_str(&line.unwrap()).unwrap())
                .unwrap();
        }
    });
    emit(
        &stdin,
        json!({"jsonrpc":"2.0","id":1,"method":"ext.initialize","params":{"ext_protocol_version":4,"host_capabilities":["automation"],"extension_id":"superagent","grants":["tools","automation"],"settings":{"router_agent":"router","worker_agents":["worker"]}}}),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    emit(
        &stdin,
        json!({"jsonrpc":"2.0","method":"ext.host_ready","params":{"host_id":"host","automation":{"id":"superagent","agents":["router","worker"]}}}),
    );
    let ctx = json!({"host_id":"host","session_id":"router-session","agent_id":"router","turn_id":"turn"});
    let invoke = |id: i32, action: &str| {
        emit(
            &stdin,
            json!({"jsonrpc":"2.0","method":"tools.call","id":id,"params":{"context":ctx,"name":"superagent_task","call_id":format!("task-{id}"),"arguments":{"action":action,"title":"task","goal":"test"}}}),
        );
    };
    // Without chat the scheduler makes no background RPCs. Probe readiness locally.
    let deadline = Instant::now() + TIMEOUT;
    loop {
        invoke(2, "summary");
        let response = rx.recv_timeout(TIMEOUT).unwrap();
        if response["result"]["status"] == "completed" {
            break;
        }
        assert_eq!(
            response["result"]["output"],
            "extension not ready or waiting for previous process"
        );
        assert!(Instant::now() < deadline);
    }
    let history_id = || {
        let frame = rx.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(frame["method"], "session.history.read", "{frame}");
        frame["id"].clone()
    };
    for id in 100..106 {
        invoke(id, "create");
    }
    let late: Vec<_> = (0..6).map(|_| history_id()).collect();
    let start = Instant::now();
    for id in 100..106 {
        emit(
            &stdin,
            json!({"jsonrpc":"2.0","method":"$/cancelRequest","params":{"id":id}}),
        );
    }
    let mut cancelled = (100..106).collect::<std::collections::BTreeSet<i64>>();
    while !cancelled.is_empty() {
        let response = rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(cancelled.remove(&response["id"].as_i64().unwrap()));
        assert_eq!(response["result"]["status"], "failed");
        assert_eq!(response["result"]["output"], "tool cancelled");
    }
    assert!(start.elapsed() < Duration::from_secs(2));
    for id in 106..109 {
        invoke(id, "create");
    }
    // A local reply proves the reader processed all three requests. No seventh
    // Host call may appear until a receipt releases one of the six permits.
    invoke(3, "summary");
    let probe = rx.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(probe["id"], 3, "{probe}");
    assert_eq!(probe["result"]["status"], "completed");
    assert_eq!(
        rx.recv_timeout(Duration::from_millis(250)),
        Err(mpsc::RecvTimeoutError::Timeout)
    );
    let mut fresh = Vec::new();
    for (i, id) in late.iter().enumerate() {
        emit(&stdin, json!({"jsonrpc":"2.0","id":id,"result":{}}));
        if i < 3 {
            fresh.push(history_id());
            assert_eq!(
                rx.recv_timeout(Duration::from_millis(100)),
                Err(mpsc::RecvTimeoutError::Timeout)
            );
        }
    }
    for id in fresh {
        assert!(!late.contains(&id));
        emit(
            &stdin,
            json!({"jsonrpc":"2.0","id":id,"result":{"host_id":"host","session_id":"router-session","agent_id":"router","data":{"items":[{"kind":"user","source":{"kind":"user"},"turn_id":"turn","message_id":USER}]}}}),
        );
    }
    let mut completed = (106..109).collect::<std::collections::BTreeSet<i64>>();
    while !completed.is_empty() {
        let response = rx.recv_timeout(TIMEOUT).unwrap();
        assert!(completed.remove(&response["id"].as_i64().unwrap()));
        assert_eq!(response["result"]["status"], "completed", "{response}");
    }
    emit(&stdin, json!({"jsonrpc":"2.0","method":"ext.shutdown"}));
    assert!(server.0.wait().unwrap().success());
    reader.join().unwrap();
}
#[test]
fn serve_tools_gate_and_all_delivery_modes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    let (mut server, stdin, stdout) = launch(&path);
    let (tx, rx) = mpsc::channel();
    let (start, ready) = mpsc::channel();
    let (sent, deliveries) = mpsc::channel();
    let (blocked, waiting) = mpsc::channel();
    let (subscriptions, subscribed) = mpsc::channel();
    let mut holds = 6;
    let arm_holds = Arc::new(AtomicBool::new(false));
    let holds_armed = arm_holds.clone();
    let mut memory_request = Value::Null;
    let mut started = false;
    let responder = stdin.clone();
    let host = thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            let f: Value = serde_json::from_str(&line.unwrap()).unwrap();
            let Some(method) = f["method"].as_str() else {
                tx.send(f).unwrap();
                continue;
            };
            let p = &f["params"];
            let sid = p["target"]["session_id"].as_str().unwrap_or("");
            let (agent, mode) = match sid {
                "router-session" => ("router", "persistent"),
                "worker-session" => ("worker", "persistent"),
                _ => (HELPER, "memory"),
            };
            let mut result = json!({"host_id":"host","agent_id":agent,"session_id":sid,"data":{}});
            match method {
                "session.get" if sid == "delegated" => {
                    emit(
                        &responder,
                        json!({"jsonrpc":"2.0","id":f["id"],"error":{"code":1004,"message":"HOST_ACCESS_FORBIDDEN"}}),
                    );
                    continue;
                }
                "session.get" => {
                    result = json!({"id":sid,"agent_id":agent,"mode":mode,"origin":{"kind":"user"},"config":{"source":"native","web_search":"off"},"binding_revision":1})
                }
                "session.context" => {
                    result["data"] = json!({"occupancy":{"used_tokens":12,"window_tokens":2000}})
                }
                "session.history.read"
                    if sid == "router-session"
                        && holds_armed.load(Ordering::Acquire)
                        && holds > 0 =>
                {
                    holds -= 1;
                    blocked.send(f["id"].clone()).unwrap();
                    continue;
                }
                "session.history.read" if sid == "memory-session" => {
                    result["data"] = json!({"items":[
                        {"kind":"user","turn_id":"memory-turn","message_id":memory_request,"source":{"kind":"automation","automation_id":"superagent"}},
                        {"kind":"assistant","turn_id":"memory-turn","response":{"content":[{"type":"text","data":"memory answer"}]}},
                        {"kind":"turn_finished","turn_id":"memory-turn","outcome":"completed"}
                    ]});
                }
                "session.state" if sid == "memory-session" => {
                    result["data"] = json!({"status":"idle","active_turn_id":null})
                }
                "session.history.read" => result["data"] = json!({"items":[],"next_cursor":null}),
                "session.state" => {
                    result["data"] =
                        json!({"active_turn_id":"turn","status":"running","binding_revision":1})
                }
                "events.subscribe" => {
                    assert_eq!(p["categories"], json!(["state", "completion"]));
                    let agent = p["scope"]["agent_id"].as_str().unwrap();
                    subscriptions.send(agent.to_owned()).unwrap();
                    if agent == "worker" {
                        emit(
                            &responder,
                            json!({"jsonrpc":"2.0","id":f["id"],"error":{"code":1004,"message":"forbidden"}}),
                        );
                        continue;
                    }
                    result = json!({"subscription_id":p["scope"]["agent_id"],"initial_states":[]});
                    if !started {
                        start.send(()).unwrap();
                        started = true
                    }
                }
                "session.create" => {
                    let worker = p["mode"] == "persistent";
                    result = json!({"host_id":"host","agent_id":p["target"]["agent_id"],"operation_id":p["operation_id"],"session_id":if worker{"worker-session"}else{"memory-session"},"result":{"steps":{"session":{"status":"succeeded"}}}})
                }
                "message.send" => {
                    assert_eq!(p["mode"], "follow_up");
                    assert_eq!(p["binding"]["binding_revision"], 1);
                    if sid == "memory-session" {
                        memory_request = p["message_id"].clone();
                    }
                    sent.send((sid.to_owned(), p["text"].as_str().unwrap().to_owned()))
                        .unwrap();
                    result["message_id"] = p["message_id"].clone();
                    result["result"] = json!({"delivery":"accepted"})
                }
                "agent.get" => {
                    let aid = p["target"]["agent_id"].as_str().unwrap_or("");
                    result = json!({
                        "id": aid,
                        "host_id": "host",
                        "name": aid,
                        "config": {"session_defaults": {"model": "default", "reasoning": "auto"}}
                    });
                }
                _ => panic!("unexpected method {method}"),
            }
            emit(
                &responder,
                json!({"jsonrpc":"2.0","id":f["id"],"result":result}),
            );
        }
    });
    let rpc = |method: &str, params: Value| {
        emit(
            &stdin,
            json!({"jsonrpc":"2.0","id":7,"method":method,"params":params}),
        );
        let r = rx.recv_timeout(TIMEOUT).unwrap();
        assert!(r["error"].is_null(), "{r}");
        r["result"].clone()
    };
    let init = rpc(
        "ext.initialize",
        json!({"ext_protocol_version":4,"host_capabilities":["automation"],"extension_id":"superagent","grants":["tools","automation","hooks.before_toolcall"],"settings":{"router_agent":"router","worker_agents":["worker","worker2","worker3","worker4"],"helper_agent":HELPER,"router_session":"router-session","chat_enabled":true}}),
    );
    let tools = init["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 8);
    assert!(
        tools.iter().any(|t| t["name"] == "superagent_message"),
        "expected superagent_message in tool declarations"
    );
    assert_eq!(init["hooks"].as_array().unwrap().len(), 2);
    emit(
        &stdin,
        json!({"jsonrpc":"2.0","method":"ext.host_ready","params":{"host_id":"host","automation":{"id":"superagent","agents":["router","worker","worker2","worker3","worker4",HELPER],"permissions":{"allow_message_events":false}}}}),
    );
    ready.recv_timeout(TIMEOUT).unwrap();
    let client = ChatClient::new(&path);
    let send = |kind: &str, target: &str, id: &str, text: &str| {
        client.send_agent(kind, target, id, text).unwrap()
    };
    let status = client.status().unwrap();
    assert_eq!(status["scheduler_ready"], true);
    assert_eq!(status["router_context"]["used_tokens"], 12);
    for _ in 0..2 {
        assert_eq!(
            send("router", "router-session", USER, "make it")["user_seq"],
            1
        )
    }
    let ctx = json!({"host_id":"host","session_id":"router-session","agent_id":"router","turn_id":"turn"});
    let tool = |name: &str, call: &str, args: Value| -> Value {
        let r = rpc(
            "tools.call",
            json!({"name":name,"call_id":call,"context":ctx,"arguments":args}),
        );
        assert_eq!(r["status"], "completed", "{r}");
        serde_json::from_str(r["output"].as_str().unwrap()).unwrap()
    };
    let gate = |mid: &str, target: &str| {
        let mut c = ctx.clone();
        c["tool_call_id"] = "gate".into();
        c["hook_id"] = "superagent-router-policy".into();
        c["source"] = "native".into();
        c["tool_name"] = "agent".into();
        c["arguments"] =
            json!({"action":"send","target":target,"text":format!("Superagent helper {mid}\nGo")});
        rpc("hook.before_toolcall", c)["decision"].clone()
    };
    assert_eq!(gate(USER, "lookup"), "deny");
    assert_eq!(
        tool("superagent_inbox", "claim", json!({"action":"claim"}))["items"][0]["id"],
        USER
    );
    // Saturate the reverse RPC budget and cancel without releasing any Host
    // response. Late receipts must not complete a subsequent tool invocation.
    arm_holds.store(true, Ordering::Release);
    for id in 100..106 {
        emit(
            &stdin,
            json!({"jsonrpc":"2.0","method":"tools.call","id":id,"params":{"context":ctx,"name":"superagent_inbox","call_id":format!("held-{id}"),"arguments":{"action":"link_helper","source_message_id":USER,"helper_session_id":"held","helper_message_id":"input"}}}),
        );
    }
    let late: Vec<_> = (0..6)
        .map(|_| waiting.recv_timeout(TIMEOUT).unwrap())
        .collect();
    for id in 100..106 {
        emit(
            &stdin,
            json!({"jsonrpc":"2.0","method":"$/cancelRequest","params":{"id":id}}),
        );
    }
    for _ in 100..106 {
        let response = rx.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(response["result"]["status"], "failed");
        assert_eq!(response["result"]["output"], "tool cancelled");
    }
    for id in late {
        emit(&stdin, json!({"jsonrpc":"2.0","id":id,"result":{}}));
    }
    db.link_helper("delegated",HELPER,"initial","lookup",&json!({"chat_message_id":USER,"session_id":"router-session","turn_id":"turn","call_id":"link"})).unwrap();
    assert_eq!(gate(USER, "lookup"), "allow");
    assert_eq!(gate(USER, "unlinked"), "deny");
    let task = tool(
        "superagent_task",
        "create",
        json!({"action":"create","scope":"test","title":"task","goal":"test","source_message_id":USER}),
    );
    let a = tool(
        "superagent_assign",
        "assign",
        json!({"action":"create","worker_profile":"worker","task_id":task["id"],"prompt":"initial","source_message_id":USER}),
    );
    assert_eq!(
        deliveries.recv_timeout(TIMEOUT).unwrap().0,
        "worker-session"
    );
    for _ in 0..2 {
        assert_eq!(
            send(
                "worker",
                a["id"].as_str().unwrap(),
                "11111111111111111111111111111111",
                "continue"
            )["delivery"],
            "queued_effect"
        )
    }
    assert!(
        deliveries
            .recv_timeout(TIMEOUT)
            .unwrap()
            .1
            .ends_with("continue")
    );
    for _ in 0..2 {
        let r = send("helper", "new", "22222222222222222222222222222222", "hello");
        assert_eq!(r["delivery"], "direct");
        assert_eq!(r["session_id"], "memory-session");
    }
    assert_eq!(
        deliveries.recv_timeout(TIMEOUT).unwrap().0,
        "memory-session"
    );
    // No message.bound or completion events are sent. Use actual ledger
    // settlement as the signal, bounded by the process test deadline.
    let deadline = std::time::Instant::now() + TIMEOUT;
    while db.get_helper("memory-session").unwrap()["state"] != "returned" {
        assert!(
            std::time::Instant::now() < deadline,
            "direct Helper not reconciled"
        );
        thread::yield_now();
    }
    let helper_row = db.get_helper("memory-session").unwrap();
    let result_mid = helper_row["result_message_id"].as_str().unwrap();
    let helper_report = db.chat_get(&format!("report-helper-{result_mid}")).unwrap();
    assert_eq!(helper_report["text"].as_str(), Some("memory answer"));
    for _ in 0..2 {
        assert_eq!(
            send(
                "helper",
                "delegated",
                "33333333333333333333333333333333",
                "again"
            )["delivery"],
            "via_router"
        )
    }
    let follow = db.chat_get("33333333333333333333333333333333").unwrap();
    assert_eq!(follow["reply_to"], USER);
    assert_eq!(follow["user_seq"], 2);
    tool(
        "superagent_reply",
        "answer",
        json!({"kind":"answer","reply_to":USER,"text":"Dispatched"}),
    );
    tool(
        "superagent_inbox",
        "finish",
        json!({"action":"finish","message_id":USER}),
    );
    assert_eq!(gate(USER, "lookup"), "deny");
    tool(
        "superagent_assign",
        "retire",
        json!({"action":"retire","assignment_id":a["id"],"source_message_id":tool("superagent_inbox","reclaim",json!({"action":"claim"}))["items"][0]["id"]}),
    );
    let follow_id = follow["id"].as_str().unwrap();
    db.link_helper("delegated-b",HELPER,"second","other",&json!({"chat_message_id":follow_id,"session_id":"router-session","turn_id":"turn","call_id":"link-b"})).unwrap();
    assert_eq!(gate(follow_id, "lookup"), "allow");
    assert_eq!(gate(follow_id, "other"), "deny");
    db.link_helper("replacement",HELPER,"third","lookup",&json!({"chat_message_id":follow_id,"session_id":"router-session","turn_id":"turn","call_id":"link-c"})).unwrap();
    assert_eq!(gate(follow_id, "lookup"), "deny");
    for _ in 0..2 {
        assert_eq!(
            send(
                "worker",
                "worker-session",
                "44444444444444444444444444444444",
                "after"
            )["delivery"],
            "direct"
        )
    }
    assert_eq!(deliveries.recv_timeout(TIMEOUT).unwrap().1, "after");
    for expected in ["router", HELPER, "worker", "worker2", "worker3", "worker4"] {
        assert_eq!(subscribed.recv_timeout(TIMEOUT).unwrap(), expected);
    }
    assert!(
        client.status().unwrap()["subscription_error"]
            .as_str()
            .unwrap()
            .contains("worker:")
    );
    emit(&stdin, json!({"jsonrpc":"2.0","method":"ext.shutdown"}));
    assert!(server.0.wait().unwrap().success());
    host.join().unwrap();
    assert!(deliveries.try_recv().is_err());
    assert!(subscribed.try_recv().is_err());
}

#[test]
fn live_activity_events_and_structured_inspector_entries_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    let task = db
        .create_task(
            "calc",
            "build calc",
            &json!([]),
            "demo",
            &Value::Null,
            "in_progress",
        )
        .unwrap();
    db.create_assignment(task["id"].as_str().unwrap(), "worker", &Value::Null, "go")
        .unwrap();
    let (mut server, stdin, stdout) = launch(&path);
    let (tx, rx) = mpsc::channel();
    let (start, ready) = mpsc::channel();
    let responder = stdin.clone();
    let host_bash_json = json!({
        "status": "exited",
        "pid": 42,
        "exit_code": 0,
        "stdout": {"output": {"encoding": "utf8", "data": "ok-1\nok-2\n"}, "complete": true},
        "stderr": {"output": {"encoding": "utf8", "data": "note\n"}, "complete": true}
    })
    .to_string();
    let patch_text = "*** Begin Patch\n*** Add File: tmp/demo-calc/calc.py\n+x = 1\n*** Update File: tmp/demo-calc/test_calc.py\n@@\n+assert x == 1\n*** End Patch";
    let multiline_cmd = "$ pytest \\\n  tmp/demo-calc/test_calc.py";
    let mut started = false;
    let host = thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            let f: Value = serde_json::from_str(&line.unwrap()).unwrap();
            let Some(method) = f["method"].as_str() else {
                tx.send(f).unwrap();
                continue;
            };
            let p = &f["params"];
            let sid = p["target"]["session_id"].as_str().unwrap_or("");
            let agent = match sid {
                "router-session" => "router",
                "worker-session" => "worker",
                _ => HELPER,
            };
            let mut result = json!({"host_id":"host","agent_id":agent,"session_id":sid,"data":{}});
            match method {
                "session.get" => {
                    result = json!({
                        "id": sid,
                        "agent_id": agent,
                        "mode": if agent == HELPER { "memory" } else { "persistent" },
                        "origin": {"kind": "user"},
                        "config": {"source": "native", "web_search": "off"},
                        "binding_revision": 1
                    });
                }
                "session.context" => {
                    result["data"] = json!({"occupancy":{"used_tokens":10,"window_tokens":1000}});
                }
                "session.state" => {
                    result["data"] =
                        json!({"status":"idle","active_turn_id":null,"binding_revision":1});
                }
                "session.create" => {
                    result = json!({
                        "host_id": "host",
                        "agent_id": p["target"]["agent_id"],
                        "operation_id": p["operation_id"],
                        "session_id": "worker-session",
                        "result": {"steps": {"session": {"status": "succeeded"}}}
                    });
                }
                "message.send" => {
                    result["message_id"] = p["message_id"].clone();
                    result["result"] = json!({"delivery": "accepted"});
                }
                "session.history.read" => {
                    result["data"] = json!({
                        "next_cursor": null,
                        "items": [
                            {
                                "position": 1,
                                "kind": "user",
                                "text": "Superagent inbox wake",
                                "source": {"kind": "automation", "automation_id": "superagent"}
                            },
                            {
                                "position": 2,
                                "kind": "assistant",
                                "response": {
                                    "model": "m",
                                    "content": [
                                        {
                                            "type": "tool_call",
                                            "data": {
                                                "tool_call_id": "tc-1",
                                                "name": "bash",
                                                "arguments": {"command": multiline_cmd}
                                            }
                                        },
                                        {
                                            "type": "tool_call",
                                            "data": {
                                                "tool_call_id": "tc-2",
                                                "name": "apply_patch",
                                                "arguments": {"patch": patch_text}
                                            }
                                        }
                                    ]
                                }
                            },
                            {
                                "position": 3,
                                "kind": "tool_result",
                                "name": "bash",
                                "tool_call_id": "tc-1",
                                "result": {
                                    "outcome": "success",
                                    "duration_ms": 120,
                                    "output": {"content": host_bash_json}
                                }
                            }
                        ]
                    });
                }
                "events.subscribe" => {
                    let sub_agent = p["scope"]["agent_id"].as_str().unwrap();
                    let initial = match sub_agent {
                        "router" => json!([{
                            "host_id": "host",
                            "agent_id": "router",
                            "session_id": "router-session",
                            "kind": "session.state",
                            "data": {"status": "idle", "active_turn_id": null}
                        }]),
                        "worker" => json!([{
                            "host_id": "host",
                            "agent_id": "worker",
                            "session_id": "worker-session",
                            "kind": "session.state",
                            "data": {"status": "idle", "active_turn_id": null}
                        }]),
                        _ => json!([]),
                    };
                    result = json!({"subscription_id": sub_agent, "initial_states": initial});
                    if !started && sub_agent == "router" {
                        start.send(()).unwrap();
                        started = true;
                    }
                }
                "agent.get" => {
                    let aid = p["target"]["agent_id"].as_str().unwrap_or("");
                    result = json!({
                        "id": aid,
                        "host_id": "host",
                        "name": aid,
                        "config": {"session_defaults": {"model": "default", "reasoning": "auto"}}
                    });
                }
                _ => panic!("unexpected method {method}"),
            }
            emit(
                &responder,
                json!({"jsonrpc":"2.0","id":f["id"],"result":result}),
            );
        }
    });

    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "ext.initialize",
            "params": {
                "ext_protocol_version": 4,
                "host_capabilities": ["automation"],
                "extension_id": "superagent",
                "grants": ["tools", "automation", "hooks.before_toolcall"],
                "settings": {
                    "router_agent": "router",
                    "worker_agents": ["worker"],
                    "helper_agent": HELPER,
                    "router_session": "router-session",
                    "chat_enabled": true
                }
            }
        }),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "method": "ext.host_ready",
            "params": {
                "host_id": "host",
                "automation": {
                    "id": "superagent",
                    "agents": ["router", "worker", HELPER],
                    "permissions": {"allow_message_events": false}
                }
            }
        }),
    );
    ready.recv_timeout(TIMEOUT).unwrap();
    let client = ChatClient::new(&path);

    let wait_status = |pred: &dyn Fn(&Value) -> bool| -> Value {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if let Ok(st) = client.status()
                && pred(&st)
            {
                return st;
            }
            assert!(Instant::now() < deadline, "status condition timed out");
            thread::sleep(Duration::from_millis(20));
        }
    };
    // Wait until worker is bound and both router and worker subscriptions have been processed.
    wait_status(&|st| {
        st["router_state"] == "idle"
            && st["workers"][0]["session_id"] == "worker-session"
            && st["workers"][0]["host_status"] == "idle"
    });

    for event in [
        json!({
            "host_id": "host",
            "agent_id": "router",
            "session_id": "router-session",
            "kind": "session.state",
            "data": {"status": "running", "active_turn_id": "turn-live"}
        }),
        json!({
            "host_id": "host",
            "agent_id": "router",
            "session_id": "router-session",
            "turn_id": "turn-live",
            "kind": "turn.state",
            "data": {"phase": "tools"}
        }),
        json!({
            "host_id": "host",
            "agent_id": "router",
            "session_id": "router-session",
            "turn_id": "turn-live",
            "tool_call_id": "tc-1",
            "kind": "toolcall.state",
            "data": {"name": "bash", "state": "pending"}
        }),
        json!({
            "host_id": "host",
            "agent_id": "router",
            "session_id": "router-session",
            "turn_id": "turn-live",
            "tool_call_id": "tc-1",
            "kind": "toolcall.state",
            "data": {"name": "bash", "state": "running"}
        }),
    ] {
        emit(
            &stdin,
            json!({
                "jsonrpc": "2.0",
                "method": "events.push",
                "params": {"subscription_id": "router", "event": event}
            }),
        );
    }
    for event in [
        json!({
            "host_id": "host",
            "agent_id": "worker",
            "session_id": "worker-session",
            "turn_id": "w-turn-1",
            "kind": "turn.state",
            "data": {"phase": "tools"}
        }),
        json!({
            "host_id": "host",
            "agent_id": "worker",
            "session_id": "worker-session",
            "turn_id": "w-turn-1",
            "tool_call_id": "wtc-1",
            "kind": "toolcall.state",
            "data": {"name": "bash", "state": "running"}
        }),
    ] {
        emit(
            &stdin,
            json!({
                "jsonrpc": "2.0",
                "method": "events.push",
                "params": {"subscription_id": "worker", "event": event}
            }),
        );
    }
    let active = wait_status(&|st| {
        st["router_live_activity"] == "running bash"
            && st["workers"][0]["live_activity"] == "running bash"
    });
    assert!(active["router_turn_started_at"].as_i64().is_some());
    assert_eq!(active["router_tool_count"], 1);
    assert!(active["workers"][0]["turn_started_at"].as_i64().is_some());
    assert_eq!(active["workers"][0]["tool_count"], 1);

    let inspected = client
        .inspect_session("worker", "worker-session", None, 20)
        .unwrap();
    assert_eq!(inspected["live_activity"], "running bash");
    assert!(inspected["turn_started_at"].as_i64().is_some());
    assert_eq!(inspected["tool_count"], 1);
    let items = inspected["items"].as_array().unwrap();
    assert_eq!(items[0]["source"], "automation");
    assert_eq!(items[0]["automation_id"], "superagent");
    assert_eq!(items[2]["subject"], "pytest \\ tmp/demo-calc/test_calc.py");
    assert_eq!(
        items[2]["expanded_input"],
        "$ pytest \\\n  tmp/demo-calc/test_calc.py"
    );
    assert_eq!(
        items[3]["subject"],
        "tmp/demo-calc/calc.py, tmp/demo-calc/test_calc.py"
    );
    assert!(
        items[3]["expanded_input"]
            .as_str()
            .unwrap()
            .contains("*** Add File: tmp/demo-calc/calc.py")
    );
    assert_eq!(items[4]["stdout"], "ok-1\nok-2\n");
    assert_eq!(items[4]["stderr"], "note\n");
    assert_eq!(items[4]["exit_code"], 0);
    assert_eq!(items[4]["command_status"], "exited");
    assert_eq!(items[4]["output_lines"], 3);
    assert_eq!(items[4]["duration_ms"], 120);
    assert_eq!(items[4]["output_preview"], "ok-1\nok-2\n");

    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "method": "events.push",
            "params": {
                "subscription_id": "router",
                "event": {
                    "host_id": "host",
                    "agent_id": "router",
                    "session_id": "router-session",
                    "turn_id": "turn-live",
                    "tool_call_id": "tc-1",
                    "kind": "toolcall.state",
                    "data": {"name": "bash", "state": "finished"}
                }
            }
        }),
    );
    let after_tool = wait_status(&|st| st["router_live_activity"] == "Running tools");
    assert_eq!(after_tool["router_tool_count"], 1);

    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "method": "events.push",
            "params": {
                "subscription_id": "router",
                "event": {
                    "host_id": "host",
                    "agent_id": "router",
                    "session_id": "router-session",
                    "turn_id": "turn-live",
                    "kind": "turn.finished",
                    "data": {"outcome": "completed"}
                }
            }
        }),
    );
    let cleared = wait_status(&|st| {
        st["router_live_activity"].is_null()
            && st["router_turn_started_at"].is_null()
            && st["router_tool_count"].is_null()
    });
    assert!(cleared["router_live_activity"].is_null());

    emit(&stdin, json!({"jsonrpc":"2.0","method":"ext.shutdown"}));
    assert!(server.0.wait().unwrap().success());
    host.join().unwrap();
}

#[test]
fn v7_claim_injects_thread_context_for_expired_helper_and_router_turn_inspector() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger");
    let u1 = "50000000000000000000000000000001";
    let u2 = "50000000000000000000000000000002";
    {
        let db = Store::open(&path).unwrap();
        let turn1 = |call: &str| {
            json!({
                "host_id": "host",
                "agent_id": "router",
                "session_id": "router-session",
                "turn_id": "turn-old",
                "call_id": call
            })
        };
        db.submit(u1, "Check host API version").unwrap();
        db.claim(&turn1("claim-1"), 8).unwrap();
        db.link_helper(
            "expired-helper-sid",
            HELPER,
            "h-msg-1",
            "scout",
            &db.source(&turn1("link-1"), u1).unwrap(),
        )
        .unwrap();
        db.enqueue_helper("helper-res-old", "found config v2", u1)
            .unwrap();
        db.helper_returned("expired-helper-sid", "res-old").unwrap();
        db.reply(
            &turn1("rep-1"),
            u1,
            "Config is v2",
            "answer",
            None,
            None,
            None,
        )
        .unwrap();
        db.finish(&turn1("fin-1"), u1).unwrap();
        let turn1b = |call: &str| {
            json!({
                "host_id": "host",
                "agent_id": "router",
                "session_id": "router-session",
                "turn_id": "turn-old-2",
                "call_id": call
            })
        };
        db.claim(&turn1b("claim-rep"), 8).unwrap();
        db.finish(&turn1b("fin-rep"), "report-helper-res-old")
            .unwrap();
        db.submit_in_thread(
            u2,
            "Now check the changelog too",
            Some("helper:expired-helper-sid"),
        )
        .unwrap();
    }

    let (mut server, stdin, stdout) = launch(&path);
    let (tx, rx) = mpsc::channel();
    let (start, ready) = mpsc::channel();
    let responder = stdin.clone();
    let mut started = false;
    let host = thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            let f: Value = serde_json::from_str(&line.unwrap()).unwrap();
            let Some(method) = f["method"].as_str() else {
                tx.send(f).unwrap();
                continue;
            };
            let p = &f["params"];
            let sid = p["target"]["session_id"].as_str().unwrap_or("");
            let agent = match sid {
                "router-session" => "router",
                "worker-session" => "worker",
                _ => HELPER,
            };
            if sid == "expired-helper-sid" && matches!(method, "session.get" | "session.context") {
                emit(
                    &responder,
                    json!({
                        "jsonrpc": "2.0",
                        "id": f["id"],
                        "error": {"code": -32000, "message": "session not found"}
                    }),
                );
                continue;
            }
            let mut result = json!({"host_id":"host","agent_id":agent,"session_id":sid,"data":{}});
            match method {
                "session.get" => {
                    result = json!({
                        "id": sid,
                        "agent_id": agent,
                        "mode": if agent == HELPER { "memory" } else { "persistent" },
                        "origin": {"kind": "user"},
                        "config": {"source": "native", "web_search": "off"},
                        "binding_revision": 1
                    });
                }
                "session.context" => {
                    result["data"] = json!({"occupancy":{"used_tokens":42,"window_tokens":1000}});
                }
                "session.state" => {
                    result["data"] =
                        json!({"status":"idle","active_turn_id":null,"binding_revision":1});
                }
                "message.send" => {
                    result["message_id"] = p["message_id"].clone();
                    result["result"] = json!({"delivery": "accepted"});
                }
                "session.history.read" => {
                    result["data"] = json!({
                        "next_cursor": null,
                        "items": [
                            {
                                "position": 1,
                                "turn_id": "turn-old",
                                "kind": "user",
                                "text": "old turn user input",
                                "source": {"kind": "automation", "automation_id": "superagent"}
                            },
                            {
                                "position": 2,
                                "turn_id": "turn-target",
                                "kind": "user",
                                "text": "Superagent inbox wake for u2",
                                "source": {"kind": "automation", "automation_id": "superagent"}
                            },
                            {
                                "position": 3,
                                "turn_id": "turn-target",
                                "kind": "assistant",
                                "response": {
                                    "model": "m",
                                    "content": [
                                        {"type": "reasoning", "data": {"summary": "Checking thread context"}},
                                        {
                                            "type": "tool_call",
                                            "data": {
                                                "tool_call_id": "tc-claim",
                                                "name": "superagent_inbox",
                                                "arguments": {"action": "claim"}
                                            }
                                        }
                                    ]
                                }
                            },
                            {
                                "position": 4,
                                "turn_id": "turn-target",
                                "kind": "tool_result",
                                "name": "superagent_inbox",
                                "tool_call_id": "tc-claim",
                                "result": {
                                    "outcome": "success",
                                    "output": {"content": "{\"claimed\":1}"}
                                }
                            }
                        ]
                    });
                }
                "events.subscribe" => {
                    let sub_agent = p["scope"]["agent_id"].as_str().unwrap();
                    let initial = if sub_agent == "router" {
                        json!([{
                            "host_id": "host",
                            "agent_id": "router",
                            "session_id": "router-session",
                            "kind": "session.state",
                            "data": {"status": "idle", "active_turn_id": null}
                        }])
                    } else {
                        json!([])
                    };
                    result = json!({"subscription_id": sub_agent, "initial_states": initial});
                    if !started && sub_agent == "router" {
                        start.send(()).unwrap();
                        started = true;
                    }
                }
                "agent.get" => {
                    let aid = p["target"]["agent_id"].as_str().unwrap_or("");
                    result = json!({
                        "id": aid,
                        "host_id": "host",
                        "name": aid,
                        "config": {"session_defaults": {"model": "default", "reasoning": "auto"}}
                    });
                }
                _ => panic!("unexpected method {method}"),
            }
            emit(
                &responder,
                json!({"jsonrpc":"2.0","id":f["id"],"result":result}),
            );
        }
    });

    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "ext.initialize",
            "params": {
                "ext_protocol_version": 4,
                "host_capabilities": ["automation"],
                "extension_id": "superagent",
                "grants": ["tools", "automation", "hooks.before_toolcall"],
                "settings": {
                    "router_agent": "router",
                    "worker_agents": ["worker"],
                    "helper_agent": HELPER,
                    "router_session": "router-session",
                    "chat_enabled": true
                }
            }
        }),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "method": "ext.host_ready",
            "params": {
                "host_id": "host",
                "automation": {
                    "id": "superagent",
                    "agents": ["router", "worker", HELPER],
                    "permissions": {"allow_message_events": false}
                }
            }
        }),
    );
    ready.recv_timeout(TIMEOUT).unwrap();
    let client = ChatClient::new(&path);
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if let Ok(st) = client.status()
            && st["scheduler_ready"] == true
        {
            break;
        }
        assert!(Instant::now() < deadline, "server did not become ready");
        thread::sleep(Duration::from_millis(20));
    }

    // Claim u2 via Router tool call and verify thread_context + re_dispatch_hint injection.
    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "tools.call",
            "params": {
                "context": {
                    "host_id": "host",
                    "agent_id": "router",
                    "session_id": "router-session",
                    "turn_id": "turn-target"
                },
                "name": "superagent_inbox",
                "call_id": "call-claim-u2",
                "arguments": {"action": "claim"}
            }
        }),
    );
    let claim_resp = rx.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(claim_resp["id"], 10);
    assert_eq!(claim_resp["result"]["status"], "completed");
    let claim_out: Value =
        serde_json::from_str(claim_resp["result"]["output"].as_str().unwrap()).unwrap();
    let claimed = claim_out["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["id"] == u2)
        .expect("u2 should be claimed");
    let tc = &claimed["thread_context"];
    assert_eq!(tc["thread_id"], "helper:expired-helper-sid");
    assert_eq!(tc["prior_runs"].as_array().unwrap().len(), 1);
    let summary = tc["prior_summary"].as_str().unwrap();
    assert!(summary.contains("found config v2"), "summary: {summary}");
    assert!(summary.chars().count() <= 2000);
    assert_eq!(tc["previous_helper"]["session_id"], "expired-helper-sid");
    assert_eq!(tc["previous_helper"]["member"], "scout");
    assert_eq!(tc["previous_helper"]["live"], false);
    assert!(
        tc["re_dispatch_hint"]
            .as_str()
            .unwrap()
            .contains("prior_summary")
    );

    // Status must mark expired memory Helper as session_live = false.
    let st = client.status().unwrap();
    let expired_row = st["helpers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|h| h["session_id"] == "expired-helper-sid")
        .expect("expired helper row present");
    assert_eq!(expired_row["session_live"], false);

    // Inspect Router scoped to turn-target returns only turn-target entries in chronological order.
    let turn_view = client
        .inspect_session("router", "turn:turn-target", None, 30)
        .unwrap();
    assert_eq!(turn_view["kind"], "router");
    assert_eq!(turn_view["turn_id"], "turn-target");
    assert_eq!(turn_view["session_id"], "router-session");
    let turn_items = turn_view["items"].as_array().unwrap();
    assert!(
        !turn_items
            .iter()
            .any(|i| i["text"].as_str() == Some("old turn user input"))
    );
    assert_eq!(turn_items[0]["kind"], "user");
    assert!(
        turn_items
            .iter()
            .any(|i| i["kind"] == "tool_call" && i["name"] == "superagent_inbox")
    );
    assert!(
        turn_items
            .iter()
            .any(|i| i["kind"] == "tool_result" && i["name"] == "superagent_inbox")
    );

    // Inspect Router without turn: prefix returns recent Router history including turn-old.
    let recent_view = client
        .inspect_session("router", "router-session", None, 20)
        .unwrap();
    assert_eq!(recent_view["kind"], "router");
    assert!(recent_view["turn_id"].is_null());
    assert!(
        recent_view["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|i| i["text"].as_str() == Some("old turn user input"))
    );

    emit(&stdin, json!({"jsonrpc":"2.0","method":"ext.shutdown"}));
    assert!(server.0.wait().unwrap().success());
    host.join().unwrap();
}

#[test]
fn v81_helper_liveness_tri_state_ungranted_transient_and_missing() {
    // Part A: Helper NOT granted in automation.agents & unobserved -> session_live: null, no re_dispatch_hint.
    {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ledger_ungranted");
        let u1 = "61000000000000000000000000000001";
        let u2 = "61000000000000000000000000000002";
        {
            let db = Store::open(&path).unwrap();
            let turn1 = |call: &str| {
                json!({
                    "host_id": "host",
                    "agent_id": "router",
                    "session_id": "router-session",
                    "turn_id": "turn-ungranted-1",
                    "call_id": call
                })
            };
            db.submit(u1, "Check version without helper grant").unwrap();
            db.claim(&turn1("claim-1"), 8).unwrap();
            db.link_helper(
                "ungranted-helper-sid",
                HELPER,
                "h-ungranted-1",
                "scout",
                &db.source(&turn1("link-1"), u1).unwrap(),
            )
            .unwrap();
            db.enqueue_helper("helper-res-ug", "version 1.0", u1)
                .unwrap();
            db.helper_returned("ungranted-helper-sid", "res-ug")
                .unwrap();
            db.reply(
                &turn1("rep-1"),
                u1,
                "Version is 1.0",
                "answer",
                None,
                None,
                None,
            )
            .unwrap();
            db.finish(&turn1("fin-1"), u1).unwrap();
            let turn1b = |call: &str| {
                json!({
                    "host_id": "host",
                    "agent_id": "router",
                    "session_id": "router-session",
                    "turn_id": "turn-ungranted-1b",
                    "call_id": call
                })
            };
            db.claim(&turn1b("claim-rep"), 8).unwrap();
            db.finish(&turn1b("fin-rep"), "report-helper-res-ug")
                .unwrap();
            db.submit_in_thread(
                u2,
                "Follow up while helper automation ungranted",
                Some("helper:ungranted-helper-sid"),
            )
            .unwrap();
        }

        let (mut server, stdin, stdout) = launch(&path);
        let (tx, rx) = mpsc::channel();
        let (start, ready) = mpsc::channel();
        let responder = stdin.clone();
        let mut started = false;
        let host = thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let f: Value = serde_json::from_str(&line.unwrap()).unwrap();
                let Some(method) = f["method"].as_str() else {
                    tx.send(f).unwrap();
                    continue;
                };
                let p = &f["params"];
                let sid = p["target"]["session_id"].as_str().unwrap_or("");
                let agent = match sid {
                    "router-session" => "router",
                    "worker-session" => "worker",
                    _ => HELPER,
                };
                let mut result =
                    json!({"host_id":"host","agent_id":agent,"session_id":sid,"data":{}});
                match method {
                    "session.get" => {
                        result = json!({
                            "id": sid,
                            "agent_id": agent,
                            "mode": if agent == HELPER { "memory" } else { "persistent" },
                            "status": "idle",
                            "origin": {"kind": "user"},
                            "config": {"source": "native", "web_search": "off"},
                            "binding_revision": 1
                        });
                    }
                    "session.context" => {
                        result["data"] =
                            json!({"occupancy":{"used_tokens":10,"window_tokens":1000}});
                    }
                    "session.state" => {
                        result["data"] =
                            json!({"status":"idle","active_turn_id":null,"binding_revision":1});
                    }
                    "message.send" => {
                        result["message_id"] = p["message_id"].clone();
                        result["result"] = json!({"delivery": "accepted"});
                    }
                    "session.history.read" => {
                        result["data"] = json!({"items": [], "next_cursor": null});
                    }
                    "agent.get" => {
                        let aid = p["target"]["agent_id"].as_str().unwrap_or("");
                        result = json!({
                            "id": aid,
                            "host_id": "host",
                            "name": aid,
                            "config": {"session_defaults": {"model": "default", "reasoning": "auto"}}
                        });
                    }
                    "events.subscribe" => {
                        let sub_agent = p["scope"]["agent_id"].as_str().unwrap();
                        let initial = if sub_agent == "router" {
                            json!([{
                                "host_id": "host",
                                "agent_id": "router",
                                "session_id": "router-session",
                                "kind": "session.state",
                                "data": {"status": "idle", "active_turn_id": null}
                            }])
                        } else {
                            json!([])
                        };
                        result = json!({"subscription_id": sub_agent, "initial_states": initial});
                        if !started && sub_agent == "router" {
                            start.send(()).unwrap();
                            started = true;
                        }
                    }
                    _ => panic!("unexpected method {method}"),
                }
                emit(
                    &responder,
                    json!({"jsonrpc":"2.0","id":f["id"],"result":result}),
                );
            }
        });

        emit(
            &stdin,
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "ext.initialize",
                "params": {
                    "ext_protocol_version": 4,
                    "host_capabilities": ["automation"],
                    "extension_id": "superagent",
                    "grants": ["tools", "automation", "hooks.before_toolcall"],
                    "settings": {
                        "router_agent": "router",
                        "worker_agents": ["worker"],
                        "helper_agent": HELPER,
                        "router_session": "router-session",
                        "chat_enabled": true
                    }
                }
            }),
        );
        assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
        // Deliberately omit HELPER from automation.agents -> helper_granted == false!
        emit(
            &stdin,
            json!({
                "jsonrpc": "2.0",
                "method": "ext.host_ready",
                "params": {
                    "host_id": "host",
                    "automation": {
                        "id": "superagent",
                        "agents": ["router", "worker"],
                        "permissions": {"allow_message_events": false}
                    }
                }
            }),
        );
        ready.recv_timeout(TIMEOUT).unwrap();
        let client = ChatClient::new(&path);
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if let Ok(st) = client.status()
                && st["scheduler_ready"] == true
            {
                break;
            }
            assert!(Instant::now() < deadline, "server did not become ready");
            thread::sleep(Duration::from_millis(20));
        }

        let st = client.status().unwrap();
        let ug_row = st["helpers"]
            .as_array()
            .unwrap()
            .iter()
            .find(|h| h["session_id"] == "ungranted-helper-sid")
            .expect("ungranted helper row present");
        assert!(
            ug_row["session_live"].is_null(),
            "unobserved ungranted helper must report session_live=null, got: {ug_row}"
        );

        emit(
            &stdin,
            json!({
                "jsonrpc": "2.0",
                "id": 20,
                "method": "tools.call",
                "params": {
                    "context": {
                        "host_id": "host",
                        "agent_id": "router",
                        "session_id": "router-session",
                        "turn_id": "turn-ungranted-claim"
                    },
                    "name": "superagent_inbox",
                    "call_id": "call-claim-ug",
                    "arguments": {"action": "claim"}
                }
            }),
        );
        let claim_resp = rx.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(claim_resp["id"], 20);
        assert_eq!(claim_resp["result"]["status"], "completed");
        let claim_out: Value =
            serde_json::from_str(claim_resp["result"]["output"].as_str().unwrap()).unwrap();
        let claimed = claim_out["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|i| i["id"] == u2)
            .expect("u2 should be claimed");
        let tc = &claimed["thread_context"];
        assert!(tc["previous_helper"]["session_live"].is_null());
        assert!(tc["previous_helper"]["live"].is_null());
        assert!(
            tc.get("re_dispatch_hint").is_none(),
            "ungranted/unknown helper must NOT inject re_dispatch_hint: {tc}"
        );

        emit(&stdin, json!({"jsonrpc":"2.0","method":"ext.shutdown"}));
        assert!(server.0.wait().unwrap().success());
        host.join().unwrap();
    }

    // Part B: Granted Helper -> transient/forbidden/non-session errors (null, no hint) vs explicit session terminal errors (false, hint) vs live (true, no hint).
    {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ledger_granted_tristate");
        let u_t1 = "62000000000000000000000000000001";
        let u_t2 = "62000000000000000000000000000002";
        let u_c1 = "62000000000000000000000000000003";
        let u_c2 = "62000000000000000000000000000004";
        let u_l1 = "62000000000000000000000000000005";
        let u_l2 = "62000000000000000000000000000006";
        let u_f1 = "62000000000000000000000000000007";
        let u_f2 = "62000000000000000000000000000008";
        let u_m1 = "62000000000000000000000000000009";
        let u_m2 = "6200000000000000000000000000000a";
        let u_e1 = "6200000000000000000000000000000b";
        let u_e2 = "6200000000000000000000000000000c";
        let u_n1 = "6200000000000000000000000000000d";
        let u_n2 = "6200000000000000000000000000000e";
        let u_r1 = "6200000000000000000000000000000f";
        let u_r2 = "62000000000000000000000000000010";
        {
            let db = Store::open(&path).unwrap();
            let specs = [
                (
                    u_t1,
                    u_t2,
                    "timeout-helper-sid",
                    "scout-timeout",
                    "h-msg-t",
                    "res-t",
                ),
                (
                    u_c1,
                    u_c2,
                    "closed-helper-sid",
                    "scout-closed",
                    "h-msg-c",
                    "res-c",
                ),
                (
                    u_l1,
                    u_l2,
                    "live-helper-sid",
                    "scout-live",
                    "h-msg-l",
                    "res-l",
                ),
                (
                    u_f1,
                    u_f2,
                    "forbidden-helper-sid",
                    "scout-forbidden",
                    "h-msg-f",
                    "res-f",
                ),
                (
                    u_m1,
                    u_m2,
                    "badfield-helper-sid",
                    "scout-badfield",
                    "h-msg-m",
                    "res-m",
                ),
                (
                    u_e1,
                    u_e2,
                    "evicted-helper-sid",
                    "scout-evicted",
                    "h-msg-e",
                    "res-e",
                ),
                (
                    u_n1,
                    u_n2,
                    "notfound-helper-sid",
                    "scout-notfound",
                    "h-msg-n",
                    "res-n",
                ),
                (
                    u_r1,
                    u_r2,
                    "resnotfound-helper-sid",
                    "scout-resnotfound",
                    "h-msg-r",
                    "res-r",
                ),
            ];
            for (idx, (u1, _u2, sid, member, hmid, res_id)) in specs.into_iter().enumerate() {
                let turn_a = |call: &str| {
                    json!({
                        "host_id": "host",
                        "agent_id": "router",
                        "session_id": "router-session",
                        "turn_id": format!("turn-seed-{idx}"),
                        "call_id": call
                    })
                };
                db.submit(u1, &format!("Initial query {idx}")).unwrap();
                db.claim(&turn_a("claim"), 8).unwrap();
                db.link_helper(
                    sid,
                    HELPER,
                    hmid,
                    member,
                    &db.source(&turn_a("link"), u1).unwrap(),
                )
                .unwrap();
                let rid = format!("helper-{res_id}");
                db.enqueue_helper(&rid, &format!("result {idx}"), u1)
                    .unwrap();
                db.helper_returned(sid, res_id).unwrap();
                db.reply(
                    &turn_a("rep"),
                    u1,
                    &format!("Reply {idx}"),
                    "answer",
                    None,
                    None,
                    None,
                )
                .unwrap();
                db.finish(&turn_a("fin"), u1).unwrap();

                let turn_b = |call: &str| {
                    json!({
                        "host_id": "host",
                        "agent_id": "router",
                        "session_id": "router-session",
                        "turn_id": format!("turn-seed-rep-{idx}"),
                        "call_id": call
                    })
                };
                db.claim(&turn_b("claim-rep"), 8).unwrap();
                db.finish(&turn_b("fin-rep"), &format!("report-{rid}"))
                    .unwrap();
            }
            for (idx, (_u1, u2, sid, _member, _hmid, _res_id)) in specs.into_iter().enumerate() {
                db.submit_in_thread(
                    u2,
                    &format!("Follow-up query {idx}"),
                    Some(&format!("helper:{sid}")),
                )
                .unwrap();
            }
        }

        let (mut server, stdin, stdout) = launch(&path);
        let (tx, rx) = mpsc::channel();
        let (start, ready) = mpsc::channel();
        let responder = stdin.clone();
        let mut started = false;
        let host = thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let f: Value = serde_json::from_str(&line.unwrap()).unwrap();
                let Some(method) = f["method"].as_str() else {
                    tx.send(f).unwrap();
                    continue;
                };
                let p = &f["params"];
                let sid = p["target"]["session_id"].as_str().unwrap_or("");
                let agent = match sid {
                    "router-session" => "router",
                    "worker-session" => "worker",
                    _ => HELPER,
                };
                if sid == "timeout-helper-sid"
                    && matches!(method, "session.get" | "session.context")
                {
                    emit(
                        &responder,
                        json!({
                            "jsonrpc": "2.0",
                            "id": f["id"],
                            "error": {"code": -32000, "message": "temporary upstream timeout"}
                        }),
                    );
                    continue;
                }
                if sid == "closed-helper-sid" && matches!(method, "session.get" | "session.context")
                {
                    emit(
                        &responder,
                        json!({
                            "jsonrpc": "2.0",
                            "id": f["id"],
                            "error": {"code": -32000, "message": "session closed"}
                        }),
                    );
                    continue;
                }
                if sid == "forbidden-helper-sid"
                    && matches!(method, "session.get" | "session.context")
                {
                    emit(
                        &responder,
                        json!({
                            "jsonrpc": "2.0",
                            "id": f["id"],
                            "error": {"code": 1004, "message": "forbidden: helper scope missing"}
                        }),
                    );
                    continue;
                }
                if sid == "badfield-helper-sid"
                    && matches!(method, "session.get" | "session.context")
                {
                    emit(
                        &responder,
                        json!({
                            "jsonrpc": "2.0",
                            "id": f["id"],
                            "error": {"code": -32000, "message": "required field missing"}
                        }),
                    );
                    continue;
                }
                if sid == "evicted-helper-sid"
                    && matches!(method, "session.get" | "session.context")
                {
                    emit(
                        &responder,
                        json!({
                            "jsonrpc": "2.0",
                            "id": f["id"],
                            "error": {"code": -32000, "message": "session evicted"}
                        }),
                    );
                    continue;
                }
                if sid == "notfound-helper-sid"
                    && matches!(method, "session.get" | "session.context")
                {
                    emit(
                        &responder,
                        json!({
                            "jsonrpc": "2.0",
                            "id": f["id"],
                            "error": {"code": -32000, "message": "session not found"}
                        }),
                    );
                    continue;
                }
                if sid == "resnotfound-helper-sid"
                    && matches!(method, "session.get" | "session.context")
                {
                    emit(
                        &responder,
                        json!({
                            "jsonrpc": "2.0",
                            "id": f["id"],
                            "error": {"code": -32000, "message": "resource not found"}
                        }),
                    );
                    continue;
                }
                let mut result =
                    json!({"host_id":"host","agent_id":agent,"session_id":sid,"data":{}});
                match method {
                    "session.get" => {
                        result = json!({
                            "id": sid,
                            "agent_id": agent,
                            "mode": if agent == HELPER { "memory" } else { "persistent" },
                            "status": "idle",
                            "origin": {"kind": "user"},
                            "config": {"source": "native", "web_search": "off"},
                            "binding_revision": 1
                        });
                    }
                    "session.context" => {
                        result["data"] =
                            json!({"occupancy":{"used_tokens":42,"window_tokens":1000}});
                    }
                    "session.state" => {
                        result["data"] =
                            json!({"status":"idle","active_turn_id":null,"binding_revision":1});
                    }
                    "message.send" => {
                        result["message_id"] = p["message_id"].clone();
                        result["result"] = json!({"delivery": "accepted"});
                    }
                    "session.history.read" => {
                        result["data"] = json!({"items": [], "next_cursor": null});
                    }
                    "agent.get" => {
                        let aid = p["target"]["agent_id"].as_str().unwrap_or("");
                        result = json!({
                            "id": aid,
                            "host_id": "host",
                            "name": aid,
                            "config": {"session_defaults": {"model": "default", "reasoning": "auto"}}
                        });
                    }
                    "events.subscribe" => {
                        let sub_agent = p["scope"]["agent_id"].as_str().unwrap();
                        let initial = if sub_agent == "router" {
                            json!([{
                                "host_id": "host",
                                "agent_id": "router",
                                "session_id": "router-session",
                                "kind": "session.state",
                                "data": {"status": "idle", "active_turn_id": null}
                            }])
                        } else {
                            json!([])
                        };
                        result = json!({"subscription_id": sub_agent, "initial_states": initial});
                        if !started && sub_agent == "router" {
                            start.send(()).unwrap();
                            started = true;
                        }
                    }
                    _ => panic!("unexpected method {method}"),
                }
                emit(
                    &responder,
                    json!({"jsonrpc":"2.0","id":f["id"],"result":result}),
                );
            }
        });

        emit(
            &stdin,
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "ext.initialize",
                "params": {
                    "ext_protocol_version": 4,
                    "host_capabilities": ["automation"],
                    "extension_id": "superagent",
                    "grants": ["tools", "automation", "hooks.before_toolcall"],
                    "settings": {
                        "router_agent": "router",
                        "worker_agents": ["worker"],
                        "helper_agent": HELPER,
                        "router_session": "router-session",
                        "chat_enabled": true
                    }
                }
            }),
        );
        assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
        emit(
            &stdin,
            json!({
                "jsonrpc": "2.0",
                "method": "ext.host_ready",
                "params": {
                    "host_id": "host",
                    "automation": {
                        "id": "superagent",
                        "agents": ["router", "worker", HELPER],
                        "permissions": {"allow_message_events": false}
                    }
                }
            }),
        );
        ready.recv_timeout(TIMEOUT).unwrap();
        let client = ChatClient::new(&path);
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if let Ok(st) = client.status()
                && st["scheduler_ready"] == true
            {
                break;
            }
            assert!(Instant::now() < deadline, "server did not become ready");
            thread::sleep(Duration::from_millis(20));
        }

        emit(
            &stdin,
            json!({
                "jsonrpc": "2.0",
                "id": 21,
                "method": "tools.call",
                "params": {
                    "context": {
                        "host_id": "host",
                        "agent_id": "router",
                        "session_id": "router-session",
                        "turn_id": "turn-tristate-claim"
                    },
                    "name": "superagent_inbox",
                    "call_id": "call-claim-tristate",
                    "arguments": {"action": "claim", "limit": 8}
                }
            }),
        );
        let claim_resp = rx.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(claim_resp["id"], 21);
        assert_eq!(claim_resp["result"]["status"], "completed");
        let claim_out: Value =
            serde_json::from_str(claim_resp["result"]["output"].as_str().unwrap()).unwrap();
        let items = claim_out["items"].as_array().unwrap();

        // 1. Transient timeout -> session_live: null, NO re_dispatch_hint.
        let t_item = items
            .iter()
            .find(|i| i["id"] == u_t2)
            .expect("u_t2 claimed");
        let t_tc = &t_item["thread_context"];
        assert!(t_tc["previous_helper"]["session_live"].is_null());
        assert!(t_tc["previous_helper"]["live"].is_null());
        assert!(
            t_tc.get("re_dispatch_hint").is_none(),
            "transient timeout must NOT inject re_dispatch_hint: {t_tc}"
        );

        // 2. Explicit closed -> session_live: false, WITH re_dispatch_hint.
        let c_item = items
            .iter()
            .find(|i| i["id"] == u_c2)
            .expect("u_c2 claimed");
        let c_tc = &c_item["thread_context"];
        assert_eq!(c_tc["previous_helper"]["session_live"], false);
        assert_eq!(c_tc["previous_helper"]["live"], false);
        assert!(
            c_tc["re_dispatch_hint"]
                .as_str()
                .unwrap()
                .contains("prior_summary")
        );

        // 3. Live -> session_live: true, NO re_dispatch_hint.
        let l_item = items
            .iter()
            .find(|i| i["id"] == u_l2)
            .expect("u_l2 claimed");
        let l_tc = &l_item["thread_context"];
        assert_eq!(l_tc["previous_helper"]["session_live"], true);
        assert_eq!(l_tc["previous_helper"]["live"], true);
        assert!(l_tc.get("re_dispatch_hint").is_none());

        // 4. 1004 forbidden with "missing" text -> session_live: null, NO re_dispatch_hint.
        let f_item = items
            .iter()
            .find(|i| i["id"] == u_f2)
            .expect("u_f2 claimed");
        let f_tc = &f_item["thread_context"];
        assert!(f_tc["previous_helper"]["session_live"].is_null());
        assert!(f_tc["previous_helper"]["live"].is_null());
        assert!(
            f_tc.get("re_dispatch_hint").is_none(),
            "1004 forbidden error must NOT inject re_dispatch_hint: {f_tc}"
        );

        // 5. Generic non-session "required field missing" -> session_live: null, NO re_dispatch_hint.
        let m_item = items
            .iter()
            .find(|i| i["id"] == u_m2)
            .expect("u_m2 claimed");
        let m_tc = &m_item["thread_context"];
        assert!(m_tc["previous_helper"]["session_live"].is_null());
        assert!(m_tc["previous_helper"]["live"].is_null());
        assert!(
            m_tc.get("re_dispatch_hint").is_none(),
            "non-session missing field error must NOT inject re_dispatch_hint: {m_tc}"
        );

        // 6. Explicit session evicted -> session_live: false, WITH re_dispatch_hint.
        let e_item = items
            .iter()
            .find(|i| i["id"] == u_e2)
            .expect("u_e2 claimed");
        let e_tc = &e_item["thread_context"];
        assert_eq!(e_tc["previous_helper"]["session_live"], false);
        assert_eq!(e_tc["previous_helper"]["live"], false);
        assert!(
            e_tc["re_dispatch_hint"]
                .as_str()
                .unwrap()
                .contains("prior_summary")
        );

        // 7. Explicit session not found -> session_live: false, WITH re_dispatch_hint.
        let n_item = items
            .iter()
            .find(|i| i["id"] == u_n2)
            .expect("u_n2 claimed");
        let n_tc = &n_item["thread_context"];
        assert_eq!(n_tc["previous_helper"]["session_live"], false);
        assert_eq!(n_tc["previous_helper"]["live"], false);
        assert!(
            n_tc["re_dispatch_hint"]
                .as_str()
                .unwrap()
                .contains("prior_summary")
        );

        // 8. Generic non-session "resource not found" -> session_live: null, NO re_dispatch_hint.
        let r_item = items
            .iter()
            .find(|i| i["id"] == u_r2)
            .expect("u_r2 claimed");
        let r_tc = &r_item["thread_context"];
        assert!(r_tc["previous_helper"]["session_live"].is_null());
        assert!(r_tc["previous_helper"]["live"].is_null());
        assert!(
            r_tc.get("re_dispatch_hint").is_none(),
            "generic resource not found must NOT inject re_dispatch_hint: {r_tc}"
        );

        // Status reflects honest tri-state across all 8 helpers.
        let st = client.status().unwrap();
        let helpers = st["helpers"].as_array().unwrap();
        let timeout_row = helpers
            .iter()
            .find(|h| h["session_id"] == "timeout-helper-sid")
            .expect("timeout helper row");
        assert!(timeout_row["session_live"].is_null());
        assert!(timeout_row["context_error"].as_str().is_some());

        let closed_row = helpers
            .iter()
            .find(|h| h["session_id"] == "closed-helper-sid")
            .expect("closed helper row");
        assert_eq!(closed_row["session_live"], false);

        let live_row = helpers
            .iter()
            .find(|h| h["session_id"] == "live-helper-sid")
            .expect("live helper row");
        assert_eq!(live_row["session_live"], true);

        let forbidden_row = helpers
            .iter()
            .find(|h| h["session_id"] == "forbidden-helper-sid")
            .expect("forbidden helper row");
        assert!(forbidden_row["session_live"].is_null());

        let badfield_row = helpers
            .iter()
            .find(|h| h["session_id"] == "badfield-helper-sid")
            .expect("badfield helper row");
        assert!(badfield_row["session_live"].is_null());

        let evicted_row = helpers
            .iter()
            .find(|h| h["session_id"] == "evicted-helper-sid")
            .expect("evicted helper row");
        assert_eq!(evicted_row["session_live"], false);

        let notfound_row = helpers
            .iter()
            .find(|h| h["session_id"] == "notfound-helper-sid")
            .expect("notfound helper row");
        assert_eq!(notfound_row["session_live"], false);

        let resnotfound_row = helpers
            .iter()
            .find(|h| h["session_id"] == "resnotfound-helper-sid")
            .expect("resnotfound helper row");
        assert!(resnotfound_row["session_live"].is_null());

        emit(&stdin, json!({"jsonrpc":"2.0","method":"ext.shutdown"}));
        assert!(server.0.wait().unwrap().success());
        host.join().unwrap();
    }
}

#[test]
fn v9_host_fault_decoding_cross_incarnation_and_agent_metadata_drift() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger");
    let u_old = "94000000000000000000000000000001";
    let u_old_2 = "94000000000000000000000000000002";
    let u_forb = "94000000000000000000000000000003";
    let u_forb_2 = "94000000000000000000000000000004";
    let u_2202 = "94000000000000000000000000000005";
    let u_2202_2 = "94000000000000000000000000000006";
    let u_3101 = "94000000000000000000000000000007";
    let u_3101_2 = "94000000000000000000000000000008";

    {
        let db = Store::open(&path).unwrap();
        db.bind_router("router-session").unwrap();
        let cases = [
            (u_old, u_old_2, "old-inc-helper", "old-scout", "inc-old"),
            (u_forb, u_forb_2, "forb-helper", "forb-scout", "inc-new"),
            (u_2202, u_2202_2, "notfound-2202", "nf-scout", "inc-new"),
            (u_3101, u_3101_2, "closed-3101", "cl-scout", "inc-new"),
        ];
        for (idx, (u1, _u2, sid, member, inc)) in cases.into_iter().enumerate() {
            let turn_id = format!("t-seed-{idx}");
            let tc = |call: &str| json!({"host_id":"host","host_incarnation":inc,"agent_id":"router","session_id":"router-session","turn_id":turn_id,"call_id":call});
            db.submit(u1, &format!("first {idx}")).unwrap();
            db.claim(&tc("claim"), 8).unwrap();
            db.link_helper(
                sid,
                HELPER,
                &format!("hm-{idx}"),
                member,
                &db.source(&tc("link"), u1).unwrap(),
            )
            .unwrap();
            db.with_db(|c| {
                c.execute(
                    "UPDATE chat_helpers SET host_incarnation=?1 WHERE session_id=?2",
                    [inc, sid],
                )
                .map_err(|e| e.to_string())
            })
            .unwrap();
            db.enqueue_helper(&format!("helper-r-{idx}"), "prior ok", u1)
                .unwrap();
            db.helper_returned(sid, &format!("r-{idx}")).unwrap();
            db.reply(&tc("rep"), u1, "done", "answer", None, None, None)
                .unwrap();
            db.finish(&tc("fin"), u1).unwrap();
            let t_rep = format!("t-rep-{idx}");
            let rc = |call: &str| json!({"host_id":"host","host_incarnation":inc,"agent_id":"router","session_id":"router-session","turn_id":t_rep,"call_id":call});
            db.claim(&rc("claim"), 8).unwrap();
            db.finish(&rc("fin"), &format!("report-helper-r-{idx}"))
                .unwrap();
        }
        for (idx, (_u1, u2, sid, _member, _inc)) in cases.into_iter().enumerate() {
            db.submit_in_thread(u2, &format!("follow {idx}"), Some(&format!("helper:{sid}")))
                .unwrap();
        }
    }

    let (mut server, stdin, stdout) = launch(&path);
    let (tx, rx) = mpsc::channel();
    let (start, ready) = mpsc::channel();
    let responder = stdin.clone();
    let old_inc_probed = Arc::new(AtomicBool::new(false));
    let old_inc_probed_host = old_inc_probed.clone();
    let host = thread::spawn(move || {
        let mut started = false;
        for line in BufReader::new(stdout).lines() {
            let f: Value = serde_json::from_str(&line.unwrap()).unwrap();
            let Some(method) = f["method"].as_str() else {
                tx.send(f).unwrap();
                continue;
            };
            let p = &f["params"];
            let sid = p["target"]["session_id"].as_str().unwrap_or("");
            let agent = match sid {
                "router-session" => "router",
                "worker-session" => "worker",
                _ => HELPER,
            };
            if sid == "old-inc-helper" && method == "session.get" {
                old_inc_probed_host.store(true, Ordering::Release);
            }
            if sid == "forb-helper" && matches!(method, "session.get" | "session.context") {
                emit(
                    &responder,
                    json!({
                        "jsonrpc": "2.0",
                        "id": f["id"],
                        "error": {
                            "code": -32000,
                            "message": "Business operation failed",
                            "data": {"code": 1004, "type": "HOST_ACCESS_FORBIDDEN", "message": "not allowed"}
                        }
                    }),
                );
                continue;
            }
            if sid == "notfound-2202" && matches!(method, "session.get" | "session.context") {
                emit(
                    &responder,
                    json!({
                        "jsonrpc": "2.0",
                        "id": f["id"],
                        "error": {
                            "code": -32000,
                            "message": "Business operation failed",
                            "data": {"code": 2202, "type": "AGENT_SESSION_NOT_FOUND", "message": "missing"}
                        }
                    }),
                );
                continue;
            }
            if sid == "closed-3101" && matches!(method, "session.get" | "session.context") {
                emit(
                    &responder,
                    json!({
                        "jsonrpc": "2.0",
                        "id": f["id"],
                        "error": {
                            "code": -32000,
                            "message": "Business operation failed",
                            "data": {"code": 3101, "type": "SESSION_LIFECYCLE_CLOSED", "message": "closed"}
                        }
                    }),
                );
                continue;
            }
            let mut result = json!({"host_id":"host","agent_id":agent,"session_id":sid,"data":{}});
            match method {
                "agent.get" => {
                    let aid = p["target"]["agent_id"].as_str().unwrap_or("");
                    let name = match aid {
                        "router" => "Coordinator",
                        "worker" => "Builder",
                        _ => "Researcher",
                    };
                    result = json!({
                        "id": aid,
                        "host_id": "host",
                        "name": name,
                        "config": {
                            "session_defaults": {
                                "model": "gpt-5.4",
                                "reasoning": "high"
                            }
                        }
                    });
                }
                "session.get" => {
                    result = json!({
                        "id": sid,
                        "agent_id": agent,
                        "mode": if agent == HELPER { "memory" } else { "persistent" },
                        "status": "idle",
                        "origin": {"kind": "user"},
                        "config": {"source": "native", "web_search": "off", "model": "gpt-4.1", "reasoning": "low"},
                        "binding_revision": 1
                    });
                }
                "session.context" => {
                    result["data"] = json!({
                        "model": "gpt-4.1",
                        "reasoning": "low",
                        "occupancy": {"used_tokens": 100, "window_tokens": 8000}
                    });
                }
                "session.state" => {
                    result["data"] =
                        json!({"status":"idle","active_turn_id":null,"binding_revision":1});
                }
                "session.history.read" => {
                    result["data"] = json!({"items": [], "next_cursor": null});
                }
                "message.send" => {
                    result["message_id"] = p["message_id"].clone();
                    result["result"] = json!({"delivery": "accepted"});
                }
                "events.subscribe" => {
                    let sub_agent = p["scope"]["agent_id"].as_str().unwrap();
                    let initial = if sub_agent == "router" {
                        json!([{
                            "host_id": "host",
                            "agent_id": "router",
                            "session_id": "router-session",
                            "kind": "session.state",
                            "data": {"status": "idle", "active_turn_id": null}
                        }])
                    } else {
                        json!([])
                    };
                    result = json!({"subscription_id": sub_agent, "initial_states": initial});
                    if !started && sub_agent == "router" {
                        start.send(()).unwrap();
                        started = true;
                    }
                }
                _ => panic!("unexpected method {method}"),
            }
            emit(
                &responder,
                json!({"jsonrpc":"2.0","id":f["id"],"result":result}),
            );
        }
    });

    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "ext.initialize",
            "params": {
                "ext_protocol_version": 4,
                "host_capabilities": ["automation"],
                "extension_id": "superagent",
                "grants": ["tools", "automation", "hooks.before_toolcall"],
                "settings": {
                    "router_agent": "router",
                    "router_session": "router-session",
                    "worker_agents": ["worker"],
                    "chat_enabled": true,
                    "helper_agent": HELPER
                }
            }
        }),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "ext.host_ready",
            "params": {
                "host_id": "host",
                "host_incarnation": "inc-new",
                "automation": {
                    "id": "superagent",
                    "enabled": true,
                    "agents": ["router", "worker", HELPER],
                    "permissions": {"allow_message_events": false}
                }
            }
        }),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    ready.recv_timeout(TIMEOUT).unwrap();

    let client = ChatClient::new(&path);
    let st = client.status().unwrap();
    assert_eq!(st["agent_names"]["router"], "Coordinator");
    assert_eq!(st["agent_names"]["worker"], "Builder");
    assert_eq!(st["agent_names"][HELPER], "Researcher");
    assert_eq!(st["router_config_drift"]["configured_model"], "gpt-5.4");
    assert_eq!(st["router_config_drift"]["configured_reasoning"], "high");
    assert_eq!(st["router_config_drift"]["session_model"], "gpt-4.1");
    assert_eq!(st["router_config_drift"]["session_reasoning"], "low");
    let old_row = st["helpers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|h| h["session_id"] == "old-inc-helper")
        .expect("old-inc-helper in status");
    assert_eq!(old_row["session_live"], false);

    // Claim all 4 follow-ups and verify liveness + re_dispatch_hint!
    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 20,
            "method": "tools.call",
            "params": {
                "context": {"host_id": "host", "agent_id": "router", "session_id": "router-session", "turn_id": "turn-v9"},
                "name": "superagent_inbox",
                "call_id": "claim-v9",
                "arguments": {"action": "claim"}
            }
        }),
    );
    let resp = rx.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(resp["result"]["status"], "completed");
    let claimed: Value = serde_json::from_str(resp["result"]["output"].as_str().unwrap()).unwrap();
    let items = claimed["items"].as_array().unwrap();

    // 1. Cross host_incarnation -> deterministic session_live=false + re_dispatch_hint, NO session.get probe!
    let old_tc = &items.iter().find(|i| i["id"] == u_old_2).unwrap()["thread_context"];
    assert_eq!(old_tc["previous_helper"]["session_live"], false);
    assert!(old_tc["re_dispatch_hint"].is_string());
    assert!(!old_inc_probed.load(Ordering::Acquire));

    // 2. Real Host -32000 / 1004 HOST_ACCESS_FORBIDDEN -> session_live=null, NO hint
    let forb_tc = &items.iter().find(|i| i["id"] == u_forb_2).unwrap()["thread_context"];
    assert!(forb_tc["previous_helper"]["session_live"].is_null());
    assert!(forb_tc.get("re_dispatch_hint").is_none());

    // 3. Real Host -32000 / 2202 AGENT_SESSION_NOT_FOUND -> session_live=false + hint
    let nf_tc = &items.iter().find(|i| i["id"] == u_2202_2).unwrap()["thread_context"];
    assert_eq!(nf_tc["previous_helper"]["session_live"], false);
    assert!(nf_tc["re_dispatch_hint"].is_string());

    // 4. Real Host -32000 / 3101 SESSION_LIFECYCLE_CLOSED -> session_live=false + hint
    let cl_tc = &items.iter().find(|i| i["id"] == u_3101_2).unwrap()["thread_context"];
    assert_eq!(cl_tc["previous_helper"]["session_live"], false);
    assert!(cl_tc["re_dispatch_hint"].is_string());

    // deliver_helper on real -32000 / 1004 HOST_ACCESS_FORBIDDEN must automatically fall back to via_router!
    let via = client
        .send_agent(
            "helper",
            "forb-helper",
            "940000000000000000000000000000ff",
            "follow up via router",
        )
        .unwrap();
    assert_eq!(via["delivery"], "via_router");

    emit(&stdin, json!({"jsonrpc":"2.0","method":"ext.shutdown"}));
    assert!(server.0.wait().unwrap().success());
    host.join().unwrap();
}

#[test]
fn v9_helper_send_auto_bind_manual_link_inspect_gate_reply_finish_and_slim_claim() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger");
    let u1 = "95000000000000000000000000000001";
    let u2 = "95000000000000000000000000000002";
    let u3 = "95000000000000000000000000000003";
    let u4 = "95000000000000000000000000000004";

    let history_items: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let history_host = history_items.clone();
    let active_turn: Arc<Mutex<Value>> = Arc::new(Mutex::new(Value::Null));
    let active_turn_host = active_turn.clone();

    let (mut server, stdin, stdout) = launch(&path);
    let (tx, rx) = mpsc::channel();
    let (start, ready) = mpsc::channel();
    let responder = stdin.clone();
    let host = thread::spawn(move || {
        let mut started = false;
        for line in BufReader::new(stdout).lines() {
            let f: Value = serde_json::from_str(&line.unwrap()).unwrap();
            let Some(method) = f["method"].as_str() else {
                tx.send(f).unwrap();
                continue;
            };
            let p = &f["params"];
            let sid = p["target"]["session_id"].as_str().unwrap_or("");
            let agent = match sid {
                "router-session" => "router",
                "worker-session" => "worker",
                _ => HELPER,
            };
            let mut result = json!({"host_id":"host","agent_id":agent,"session_id":sid,"data":{}});
            match method {
                "agent.get" => {
                    let aid = p["target"]["agent_id"].as_str().unwrap_or("");
                    result = json!({
                        "id": aid,
                        "host_id": "host",
                        "name": aid,
                        "config": {"session_defaults": {"model": "default", "reasoning": "auto"}}
                    });
                }
                "session.get" => {
                    result = json!({
                        "id": sid,
                        "agent_id": agent,
                        "mode": if agent == HELPER { "memory" } else { "persistent" },
                        "status": "idle",
                        "origin": {"kind": "user"},
                        "config": {"source": "native", "web_search": "off"},
                        "binding_revision": 1
                    });
                }
                "session.context" => {
                    result["data"] = json!({"occupancy":{"used_tokens":10,"window_tokens":1000}});
                }
                "session.state" => {
                    let cur = active_turn_host.lock().unwrap().clone();
                    let st = if cur.is_string() { "running" } else { "idle" };
                    result["data"] =
                        json!({"status": st, "active_turn_id": cur, "binding_revision": 1});
                }
                "session.history.read" => {
                    let items = if sid == "router-session" {
                        history_host.lock().unwrap().clone()
                    } else {
                        vec![]
                    };
                    result["data"] = json!({"items": items, "next_cursor": null});
                }
                "message.send" => {
                    result["message_id"] = p["message_id"].clone();
                    result["result"] = json!({"delivery": "accepted"});
                }
                "events.subscribe" => {
                    let sub_agent = p["scope"]["agent_id"].as_str().unwrap();
                    result = json!({"subscription_id": sub_agent, "initial_states": []});
                    if !started && sub_agent == "router" {
                        start.send(()).unwrap();
                        started = true;
                    }
                }
                _ => panic!("unexpected method {method}"),
            }
            emit(
                &responder,
                json!({"jsonrpc":"2.0","id":f["id"],"result":result}),
            );
        }
    });

    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "ext.initialize",
            "params": {
                "ext_protocol_version": 4,
                "host_capabilities": ["automation"],
                "extension_id": "superagent",
                "grants": ["tools", "automation", "hooks.before_toolcall"],
                "settings": {
                    "router_agent": "router",
                    "router_session": "router-session",
                    "worker_agents": ["worker"],
                    "chat_enabled": true,
                    "helper_agent": HELPER
                }
            }
        }),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "ext.host_ready",
            "params": {
                "host_id": "host",
                "host_incarnation": "inc-v9",
                "automation": {
                    "id": "superagent",
                    "enabled": true,
                    "agents": ["router", "worker", HELPER],
                    "permissions": {"allow_message_events": false}
                }
            }
        }),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    ready.recv_timeout(TIMEOUT).unwrap();

    let call_tool = |id: u64, turn_id: &str, name: &str, call_id: &str, args: Value| -> Value {
        *active_turn.lock().unwrap() = json!(turn_id);
        emit(
            &stdin,
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools.call",
                "params": {
                    "context": {"host_id": "host", "agent_id": "router", "session_id": "router-session", "turn_id": turn_id},
                    "name": name,
                    "call_id": call_id,
                    "arguments": args
                }
            }),
        );
        let r = rx.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(r["result"]["status"], "completed", "{r}");
        serde_json::from_str(r["result"]["output"].as_str().unwrap()).unwrap()
    };

    // 1. Gate must allow agent(action="inspect") when target is omitted!
    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "hook.before_toolcall",
            "params": {
                "hook_id": "superagent-router-policy",
                "host_id": "host",
                "agent_id": "router",
                "session_id": "router-session",
                "turn_id": "t1",
                "tool_call_id": "tc-inspect",
                "source": "native",
                "tool_name": "agent",
                "arguments": {"action": "inspect"}
            }
        }),
    );
    assert_eq!(
        rx.recv_timeout(TIMEOUT).unwrap()["result"]["decision"],
        "allow"
    );

    // 2. superagent_reply(finish=true) atomically replies and finishes u1 in one step!
    let client = ChatClient::new(&path);
    client.submit(u1, "Quick greeting").unwrap();
    let c1 = call_tool(
        11,
        "t1",
        "superagent_inbox",
        "c1",
        json!({"action": "claim"}),
    );
    assert_eq!(c1["items"][0]["id"], u1);
    let r1 = call_tool(
        12,
        "t1",
        "superagent_reply",
        "r1",
        json!({"kind":"answer","reply_to": u1, "text": "Hello!", "finish": true}),
    );
    assert_eq!(r1["finished"], true);
    assert_eq!(r1["remaining_pending"], 0);
    let db = Store::open(&path).unwrap();
    assert_eq!(db.chat_get(u1).unwrap()["state"], "handled");

    // 3. Auto-bind path: Router dispatches agent(create) for u2 WITHOUT link_helper, then agent(send) for u3 WITHOUT link_helper!
    client.submit(u2, "Initial helper research").unwrap();
    client.submit(u3, "Follow up same helper").unwrap();
    let c2 = call_tool(
        13,
        "t2",
        "superagent_inbox",
        "c2",
        json!({"action": "claim"}),
    );
    assert_eq!(c2["items"].as_array().unwrap().len(), 2);
    call_tool(
        14,
        "t2",
        "superagent_reply",
        "r2",
        json!({"kind":"answer","reply_to": u2, "text": "Dispatched scout", "finish": true}),
    );
    call_tool(
        15,
        "t2",
        "superagent_reply",
        "r3",
        json!({"kind":"answer","reply_to": u3, "text": "Sent follow-up to scout", "finish": true}),
    );

    let long_followup_answer = format!("Follow-up detailed report: {}", "Z".repeat(500));
    {
        let mut hist = history_items.lock().unwrap();
        // Chronological order (backward reader iterates in reverse!)
        hist.push(json!({
            "position": 1,
            "turn_id": "t2",
            "kind": "assistant",
            "response": {
                "content": [{
                    "type": "tool_call",
                    "data": {
                        "tool_call_id": "tc-create",
                        "name": "agent",
                        "arguments": {
                            "action": "create",
                            "agent": HELPER,
                            "member": "scout",
                            "mode": "memory",
                            "allow_delegation": false,
                            "text": format!("Superagent helper {u2}\nCheck API")
                        }
                    }
                }]
            }
        }));
        hist.push(json!({
            "position": 2,
            "turn_id": "t2",
            "kind": "tool_result",
            "name": "agent",
            "tool_call_id": "tc-create",
            "delegations": [{
                "origin": {"turn_id": "t2", "tool_call_id": "tc-create"},
                "child": {"session_id": "auto-h-1", "agent_id": HELPER},
                "name": "scout",
                "task_message_id": "task-create-1"
            }],
            "result": {
                "outcome": "success",
                "output": {
                    "content": json!({
                        "host_id": "host",
                        "host_incarnation": "inc-v9",
                        "agent_id": HELPER,
                        "session_id": "auto-h-1",
                        "message_id": "task-create-1",
                        "member": "scout",
                        "result": {"steps": {"session": {"status": "succeeded"}, "message": {"status": "succeeded"}}}
                    }).to_string()
                }
            }
        }));
        hist.push(json!({
            "position": 3,
            "turn_id": "t3",
            "kind": "user",
            "message_id": "res-create-1",
            "in_reply_to": "task-create-1",
            "text": "<delegation-result member=\"scout\">\nInitial finding ok\n</delegation-result>",
            "source": {"kind": "agent", "relation": "child", "message_kind": "result", "source": {"session_id": "auto-h-1", "agent_id": HELPER}}
        }));
        hist.push(json!({
            "position": 4,
            "turn_id": "t2",
            "kind": "assistant",
            "response": {
                "content": [{
                    "type": "tool_call",
                    "data": {
                        "tool_call_id": "tc-send",
                        "name": "agent",
                        "arguments": {
                            "action": "send",
                            "target": "scout",
                            "text": format!("Superagent helper {u3}\nDig deeper")
                        }
                    }
                }]
            }
        }));
        hist.push(json!({
            "position": 5,
            "turn_id": "t2",
            "kind": "tool_result",
            "name": "agent",
            "tool_call_id": "tc-send",
            "delegations": [{
                "origin": {"turn_id": "t2", "tool_call_id": "tc-send"},
                "child": {"session_id": "auto-h-1", "agent_id": HELPER},
                "name": "scout",
                "task_message_id": "task-send-2"
            }],
            "result": {
                "outcome": "success",
                "output": {
                    "content": json!({
                        "kind": "message.send",
                        "host_id": "host",
                        "agent_id": HELPER,
                        "session_id": "auto-h-1",
                        "message_id": "task-send-2",
                        "result": {"delivery": "accepted", "queue": "next-turn", "controller_revision": 2}
                    }).to_string()
                }
            }
        }));
        hist.push(json!({
            "position": 6,
            "turn_id": "t4",
            "kind": "user",
            "message_id": "res-send-2",
            "in_reply_to": "task-send-2",
            "text": long_followup_answer,
            "source": {"kind": "agent", "relation": "child", "message_kind": "result", "source": {"session_id": "auto-h-1", "agent_id": HELPER}}
        }));
    }

    // Claim triggers force_scan -> auto-binds create & send and collects BOTH results!
    let c_res = call_tool(
        16,
        "t5",
        "superagent_inbox",
        "c5",
        json!({"action": "claim"}),
    );
    let res_items = c_res["items"].as_array().unwrap();
    assert_eq!(
        res_items.len(),
        2,
        "both initial and send results must be collected: {c_res}"
    );
    assert_eq!(res_items[0]["id"], "report-helper-res-create-1");
    assert_eq!(res_items[0]["reply_to"], u2);
    assert_eq!(res_items[1]["id"], "report-helper-res-send-2");
    assert_eq!(res_items[1]["reply_to"], u3);
    assert_eq!(res_items[1]["full_in_native_delegation_result"], true);
    assert_eq!(res_items[1]["text"].as_str().unwrap().chars().count(), 401);
    assert_eq!(db.get_helper("auto-h-1").unwrap()["state"], "returned");
    assert_eq!(
        db.get_helper("auto-h-1").unwrap()["host_incarnation"],
        "inc-v9"
    );

    // Finish both report events via superagent_reply(finish=true)
    call_tool(
        17,
        "t5",
        "superagent_reply",
        "r-res-1",
        json!({"kind":"answer","reply_to": "report-helper-res-create-1", "report_id": "helper-res-create-1", "text": "Initial done", "finish": true}),
    );
    call_tool(
        18,
        "t5",
        "superagent_reply",
        "r-res-2",
        json!({"kind":"answer","reply_to": u3, "report_id": "helper-res-send-2", "text": "Follow-up done", "finish": true}),
    );
    assert_eq!(
        db.chat_get("report-helper-res-create-1").unwrap()["state"],
        "handled"
    );
    assert_eq!(
        db.chat_get("report-helper-res-send-2").unwrap()["state"],
        "handled"
    );

    // 4. Manual link_helper for agent(send) path!
    client.submit(u4, "Manual link send follow-up").unwrap();
    call_tool(
        19,
        "t6",
        "superagent_inbox",
        "c6",
        json!({"action": "claim"}),
    );
    {
        let mut hist = history_items.lock().unwrap();
        hist.push(json!({
            "position": 7,
            "turn_id": "t6",
            "kind": "assistant",
            "response": {
                "content": [{
                    "type": "tool_call",
                    "data": {
                        "tool_call_id": "tc-send-manual",
                        "name": "agent",
                        "arguments": {
                            "action": "send",
                            "target": "scout",
                            "text": format!("Superagent helper {u4}\nManual link test")
                        }
                    }
                }]
            }
        }));
        hist.push(json!({
            "position": 8,
            "turn_id": "t6",
            "kind": "tool_result",
            "name": "agent",
            "tool_call_id": "tc-send-manual",
            "delegations": [{
                "origin": {"turn_id": "t6", "tool_call_id": "tc-send-manual"},
                "child": {"session_id": "auto-h-1", "agent_id": HELPER},
                "name": "scout",
                "task_message_id": "task-send-manual-3"
            }],
            "result": {
                "outcome": "success",
                "output": {
                    "content": json!({
                        "kind": "message.send",
                        "host_id": "host",
                        "agent_id": HELPER,
                        "session_id": "auto-h-1",
                        "message_id": "task-send-manual-3",
                        "result": {"delivery": "accepted", "queue": "next-turn", "controller_revision": 3}
                    }).to_string()
                }
            }
        }));
    }
    let linked = call_tool(
        20,
        "t6",
        "superagent_inbox",
        "link-send",
        json!({
            "action": "link_helper",
            "source_message_id": u4,
            "helper_session_id": "auto-h-1",
            "helper_message_id": "task-send-manual-3"
        }),
    );
    assert_eq!(linked["state"], "dispatched");
    call_tool(
        21,
        "t6",
        "superagent_reply",
        "r4",
        json!({"kind":"answer","reply_to": u4, "text": "Sent manual follow-up", "finish": true}),
    );
    {
        let mut hist = history_items.lock().unwrap();
        hist.push(json!({
            "position": 9,
            "turn_id": "t7",
            "kind": "user",
            "message_id": "res-send-manual-3",
            "in_reply_to": "task-send-manual-3",
            "text": "Manual send reply",
            "source": {"kind": "agent", "relation": "child", "message_kind": "result", "source": {"session_id": "auto-h-1", "agent_id": HELPER}}
        }));
    }
    let c7 = call_tool(
        22,
        "t7",
        "superagent_inbox",
        "c7",
        json!({"action": "claim"}),
    );
    assert_eq!(c7["items"][0]["id"], "report-helper-res-send-manual-3");
    assert_eq!(c7["items"][0]["reply_to"], u4);
    assert_eq!(db.get_helper("auto-h-1").unwrap()["state"], "returned");

    emit(&stdin, json!({"jsonrpc":"2.0","method":"ext.shutdown"}));
    assert!(server.0.wait().unwrap().success());
    host.join().unwrap();
}

#[test]
fn v9_direct_worker_reply_capture_and_per_run_turn_inspector() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger");
    let u1 = "96000000000000000000000000000001";
    let direct_mid = "960000000000000000000000000000dd";
    let task_id;
    {
        let db = Store::open(&path).unwrap();
        db.bind_router("router-session").unwrap();
        db.submit(u1, "Build search engine").unwrap();
        let tc = |call: &str| json!({"host_id":"host","host_incarnation":"inc-w","agent_id":"router","session_id":"router-session","turn_id":"rt-1","call_id":call});
        db.claim(&tc("claim"), 8).unwrap();
        let t = db
            .create_task(
                "Search",
                "Build search",
                &json!([]),
                "search",
                &db.source(&tc("t"), u1).unwrap(),
                "todo",
            )
            .unwrap();
        task_id = t["id"].as_str().unwrap().to_owned();
        let a = db
            .create_assignment(
                &task_id,
                "worker",
                &db.source(&tc("a"), u1).unwrap(),
                "build",
            )
            .unwrap();
        let aid = a["id"].as_str().unwrap();
        db.bind_assignment(aid, "w-sess-v9", None, None).unwrap();
        db.add_report(
            "w-sess-v9",
            "wt-1",
            "rep-1",
            "ready",
            "Search ready",
            &json!([]),
            None,
            &json!({"revision": 1, "source_message_id": u1}),
            true,
        )
        .unwrap();
        db.update_task(
            &task_id,
            &json!({"status": "done"}),
            &db.source(&tc("done"), u1).unwrap(),
        )
        .unwrap();
        db.reply(
            &tc("rep"),
            u1,
            "Search done",
            "answer",
            Some(&task_id),
            None,
            None,
        )
        .unwrap();
        db.finish(&tc("fin"), u1).unwrap();
    }

    let direct_req_id: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let direct_req_host = direct_req_id.clone();
    let (mut server, stdin, stdout) = launch(&path);
    let (tx, rx) = mpsc::channel();
    let (start, ready) = mpsc::channel();
    let responder = stdin.clone();
    let host = thread::spawn(move || {
        let mut started = false;
        for line in BufReader::new(stdout).lines() {
            let f: Value = serde_json::from_str(&line.unwrap()).unwrap();
            let Some(method) = f["method"].as_str() else {
                tx.send(f).unwrap();
                continue;
            };
            let p = &f["params"];
            let sid = p["target"]["session_id"].as_str().unwrap_or("");
            let agent = match sid {
                "router-session" => "router",
                "w-sess-v9" => "worker",
                _ => HELPER,
            };
            let mut result = json!({"host_id":"host","agent_id":agent,"session_id":sid,"data":{}});
            match method {
                "agent.get" => {
                    let aid = p["target"]["agent_id"].as_str().unwrap_or("");
                    result = json!({
                        "id": aid,
                        "host_id": "host",
                        "name": aid,
                        "config": {"session_defaults": {"model": "default", "reasoning": "auto"}}
                    });
                }
                "session.get" => {
                    result = json!({
                        "id": sid,
                        "agent_id": agent,
                        "mode": if agent == HELPER { "memory" } else { "persistent" },
                        "status": "idle",
                        "origin": {"kind": "user"},
                        "config": {"source": "native", "web_search": "off"},
                        "binding_revision": 1
                    });
                }
                "session.context" => {
                    result["data"] = json!({"occupancy":{"used_tokens":10,"window_tokens":1000}});
                }
                "session.state" => {
                    result["data"] =
                        json!({"status":"idle","active_turn_id":null,"binding_revision":1});
                }
                "message.send" => {
                    if sid == "w-sess-v9" {
                        *direct_req_host.lock().unwrap() =
                            p["message_id"].as_str().map(str::to_owned);
                    }
                    result["message_id"] = p["message_id"].clone();
                    result["result"] = json!({"delivery": "accepted"});
                }
                "session.history.read" => {
                    let items = if sid == "w-sess-v9" {
                        let mut v = vec![
                            json!({
                                "position": 0,
                                "turn_id": "wt-1",
                                "kind": "user",
                                "message_id": "orig-w-msg",
                                "text": "Build search",
                                "source": {"kind": "automation", "automation_id": "superagent"}
                            }),
                            json!({
                                "position": 1,
                                "turn_id": "wt-1",
                                "kind": "assistant",
                                "response": {"model": "m", "content": [{"type": "text", "data": "Built search"}]}
                            }),
                            json!({
                                "position": 2,
                                "turn_id": "wt-1",
                                "kind": "turn_finished",
                                "outcome": "completed"
                            }),
                        ];
                        if let Some(req_id) = direct_req_host.lock().unwrap().clone() {
                            v.push(json!({
                                "position": 3,
                                "turn_id": "wt-direct",
                                "kind": "user",
                                "message_id": req_id,
                                "text": "Check index size",
                                "source": {"kind": "automation", "automation_id": "superagent"}
                            }));
                            v.push(json!({
                                "position": 4,
                                "turn_id": "wt-direct",
                                "kind": "assistant",
                                "response": {"model": "m", "content": [{"type": "text", "data": "Direct worker reply ok"}]}
                            }));
                            v.push(json!({
                                "position": 5,
                                "turn_id": "wt-direct",
                                "kind": "turn_finished",
                                "outcome": "completed"
                            }));
                        }
                        v
                    } else {
                        vec![]
                    };
                    result["data"] = json!({"items": items, "next_cursor": null});
                }
                "events.subscribe" => {
                    let sub_agent = p["scope"]["agent_id"].as_str().unwrap();
                    result = json!({"subscription_id": sub_agent, "initial_states": []});
                    if !started && sub_agent == "worker" {
                        start.send(()).unwrap();
                        started = true;
                    }
                }
                _ => panic!("unexpected method {method}"),
            }
            emit(
                &responder,
                json!({"jsonrpc":"2.0","id":f["id"],"result":result}),
            );
        }
    });

    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "ext.initialize",
            "params": {
                "ext_protocol_version": 4,
                "host_capabilities": ["automation"],
                "extension_id": "superagent",
                "grants": ["tools", "automation", "hooks.before_toolcall"],
                "settings": {
                    "router_agent": "router",
                    "router_session": "router-session",
                    "worker_agents": ["worker"],
                    "chat_enabled": true,
                    "helper_agent": HELPER
                }
            }
        }),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "ext.host_ready",
            "params": {
                "host_id": "host",
                "host_incarnation": "inc-w",
                "automation": {
                    "id": "superagent",
                    "enabled": true,
                    "agents": ["router", "worker", HELPER],
                    "permissions": {"allow_message_events": false}
                }
            }
        }),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    ready.recv_timeout(TIMEOUT).unwrap();

    let client = ChatClient::new(&path);
    let sent = client
        .send_agent("worker", "w-sess-v9", direct_mid, "Check index size")
        .unwrap();
    assert_eq!(sent["delivery"], "direct");

    // Push turn.finished event for worker to trigger immediate direct_worker_scan
    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "method": "events.push",
            "params": {
                "subscription_id": "worker",
                "event": {
                    "host_id": "host",
                    "agent_id": "worker",
                    "session_id": "w-sess-v9",
                    "turn_id": "wt-direct",
                    "kind": "turn.finished",
                    "data": {"outcome": "completed"}
                }
            }
        }),
    );

    let thread_id = format!("task:{task_id}");
    let deadline = Instant::now() + TIMEOUT;
    let detail = loop {
        let ui = ReadOnlyLedger::open(&path).unwrap();
        let d = ui.thread_workflow_detail(&thread_id).unwrap().unwrap();
        if d.runs
            .iter()
            .any(|r| r.trigger_kind == "direct" && r.status == "done")
        {
            break d;
        }
        assert!(
            Instant::now() < deadline,
            "direct worker reply was not captured"
        );
        thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(detail.runs.len(), 2);
    let d_run = &detail.runs[1];
    assert_eq!(d_run.run_seq, 2);
    assert_eq!(d_run.trigger_kind, "direct");
    assert_eq!(d_run.trigger_label, "Direct → Worker");
    assert_eq!(d_run.steps.len(), 3);
    assert_eq!(d_run.steps[1].stage, StepStage::Execute);
    assert_eq!(d_run.steps[1].run_turn_id.as_deref(), Some("wt-direct"));
    assert_eq!(d_run.steps[2].stage, StepStage::Deliver);
    assert_eq!(
        d_run.steps[2].detail_text.as_deref(),
        Some("Direct worker reply ok")
    );

    // Per-run Worker turn_id inspector slicing
    let sliced = client
        .inspect_session("worker", "turn:w-sess-v9:wt-direct", None, 30)
        .unwrap();
    assert_eq!(sliced["turn_id"], "wt-direct");
    assert_eq!(sliced["turn_settled"], true);
    assert!(sliced["next_cursor"].is_null());
    let items = sliced["items"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    assert_eq!(items[0]["kind"], "user");
    assert_eq!(items[0]["turn_id"], "wt-direct");
    assert_eq!(items[0]["text"], "Check index size");
    assert_eq!(items[1]["kind"], "assistant");
    assert_eq!(items[1]["turn_id"], "wt-direct");
    assert_eq!(items[1]["text"], "Direct worker reply ok");

    emit(&stdin, json!({"jsonrpc":"2.0","method":"ext.shutdown"}));
    assert!(server.0.wait().unwrap().success());
    host.join().unwrap();
}

#[test]
fn v9_audit_h2_h3_m5_m6_active_followup_incarnation_retry_and_closing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger");
    let u1 = "97000000000000000000000000000001";
    let u2 = "97000000000000000000000000000002";
    let u3 = "97000000000000000000000000000003";
    let u_leg = "97000000000000000000000000000005";

    let (mut server, stdin, stdout) = launch(&path);
    let (tx, rx) = mpsc::channel();
    let responder = stdin.clone();
    let (start, ready) = mpsc::channel();
    let history_items: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let history_host = Arc::clone(&history_items);
    let active_turn: Arc<Mutex<Value>> = Arc::new(Mutex::new(Value::Null));
    let active_turn_host = Arc::clone(&active_turn);
    let fail_next_router_history = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let fail_host = Arc::clone(&fail_next_router_history);
    let closing_helper_sid = Arc::new(Mutex::new(String::new()));
    let closing_host = Arc::clone(&closing_helper_sid);

    let host = thread::spawn(move || {
        let mut started = false;
        for line in BufReader::new(stdout).lines() {
            let f: Value = serde_json::from_str(&line.unwrap()).unwrap();
            let Some(method) = f["method"].as_str() else {
                tx.send(f).unwrap();
                continue;
            };
            let p = &f["params"];
            let sid = p["target"]["session_id"].as_str().unwrap_or("");
            let agent = if sid == "router-session" {
                "router"
            } else {
                HELPER
            };
            let mut result = json!({"host_id":"host","session_id":sid,"agent_id":agent});
            match method {
                "agent.get" => {
                    let aid = p["target"]["agent_id"].as_str().unwrap_or("");
                    result = json!({
                        "id": aid,
                        "host_id": "host",
                        "name": aid,
                        "config": {"session_defaults": {"model": "default", "reasoning": "auto"}}
                    });
                }
                "session.get" => {
                    let is_closing = closing_host.lock().unwrap().as_str() == sid;
                    result = json!({
                        "id": sid,
                        "agent_id": agent,
                        "mode": if agent == HELPER { "memory" } else { "persistent" },
                        "status": if is_closing { "closing" } else { "idle" },
                        "origin": {"kind": "user"},
                        "config": {"source": "native", "web_search": "off"},
                        "binding_revision": 1
                    });
                }
                "session.context" => {
                    result["data"] = json!({"occupancy":{"used_tokens":10,"window_tokens":1000}});
                }
                "session.state" => {
                    let is_closing = closing_host.lock().unwrap().as_str() == sid;
                    let cur = active_turn_host.lock().unwrap().clone();
                    let st = if is_closing {
                        "closing"
                    } else if cur.is_string() {
                        "running"
                    } else {
                        "idle"
                    };
                    result["data"] =
                        json!({"status": st, "active_turn_id": cur, "binding_revision": 1});
                }
                "session.history.read" => {
                    if sid == "router-session"
                        && fail_host.swap(false, std::sync::atomic::Ordering::AcqRel)
                    {
                        emit(
                            &responder,
                            json!({
                                "jsonrpc": "2.0",
                                "id": f["id"],
                                "error": {
                                    "code": -32000,
                                    "message": "temporary busy",
                                    "data": {"code": 3103, "type": "SESSION_BUSY", "message": "session closed while busy"}
                                }
                            }),
                        );
                        continue;
                    }
                    let items = if sid == "router-session" {
                        history_host.lock().unwrap().clone()
                    } else {
                        vec![]
                    };
                    result["data"] = json!({"items": items, "next_cursor": null});
                }
                "message.send" => {
                    result["message_id"] = p["message_id"].clone();
                    result["result"] = json!({"delivery": "accepted"});
                }
                "events.subscribe" => {
                    let sub_agent = p["scope"]["agent_id"].as_str().unwrap();
                    result = json!({"subscription_id": sub_agent, "initial_states": []});
                    if !started && sub_agent == "router" {
                        start.send(()).unwrap();
                        started = true;
                    }
                }
                _ => panic!("unexpected method {method}"),
            }
            emit(
                &responder,
                json!({"jsonrpc":"2.0","id":f["id"],"result":result}),
            );
        }
    });

    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "ext.initialize",
            "params": {
                "ext_protocol_version": 4,
                "host_capabilities": ["automation"],
                "extension_id": "superagent",
                "grants": ["tools", "automation", "hooks.before_toolcall"],
                "settings": {
                    "router_agent": "router",
                    "router_session": "router-session",
                    "worker_agents": ["worker"],
                    "chat_enabled": true,
                    "helper_agent": HELPER
                }
            }
        }),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "ext.host_ready",
            "params": {
                "host_id": "host",
                "host_incarnation": "inc-v9",
                "automation": {
                    "id": "superagent",
                    "enabled": true,
                    "agents": ["router", "worker", HELPER],
                    "permissions": {"allow_message_events": false}
                }
            }
        }),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    ready.recv_timeout(TIMEOUT).unwrap();

    let call_tool = |id: u64, turn_id: &str, name: &str, call_id: &str, args: Value| -> Value {
        *active_turn.lock().unwrap() = json!(turn_id);
        emit(
            &stdin,
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools.call",
                "params": {
                    "context": {"host_id": "host", "agent_id": "router", "session_id": "router-session", "turn_id": turn_id},
                    "name": name,
                    "call_id": call_id,
                    "arguments": args
                }
            }),
        );
        let r = rx.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(r["result"]["status"], "completed", "{r}");
        serde_json::from_str(r["result"]["output"].as_str().unwrap()).unwrap()
    };

    let client = ChatClient::new(&path);
    let db = Store::open(&path).unwrap();

    // H3 seed: old-incarnation helper with the SAME member name "scout"
    db.with_db(|c| {
        c.execute(
            "INSERT INTO chat_helpers(session_id,agent_id,message_id,source_message_id,member,state,created_at,host_incarnation)
             VALUES('h-old-inc',?1,'tm-old-inc','u-old','scout','returned',100,'inc-old')",
            [HELPER],
        )
        .map_err(|e| e.to_string())
    })
    .unwrap();

    // H2: u1 creates active helper "scout" (h-act-1, inc-v9), u2 sends DelegatedReply (auto-bind, NO delegations),
    // u3 sends DelegatedReply (manual link_helper, NO delegations), u_leg creates legacy helper WITHOUT host_incarnation!
    client.submit(u1, "Start active helper").unwrap();
    client.submit(u2, "Active follow-up auto").unwrap();
    client.submit(u3, "Active follow-up manual").unwrap();
    client
        .submit(u_leg, "Legacy helper without incarnation")
        .unwrap();
    call_tool(
        10,
        "t1",
        "superagent_inbox",
        "c1",
        json!({"action": "claim"}),
    );
    {
        let mut hist = history_items.lock().unwrap();
        hist.push(json!({
            "position": 1, "turn_id": "t1", "kind": "assistant",
            "response": {"content": [{"type": "tool_call", "data": {
                "tool_call_id": "tc-c1", "name": "agent",
                "arguments": {"action": "create", "agent": HELPER, "member": "scout", "mode": "memory", "allow_delegation": false, "text": format!("Superagent helper {u1}\nInit")}
            }}]}
        }));
        hist.push(json!({
            "position": 2, "turn_id": "t1", "kind": "tool_result", "name": "agent", "tool_call_id": "tc-c1",
            "delegations": [{"origin": {"turn_id": "t1", "tool_call_id": "tc-c1"}, "child": {"session_id": "h-act-1", "agent_id": HELPER}, "name": "scout", "task_message_id": "tm-orig"}],
            "result": {"outcome": "success", "output": {"content": json!({
                "host_id": "host", "host_incarnation": "inc-v9", "agent_id": HELPER, "session_id": "h-act-1", "message_id": "tm-orig", "member": "scout",
                "result": {"steps": {"session": {"status": "succeeded"}, "message": {"status": "succeeded"}}}
            }).to_string()}}
        }));
        // Active DelegatedReply send (u2): NO delegations array!
        hist.push(json!({
            "position": 3, "turn_id": "t1", "kind": "assistant",
            "response": {"content": [{"type": "tool_call", "data": {
                "tool_call_id": "tc-s2", "name": "agent",
                "arguments": {"action": "send", "target": "scout", "text": format!("Superagent helper {u2}\nAdd detail A")}
            }}]}
        }));
        hist.push(json!({
            "position": 4, "turn_id": "t1", "kind": "tool_result", "name": "agent", "tool_call_id": "tc-s2",
            "result": {"outcome": "success", "output": {"content": json!({
                "kind": "message.send", "host_id": "host", "host_incarnation": "inc-v9", "agent_id": HELPER,
                "session_id": "h-act-1", "message_id": "tm-followup",
                "result": {"delivery": "accepted", "queue": "next-step"}
            }).to_string()}}
        }));
        // Active DelegatedReply send (u3) for manual link_helper: NO delegations array!
        hist.push(json!({
            "position": 5, "turn_id": "t1", "kind": "assistant",
            "response": {"content": [{"type": "tool_call", "data": {
                "tool_call_id": "tc-s3", "name": "agent",
                "arguments": {"action": "send", "target": "scout", "text": format!("Superagent helper {u3}\nAdd detail B")}
            }}]}
        }));
        hist.push(json!({
            "position": 6, "turn_id": "t1", "kind": "tool_result", "name": "agent", "tool_call_id": "tc-s3",
            "result": {"outcome": "success", "output": {"content": json!({
                "kind": "message.send", "host_id": "host", "host_incarnation": "inc-v9", "agent_id": HELPER,
                "session_id": "h-act-1", "message_id": "tm-followup-2",
                "result": {"delivery": "accepted", "queue": "next-step"}
            }).to_string()}}
        }));
        // H3: Legacy history create receipt WITHOUT host_incarnation must NOT be stamped with inc-v9
        hist.push(json!({
            "position": 7, "turn_id": "t0-old", "kind": "assistant",
            "response": {"content": [{"type": "tool_call", "data": {
                "tool_call_id": "tc-leg", "name": "agent",
                "arguments": {"action": "create", "agent": HELPER, "member": "legacy", "mode": "memory", "allow_delegation": false, "text": format!("Superagent helper {u_leg}\nOld")}
            }}]}
        }));
        hist.push(json!({
            "position": 8, "turn_id": "t0-old", "kind": "tool_result", "name": "agent", "tool_call_id": "tc-leg",
            "delegations": [{"origin": {"turn_id": "t0-old", "tool_call_id": "tc-leg"}, "child": {"session_id": "h-legacy-1", "agent_id": HELPER}, "name": "legacy", "task_message_id": "tm-leg"}],
            "result": {"outcome": "success", "output": {"content": json!({
                "host_id": "host", "agent_id": HELPER, "session_id": "h-legacy-1", "message_id": "tm-leg", "member": "legacy",
                "result": {"steps": {"session": {"status": "succeeded"}, "message": {"status": "succeeded"}}}
            }).to_string()}}
        }));
    }
    // Link u1 first, then manually link DelegatedReply u3 (send_active)
    call_tool(
        11,
        "t1",
        "superagent_inbox",
        "link-orig",
        json!({"action": "link_helper", "source_message_id": u1, "helper_session_id": "h-act-1", "helper_message_id": "tm-orig"}),
    );
    let linked_active = call_tool(
        12,
        "t1",
        "superagent_inbox",
        "link-active",
        json!({"action": "link_helper", "source_message_id": u3, "helper_session_id": "h-act-1", "helper_message_id": "tm-followup-2"}),
    );
    assert_eq!(linked_active["state"], "dispatched");

    // H3 gate test: with BOTH h-old-inc (inc-old) and h-act-1 (inc-v9) named "scout",
    // agent(send, target="scout") MUST be allowed (NOT ambiguous)!
    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 13,
            "method": "hook.before_toolcall",
            "params": {
                "hook_id": "superagent-router-policy",
                "host_id": "host",
                "agent_id": "router",
                "session_id": "router-session",
                "turn_id": "t1",
                "tool_call_id": "tc-gate-send",
                "source": "native",
                "tool_name": "agent",
                "arguments": {"action": "send", "target": "scout", "text": format!("Superagent helper {u2}\nCheck")}
            }
        }),
    );
    assert_eq!(
        rx.recv_timeout(TIMEOUT).unwrap()["result"]["decision"],
        "allow"
    );

    for (idx, mid) in [(14, u1), (15, u2), (16, u3), (17, u_leg)] {
        call_tool(
            idx,
            "t1",
            "superagent_reply",
            &format!("rep-{idx}"),
            json!({"kind":"answer","reply_to": mid, "text": "Dispatched", "finish": true}),
        );
    }

    // Now append ONE <delegation-result> for tm-orig AND inject a one-shot scan failure (M5)
    {
        let mut hist = history_items.lock().unwrap();
        hist.push(json!({
            "position": 9, "turn_id": "t2", "kind": "user",
            "message_id": "res-shared", "in_reply_to": "tm-orig",
            "text": "<delegation-result member=\"scout\">\nCombined answer for u1+u2+u3\n</delegation-result>",
            "source": {"kind": "agent", "relation": "child", "message_kind": "result", "source": {"session_id": "h-act-1", "agent_id": HELPER}}
        }));
    }
    fail_next_router_history.store(true, std::sync::atomic::Ordering::Release);
    *active_turn.lock().unwrap() = Value::Null;
    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "method": "events.push",
            "params": {
                "subscription_id": "router",
                "event": {"host_id": "host", "agent_id": "router", "session_id": "router-session", "kind": "turn.finished", "turn_id": "t1"}
            }
        }),
    );
    // Wait for retry (M5) to collect res-shared into chat_messages!
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if db.chat_get("report-helper-res-shared").is_ok()
            && !db.chat_get("report-helper-res-shared").unwrap().is_null()
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "M5 retry did not collect helper result"
        );
        thread::sleep(Duration::from_millis(50));
    }
    // Verify H3 honest host_incarnation: legacy receipt without host_incarnation stays NULL!
    let legacy_helper = db.get_helper("h-legacy-1").unwrap();
    assert!(!legacy_helper.is_null());
    assert!(legacy_helper["host_incarnation"].is_null());

    // Verify H2: all 3 dispatches (tm-orig, tm-followup, tm-followup-2) settled to returned with res-shared
    let disp_rows = db
        .all(
            "SELECT task_message_id, state, result_message_id, parent_task_message_id
             FROM helper_dispatches WHERE session_id='h-act-1' ORDER BY created_at ASC",
            [],
        )
        .unwrap();
    assert_eq!(disp_rows.len(), 3);
    for row in &disp_rows {
        assert_eq!(row["state"], "returned");
        assert_eq!(row["result_message_id"], "res-shared");
    }
    assert!(
        disp_rows
            .iter()
            .any(|r| r["task_message_id"] == "tm-followup"
                && r["parent_task_message_id"] == "tm-orig")
    );
    assert!(disp_rows.iter().any(
        |r| r["task_message_id"] == "tm-followup-2" && r["parent_task_message_id"] == "tm-orig"
    ));
    assert_eq!(db.get_helper("h-act-1").unwrap()["state"], "returned");

    // Claim inbox -> ONE helper_result item with covered_source_message_ids covering u1, u2, u3!
    let claimed = call_tool(
        20,
        "t2",
        "superagent_inbox",
        "c2",
        json!({"action": "claim"}),
    );
    let items = claimed["items"].as_array().unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["id"], "report-helper-res-shared");
    let covered = items[0]["covered_source_message_ids"].as_array().unwrap();
    assert_eq!(covered.len(), 3);
    assert!(covered.iter().any(|v| v == u1));
    assert!(covered.iter().any(|v| v == u2));
    assert!(covered.iter().any(|v| v == u3));

    // M6: Helper with host_status == "closing" reports session_live = false!
    *closing_helper_sid.lock().unwrap() = "h-act-1".to_owned();
    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "method": "events.push",
            "params": {
                "subscription_id": HELPER,
                "event": {"host_id": "host", "agent_id": HELPER, "session_id": "h-act-1", "kind": "session.state", "data": {"status": "closing"}}
            }
        }),
    );
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let st = client.status().unwrap();
        if let Some(h) = st["helpers"]
            .as_array()
            .and_then(|hs| hs.iter().find(|x| x["session_id"] == "h-act-1"))
            && h["session_live"] == false
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "closing helper did not report session_live=false"
        );
        thread::sleep(Duration::from_millis(50));
    }
    emit(&stdin, json!({"jsonrpc":"2.0","method":"ext.shutdown"}));
    assert!(server.0.wait().unwrap().success());
    host.join().unwrap();
}

#[test]
fn v9_audit_h4_h8_m3_m7_direct_batch_turn_failed_out_of_window_and_unsettled_turn() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger");
    let u1 = "98000000000000000000000000000001";
    let dm_old = "9800000000000000000000000000000a";
    let dm_bound_old = "9800000000000000000000000000000d";
    let dm_partial = "9800000000000000000000000000000e";
    let dm_fail = "9800000000000000000000000000000b";
    let dm_ok = "9800000000000000000000000000000c";
    let h_d1 = "980000000000000000000000000000d1";
    let h_d2 = "980000000000000000000000000000d2";

    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;

    // Seed worker messages with and without persisted Turn bindings,
    // and standalone helper with 2 direct messages (D1, D2) even though chat_helpers.state='returned'!
    let aid = {
        let db = Store::open(&path).unwrap();
        db.bind_router("router-session").unwrap();
        db.submit(u1, "Audit direct polling").unwrap();
        let ctx = |c: &str| json!({"host_id":"host","host_incarnation":"inc-audit","agent_id":"router","session_id":"router-session","turn_id":"t-seed","call_id":c});
        db.claim(&ctx("c0"), 4).unwrap();
        let task = db
            .create_task(
                "Audit W",
                "Test direct",
                &json!([]),
                "audit",
                &db.source(&ctx("t0"), u1).unwrap(),
                "todo",
            )
            .unwrap();
        let tid = task["id"].as_str().unwrap();
        let a = db
            .create_assignment(tid, "worker", &db.source(&ctx("a0"), u1).unwrap(), "run")
            .unwrap();
        let aid = a["id"].as_str().unwrap().to_owned();
        let ce = db.claim_effect("seed").unwrap();
        db.bind_assignment(&aid, "w-sess-audit", ce["id"].as_str(), Some("seed"))
            .unwrap();
        let se = db.claim_effect("seed").unwrap();
        db.finish_effect(se["id"].as_str().unwrap(), "seed", "sent", &json!({}))
            .unwrap();
        db.reply_and_finish(&ctx("r0"), u1, "Started", "answer", Some(tid), None, None)
            .unwrap();
        // Both bound requests predate the window; only wt-partial has a visible item.
        db.with_db(|c| {
            for (id, turn) in [(dm_bound_old, "wt-old"), (dm_partial, "wt-partial")] {
                c.execute(
                    "INSERT INTO agent_direct_messages(id,target_kind,target_id,session_id,text,state,host_request_id,reply_turn_id,created_at,updated_at)
                     VALUES(?1,'worker',?2,'w-sess-audit','Bound','queued_effect',?3,?4,?5,?5)",
                    rusqlite::params![id, aid, format!("req-{turn}"), turn, now_ms - 120_000],
                ).unwrap();
            }
            c.execute(
                "INSERT INTO agent_direct_messages(id,target_kind,target_id,session_id,text,state,host_request_id,error,created_at,updated_at)
                 VALUES(?1,'worker',?2,'w-sess-audit','Old lost msg','direct','req-old',NULL,?3,?3)",
                rusqlite::params![dm_old, aid, now_ms - 120_000],
            ).unwrap();
            c.execute(
                "INSERT INTO agent_direct_messages(id,target_kind,target_id,session_id,text,state,host_request_id,error,created_at,updated_at)
                 VALUES(?1,'worker',?2,'w-sess-audit','Will cancel','direct','req-fail',NULL,?3,?3)",
                rusqlite::params![dm_fail, aid, now_ms - 10_000],
            ).unwrap();
            c.execute(
                "INSERT INTO agent_direct_messages(id,target_kind,target_id,session_id,text,state,host_request_id,error,created_at,updated_at)
                 VALUES(?1,'worker',?2,'w-sess-audit','Will succeed','direct','req-ok',NULL,?3,?3)",
                rusqlite::params![dm_ok, aid, now_ms - 5_000],
            ).unwrap();
            // M7: Helper already in 'returned' state with TWO unsettled direct messages D1 & D2!
            c.execute(
                "INSERT INTO chat_helpers(session_id,agent_id,message_id,source_message_id,member,state,created_at,host_incarnation)
                 VALUES('h-dir-m7',?1,'h-req-0','direct-0','mem-m7','returned',?2,'inc-audit')",
                rusqlite::params![HELPER, now_ms - 20_000],
            ).unwrap();
            c.execute(
                "INSERT INTO agent_direct_messages(id,target_kind,target_id,session_id,text,state,host_request_id,error,created_at,updated_at)
                 VALUES(?1,'helper','h-dir-m7','h-dir-m7','Helper Q1','direct','h-req-1',NULL,?2,?2)",
                rusqlite::params![h_d1, now_ms - 8_000],
            ).unwrap();
            c.execute(
                "INSERT INTO agent_direct_messages(id,target_kind,target_id,session_id,text,state,host_request_id,error,created_at,updated_at)
                 VALUES(?1,'helper','h-dir-m7','h-dir-m7','Helper Q2','direct','h-req-2',NULL,?2,?2)",
                rusqlite::params![h_d2, now_ms - 4_000],
            ).unwrap();
            Ok(())
        })
        .unwrap();
        aid
    };

    let (mut server, stdin, stdout) = launch(&path);
    let (tx, rx) = mpsc::channel();
    let responder = stdin.clone();
    let (start, ready) = mpsc::channel();
    let send_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let send_count_host = Arc::clone(&send_count);

    let host = thread::spawn(move || {
        let mut started = false;
        for line in BufReader::new(stdout).lines() {
            let f: Value = serde_json::from_str(&line.unwrap()).unwrap();
            let Some(method) = f["method"].as_str() else {
                tx.send(f).unwrap();
                continue;
            };
            let p = &f["params"];
            let sid = p["target"]["session_id"].as_str().unwrap_or("");
            let agent = if sid == "router-session" {
                "router"
            } else if sid == "w-sess-audit" {
                "worker"
            } else {
                HELPER
            };
            let mut result = json!({"host_id":"host","session_id":sid,"agent_id":agent});
            match method {
                "agent.get" => {
                    let aid_q = p["target"]["agent_id"].as_str().unwrap_or("");
                    result = json!({"id": aid_q, "host_id": "host", "name": aid_q});
                }
                "session.get" => {
                    result = json!({
                        "id": sid,
                        "agent_id": agent,
                        "mode": if agent == HELPER { "memory" } else { "persistent" },
                        "status": "idle",
                        "origin": {"kind": "user"},
                        "config": {"source": "native", "web_search": "off"},
                        "binding_revision": 1
                    });
                }
                "session.context" => {
                    result["data"] = json!({"occupancy":{"used_tokens":10,"window_tokens":1000}});
                }
                "session.state" => {
                    result["data"] =
                        json!({"status": "idle", "active_turn_id": null, "binding_revision": 1});
                }
                "session.history.read" => {
                    if sid == "w-sess-audit" {
                        let cur = p["request"]["cursor"].as_str();
                        let page_num: usize = cur
                            .and_then(|c| c.strip_prefix("p"))
                            .and_then(|n| n.parse().ok())
                            .unwrap_or(1);
                        if page_num == 1 {
                            // Page 1 has wt-fail (cancelled), wt-ok (completed), and wt-running (unsettled, no turn_finished!)
                            result["data"] = json!({
                                "items": [
                                    {"position": 900, "turn_id": "wt-fail", "kind": "user", "message_id": "req-fail", "text": "Will cancel", "received_at": now_ms - 10_000, "source": {"kind": "automation", "automation_id": "superagent"}},
                                    {"position": 901, "turn_id": "wt-fail", "kind": "turn_finished", "outcome": "cancelled", "finished_at": now_ms - 9_500},
                                    {"position": 902, "turn_id": "wt-ok", "kind": "user", "message_id": "req-ok", "text": "Will succeed", "received_at": now_ms - 5_000, "source": {"kind": "automation", "automation_id": "superagent"}},
                                    {"position": 903, "turn_id": "wt-ok", "kind": "assistant", "recorded_at": now_ms - 4_500, "response": {"content": [{"type": "text", "data": "Batch worker ok"}]}},
                                    {"position": 904, "turn_id": "wt-ok", "kind": "turn_finished", "outcome": "completed", "finished_at": now_ms - 4_000},
                                    {"position": 905, "turn_id": "wt-running", "kind": "user", "message_id": "req-run", "text": "Still running", "received_at": now_ms - 2_000},
                                    {"position": 906, "turn_id": "wt-running", "kind": "assistant", "recorded_at": now_ms - 1_500, "response": {"content": [{"type": "text", "data": "Partial work"}]}}
                                ],
                                "next_cursor": "p2"
                            });
                        } else if page_num == 8 {
                            result["data"] = json!({"items":[
                                {"position":892,"turn_id":"wt-partial","kind":"assistant","recorded_at":now_ms - 31_000,
                                 "response":{"content":[{"type":"text","data":"Still working"}]}}
                            ], "next_cursor":"p9"});
                        } else {
                            // Newer noise (received_at = now_ms - 30_000 > dm_old.created_at)
                            let next = format!("p{}", page_num + 1);
                            result["data"] = json!({
                                "items": [
                                    {"position": 900 - page_num, "turn_id": format!("wt-noise-{page_num}"), "kind": "user", "message_id": format!("noise-{page_num}"), "text": "noise", "received_at": now_ms - 30_000}
                                ],
                                "next_cursor": next
                            });
                        }
                    } else if sid == "h-dir-m7" {
                        result["data"] = json!({
                            "items": [
                                {"position": 1, "turn_id": "ht-1", "kind": "user", "message_id": "h-req-1", "text": "Helper Q1", "received_at": now_ms - 8_000, "source": {"kind": "automation", "automation_id": "superagent"}},
                                {"position": 2, "turn_id": "ht-1", "kind": "assistant", "recorded_at": now_ms - 7_500, "response": {"content": [{"type": "text", "data": "Helper Answer 1"}]}},
                                {"position": 3, "turn_id": "ht-1", "kind": "turn_finished", "outcome": "completed", "finished_at": now_ms - 7_000},
                                {"position": 4, "turn_id": "ht-2", "kind": "user", "message_id": "h-req-2", "text": "Helper Q2", "received_at": now_ms - 4_000, "source": {"kind": "automation", "automation_id": "superagent"}},
                                {"position": 5, "turn_id": "ht-2", "kind": "assistant", "recorded_at": now_ms - 3_500, "response": {"content": [{"type": "text", "data": "Helper Answer 2"}]}},
                                {"position": 6, "turn_id": "ht-2", "kind": "turn_finished", "outcome": "completed", "finished_at": now_ms - 3_000}
                            ],
                            "next_cursor": null
                        });
                    } else {
                        result["data"] = json!({"items": [], "next_cursor": null});
                    }
                }
                "message.send" => {
                    send_count_host.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                    result["message_id"] = p["message_id"].clone();
                    result["result"] = json!({"delivery": "accepted"});
                }
                "events.subscribe" => {
                    let sub_agent = p["scope"]["agent_id"].as_str().unwrap();
                    result = json!({"subscription_id": sub_agent, "initial_states": []});
                    if !started && sub_agent == "router" {
                        start.send(()).unwrap();
                        started = true;
                    }
                }
                _ => panic!("unexpected method {method}"),
            }
            emit(
                &responder,
                json!({"jsonrpc":"2.0","id":f["id"],"result":result}),
            );
        }
    });

    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "ext.initialize",
            "params": {
                "ext_protocol_version": 4,
                "host_capabilities": ["automation"],
                "extension_id": "superagent",
                "grants": ["tools", "automation", "hooks.before_toolcall"],
                "settings": {
                    "router_agent": "router",
                    "router_session": "router-session",
                    "worker_agents": ["worker"],
                    "chat_enabled": true,
                    "helper_agent": HELPER
                }
            }
        }),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "ext.host_ready",
            "params": {
                "host_id": "host",
                "host_incarnation": "inc-audit",
                "automation": {
                    "id": "superagent",
                    "enabled": true,
                    "agents": ["router", "worker", HELPER],
                    "permissions": {"allow_message_events": false}
                }
            }
        }),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    ready.recv_timeout(TIMEOUT).unwrap();

    // Four Worker messages and both Helper messages settle. wt-partial stays live.
    let db = Store::open(&path).unwrap();
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let rows = db
            .all(
                "SELECT id, state, reply_text, reply_turn_id, error FROM agent_direct_messages",
                [],
            )
            .unwrap();
        let settled_count = rows
            .iter()
            .filter(|r| {
                matches!(
                    r["state"].as_str(),
                    Some("answered" | "turn_failed" | "unknown")
                )
            })
            .count();
        if settled_count == 6 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "batch direct messages did not settle: {rows:?}"
        );
        thread::yield_now();
    }

    let by_id = |id: &str| -> Value {
        db.all("SELECT * FROM agent_direct_messages WHERE id=?", [id])
            .unwrap()
            .into_iter()
            .next()
            .unwrap()
    };
    // H4: dm_old outside 8-page window -> unknown, did NOT starve dm_fail or dm_ok!
    let r_old = by_id(dm_old);
    assert_eq!(r_old["state"], "unknown");
    assert_eq!(r_old["error"], "direct turn outside bounded history window");
    let bound_old = by_id(dm_bound_old);
    assert_eq!(bound_old["state"], "unknown");
    assert_eq!(bound_old["reply_turn_id"], "wt-old");
    assert_eq!(
        bound_old["error"],
        "direct turn outside bounded history window"
    );
    let partial = by_id(dm_partial);
    assert_eq!(partial["state"], "queued_effect");
    assert_eq!(partial["reply_turn_id"], "wt-partial");
    assert!(partial["reply_text"].is_null() && partial["answered_at"].is_null());
    // H8: cancelled turn -> turn_failed (NOT failed!)
    let r_fail = by_id(dm_fail);
    assert_eq!(r_fail["state"], "turn_failed");
    assert_eq!(r_fail["reply_text"], "Worker turn: cancelled");
    assert_eq!(r_fail["reply_turn_id"], "wt-fail");
    // H4: dm_ok settled cleanly in same batch!
    let r_ok = by_id(dm_ok);
    assert_eq!(r_ok["state"], "answered");
    assert_eq!(r_ok["reply_text"], "Batch worker ok");
    assert_eq!(r_ok["reply_turn_id"], "wt-ok");
    // M7: BOTH direct helper D1 and D2 settled independently!
    let r_h1 = by_id(h_d1);
    let r_h2 = by_id(h_d2);
    assert_eq!(r_h1["state"], "answered");
    assert_eq!(r_h1["reply_text"], "Helper Answer 1");
    assert_eq!(r_h1["reply_turn_id"], "ht-1");
    assert_eq!(r_h2["state"], "answered");
    assert_eq!(r_h2["reply_text"], "Helper Answer 2");
    assert_eq!(r_h2["reply_turn_id"], "ht-2");

    // H8: Idempotent send_agent retry for dm_fail ("turn_failed") returns Ok without re-sending!
    let client = ChatClient::new(&path);
    let before_sends = send_count.load(std::sync::atomic::Ordering::Acquire);
    let retry = client
        .send_agent("worker", &aid, dm_fail, "Will cancel")
        .unwrap();
    assert_eq!(retry["state"], "turn_failed");
    assert_eq!(retry["delivery"], "turn_failed");
    assert_eq!(
        send_count.load(std::sync::atomic::Ordering::Acquire),
        before_sends
    );

    // M3: turn_settled is false for wt-running (no turn_finished) and true for wt-ok!
    let running_slice = client
        .inspect_session("worker", "turn:w-sess-audit:wt-running", None, 30)
        .unwrap();
    assert_eq!(running_slice["turn_id"], "wt-running");
    assert_eq!(running_slice["turn_settled"], false);
    let ok_slice = client
        .inspect_session("worker", "turn:w-sess-audit:wt-ok", None, 30)
        .unwrap();
    assert_eq!(ok_slice["turn_id"], "wt-ok");
    assert_eq!(ok_slice["turn_settled"], true);

    emit(&stdin, json!({"jsonrpc":"2.0","method":"ext.shutdown"}));
    assert!(server.0.wait().unwrap().success());
    host.join().unwrap();
}

#[test]
fn v9_audit2_h7_direct_worker_report_notify_claim_reply_end_to_end() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger");
    let u1 = "99000000000000000000000000000001";
    let dm_id = "990000000000000000000000000000dd";

    let (mut server, stdin, stdout) = launch(&path);
    let (tx, rx) = mpsc::channel();
    let (start, ready) = mpsc::channel();
    let responder = stdin.clone();
    let worker_history: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let worker_history_host = Arc::clone(&worker_history);
    let direct_sent_req_id: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let direct_sent_host = Arc::clone(&direct_sent_req_id);
    let active_turn: Arc<Mutex<Value>> = Arc::new(Mutex::new(Value::Null));
    let active_turn_host = Arc::clone(&active_turn);

    let host = thread::spawn(move || {
        let mut started = false;
        for line in BufReader::new(stdout).lines() {
            let f: Value = serde_json::from_str(&line.unwrap()).unwrap();
            let Some(method) = f["method"].as_str() else {
                tx.send(f).unwrap();
                continue;
            };
            let p = &f["params"];
            let sid = p["target"]["session_id"].as_str().unwrap_or("");
            let agent = if sid == "router-session" {
                "router"
            } else if sid == "w-sess-h7" {
                "worker"
            } else {
                HELPER
            };
            let mut result = json!({"host_id":"host","session_id":sid,"agent_id":agent});
            match method {
                "agent.get" => {
                    let aid_q = p["target"]["agent_id"].as_str().unwrap_or("");
                    result = json!({"id": aid_q, "host_id": "host", "name": aid_q});
                }
                "session.create" => {
                    result = json!({
                        "host_id": "host",
                        "agent_id": p["target"]["agent_id"],
                        "operation_id": p["operation_id"],
                        "session_id": "w-sess-h7",
                        "result": {"steps": {"session": {"status": "succeeded"}}}
                    });
                }
                "session.get" => {
                    result = json!({
                        "id": sid,
                        "agent_id": agent,
                        "mode": if agent == HELPER { "memory" } else { "persistent" },
                        "status": "idle",
                        "origin": {"kind": "user"},
                        "config": {"source": "native", "web_search": "off"},
                        "binding_revision": 1
                    });
                }
                "session.context" => {
                    result["data"] = json!({"occupancy":{"used_tokens":10,"window_tokens":1000}});
                }
                "session.state" => {
                    let cur = if sid == "router-session" {
                        active_turn_host.lock().unwrap().clone()
                    } else {
                        Value::Null
                    };
                    let st = if cur.is_string() { "running" } else { "idle" };
                    result["data"] =
                        json!({"status": st, "active_turn_id": cur, "binding_revision": 1});
                }
                "session.history.read" => {
                    let items = if sid == "w-sess-h7" {
                        worker_history_host.lock().unwrap().clone()
                    } else {
                        vec![]
                    };
                    result["data"] = json!({"items": items, "next_cursor": null});
                }
                "message.send" => {
                    let mid = p["message_id"].as_str().unwrap_or("").to_owned();
                    let text = p["text"].as_str().unwrap_or("");
                    if sid == "w-sess-h7" && text.contains("Run final check") {
                        *direct_sent_host.lock().unwrap() = Some(mid.clone());
                        let mut wh = worker_history_host.lock().unwrap();
                        wh.push(json!({
                            "position": 10,
                            "turn_id": "wt-direct-notify",
                            "kind": "user",
                            "message_id": mid,
                            "text": text,
                            "source": {"kind": "automation", "automation_id": "superagent"}
                        }));
                        wh.push(json!({
                            "position": 11,
                            "turn_id": "wt-direct-notify",
                            "kind": "assistant",
                            "response": {"content": [{"type": "text", "data": "Direct worker finished check"}]}
                        }));
                        wh.push(json!({
                            "position": 12,
                            "turn_id": "wt-direct-notify",
                            "kind": "turn_finished",
                            "outcome": "completed"
                        }));
                    }
                    result["message_id"] = p["message_id"].clone();
                    result["result"] = json!({"delivery": "accepted"});
                }
                "events.subscribe" => {
                    let sub_agent = p["scope"]["agent_id"].as_str().unwrap();
                    result = json!({"subscription_id": sub_agent, "initial_states": []});
                    if !started && sub_agent == "router" {
                        start.send(()).unwrap();
                        started = true;
                    }
                }
                _ => panic!("unexpected method {method}"),
            }
            emit(
                &responder,
                json!({"jsonrpc":"2.0","id":f["id"],"result":result}),
            );
        }
    });

    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "ext.initialize",
            "params": {
                "ext_protocol_version": 4,
                "host_capabilities": ["automation"],
                "extension_id": "superagent",
                "grants": ["tools", "automation", "hooks.before_toolcall"],
                "settings": {
                    "router_agent": "router",
                    "router_session": "router-session",
                    "worker_agents": ["worker"],
                    "chat_enabled": true,
                    "helper_agent": HELPER
                }
            }
        }),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "ext.host_ready",
            "params": {
                "host_id": "host",
                "host_incarnation": "inc-h7",
                "automation": {
                    "id": "superagent",
                    "enabled": true,
                    "agents": ["router", "worker", HELPER],
                    "permissions": {"allow_message_events": false}
                }
            }
        }),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    ready.recv_timeout(TIMEOUT).unwrap();

    let call_tool = |id: u64,
                     agent_id: &str,
                     sess: &str,
                     turn_id: &str,
                     name: &str,
                     call_id: &str,
                     args: Value|
     -> Value {
        if agent_id == "router" {
            *active_turn.lock().unwrap() = json!(turn_id);
        }
        emit(
            &stdin,
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools.call",
                "params": {
                    "context": {"host_id": "host", "agent_id": agent_id, "session_id": sess, "turn_id": turn_id},
                    "name": name,
                    "call_id": call_id,
                    "arguments": args
                }
            }),
        );
        let r = rx.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(r["result"]["status"], "completed", "{r}");
        serde_json::from_str(r["result"]["output"].as_str().unwrap()).unwrap()
    };

    let client = ChatClient::new(&path);
    let db = Store::open(&path).unwrap();
    client.submit(u1, "Deploy service").unwrap();
    call_tool(
        10,
        "router",
        "router-session",
        "t1",
        "superagent_inbox",
        "c1",
        json!({"action": "claim"}),
    );
    let task = call_tool(
        11,
        "router",
        "router-session",
        "t1",
        "superagent_task",
        "tc1",
        json!({"action": "create", "title": "Deploy", "goal": "Deploy svc", "acceptance": ["healthy"], "scope": "deploy", "source_message_id": u1}),
    );
    let tid = task["id"].as_str().unwrap().to_owned();
    let assign = call_tool(
        12,
        "router",
        "router-session",
        "t1",
        "superagent_assign",
        "ac1",
        json!({"action": "create", "task_id": tid, "worker_profile": "worker", "prompt": "Start deploy", "source_message_id": u1}),
    );
    let aid = assign["id"].as_str().unwrap().to_owned();
    call_tool(
        13,
        "router",
        "router-session",
        "t1",
        "superagent_reply",
        "r1",
        json!({"kind":"answer","reply_to": u1, "task_id": tid, "text": "Dispatched deploy", "finish": true}),
    );
    *active_turn.lock().unwrap() = Value::Null;

    // Wait until scheduler binds w-sess-h7 and dispatches initial assignment
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if db.get_assignment(&aid).unwrap()["status"] == "dispatched" {
            break;
        }
        assert!(Instant::now() < deadline, "assignment was not dispatched");
        thread::sleep(Duration::from_millis(50));
    }

    // Send Direct Worker message via IPC (atomic queue_direct_worker_send)
    let dm_res = client
        .send_agent("worker", &aid, dm_id, "Run final check")
        .unwrap();
    assert_eq!(dm_res["delivery"], "queued_effect");

    // Wait until scheduler dispatches the direct send effect to w-sess-h7
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if direct_sent_req_id.lock().unwrap().is_some() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "direct send effect was not dispatched"
        );
        thread::sleep(Duration::from_millis(50));
    }

    // Direct evidence remains visible via notify without formal task authority.
    let rep = call_tool(
        20,
        "worker",
        "w-sess-h7",
        "wt-direct-notify",
        "superagent_report",
        "rep-direct-1",
        json!({"kind": "ready", "summary": "Direct check passed", "evidence": ["all green"]}),
    );
    assert_eq!(rep["current"], false);
    assert_eq!(db.get_task(&tid).unwrap()["status"], "in_progress");
    assert!(db.approve_task_ui(&tid, 1).is_err());
    let rid = rep["id"].as_str().unwrap().to_owned();
    let report_chat_id = format!("report-{rid}");

    // Wait until scheduler executes the notify effect and enqueues report-{rid} into chat_messages!
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if let Ok(msg) = db.chat_get(&report_chat_id) {
            assert!(msg["reply_to"].is_null());
            assert_eq!(msg["task_id"], tid);
            assert!(
                msg["text"]
                    .as_str()
                    .unwrap()
                    .contains(&format!("source=direct:{dm_id}"))
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "notify effect failed to enqueue direct worker report"
        );
        thread::sleep(Duration::from_millis(50));
    }

    // Router claims report-{rid} and publishes a reply via superagent_reply(finish=true)
    let claimed = call_tool(
        21,
        "router",
        "router-session",
        "t2",
        "superagent_inbox",
        "c2",
        json!({"action": "claim"}),
    );
    assert_eq!(claimed["items"][0]["id"], report_chat_id);
    let rel = call_tool(
        22,
        "router",
        "router-session",
        "t2",
        "superagent_reply",
        "r2",
        json!({"kind":"answer",
            "reply_to": report_chat_id,
            "task_id": tid,
            "report_id": rid,
            "text": "Router relayed direct report",
            "finish": true
        }),
    );
    assert_eq!(rel["finished"], true);

    // Wait for poll_direct_worker to also capture the direct worker reply
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let rows = db
            .all(
                "SELECT state FROM agent_direct_messages WHERE id=?",
                [dm_id],
            )
            .unwrap();
        if rows[0]["state"] == "answered" {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "direct worker reply not captured"
        );
        thread::sleep(Duration::from_millis(50));
    }

    // Verify U1 normal Run is NOT polluted, and Direct Run carries BOTH the report and Router Reply!
    let ui = ReadOnlyLedger::open(&path).unwrap();
    let detail = ui
        .thread_workflow_detail(&format!("task:{tid}"))
        .unwrap()
        .unwrap();
    assert_eq!(detail.runs.len(), 2);
    assert_eq!(detail.runs[0].trigger_kind, "user");
    assert!(
        !detail.runs[0]
            .steps
            .iter()
            .any(|s| s.detail_text.as_deref() == Some("Router relayed direct report"))
    );
    assert!(
        !detail.runs[0]
            .steps
            .iter()
            .any(|s| s.stage == StepStage::Report && s.summary.contains("Direct check passed"))
    );
    let d_run = &detail.runs[1];
    assert_eq!(d_run.trigger_kind, "direct");
    assert!(
        d_run
            .steps
            .iter()
            .any(|s| s.stage == StepStage::Report && s.summary.contains("Direct check passed"))
    );
    assert!(d_run.steps.iter().any(|s| s.stage == StepStage::Deliver
        && s.detail_text.as_deref() == Some("Router relayed direct report")));

    emit(&stdin, json!({"jsonrpc":"2.0","method":"ext.shutdown"}));
    assert!(server.0.wait().unwrap().success());
    host.join().unwrap();
}

#[test]
fn v9_audit2_h2_same_assistant_order_settled_retry_and_m5_concurrent_scan_barrier() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger");
    let u1 = "9a000000000000000000000000000001";
    let u2 = "9a000000000000000000000000000002";
    let u3 = "9a000000000000000000000000000003";
    let u4 = "9a000000000000000000000000000004";
    let dm_vr = "9a0000000000000000000000000000ee";

    let (mut server, stdin, stdout) = launch(&path);
    let (tx, rx) = mpsc::channel();
    let (start, ready) = mpsc::channel();
    let responder = stdin.clone();
    let history_items: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let history_host = Arc::clone(&history_items);
    let active_turn: Arc<Mutex<Value>> = Arc::new(Mutex::new(Value::Null));
    let active_turn_host = Arc::clone(&active_turn);

    // Barrier for M5 concurrent scan race test
    let barrier_armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let barrier_armed_host = Arc::clone(&barrier_armed);
    let (entered_tx, entered_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let release_rx_host = Arc::clone(&release_rx);

    let host = thread::spawn(move || {
        let mut started = false;
        for line in BufReader::new(stdout).lines() {
            let f: Value = serde_json::from_str(&line.unwrap()).unwrap();
            let Some(method) = f["method"].as_str() else {
                tx.send(f).unwrap();
                continue;
            };
            let p = &f["params"];
            let sid = p["target"]["session_id"].as_str().unwrap_or("");
            let agent = if sid == "router-session" {
                "router"
            } else {
                HELPER
            };
            let mut result = json!({"host_id":"host","session_id":sid,"agent_id":agent});
            match method {
                "agent.get" => {
                    let aid = p["target"]["agent_id"].as_str().unwrap_or("");
                    result = json!({"id": aid, "host_id": "host", "name": aid});
                }
                "session.get" => {
                    result = json!({
                        "id": sid,
                        "agent_id": agent,
                        "mode": if agent == HELPER { "memory" } else { "persistent" },
                        "status": "idle",
                        "origin": {"kind": "user"},
                        "config": {"source": "native", "web_search": "off"},
                        "binding_revision": 1
                    });
                }
                "session.context" => {
                    result["data"] = json!({"occupancy":{"used_tokens":10,"window_tokens":1000}});
                }
                "session.state" => {
                    let cur = active_turn_host.lock().unwrap().clone();
                    let st = if cur.is_string() { "running" } else { "idle" };
                    result["data"] =
                        json!({"status": st, "active_turn_id": cur, "binding_revision": 1});
                }
                "session.history.read" => {
                    if sid == "router-session" {
                        if barrier_armed_host.swap(false, std::sync::atomic::Ordering::AcqRel) {
                            let snapshot = history_host.lock().unwrap().clone();
                            entered_tx.send(()).unwrap();
                            release_rx_host
                                .lock()
                                .unwrap()
                                .recv_timeout(TIMEOUT)
                                .unwrap();
                            result["data"] = json!({"items": snapshot, "next_cursor": null});
                        } else {
                            let items = history_host.lock().unwrap().clone();
                            result["data"] = json!({"items": items, "next_cursor": null});
                        }
                    } else {
                        result["data"] = json!({"items": [], "next_cursor": null});
                    }
                }
                "message.send" => {
                    result["message_id"] = p["message_id"].clone();
                    result["result"] = json!({"delivery": "accepted"});
                }
                "events.subscribe" => {
                    let sub_agent = p["scope"]["agent_id"].as_str().unwrap();
                    result = json!({"subscription_id": sub_agent, "initial_states": []});
                    if !started && sub_agent == "router" {
                        start.send(()).unwrap();
                        started = true;
                    }
                }
                _ => panic!("unexpected method {method}"),
            }
            emit(
                &responder,
                json!({"jsonrpc":"2.0","id":f["id"],"result":result}),
            );
        }
    });

    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "ext.initialize",
            "params": {
                "ext_protocol_version": 4,
                "host_capabilities": ["automation"],
                "extension_id": "superagent",
                "grants": ["tools", "automation", "hooks.before_toolcall"],
                "settings": {
                    "router_agent": "router",
                    "router_session": "router-session",
                    "worker_agents": ["worker"],
                    "chat_enabled": true,
                    "helper_agent": HELPER
                }
            }
        }),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "ext.host_ready",
            "params": {
                "host_id": "host",
                "host_incarnation": "inc-a2",
                "automation": {
                    "id": "superagent",
                    "enabled": true,
                    "agents": ["router", "worker", HELPER],
                    "permissions": {"allow_message_events": false}
                }
            }
        }),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    ready.recv_timeout(TIMEOUT).unwrap();

    let call_tool = |id: u64, turn_id: &str, name: &str, call_id: &str, args: Value| -> Value {
        *active_turn.lock().unwrap() = json!(turn_id);
        emit(
            &stdin,
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools.call",
                "params": {
                    "context": {"host_id": "host", "agent_id": "router", "session_id": "router-session", "turn_id": turn_id},
                    "name": name,
                    "call_id": call_id,
                    "arguments": args
                }
            }),
        );
        let r = rx.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(r["result"]["status"], "completed", "{r}");
        serde_json::from_str(r["result"]["output"].as_str().unwrap()).unwrap()
    };

    let client = ChatClient::new(&path);
    let db = Store::open(&path).unwrap();

    // Seed initial linked & returned helper "scout" (h-batch-1) on u1
    client.submit(u1, "Seed helper").unwrap();
    call_tool(
        10,
        "t1",
        "superagent_inbox",
        "c1",
        json!({"action": "claim"}),
    );
    let src1 = db
        .source(
            &json!({"host_id":"host","agent_id":"router","session_id":"router-session","turn_id":"t1","call_id":"l1"}),
            u1,
        )
        .unwrap();
    db.link_helper("h-batch-1", HELPER, "tm-seed", "scout", &src1)
        .unwrap();
    db.helper_returned("h-batch-1", "res-seed").unwrap();
    call_tool(
        11,
        "t1",
        "superagent_reply",
        "r1",
        json!({"kind":"answer","reply_to": u1, "text": "Seeded", "finish": true}),
    );
    *active_turn.lock().unwrap() = Value::Null;

    // H2 Fix A: ONE assistant message contains BOTH send A (new delegation tm-a for u2)
    // AND send B (active follow-up tm-b for u3, NO delegations), plus final result res-ab ALREADY in history!
    client.submit(u2, "Question A").unwrap();
    client.submit(u3, "Active followup B").unwrap();
    call_tool(
        12,
        "t2",
        "superagent_inbox",
        "c2",
        json!({"action": "claim"}),
    );
    {
        let mut hist = history_items.lock().unwrap();
        hist.push(json!({
            "position": 1,
            "turn_id": "t2",
            "kind": "assistant",
            "response": {
                "content": [
                    {
                        "type": "tool_call",
                        "data": {
                            "tool_call_id": "tc-a",
                            "name": "agent",
                            "arguments": {"action": "send", "target": "scout", "text": format!("Superagent helper {u2}\nPart A")}
                        }
                    },
                    {
                        "type": "tool_call",
                        "data": {
                            "tool_call_id": "tc-b",
                            "name": "agent",
                            "arguments": {"action": "send", "target": "scout", "text": format!("Superagent helper {u3}\nPart B")}
                        }
                    }
                ]
            }
        }));
        hist.push(json!({
            "position": 2,
            "turn_id": "t2",
            "kind": "tool_result",
            "name": "agent",
            "tool_call_id": "tc-a",
            "delegations": [{"origin": {"turn_id": "t2", "tool_call_id": "tc-a"}, "child": {"session_id": "h-batch-1", "agent_id": HELPER}, "name": "scout", "task_message_id": "tm-a"}],
            "result": {"outcome": "success", "output": {"content": json!({
                "kind": "message.send", "host_id": "host", "host_incarnation": "inc-a2", "agent_id": HELPER,
                "session_id": "h-batch-1", "message_id": "tm-a", "result": {"delivery": "accepted"}
            }).to_string()}}
        }));
        hist.push(json!({
            "position": 3,
            "turn_id": "t2",
            "kind": "tool_result",
            "name": "agent",
            "tool_call_id": "tc-b",
            "result": {"outcome": "success", "output": {"content": json!({
                "kind": "message.send", "host_id": "host", "host_incarnation": "inc-a2", "agent_id": HELPER,
                "session_id": "h-batch-1", "message_id": "tm-b", "result": {"delivery": "accepted"}
            }).to_string()}}
        }));
        hist.push(json!({
            "position": 4,
            "turn_id": "t3",
            "kind": "user",
            "message_id": "res-ab",
            "in_reply_to": "tm-a",
            "text": "Combined answer for A and B",
            "source": {"kind": "agent", "relation": "child", "message_kind": "result", "source": {"session_id": "h-batch-1", "agent_id": HELPER}}
        }));
    }
    // Trigger scan via turn.finished (still inside t2 before finishing u3 so we can also test H2 Fix B idempotent retry!)
    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "method": "events.push",
            "params": {
                "subscription_id": "router",
                "event": {"host_id": "host", "agent_id": "router", "session_id": "router-session", "kind": "turn.finished", "turn_id": "t-other"}
            }
        }),
    );
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if db.chat_get("report-helper-res-ab").is_ok() {
            break;
        }
        assert!(Instant::now() < deadline, "res-ab was not collected");
        thread::sleep(Duration::from_millis(50));
    }
    // Verify BOTH tm-a AND tm-b were recorded in A->B order and settled to 'returned'!
    let disps = db
        .all(
            "SELECT task_message_id, kind, state, result_message_id, parent_task_message_id
             FROM helper_dispatches WHERE task_message_id IN ('tm-a','tm-b') ORDER BY task_message_id",
            [],
        )
        .unwrap();
    assert_eq!(disps.len(), 2);
    assert_eq!(disps[0]["task_message_id"], "tm-a");
    assert_eq!(disps[0]["state"], "returned");
    assert_eq!(disps[0]["result_message_id"], "res-ab");
    assert!(disps[0]["parent_task_message_id"].is_null());
    assert_eq!(disps[1]["task_message_id"], "tm-b");
    assert_eq!(disps[1]["kind"], "send_active");
    assert_eq!(disps[1]["state"], "returned");
    assert_eq!(disps[1]["result_message_id"], "res-ab");
    assert_eq!(disps[1]["parent_task_message_id"], "tm-a");

    // H2 Fix B: Now that tm-b is ALREADY settled ('returned'), manual link_helper retry MUST succeed idempotently!
    let retry_link = call_tool(
        13,
        "t2",
        "superagent_inbox",
        "link-b-retry",
        json!({
            "action": "link_helper",
            "source_message_id": u3,
            "helper_session_id": "h-batch-1",
            "helper_message_id": "tm-b"
        }),
    );
    assert_eq!(retry_link["session_id"], "h-batch-1");

    // Finish u2 and u3, then claim res-ab and verify covered_source_message_ids has BOTH u2 and u3!
    call_tool(
        14,
        "t2",
        "superagent_reply",
        "r2",
        json!({"kind":"answer","reply_to": u2, "text": "Sent A", "finish": true}),
    );
    call_tool(
        15,
        "t2",
        "superagent_reply",
        "r3",
        json!({"kind":"answer","reply_to": u3, "text": "Sent B", "finish": true}),
    );
    let claimed_ab = call_tool(
        16,
        "t3",
        "superagent_inbox",
        "c3",
        json!({"action": "claim"}),
    );
    assert_eq!(claimed_ab["items"][0]["id"], "report-helper-res-ab");
    let covered = claimed_ab["items"][0]["covered_source_message_ids"]
        .as_array()
        .unwrap();
    assert_eq!(covered.len(), 2);
    assert!(covered.iter().any(|v| v == u2));
    assert!(covered.iter().any(|v| v == u3));
    call_tool(
        17,
        "t3",
        "superagent_reply",
        "r-ab",
        json!({"kind":"answer","reply_to": "report-helper-res-ab", "report_id": "helper-res-ab", "text": "Relayed AB", "finish": true}),
    );
    *active_turn.lock().unwrap() = Value::Null;

    // M5 Fix A: Concurrent scan barrier test!
    // Arm barrier, trigger scan #1, while scan #1 is blocked inject res-during-scan + turn.finished #2,
    // then release barrier #1 -> scheduler MUST run scan #2 and collect res-during-scan!
    client.submit(u4, "Barrier helper input").unwrap();
    call_tool(
        18,
        "t4",
        "superagent_inbox",
        "c4",
        json!({"action": "claim"}),
    );
    let src4 = db
        .source(
            &json!({"host_id":"host","agent_id":"router","session_id":"router-session","turn_id":"t4","call_id":"l4"}),
            u4,
        )
        .unwrap();
    db.link_helper("h-barrier", HELPER, "tm-barrier", "barrier-h", &src4)
        .unwrap();
    call_tool(
        19,
        "t4",
        "superagent_reply",
        "r4",
        json!({"kind":"answer","reply_to": u4, "text": "Dispatched barrier", "finish": true}),
    );
    *active_turn.lock().unwrap() = Value::Null;

    barrier_armed.store(true, std::sync::atomic::Ordering::Release);
    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "method": "events.push",
            "params": {
                "subscription_id": "router",
                "event": {"host_id": "host", "agent_id": "router", "session_id": "router-session", "kind": "turn.finished", "turn_id": "t4"}
            }
        }),
    );
    // Wait until scan #1 is actually inside session.history.read (holding old snapshot without res-during-scan)
    entered_rx.recv_timeout(TIMEOUT).unwrap();
    // While scan #1 is mid-RPC, append res-during-scan and fire turn.finished #2!
    history_items.lock().unwrap().push(json!({
        "position": 5,
        "turn_id": "t5",
        "kind": "user",
        "message_id": "res-during-scan",
        "in_reply_to": "tm-barrier",
        "text": "Arrived while scan 1 was in flight",
        "source": {"kind": "agent", "relation": "child", "message_kind": "result", "source": {"session_id": "h-barrier", "agent_id": HELPER}}
    }));
    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "method": "events.push",
            "params": {
                "subscription_id": "router",
                "event": {"host_id": "host", "agent_id": "router", "session_id": "router-session", "kind": "turn.finished", "turn_id": "t4b"}
            }
        }),
    );
    // Ensure server's stdin reader has processed turn.finished #2 before scan #1 completes
    thread::sleep(Duration::from_millis(150));
    // Release barrier #1 -> scan #1 returns Ok(()) with stale snapshot, scan #2 MUST follow immediately!
    release_tx.send(()).unwrap();
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if db.chat_get("report-helper-res-during-scan").is_ok() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "M5 concurrent turn.finished mid-RPC was swallowed; scan #2 never ran"
        );
        thread::sleep(Duration::from_millis(50));
    }

    // M5 Fix B: A via_router active follow-up whose helper_dispatches row is 'returned'
    // must NOT keep triggering idle rescans even though chat_messages has no row with reply_to=dm_vr!
    db.with_db(|c| {
        c.execute(
            "INSERT INTO agent_direct_messages(id,target_kind,target_id,session_id,text,state,host_request_id,error,created_at,updated_at)
             VALUES(?1,'helper','h-batch-1','h-batch-1','via router active','via_router','tm-vr',NULL,100,100)",
            [dm_vr],
        )
        .unwrap();
        c.execute(
            "INSERT INTO helper_dispatches(task_message_id,session_id,agent_id,member,source_message_id,kind,state,result_message_id,created_at,parent_task_message_id)
             VALUES('tm-vr','h-batch-1',?1,'scout',?2,'send_active','returned','res-ab',100,'tm-a')",
            rusqlite::params![HELPER, dm_vr],
        )
        .map_err(|e| e.to_string())
    })
    .unwrap();
    let pending_check = db
        .all(
            "SELECT 1 FROM chat_helpers WHERE agent_id=?1 AND state IN ('dispatched','unknown') AND source_message_id NOT LIKE 'direct-%'
             UNION ALL
             SELECT 1 FROM helper_dispatches WHERE agent_id=?1 AND state IN ('dispatched','unknown')
             UNION ALL
             SELECT 1 FROM agent_direct_messages d
              JOIN chat_helpers h ON h.session_id=d.session_id
              WHERE d.target_kind='helper'
                AND d.state='via_router'
                AND h.agent_id=?1
                AND NOT EXISTS(SELECT 1 FROM chat_messages m WHERE m.reply_to=d.id AND m.kind='helper_result')
                AND NOT EXISTS(SELECT 1 FROM helper_dispatches hd WHERE hd.source_message_id=d.id AND hd.state IN ('returned','dismissed','pruned'))
             LIMIT 1",
            [HELPER],
        )
        .unwrap();
    assert!(
        pending_check.is_empty(),
        "settled via_router active follow-up must not keep triggering rescans"
    );

    emit(&stdin, json!({"jsonrpc":"2.0","method":"ext.shutdown"}));
    assert!(server.0.wait().unwrap().success());
    host.join().unwrap();
}

#[test]
fn v9_audit2_h6_direct_helper_no_u1_duplication_and_m7_mixed_unknown_answered() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger");
    let u1 = "9b000000000000000000000000000001";
    let dm_h_unk = "9b0000000000000000000000000000d1";
    let dm_h_ok = "9b0000000000000000000000000000d2";

    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;

    // Seed U1 with a completed native Helper h-mix, then TWO Direct Helper messages on h-mix:
    // D1 (old timestamp outside 8 pages -> unknown) and D2 (normal answered -> "Direct helper answer D2").
    {
        let db = Store::open(&path).unwrap();
        db.bind_router("router-session").unwrap();
        db.submit(u1, "Original helper question").unwrap();
        let ctx = |c: &str| json!({"host_id":"host","host_incarnation":"inc-m7","agent_id":"router","session_id":"router-session","turn_id":"t-seed","call_id":c});
        db.claim(&ctx("c0"), 4).unwrap();
        db.link_helper(
            "h-mix",
            HELPER,
            "tm-orig",
            "scout",
            &db.source(&ctx("l0"), u1).unwrap(),
        )
        .unwrap();
        db.enqueue_helper("helper-res-orig", "Original native answer", u1)
            .unwrap();
        db.helper_returned("h-mix", "res-orig").unwrap();
        db.reply_and_finish(&ctx("r0"), u1, "Original reply", "answer", None, None, None)
            .unwrap();
        let ctx2 = |c: &str| json!({"host_id":"host","host_incarnation":"inc-m7","agent_id":"router","session_id":"router-session","turn_id":"t-seed-2","call_id":c});
        db.claim(&ctx2("c2"), 4).unwrap();
        db.reply_and_finish(
            &ctx2("r2"),
            "report-helper-res-orig",
            "Relayed original",
            "answer",
            None,
            Some("helper-res-orig"),
            None,
        )
        .unwrap();
        // Insert D1 (old, will go unknown) and D2 (recent, will be answered), with chat_helpers.state='dispatched'
        db.with_db(|c| {
            c.execute("UPDATE chat_helpers SET state='dispatched' WHERE session_id='h-mix'", [])
                .unwrap();
            c.execute(
                "INSERT INTO agent_direct_messages(id,target_kind,target_id,session_id,text,state,host_request_id,error,created_at,updated_at)
                 VALUES(?1,'helper','h-mix','h-mix','Old lost helper direct','direct','h-req-old',NULL,?2,?2)",
                rusqlite::params![dm_h_unk, now_ms - 120_000],
            )
            .unwrap();
            c.execute(
                "INSERT INTO agent_direct_messages(id,target_kind,target_id,session_id,text,state,host_request_id,error,created_at,updated_at)
                 VALUES(?1,'helper','h-mix','h-mix','Fresh helper direct','direct','h-req-ok',NULL,?2,?2)",
                rusqlite::params![dm_h_ok, now_ms - 5_000],
            )
            .map_err(|e| e.to_string())
        })
        .unwrap();
    }

    let (mut server, stdin, stdout) = launch(&path);
    let (tx, rx) = mpsc::channel();
    let (start, ready) = mpsc::channel();
    let responder = stdin.clone();
    let host = thread::spawn(move || {
        let mut started = false;
        for line in BufReader::new(stdout).lines() {
            let f: Value = serde_json::from_str(&line.unwrap()).unwrap();
            let Some(method) = f["method"].as_str() else {
                tx.send(f).unwrap();
                continue;
            };
            let p = &f["params"];
            let sid = p["target"]["session_id"].as_str().unwrap_or("");
            let agent = if sid == "router-session" {
                "router"
            } else {
                HELPER
            };
            let mut result = json!({"host_id":"host","session_id":sid,"agent_id":agent});
            match method {
                "agent.get" => {
                    let aid = p["target"]["agent_id"].as_str().unwrap_or("");
                    result = json!({"id": aid, "host_id": "host", "name": aid});
                }
                "session.get" => {
                    result = json!({
                        "id": sid,
                        "agent_id": agent,
                        "mode": if agent == HELPER { "memory" } else { "persistent" },
                        "status": "idle",
                        "origin": {"kind": "user"},
                        "config": {"source": "native", "web_search": "off"},
                        "binding_revision": 1
                    });
                }
                "session.context" => {
                    result["data"] = json!({"occupancy":{"used_tokens":10,"window_tokens":1000}});
                }
                "session.state" => {
                    result["data"] =
                        json!({"status": "idle", "active_turn_id": null, "binding_revision": 1});
                }
                "session.history.read" => {
                    if sid == "h-mix" {
                        let page_num: usize = p["request"]["cursor"]
                            .as_str()
                            .and_then(|c| c.strip_prefix("p"))
                            .and_then(|n| n.parse().ok())
                            .unwrap_or(1);
                        if page_num == 1 {
                            result["data"] = json!({
                                "items": [
                                    {"position": 900, "turn_id": "ht-ok", "kind": "user", "message_id": "h-req-ok", "text": "Fresh helper direct", "received_at": now_ms - 5_000, "source": {"kind": "automation", "automation_id": "superagent"}},
                                    {"position": 901, "turn_id": "ht-ok", "kind": "assistant", "recorded_at": now_ms - 4_500, "response": {"content": [{"type": "text", "data": "Direct helper answer D2"}]}},
                                    {"position": 902, "turn_id": "ht-ok", "kind": "turn_finished", "outcome": "completed", "finished_at": now_ms - 4_000}
                                ],
                                "next_cursor": "p2"
                            });
                        } else {
                            result["data"] = json!({
                                "items": [
                                    {"position": 900 - page_num, "turn_id": format!("ht-n-{page_num}"), "kind": "user", "message_id": format!("hn-{page_num}"), "text": "noise", "received_at": now_ms - 30_000}
                                ],
                                "next_cursor": format!("p{}", page_num + 1)
                            });
                        }
                    } else {
                        result["data"] = json!({"items": [], "next_cursor": null});
                    }
                }
                "message.send" => {
                    result["message_id"] = p["message_id"].clone();
                    result["result"] = json!({"delivery": "accepted"});
                }
                "events.subscribe" => {
                    let sub_agent = p["scope"]["agent_id"].as_str().unwrap();
                    result = json!({"subscription_id": sub_agent, "initial_states": []});
                    if !started && sub_agent == "router" {
                        start.send(()).unwrap();
                        started = true;
                    }
                }
                _ => panic!("unexpected method {method}"),
            }
            emit(
                &responder,
                json!({"jsonrpc":"2.0","id":f["id"],"result":result}),
            );
        }
    });

    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "ext.initialize",
            "params": {
                "ext_protocol_version": 4,
                "host_capabilities": ["automation"],
                "extension_id": "superagent",
                "grants": ["tools", "automation", "hooks.before_toolcall"],
                "settings": {
                    "router_agent": "router",
                    "router_session": "router-session",
                    "worker_agents": ["worker"],
                    "chat_enabled": true,
                    "helper_agent": HELPER
                }
            }
        }),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "ext.host_ready",
            "params": {
                "host_id": "host",
                "host_incarnation": "inc-m7",
                "automation": {
                    "id": "superagent",
                    "enabled": true,
                    "agents": ["router", "worker", HELPER],
                    "permissions": {"allow_message_events": false}
                }
            }
        }),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    ready.recv_timeout(TIMEOUT).unwrap();

    let db = Store::open(&path).unwrap();
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let d1 = db
            .all(
                "SELECT state FROM agent_direct_messages WHERE id=?",
                [dm_h_unk],
            )
            .unwrap();
        let d2 = db
            .all(
                "SELECT state FROM agent_direct_messages WHERE id=?",
                [dm_h_ok],
            )
            .unwrap();
        if d1[0]["state"] == "unknown" && d2[0]["state"] == "answered" {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "mixed direct helper messages did not settle: d1={d1:?} d2={d2:?}"
        );
        thread::sleep(Duration::from_millis(50));
    }

    // M7: After D1->unknown and D2->answered, chat_helpers.state MUST be 'unknown' (NOT stuck in 'dispatched'!)
    assert_eq!(db.get_helper("h-mix").unwrap()["state"], "unknown");

    let ui = ReadOnlyLedger::open(&path).unwrap();
    let detail = ui.thread_workflow_detail("helper:h-mix").unwrap().unwrap();
    // 3 runs: U1 normal + D1 unknown + D2 answered
    assert_eq!(detail.runs.len(), 3);

    // H6: U1 normal Run MUST NOT contain "Direct helper answer D2"!
    let u1_run = detail
        .runs
        .iter()
        .find(|r| r.request_id == u1)
        .expect("u1 run");
    assert!(
        !u1_run.steps.iter().any(|s| {
            s.summary.contains("Direct helper answer D2")
                || s.detail_text
                    .as_deref()
                    .is_some_and(|t| t.contains("Direct helper answer D2"))
        }),
        "Direct helper reply leaked into U1 run: {u1_run:#?}"
    );
    // Direct Run D1 is visible with status == "unknown"!
    let d1_run = detail
        .runs
        .iter()
        .find(|r| r.request_id == dm_h_unk)
        .expect("unknown direct helper run visible in timeline");
    assert_eq!(d1_run.trigger_kind, "direct");
    assert_eq!(d1_run.status, "unknown");
    // Direct Run D2 contains "Direct helper answer D2" once!
    let d2_run = detail
        .runs
        .iter()
        .find(|r| r.request_id == dm_h_ok)
        .expect("answered direct helper run");
    assert_eq!(d2_run.status, "done");
    assert!(d2_run.steps.iter().any(|s| s.stage == StepStage::Deliver
        && s.detail_text.as_deref() == Some("Direct helper answer D2")));

    // H6: build_thread_context_brief for U1 does NOT contain "Direct helper answer D2"
    let brief = db.thread_context_brief("helper:h-mix").unwrap().unwrap();
    let u1_prior = brief["prior_runs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["request_id"] == u1)
        .expect("u1 in prior_runs");
    assert!(
        !u1_prior.to_string().contains("Direct helper answer D2"),
        "Direct helper reply leaked into U1 context brief: {u1_prior}"
    );

    emit(&stdin, json!({"jsonrpc":"2.0","method":"ext.shutdown"}));
    assert!(server.0.wait().unwrap().success());
    host.join().unwrap();
}

#[test]
fn v10_cancel_target_end_to_end_task_and_session_with_host_turn_cancel() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger");
    let seed = Store::open(&path).unwrap();
    seed.bind_router("router-session").unwrap();

    // 0. Seed M2 task FIRST while FIFO effects queue is empty so its create+send effects drain cleanly
    //    before we intentionally leave `tid`'s eff1/eff2 pending for the scheduler.
    let task_m2 = seed
        .create_task(
            "Task M2",
            "Check malformed receipt",
            &json!([]),
            "mig-v10",
            &Value::Null,
            "in_progress",
        )
        .unwrap();
    let tid_m2 = task_m2["id"].as_str().unwrap().to_owned();
    let a_m2 = seed
        .create_assignment(&tid_m2, "worker", &Value::Null, "run m2")
        .unwrap();
    let aid_m2 = a_m2["id"].as_str().unwrap().to_owned();
    let ce_m2 = seed.claim_effect("seed-owner").unwrap();
    seed.bind_assignment(
        &aid_m2,
        "w-sess-m2",
        ce_m2["id"].as_str(),
        Some("seed-owner"),
    )
    .unwrap();
    let se_m2 = seed.claim_effect("seed-owner").unwrap();
    seed.finish_effect(
        se_m2["id"].as_str().unwrap(),
        "seed-owner",
        "sent",
        &json!({}),
    )
    .unwrap();

    // 1. Seed a live in-progress task with a bound Worker assignment and 2 queued send effects:
    //    - eff1 will be claimed by scheduler and held in-flight ('dispatching') by mock Host;
    //    - eff2 (linked to agent_direct_messages) stays strictly 'pending' behind eff1.
    let u1 = "b1000000000000000000000000000001";
    seed.submit(u1, "Run heavy migration").unwrap();
    let t_ctx = |c: &str| {
        json!({
            "host_id": "host",
            "host_incarnation": "inc-v10",
            "agent_id": "router",
            "session_id": "router-session",
            "turn_id": "rt-v10-1",
            "call_id": c
        })
    };
    seed.claim(&t_ctx("c1"), 4).unwrap();
    let task = seed
        .create_task(
            "Heavy Migration",
            "Migrate ledger data",
            &json!(["verified"]),
            "mig-v10",
            &seed.source(&t_ctx("t1"), u1).unwrap(),
            "in_progress",
        )
        .unwrap();
    let tid = task["id"].as_str().unwrap().to_owned();
    let assignment = seed
        .create_assignment(
            &tid,
            "worker",
            &seed.source(&t_ctx("a1"), u1).unwrap(),
            "start migration",
        )
        .unwrap();
    let aid = assignment["id"].as_str().unwrap().to_owned();
    let ce = seed.claim_effect("seed-owner").unwrap();
    seed.bind_assignment(&aid, "w-sess-v10", ce["id"].as_str(), Some("seed-owner"))
        .unwrap();
    let eff2 = seed
        .queue_send(
            &aid,
            "Follow-up direct command",
            &json!({
                "session_id": "w-sess-v10",
                "turn_id": "direct",
                "call_id": "dm-cancel-e2e",
                "direct_message_id": "dm-cancel-e2e"
            }),
        )
        .unwrap();
    let eff2_id = eff2["id"].as_str().unwrap().to_owned();
    seed.register_direct_message(
        "dm-cancel-e2e",
        "worker",
        &aid,
        Some("w-sess-v10"),
        "Follow-up direct command",
        eff2["payload"]["host_request_id"].as_str(),
    )
    .unwrap();
    seed.update_direct_message("dm-cancel-e2e", "queued_effect", None)
        .unwrap();
    seed.reply_and_finish(
        &t_ctx("r1"),
        u1,
        "Started migration",
        "answer",
        Some(&tid),
        None,
        None,
    )
    .unwrap();

    // 2. Seed two tracked Helper sessions: one idle, one actively running a turn.
    let u2 = "b1000000000000000000000000000002";
    let u3 = "b1000000000000000000000000000003";
    seed.submit(u2, "Idle helper task").unwrap();
    seed.submit(u3, "Busy helper task").unwrap();
    let t_ctx2 = |c: &str| {
        json!({
            "host_id": "host",
            "host_incarnation": "inc-v10",
            "agent_id": "router",
            "session_id": "router-session",
            "turn_id": "rt-v10-2",
            "call_id": c
        })
    };
    seed.claim(&t_ctx2("c2"), 4).unwrap();
    seed.link_helper(
        "h-idle-v10",
        HELPER,
        "hm-idle-v10",
        "idle_scout",
        &seed.source(&t_ctx2("lh1"), u2).unwrap(),
    )
    .unwrap();
    seed.helper_returned("h-idle-v10", "hr-idle-v10").unwrap();
    seed.link_helper(
        "h-busy-v10",
        HELPER,
        "hm-busy-v10",
        "busy_scout",
        &seed.source(&t_ctx2("lh2"), u3).unwrap(),
    )
    .unwrap();
    seed.reply_and_finish(
        &t_ctx2("r2"),
        u2,
        "Idle helper done",
        "answer",
        None,
        None,
        None,
    )
    .unwrap();
    seed.reply_and_finish(
        &t_ctx2("r3"),
        u3,
        "Dispatched busy helper",
        "answer",
        None,
        None,
        None,
    )
    .unwrap();
    // Additional helpers & task for M2 strict turn.cancel receipt checks
    let u4 = "b1000000000000000000000000000004";
    let u5 = "b1000000000000000000000000000005";
    seed.submit(u4, "Finalizing helper task").unwrap();
    seed.submit(u5, "Malformed receipt helper task").unwrap();
    let t_ctx3 = |c: &str| {
        json!({
            "host_id": "host",
            "host_incarnation": "inc-v10",
            "agent_id": "router",
            "session_id": "router-session",
            "turn_id": "rt-v10-3",
            "call_id": c
        })
    };
    seed.claim(&t_ctx3("c3"), 4).unwrap();
    seed.link_helper(
        "h-finalizing-v10",
        HELPER,
        "hm-fin-v10",
        "fin_scout",
        &seed.source(&t_ctx3("lh4"), u4).unwrap(),
    )
    .unwrap();
    seed.link_helper(
        "h-malformed-v10",
        HELPER,
        "hm-mal-v10",
        "mal_scout",
        &seed.source(&t_ctx3("lh5"), u5).unwrap(),
    )
    .unwrap();
    seed.reply_and_finish(
        &t_ctx3("r4"),
        u4,
        "Dispatched fin helper",
        "ack",
        None,
        None,
        None,
    )
    .unwrap();
    seed.reply_and_finish(
        &t_ctx3("r5"),
        u5,
        "Dispatched mal helper",
        "ack",
        None,
        None,
        None,
    )
    .unwrap();
    drop(seed);

    let (mut server, stdin, stdout) = launch(&path);
    let (tx, rx) = mpsc::channel();
    let (start_tx, start_rx) = mpsc::channel();
    let (held_tx, held_rx) = mpsc::channel();
    let cancel_calls: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let cancel_calls_bg = cancel_calls.clone();
    let held_send: Arc<Mutex<Option<(Value, Value)>>> = Arc::new(Mutex::new(None));
    let held_send_bg = held_send.clone();
    let responder = stdin.clone();
    let host = thread::spawn(move || {
        let mut started = false;
        let mut notified_held = false;
        for line in BufReader::new(stdout).lines() {
            let f: Value = serde_json::from_str(&line.unwrap()).unwrap();
            if f.get("method").is_none() {
                tx.send(f).unwrap();
                continue;
            }
            let method = f["method"].as_str().unwrap();
            let p = &f["params"];
            let sid = p["target"]["session_id"].as_str().unwrap_or("");
            let agent = match sid {
                "router-session" => "router",
                "w-sess-v10" | "w-sess-m2" => "worker",
                "h-idle-v10" | "h-busy-v10" | "h-finalizing-v10" | "h-malformed-v10" => HELPER,
                _ => "worker",
            };
            let mut result = json!({"host_id": "host", "agent_id": agent, "session_id": sid});
            match method {
                "agent.get" => {
                    let aid = p["target"]["agent_id"].as_str().unwrap_or("");
                    result = json!({"id": aid, "host_id": "host", "name": aid});
                }
                "session.get" => {
                    result = json!({
                        "id": sid,
                        "host_id": "host",
                        "agent_id": agent,
                        "mode": if agent == HELPER { "memory" } else { "persistent" },
                        "origin": {"kind": if sid == "router-session" { "user" } else { "automation" }},
                        "config": {"source": "native", "web_search": "off"},
                        "binding_revision": match sid {
                            "w-sess-v10" => 7,
                            "h-busy-v10" => 3,
                            _ => 1,
                        },
                    });
                }
                "session.state" => {
                    result["data"] = match sid {
                        "w-sess-v10" => json!({
                            "status": "running",
                            "active_turn_id": "wt-live-1",
                            "binding_revision": 7
                        }),
                        "w-sess-m2" => json!({
                            "status": "running",
                            "active_turn_id": "wt-m2-1",
                            "binding_revision": 4
                        }),
                        "h-busy-v10" => json!({
                            "status": "running",
                            "active_turn_id": "ht-live-9",
                            "binding_revision": 3
                        }),
                        "h-finalizing-v10" => json!({
                            "status": "running",
                            "active_turn_id": "ht-fin-1",
                            "binding_revision": 5
                        }),
                        "h-malformed-v10" => json!({
                            "status": "running",
                            "active_turn_id": "ht-mal-1",
                            "binding_revision": 6
                        }),
                        "h-idle-v10" => json!({
                            "status": "idle",
                            "active_turn_id": null,
                            "binding_revision": 2
                        }),
                        _ => json!({
                            "status": "idle",
                            "active_turn_id": null,
                            "binding_revision": 1
                        }),
                    };
                }
                "session.context" => {
                    result["data"] =
                        json!({"occupancy": {"used_tokens": 10, "window_tokens": 1000}});
                }
                "session.history.read" => {
                    result["data"] = json!({"items": [], "next_cursor": null});
                }
                "session.list" => {
                    result["sessions"] = json!([]);
                }
                "message.send" => {
                    if sid == "w-sess-v10" {
                        // Hold in-flight worker send so eff1 stays 'dispatching' and eff2 stays 'pending'.
                        let mut slot = held_send_bg.lock().unwrap();
                        if slot.is_none() {
                            *slot = Some((f["id"].clone(), p["message_id"].clone()));
                            if !notified_held {
                                let _ = held_tx.send(());
                                notified_held = true;
                            }
                            continue;
                        }
                    }
                    result["message_id"] = p["message_id"].clone();
                    result["result"] = json!({"delivery": "accepted"});
                }
                "turn.cancel" => {
                    cancel_calls_bg.lock().unwrap().push(p.clone());
                    result["operation_id"] = p["operation_id"].clone();
                    result["turn_id"] = p["turn_id"].clone();
                    result["result"] = match sid {
                        "h-finalizing-v10" => json!({
                            "cancel_claimed": false,
                            "turn_state": "finalizing",
                            "controller_revision": 12
                        }),
                        "h-malformed-v10" | "w-sess-m2" => json!({
                            "turn_state": "cancelling",
                            "controller_revision": 13
                        }),
                        _ => json!({
                            "cancel_claimed": true,
                            "turn_state": "cancelling",
                            "controller_revision": 11
                        }),
                    };
                }
                "events.subscribe" => {
                    let sub_agent = p["scope"]["agent_id"].as_str().unwrap();
                    result = json!({"subscription_id": sub_agent, "initial_states": []});
                    if !started && sub_agent == "router" {
                        start_tx.send(()).unwrap();
                        started = true;
                    }
                }
                _ => panic!("unexpected Host RPC method {method}"),
            }
            emit(
                &responder,
                json!({"jsonrpc": "2.0", "id": f["id"], "result": result}),
            );
        }
    });

    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "ext.initialize",
            "params": {
                "ext_protocol_version": 4,
                "host_capabilities": ["automation"],
                "extension_id": "superagent",
                "grants": ["tools", "automation", "hooks.before_toolcall"],
                "settings": {
                    "router_agent": "router",
                    "router_session": "router-session",
                    "worker_agents": ["worker"],
                    "chat_enabled": true,
                    "helper_agent": HELPER
                }
            }
        }),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "ext.host_ready",
            "params": {
                "host_id": "host",
                "host_incarnation": "inc-v10",
                "automation": {
                    "id": "superagent",
                    "enabled": true,
                    "agents": ["router", "worker", HELPER],
                    "permissions": {"allow_message_events": false}
                }
            }
        }),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    start_rx.recv_timeout(TIMEOUT).unwrap();
    held_rx.recv_timeout(TIMEOUT).unwrap();

    let client = ChatClient::new(&path);

    // A. Invalid target_kind rejected
    assert!(
        client
            .cancel_target("unknown_kind", "x", None, None)
            .unwrap_err()
            .contains("invalid cancel target_kind")
    );

    // B. Task cancel with wrong expected_revision MUST reject BEFORE calling Host turn.cancel
    assert!(
        client
            .cancel_target("task", &tid, Some(99), Some("stale"))
            .unwrap_err()
            .contains("revision conflict")
    );
    assert!(cancel_calls.lock().unwrap().is_empty());

    // C. Valid task cancel (H5 + H6): commits ledger atomically first, skips ONLY pending effect (eff2),
    //    leaves in-flight dispatching eff1 untouched, and dispatches Host turn.cancel.
    let task_res = client
        .cancel_target("task", &tid, Some(1), Some("user cancelled via /cancel"))
        .unwrap();
    assert_eq!(task_res["target_kind"], "task");
    assert_eq!(task_res["ledger_cancelled"], true);
    assert_eq!(task_res["task"]["status"], "cancelled");
    assert_eq!(task_res["task"]["revision"], 2);
    assert_eq!(task_res["turn_cancelled"], true);
    assert_eq!(task_res["cancel_claimed"], true);
    assert_eq!(task_res["turn_state"], "cancelling");
    assert!(task_res["cancel_note"].is_null());
    assert_eq!(task_res["skipped_effects"], 1);

    {
        let calls = cancel_calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0]["target"], json!({"session_id": "w-sess-v10"}));
        assert_eq!(
            calls[0]["binding"],
            json!({"mode": "revision", "binding_revision": 7})
        );
        assert_eq!(calls[0]["turn_id"], "wt-live-1");
        assert_eq!(calls[0]["keep_inbox"], true);
        assert!(
            calls[0]["operation_id"]
                .as_str()
                .is_some_and(|s| !s.is_empty())
        );
    }

    // Release the held message.send receipt so scheduler thread unwinds cleanly
    if let Some((req_id, mid)) = held_send.lock().unwrap().take() {
        emit(
            &stdin,
            json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "host_id": "host",
                    "agent_id": "worker",
                    "session_id": "w-sess-v10",
                    "message_id": mid,
                    "result": {"delivery": "accepted"}
                }
            }),
        );
    }

    let db = Store::open(&path).unwrap();
    assert_eq!(db.get_task(&tid).unwrap()["status"], "cancelled");
    assert_eq!(db.get_assignment(&aid).unwrap()["status"], "cancelled");
    assert_eq!(db.get_effect(&eff2_id).unwrap()["state"], "skipped");
    let dm = db
        .all(
            "SELECT state, error FROM agent_direct_messages WHERE id='dm-cancel-e2e'",
            [],
        )
        .unwrap();
    assert_eq!(dm[0]["state"], "failed");
    assert_eq!(dm[0]["error"], "task cancelled");

    // D. Cancelling an already-cancelled task fails cleanly
    assert!(
        client
            .cancel_target("task", &tid, None, None)
            .unwrap_err()
            .contains("terminal status")
    );

    // E. Session cancel rejects unknown external sessions without touching Host
    assert!(
        client
            .cancel_target("session", "external-unmanaged-session", None, None)
            .unwrap_err()
            .contains("unknown or unmanaged session")
    );
    assert_eq!(cancel_calls.lock().unwrap().len(), 1);

    // F. Session cancel on an idle managed Helper session reports no active turn honestly
    assert!(
        client
            .cancel_target("session", "h-idle-v10", None, None)
            .unwrap_err()
            .contains("no active turn running in session")
    );
    assert_eq!(cancel_calls.lock().unwrap().len(), 1);

    // G. Session cancel on a running managed Helper session calls Host turn.cancel and returns turn_cancelled=true
    let sess_res = client
        .cancel_target("session", "h-busy-v10", None, Some("stop helper"))
        .unwrap();
    assert_eq!(sess_res["target_kind"], "session");
    assert_eq!(sess_res["session_id"], "h-busy-v10");
    assert_eq!(sess_res["turn_id"], "ht-live-9");
    assert_eq!(sess_res["turn_cancelled"], true);
    assert_eq!(sess_res["cancel_claimed"], true);
    assert_eq!(sess_res["turn_state"], "cancelling");
    assert!(sess_res["cancel_note"].is_null());
    {
        let calls = cancel_calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[1]["target"], json!({"session_id": "h-busy-v10"}));
        assert_eq!(
            calls[1]["binding"],
            json!({"mode": "revision", "binding_revision": 3})
        );
        assert_eq!(calls[1]["turn_id"], "ht-live-9");
        assert_eq!(calls[1]["keep_inbox"], true);
    }

    // H. M2: Host returns cancel_claimed=false, turn_state="finalizing" -> honest turn_cancelled=false + cancel_note
    let fin_res = client
        .cancel_target("session", "h-finalizing-v10", None, None)
        .unwrap();
    assert_eq!(fin_res["turn_cancelled"], false);
    assert_eq!(fin_res["cancel_claimed"], false);
    assert_eq!(fin_res["turn_state"], "finalizing");
    assert!(
        fin_res["cancel_note"]
            .as_str()
            .is_some_and(|s| s.contains("finalizing"))
    );

    // I. M2: Host returns receipt missing boolean cancel_claimed -> rejected on session, honest note on task
    assert!(
        client
            .cancel_target("session", "h-malformed-v10", None, None)
            .unwrap_err()
            .contains("missing boolean cancel_claimed")
    );
    let m2_task_res = client
        .cancel_target("task", &tid_m2, Some(1), Some("abort m2"))
        .unwrap();
    assert_eq!(m2_task_res["ledger_cancelled"], true);
    assert_eq!(m2_task_res["task"]["status"], "cancelled");
    assert_eq!(m2_task_res["turn_cancelled"], false);
    assert!(m2_task_res["cancel_claimed"].is_null());
    assert!(
        m2_task_res["cancel_note"]
            .as_str()
            .is_some_and(|s| s.contains("missing boolean cancel_claimed"))
    );

    emit(&stdin, json!({"jsonrpc": "2.0", "method": "ext.shutdown"}));
    assert!(server.0.wait().unwrap().success());
    host.join().unwrap();
}

#[test]
fn v11_worker_turn_alerts_wake_router_without_resending_worker_prompts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router-session").unwrap();
    let cases = [
        ("crash", "failed", true),
        ("progress-crash", "failed", true),
        ("silent", "completed", true),
        ("reported", "completed", false),
        ("closed", "cancelled", false),
        ("active", "cancelled", true),
        ("direct", "failed", false),
        ("spoof-user", "failed", false),
        ("spoof-other", "failed", false),
        ("gap", "failed", false),
        ("recover", "failed", true),
    ];
    let mut expected = Vec::new();
    let mut events = Vec::new();
    let mut history = std::collections::HashMap::new();
    let mut gap_rid = String::new();
    let accept_send = || {
        let send = db.claim_effect("seed").unwrap();
        assert_eq!(send["kind"], "send");
        db.finish_effect(send["id"].as_str().unwrap(), "seed", "sent", &json!({}))
            .unwrap();
        send["payload"]["host_request_id"].clone()
    };
    for (sid, outcome, alert) in cases {
        let task = db
            .create_task(sid, "run", &json!([]), "CI", &Value::Null, "todo")
            .unwrap();
        let tid = task["id"].as_str().unwrap();
        let assignment = db
            .create_assignment(tid, "worker-c", &Value::Null, "run")
            .unwrap();
        let aid = assignment["id"].as_str().unwrap();
        let create = db.claim_effect("seed").unwrap();
        db.bind_assignment(aid, sid, create["id"].as_str(), Some("seed"))
            .unwrap();
        let mut message = accept_send();
        let turn = format!("turn-{sid}");
        match sid {
            "progress-crash" | "reported" => {
                db.add_report(
                    sid,
                    &turn,
                    "report",
                    "progress",
                    "working",
                    &json!([]),
                    None,
                    &json!({"revision":1}),
                    true,
                )
                .unwrap();
            }
            "closed" => {
                db.cancel_task_ui(tid, Some(1), None).unwrap();
            }
            "direct" => {
                db.register_direct_message("dm", "worker", aid, Some(sid), "private", None)
                    .unwrap();
                db.queue_direct_worker_send(
                    "dm",
                    aid,
                    "private",
                    &json!({
                        "session_id":sid,"turn_id":"direct","call_id":"dm","direct_message_id":"dm"
                    }),
                )
                .unwrap();
                message = accept_send();
                db.queue_send(aid, "queued task", &Value::Null).unwrap();
                accept_send();
            }
            _ => {}
        }
        let mut data = json!({"outcome":outcome});
        if outcome == "failed" {
            data["fault"] = json!({"code":"upstream_unavailable", "message":"internal detail", "headers":{"test":"private metadata"}});
        }
        if sid == "crash" {
            data["fault"]["code"] = json!(3001);
        }
        let source = match sid {
            "spoof-user" => json!({"kind":"user"}),
            "spoof-other" => json!({"kind":"automation","automation_id":"foreign"}),
            _ => json!({"kind":"automation","automation_id":"superagent"}),
        };
        if matches!(sid, "progress-crash" | "recover" | "gap") {
            let mut items = vec![json!({"kind":"user","turn_id":turn,"message_id":message,
                "source":{"kind":"automation","automation_id":"superagent"}})];
            if sid == "recover" {
                items.push(
                    json!({"kind":"turn_finished","turn_id":turn,"outcome":"failed",
                    "reason":"provider HTTP 503: secret-upstream-detail"}),
                );
            }
            history.insert(sid, items);
        }
        if sid == "gap" {
            gap_rid = format!("worker-alert-{aid}-{turn}");
        }
        if !matches!(sid, "progress-crash" | "recover") {
            events.push(json!({"jsonrpc":"2.0","method":"events.push","params":{
                "subscription_id":"worker-c","event":{"host_id":"host","agent_id":"worker-c",
                    "session_id":sid,"turn_id":turn,"kind":"message.bound","message_id":message,
                    "data":{"source":source}}
            }}));
        }
        if !matches!(sid, "recover" | "gap") {
            events.push(json!({"jsonrpc":"2.0","method":"events.push","params":{
                "subscription_id":"worker-c","event":{"host_id":"host","agent_id":"worker-c",
                    "session_id":sid,"turn_id":turn,"kind":"turn.finished","data":data}
            }}));
        }
        if alert {
            expected.push((
                format!("worker-alert-{aid}-{turn}"),
                tid.to_owned(),
                sid,
                outcome,
            ));
        }
    }
    events.push(events[1].clone()); // duplicate Host delivery
    let (mut server, stdin, stdout) = launch(&path);
    let (tx, rx) = mpsc::channel();
    let (wake_tx, wake_rx) = mpsc::channel();
    let (retry_tx, retry_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let (recovered_tx, recovered_rx) = mpsc::channel();
    let (gap_tx, gap_rx) = mpsc::channel();
    let responder = stdin.clone();
    let host = thread::spawn(move || {
        let mut recovery_reads = 0;
        let mut resubscribed = false;
        for line in BufReader::new(stdout).lines() {
            let f: Value = serde_json::from_str(&line.unwrap()).unwrap();
            let Some(method) = f["method"].as_str() else {
                tx.send(f).unwrap();
                continue;
            };
            let p = &f["params"];
            let sid = p["target"]["session_id"].as_str().unwrap_or_default();
            let agent = if sid == "router-session" {
                "router"
            } else {
                "worker-c"
            };
            let mut result = json!({"host_id":"host","session_id":sid,"agent_id":agent});
            match method {
                "agent.get" => {
                    result = json!({"id":p["target"]["agent_id"],"host_id":"host","name":"test"})
                }
                "session.get" => {
                    result = json!({"id":sid,"agent_id":agent,"mode":"persistent",
                    "status":"idle","origin":{"kind":"user"},"binding_revision":1,
                    "config":{"source":"native","web_search":"off"}})
                }
                "session.state" => {
                    if sid == "router-session" && resubscribed {
                        gap_tx.send(()).unwrap();
                    } else if sid == "router-session" && recovery_reads >= 10 {
                        recovered_tx.send(()).unwrap();
                    }
                    result["data"] = json!({"status":"idle","binding_revision":1});
                }
                "session.context" => {
                    result["data"] = json!({"occupancy":{"used_tokens":1,"window_tokens":1000}})
                }
                "session.history.read" => {
                    if sid == "recover" {
                        recovery_reads += 1;
                        if recovery_reads == 1 {
                            emit(
                                &responder,
                                json!({"jsonrpc":"2.0","id":f["id"],"error":{"code":3001,"message":"temporary failure"}}),
                            );
                            continue;
                        }
                        // Simulate pages shortened by the Host's byte limit. The
                        // completion is on page 1, the automation input on page 9.
                        let page = recovery_reads - 1;
                        assert_eq!(
                            p["request"]["cursor"].as_str().unwrap_or("1"),
                            page.to_string()
                        );
                        if page == 9 {
                            retry_tx.send(()).unwrap();
                            release_rx.recv_timeout(TIMEOUT).unwrap();
                        }
                        let filler = json!({"kind":"assistant","turn_id":"turn-recover"});
                        let items = match page {
                            1 => json!([filler, history["recover"][1]]),
                            9 => json!([history["recover"][0], filler]),
                            _ => json!([filler, filler]),
                        };
                        result["data"] = json!({"items":items,"next_cursor":(page<9).then(||(page+1).to_string())});
                    } else if sid == "gap" && resubscribed && p["request"]["cursor"].is_null() {
                        result["data"] = json!({"items":[{"kind":"user","turn_id":"turn-gap",
                            "message_id":"later-steer","source":{"kind":"automation","automation_id":"superagent"}}],
                            "next_cursor":"before-steer"});
                    } else {
                        result["data"] = json!({"items":history.get(sid).cloned().unwrap_or_default(),"next_cursor":null});
                    }
                }
                "events.subscribe" => {
                    let sub = &p["scope"]["agent_id"];
                    result = json!({"subscription_id":sub,"initial_states":[]});
                    // All pushes arrive BEFORE the subscription receipt. For crash,
                    // history is empty, so only replaying the binding and completion works.
                    if sub == "worker-c" {
                        assert!(
                            p["categories"]
                                .as_array()
                                .unwrap()
                                .iter()
                                .any(|v| v == "message")
                        );
                        if events.is_empty() {
                            resubscribed = true;
                            result["subscription_id"] = "worker-c-new".into();
                            // The original binding was before the gap. Only a later
                            // steer is replayed, and history has no completion event.
                            for event in [
                                json!({"kind":"message.bound","message_id":"later-steer","data":{"source":{"kind":"automation","automation_id":"superagent"}}}),
                                json!({"kind":"turn.finished","data":{"outcome":"failed","fault":{"code":3001}}}),
                            ] {
                                let mut e = event;
                                e["host_id"] = "host".into();
                                e["agent_id"] = "worker-c".into();
                                e["session_id"] = "gap".into();
                                e["turn_id"] = "turn-gap".into();
                                emit(
                                    &responder,
                                    json!({"jsonrpc":"2.0","method":"events.push","params":{"subscription_id":"worker-c-new","event":e}}),
                                );
                            }
                        } else {
                            for event in events.drain(..) {
                                emit(&responder, event);
                            }
                        }
                    }
                }
                "message.send" => {
                    assert_eq!(sid, "router-session", "unexpected automatic Worker resend");
                    assert!(p["text"].as_str().unwrap().contains("inbox wake"));
                    result["message_id"] = p["message_id"].clone();
                    result["result"] = json!({"delivery":"accepted"});
                    wake_tx.send(()).unwrap();
                }
                _ => panic!("unexpected method {method}"),
            }
            emit(
                &responder,
                json!({"jsonrpc":"2.0","id":f["id"],"result":result}),
            );
        }
    });
    emit(
        &stdin,
        json!({"jsonrpc":"2.0","id":1,"method":"ext.initialize","params":{
            "ext_protocol_version":4,"host_capabilities":["automation"],"extension_id":"superagent",
            "grants":["tools","automation","hooks.before_toolcall"],"settings":{
                "router_agent":"router","router_session":"router-session","chat_enabled":true,
                "helper_agent":HELPER,"worker_agents":["worker-a","worker-b","worker-c","worker-d"]}
        }}),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    emit(
        &stdin,
        json!({"jsonrpc":"2.0","id":2,"method":"ext.host_ready","params":{
            "host_id":"host","host_incarnation":"inc-v11","automation":{"id":"superagent","enabled":true,
                "agents":["router",HELPER,"worker-a","worker-b","worker-c","worker-d"],
                "permissions":{"allow_message_events":true}}
        }}),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    wake_rx.recv_timeout(TIMEOUT).expect("Router was not woken");
    retry_rx.recv_timeout(TIMEOUT).expect("no history retry");
    let client = ChatClient::new(&path);
    assert!(
        client.status().unwrap()["worker_alert_error"]
            .as_str()
            .unwrap()
            .contains("3001")
    );
    release_tx.send(()).unwrap();
    recovered_rx
        .recv_timeout(TIMEOUT)
        .expect("retry did not finish");
    assert_eq!(
        client.status().unwrap().get("worker_alert_error"),
        Some(&Value::Null)
    );
    emit(
        &stdin,
        json!({"jsonrpc":"2.0","id":3,"method":"tools.call","params":{
            "context":{"host_id":"host","agent_id":"router","session_id":"router-session","turn_id":"inspect"},
            "name":"superagent_inbox","call_id":"claim","arguments":{"action":"claim"}
        }}),
    );
    let claim = rx.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(claim["result"]["status"], "completed", "{claim}");
    let output: Value = serde_json::from_str(claim["result"]["output"].as_str().unwrap()).unwrap();
    let items = output["items"].as_array().unwrap();
    assert_eq!(items.len(), expected.len(), "{items:?}");
    for (item, (rid, tid, sid, outcome)) in items.iter().zip(expected) {
        assert_eq!(item["kind"], "worker_alert");
        assert_eq!(item["report_id"], rid);
        assert_eq!(item["task_id"], tid);
        let text = item["text"].as_str().unwrap();
        let body: Value = serde_json::from_str(text).unwrap();
        assert_eq!(body["session_id"], sid);
        assert_eq!(body["outcome"], outcome);
        assert_eq!(body["turn_id"], format!("turn-{sid}"));
        if sid == "recover" {
            assert!(body.get("reason").is_none());
            assert!(!text.contains("secret-upstream-detail"));
        } else if outcome == "failed" {
            assert_eq!(
                body["reason"],
                if sid == "progress-crash" {
                    "upstream_unavailable"
                } else {
                    "3001"
                }
            );
            assert!(!text.contains("private metadata"));
            assert!(!text.contains("internal detail"));
        }
    }
    emit(
        &stdin,
        json!({"jsonrpc":"2.0","method":"events.resync_required","params":{"subscription_id":"worker-c"}}),
    );
    gap_rx
        .recv_timeout(TIMEOUT)
        .expect("missing post-resync Router wake");
    let recovered = db.chat_get(&format!("report-{gap_rid}")).unwrap();
    assert_eq!(recovered["kind"], "worker_alert");
    assert_eq!(recovered["report_id"], gap_rid);
    emit(&stdin, json!({"jsonrpc":"2.0","method":"ext.shutdown"}));
    assert!(server.0.wait().unwrap().success());
    host.join().unwrap();
    let sends = db
        .all("SELECT id FROM effects WHERE kind='send'", [])
        .unwrap();
    assert_eq!(sends.len(), cases.len() + 2); // one seed per task + Direct + queued task
}

#[test]
fn v11_direct_turn_binding_from_push_and_history_precedes_settlement() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router-session").unwrap();
    let task = db
        .create_task("Build", "run", &json!([]), "CI", &Value::Null, "todo")
        .unwrap();
    let assignment = db
        .create_assignment(task["id"].as_str().unwrap(), "worker", &Value::Null, "run")
        .unwrap();
    let aid = assignment["id"].as_str().unwrap();
    let create = db.claim_effect("seed").unwrap();
    db.bind_assignment(aid, "ws", create["id"].as_str(), Some("seed"))
        .unwrap();
    let accept = || {
        let send = db.claim_effect("seed").unwrap();
        assert_eq!(send["kind"], "send");
        db.finish_effect(send["id"].as_str().unwrap(), "seed", "sent", &json!({}))
            .unwrap();
        send["payload"]["host_request_id"].clone()
    };
    accept();
    let queue = |id: &str| {
        db.register_direct_message(id, "worker", aid, Some("ws"), id, None)
            .unwrap();
        db.queue_direct_worker_send(
            id,
            aid,
            id,
            &json!({
                "session_id":"ws","turn_id":"direct","call_id":id,"direct_message_id":id
            }),
        )
        .unwrap();
        accept()
    };
    let pushed = queue("push");
    let historical = queue("history");
    let (mut server, stdin, stdout) = launch(&path);
    let (tx, rx) = mpsc::channel();
    let (before_tx, before_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let finished = Arc::new(AtomicBool::new(false));
    let finished_host = finished.clone();
    let responder = stdin.clone();
    let host = thread::spawn(move || {
        let mut first_poll = true;
        for line in BufReader::new(stdout).lines() {
            let f: Value = serde_json::from_str(&line.unwrap()).unwrap();
            let Some(method) = f["method"].as_str() else {
                tx.send(f).unwrap();
                continue;
            };
            let p = &f["params"];
            let sid = p["target"]["session_id"].as_str().unwrap_or_default();
            let agent = if sid == "router-session" {
                "router"
            } else {
                "worker"
            };
            let mut result = json!({"host_id":"host","session_id":sid,"agent_id":agent});
            match method {
                "agent.get" => {
                    result = json!({"id":p["target"]["agent_id"],"host_id":"host","name":"test"})
                }
                "session.get" => {
                    result = json!({"id":sid,"agent_id":agent,"mode":"persistent",
                    "status":"idle","origin":{"kind":"user"},"binding_revision":1,
                    "config":{"source":"native","web_search":"off"}})
                }
                "session.context" => {
                    result["data"] = json!({"occupancy":{"used_tokens":1,"window_tokens":1000}})
                }
                "events.subscribe" => {
                    let sub = &p["scope"]["agent_id"];
                    result = json!({"subscription_id":sub,"initial_states":[]});
                    if sub == "worker" {
                        emit(
                            &responder,
                            json!({"jsonrpc":"2.0","method":"events.push","params":{
                                "subscription_id":"worker","event":{"host_id":"host","agent_id":"worker",
                                    "session_id":"ws","turn_id":"live","kind":"message.bound","message_id":pushed,
                                    "data":{"source":{"kind":"automation","automation_id":"superagent"}}}
                            }}),
                        );
                    }
                }
                "session.state" => {
                    if sid == "ws" && first_poll {
                        first_poll = false;
                        before_tx.send(()).unwrap();
                        release_rx.recv_timeout(TIMEOUT).unwrap();
                    }
                    result["data"] = json!({"status":"idle","binding_revision":1});
                }
                "session.history.read" => {
                    let items = if sid != "ws" {
                        json!([])
                    } else if finished_host.load(Ordering::Acquire) {
                        // Long Turn: original inputs no longer appear in this window.
                        json!([
                            {"kind":"assistant","turn_id":"live","response":{"content":[{"type":"text","data":"finished"}]}},
                            {"kind":"turn_finished","turn_id":"live","outcome":"completed"}
                        ])
                    } else {
                        // A racing idle snapshot and partial output do not settle the Turn.
                        json!([
                            {"kind":"user","turn_id":"live","message_id":historical,"source":{"kind":"automation","automation_id":"superagent"}},
                            {"kind":"assistant","turn_id":"live","response":{"content":[{"type":"text","data":"partial"}]}}
                        ])
                    };
                    result["data"] = json!({"items":items,"next_cursor":null});
                }
                _ => panic!("unexpected method {method}"),
            }
            emit(
                &responder,
                json!({"jsonrpc":"2.0","id":f["id"],"result":result}),
            );
        }
    });
    emit(
        &stdin,
        json!({"jsonrpc":"2.0","id":1,"method":"ext.initialize","params":{
            "ext_protocol_version":4,"host_capabilities":["automation"],"extension_id":"superagent",
            "grants":["tools","automation","hooks.before_toolcall"],"settings":{
                "router_agent":"router","router_session":"router-session","chat_enabled":true,
                "helper_agent":HELPER,"worker_agents":["worker"]}
        }}),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    emit(
        &stdin,
        json!({"jsonrpc":"2.0","id":2,"method":"ext.host_ready","params":{
            "host_id":"host","host_incarnation":"inc-v11","automation":{"id":"superagent","enabled":true,
                "agents":["router",HELPER,"worker"],"permissions":{"allow_message_events":true}}
        }}),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    let rows = || {
        db.all("SELECT id,state,reply_turn_id,reply_text,answered_at FROM agent_direct_messages ORDER BY rowid", []).unwrap()
    };
    before_rx.recv_timeout(TIMEOUT).unwrap();
    let initial = rows();
    assert_eq!(initial[0]["reply_turn_id"], "live");
    assert_eq!(initial[0]["state"], "queued_effect");
    assert!(initial[1]["reply_turn_id"].is_null());
    release_tx.send(()).unwrap();
    let deadline = Instant::now() + TIMEOUT;
    while rows()[1]["reply_turn_id"].is_null() {
        assert!(Instant::now() < deadline, "missing history binding");
        thread::yield_now();
    }
    for row in rows() {
        assert_eq!(row["state"], "queued_effect");
        assert_eq!(row["reply_turn_id"], "live");
        assert!(row["reply_text"].is_null() && row["answered_at"].is_null());
    }
    finished.store(true, Ordering::Release);
    emit(
        &stdin,
        json!({"jsonrpc":"2.0","method":"events.push","params":{
            "subscription_id":"worker","event":{"host_id":"host","agent_id":"worker",
                "session_id":"ws","turn_id":"live","kind":"turn.finished","data":{"outcome":"completed"}}
        }}),
    );
    let deadline = Instant::now() + TIMEOUT;
    while rows().iter().any(|r| r["state"] != "answered") {
        assert!(Instant::now() < deadline, "bound messages never settled");
        thread::yield_now();
    }
    for row in rows() {
        assert_eq!(row["reply_text"], "finished");
        assert_eq!(row["reply_turn_id"], "live");
        assert!(row["answered_at"].is_i64());
    }
    emit(&stdin, json!({"jsonrpc":"2.0","method":"ext.shutdown"}));
    assert!(server.0.wait().unwrap().success());
    host.join().unwrap();
}

#[test]
fn v11_invalid_worker_cursor_restarts_and_other_sessions_reconcile_during_backoff() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router-session").unwrap();
    let seed = |sid: &str| {
        let task = db
            .create_task(sid, "run", &json!([]), "CI", &Value::Null, "todo")
            .unwrap();
        let assignment = db
            .create_assignment(task["id"].as_str().unwrap(), sid, &Value::Null, "run")
            .unwrap();
        let aid = assignment["id"].as_str().unwrap();
        let create = db.claim_effect("seed").unwrap();
        db.bind_assignment(aid, sid, create["id"].as_str(), Some("seed"))
            .unwrap();
        let send = db.claim_effect("seed").unwrap();
        db.finish_effect(send["id"].as_str().unwrap(), "seed", "sent", &json!({}))
            .unwrap();
        (aid.to_owned(), send["payload"]["host_request_id"].clone())
    };
    let (aid, a_mid) = seed("worker-a");
    let (bid, b_mid) = seed("worker-b");
    // A second unbound request forces a scan past the stale branch's first binding.
    db.queue_send(&aid, "queued follow-up", &Value::Null)
        .unwrap();
    let extra = db.claim_effect("seed").unwrap();
    db.finish_effect(extra["id"].as_str().unwrap(), "seed", "sent", &json!({}))
        .unwrap();
    let (mut server, stdin, stdout) = launch(&path);
    let (tx, rx) = mpsc::channel();
    let (wake_tx, wake_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();
    let allow_a = Arc::new(AtomicBool::new(false));
    let can_recover = allow_a.clone();
    let responder = stdin.clone();
    let host = thread::spawn(move || {
        let history = |turn: &str, mid: &Value| {
            json!([
                {"kind":"user","turn_id":turn,"message_id":mid,"source":{"kind":"automation","automation_id":"superagent"}},
                {"kind":"turn_finished","turn_id":turn,"outcome":"failed","reason":null}
            ])
        };
        let mut invalidated = false;
        let mut requested_resync = false;
        let mut b_subscribed_again = false;
        let mut recovered = false;
        for line in BufReader::new(stdout).lines() {
            let f: Value = serde_json::from_str(&line.unwrap()).unwrap();
            let Some(method) = f["method"].as_str() else {
                tx.send(f).unwrap();
                continue;
            };
            let p = &f["params"];
            let sid = p["target"]["session_id"].as_str().unwrap_or_default();
            let agent = if sid == "router-session" {
                "router"
            } else {
                sid
            };
            let mut result = json!({"host_id":"host","session_id":sid,"agent_id":agent});
            match method {
                "agent.get" => {
                    result = json!({"id":p["target"]["agent_id"],"host_id":"host","name":"test"})
                }
                "session.get" => {
                    result = json!({"id":sid,"agent_id":agent,"mode":"persistent",
                    "status":"idle","origin":{"kind":"user"},"binding_revision":1,
                    "config":{"source":"native","web_search":"off"}})
                }
                "session.context" => {
                    result["data"] = json!({"occupancy":{"used_tokens":1,"window_tokens":1000}})
                }
                "session.state" => {
                    if sid == "router-session" && recovered {
                        done_tx.send(()).unwrap();
                    }
                    result["data"] = json!({"status":"idle","binding_revision":1});
                }
                "events.subscribe" => {
                    let sub = p["scope"]["agent_id"].as_str().unwrap();
                    let id = if sub == "worker-b" && requested_resync {
                        b_subscribed_again = true;
                        "worker-b-new"
                    } else {
                        sub
                    };
                    result = json!({"subscription_id":id,"initial_states":[]});
                }
                "session.history.read" if sid == "worker-a" => {
                    let cursor = &p["request"]["cursor"];
                    if !invalidated {
                        let page = cursor.as_str().unwrap_or("1").parse::<usize>().unwrap();
                        if page == 9 {
                            invalidated = true;
                            emit(
                                &responder,
                                json!({"jsonrpc":"2.0","id":f["id"],"error":{
                                    "code":-32000,"message":"rejected","data":{"code":3503,"type":"SessionHistoryCursorInvalid"}
                                }}),
                            );
                            continue;
                        }
                        let items = if page == 1 {
                            history("stale", &a_mid)
                        } else {
                            json!([])
                        };
                        result["data"] = json!({"items":items,"next_cursor":(page+1).to_string()});
                    } else {
                        assert!(cursor.is_null(), "invalid cursor was reused: {cursor}");
                        if !can_recover.load(Ordering::Acquire) {
                            emit(
                                &responder,
                                json!({"jsonrpc":"2.0","id":f["id"],"error":{"code":3001,"message":"unavailable"}}),
                            );
                            if !requested_resync {
                                requested_resync = true;
                                emit(
                                    &responder,
                                    json!({"jsonrpc":"2.0","method":"events.resync_required","params":{"subscription_id":"worker-b"}}),
                                );
                            }
                            continue;
                        }
                        recovered = true;
                        result["data"] =
                            json!({"items":history("new-a", &a_mid),"next_cursor":null});
                    }
                }
                "session.history.read" => {
                    let items = if sid == "worker-b" && b_subscribed_again {
                        history("new-b", &b_mid)
                    } else {
                        json!([])
                    };
                    result["data"] = json!({"items":items,"next_cursor":null});
                }
                "message.send" => {
                    assert_eq!(sid, "router-session", "Worker must not be resent");
                    assert!(b_subscribed_again);
                    wake_tx.send(()).unwrap();
                    result["message_id"] = p["message_id"].clone();
                    result["result"] = json!({"delivery":"accepted"});
                }
                _ => panic!("unexpected method {method}"),
            }
            emit(
                &responder,
                json!({"jsonrpc":"2.0","id":f["id"],"result":result}),
            );
        }
    });
    emit(
        &stdin,
        json!({"jsonrpc":"2.0","id":1,"method":"ext.initialize","params":{
            "ext_protocol_version":4,"host_capabilities":["automation"],"extension_id":"superagent",
            "grants":["tools","automation","hooks.before_toolcall"],"settings":{
                "router_agent":"router","router_session":"router-session","chat_enabled":true,
                "helper_agent":HELPER,"worker_agents":["worker-a","worker-b"]}
        }}),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    emit(
        &stdin,
        json!({"jsonrpc":"2.0","id":2,"method":"ext.host_ready","params":{
            "host_id":"host","host_incarnation":"inc-v11","automation":{"id":"superagent","enabled":true,
                "agents":["router",HELPER,"worker-a","worker-b"],"permissions":{"allow_message_events":false}}
        }}),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    wake_rx
        .recv_timeout(TIMEOUT)
        .expect("B was blocked by A's retry");
    let client = ChatClient::new(&path);
    assert!(
        client.status().unwrap()["worker_alert_error"]
            .as_str()
            .unwrap()
            .contains("3001")
    );
    let alerts = || {
        db.all(
            "SELECT report_id FROM chat_messages WHERE kind='worker_alert' ORDER BY seq",
            [],
        )
        .unwrap()
    };
    let b = json!({"report_id":format!("worker-alert-{bid}-new-b")});
    assert_eq!(alerts().as_slice(), std::slice::from_ref(&b));
    allow_a.store(true, Ordering::Release);
    done_rx.recv_timeout(TIMEOUT).expect("A did not recover");
    assert_eq!(
        alerts(),
        [b, json!({"report_id":format!("worker-alert-{aid}-new-a")})]
    );
    assert_eq!(
        client.status().unwrap().get("worker_alert_error"),
        Some(&Value::Null)
    );
    emit(&stdin, json!({"jsonrpc":"2.0","method":"ext.shutdown"}));
    assert!(server.0.wait().unwrap().success());
    host.join().unwrap();
}

#[test]
fn v123_stdio_peer_modes_inspect_cancel_usage_and_paused_helper_clarify() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router-session").unwrap();

    let (mut server, stdin, stdout) = launch(&path);
    let (tx, rx) = mpsc::channel::<Value>();
    let sent_worker_msgs: Arc<Mutex<Vec<(String, String, String)>>> =
        Arc::new(Mutex::new(Vec::new()));
    let sent_capture = sent_worker_msgs.clone();
    let worker_a_sub = Arc::new(AtomicBool::new(false));
    let worker_a_sub_flag = worker_a_sub.clone();
    let router_history = Arc::new(Mutex::new(json!([])));
    let history_capture = router_history.clone();
    let active = Arc::new(Mutex::new(Value::Null));
    let host_active = active.clone();
    let responder = stdin.clone();
    let host = thread::spawn(move || {
        let mut next_sess = 0usize;
        let mut sess_agents: std::collections::HashMap<String, String> =
            std::collections::HashMap::from([("router-session".to_owned(), "router".to_owned())]);
        for line in BufReader::new(stdout).lines() {
            let f: Value = serde_json::from_str(&line.unwrap()).unwrap();
            let Some(method) = f["method"].as_str() else {
                tx.send(f).unwrap();
                continue;
            };
            let p = &f["params"];
            let sid = p["target"]["session_id"].as_str().unwrap_or("");
            let agent_for_sid = sess_agents
                .get(sid)
                .map(String::as_str)
                .or_else(|| p["target"]["agent_id"].as_str())
                .unwrap_or("worker-a")
                .to_owned();
            let mut result = json!({"host_id":"host","session_id":sid,"agent_id":agent_for_sid});
            match method {
                "agent.get" => {
                    let aid = p["target"]["agent_id"].as_str().unwrap_or("");
                    let key = match aid {
                        "worker-a" => "sa-worker-alpha",
                        "worker-b" => "sa-worker-beta",
                        "router" => "sa-router",
                        _ => "sa-helper",
                    };
                    result = json!({
                        "id": aid,
                        "host_id": "host",
                        "data": {
                            "configuration": {
                                "key": key,
                                "session_defaults": {"model": "default", "reasoning": "auto"}
                            }
                        }
                    });
                }
                "events.subscribe" => {
                    let target_agent = p["scope"]["agent_id"].as_str().unwrap_or("router");
                    if target_agent == "worker-a" {
                        worker_a_sub_flag.store(true, Ordering::Release);
                    }
                    result = json!({
                        "subscription_id": format!("sub-{target_agent}"),
                        "initial_states": []
                    });
                }
                "session.create" => {
                    next_sess += 1;
                    let created_sid = format!("ws-{next_sess}");
                    let aid = p["target"]["agent_id"].as_str().unwrap_or("worker-a");
                    sess_agents.insert(created_sid.clone(), aid.to_owned());
                    result = json!({
                        "host_id": "host",
                        "agent_id": aid,
                        "session_id": created_sid,
                        "operation_id": p["operation_id"],
                        "result": {"steps": {"session": {"status": "succeeded"}}}
                    });
                }
                "session.get" => {
                    result = json!({
                        "id": sid,
                        "host_id": "host",
                        "agent_id": agent_for_sid,
                        "mode": "persistent",
                        "status": "idle",
                        "origin": {"kind": "user"},
                        "binding_revision": 1,
                        "config": {"source": "native", "web_search": "off"}
                    });
                }
                "turn.cancel" => {
                    assert_eq!(sid, "ws-1");
                    assert!(
                        matches!(p["turn_id"].as_str(), Some("cancel-me" | "unknown-receipt")),
                        "{p}"
                    );
                    assert_eq!(p["keep_inbox"], true);
                    *host_active.lock().unwrap() = Value::Null;
                    result["operation_id"] = p["operation_id"].clone();
                    result["turn_id"] = p["turn_id"].clone();
                    if p["turn_id"] == "cancel-me" {
                        result["result"] = json!({"cancel_claimed":true,"turn_state":"cancelled"});
                    }
                }
                "session.state" if sid == "ws-1" => {
                    let current = host_active.lock().unwrap().clone();
                    result["data"] = json!({"status":if current.is_null(){"idle"}else{"running"},"binding_revision":1,"active_turn_id":current.as_str()});
                }
                "session.state" => {
                    result["data"] = json!({
                        "status": "idle",
                        "binding_revision": 1,
                        "active_turn_id": null
                    });
                }
                "session.context" => {
                    result["data"] = json!({
                        "model": "default",
                        "history":{"latest_response":{"usage":{"cache_write_tokens":4,"provider_input_tokens":120,"provider_output_tokens":8}}},
                        "reasoning": "auto",
                        "occupancy": {"used_tokens": 100, "window_tokens": 8000, "source": "live"}
                    });
                }
                "session.history.read" if sid == "router-session" => {
                    result["data"] =
                        json!({"items":history_capture.lock().unwrap().clone(),"next_cursor":null});
                }
                "session.history.read"
                    if sid == "ws-2"
                        && (p["request"]["limit"] == 17
                            || p["request"]["cursor"]
                                .as_str()
                                .is_some_and(|v| v.starts_with("usage-"))) =>
                {
                    let n = p["request"]["cursor"]
                        .as_str()
                        .map_or(0, |v| v[6..].parse::<usize>().unwrap());
                    result["data"] = json!({"items":[{"kind":"assistant","position":100-n,"response":{"usage":{"input_tokens":10,"output_tokens":2}}}],"next_cursor":format!("usage-{}",n+1)});
                }
                "session.history.read" => {
                    let items = if sid == "ws-1" {
                        let mid = sent_capture
                            .lock()
                            .unwrap()
                            .iter()
                            .find(|(s, _, _)| s == "ws-1")
                            .map(|(_, m, _)| m.clone());
                        if let Some(m) = mid {
                            json!([{
                                "position": 1,
                                "kind": "user",
                                "turn_id": "wt-a1",
                                "message_id": m,
                                "source": {"kind": "automation", "automation_id": "superagent"}
                            },{"kind":"assistant","turn_id":"wt-a1","position":2,"response":{"usage":{"provider_input_tokens":100,"input_tokens":15,"cache_read_tokens":80,"cache_write_tokens":5,"output_tokens":4,"reasoning_tokens":1}}},
                            {"kind":"assistant","turn_id":"wt-a1","position":3,"response":{"usage":{"input_tokens":10,"cache_read_tokens":10,"output_tokens":6,"reasoning_tokens":2}}}])
                        } else {
                            json!([])
                        }
                    } else {
                        json!([])
                    };
                    result["data"] = json!({"items": items, "next_cursor": null});
                }
                "message.send" => {
                    let mid = p["message_id"].as_str().unwrap_or("").to_owned();
                    let text = p["text"].as_str().unwrap_or("").to_owned();
                    if text.contains("Need JSON schema")
                        || text.contains("Use 30 days retention")
                        || text.contains("coordinate-now")
                    {
                        assert_eq!(p["mode"], "steer");
                    }
                    if sid != "router-session" {
                        sent_capture
                            .lock()
                            .unwrap()
                            .push((sid.to_owned(), mid.clone(), text));
                    }
                    result["message_id"] = json!(mid);
                    result["result"] = json!({"delivery": "accepted"});
                }
                _ => panic!("unexpected reverse RPC method {method}"),
            }
            emit(
                &responder,
                json!({"jsonrpc":"2.0","id":f["id"],"result":result}),
            );
        }
    });

    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "ext.initialize",
            "params": {
                "ext_protocol_version": 4,
                "host_capabilities": ["automation"],
                "extension_id": "superagent",
                "grants": ["tools", "automation", "hooks.before_toolcall"],
                "settings": {
                    "router_agent": "router",
                    "router_session": "router-session",
                    "chat_enabled": true,
                    "helper_agent": HELPER,
                    "worker_agents": ["worker-a", "worker-b"]
                }
            }
        }),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "ext.host_ready",
            "params": {
                "host_id": "host",
                "host_incarnation": "inc-v12",
                "automation": {
                    "id": "superagent",
                    "enabled": true,
                    "agents": ["router", HELPER, "worker-a", "worker-b"],
                    "permissions": {"allow_message_events": true}
                }
            }
        }),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());

    let client = ChatClient::new(&path);
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if let Ok(st) = client.status()
            && st["agent_names"]["worker-a"] == "sa-worker-alpha"
            && st["agent_names"]["worker-b"] == "sa-worker-beta"
        {
            break;
        }
        assert!(Instant::now() < deadline, "agent_profiles did not hydrate");
        thread::sleep(Duration::from_millis(30));
    }
    let profiles = db.load_agent_profiles().unwrap();
    assert_eq!(
        profiles.get("worker-a").map(String::as_str),
        Some("sa-worker-alpha")
    );
    assert_eq!(
        profiles.get("worker-b").map(String::as_str),
        Some("sa-worker-beta")
    );

    client
        .submit(USER, "[Project: ledger-v12]\nBuild API and CLI")
        .unwrap();
    let mut req_id = 10;
    let mut call_tool = |agent: &str, sid: &str, turn: &str, name: &str, args: Value| -> Value {
        req_id += 1;
        emit(
            &stdin,
            json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "method": "tools.call",
                "params": {
                    "name": name,
                    "call_id": format!("call-{req_id}"),
                    "context": {
                        "host_id": "host",
                        "agent_id": agent,
                        "session_id": sid,
                        "turn_id": turn
                    },
                    "arguments": args
                }
            }),
        );
        rx.recv_timeout(TIMEOUT).unwrap()
    };

    let claimed = call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_inbox",
        json!({"action":"claim"}),
    );
    assert_eq!(claimed["result"]["status"], "completed");

    let missing_kind = call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_reply",
        json!({"reply_to":USER,"text":"missing kind"}),
    );
    assert_eq!(missing_kind["result"]["status"], "failed");
    assert!(
        missing_kind["result"]["output"]
            .as_str()
            .unwrap()
            .contains("kind required")
    );
    let bad_msg = call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_message",
        json!({"action":"list"}),
    );
    assert_eq!(bad_msg["result"]["status"], "failed");
    let bad_reply = call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_reply",
        json!({"reply_to":USER,"text":"Working...","kind":"progress"}),
    );
    assert_eq!(bad_reply["result"]["status"], "failed");

    let t1_res = call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_task",
        json!({"action":"create","title":"API","goal":"build api","scope":"ledger-v12","source_message_id":USER}),
    );
    let t1_id = serde_json::from_str::<Value>(t1_res["result"]["output"].as_str().unwrap())
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let t2_res = call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_task",
        json!({"action":"create","title":"CLI","goal":"build cli","scope":"ledger-v12","source_message_id":USER}),
    );
    let t2_id = serde_json::from_str::<Value>(t2_res["result"]["output"].as_str().unwrap())
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();

    let a1_res = call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_assign",
        json!({"action":"create","task_id":t1_id,"worker_profile":"worker-a","prompt":"Build API","source_message_id":USER}),
    );
    let a1_id = serde_json::from_str::<Value>(a1_res["result"]["output"].as_str().unwrap())
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let a2_res = call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_assign",
        json!({"action":"create","task_id":t2_id,"worker_profile":"worker-b","prompt":"Build CLI","source_message_id":USER}),
    );
    assert_eq!(a2_res["result"]["status"], "completed");
    let a2_id = serde_json::from_str::<Value>(a2_res["result"]["output"].as_str().unwrap())
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();

    let ack_res = call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_reply",
        json!({"reply_to":USER,"text":"Dispatched API & CLI","kind":"ack","task_id":t1_id,"finish":true}),
    );
    assert_eq!(ack_res["result"]["status"], "completed");

    let deadline = Instant::now() + TIMEOUT;
    loop {
        if sent_worker_msgs.lock().unwrap().len() >= 2 {
            break;
        }
        assert!(Instant::now() < deadline, "worker sends not delivered");
        thread::sleep(Duration::from_millis(30));
    }
    let (ws1_mid, ws2_text) = {
        let msgs = sent_worker_msgs.lock().unwrap();
        assert!(
            msgs.iter()
                .any(|(_, _, txt)| txt.contains("[Project Peers]")),
            "expected [Project Peers] injection in worker dispatch: {msgs:?}"
        );
        let w1 = msgs.iter().find(|(s, _, _)| s == "ws-1").unwrap().1.clone();
        let w2 = msgs.iter().find(|(s, _, _)| s == "ws-2").unwrap().2.clone();
        (w1, w2)
    };
    assert!(ws2_text.contains("superagent_message"));
    let deadline = Instant::now() + TIMEOUT;
    while !worker_a_sub.load(Ordering::Acquire) {
        assert!(Instant::now() < deadline, "worker-a subscription not ready");
        thread::sleep(Duration::from_millis(20));
    }

    let output = |res: Value| -> Value {
        assert_eq!(res["result"]["status"], "completed", "{res}");
        serde_json::from_str(res["result"]["output"].as_str().unwrap()).unwrap()
    };
    let inspected = output(call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_assign",
        json!({"action":"inspect","assignment_id":a1_id}),
    ));
    assert_eq!(inspected["state"]["status"], "idle");
    assert_eq!(inspected["context"]["cache_write_tokens"], 4);
    assert_eq!(inspected["context"]["provider_input_tokens"], 120);
    assert_eq!(inspected["context"]["provider_output_tokens"], 8);
    assert_eq!(
        inspected["usage_summary"],
        json!({"requests":2,"input_tokens":25,"cache_read_tokens":90,"cache_write_tokens":5,"total_input_tokens":120,"output_tokens":10,"reasoning_tokens":3,"cache_hit_pct":75.0,"complete":true})
    );
    let turn = client
        .inspect_session("worker", "turn:ws-1:wt-a1", None, 6)
        .unwrap();
    assert_eq!(turn["usage_summary"], inspected["usage_summary"]);
    let truncated = client.inspect_session("worker", "ws-2", None, 17).unwrap();
    assert_eq!(truncated["usage_summary"]["requests"], 8);
    assert_eq!(truncated["usage_summary"]["complete"], false);
    assert!(truncated["usage_summary"]["cache_hit_pct"].is_null());
    assert_eq!(truncated["next_cursor"], "usage-1");
    assert!(client.inspect_session("worker", "ws-2", None, 6).unwrap()["usage_summary"].is_null());
    let list_res = call_tool(
        "worker-a",
        "ws-1",
        "wt-a1",
        "superagent_message",
        json!({"action":"list"}),
    );
    assert_eq!(list_res["result"]["status"], "completed");
    let list_out: Value =
        serde_json::from_str(list_res["result"]["output"].as_str().unwrap()).unwrap();
    assert_eq!(list_out["peers"].as_array().unwrap().len(), 1);
    assert_eq!(list_out["peers"][0]["task_title"], "CLI");

    let peer_res = call_tool(
        "worker-a",
        "ws-1",
        "wt-a1",
        "superagent_message",
        json!({"action":"send","to":"peers","kind":"question","mode":"steer","text":"Need JSON schema for export"}),
    );
    assert_eq!(peer_res["result"]["status"], "completed");

    let deadline = Instant::now() + TIMEOUT;
    loop {
        if sent_worker_msgs
            .lock()
            .unwrap()
            .iter()
            .any(|(s, _, txt)| s == "ws-2" && txt.contains("[Project Peer Message"))
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "peer message not delivered to ws-2"
        );
        thread::sleep(Duration::from_millis(30));
    }

    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "method": "events.push",
            "params": {
                "subscription_id": "sub-worker-a",
                "event": {
                    "host_id": "host",
                    "agent_id": "worker-a",
                    "session_id": "ws-1",
                    "kind": "session.state",
                    "data": {"status": "running", "active_turn_id": "wt-a1"}
                }
            }
        }),
    );
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let st = client.status().unwrap();
        if st["session_overlays"]["ws-1"]["active_turn_id"] == "wt-a1" {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "active_turn_id not reflected in session_overlays"
        );
        thread::sleep(Duration::from_millis(25));
    }

    let rep_res = call_tool(
        "worker-a",
        "ws-1",
        "wt-a1",
        "superagent_report",
        json!({"kind":"paused","waiting_for":"coordinator","summary":"Need confirmation on retention days"}),
    );
    assert_eq!(rep_res["result"]["status"], "completed");
    let rep_id = serde_json::from_str::<Value>(rep_res["result"]["output"].as_str().unwrap())
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();

    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "method": "events.push",
            "params": {
                "subscription_id": "sub-worker-a",
                "event": {
                    "host_id": "host",
                    "agent_id": "worker-a",
                    "session_id": "ws-1",
                    "turn_id": "wt-a1",
                    "message_id": ws1_mid,
                    "kind": "message.bound",
                    "data": {"source": {"kind": "automation", "automation_id": "superagent"}}
                }
            }
        }),
    );
    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "method": "events.push",
            "params": {
                "subscription_id": "sub-worker-a",
                "event": {
                    "host_id": "host",
                    "agent_id": "worker-a",
                    "session_id": "ws-1",
                    "turn_id": "wt-a1",
                    "kind": "turn.finished",
                    "data": {"outcome": "completed"}
                }
            }
        }),
    );

    let deadline = Instant::now() + TIMEOUT;
    loop {
        let rows = db
            .all(
                "SELECT outcome FROM send_executions WHERE session_id='ws-1' AND turn_id='wt-a1'",
                [],
            )
            .unwrap();
        if rows.first().and_then(|r| r["outcome"].as_str()) == Some("completed") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "send_executions settlement not persisted"
        );
        thread::sleep(Duration::from_millis(30));
    }

    let ui = ReadOnlyLedger::open(&path).unwrap();
    let detail = ui
        .thread_workflow_detail("project:ledger-v12")
        .unwrap()
        .unwrap();
    let exec_a = detail.runs[0]
        .steps
        .iter()
        .find(|s| {
            s.stage == StepStage::Execute && s.secondary_ref.as_deref() == Some(a1_id.as_str())
        })
        .unwrap();
    assert_eq!(exec_a.status, "paused");
    assert_eq!(exec_a.executor_name.as_deref(), Some("sa-worker-alpha"));
    let expected_cli_to = format!("CLI #{}", &a2_id[..6]);
    assert!(detail.runs[0].steps.iter().any(|s| {
        s.stage == StepStage::Peer
            && s.to_label.as_deref() == Some(expected_cli_to.as_str())
            && s.peer_task_title.as_deref() == Some("CLI")
    }));

    let deadline = Instant::now() + TIMEOUT;
    loop {
        if db.chat_get(&format!("report-{rep_id}")).is_ok() {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "paused report notify was not enqueued"
        );
        thread::sleep(Duration::from_millis(30));
    }
    let ub = "000000000000000000000000000000bb";
    db.submit(ub, "[Project: other]\nUnrelated research")
        .unwrap();
    let cl2 = call_tool(
        "router",
        "router-session",
        "rt-2",
        "superagent_inbox",
        json!({"action":"claim"}),
    );
    assert_eq!(cl2["result"]["status"], "completed");
    let cancel_args = json!({"action":"cancel","assignment_id":a1_id,"report_id":rep_id});
    let idle = output(call_tool(
        "router",
        "router-session",
        "rt-2",
        "superagent_assign",
        cancel_args.clone(),
    ));
    assert_eq!(idle["cancelled"], false);
    assert_eq!(idle["status"], "idle");
    let cancel_rpc = |request: i64, call: &str, args: &Value| {
        emit(
            &stdin,
            json!({"jsonrpc":"2.0","id":request,"method":"tools.call","params":{
                "name":"superagent_assign","call_id":call,"context":{"host_id":"host","agent_id":"router","session_id":"router-session","turn_id":"rt-2"},"arguments":args
            }}),
        );
        rx.recv_timeout(TIMEOUT).unwrap()
    };
    *active.lock().unwrap() = json!("cancel-me");
    let stopped = output(cancel_rpc(601, "cancel-1", &cancel_args));
    assert_eq!(stopped["cancelled"], true);
    assert_eq!(stopped["turn_id"], "cancel-me");
    assert!(stopped["operation_id"].is_string());
    *active.lock().unwrap() = json!("next-turn");
    assert_eq!(output(cancel_rpc(602, "cancel-1", &cancel_args)), stopped);
    let mut changed = cancel_args.clone();
    changed["keep_inbox"] = false.into();
    assert_eq!(
        cancel_rpc(603, "cancel-1", &changed)["result"]["status"],
        "failed"
    );
    assert_eq!(*active.lock().unwrap(), "next-turn");
    *active.lock().unwrap() = json!(false);
    let missing = cancel_rpc(604, "missing-turn", &cancel_args);
    assert_eq!(missing["result"]["status"], "failed");
    assert!(
        missing["result"]["output"]
            .as_str()
            .unwrap()
            .contains("active_turn_id")
    );
    for (id, turn) in [(605, "unknown-receipt"), (606, "next-turn")] {
        *active.lock().unwrap() = json!(turn);
        let failed = cancel_rpc(id, "uncertain", &cancel_args);
        assert_eq!(failed["result"]["status"], "failed");
        assert!(
            failed["result"]["output"]
                .as_str()
                .unwrap()
                .contains("unknown")
        );
    }
    assert_eq!(*active.lock().unwrap(), "next-turn");
    *active.lock().unwrap() = Value::Null;
    assert_eq!(db.get_assignment(&a1_id).unwrap()["session_id"], "ws-1");
    assert_eq!(db.get_task(&t1_id).unwrap()["status"], "in_progress");
    let gate = |id: i64, args: Value| {
        emit(
            &stdin,
            json!({"jsonrpc":"2.0","id":id,"method":"hook.before_toolcall","params":{"hook_id":"superagent-router-policy","host_id":"host","agent_id":"router","session_id":"router-session","turn_id":"rt-2","tool_call_id":"review-call","source":"native","tool_name":"agent","arguments":args}}),
        );
        rx.recv_timeout(TIMEOUT).unwrap()["result"]["decision"].clone()
    };
    let review = json!({"action":"create","agent":HELPER,"mode":"memory","allow_delegation":false,"member":"reviewer","text":format!("Superagent helper report-{rep_id}\nCheck retention, read only")});
    assert_eq!(gate(501, review.clone()), "allow");
    // The gate must re-read both project ownership and revision on every attempt.
    let set_project = |project: Option<&str>| {
        db.with_db(|c| {
            c.execute(
                "UPDATE chat_messages SET thread_id=? WHERE id=?",
                rusqlite::params![project, USER],
            )
            .map_err(|e| e.to_string())
        })
        .unwrap();
    };
    set_project(Some("project:other"));
    assert_eq!(gate(506, review.clone()), "deny");
    set_project(None);
    let set_revision = |revision: i64| {
        db.with_db(|c| {
            c.execute(
                "UPDATE report_revisions SET revision=? WHERE report_id=?",
                rusqlite::params![revision, rep_id],
            )
            .map_err(|e| e.to_string())
        })
        .unwrap();
    };
    set_revision(2);
    assert_eq!(gate(507, review.clone()), "deny");
    set_revision(1);
    assert_eq!(gate(508, review.clone()), "allow");
    let set_worker = |sid: &str| {
        db.with_db(|c| {
            c.execute(
                "UPDATE assignments SET session_id=? WHERE id=?",
                [sid, a1_id.as_str()],
            )
            .map_err(|e| e.to_string())
        })
        .unwrap();
    };
    set_worker("rotated-worker");
    assert_eq!(gate(509, review.clone()), "deny");
    set_worker("ws-1");
    let origin = |kind: Option<&str>| {
        db.with_db(|c| {
            c.execute(
                "UPDATE report_revisions SET origin_kind=? WHERE report_id=?",
                rusqlite::params![kind, rep_id],
            )
            .map_err(|e| e.to_string())
        })
        .unwrap();
    };
    origin(None);
    assert_eq!(gate(513, review.clone()), "deny");
    origin(Some("peer"));
    assert_eq!(gate(510, review.clone()), "deny");
    let rejected = cancel_rpc(607, "peer-cancel", &cancel_args);
    assert_eq!(rejected["result"]["status"], "failed");
    assert!(
        rejected["result"]["output"]
            .as_str()
            .unwrap()
            .contains("peer")
    );
    origin(Some("formal"));
    let mut forged = review.clone();
    forged["text"] = format!("Superagent helper report-{USER}\nForged").into();
    assert_eq!(gate(502, forged), "deny");
    let mut override_model = review.clone();
    override_model["model"] = "other".into();
    assert_eq!(gate(503, override_model), "deny");
    assert_eq!(gate(504, json!({"action":"wait"})), "deny");
    *router_history.lock().unwrap() = json!([
        {"position":1,"turn_id":"rt-2","kind":"assistant","response":{"content":[{"type":"tool_call","data":{"tool_call_id":"review-call","name":"agent","arguments":review}}]}},
        {"position":2,"turn_id":"rt-2","kind":"tool_result","name":"agent","tool_call_id":"review-call","delegations":[{"origin":{"turn_id":"rt-2","tool_call_id":"review-call"},"child":{"session_id":"review-session","agent_id":HELPER},"name":"reviewer","task_message_id":"review-task"}],"result":{"outcome":"success"}},
    ]);
    let collect = || json!({"action":"claim"});
    let again = output(call_tool(
        "router",
        "router-session",
        "rt-2",
        "superagent_inbox",
        collect(),
    ));
    assert!(
        again["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["id"] == ub)
    );
    assert_eq!(
        db.get_helper("review-session").unwrap()["paused_report_id"],
        rep_id
    );
    let ordinary = json!({"action":"send","target":"reviewer","text":format!("Superagent helper {ub}\nother project")});
    assert_eq!(gate(511, ordinary.clone()), "deny");
    assert_eq!(
        gate(
            512,
            json!({"action":"send","target":"reviewer","text":review["text"]})
        ),
        "allow"
    );
    let source = json!({"session_id":"router-session","turn_id":"rt-2","call_id":"manual-other","chat_message_id":ub});
    assert!(
        db.link_helper("review-session", HELPER, "review-task", "reviewer", &source)
            .unwrap_err()
            .contains("paused")
    );
    {
        let mut hist = router_history.lock().unwrap();
        hist.as_array_mut().unwrap().extend([
            json!({"position":3,"turn_id":"rt-2","kind":"assistant","response":{"content":[{"type":"tool_call","data":{"tool_call_id":"cross-send","name":"agent","arguments":ordinary}}]}}),
            json!({"position":4,"turn_id":"rt-2","kind":"tool_result","name":"agent","tool_call_id":"cross-send","delegations":[{"origin":{"turn_id":"rt-2","tool_call_id":"cross-send"},"child":{"session_id":"review-session","agent_id":HELPER},"name":"reviewer","task_message_id":"cross-task"}],"result":{"outcome":"success"}}),
        ]);
    }
    let scanned = output(call_tool(
        "router",
        "router-session",
        "rt-2",
        "superagent_inbox",
        collect(),
    ));
    assert!(scanned["helper_error"].is_null(), "{scanned}");
    assert!(
        db.all(
            "SELECT * FROM helper_dispatches WHERE task_message_id='cross-task'",
            []
        )
        .unwrap()
        .is_empty()
    );
    output(call_tool(
        "router",
        "router-session",
        "rt-2",
        "superagent_reply",
        json!({"reply_to":ub,"kind":"ack","text":"noted","finish":true}),
    ));
    output(call_tool(
        "router",
        "router-session",
        "rt-2",
        "superagent_inbox",
        json!({"action":"finish","message_id":format!("report-{rep_id}")}),
    ));
    assert_eq!(gate(505, review.clone()), "deny");
    router_history.lock().unwrap().as_array_mut().unwrap().push(json!({"position":5,"turn_id":"rt-3","kind":"user","message_id":"review-result","in_reply_to":"review-task","text":"30 days","source":{"kind":"agent","relation":"child","message_kind":"result","source":{"session_id":"review-session","agent_id":HELPER}}}));
    let returned = output(call_tool(
        "router",
        "router-session",
        "rt-3",
        "superagent_inbox",
        json!({"action":"claim"}),
    ));
    assert_eq!(
        returned["items"][0]["paused_report_id"], rep_id,
        "{returned}"
    );
    assert_eq!(returned["items"][0]["assignment_id"], a1_id);
    assert_eq!(
        db.get_helper("review-session").unwrap()["source_message_id"],
        USER
    );
    set_worker("rotated-worker");
    for args in [
        cancel_args,
        json!({"action":"clarify","assignment_id":a1_id,"report_id":rep_id,"prompt":"stale"}),
        json!({"action":"broadcast","scope":"ledger-v12","report_id":rep_id,"prompt":"stale"}),
    ] {
        let denied = call_tool(
            "router",
            "router-session",
            "rt-3",
            "superagent_assign",
            args,
        );
        assert_eq!(denied["result"]["status"], "failed", "{denied}");
        assert!(
            denied["result"]["output"]
                .as_str()
                .unwrap()
                .contains("session"),
            "{denied}"
        );
    }
    set_worker("ws-1");
    let clarify_res = call_tool(
        "router",
        "router-session",
        "rt-3",
        "superagent_assign",
        json!({"action":"clarify","assignment_id":a1_id,"report_id":rep_id,"mode":"steer","prompt":"Use 30 days retention per spec."}),
    );
    assert_eq!(
        clarify_res["result"]["status"], "completed",
        "{clarify_res}"
    );

    let deadline = Instant::now() + TIMEOUT;
    loop {
        if sent_worker_msgs
            .lock()
            .unwrap()
            .iter()
            .any(|(s, _, txt)| s == "ws-1" && txt.contains("Use 30 days retention per spec."))
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "clarify send not delivered to ws-1"
        );
        thread::sleep(Duration::from_millis(30));
    }

    let follow = "ab123456789012345678901234567890";
    output(call_tool(
        "router",
        "router-session",
        "rt-3",
        "superagent_inbox",
        json!({"action":"finish","message_id":"report-helper-review-result"}),
    ));
    client
        .submit_in_thread_reply(follow, "coordinate", None, Some(USER))
        .unwrap();
    let quoted = output(call_tool(
        "router",
        "router-session",
        "rt-4",
        "superagent_inbox",
        json!({"action":"claim"}),
    ));
    assert_eq!(quoted["items"][0]["quoted"]["id"], USER);
    let group = output(call_tool(
        "router",
        "router-session",
        "rt-4",
        "superagent_assign",
        json!({"action":"broadcast","mode":"steer","scope":"ledger-v12","source_message_id":follow,"prompt":"coordinate-now"}),
    ));
    assert_eq!(group["sent"].as_array().unwrap().len(), 2);
    let send = output(call_tool(
        "router",
        "router-session",
        "rt-4",
        "superagent_assign",
        json!({"action":"send","assignment_id":a1_id,"source_message_id":follow,"prompt":"coordinate-now","mode":"steer"}),
    ));
    assert_eq!(send["payload"]["mode"], "steer");
    emit(&stdin, json!({"jsonrpc":"2.0","method":"ext.shutdown"}));
    assert!(server.0.wait().unwrap().success());
    host.join().unwrap();
}

#[test]
fn v12_audit_stdio_h6_reconcile_h7_peer_report_m6_peer_skip_l2_enum() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router-session").unwrap();

    let (mut server, stdin, stdout) = launch(&path);
    let (tx, rx) = mpsc::channel::<Value>();
    let responder = stdin.clone();
    let sent_worker_msgs: Arc<Mutex<Vec<(String, String, String)>>> =
        Arc::new(Mutex::new(Vec::new()));
    let sent_capture = sent_worker_msgs.clone();
    let history_by_sid: Arc<Mutex<std::collections::HashMap<String, Vec<Value>>>> =
        Arc::new(Mutex::new(std::collections::HashMap::new()));
    let hist_capture = history_by_sid.clone();
    let hold_ws2_info = Arc::new(AtomicBool::new(false));
    let hold_ws2_capture = hold_ws2_info.clone();
    let ws2_info_hit = Arc::new(AtomicBool::new(false));
    let ws2_hit_capture = ws2_info_hit.clone();
    let fail_next_ws1_send = Arc::new(AtomicBool::new(false));
    let fail_ws1_capture = fail_next_ws1_send.clone();

    let host = thread::spawn(move || {
        let mut next_sess = 0usize;
        let mut sess_agents: std::collections::HashMap<String, String> =
            std::collections::HashMap::from([("router-session".to_owned(), "router".to_owned())]);
        for line in BufReader::new(stdout).lines() {
            let f: Value = serde_json::from_str(&line.unwrap()).unwrap();
            let Some(method) = f["method"].as_str() else {
                tx.send(f).unwrap();
                continue;
            };
            let p = &f["params"];
            let sid = p["target"]["session_id"].as_str().unwrap_or("");
            let agent_for_sid = sess_agents
                .get(sid)
                .map(String::as_str)
                .or_else(|| p["target"]["agent_id"].as_str())
                .unwrap_or("worker-a")
                .to_owned();
            let mut result = json!({
                "host_id": "host",
                "agent_id": agent_for_sid,
                "session_id": sid,
                "data": {}
            });
            match method {
                "agent.get" => {
                    let aid = p["agent_id"]
                        .as_str()
                        .or_else(|| p["target"]["agent_id"].as_str())
                        .unwrap_or("");
                    let display = match aid {
                        "worker-a" => "sa-worker-alpha",
                        "worker-b" => "sa-worker-beta",
                        "router" => "sa-router",
                        other => other,
                    };
                    result = json!({
                        "host_id": "host",
                        "agent_id": aid,
                        "data": { "configuration": { "key": display } }
                    });
                }
                "events.subscribe" => {
                    let sub_agent = p["scope"]["agent_id"].as_str().unwrap_or("router");
                    result = json!({
                        "subscription_id": format!("sub-{sub_agent}"),
                        "initial_states": []
                    });
                }
                "session.create" => {
                    next_sess += 1;
                    let created_sid = format!("ws-{next_sess}");
                    let aid = p["target"]["agent_id"].as_str().unwrap_or("worker-a");
                    sess_agents.insert(created_sid.clone(), aid.to_owned());
                    result = json!({
                        "host_id": "host",
                        "agent_id": aid,
                        "session_id": created_sid,
                        "operation_id": p["operation_id"],
                        "result": {"steps": {"session": {"status": "succeeded"}}}
                    });
                }
                "session.get" => {
                    if sid == "ws-2" && hold_ws2_capture.load(Ordering::Acquire) {
                        ws2_hit_capture.store(true, Ordering::Release);
                        let hold_flag = hold_ws2_capture.clone();
                        let resp_tx = responder.clone();
                        let req_id = f["id"].clone();
                        let sid_owned = sid.to_owned();
                        let agent_owned = agent_for_sid.clone();
                        thread::spawn(move || {
                            let hold_until = Instant::now() + Duration::from_secs(5);
                            while hold_flag.load(Ordering::Acquire) && Instant::now() < hold_until {
                                thread::sleep(Duration::from_millis(5));
                            }
                            emit(
                                &resp_tx,
                                json!({
                                    "jsonrpc": "2.0",
                                    "id": req_id,
                                    "result": {
                                        "id": sid_owned,
                                        "host_id": "host",
                                        "agent_id": agent_owned,
                                        "mode": "persistent",
                                        "status": "idle",
                                        "origin": {"kind": "user"},
                                        "binding_revision": 1,
                                        "config": {"source": "native", "web_search": "off"}
                                    }
                                }),
                            );
                        });
                        continue;
                    }
                    result = json!({
                        "id": sid,
                        "host_id": "host",
                        "agent_id": agent_for_sid,
                        "mode": "persistent",
                        "status": "idle",
                        "origin": {"kind": "user"},
                        "binding_revision": 1,
                        "config": {"source": "native", "web_search": "off"}
                    });
                }
                "session.state" => {
                    result["data"] = json!({
                        "status": "idle",
                        "binding_revision": 1,
                        "active_turn_id": null
                    });
                }
                "session.context" => {
                    result["data"] = json!({
                        "model": "default",
                        "reasoning": "auto",
                        "occupancy": {"used_tokens": 100, "window_tokens": 8000, "source": "live"}
                    });
                }
                "session.history.read" => {
                    let items = hist_capture
                        .lock()
                        .unwrap()
                        .get(sid)
                        .cloned()
                        .unwrap_or_default();
                    result["data"] = json!({"items": items, "next_cursor": null});
                }
                "message.send" => {
                    let mid = p["message_id"].as_str().unwrap_or("").to_owned();
                    let text = p["text"].as_str().unwrap_or("").to_owned();
                    if sid == "ws-1" && fail_ws1_capture.swap(false, Ordering::AcqRel) {
                        // Return an unconfirmed/incomplete delivery receipt so scheduler marks effect 'unknown'.
                        result["message_id"] = json!(mid);
                        result["result"] = json!({"delivery": "uncertain"});
                    } else {
                        if sid != "router-session" {
                            sent_capture
                                .lock()
                                .unwrap()
                                .push((sid.to_owned(), mid.clone(), text));
                        }
                        result["message_id"] = json!(mid);
                        result["result"] = json!({"delivery": "accepted"});
                    }
                }
                _ => panic!("unexpected reverse RPC method {method}"),
            }
            emit(
                &responder,
                json!({"jsonrpc":"2.0","id":f["id"],"result":result}),
            );
        }
    });

    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "ext.initialize",
            "params": {
                "ext_protocol_version": 4,
                "host_capabilities": ["automation"],
                "extension_id": "superagent",
                "grants": ["tools", "automation", "hooks.before_toolcall"],
                "settings": {
                    "router_agent": "router",
                    "router_session": "router-session",
                    "chat_enabled": true,
                    "helper_agent": HELPER,
                    "worker_agents": ["worker-a", "worker-b"]
                }
            }
        }),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "ext.host_ready",
            "params": {
                "host_id": "host",
                "host_incarnation": "inc-v12-audit",
                "automation": {
                    "id": "superagent",
                    "enabled": true,
                    "agents": ["router", HELPER, "worker-a", "worker-b"],
                    "permissions": {"allow_message_events": true}
                }
            }
        }),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());

    let client = ChatClient::new(&path);
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if let Ok(st) = client.status()
            && st["agent_names"]["worker-a"] == "sa-worker-alpha"
            && st["agent_names"]["worker-b"] == "sa-worker-beta"
        {
            break;
        }
        assert!(Instant::now() < deadline, "server did not finish startup");
        thread::sleep(Duration::from_millis(30));
    }

    let mut next_id = 10i64;
    let mut call_tool = |agent: &str, sid: &str, turn: &str, name: &str, args: Value| -> Value {
        let id = next_id;
        next_id += 1;
        emit(
            &stdin,
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools.call",
                "params": {
                    "name": name,
                    "call_id": format!("call-{id}"),
                    "arguments": args,
                    "context": {
                        "host_id": "host",
                        "agent_id": agent,
                        "session_id": sid,
                        "turn_id": turn
                    }
                }
            }),
        );
        rx.recv_timeout(TIMEOUT).unwrap()
    };

    let u1 = "12121212121212121212121212121212";
    db.submit(u1, "[Project: audit-e2e]\nBuild core and cli")
        .unwrap();
    let cl = call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_inbox",
        json!({"action":"claim"}),
    );
    assert_eq!(cl["result"]["status"], "completed");

    let t1_res = call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_task",
        json!({"action":"create","title":"Core","goal":"build core","scope":"audit-e2e","source_message_id":u1,"status":"todo"}),
    );
    let t1_id = serde_json::from_str::<Value>(t1_res["result"]["output"].as_str().unwrap())
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let t2_res = call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_task",
        json!({"action":"create","title":"CLI","goal":"build cli","scope":"audit-e2e","source_message_id":u1,"status":"todo"}),
    );
    let t2_id = serde_json::from_str::<Value>(t2_res["result"]["output"].as_str().unwrap())
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();

    let a1_res = call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_assign",
        json!({"action":"create","task_id":t1_id,"worker_profile":"worker-a","prompt":"Work on Core","source_message_id":u1}),
    );
    let a1_id = serde_json::from_str::<Value>(a1_res["result"]["output"].as_str().unwrap())
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let a2_res = call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_assign",
        json!({"action":"create","task_id":t2_id,"worker_profile":"worker-b","prompt":"Work on CLI","source_message_id":u1}),
    );
    let a2_id = serde_json::from_str::<Value>(a2_res["result"]["output"].as_str().unwrap())
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();

    // Wait for both workers to receive initial task dispatches.
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let list = sent_worker_msgs.lock().unwrap();
        if list.iter().any(|(s, _, _)| s == "ws-1") && list.iter().any(|(s, _, _)| s == "ws-2") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "workers did not receive initial sends"
        );
        drop(list);
        thread::sleep(Duration::from_millis(25));
    }

    // --- L2: Schema enum enforcement in tools.call ---
    let bad_rep = call_tool(
        "worker-a",
        "ws-1",
        "wt-enum",
        "superagent_report",
        json!({"kind":"waiting","summary":"legacy enum"}),
    );
    assert_eq!(bad_rep["result"]["status"], "failed");
    assert!(
        bad_rep["result"]["output"]
            .as_str()
            .unwrap()
            .contains("invalid enum argument")
    );
    let bad_reply = call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_reply",
        json!({"reply_to":u1,"text":"wip","kind":"progress"}),
    );
    assert_eq!(bad_reply["result"]["status"], "failed");
    assert!(
        bad_reply["result"]["output"]
            .as_str()
            .unwrap()
            .contains("invalid enum argument")
    );
    let bad_nested = call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_task",
        json!({"action":"update","task_id":t1_id,"changes":{"status":"bogus"},"source_message_id":u1}),
    );
    assert_eq!(bad_nested["result"]["status"], "failed");
    assert!(
        bad_nested["result"]["output"]
            .as_str()
            .unwrap()
            .contains("invalid enum argument")
    );

    // A peer wake inherits the existing current formal send, never the peer effect itself.
    let pm_ok = call_tool(
        "worker-a",
        "ws-1",
        "wt-a1",
        "superagent_message",
        json!({"action":"send","to":a2_id,"kind":"question","text":"Need CLI schema"}),
    );
    assert_eq!(pm_ok["result"]["status"], "completed");
    let deadline = Instant::now() + TIMEOUT;
    let peer_mid = loop {
        let found = sent_worker_msgs
            .lock()
            .unwrap()
            .iter()
            .find(|(s, _, txt)| s == "ws-2" && txt.contains("Need CLI schema"))
            .map(|(_, m, _)| m.clone());
        if let Some(m) = found {
            break m;
        }
        assert!(
            Instant::now() < deadline,
            "peer message not delivered to ws-2"
        );
        thread::sleep(Duration::from_millis(25));
    };
    history_by_sid.lock().unwrap().insert(
        "ws-2".into(),
        vec![json!({
            "position": 1,
            "kind": "user",
            "turn_id": "wt-peer-b",
            "message_id": peer_mid,
            "source": {"kind": "automation", "automation_id": "superagent"}
        })],
    );
    let peer_rep = call_tool(
        "worker-b",
        "ws-2",
        "wt-peer-b",
        "superagent_report",
        json!({"kind":"ready","summary":"Ready during peer turn","evidence":[]}),
    );
    assert_eq!(peer_rep["result"]["status"], "completed");
    let peer_rep_val: Value =
        serde_json::from_str(peer_rep["result"]["output"].as_str().unwrap()).unwrap();
    assert_eq!(peer_rep_val["current"], true);
    assert_eq!(peer_rep_val["revision"], 1);
    assert_eq!(peer_rep_val["source_message_id"], u1);
    assert_eq!(db.get_task(&t2_id).unwrap()["status"], "review");
    let ui = ReadOnlyLedger::open(&path).unwrap();
    assert!(
        ui.board_task_detail(&t2_id)
            .unwrap()
            .unwrap()
            .reports
            .iter()
            .any(|r| r.approvable && peer_rep_val["id"] == r.id)
    );
    let chained = call_tool(
        "worker-b",
        "ws-2",
        "wt-peer-b",
        "superagent_message",
        json!({"action":"send","to":a1_id,"kind":"note","text":"CLI schema ready"}),
    );
    assert_eq!(chained["result"]["status"], "completed", "{chained}");
    assert_eq!(
        serde_json::from_str::<Value>(chained["result"]["output"].as_str().unwrap()).unwrap()["run_request_id"],
        u1
    );
    let peer_rep_id = peer_rep_val["id"].as_str().unwrap();
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if let Ok(msg) = db.chat_get(&format!("report-{peer_rep_id}")) {
            assert_eq!(msg["reply_to"], u1);
            break;
        }
        assert!(
            Instant::now() < deadline,
            "H7 peer report notify was not enqueued"
        );
        thread::sleep(Duration::from_millis(25));
    }
    let wf_e2e = ui
        .thread_workflow_detail("project:audit-e2e")
        .unwrap()
        .unwrap();
    let exec_b = wf_e2e.runs[0]
        .steps
        .iter()
        .find(|s| {
            s.stage == StepStage::Execute && s.secondary_ref.as_deref() == Some(a2_id.as_str())
        })
        .unwrap();
    assert_eq!(exec_b.status, "done");
    assert_eq!(exec_b.badge.as_deref(), Some("ready"));

    // --- M6: Target revision bump right before Peer delivery skips effect & marks peer failed without touching assignment/task ---
    hold_ws2_info.store(true, Ordering::Release);
    let pm_stale = call_tool(
        "worker-a",
        "ws-1",
        "wt-a1",
        "superagent_message",
        json!({"action":"send","to":a2_id,"kind":"question","text":"Stale peer ping"}),
    );
    assert_eq!(pm_stale["result"]["status"], "completed");
    let pm_stale_id = serde_json::from_str::<Value>(pm_stale["result"]["output"].as_str().unwrap())
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let deadline = Instant::now() + TIMEOUT;
    while !ws2_info_hit.load(Ordering::Acquire) {
        assert!(
            Instant::now() < deadline,
            "ws-2 session.get was not reached"
        );
        thread::sleep(Duration::from_millis(10));
    }
    let upd = call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_task",
        json!({"action":"update","task_id":t2_id,"changes":{"goal":"build cli v2"},"source_message_id":u1}),
    );
    assert_eq!(upd["result"]["status"], "completed");
    hold_ws2_info.store(false, Ordering::Release);
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let rows = db
            .all(
                "SELECT state FROM peer_messages WHERE id=?1",
                [&pm_stale_id],
            )
            .unwrap();
        if rows.first().and_then(|r| r["state"].as_str()) == Some("failed") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "M6 stale peer message was not failed"
        );
        thread::sleep(Duration::from_millis(25));
    }
    assert!(
        !sent_worker_msgs
            .lock()
            .unwrap()
            .iter()
            .any(|(_, _, txt)| txt.contains("Stale peer ping")),
        "M6 stale peer message must never be delivered"
    );
    assert_eq!(db.get_assignment(&a2_id).unwrap()["status"], "dispatched");
    assert!(db.get_task(&t2_id).unwrap()["blocked_reason"].is_null());

    // --- H6: reconcile unknown task send persists send_executions & triggers immediate history settlement scan ---
    fail_next_ws1_send.store(true, Ordering::Release);
    let send_unk = call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_assign",
        json!({"action":"send","assignment_id":a1_id,"prompt":"Reconcile task work","source_message_id":u1}),
    );
    assert_eq!(send_unk["result"]["status"], "completed");
    let rec_eff_id = serde_json::from_str::<Value>(send_unk["result"]["output"].as_str().unwrap())
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let deadline = Instant::now() + TIMEOUT;
    let rec_hreq = loop {
        let eff = db.get_effect(&rec_eff_id).unwrap();
        if eff["state"] == "unknown" {
            break eff["payload"]["host_request_id"]
                .as_str()
                .unwrap()
                .to_owned();
        }
        assert!(
            Instant::now() < deadline,
            "effect did not transition to unknown"
        );
        thread::sleep(Duration::from_millis(25));
    };
    history_by_sid.lock().unwrap().insert(
        "ws-1".into(),
        vec![
            json!({
                "position": 1,
                "kind": "user",
                "turn_id": "wt-rec-1",
                "message_id": rec_hreq,
                "source": {"kind": "automation", "automation_id": "superagent"}
            }),
            json!({
                "position": 2,
                "kind": "turn_finished",
                "turn_id": "wt-rec-1",
                "outcome": "completed",
                "finished_at": 5000
            }),
        ],
    );
    let rec_res = call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_assign",
        json!({"action":"reconcile","effect_id":rec_eff_id}),
    );
    assert_eq!(rec_res["result"]["status"], "completed", "{rec_res}");
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let rows = db
            .all(
                "SELECT turn_id, outcome FROM send_executions WHERE send_id=?1",
                [&rec_eff_id],
            )
            .unwrap();
        if rows.first().and_then(|r| r["turn_id"].as_str()) == Some("wt-rec-1")
            && rows.first().and_then(|r| r["outcome"].as_str()) == Some("completed")
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "H6 reconcile did not settle send_executions via immediate history scan: {rows:?}"
        );
        thread::sleep(Duration::from_millis(25));
    }

    emit(&stdin, json!({"jsonrpc":"2.0","method":"ext.shutdown"}));
    assert!(server.0.wait().unwrap().success());
    host.join().unwrap();
}

#[test]
fn v122_stdio_discovery_degraded_start_helper_policy_and_worker_rotation() {
    use std::sync::atomic::AtomicUsize;
    for available in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ledger");
        let db = Store::open(&path).unwrap();
        let context = |call: &str| json!({"host_id":"host","agent_id":"router","session_id":"router-session","turn_id":"turn","call_id":call});
        let mut aid = String::new();
        let mut host_request = String::new();
        if available {
            db.submit(USER, "[Project: drift]\nCheck the build")
                .unwrap();
            db.claim(&context("claim"), 8).unwrap();
            let src = |call| db.source(&context(call), USER).unwrap();
            let task = db
                .create_task("Check", "goal", &json!([]), "drift", &src("task"), "todo")
                .unwrap();
            let a = db
                .create_assignment(
                    task["id"].as_str().unwrap(),
                    "worker",
                    &src("assign"),
                    "Check build",
                )
                .unwrap();
            aid = a["id"].as_str().unwrap().to_owned();
            let ce = db.claim_effect("seed").unwrap();
            db.bind_assignment(&aid, "old-worker", ce["id"].as_str(), Some("seed"))
                .unwrap();
            let se = db.claim_effect("seed").unwrap();
            host_request = se["payload"]["host_request_id"]
                .as_str()
                .unwrap()
                .to_owned();
            db.finish_effect(se["id"].as_str().unwrap(), "seed", "sent", &json!({}))
                .unwrap();
            db.link_helper(
                "helper-active",
                HELPER,
                "task-h",
                "diag-reader",
                &src("link"),
            )
            .unwrap();
            db.link_helper("helper-ended", HELPER, "task-e", "ended", &src("link-2"))
                .unwrap();
            db.helper_returned("helper-ended", "res-e").unwrap();
            db.reply_and_finish(
                &context("finish"),
                USER,
                "Checking",
                "ack",
                None,
                None,
                None,
            )
            .unwrap();
        }
        let (mut server, stdin, stdout) = launch(&path);
        let (tx, rx) = mpsc::channel::<Value>();
        let count = Arc::new(AtomicUsize::new(0));
        let observed = count.clone();
        let busy = Arc::new(AtomicBool::new(true));
        let running = busy.clone();
        let work = Arc::new(Mutex::new(json!({})));
        let host_work = work.clone();
        let (metadata_tx, metadata_rx) = mpsc::channel();
        let responder = stdin.clone();
        let host = thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let frame: Value = serde_json::from_str(&line.unwrap()).unwrap();
                let Some(method) = frame["method"].as_str() else {
                    tx.send(frame).unwrap();
                    continue;
                };
                let p = &frame["params"];
                let sid = p["target"]["session_id"].as_str().unwrap_or_default();
                let agent = if sid.starts_with("helper-") {
                    HELPER
                } else if sid.ends_with("-worker") {
                    "worker"
                } else {
                    "router"
                };
                let mut result = json!({"host_id":"host","agent_id":agent,"session_id":sid});
                match method {
                    "session.list" => {
                        assert_eq!(p["target"], json!({"host_id":"host","agent_id":"router"}));
                        result = if !available {
                            json!({"items":[]})
                        } else if p["cursor"].is_null() {
                            json!({"items":[{"id":"old-router","origin":{"kind":"user"},"created_at":"2026-01-01T00:00:00Z"}],"next_cursor":"old-router"})
                        } else {
                            json!({"items":[{"id":"router-session","origin":{"kind":"user"},"created_at":"2026-02-01T00:00:00Z"},{"id":"automation","origin":{"kind":"automation"},"created_at":"2026-03-01T00:00:00Z"}]})
                        };
                    }
                    "agent.get" => {
                        result = json!({"id":p["target"]["agent_id"],"data":{"configuration":{"session_defaults":{"model":"new","tools":[{"name":"superagent_message"},{"name":"superagent_report"}]}}}})
                    }
                    "session.get" => {
                        if sid == "bulk-17-worker" {
                            metadata_tx.send(()).unwrap();
                        }
                        result = json!({"id":sid,"agent_id":agent,"origin":{"kind":"user"},"mode":if agent==HELPER{"memory"}else{"persistent"},"binding_revision":1,"config":{"source":"native","web_search":"off","model":"old","tools":[{"name":"superagent_report"},"write","bash","write"]}});
                        if sid == "bulk-0-worker" {
                            result["config"]["model"] = "new".into();
                            result["config"]["tools"] =
                                json!(["superagent_report", "superagent_message", "bash"]);
                        }
                    }
                    "session.state" => {
                        let active = agent == "router"
                            || (sid == "old-worker" && running.load(Ordering::Acquire));
                        result["data"] = json!({"status":if active{"running"}else{"idle"},"binding_revision":1,"active_turn_id":active.then_some("turn")});
                        if sid == "old-worker" {
                            result["data"]
                                .as_object_mut()
                                .unwrap()
                                .extend(host_work.lock().unwrap().as_object().unwrap().clone());
                        }
                    }
                    "session.context" if agent == HELPER => {
                        assert_eq!(sid, "helper-active");
                        observed.fetch_add(1, Ordering::SeqCst);
                        emit(
                            &responder,
                            json!({"jsonrpc":"2.0","id":frame["id"],"error":{"code":-32000,"message":"denied","data":{"code":1004}}}),
                        );
                        continue;
                    }
                    "session.context" => result["data"] = json!({"model":"old"}),
                    "session.history.read" if sid == "old-worker" => {
                        result["data"] = json!({"items":[{"kind":"assistant","turn_id":"old-turn","response":{"content":[{"type":"text","data":"old transcript"}]}}]})
                    }
                    "session.history.read" => result["data"] = json!({"items":[]}),
                    "session.create" => {
                        result = json!({"host_id":"host","agent_id":"worker","operation_id":p["operation_id"],"session_id":"new-worker","result":{"steps":{"session":{"status":"succeeded"}}}})
                    }
                    "events.subscribe" => {
                        result =
                            json!({"subscription_id":p["scope"]["agent_id"],"initial_states":[]})
                    }
                    _ => panic!("unexpected method: {method}"),
                }
                emit(
                    &responder,
                    json!({"jsonrpc":"2.0","id":frame["id"],"result":result}),
                );
            }
        });
        let request = |id: usize, method: &str, params: Value| {
            emit(
                &stdin,
                json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}),
            );
            let reply = rx.recv_timeout(TIMEOUT).unwrap();
            assert_eq!(reply["id"], id);
            assert!(reply["error"].is_null(), "{reply}");
            reply["result"].clone()
        };
        request(
            1,
            "ext.initialize",
            json!({"ext_protocol_version":4,"host_capabilities":["automation"],"extension_id":"superagent","grants":["tools","automation","hooks.before_toolcall"],"settings":{"router_agent":"router","worker_agents":["worker"],"helper_agent":HELPER,"chat_enabled":true}}),
        );
        request(
            2,
            "ext.host_ready",
            json!({"host_id":"host","host_incarnation":"inc","automation":{"id":"superagent","agents":["router","worker",HELPER],"enabled":true}}),
        );
        let client = ChatClient::new(&path);
        let deadline = Instant::now() + TIMEOUT;
        let status = loop {
            if let Ok(st) = client.status()
                && st["scheduler_alive"] == true
                && (!available || st["worker_config_drifts"][0].is_object())
            {
                break st;
            }
            assert!(
                Instant::now() < deadline,
                "IPC or worker metadata not ready"
            );
            thread::yield_now();
        };
        if !available {
            assert!(
                status["scheduler_error"]
                    .as_str()
                    .unwrap()
                    .contains("router_session")
            );
            assert_eq!(status["worker_config_drifts"], json!([]));
            assert!(db.get_router().unwrap().is_none());
        } else {
            assert_eq!(db.get_router().unwrap().as_deref(), Some("router-session"));
            let drift = &status["worker_config_drifts"][0];
            assert_eq!(drift["assignment_id"], aid);
            assert_eq!(drift["session_id"], "old-worker");
            assert_eq!(drift["configured_model"], "new");
            assert_eq!(drift["session_model"], "old");
            assert_eq!(drift["missing_tools"], json!(["superagent_message"]));
            assert_eq!(drift["extra_tools"], json!(["bash", "write"]));
            assert_eq!(drift["rotatable"], true);
            let input = "33333333333333333333333333333333";
            db.submit(input, "More diagnostics").unwrap();
            db.claim(&context("follow-up"), 8).unwrap();
            for (i, mode) in ["steer", "follow_up", "steer", "steer", "invalid"]
                .into_iter()
                .enumerate()
            {
                let mut args = json!({"action":"send","target":"diag-reader","mode":mode,"text":format!("Superagent helper {input}\nFollow up")});
                if i == 2 {
                    args["model"] = "override".into();
                }
                if i == 3 {
                    args["workspace"] = "override".into();
                }
                let gate = request(
                    10 + i,
                    "hook.before_toolcall",
                    json!({"hook_id":"superagent-router-policy","host_id":"host","agent_id":"router","session_id":"router-session","turn_id":"turn","tool_call_id":format!("gate-{i}"),"source":"native","tool_name":"agent","arguments":args}),
                );
                assert_eq!(
                    gate["decision"],
                    if i < 2 { "allow" } else { "deny" },
                    "{gate}"
                );
            }
            for (i, kind) in ["ack", "answer", "question"].into_iter().enumerate() {
                let reply = request(
                    20 + i,
                    "tools.call",
                    json!({"name":"superagent_reply","call_id":format!("reply-{i}"),"context":context("reply"),"arguments":{"reply_to":input,"text":kind,"kind":kind}}),
                );
                assert_eq!(reply["status"], "completed", "{reply}");
            }
            assert!(
                client
                    .rotate_session("worker", "old-worker")
                    .unwrap_err()
                    .contains("busy")
            );
            assert_eq!(db.get_assignment(&aid).unwrap()["session_id"], "old-worker");
            busy.store(false, Ordering::Release);
            assert!(
                client
                    .rotate_session("worker", &aid)
                    .unwrap_err()
                    .contains("unsettled task send")
            );
            assert_eq!(
                db.record_send_turn_settlement(
                    "old-worker",
                    "old-turn",
                    &[host_request],
                    "completed",
                    0
                )
                .unwrap(),
                1
            );
            for pending in [
                json!({"owned_work":{"tools":["pending"]}}),
                json!({"owned_work":{"compaction":{}}}),
                json!({"owned_work":{"result_handoff":true}}),
                json!({"owned_work":{"preparing":true}}),
                json!({"pending_reconcile_operation_id":"reconcile"}),
                json!({"active_turn_id":"busy"}),
            ] {
                *work.lock().unwrap() = pending;
                assert!(
                    client
                        .rotate_session("worker", &aid)
                        .unwrap_err()
                        .contains("busy")
                );
            }
            *work.lock().unwrap() = json!({});
            db.register_direct_message(
                "dm-rotation",
                "worker",
                &aid,
                Some("old-worker"),
                "check",
                Some("dm-request"),
            )
            .unwrap();
            for state in ["queued_effect", "unknown", "direct"] {
                db.update_direct_message("dm-rotation", state, None)
                    .unwrap();
                assert!(
                    client
                        .rotate_session("worker", &aid)
                        .unwrap_err()
                        .contains("unresolved Direct")
                );
                assert_eq!(db.get_assignment(&aid).unwrap()["session_id"], "old-worker");
            }
            assert!(
                db.complete_direct_worker(
                    "dm-rotation",
                    "answered",
                    Some("ok"),
                    Some("direct-turn"),
                    None
                )
                .unwrap()
            );
            let rotated = client.rotate_session("worker", &aid[..6]).unwrap();
            assert_eq!(rotated["rotated"], true);
            assert_eq!(rotated["old_session_id"], "old-worker");
            let deadline = Instant::now() + TIMEOUT;
            while db.get_assignment(&aid).unwrap()["session_id"] != "new-worker"
                || count.load(Ordering::SeqCst) == 0
            {
                assert!(
                    Instant::now() < deadline,
                    "rotation or Helper probe did not complete"
                );
                thread::yield_now();
            }
            let effects = db
                .all(
                    "SELECT kind FROM effects WHERE assignment_id=? ORDER BY rowid",
                    [&aid],
                )
                .unwrap();
            assert_eq!(effects.len(), 3);
            assert_eq!(effects[2]["kind"], "create");
            let history = client
                .inspect_session("worker", "turn:old-worker:old-turn", None, 8)
                .unwrap();
            assert_eq!(history["session_id"], "old-worker");
            assert_eq!(history["items"][0]["text"], "old transcript");
            assert!(client.rotate_session("worker", "old-worker").is_err());
            assert!(
                client
                    .send_agent(
                        "worker",
                        "old-worker",
                        "77777777777777777777777777777777",
                        "no replay"
                    )
                    .is_err()
            );
            assert!(
                client
                    .cancel_target("session", "old-worker", None, None)
                    .is_err()
            );
            for _ in 0..2 {
                assert!(
                    client
                        .inspect_session("helper", "helper-active", None, 5)
                        .unwrap()["context_error"]
                        .is_null()
                );
            }
            let helpers = client.status().unwrap()["helpers"].clone();
            assert!(
                helpers
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|h| h["session_id"] == "helper-active" && h["context_error"].is_null())
            );
            assert_eq!(count.load(Ordering::SeqCst), 1);
            // Add a deliberately older 17th active Worker and an ended one. All
            // must be refreshed even after the first metadata batch is warm.
            db.with_db(|c| c.execute_batch("BEGIN IMMEDIATE;
                WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<17)
                INSERT INTO tasks(id,title,goal,acceptance,scope,status,created_at,updated_at)
                SELECT 'bulk-'||i,'bulk','goal','[]','drift','in_progress',i,i FROM n;
                INSERT INTO assignments(id,task_id,worker_profile,session_id,status,prompt,created_at,updated_at)
                SELECT id,id,'worker',id||'-worker',CASE WHEN id='bulk-17' THEN 'ended' ELSE 'dispatched' END,'build',created_at,updated_at
                FROM tasks WHERE id LIKE 'bulk-%'; COMMIT;").map_err(|e|e.to_string())).unwrap();
            metadata_rx
                .recv_timeout(TIMEOUT)
                .expect("metadata polling starved late Workers");
            let deadline = Instant::now() + TIMEOUT;
            loop {
                let st = client.status().unwrap();
                let drifts = st["worker_config_drifts"].as_array().unwrap();
                if drifts
                    .iter()
                    .any(|r| r["assignment_id"] == "bulk-0" && r["rotatable"] == true)
                    && drifts
                        .iter()
                        .any(|r| r["assignment_id"] == "bulk-17" && r["rotatable"] == false)
                {
                    assert_eq!(st["workers"].as_array().unwrap().len(), 18);
                    let extra_only = drifts
                        .iter()
                        .find(|r| r["assignment_id"] == "bulk-0")
                        .unwrap();
                    assert_eq!(extra_only["missing_tools"], json!([]));
                    assert_eq!(extra_only["extra_tools"], json!(["bash"]));
                    assert!(!drifts.iter().any(|r| r["session_id"] == "old-worker"));
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "not all configured Workers refreshed: {drifts:?}"
                );
                thread::yield_now();
            }
            db.update_task("bulk-0", &json!({"status":"backlog"}), &Value::Null)
                .unwrap();
            let st = client.status().unwrap();
            let backlog = st["worker_config_drifts"]
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["assignment_id"] == "bulk-0")
                .unwrap();
            assert_eq!(backlog["rotatable"], false);
            assert!(client.rotate_session("worker", "bulk-0").is_err());
            assert_eq!(
                db.get_assignment("bulk-0").unwrap()["session_id"],
                "bulk-0-worker"
            );
        }
        emit(&stdin, json!({"jsonrpc":"2.0","method":"ext.shutdown"}));
        assert!(server.0.wait().unwrap().success());
        host.join().unwrap();
    }
}

#[test]
fn v124_stdio_identity_silent_dependency_claim_awareness_and_peer_discovery() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ledger");
    let db = Store::open(&path).unwrap();
    db.bind_router("router-session").unwrap();

    let (mut server, stdin, stdout) = launch(&path);
    let (tx, rx) = mpsc::channel::<Value>();
    let sent_worker_msgs: Arc<Mutex<Vec<(String, String, String)>>> =
        Arc::new(Mutex::new(Vec::new()));
    let sent_capture = sent_worker_msgs.clone();
    let worker_a_sub = Arc::new(AtomicBool::new(false));
    let worker_a_sub_flag = worker_a_sub.clone();
    let responder = stdin.clone();
    let host = thread::spawn(move || {
        let mut next_sess = 0usize;
        let mut sess_agents: std::collections::HashMap<String, String> =
            std::collections::HashMap::from([("router-session".to_owned(), "router".to_owned())]);
        for line in BufReader::new(stdout).lines() {
            let f: Value = serde_json::from_str(&line.unwrap()).unwrap();
            let Some(method) = f["method"].as_str() else {
                tx.send(f).unwrap();
                continue;
            };
            let p = &f["params"];
            let sid = p["target"]["session_id"].as_str().unwrap_or("");
            let agent_for_sid = sess_agents
                .get(sid)
                .map(String::as_str)
                .or_else(|| p["target"]["agent_id"].as_str())
                .unwrap_or("worker-a")
                .to_owned();
            let mut result = json!({"host_id":"host","session_id":sid,"agent_id":agent_for_sid});
            match method {
                "agent.get" => {
                    let aid = p["target"]["agent_id"].as_str().unwrap_or("");
                    let key = match aid {
                        "worker-a" => "sa-worker-dev",
                        "worker-b" => "sa-worker-reviewer",
                        "router" => "sa-router",
                        _ => "sa-helper",
                    };
                    result = json!({
                        "id": aid,
                        "host_id": "host",
                        "data": {
                            "configuration": {
                                "key": key,
                                "session_defaults": {"model": "default", "reasoning": "auto"}
                            }
                        }
                    });
                }
                "events.subscribe" => {
                    let target_agent = p["scope"]["agent_id"].as_str().unwrap_or("router");
                    if target_agent == "worker-a" {
                        worker_a_sub_flag.store(true, Ordering::Release);
                    }
                    result = json!({
                        "subscription_id": format!("sub-{target_agent}"),
                        "initial_states": []
                    });
                }
                "session.create" => {
                    next_sess += 1;
                    let created_sid = format!("ws-{next_sess}");
                    let aid = p["target"]["agent_id"].as_str().unwrap_or("worker-a");
                    sess_agents.insert(created_sid.clone(), aid.to_owned());
                    result = json!({
                        "host_id": "host",
                        "agent_id": aid,
                        "session_id": created_sid,
                        "operation_id": p["operation_id"],
                        "result": {"steps": {"session": {"status": "succeeded"}}}
                    });
                }
                "session.get" => {
                    result = json!({
                        "id": sid,
                        "host_id": "host",
                        "agent_id": agent_for_sid,
                        "mode": "persistent",
                        "status": "idle",
                        "origin": {"kind": "user"},
                        "binding_revision": 1,
                        "config": {"source": "native", "web_search": "off"}
                    });
                }
                "session.state" => {
                    result["data"] = json!({
                        "status": "idle",
                        "binding_revision": 1,
                        "active_turn_id": null
                    });
                }
                "session.context" => {
                    result["data"] = json!({
                        "model": "default",
                        "reasoning": "auto",
                        "occupancy": {"used_tokens": 100, "window_tokens": 8000, "source": "live"}
                    });
                }
                "session.history.read" => {
                    let items = if sid == "ws-1" || sid == "ws-2" {
                        let turn = if sid == "ws-1" {
                            "wt-dev-1"
                        } else {
                            "wt-rev-1"
                        };
                        let mid = sent_capture
                            .lock()
                            .unwrap()
                            .iter()
                            .find(|(s, _, _)| s == sid)
                            .map(|(_, m, _)| m.clone());
                        if let Some(m) = mid {
                            json!([{
                                "position": 1,
                                "kind": "user",
                                "turn_id": turn,
                                "message_id": m,
                                "source": {"kind": "automation", "automation_id": "superagent"}
                            }])
                        } else {
                            json!([])
                        }
                    } else {
                        json!([])
                    };
                    result["data"] = json!({"items": items, "next_cursor": null});
                }
                "message.send" => {
                    let mid = p["message_id"].as_str().unwrap_or("").to_owned();
                    let text = p["text"].as_str().unwrap_or("").to_owned();
                    if sid != "router-session" {
                        sent_capture
                            .lock()
                            .unwrap()
                            .push((sid.to_owned(), mid.clone(), text));
                    }
                    result["message_id"] = json!(mid);
                    result["result"] = json!({"delivery": "accepted"});
                }
                _ => panic!("unexpected reverse RPC method {method}"),
            }
            emit(
                &responder,
                json!({"jsonrpc":"2.0","id":f["id"],"result":result}),
            );
        }
    });

    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "ext.initialize",
            "params": {
                "ext_protocol_version": 4,
                "host_capabilities": ["automation"],
                "extension_id": "superagent",
                "grants": ["tools", "automation", "hooks.before_toolcall"],
                "settings": {
                    "router_agent": "router",
                    "router_session": "router-session",
                    "chat_enabled": true,
                    "helper_agent": HELPER,
                    "worker_agents": ["worker-a", "worker-b"]
                }
            }
        }),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());
    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "ext.host_ready",
            "params": {
                "host_id": "host",
                "host_incarnation": "inc-v124",
                "automation": {
                    "id": "superagent",
                    "enabled": true,
                    "agents": ["router", HELPER, "worker-a", "worker-b"],
                    "permissions": {"allow_message_events": true}
                }
            }
        }),
    );
    assert!(rx.recv_timeout(TIMEOUT).unwrap()["error"].is_null());

    let client = ChatClient::new(&path);
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if let Ok(st) = client.status()
            && st["agent_names"]["worker-a"] == "sa-worker-dev"
        {
            break;
        }
        assert!(Instant::now() < deadline, "agent_profiles did not hydrate");
        thread::sleep(Duration::from_millis(30));
    }

    client
        .submit(
            USER,
            "[Project: cal-v124]\nBuild and review calendar module",
        )
        .unwrap();
    let mut req_id = 10;
    let mut call_tool = |agent: &str, sid: &str, turn: &str, name: &str, args: Value| -> Value {
        req_id += 1;
        emit(
            &stdin,
            json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "method": "tools.call",
                "params": {
                    "name": name,
                    "call_id": format!("call-{req_id}"),
                    "context": {
                        "host_id": "host",
                        "agent_id": agent,
                        "session_id": sid,
                        "turn_id": turn
                    },
                    "arguments": args
                }
            }),
        );
        rx.recv_timeout(TIMEOUT).unwrap()
    };
    let output = |res: Value| -> Value {
        assert_eq!(res["result"]["status"], "completed", "{res}");
        serde_json::from_str(res["result"]["output"].as_str().unwrap()).unwrap()
    };

    let claimed1 = output(call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_inbox",
        json!({"action":"claim"}),
    ));
    assert_eq!(claimed1["items"][0]["id"], USER);
    assert_eq!(claimed1["active_assignments"], json!([]));

    // Two-phase Ack phase 1: lightweight immediate receipt (finish=false)
    let _ack1 = output(call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_reply",
        json!({"reply_to":USER,"text":"Received, splitting tasks and dispatching...","kind":"ack","finish":false}),
    ));

    let t_dev_id = output(call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_task",
        json!({"action":"create","title":"Calendar UI","goal":"Build calendar","scope":"cal-v124","source_message_id":USER}),
    ))["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let t_rev_id = output(call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_task",
        json!({"action":"create","title":"Calendar Review","goal":"Review calendar","scope":"cal-v124","source_message_id":USER}),
    ))["id"]
        .as_str()
        .unwrap()
        .to_owned();

    let a_dev = output(call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_assign",
        json!({"action":"create","task_id":t_dev_id,"worker_profile":"worker-a","prompt":"Build calendar UI","role":"dev","label":"Dev·日历","source_message_id":USER}),
    ));
    assert_eq!(a_dev["role"], "dev");
    assert_eq!(a_dev["label"], "Dev·日历");
    let a_dev_id = a_dev["id"].as_str().unwrap().to_owned();

    let a_rev = output(call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_assign",
        json!({"action":"create","task_id":t_rev_id,"worker_profile":"worker-b","prompt":"Review calendar PR","role":"reviewer","label":"Reviewer","source_message_id":USER}),
    ));
    assert_eq!(a_rev["role"], "reviewer");
    assert_eq!(a_rev["label"], "Reviewer");
    let a_rev_id = a_rev["id"].as_str().unwrap().to_owned();

    // H1: Record persistent review grants during the authorizing user turn (rt-1)
    let grant_dev = output(call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_task",
        json!({"action":"authorize_review","task_id":t_dev_id,"reviewer_assignment_id":a_rev_id,"source_message_id":USER}),
    ));
    assert_eq!(grant_dev["status"], "active");
    let grant_rev = output(call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_task",
        json!({"action":"authorize_review","task_id":t_rev_id,"reviewer_assignment_id":a_rev_id,"source_message_id":USER}),
    ));
    assert_eq!(grant_rev["status"], "active");

    // Two-phase Ack phase 2: full dispatch summary (finish=true)
    let _ack2 = output(call_tool(
        "router",
        "router-session",
        "rt-1",
        "superagent_reply",
        json!({"reply_to":USER,"text":"Dispatched Dev·日历 & Reviewer","kind":"ack","task_id":t_dev_id,"finish":true}),
    ));

    let deadline = Instant::now() + TIMEOUT;
    loop {
        if sent_worker_msgs.lock().unwrap().len() >= 2 {
            break;
        }
        assert!(Instant::now() < deadline, "worker sends not delivered");
        thread::sleep(Duration::from_millis(30));
    }
    let ws1_mid = {
        let msgs = sent_worker_msgs.lock().unwrap();
        assert!(
            msgs.iter()
                .any(|(_, _, txt)| txt.contains("[Project Peers]") && txt.contains("role=")),
            "expected role/label metadata in [Project Peers]: {msgs:?}"
        );
        msgs.iter().find(|(s, _, _)| s == "ws-1").unwrap().1.clone()
    };
    let deadline = Instant::now() + TIMEOUT;
    while !worker_a_sub.load(Ordering::Acquire) {
        assert!(Instant::now() < deadline, "worker-a subscription not ready");
        thread::sleep(Duration::from_millis(20));
    }

    // Dev discovers Reviewer by role/label via superagent_message(action="list")
    let dev_peers = output(call_tool(
        "worker-a",
        "ws-1",
        "wt-dev-1",
        "superagent_message",
        json!({"action":"list"}),
    ));
    assert_eq!(dev_peers["peers"].as_array().unwrap().len(), 1);
    assert_eq!(dev_peers["peers"][0]["role"], "reviewer");
    assert_eq!(dev_peers["peers"][0]["label"], "Reviewer");
    assert!(dev_peers["peers"][0]["last_report_kind"].is_null());
    assert!(dev_peers["peers"][0]["waiting_for"].is_null());

    // Dev sends peer review request to Reviewer
    let _pm = output(call_tool(
        "worker-a",
        "ws-1",
        "wt-dev-1",
        "superagent_message",
        json!({"action":"send","to":a_rev_id,"kind":"question","text":"Calendar module ready for review"}),
    ));
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if sent_worker_msgs
            .lock()
            .unwrap()
            .iter()
            .any(|(s, _, txt)| s == "ws-2" && txt.contains("[Project Peer Message"))
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "peer message not delivered to ws-2"
        );
        thread::sleep(Duration::from_millis(30));
    }

    // Dev reports paused(waiting_for="dependency") — must NOT wake Router or trigger worker_alert!
    let dep_rep = output(call_tool(
        "worker-a",
        "ws-1",
        "wt-dev-1",
        "superagent_report",
        json!({"kind":"paused","waiting_for":"dependency","summary":"Sent calendar module to Reviewer, waiting for review feedback"}),
    ));
    let dep_rid = dep_rep["id"].as_str().unwrap().to_owned();

    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "method": "events.push",
            "params": {
                "subscription_id": "sub-worker-a",
                "event": {
                    "host_id": "host",
                    "agent_id": "worker-a",
                    "session_id": "ws-1",
                    "turn_id": "wt-dev-1",
                    "message_id": ws1_mid,
                    "kind": "message.bound",
                    "data": {"source": {"kind": "automation", "automation_id": "superagent"}}
                }
            }
        }),
    );
    emit(
        &stdin,
        json!({
            "jsonrpc": "2.0",
            "method": "events.push",
            "params": {
                "subscription_id": "sub-worker-a",
                "event": {
                    "host_id": "host",
                    "agent_id": "worker-a",
                    "session_id": "ws-1",
                    "turn_id": "wt-dev-1",
                    "kind": "turn.finished",
                    "data": {"outcome": "completed"}
                }
            }
        }),
    );
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let rows = db
            .all(
                "SELECT outcome FROM send_executions WHERE session_id='ws-1' AND turn_id='wt-dev-1'",
                [],
            )
            .unwrap();
        if rows.first().and_then(|r| r["outcome"].as_str()) == Some("completed") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "send_executions settlement not persisted"
        );
        thread::sleep(Duration::from_millis(30));
    }

    // Confirm zero notify effects, zero report inbox events, zero blocked_reason.
    assert!(
        db.all(
            "SELECT id FROM effects WHERE kind='notify' AND assignment_id=?",
            [&a_dev_id]
        )
        .unwrap()
        .is_empty()
    );
    assert!(db.chat_get(&format!("report-{dep_rid}")).is_err());
    assert!(db.get_task(&t_dev_id).unwrap()["blocked_reason"].is_null());

    // Reviewer sees Dev's silent dependency wait in superagent_message(action="list")
    let rev_peers = output(call_tool(
        "worker-b",
        "ws-2",
        "wt-rev-1",
        "superagent_message",
        json!({"action":"list"}),
    ));
    assert_eq!(rev_peers["peers"][0]["role"], "dev");
    assert_eq!(rev_peers["peers"][0]["label"], "Dev·日历");
    assert_eq!(rev_peers["peers"][0]["last_report_kind"], "paused");
    assert_eq!(rev_peers["peers"][0]["waiting_for"], "dependency");

    // User asks for status; Router claims and immediately sees active_assignments situational summary.
    let u2 = "00112233445566778899aabbccddeef2";
    client.submit(u2, "How is calendar going?").unwrap();
    let claimed2 = output(call_tool(
        "router",
        "router-session",
        "rt-2",
        "superagent_inbox",
        json!({"action":"claim"}),
    ));
    assert_eq!(claimed2["items"].as_array().unwrap().len(), 1);
    assert_eq!(claimed2["items"][0]["id"], u2);
    let active_list = claimed2["active_assignments"].as_array().unwrap();
    assert_eq!(active_list.len(), 2);
    let dev_entry = active_list
        .iter()
        .find(|x| x["assignment_id"] == a_dev_id)
        .unwrap();
    assert_eq!(dev_entry["short_id"], &a_dev_id[..6]);
    assert_eq!(dev_entry["scope"], "cal-v124");
    assert_eq!(dev_entry["role"], "dev");
    assert_eq!(dev_entry["label"], "Dev·日历");
    assert_eq!(dev_entry["last_report_kind"], "paused");
    assert_eq!(dev_entry["waiting_for"], "dependency");
    assert!(
        dev_entry["last_report_summary"]
            .as_str()
            .unwrap()
            .contains("Sent calendar module")
    );
    assert_eq!(dev_entry["peer_msg_count"], 1);

    // Verify task(summary|search|get) and assign(list|status|get) expose identity & live fields
    let task_summary = output(call_tool(
        "router",
        "router-session",
        "rt-2",
        "superagent_task",
        json!({"action":"summary","scope":"cal-v124"}),
    ));
    assert_eq!(task_summary["blocked"], 0);
    assert_eq!(
        task_summary["active_assignments"].as_array().unwrap().len(),
        2
    );
    let task_search = output(call_tool(
        "router",
        "router-session",
        "rt-2",
        "superagent_task",
        json!({"action":"search","scope":"cal-v124"}),
    ));
    let dev_search = task_search
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["id"] == t_dev_id)
        .unwrap();
    assert_eq!(dev_search["role"], "dev");
    assert_eq!(dev_search["label"], "Dev·日历");
    assert_eq!(dev_search["last_report_kind"], "paused");
    assert_eq!(dev_search["waiting_for"], "dependency");
    assert_eq!(dev_search["peer_msg_count"], 1);

    let task_get = output(call_tool(
        "router",
        "router-session",
        "rt-2",
        "superagent_task",
        json!({"action":"get","task_id":t_dev_id}),
    ));
    assert_eq!(task_get["role"], "dev");
    assert_eq!(task_get["label"], "Dev·日历");
    assert_eq!(task_get["waiting_for"], "dependency");
    assert_eq!(task_get["peer_msg_count"], 1);

    let assign_list = output(call_tool(
        "router",
        "router-session",
        "rt-2",
        "superagent_assign",
        json!({"action":"list","task_id":t_dev_id}),
    ));
    assert_eq!(assign_list[0]["role"], "dev");
    assert_eq!(assign_list[0]["label"], "Dev·日历");
    assert_eq!(assign_list[0]["last_report_kind"], "paused");
    assert_eq!(assign_list[0]["waiting_for"], "dependency");
    assert_eq!(assign_list[0]["peer_msg_count"], 1);

    let assign_get = output(call_tool(
        "router",
        "router-session",
        "rt-2",
        "superagent_assign",
        json!({"action":"get","assignment_id":a_dev_id}),
    ));
    assert_eq!(assign_get["role"], "dev");
    assert_eq!(assign_get["label"], "Dev·日历");
    assert_eq!(assign_get["waiting_for"], "dependency");
    assert_eq!(assign_get["peer_msg_count"], 1);

    let assign_status = output(call_tool(
        "router",
        "router-session",
        "rt-2",
        "superagent_assign",
        json!({"action":"status"}),
    ));
    let dev_eff = assign_status
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["assignment_id"] == a_dev_id)
        .unwrap();
    assert_eq!(dev_eff["role"], "dev");
    assert_eq!(dev_eff["label"], "Dev·日历");
    assert_eq!(dev_eff["last_report_kind"], "paused");
    assert_eq!(dev_eff["waiting_for"], "dependency");
    assert_eq!(dev_eff["peer_msg_count"], 1);

    // Verify ReadOnlyLedger PROCESS projection end-to-end
    let ui = ReadOnlyLedger::open(&path).unwrap();
    let detail = ui
        .thread_workflow_detail("project:cal-v124")
        .unwrap()
        .unwrap();
    assert!(!detail.thread.needs_you);
    assert_eq!(detail.thread.status, "in_progress");
    assert_eq!(detail.runs[0].rollup.paused, 0);
    assert_eq!(detail.runs[0].rollup.blocked, 0);
    // M2: Dev Execute step waiting on peer is projected as status="waiting" + badge="waiting_peer"
    let exec_dev = detail.runs[0]
        .steps
        .iter()
        .find(|s| {
            s.stage == StepStage::Execute && s.secondary_ref.as_deref() == Some(a_dev_id.as_str())
        })
        .unwrap();
    assert_eq!(exec_dev.status, "waiting");
    assert_eq!(exec_dev.badge.as_deref(), Some("waiting_peer"));
    let wait_step = detail.runs[0]
        .steps
        .iter()
        .find(|s| s.stage == StepStage::Report && s.target_ref.as_deref() == Some(dep_rid.as_str()))
        .unwrap();
    assert_eq!(wait_step.semantic_kind.as_deref(), Some("waiting_peer"));
    assert_eq!(wait_step.to_label, None);
    assert_eq!(wait_step.status, "waiting");
    assert!(!wait_step.resolved);

    // Finish u2 so rt-3 only claims the later ready reports (no user message claimed!)
    let _ans_u2 = output(call_tool(
        "router",
        "router-session",
        "rt-2",
        "superagent_reply",
        json!({"reply_to":u2,"text":"Dev is waiting on Reviewer","kind":"answer","task_id":t_dev_id,"finish":true}),
    ));

    // H1 end-to-end: Dev & Reviewer deliver ready reports, then Router consumes review grants in rt-3
    let dev_ready_rid = output(call_tool(
        "worker-a",
        "ws-1",
        "wt-dev-1",
        "superagent_report",
        json!({"kind":"ready","summary":"Calendar UI implemented and tested"}),
    ))["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let rev_ready_rid = output(call_tool(
        "worker-b",
        "ws-2",
        "wt-rev-1",
        "superagent_report",
        json!({"kind":"ready","summary":"Independent review passed for Calendar UI"}),
    ))["id"]
        .as_str()
        .unwrap()
        .to_owned();

    let deadline = Instant::now() + TIMEOUT;
    loop {
        if db.chat_get(&format!("report-{rev_ready_rid}")).is_ok()
            && db.chat_get(&format!("report-{dev_ready_rid}")).is_ok()
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "ready report events not enqueued"
        );
        thread::sleep(Duration::from_millis(30));
    }

    let claimed3 = output(call_tool(
        "router",
        "router-session",
        "rt-3",
        "superagent_inbox",
        json!({"action":"claim"}),
    ));
    assert!(
        claimed3["items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|i| i["direction"] == "report"),
        "rt-3 must only hold report events, no user message"
    );

    // Normal update without reviewer_report_id MUST still fail without a claimed user source_message_id
    let bad_update = call_tool(
        "router",
        "router-session",
        "rt-3",
        "superagent_task",
        json!({"action":"update","task_id":t_dev_id,"changes":{"status":"done"}}),
    );
    assert_eq!(bad_update["result"]["status"], "failed");

    // Review-grant update advances dev task review -> done, then independent review task review -> done
    let done_dev = output(call_tool(
        "router",
        "router-session",
        "rt-3",
        "superagent_task",
        json!({"action":"update","task_id":t_dev_id,"changes":{"status":"done"},"report_id":dev_ready_rid,"reviewer_report_id":rev_ready_rid}),
    ));
    assert_eq!(done_dev["status"], "done");
    assert_eq!(done_dev["review_grant_consumed"], true);

    let done_rev = output(call_tool(
        "router",
        "router-session",
        "rt-3",
        "superagent_task",
        json!({"action":"update","task_id":t_rev_id,"changes":{"status":"done"},"report_id":rev_ready_rid,"reviewer_report_id":rev_ready_rid}),
    ));
    assert_eq!(done_rev["status"], "done");
    assert_eq!(done_rev["review_grant_consumed"], true);

    emit(&stdin, json!({"jsonrpc":"2.0","method":"ext.shutdown"}));
    assert!(server.0.wait().unwrap().success());
    host.join().unwrap();
}
