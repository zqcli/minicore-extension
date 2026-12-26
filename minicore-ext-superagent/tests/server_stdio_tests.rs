//! Exercise the actual process, including reverse RPCs while IPC is in flight.
use minicore_ext_superagent::{ipc::ChatClient, store::Store};
use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader, Write},
    process::{ChildStdin, Command, Stdio},
    sync::{Arc, Mutex, mpsc},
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
                "session.history.read" if sid == "router-session" && holds > 0 => {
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
    assert_eq!(init["tools"].as_array().unwrap().len(), 7);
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
        json!({"reply_to":USER,"text":"Dispatched"}),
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
    for expected in ["router", HELPER, "worker", "worker2"] {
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
