//! Host 0.28 process boundary. Every mutation (except the explicit G19 fault injection)
//! goes through real stdio or ChatClient. Only the Router wake probe is unsolicited.
use minicore_ext_superagent::ipc::ChatClient;
use rusqlite::{Connection, OpenFlags};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    io::{BufRead, BufReader, Read, Write},
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::Duration,
};

const HOST: &str = "00000000000000000001";
const INC: &str = "00000000000000000002";
const ROUTER: &str = "00000000000000000011";
const DEV: &str = "00000000000000000012";
const QA: &str = "00000000000000000013";
const HELPER: &str = "00000000000000000014";
const AGENTS: [&str; 4] = [ROUTER, DEV, QA, HELPER];
const RS: &str = "00000000000000000021";
const W1: &str = "00000000000000000022";
const W2: &str = "00000000000000000023";
const W3: &str = "00000000000000000024";
const H1: &str = "00000000000000000025";
const H2: &str = "00000000000000000026";
const RT: &str = "00000000000000000031";
const RT2: &str = "00000000000000000035";
const RT3: &str = "00000000000000000036";
const TA: &str = "00000000000000000032";
const TB: &str = "00000000000000000033";
const TC: &str = "00000000000000000034";
const MA: &str = "00000000000000000041";
const MB: &str = "00000000000000000042";
const MC: &str = "00000000000000000043";
const RA: &str = "00000000000000000051";
const RB: &str = "00000000000000000052";
const U1: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const U2: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const DIRECT: &str = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
const NOW: &str = "2026-01-01T00:00:00Z";
const ROOT: &str = "/work/project";
const CURSOR: &str = "opaque_A-9.b64";
const TIMEOUT: Duration = Duration::from_secs(10);

fn agent(sid: &str) -> &'static str {
    match sid {
        RS => ROUTER,
        W1 | W3 => DEV,
        W2 => QA,
        H1 | H2 => HELPER,
        _ => panic!("unregistered fixture {sid}"),
    }
}
fn hook_id(id: &str) -> String {
    match id {
        ROUTER => "superagent-router-policy".into(),
        HELPER => "superagent-helper-policy".into(),
        _ => format!("superagent-worker-policy-{id}"),
    }
}
fn defaults(id: &str) -> Value {
    let approval = if id == ROUTER { "auto" } else { "ask" };
    json!({"model":"default","reasoning":"auto","web_search":"off","tools":[{"name":"agent"}],
        "workspace":{"path":ROOT},"execution":{"approval":approval}})
}
fn role(id: &str) -> Value {
    json!({"name":id,"description":"test role"})
}
fn session(sid: &str) -> Value {
    let id = agent(sid);
    let mut cfg = defaults(id);
    cfg["role"] = role(id);
    let origin = match id {
        ROUTER => json!({"kind":"user"}),
        HELPER => json!({"kind":"agent"}),
        _ => json!({"kind":"automation","automation_id":"superagent"}),
    };
    json!({"id":sid,"agent_id":id,"origin":origin,"title":null,"binding_revision":7,
        "mode":if id == HELPER {"memory"} else {"persistent"},"config":cfg,
        "created_at":NOW,"last_activity_at":NOW,"external_continuity":{"kind":"none"},
        "agent_config_revision":1,"config_revision":1})
}
fn envelope(sid: &str, data: Value) -> Value {
    json!({"host_id":HOST,"host_incarnation":INC,"session_id":sid,"agent_id":agent(sid),"data":data})
}
fn accepted(sid: &str, mid: &str) -> Value {
    json!({"kind":"message.send","host_id":HOST,"host_incarnation":INC,"session_id":sid,
        "agent_id":agent(sid),"message_id":mid,
        "result":{"delivery":"accepted","queue":"next-turn","controller_revision":14}})
}
fn state(sid: &str, turn: Option<&str>) -> Value {
    let mut snap = envelope(
        sid,
        json!({
            "lifecycle":"open","mode":"persistent","binding_revision":7,"controller_revision":12,
            "status":if turn.is_some() {"running"} else {"idle"},"active_turn_id":turn,
            "next_step":[],"next_turn":[],"agent_next_step":[],"agent_next_turn":[],"pending_interactions":[],
            "scheduling":"auto","residency":"loaded","pause_reasons":[],"load_id":null,"runner_revision":1,
            "owned_work":{"model":turn.is_some(),"tools":[],"compaction":null,"preparing":false,
                "tool_cleanup":false,"result_handoff":false},"external_continuity":{"kind":"none"},
            "end_reason":null,"block_reason":null,"last_result":null
        }),
    );
    snap["binding_revision"] = json!(7);
    snap
}
fn target(sid: &str) -> Value {
    json!({"target":{"session_id":sid}})
}
fn context(sid: &str, turn: &str) -> Value {
    json!({"host_id":HOST,"agent_id":agent(sid),"session_id":sid,"turn_id":turn})
}
fn worker_context(sid: &str, turn: &str, task: &str) -> Value {
    let mut ctx = context(sid, turn);
    ctx["task_message_id"] = task.into();
    ctx
}
fn router() -> Value {
    context(RS, RT)
}
fn completed(response: Value) -> Value {
    assert_eq!(response["status"], "completed", "{response}");
    serde_json::from_str(response["output"].as_str().unwrap()).unwrap()
}
fn failed(response: Value, reason: &str) {
    assert_eq!(response["status"], "failed", "{response}");
    assert!(
        response["output"].as_str().unwrap().contains(reason),
        "{response}"
    );
}

// A single queue orders observations by the test driver. Unexpected reverse calls fail
// immediately, including during IPC and shutdown. No elapsed-time assertions or polling.
#[derive(Debug)]
enum Input {
    Frame(Value),
    Ipc(Result<Value, String>),
    Eof,
}
struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        if self.0.try_wait().unwrap().is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}
struct Host {
    process: Process,
    dir: tempfile::TempDir,
    client: ChatClient,
    rx: mpsc::Receiver<Input>,
    tx: mpsc::Sender<Input>,
    seq: u64,
    messages: bool,
    subscription: String,
    tools: Vec<String>,
}
impl Host {
    fn spawn(messages: bool, dir: tempfile::TempDir) -> Self {
        let db = dir.path().join("ledger");
        let mut process = Process(
            Command::new(env!("CARGO_BIN_EXE_minicore-ext-superagent"))
                .args(["serve", "--db"])
                .arg(&db)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        );
        let output = process.0.stdout.take().unwrap();
        let (tx, rx) = mpsc::channel();
        let reader = tx.clone();
        thread::spawn(move || {
            for line in BufReader::new(output).lines() {
                let frame = serde_json::from_str(&line.unwrap()).unwrap();
                if reader.send(Input::Frame(frame)).is_err() {
                    return;
                }
            }
            let _ = reader.send(Input::Eof);
        });
        Self {
            process,
            dir,
            client: ChatClient::new(db),
            rx,
            tx,
            seq: 0,
            messages,
            subscription: "00000000000000000060".into(),
            tools: vec![],
        }
    }
    fn initialize(messages: bool, dir: tempfile::TempDir) -> Self {
        let mut h = Self::spawn(messages, dir);
        let init = h.rpc("ext.initialize", json!({
            "ext_protocol_version":4,"extension_id":"superagent","instance_id":1,"logging":"none",
            "host_capabilities":["automation","turn.task_message_id"],
            "grants":["tools","automation","hooks.before_toolcall"],
            "settings":{"router_agent":ROUTER,"router_session":RS,"worker_agents":[DEV,QA],
                "chat_enabled":true,"helper_agent":HELPER}
        }));
        assert_eq!(init["ext_protocol_version"], 4);
        let hooks = init["hooks"].as_array().unwrap();
        assert_eq!(hooks.len(), AGENTS.len());
        for id in AGENTS {
            assert!(
                hooks.contains(
                    &json!({"hook_id":hook_id(id),"point":"toolcall.before","scope":{"agent":id}})
                ),
                "{hooks:?}"
            );
        }
        h.tools = init["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap().to_owned())
            .collect();
        h
    }
    fn ready(&mut self, grants: &[&str]) {
        self.notify("ext.host_ready", json!({"host_id":HOST,"host_incarnation":INC,
            "automation":{"id":"superagent","agents":grants,"permissions":{"allow_message_events":self.messages}}}));
    }
    fn start(messages: bool) -> Self {
        Self::start_in(messages, tempfile::tempdir().unwrap(), Some(RT))
    }
    fn start_in(messages: bool, dir: tempfile::TempDir, active_turn: Option<&str>) -> Self {
        let mut h = Self::initialize(messages, dir);
        h.ready(&AGENTS);
        h.answer("session.get", target(RS), session(RS));
        let mut missing = BTreeSet::from(AGENTS);
        while !missing.is_empty() {
            let f = h.expect("agent.get");
            let id = f["params"]["target"]["agent_id"].as_str().unwrap();
            assert!(
                missing.remove(id),
                "duplicate or unauthorized agent.get: {f}"
            );
            assert_eq!(
                f["params"],
                json!({"target":{"host_id":HOST,"agent_id":id}})
            );
            h.reply(&f,json!({"id":id,"host_id":HOST,"name":format!("agent-{id}"),"mode":"persistent",
                "lifecycle":"active","config_revision":1,"config":{"role":role(id),"session_defaults":defaults(id)}}));
        }
        h.subscribe();
        h.outgoing(json!([]));
        h.router_state(active_turn);
        h
    }
    fn emit(&mut self, frame: Value) {
        let stdin = self.process.0.stdin.as_mut().unwrap();
        writeln!(stdin, "{frame}").unwrap();
        stdin.flush().unwrap();
    }
    fn notify(&mut self, method: &str, params: Value) {
        self.emit(json!({"jsonrpc":"2.0","method":method,"params":params}));
    }
    fn begin(&mut self, method: &str, params: Value) {
        self.seq += 1;
        self.emit(json!({"jsonrpc":"2.0","id":self.seq,"method":method,"params":params}));
    }
    fn reply(&mut self, f: &Value, result: Value) {
        self.emit(json!({"jsonrpc":"2.0","id":f["id"],"result":result}));
    }
    fn forbidden(&mut self, f: &Value) {
        self.emit(json!({"jsonrpc":"2.0","id":f["id"],"error":{"code":-32000,
            "message":"Business operation failed","data":{"code":1004,"type":"HOST_ACCESS_FORBIDDEN",
            "message":"forbidden"}}}));
    }
    fn receive(&mut self, want_router_state: bool) -> Input {
        loop {
            let event = self
                .rx
                .recv_timeout(TIMEOUT)
                .expect("timeout waiting for process");
            if let Input::Frame(f) = &event {
                assert_eq!(f["jsonrpc"], "2.0");
                let p = &f["params"];
                if f["method"] == "turn.cancel"
                    && (p["binding"]["mode"] != "revision"
                        || !p["binding"]["binding_revision"].is_u64()
                        || p["keep_inbox"] != true)
                {
                    self.forbidden(f);
                    continue;
                }
                if !want_router_state && f["method"] == "session.state" && f["params"] == target(RS)
                {
                    // The simulated Router is already in this Turn: pending chat needs no wake message.
                    self.reply(f, state(RS, Some(RT)));
                    continue;
                }
            }
            return event;
        }
    }
    fn frame(&mut self, want_router_state: bool) -> Value {
        match self.receive(want_router_state) {
            Input::Frame(frame) => frame,
            other => panic!("expected stdio frame, got {other:?}"),
        }
    }
    fn expect(&mut self, method: &str) -> Value {
        let f = self.frame(false);
        assert_eq!(f["method"], method, "unexpected reverse RPC: {f}");
        assert!(!f["id"].is_null());
        f
    }
    fn expect_cancel(&mut self, sid: &str, tid: &str, rev: u64) -> Value {
        let f = self.frame(sid == RS);
        assert_eq!(f["method"], "turn.cancel", "{f}");
        assert!(!f["id"].is_null());
        let op = f["params"]["operation_id"].as_str().unwrap();
        assert_eq!(
            f["params"],
            json!({"operation_id":op,"target":{"session_id":sid},
            "turn_id":tid,"binding":{"mode":"revision","binding_revision":rev},"keep_inbox":true})
        );
        f
    }
    fn finished_cancel(&mut self, f: &Value, sid: &str, tid: &str) {
        self.reply(
            f,
            json!({"host_id":HOST,"host_incarnation":INC,"agent_id":agent(sid),
            "session_id":sid,"turn_id":tid,"operation_id":f["params"]["operation_id"],
            "result":{"cancel_claimed":false,"turn_state":"finished","controller_revision":16}}),
        );
    }
    fn answer(&mut self, method: &str, params: Value, result: Value) {
        let f = self.expect(method);
        assert_eq!(f["params"], params, "{method}");
        self.reply(&f, result);
    }
    fn finish(&mut self) -> Value {
        let f = self.frame(false);
        assert_eq!(f["id"], self.seq, "{f}");
        assert!(f.get("result").is_some() && f.get("error").is_none(), "{f}");
        f["result"].clone()
    }
    fn rpc(&mut self, method: &str, params: Value) -> Value {
        self.begin(method, params);
        self.finish()
    }
    fn ipc(
        &mut self,
        call: impl FnOnce(ChatClient) -> Result<Value, String> + Send + 'static,
        reverse: impl FnOnce(&mut Self),
    ) -> Result<Value, String> {
        let (tx, client) = (self.tx.clone(), self.client.clone());
        thread::spawn(move || {
            let _ = tx.send(Input::Ipc(call(client)));
        });
        reverse(self);
        match self.receive(false) {
            Input::Ipc(result) => result,
            other => panic!("expected IPC completion, got {other:?}"),
        }
    }
    fn exit(&mut self, success: bool) -> String {
        assert!(matches!(self.receive(false), Input::Eof));
        let status = self.process.0.wait().unwrap();
        let mut stderr = String::new();
        self.process
            .0
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut stderr)
            .unwrap();
        assert_eq!(status.success(), success, "{status}: {stderr}");
        stderr
    }
    fn shutdown(mut self) -> tempfile::TempDir {
        self.rpc("ext.shutdown", json!({}));
        let stderr = self.exit(true);
        assert!(stderr.is_empty(), "{stderr}");
        self.dir
    }
    fn stop(self) {
        drop(self.shutdown());
    }
    fn subscribe(&mut self) {
        let f = self.expect("events.subscribe");
        let mut categories = vec!["state", "completion"];
        if self.messages {
            categories.push("message");
        }
        assert_eq!(f["params"]["scope"], json!({"kind":"host","host_id":HOST}));
        assert_eq!(f["params"]["categories"], json!(categories));
        self.subscription = format!("{:020}", self.subscription.parse::<u64>().unwrap() + 1);
        self.reply(
            &f,
            json!({"subscription_id":self.subscription,"initial_states":[],"output_positions":[]}),
        );
    }
    fn resync(&mut self) {
        self.notify("events.resync_required",json!({"subscription_id":self.subscription,
            "fault":{"code":1503,"type":"HOST_OBSERVATION_RESYNC_REQUIRED","message":"stream gap"}}));
        self.subscribe();
    }
    fn uncertain_finish(&mut self, cid: &str, outcome: &str, output: &str) {
        self.push(finished(RS, RT, cid, outcome, output));
        // Hold the first RPC of the automatic refresh before any Host fact can win.
        let unsub = self.expect("events.unsubscribe");
        assert_eq!(
            unsub["params"],
            json!({"subscription_id":self.subscription})
        );
        assert_eq!(self.intent(cid), "unknown");
        assert_eq!(self.count("delegation_runs"), 0);
        self.reply(&unsub, json!({"ended":true}));
        self.subscribe();
    }
    fn outgoing(&mut self, snapshots: Value) {
        self.answer(
            "session.delegations",
            target(RS),
            json!({"host_id":HOST,"host_incarnation":INC,
            "outgoing":snapshots,"incoming":[]}),
        );
    }
    fn lookup(&mut self, mid: &str, lookup: Value) {
        self.answer(
            "session.delegations",
            json!({"task_message_id":mid}),
            json!({"host_id":HOST,
            "host_incarnation":INC,"outgoing":[],"incoming":[],"lookup":lookup}),
        );
    }
    fn reconciled(&mut self) {
        self.router_state(Some(RT));
    }
    fn router_state(&mut self, active_turn: Option<&str>) {
        let f = self.frame(true);
        assert_eq!(f["method"], "session.state", "{f}");
        assert_eq!(f["params"], target(RS));
        self.reply(&f, state(RS, active_turn));
    }
    fn push(&mut self, event: Value) {
        self.notify(
            "events.push",
            json!({"subscription_id":self.subscription,"event":event}),
        );
    }
    fn observe(&mut self, mut snapshot: Value) {
        snapshot["kind"] = "delegation.state".into();
        self.push(snapshot);
    }
    fn history_request(&mut self, sid: &str, request: Value) -> Value {
        let f = self.expect("session.history.read");
        assert_eq!(
            f["params"],
            json!({"target":{"session_id":sid},"request":request})
        );
        f
    }
    fn history(&mut self, sid: &str, request: Value, items: Value, next: Option<&str>) {
        let f = self.history_request(sid, request);
        self.reply(
            &f,
            envelope(
                sid,
                json!({"items":items,"next_cursor":next,"upper_bound":100}),
            ),
        );
    }
    fn missing_anchor(&mut self, sid: &str, request: Value) {
        let f = self.history_request(sid, request);
        self.emit(json!({"jsonrpc":"2.0","id":f["id"],"error":{"code":-32000,
            "message":"Business operation failed","data":{"code":3201,"type":"SESSION_TURN_NOT_FOUND",
            "message":"turn not found"}}}));
    }
    fn gate(
        &mut self,
        mut ctx: Value,
        cid: &str,
        tool: &str,
        args: Value,
        expected: &str,
    ) -> Value {
        ctx["hook_id"] = hook_id(ctx["agent_id"].as_str().unwrap()).into();
        ctx["tool_call_id"] = cid.into();
        ctx["source"] = "native".into();
        ctx["workspace"] = ROOT.into();
        ctx["tool_name"] = tool.into();
        ctx["arguments"] = args;
        let r = self.rpc("hook.before_toolcall", ctx);
        assert_eq!(r["decision"], expected, "{cid}: {r}");
        if expected == "deny" {
            assert!(!r["reason"].as_str().unwrap().is_empty());
        }
        r
    }
    fn tool(&mut self, ctx: Value, name: &str, args: Value) {
        self.begin(
            "tools.call",
            json!({"context":ctx,"call_id":format!("call-{}",self.seq+1),
            "name":name,"arguments":args,"workspace":ROOT}),
        );
    }
    fn run(&mut self, name: &str, args: Value) -> Value {
        self.tool(router(), name, args);
        completed(self.finish())
    }
    // The reader applies events synchronously before it can accept this local request.
    fn barrier(&mut self) {
        self.run("superagent_inbox", json!({"action":"status"}));
    }
    fn claim(&mut self, history: Value) -> Vec<Value> {
        self.tool(router(), "superagent_inbox", json!({"action":"claim"}));
        self.history(RS, anchor(RT, 50), history, None);
        completed(self.finish())["items"]
            .as_array()
            .unwrap()
            .clone()
    }
    fn users(&mut self) -> Vec<Value> {
        self.client
            .submit(U1, "[Project:alpha] Review cache")
            .unwrap();
        self.client
            .submit(U2, "[Project:beta] Check layout")
            .unwrap();
        let batch = self.claim(json!([]));
        assert_eq!(batch.len(), 2);
        assert_eq!(batch[0]["message_id"], U1);
        assert_eq!(batch[1]["message_id"], U2);
        batch
    }
    fn task(&mut self, user: &str, title: &str) -> Value {
        let scope = if user == U1 { "alpha" } else { "beta" };
        self.run(
            "superagent_task",
            json!({"action":"create","title":title,"goal":"run checks",
            "scope":scope,"source_message_id":user,"acceptance":["tests pass"]}),
        )
    }
    fn start_assign(&mut self, task: &Value, user: &str, sid: &str) {
        self.tool(
            router(),
            "superagent_assign",
            json!({"action":"create","task_id":task["id"],
            "worker_profile":agent(sid),"worker_key":sid,"source_message_id":user}),
        );
    }
    fn create_worker(&mut self, sid: &str) {
        let f = self.expect("session.create");
        let p = &f["params"];
        let op = p["operation_id"].as_str().unwrap();
        assert_eq!(op.len(), 20);
        assert_eq!(
            p,
            &json!({"operation_id":op,"mode":"persistent","target":{"host_id":HOST,"agent_id":agent(sid)}})
        );
        self.reply(&f,json!({"host_id":HOST,"host_incarnation":INC,"agent_id":agent(sid),
            "operation_id":op,"session_id":sid,"result":{"steps":{"session":{"status":"succeeded"}}}}));
    }
    fn verify_worker(&mut self, sid: &str) {
        self.answer("session.get", target(sid), session(sid));
        self.answer("session.state", target(sid), state(sid, None));
    }
    fn closed_worker(&mut self, sid: &str) {
        self.answer("session.get", target(sid), session(sid));
        let mut closed = state(sid, None);
        closed["data"]["lifecycle"] = "closed".into();
        closed["data"]["status"] = "closed".into();
        self.answer("session.state", target(sid), closed);
        failed(self.finish(), "closed or rebound");
    }
    fn assign(&mut self, sid: &str, user: &str) -> Value {
        let task = self.task(user, sid);
        self.start_assign(&task, user, sid);
        self.create_worker(sid);
        self.verify_worker(sid);
        let a = completed(self.finish());
        assert_eq!(a["host_session_id"], sid);
        assert_eq!(a["assignment"]["task_id"], task["id"]);
        assert_eq!(a["intent"]["state"], "prepared");
        a
    }
    fn start_prepare(&mut self, a: &Value) {
        self.tool(
            router(),
            "superagent_assign",
            json!({"action":"prepare","assignment_id":a["assignment_id"],"source_message_id":U1}),
        );
    }
    fn prepare(&mut self, a: &Value) -> Value {
        self.start_prepare(a);
        self.verify_worker(a["host_session_id"].as_str().unwrap());
        completed(self.finish())
    }
    fn delegate(&mut self, sid: &str, cid: &str) {
        self.gate(
            router(),
            cid,
            "agent",
            json!({"action":"delegate","target":sid,"text":"Check the build"}),
            "allow",
        );
        assert_eq!(self.intent(cid), "gate_bound");
    }
    fn worker(&mut self) -> Value {
        self.users();
        let a = self.assign(W1, U1);
        self.delegate(W1, "dispatch");
        a
    }
    fn db(&self) -> Connection {
        Connection::open_with_flags(
            self.dir.path().join("ledger"),
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap()
    }
    fn count(&self, table: &str) -> i64 {
        self.db()
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
            .unwrap()
    }
    fn field(&self, sql: &str, key: &str) -> String {
        self.db().query_row(sql, [key], |r| r.get(0)).unwrap()
    }
    fn intent(&self, cid: &str) -> String {
        self.field(
            "SELECT state FROM pending_agent_intents WHERE tool_call_id=?",
            cid,
        )
    }
    fn run_field(&self, field: &str, mid: &str) -> String {
        self.field(
            &format!("SELECT {field} FROM delegation_runs WHERE task_message_id=?"),
            mid,
        )
    }
    fn peer(&self, cid: &str) -> String {
        self.field("SELECT state FROM peer_observations WHERE call_id=?", cid)
    }
}

fn anchor(tid: &str, limit: usize) -> Value {
    json!({"direction":"forward","anchor_turn_id":tid,"limit":limit})
}
fn page(limit: usize) -> Value {
    json!({"direction":"forward","cursor":CURSOR,"limit":limit})
}
fn create(item: &Value, text: &str) -> Value {
    json!({"action":"create","agent":HELPER,"alias":item["helper_alias"],"mode":"memory",
        "allow_delegation":false,"text":text})
}
fn finished(sid: &str, tid: &str, cid: &str, outcome: &str, content: &str) -> Value {
    json!({"kind":"toolcall.finished","host_id":HOST,"host_incarnation":INC,"session_id":sid,
        "agent_id":agent(sid),"turn_id":tid,"tool_call_id":cid,"data":{"recorded_at":NOW,
        "history_position":10,"output_positions":[],"result":{"outcome":outcome,"output":{"content":content}}}})
}
fn running(sid: &str, cid: &str, mid: &str, turn: &str) -> Value {
    json!({"host_id":HOST,"host_incarnation":INC,"task_message_id":mid,"revision":2,
        "caller":{"session_id":RS,"agent_id":ROUTER},"origin":{"turn_id":RT,"tool_call_id":cid},
        "target":{"agent_id":agent(sid),"session_id":sid},"accepted_at":NOW,"started_at":NOW,
        "execution":{"status":"running","turn_id":turn},"delivery":{"status":"pending"}})
}
fn worker_run() -> Value {
    running(W1, "dispatch", MA, TA)
}
fn settled(mut snap: Value, result: &str) -> Value {
    snap["revision"] = json!(4);
    snap["execution"]["status"] = "completed".into();
    snap["delivery"] = json!({"status":"accepted","message_id":result});
    snap["settled_at"] = NOW.into();
    snap
}
fn association(snap: &Value) -> Value {
    let mut a = json!({"parent":snap["caller"],"child":snap["target"],"origin":snap["origin"],
        "task_message_id":snap["task_message_id"]});
    if snap["execution"]["status"] == "completed" {
        a["terminal"] =
            json!({"kind":"executed","outcome":"completed","turn_id":snap["execution"]["turn_id"]});
    }
    a
}
fn result_input(snap: &Value, text: &str, pos: usize) -> Value {
    json!({"kind":"user","turn_id":RT,"message_id":snap["delivery"]["message_id"],
        "position":pos,"recorded_at":NOW,"received_at":NOW,"mode":"steer",
        "text":format!("<delegation-result>{text}</delegation-result>"),"in_reply_to":snap["task_message_id"],
        "source":{"kind":"agent","source":snap["target"],"relation":"child","message_kind":"result"},
        "delegations":[association(snap)]})
}
fn bound(input: &Value) -> Value {
    json!({"kind":"message.bound","host_id":HOST,"host_incarnation":INC,"agent_id":ROUTER,
        "session_id":RS,"turn_id":RT,"message_id":input["message_id"],"data":{
            "history_position":input["position"],"recorded_at":NOW,"received_at":NOW,"mode":"steer",
            "queue":"next-step","order":input["position"],"controller_revision":15,"source":input["source"],
            "in_reply_to":input["in_reply_to"],"text":input["text"],"delegations":input["delegations"]}})
}

#[test]
fn initialization_declares_all_roles_and_subscribes_once_for_the_granted_host() {
    let h = Host::start(true);
    let status = h.client.status().unwrap();
    assert_eq!(status["scheduler_ready"], true, "{status}");
    assert_eq!(status["helper_automation"], true);
    assert_eq!(status["message_events_granted"], true);
    assert_eq!(status["agent_profile_errors"], json!({}));
    for id in AGENTS {
        assert_eq!(status["agent_profiles"][id], format!("agent-{id}"));
    }
    h.stop();
}

#[test]
fn chat_requires_automation_grant_for_the_helper_endpoint() {
    let mut h = Host::initialize(false, tempfile::tempdir().unwrap());
    h.ready(&[ROUTER, DEV, QA]);
    let err = h.exit(false);
    assert!(err.contains("helper_agent in automation.agents"), "{err}");
}

#[test]
fn non_chat_requires_before_toolcall_grant() {
    let mut h = Host::spawn(false, tempfile::tempdir().unwrap());
    h.begin(
        "ext.initialize",
        json!({
            "ext_protocol_version":4,"extension_id":"superagent","instance_id":1,"logging":"none",
            "host_capabilities":["automation"],"grants":["tools","automation"],
            "settings":{"router_agent":ROUTER,"worker_agents":[DEV],"chat_enabled":false}
        }),
    );
    let reply = h.frame(false);
    assert_eq!(reply["id"], h.seq);
    assert_eq!(reply["error"]["code"], -32602);
    assert!(
        reply["error"]["message"]
            .as_str()
            .unwrap()
            .contains("hooks.before_toolcall")
    );
    h.stop();
}

#[test]
fn g01_path_y_creates_without_overrides_or_initial_message_and_checks_reuse() {
    let mut h = Host::start(true);
    let a = h.worker();
    assert_eq!(a["worker_session"]["workspace"], ROOT);
    assert_eq!(a["worker_session"]["binding_revision"], 7);
    h.push(finished(RS, RT, "dispatch", "denied", "not authorized"));
    let old = h.run(
        "superagent_assign",
        json!({"action":"retire","assignment_id":a["assignment_id"],"source_message_id":U1}),
    );
    assert_eq!(old["status"], "ended");
    let task = h.task(U1, "second assignment");
    h.start_assign(&task, U1, W1);
    let mut drift = session(W1);
    drift["config"]["workspace"]["path"] = "/unrelated".into();
    h.answer("session.get", target(W1), drift);
    failed(h.finish(), "workspace or binding changed");
    h.start_assign(&task, U1, W1);
    h.closed_worker(W1);
    assert_eq!(h.count("assignments"), 1);
    assert_eq!(h.count("worker_sessions"), 1);
    h.stop();
}

#[test]
fn assign_create_replay_cannot_change_dispatch_mode() {
    for defer in [true, false] {
        let mut h = Host::start(true);
        h.users();
        let task = h.task(U1, "Review cache");
        let mut call = json!({"context":router(),"call_id":"bind-reviewer","workspace":ROOT,
            "name":"superagent_assign","arguments":{"action":"create","task_id":task["id"],
            "worker_profile":QA,"worker_key":W2,"role":"reviewer","source_message_id":U1,
            "defer_dispatch":defer}});
        // Claim also prepares Helper intents. Count only new intents from this call.
        let baseline = h.count("pending_agent_intents");
        let expected = baseline + i64::from(!defer);
        h.begin("tools.call", call.clone());
        h.create_worker(W2);
        h.verify_worker(W2);
        let first = completed(h.finish());
        assert_eq!(h.count("pending_agent_intents"), expected);

        h.begin("tools.call", call.clone());
        h.verify_worker(W2);
        let replay = completed(h.finish());
        assert_eq!(replay["assignment"]["id"], first["assignment"]["id"]);
        assert_eq!(replay["assignment"]["duplicate"], true);
        if defer {
            assert_eq!(replay["deferred"], true);
            assert!(replay.get("intent").is_none());
        } else {
            assert_eq!(replay["intent"]["id"], first["intent"]["id"]);
            assert_eq!(replay["intent"]["state"], "prepared");
        }
        assert_eq!(h.count("pending_agent_intents"), expected);

        call["arguments"]["defer_dispatch"] = (!defer).into();
        h.begin("tools.call", call);
        h.verify_worker(W2);
        failed(h.finish(), "conflicting retry for the same call identity");
        assert_eq!(h.count("assignments"), 1);
        assert_eq!(h.count("pending_agent_intents"), expected);
        if !defer {
            assert_eq!(
                h.field(
                    "SELECT state FROM pending_agent_intents WHERE id=?",
                    first["intent"]["id"].as_str().unwrap()
                ),
                "prepared"
            );
            h.delegate(W2, "review");
        }
        h.stop();
    }
}

#[test]
fn g01_created_worker_must_still_be_open_before_confirmation() {
    let mut h = Host::start(true);
    h.users();
    let task = h.task(U1, "verify new session");
    h.start_assign(&task, U1, W1);
    h.create_worker(W1);
    h.closed_worker(W1);
    assert_eq!(h.count("assignments"), 0);
    assert_eq!(
        h.field(
            "SELECT lifecycle FROM worker_sessions WHERE worker_key=?",
            W1
        ),
        "unknown"
    );
    h.stop();
}

#[test]
fn g01_prepare_rejects_worker_workspace_binding_and_origin_drift() {
    let mut h = Host::start(true);
    let a = h.worker();
    h.push(finished(RS, RT, "dispatch", "denied", "not authorized"));
    let intents = h.count("pending_agent_intents");
    for key in ["workspace", "binding_revision", "origin"] {
        h.start_prepare(&a);
        let mut drift = session(W1);
        let reason = match key {
            "workspace" => {
                drift["config"]["workspace"]["path"] = "/unrelated".into();
                "workspace or binding changed"
            }
            "binding_revision" => {
                drift[key] = 8.into();
                "workspace or binding changed"
            }
            _ => {
                drift[key]["automation_id"] = "other".into();
                "not created by this automation"
            }
        };
        h.answer("session.get", target(W1), drift);
        failed(h.finish(), reason);
        assert_eq!(h.count("pending_agent_intents"), intents);
    }
    h.stop();
}

#[test]
fn g01_prepare_rechecks_assignment_after_unlocked_state_probe() {
    let mut h = Host::start(true);
    let a = h.worker();
    h.push(finished(RS, RT, "dispatch", "denied", "not authorized"));
    h.start_prepare(&a);
    let prepare_id = h.seq;
    h.answer("session.get", target(W1), session(W1));
    let probe = h.expect("session.state");
    assert_eq!(probe["params"], target(W1));
    let old = h.run(
        "superagent_assign",
        json!({"action":"retire","assignment_id":a["assignment_id"],"source_message_id":U1}),
    );
    assert_eq!(old["status"], "ended");
    h.reply(&probe, state(W1, None));
    let mut f = h.frame(false);
    assert_eq!(f["id"], prepare_id);
    failed(f["result"].take(), "assignment changed while verifying");
    h.stop();
}

#[test]
fn g01_clarify_rejects_closed_worker_with_claimed_pause() {
    let mut h = Host::start(true);
    let a = h.worker();
    h.observe(worker_run());
    h.tool(
        worker_context(W1, TA, MA),
        "superagent_report",
        json!({"kind":"paused","waiting_for":"coordinator","summary":"clarify scope"}),
    );
    let report = completed(h.finish());
    let input = result_input(&settled(worker_run(), RA), "clarify scope", 10);
    let claimed = h.claim(json!([input]));
    assert_eq!(claimed[2]["report_id"], report["id"]);
    let intents = h.count("pending_agent_intents");
    h.tool(
        router(),
        "superagent_assign",
        json!({"action":"clarify","assignment_id":a["assignment_id"],"report_id":report["id"]}),
    );
    h.closed_worker(W1);
    assert_eq!(h.count("pending_agent_intents"), intents);
    h.stop();
}

#[test]
fn g02_auto_router_cannot_create_ask_workers_and_helper_is_read_only() {
    let mut h = Host::start(true);
    let deny = h.gate(
        router(),
        "bypass",
        "agent",
        json!({"action":"create","agent":DEV,
        "mode":"persistent","text":"do work","allow_delegation":false}),
        "deny",
    );
    assert!(
        deny["reason"]
            .as_str()
            .unwrap()
            .contains("superagent_assign")
    );
    h.gate(
        router(),
        "assign",
        "superagent_assign",
        json!({"action":"create"}),
        "allow",
    );
    assert!(h.tools.iter().any(|t| t == "superagent_assign"));
    for name in h.tools.clone().into_iter().chain(["agent".to_owned()]) {
        h.gate(
            context(H1, TA),
            &format!("deny-{name}"),
            &name,
            json!({"action":"inspect"}),
            "deny",
        );
    }
    h.gate(
        context(H1, TA),
        "read",
        "read",
        json!({"path":"README.md"}),
        "allow",
    );
    assert_eq!(h.count("worker_sessions"), 0);
    h.stop();
}

#[test]
fn g03_invalid_create_does_not_bind_or_fabricate_a_run() {
    let mut h = Host::start(true);
    let batch = h.users();
    for (cid, text) in [("empty", ""), ("blank", " \n")] {
        let deny = h.gate(router(), cid, "agent", create(&batch[0], text), "deny");
        assert!(deny["reason"].as_str().unwrap().contains("text required"));
    }
    let mut invalid = create(&batch[0], "review");
    invalid["allow_delegation"] = true.into();
    h.gate(router(), "invalid", "agent", invalid, "deny");
    assert_eq!(h.count("delegation_runs"), 0);
    assert_eq!(
        h.field(
            "SELECT state FROM pending_agent_intents WHERE source_user_message_id=?",
            U1
        ),
        "prepared"
    );
    h.stop();
}

fn two_helpers(h: &mut Host) -> [Value; 2] {
    let items = h.users();
    for item in &items {
        assert!(!item["helper_alias"].as_str().unwrap().is_empty());
        assert_eq!(item["helper_agent_id"], HELPER);
    }
    assert_ne!(items[0]["helper_alias"], items[1]["helper_alias"]);
    // Reverse gate order and use identical business text. Only aliases can disambiguate.
    for (i, cid) in [(1, "layout"), (0, "cache")] {
        h.gate(
            router(),
            cid,
            "agent",
            create(&items[i], "Review the proposed changes."),
            "allow",
        );
        assert_eq!(h.intent(cid), "gate_bound");
        assert_eq!(
            h.field(
                "SELECT helper_alias FROM pending_agent_intents WHERE tool_call_id=?",
                cid
            ),
            items[i]["helper_alias"]
        );
    }
    assert_eq!(h.count("delegation_runs"), 0);
    let snaps = [running(H1, "cache", MA, TA), running(H2, "layout", MB, TB)];
    for s in &snaps {
        h.observe(s.clone());
    }
    h.barrier();
    snaps
}

#[test]
fn g04_two_aliases_in_one_router_turn_bind_distinct_calls_without_text_markers() {
    let mut h = Host::start(true);
    two_helpers(&mut h);
    assert_eq!(h.count("delegation_runs"), 2);
    for (mid, cid, user, sid) in [(MA, "cache", U1, H1), (MB, "layout", U2, H2)] {
        assert_eq!(h.intent(cid), "accepted");
        assert_eq!(h.run_field("source_user_message_id", mid), user);
        assert_eq!(h.run_field("tool_call_id", mid), cid);
        assert_eq!(h.run_field("target_session_id", mid), sid);
    }
    h.stop();
}

#[test]
fn g05_denied_and_failed_calls_release_dispatch_authority_without_a_run() {
    let mut h = Host::start(true);
    let a = h.worker();
    for (cid, outcome) in [("dispatch", "denied"), ("retry", "failed")] {
        if cid == "retry" {
            h.delegate(W1, cid);
        }
        h.push(finished(RS, RT, cid, outcome, "permission rejected"));
        h.barrier();
        assert_eq!(h.intent(cid), "rejected");
        assert_eq!(h.count("delegation_runs"), 0);
        let new = h.prepare(&a);
        assert_eq!(new["intent"]["state"], "prepared");
        assert_eq!(new["assignment_id"], a["assignment_id"]);
    }
    h.stop();
}

#[test]
fn g06_cancelled_receipt_recovers_accepted_delegate_from_origin_history_once() {
    let mut h = Host::start(true);
    h.worker();
    h.uncertain_finish("dispatch", "cancelled", "cancelled by caller");
    h.outgoing(json!([]));
    h.history(RS, anchor(RT, 50), json!([]), None);
    h.reconciled();
    assert_eq!(h.intent("dispatch"), "unknown");
    h.resync();
    h.outgoing(json!([]));
    let record = json!({"kind":"tool_result","position":12,"recorded_at":NOW,"turn_id":RT,
        "tool_call_id":"dispatch","name":"agent","delegations":[association(&worker_run())],
        "result":{"outcome":"cancelled","output":{"content":"cancelled"}}});
    h.history(RS, anchor(RT, 50), json!([record]), None);
    h.reconciled();
    assert_eq!(h.intent("dispatch"), "accepted");
    assert_eq!(h.run_field("recovery_source", MA), "router_origin");
    assert_eq!(h.run_field("execution_status", MA), "unknown");
    h.observe(worker_run());
    h.barrier();
    assert_eq!(h.run_field("execution_turn_id", MA), TA);
    assert_eq!(h.count("delegation_runs"), 1);
    assert_eq!(h.count("worker_sessions"), 1);
    h.stop();
}

#[test]
fn g06_timed_out_helper_create_rejoins_outgoing_before_late_push() {
    let mut h = Host::start(true);
    let users = h.users();
    h.gate(
        router(),
        "helper",
        "agent",
        create(&users[0], "Review the cache"),
        "allow",
    );
    h.uncertain_finish("helper", "failed", "tool timed out");
    let snap = running(H1, "helper", MA, TA);
    h.outgoing(json!([snap]));
    h.lookup(MA, json!({"status":"found","delegation":snap}));
    h.reconciled();
    assert_eq!(h.intent("helper"), "accepted");
    assert_eq!(h.run_field("target_session_id", MA), H1);
    assert_eq!(h.run_field("source_user_message_id", MA), U1);
    h.observe(snap);
    h.barrier();
    assert_eq!(h.count("delegation_runs"), 1);
    h.stop();
}

#[test]
fn g07_report_overtakes_subscription_and_recovers_exact_task_on_the_tool_thread() {
    let mut h = Host::start(true);
    let a = h.worker();
    assert_eq!(h.count("delegation_runs"), 0);
    h.tool(
        worker_context(W1, TA, MA),
        "superagent_report",
        json!({"kind":"ready","summary":"green","evidence":["checks passed"]}),
    );
    h.lookup(MA, json!({"status":"found","delegation":worker_run()}));
    let report = completed(h.finish());
    assert_eq!(report["assignment_id"], a["assignment_id"]);
    assert_eq!(report["run_id"], h.run_field("id", MA));
    assert_eq!(report["turn_id"], TA);
    assert_eq!(h.count("reports"), 1);
    h.observe(worker_run());
    h.barrier();
    assert_eq!(h.count("delegation_runs"), 1);
    h.stop();
}

#[test]
fn reports_page_lists_current_ready_reports_by_project_with_task_identity() {
    let mut h = Host::start(true);
    h.users();
    let mut expected = Vec::new();
    for (sid, user, mid, tid) in [(W1, U1, MA, TA), (W2, U1, MB, TB), (W3, U2, MC, TC)] {
        let a = h.assign(sid, user);
        h.delegate(sid, sid);
        h.observe(running(sid, sid, mid, tid));
        h.tool(
            worker_context(sid, tid, mid),
            "superagent_report",
            json!({"kind":"ready","summary":"green","evidence":["checks passed"]}),
        );
        let report = completed(h.finish());
        if user == U1 {
            expected.push((
                a["assignment"]["task_id"].clone(),
                sid,
                report["id"].clone(),
            ));
        }
    }
    let mut query = json!({"action":"reports_page","scope":"alpha","report_kind":"ready",
        "current_only":true,"approvable_only":true});
    let page = h.run("superagent_task", query.clone());
    let rows = page["items"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    for (task, title, id) in expected {
        let row = rows.iter().find(|r| r["task_id"] == task).unwrap();
        assert_eq!(row["task_title"], title);
        assert_eq!(row["id"], id);
        assert_eq!(row["kind"], "ready");
        assert_eq!(row["current"], true);
        assert_eq!(row["approvable"], true);
    }
    h.tool(
        worker_context(W1, TA, MA),
        "superagent_report",
        json!({"kind":"failed","summary":"late check failed"}),
    );
    completed(h.finish());
    let filtered = h.run("superagent_task", query.clone());
    assert_eq!(filtered["items"].as_array().unwrap().len(), 1);
    assert_eq!(filtered["items"][0]["task_title"], W2);
    query["approvable_only"] = false.into();
    let all = h.run("superagent_task", query);
    let superseded = all["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["task_title"] == W1)
        .unwrap();
    assert_eq!(superseded["approvable"], false);
    h.tool(
        router(),
        "superagent_task",
        json!({"action":"reports_page"}),
    );
    failed(h.finish(), "task_id or scope required");
    h.stop();
}

fn claim_result(h: &mut Host, tid: &str, snap: Value, report: &Value, pos: usize) -> Value {
    let mut input = result_input(&snap, "ready", pos);
    input["turn_id"] = tid.into();
    h.tool(
        context(RS, tid),
        "superagent_inbox",
        json!({"action":"claim"}),
    );
    h.history(RS, anchor(tid, 50), json!([input]), None);
    let batch = completed(h.finish());
    assert_eq!(batch["items"].as_array().unwrap().len(), 1, "{batch}");
    let item = &batch["items"][0];
    assert_eq!(item["report_id"], report["id"]);
    assert_eq!(item["report_kind"], "ready");
    item.clone()
}

fn deferred_review(h: &mut Host, authorize: bool) -> (Value, Value) {
    let request = if authorize {
        "[Project:alpha] Build cache and accept after independent review"
    } else {
        "[Project:alpha] Build cache and reserve a reviewer; await approval"
    };
    h.client.submit(U1, request).unwrap();
    assert_eq!(h.claim(json!([]))[0]["message_id"], U1);
    let dev = h.assign(W1, U1);
    let review = h.task(U1, "Review cache");
    let intents = h.count("pending_agent_intents");
    h.tool(
        router(),
        "superagent_assign",
        json!({"action":"create","task_id":review["id"],"role":"reviewer",
            "worker_profile":QA,"worker_key":W2,"defer_dispatch":true,"source_message_id":U1}),
    );
    h.create_worker(W2);
    h.verify_worker(W2);
    let binding = completed(h.finish());
    assert_eq!(binding["deferred"], true);
    assert_eq!(binding["worker_session"]["session_id"], W2);
    assert_eq!(h.count("pending_agent_intents"), intents);
    let reviewer = &binding["assignment"];
    if authorize {
        h.run(
            "superagent_task",
            json!({"action":"authorize_review","task_id":dev["assignment"]["task_id"],
                "reviewer_assignment_id":reviewer["id"],"source_message_id":U1}),
        );
    }
    h.delegate(W1, "dispatch");
    h.observe(worker_run());
    h.run(
        "superagent_reply",
        json!({"kind":"ack","reply_to":U1,"text":"Development dispatched","finish":true}),
    );
    assert_eq!(
        h.field("SELECT state FROM chat_messages WHERE id=?", U1),
        "handled"
    );
    h.tool(
        worker_context(W1, TA, MA),
        "superagent_report",
        json!({"kind":"ready","summary":"built"}),
    );
    let report = completed(h.finish());
    let item = claim_result(h, RT2, settled(worker_run(), RA), &report, 20);
    (reviewer.clone(), item)
}

#[test]
fn preauthorized_review_dispatches_from_result_turn_after_user_finish() {
    let mut h = Host::start(true);
    let (reviewer, item) = deferred_review(&mut h, true);
    let ctx = context(RS, RT2);
    h.tool(
        ctx.clone(),
        "superagent_task",
        json!({"action":"reports_page","scope":"alpha","report_kind":"ready","approvable_only":true}),
    );
    let page = completed(h.finish());
    assert_eq!(page["items"].as_array().unwrap().len(), 1);
    assert_eq!(page["items"][0]["id"], item["report_id"]);
    h.tool(
        ctx.clone(),
        "superagent_assign",
        json!({"action":"prepare","assignment_id":reviewer["id"],"report_id":item["report_id"]}),
    );
    h.verify_worker(W2);
    let prepared = completed(h.finish());
    assert_eq!(prepared["host_session_id"], W2);
    assert_eq!(prepared["intent"]["kind"], "worker_delegate");
    h.gate(
        ctx.clone(),
        "review",
        "agent",
        json!({"action":"delegate","target":W2,"text":format!("Review {}", item["report_id"])}),
        "allow",
    );
    let mut run = running(W2, "review", MB, TB);
    run["origin"]["turn_id"] = RT2.into();
    // Host acceptance must not predate the grant; anchor it to the later intent.
    let accepted = prepared["intent"]["created_at"].as_i64().unwrap();
    let timestamp = jiff::Timestamp::from_millisecond(accepted)
        .unwrap()
        .to_string();
    run["accepted_at"] = json!(timestamp);
    run["started_at"] = json!(timestamp);
    h.observe(run.clone());
    h.tool(
        ctx,
        "superagent_inbox",
        json!({"action":"finish","message_id":item["message_id"]}),
    );
    completed(h.finish());
    h.tool(
        worker_context(W2, TB, MB),
        "superagent_report",
        json!({"kind":"ready","summary":"verified","reviewed_report_ids":[item["report_id"]]}),
    );
    let report = completed(h.finish());
    let checked = claim_result(&mut h, RT3, settled(run, RB), &report, 30);
    h.tool(
        context(RS, RT3),
        "superagent_task",
        json!({"action":"update","task_id":item["task_id"],"changes":{"status":"done"},
            "report_id":item["report_id"],"reviewer_report_id":checked["report_id"]}),
    );
    completed(h.finish());
    for task in [&item["task_id"], &reviewer["task_id"]] {
        h.tool(
            context(RS, RT3),
            "superagent_task",
            json!({"action":"get","task_id":task}),
        );
        assert_eq!(completed(h.finish())["status"], "done");
    }
    h.stop();
}

#[test]
fn reviewer_prepare_rejects_mixed_sources_ungranted_and_superseded_results() {
    for authorized in [false, true] {
        let mut h = Host::start(true);
        let (reviewer, item) = deferred_review(&mut h, authorized);
        let mut args = json!({"action":"prepare","assignment_id":reviewer["id"],
            "report_id":item["report_id"]});
        if authorized {
            // A late failure invalidates the ready report even after claim.
            h.tool(
                worker_context(W1, TA, MA),
                "superagent_report",
                json!({"kind":"failed","summary":"late check failed"}),
            );
            completed(h.finish());
        } else {
            args["source_message_id"] = U1.into();
            h.tool(context(RS, RT2), "superagent_assign", args.clone());
            failed(
                h.finish(),
                "either source_message_id or report_id, not both",
            );
            args.as_object_mut().unwrap().remove("source_message_id");
        }
        h.tool(context(RS, RT2), "superagent_assign", args);
        h.verify_worker(W2);
        failed(
            h.finish(),
            "active review grant with claimed approvable ready report not found",
        );
        h.stop();
    }
}

#[test]
fn g08_partial_push_and_history_extend_old_claims_and_reply_once_per_topic() {
    for messages in [true, false] {
        let mut h = Host::start(messages);
        let [a, b] = two_helpers(&mut h);
        let beta = result_input(&settled(b, RB), "layout checked", 20);
        let alpha = result_input(&settled(a, RA), "cache checked", 21);
        if messages {
            // Only the first result has reached the observation stream.
            h.push(bound(&beta));
        }
        h.tool(router(), "superagent_inbox", json!({"action":"claim"}));
        h.history(RS, anchor(RT, 50), json!([beta]), Some(CURSOR));
        h.history(RS, page(50), json!([alpha]), None);
        let batch = completed(h.finish());
        let items = batch["items"].as_array().unwrap();
        assert_eq!(items.len(), 4, "{batch}");
        assert_eq!(items[0]["id"], U1);
        assert_eq!(items[1]["id"], U2);
        for (i, mid, user, text, thread, reply) in [
            (
                2,
                MB,
                U2,
                "layout checked",
                "project:beta",
                "cccccccccccccccccccccccccccccccc",
            ),
            (
                3,
                MA,
                U1,
                "cache checked",
                "project:alpha",
                "dddddddddddddddddddddddddddddddd",
            ),
        ] {
            let item = &items[i];
            assert_eq!(item["kind"], "helper_result");
            assert_eq!(item["task_message_id"], mid);
            assert_eq!(item["source_user_message_id"], user);
            assert_eq!(item["text"], text);
            let args = json!({"reply_to":item["message_id"],"reply_id":reply,"kind":"answer","text":text,"finish":true});
            let call = json!({"context":router(),"call_id":format!("reply-{i}"),
                "name":"superagent_reply","arguments":args,"workspace":ROOT});
            let row = completed(h.rpc("tools.call", call.clone()));
            assert_eq!(row["reply_to"], user);
            assert_eq!(row["thread_id"], thread);
            assert_eq!(completed(h.rpc("tools.call", call))["duplicate"], true);
            h.tool(router(), "superagent_reply", args);
            failed(h.finish(), "not an input owned");
            h.run(
                "superagent_inbox",
                json!({"action":"finish","message_id":user}),
            );
        }
        if messages {
            h.push(bound(&beta));
            h.push(bound(&alpha));
        }
        assert!(h.claim(json!([beta, alpha])).is_empty());
        assert_eq!(h.count("chat_messages"), 6);
        h.stop();
    }
}

fn worker_awaiting_result() -> Host {
    let mut h = Host::start(true);
    h.worker();
    h.observe(worker_run());
    // Leave no pending/claimed user that could independently trigger a wake.
    for user in [U1, U2] {
        h.run(
            "superagent_reply",
            json!({"reply_to":user,"kind":"answer","text":"received","finish":true}),
        );
    }
    h
}

fn failed_worker_delivery() -> Value {
    let mut snap = settled(worker_run(), RA);
    snap["delivery"] = json!({"status":"failed","fault":{"message":"delivery failed"}});
    snap
}

fn expect_worker_alert_wake(h: &mut Host) {
    h.router_state(None);
    assert_eq!(h.field(
        "SELECT event_kind FROM chat_messages WHERE reply_to=? AND state='pending' AND wake_needed=1",
        U1,
    ), "worker_alert");
    h.answer("session.get", target(RS), session(RS));
    let wake = h.expect("message.send");
    assert_eq!(wake["params"]["target"], target(RS)["target"]);
    assert_eq!(wake["params"]["mode"], "follow_up");
    assert!(
        wake["params"]["text"]
            .as_str()
            .unwrap()
            .contains("superagent_inbox")
    );
    h.reply(
        &wake,
        accepted(RS, wake["params"]["message_id"].as_str().unwrap()),
    );
}

#[test]
fn g08_failed_delivery_survives_restart_without_snapshot_replay() {
    let mut h = worker_awaiting_result();
    // Hold the dispatcher in reconciliation so it cannot send a wake before the crash.
    h.resync();
    let outgoing = h.expect("session.delegations");
    assert_eq!(outgoing["params"], target(RS));
    h.observe(failed_worker_delivery());
    h.barrier();
    assert_eq!(h.run_field("delivery_status", MA), "failed");
    let alert = h.field(
        "SELECT id FROM chat_messages WHERE run_id=? AND state='pending' AND wake_needed=1",
        &h.run_field("id", MA),
    );
    h.process.0.kill().unwrap();
    h.exit(false);

    // Both initial_states and outgoing are empty; the Router is already idle.
    let mut h = Host::start_in(true, h.dir, None);
    expect_worker_alert_wake(&mut h);
    h.tool(
        context(RS, TB),
        "superagent_inbox",
        json!({"action":"claim"}),
    );
    h.history(RS, anchor(TB, 50), json!([]), None);
    let batch = completed(h.finish());
    let items = batch["items"].as_array().unwrap();
    assert_eq!(items.len(), 1, "{batch}");
    assert_eq!(items[0]["message_id"], alert);
    assert_eq!(items[0]["kind"], "worker_alert");
    assert_eq!(items[0]["task_message_id"], MA);
    assert_eq!(items[0]["delivery_status"], "failed");
    assert_eq!(items[0]["state"], "claimed");
    h.stop();
}

#[test]
fn g08_failed_delivery_abandoned_and_late_results_wake_idle_router() {
    for scenario in ["failed", "abandoned", "late"] {
        let mut h = worker_awaiting_result();
        if scenario == "failed" {
            h.observe(failed_worker_delivery());
        } else {
            let snap = settled(worker_run(), RA);
            let result = bound(&result_input(&snap, "checks complete", 20));
            if scenario == "abandoned" {
                h.push(result.clone());
                h.barrier();
                assert_eq!(h.field(
                    "SELECT bound_turn_id FROM chat_messages WHERE host_result_message_id=? AND wake_needed=0",
                    RA,
                ), RT);
            }
            h.push(
                json!({"kind":"turn.finished","host_id":HOST,"host_incarnation":INC,
                "session_id":RS,"agent_id":ROUTER,"turn_id":RT,"data":{"outcome":"completed"}}),
            );
            if scenario == "late" {
                h.push(result);
                let unsub = h.expect("events.unsubscribe");
                h.reply(&unsub, json!({"ended":true}));
                h.subscribe();
                h.outgoing(json!([]));
                h.router_state(None);
            }
        }
        expect_worker_alert_wake(&mut h);
        h.stop();
    }
}

#[test]
fn g08_progress_and_dependency_waits_do_not_generate_result_noise() {
    let mut h = Host::start(true);
    h.worker();
    h.assign(W2, U1);
    h.delegate(W2, "qa");
    let runs = [worker_run(), running(W2, "qa", MB, TB)];
    for run in &runs {
        h.observe(run.clone());
    }
    for (sid, tid, mid, args) in [
        (W1, TA, MA, json!({"kind":"progress","summary":"working"})),
        (
            W2,
            TB,
            MB,
            json!({"kind":"paused","waiting_for":"dependency","summary":"waiting on dev"}),
        ),
    ] {
        h.tool(worker_context(sid, tid, mid), "superagent_report", args);
        completed(h.finish());
    }
    let mut history = vec![];
    for (run, result, pos) in [(runs[0].clone(), RA, 30), (runs[1].clone(), RB, 31)] {
        let input = result_input(&settled(run, result), "still working", pos);
        h.push(bound(&input));
        history.push(input);
    }
    assert_eq!(h.claim(json!(history)).len(), 2);
    assert_eq!(h.count("reports"), 2);
    assert_eq!(h.count("chat_messages"), 2);
    for mid in [MA, MB] {
        assert_eq!(h.run_field("execution_status", mid), "completed");
    }
    h.stop();
}

#[test]
fn g09_resync_queries_router_for_settled_delegations_missing_from_baseline() {
    let mut h = Host::start(true);
    h.worker();
    h.observe(worker_run());
    h.barrier();
    assert_eq!(h.run_field("execution_status", MA), "running");
    h.resync();
    h.outgoing(json!([settled(worker_run(), RA)]));
    h.reconciled();
    h.observe(worker_run()); // stale revision must not resurrect execution
    h.barrier();
    assert_eq!(h.run_field("execution_status", MA), "completed");
    assert_eq!(h.run_field("delivery_status", MA), "accepted");
    assert_eq!(h.run_field("result_message_id", MA), RA);
    assert_eq!(h.count("delegation_runs"), 1);
    h.stop();
}

#[test]
fn g10_eviction_and_missing_origin_anchor_leave_unknown_without_redispatch() {
    let mut h = Host::start(false);
    let a = h.worker();
    h.observe(worker_run());
    h.barrier();
    h.resync();
    h.outgoing(json!([]));
    h.lookup(MA, json!({"status":"not_retained"}));
    h.missing_anchor(RS, anchor(RT, 50));
    h.reconciled();
    assert_eq!(h.run_field("execution_status", MA), "unknown");
    assert_eq!(h.run_field("delivery_status", MA), "unknown");
    assert_eq!(h.count("delegation_runs"), 1);
    h.start_prepare(&a);
    h.verify_worker(W1);
    failed(h.finish(), "live run or unresolved intent");
    h.stop();
}

#[test]
fn g12_cancel_freezes_a_even_when_b_starts_before_the_receipt() {
    let mut h = Host::start(true);
    let a = h.worker();
    h.observe(worker_run());
    // A later active Turn is already visible. A Worker state lookup is not authorized.
    let mut latest = envelope(W1, state(W1, Some(TC))["data"].clone());
    latest["kind"] = "session.state".into();
    h.push(latest);
    h.barrier();
    assert_eq!(
        h.client.status().unwrap()["sessions"][W1]["active_turn_id"],
        TC
    );
    let task = a["assignment"]["task_id"].as_str().unwrap().to_owned();
    let cancel = h
        .ipc(
            move |c| c.cancel_target("task", &task, None, Some("stop A")),
            |h| {
                let f = h.expect_cancel(W1, TA, 7);
                // Hold the receipt across settlement, reuse and another actual dispatch.
                h.observe(settled(worker_run(), RA));
                let b = h.task(U1, "B");
                h.start_assign(&b, U1, W1);
                h.verify_worker(W1);
                assert_eq!(completed(h.finish())["assignment"]["task_id"], b["id"]);
                h.delegate(W1, "second");
                h.observe(running(W1, "second", MB, TB));
                h.barrier();
                h.finished_cancel(&f, W1, TA);
            },
        )
        .unwrap();
    assert_eq!(cancel["host_cancel"], "not_claimed");
    assert_eq!(cancel["cancel_targets"][0]["execution_turn_id"], TA);
    assert_eq!(cancel["cancel_targets"][0]["binding_revision"], 7);
    assert_eq!(cancel["task"]["status"], "cancelled");
    assert_eq!(h.run_field("execution_status", MB), "running");
    h.stop();
}

#[test]
fn g12_queued_without_a_turn_is_pending_and_never_closes_the_session() {
    let mut h = Host::start(true);
    let a = h.worker();
    let mut queued = worker_run();
    queued["execution"] = json!({"status":"queued"});
    queued.as_object_mut().unwrap().remove("started_at");
    h.observe(queued);
    h.barrier();
    let id = a["assignment"]["task_id"].as_str().unwrap().to_owned();
    let result = h
        .ipc(move |c| c.cancel_target("task", &id, None, None), |_| {})
        .unwrap();
    assert_eq!(result["cancelled_locally"], true);
    assert_eq!(result["host_cancel"], "pending_queued_no_turn");
    assert_eq!(result["cancel_targets"][0]["task_message_id"], MA);
    assert!(result["cancel_targets"][0]["execution_turn_id"].is_null());
    h.stop();
}

#[test]
fn g12_session_and_run_cancel_use_the_target_binding() {
    for (kind, sid, tid, rev) in [
        ("worker", W1, TA, 7),
        ("helper", H1, TA, 0),
        ("router", RS, RT, 7),
    ] {
        let mut h = Host::start(true);
        if sid == W1 {
            h.worker();
            h.observe(worker_run());
            h.barrier();
        } else if sid == H1 {
            two_helpers(&mut h);
        }
        for expected in [Some(tid), None] {
            let (kind, id) = if expected.is_none() && sid != RS {
                ("run", h.run_field("id", MA))
            } else {
                (kind, sid.to_owned())
            };
            let result = h
                .ipc(
                    move |c| c.cancel_target_checked(kind, &id, None, None, expected, None),
                    |h| {
                        if sid == RS {
                            h.router_state(expected.is_none().then_some(RT));
                        } else if sid == H1 {
                            let mut info = session(sid);
                            info["binding_revision"] = rev.into();
                            h.answer("session.get", target(sid), info);
                        }
                        let f = h.expect_cancel(sid, tid, rev);
                        h.finished_cancel(&f, sid, tid);
                    },
                )
                .unwrap();
            assert_eq!(result["host_cancel"], "not_claimed");
        }
        h.stop();
    }
}

#[test]
fn g12_invalid_binding_never_sends_cancel() {
    let mut h = Host::start(true);
    two_helpers(&mut h);
    let mut info = session(H1);
    info.as_object_mut().unwrap().remove("binding_revision");
    let err = h
        .ipc(
            |c| c.cancel_target_checked("helper", H1, None, None, Some(TA), None),
            |h| h.answer("session.get", target(H1), info),
        )
        .unwrap_err();
    assert!(err.contains("invalid Helper binding_revision"), "{err}");
    h.stop();
}

#[test]
fn g12_local_cancel_survives_host_rejection_or_invalid_receipt() {
    for outcome in ["failed", "unknown"] {
        let mut h = Host::start(true);
        let a = h.worker();
        h.observe(worker_run());
        h.barrier();
        let id = a["assignment"]["task_id"].as_str().unwrap().to_owned();
        let result = h
            .ipc(
                move |c| c.cancel_target("task", &id, None, None),
                |h| {
                    let f = h.expect_cancel(W1, TA, 7);
                    if outcome == "failed" {
                        h.forbidden(&f);
                    } else {
                        h.finished_cancel(&f, W1, TB);
                    }
                },
            )
            .unwrap();
        assert_eq!(result["cancelled_locally"], true);
        assert_eq!(result["host_cancel"], outcome);
        h.stop();
    }
}

#[test]
fn g12_task_rejects_turn_selectors_before_mutation() {
    let mut h = Host::start(true);
    let a = h.worker();
    h.observe(worker_run());
    let get = json!({"action":"get","task_id":a["assignment"]["task_id"]});
    let before = h.run("superagent_task", get.clone());
    for (run, turn) in [(Some(h.run_field("id", MA)), None), (None, Some(TA))] {
        let id = get["task_id"].as_str().unwrap().to_owned();
        let err = h
            .ipc(
                move |c| c.cancel_target_checked("task", &id, None, run.as_deref(), turn, None),
                |_| {},
            )
            .unwrap_err();
        assert!(
            err.contains("task cancellation accepts expected_revision"),
            "{err}"
        );
        assert_eq!(h.run("superagent_task", get.clone()), before);
    }
    h.stop();
}

#[test]
fn g13_peer_or_direct_turn_may_not_borrow_the_workers_assignment_to_report() {
    let mut h = Host::start(true);
    h.worker();
    h.observe(worker_run());
    h.tool(
        context(W1, TB),
        "superagent_report",
        json!({"kind":"ready","summary":"done"}),
    );
    failed(h.finish(), "missing task_message_id");
    assert_eq!(h.count("reports"), 0);
    h.stop();
}

fn peer_send(target: &str, mode: &str) -> Value {
    json!({"action":"send","target":target,"mode":mode,"text":"check the contract"})
}
fn peer_event(mid: &str, bound: bool) -> Value {
    let mut frame = envelope(
        W2,
        json!({"received_at":NOW,"mode":"steer","queue":"next-step",
        "order":12,"controller_revision":21,"in_reply_to":null,"text":"check the contract",
        "source":{"kind":"agent","source":{"agent_id":DEV,"session_id":W1},"relation":"peer","message_kind":"message"}}),
    );
    frame["message_id"] = mid.into();
    frame["kind"] = "message.accepted".into();
    if bound {
        frame["kind"] = "message.bound".into();
        frame["turn_id"] = TB.into();
        frame["data"]["history_position"] = 17.into();
        frame["data"]["recorded_at"] = NOW.into();
    }
    frame
}

#[test]
fn g14_worker_gate_limits_peer_sends_and_correlates_receipts_and_delivery_facts() {
    let mut h = Host::start(true);
    h.worker();
    h.observe(worker_run());
    h.assign(W2, U1);
    h.delegate(W2, "qa");
    h.observe(running(W2, "qa", MC, TB));
    h.assign(W3, U2);
    let ctx = worker_context(W1, TA, MA);
    for (i, args) in [
        json!({"action":"create","agent":QA,"text":"work"}),
        json!({"action":"delegate","target":W2,"text":"work"}),
        json!({"action":"control","target":W2,"command":"cancel"}),
        peer_send("parent", "steer"),
        peer_send("children", "steer"),
        peer_send("qa-alias", "steer"),
        peer_send(W2, "memory"),
        peer_send(W3, "steer"),
        peer_send(W1, "steer"),
    ]
    .into_iter()
    .enumerate()
    {
        h.gate(ctx.clone(), &format!("deny-{i}"), "agent", args, "deny");
    }
    assert_eq!(h.count("peer_observations"), 0);
    let mode_sql = "SELECT mode FROM peer_observations WHERE call_id=?";
    h.gate(
        ctx.clone(),
        "default",
        "agent",
        json!({"action":"send","target":W2,"text":"no explicit mode"}),
        "allow",
    );
    assert_eq!(h.field(mode_sql, "default"), "steer");
    h.gate(
        ctx.clone(),
        "later",
        "agent",
        peer_send(W2, "follow_up"),
        "allow",
    );
    assert_eq!(h.field(mode_sql, "later"), "follow_up");
    let send = peer_send(W2, "steer");
    h.gate(ctx.clone(), "peer", "agent", send.clone(), "allow");
    assert_eq!(h.peer("peer"), "gated");
    // Host assigns the MessageId. A message event by itself cannot guess the call.
    h.push(peer_event(MB, false));
    h.barrier();
    assert_eq!(h.peer("peer"), "gated");
    let mut receipt = accepted(W2, MB);
    receipt["result"]["queue"] = "next-step".into();
    h.push(finished(W1, TA, "peer", "success", &receipt.to_string()));
    h.barrier();
    assert_eq!(h.peer("peer"), "accepted");
    assert_eq!(
        h.field(
            "SELECT CAST(accepted_at AS TEXT) FROM peer_observations WHERE host_message_id=?",
            MB
        ),
        NOW.parse::<jiff::Timestamp>()
            .unwrap()
            .as_millisecond()
            .to_string()
    );
    h.push(peer_event(MB, true));
    h.barrier();
    assert_eq!(h.peer("peer"), "bound");
    assert_eq!(h.field(mode_sql, "peer"), "steer");
    assert_eq!(h.run_field("execution_status", MC), "running");
    assert_eq!(
        h.field(
            "SELECT bound_turn_id FROM peer_observations WHERE host_message_id=?",
            MB
        ),
        h.run_field("execution_turn_id", MC)
    );
    for outcome in ["denied", "failed"] {
        h.gate(ctx.clone(), outcome, "agent", send.clone(), "allow");
        h.push(finished(W1, TA, outcome, outcome, "rejected"));
        h.barrier();
        assert_eq!(h.peer(outcome), "rejected");
    }
    assert_eq!(h.count("peer_observations"), 5);
    h.stop();
}

fn direct(
    h: &mut Host,
    a: &Value,
    id: &'static str,
    reverse: impl FnOnce(&mut Host),
) -> Result<Value, String> {
    let aid = a["assignment_id"].as_str().unwrap().to_owned();
    h.ipc(
        move |c| c.send_agent_with_context("worker", W1, id, "status?", None, Some(&aid)),
        reverse,
    )
}
fn direct_info(h: &mut Host) {
    h.answer("session.get", target(W1), session(W1));
}
fn accept_direct(h: &mut Host) {
    direct_info(h);
    let f = h.expect("message.send");
    let mid = f["params"]["message_id"].as_str().unwrap();
    assert_eq!(mid.len(), 20);
    assert_eq!(
        f["params"],
        json!({"target":{"session_id":W1},"binding":{"mode":"revision","binding_revision":7},
        "message_id":mid,"mode":"follow_up","text":"status?"})
    );
    h.reply(&f, accepted(W1, mid));
}

#[test]
fn g19_direct_checks_target_and_assignment_and_replays_only_the_original_receipt() {
    let mut h = Host::start(true);
    let a = h.worker();
    let err = h
        .ipc(|c| c.send_agent("helper", H1, DIRECT, "status?"), |_| {})
        .unwrap_err();
    assert!(err.contains("Unknown Helper session"), "{err}");
    let err = h
        .ipc(
            |c| c.send_agent_with_context("worker", W1, DIRECT, "status?", None, Some("stale")),
            |_| {},
        )
        .unwrap_err();
    assert!(err.contains("assignment changed"), "{err}");
    let first = direct(&mut h, &a, DIRECT, accept_direct).unwrap();
    assert_eq!(first["delivery"], "accepted");
    assert_eq!(first["assignment_id_at_send"], a["assignment_id"]);
    let replay = direct(&mut h, &a, DIRECT, direct_info).unwrap();
    assert_eq!(replay["duplicate"], true);
    assert_eq!(replay["host_request_id"], first["host_request_id"]);
    assert_eq!(h.count("agent_direct_messages"), 1);
    h.stop();
}

#[test]
fn g19_direct_reservation_failure_never_sends() {
    let mut h = Host::start(true);
    let a = h.worker();
    let db = Connection::open(h.dir.path().join("ledger")).unwrap();
    db.execute_batch(
        "CREATE TRIGGER fail_save BEFORE INSERT ON agent_direct_messages
        BEGIN SELECT RAISE(ABORT, 'injected Direct persistence error'); END;",
    )
    .unwrap();
    let err = direct(&mut h, &a, DIRECT, direct_info).unwrap_err();
    assert!(err.contains("injected Direct persistence error"), "{err}");
    assert_eq!(h.count("agent_direct_messages"), 0);
    drop(db);
    h.stop();
}

#[test]
fn g19_direct_finalize_failure_never_resends_after_process_restart() {
    let mut h = Host::start(true);
    h.users();
    let a = h.assign(W1, U1);
    let db = Connection::open(h.dir.path().join("ledger")).unwrap();
    db.execute_batch(
        "CREATE TRIGGER fail_save BEFORE UPDATE ON agent_direct_messages
        BEGIN SELECT RAISE(ABORT, 'injected Direct persistence error'); END;",
    )
    .unwrap();
    let err = direct(&mut h, &a, DIRECT, accept_direct).unwrap_err();
    assert!(err.contains("Host accepted, ledger failed"), "{err}");
    let request = h.field(
        "SELECT host_request_id FROM agent_direct_messages WHERE id=? AND state='unknown'",
        DIRECT,
    );
    assert!(err.contains(&request), "{err}");
    let dir = h.shutdown();
    db.execute_batch("DROP TRIGGER fail_save").unwrap();
    drop(db);
    let mut h = Host::start_in(true, dir, Some(RT));
    // The driver accepts session.get only; a second message.send fails the test.
    let retry = direct(&mut h, &a, DIRECT, direct_info).unwrap_err();
    assert!(
        retry.contains(&format!("Direct unconfirmed; host_request_id={request}")),
        "{retry}"
    );
    assert_eq!(h.count("agent_direct_messages"), 1);
    h.stop();
}

#[test]
fn g19_direct_early_binding_survives_acceptance() {
    let mut h = Host::start(true);
    let a = h.worker();
    h.push(finished(RS, RT, "dispatch", "denied", "not authorized"));
    h.barrier();
    let row = direct(&mut h, &a, DIRECT, |h| {
        direct_info(h);
        let send = h.expect("message.send");
        let mid = send["params"]["message_id"].as_str().unwrap();
        assert_eq!(h.field(
            "SELECT state FROM agent_direct_messages WHERE host_request_id=?",
            mid,
        ), "unknown");
        h.push(json!({"kind":"message.bound","session_id":W1,"agent_id":DEV,
            "message_id":mid,"turn_id":TB,"data":{"source":{"kind":"automation","automation_id":"superagent"}}}));
        // A pending send receipt must not block unrelated ledger mutations.
        assert_eq!(h.prepare(&a)["intent"]["state"], "prepared");
        h.reply(&send, accepted(W1, mid));
    }).unwrap();
    assert_eq!(row["state"], "bound");
    assert_eq!(row["bound_turn_id"], TB);
    h.stop();
}

#[test]
fn worker_rotation_rejects_direct_accepted_during_idle_probe() {
    let mut h = Host::start(true);
    h.worker();
    h.push(finished(RS, RT, "dispatch", "denied", "not authorized"));
    h.barrier();
    let err = h
        .ipc(
            |c| c.rotate_session_checked("worker", W1, Some(W1)),
            |h| {
                h.answer("session.get", target(W1), session(W1));
                let probe = h.expect("session.state");
                assert_eq!(probe["params"], target(W1));
                let row = h
                    .ipc(
                        |c| c.send_agent("worker", W1, DIRECT, "status?"),
                        accept_direct,
                    )
                    .unwrap();
                assert_eq!(row["state"], "accepted");
                h.reply(&probe, state(W1, None));
            },
        )
        .unwrap_err();
    // The driver rejects any session.close frame before IPC completion or shutdown.
    assert!(err.contains("concurrent Direct"), "{err}");
    assert_eq!(
        h.field(
            "SELECT lifecycle FROM worker_sessions WHERE session_id=?",
            W1
        ),
        "ready"
    );
    h.stop();
}

#[test]
fn worker_rotation_rejects_pre_reserved_unknown_direct_before_idle_probe() {
    let mut h = Host::start(true);
    h.worker();
    h.push(finished(RS, RT, "dispatch", "denied", "not authorized"));
    h.barrier();
    let row = h
        .ipc(
            |c| c.send_agent("worker", W1, DIRECT, "pre-reserved?"),
            |h| {
                h.answer("session.get", target(W1), session(W1));
                let send = h.expect("message.send");
                assert_eq!(send["params"]["target"], json!({"session_id": W1}));
                // Direct row is now durably reserved as 'unknown' before Host acceptance.
                // Rotation must reject immediately without issuing session.get/state/close.
                let err = h
                    .ipc(|c| c.rotate_session_checked("worker", W1, Some(W1)), |_| {})
                    .unwrap_err();
                assert!(err.contains("active or concurrent Direct"), "{err}");
                let mid = send["params"]["message_id"].as_str().unwrap();
                h.reply(&send, accepted(W1, mid));
            },
        )
        .unwrap();
    assert_eq!(row["state"], "accepted");
    assert_eq!(
        h.field(
            "SELECT lifecycle FROM worker_sessions WHERE session_id=?",
            W1
        ),
        "ready"
    );
    h.stop();
}

#[test]
fn worker_rotation_does_not_block_prepare_during_host_probe() {
    let mut h = Host::start(true);
    let a = h.worker();
    h.push(finished(RS, RT, "dispatch", "denied", "not authorized"));
    h.barrier();
    let err = h
        .ipc(
            |c| c.rotate_session_checked("worker", W1, Some(W1)),
            |h| {
                h.answer("session.get", target(W1), session(W1));
                let probe = h.expect("session.state");
                assert_eq!(probe["params"], target(W1));
                assert_eq!(h.prepare(&a)["intent"]["state"], "prepared");
                h.reply(&probe, state(W1, None));
            },
        )
        .unwrap_err();
    assert!(err.contains("unsettled delegations"), "{err}");
    h.stop();
}

fn history_user(tid: &str, pos: usize, text: &str) -> Value {
    json!({"kind":"user","turn_id":tid,"position":pos,"text":text,"recorded_at":NOW,"source":{"kind":"user"}})
}
#[test]
fn g20_inspector_pins_each_execution_across_pages_and_never_falls_back_to_latest() {
    let mut h = Host::start(true);
    let a = h.worker();
    h.observe(settled(worker_run(), RA));
    h.prepare(&a);
    h.delegate(W1, "second");
    h.observe(settled(running(W1, "second", MB, TB), RB));
    h.barrier();
    let ra = h.run_field("id", MA);
    let rb = h.run_field("id", MB);
    let older = h
        .ipc(
            move |c| c.inspect_session_anchored("worker", W1, None, Some(TA), Some(&ra), 2),
            |h| {
                h.history(
                    W1,
                    anchor(TA, 2),
                    json!([history_user(TA, 5, "A start")]),
                    Some(CURSOR),
                );
            },
        )
        .unwrap();
    assert_eq!(older["items"][0]["text"], "A start");
    let cursor = older["next_cursor"].as_str().unwrap().to_owned();
    let end = h
        .ipc(
            move |c| c.inspect_session_anchored("worker", W1, Some(&cursor), None, None, 2),
            |h| {
                h.history(
                    W1,
                    page(2),
                    json!([
                        history_user(TA, 6, "A end"),
                        history_user(TB, 7, "B private")
                    ]),
                    Some("more"),
                );
            },
        )
        .unwrap();
    assert_eq!(end["turn_id"], TA);
    assert_eq!(end["items"].as_array().unwrap().len(), 1);
    assert_eq!(end["items"][0]["text"], "A end");
    assert!(end["next_cursor"].is_null());
    let newer = h
        .ipc(
            move |c| c.inspect_session_anchored("worker", W1, None, None, Some(&rb), 2),
            |h| {
                h.history(
                    W1,
                    anchor(TB, 2),
                    json!([
                        history_user(TB, 7, "B private"),
                        history_user(TC, 8, "C private")
                    ]),
                    Some("later"),
                );
            },
        )
        .unwrap();
    assert_eq!(newer["items"].as_array().unwrap().len(), 1);
    assert_eq!(newer["items"][0]["text"], "B private");
    assert!(newer["next_cursor"].is_null());
    let error = h
        .ipc(
            |c| c.inspect_session_anchored("worker", W1, None, Some(TA), None, 2),
            |h| {
                h.missing_anchor(W1, anchor(TA, 2));
            },
        )
        .unwrap_err();
    assert!(error.contains("(3201) SESSION_TURN_NOT_FOUND"), "{error}");
    h.stop();
}
