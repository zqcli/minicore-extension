use super::*;
use crate::{callbacks::Callbacks, host::ExternalAgentTurnSink};
use futures_util::poll;

fn ack(rpc: &Rpc, id: &Value, result: Value) {
    rpc.receive(serde_json::from_value(json!({"jsonrpc":"2.0","id":id,"result":result})).unwrap());
}

#[tokio::test]
async fn prepare_rechecks_exclusions_before_cold_resume_and_fails_closed() {
    use crate::{
        AcpAdapter, AcpLaunchSpec, ToolEnvironmentExclusions, control::Prepare,
        session_pool::AcpSessionManager,
    };
    use minicore_host_protocol::{ExternalAgentConfig, ExternalAgentId, SessionId};

    struct Peer(ExternalAgentId);
    impl AcpAdapter for Peer {
        fn id(&self) -> &ExternalAgentId {
            &self.0
        }
        fn normalize_config(
            &self,
            raw: Option<&ExternalAgentConfig>,
        ) -> Result<Option<ExternalAgentConfig>, Fault> {
            Ok(raw.cloned())
        }
        fn resolve_launch(
            &self,
            _: Option<&ExternalAgentConfig>,
            exclusions: &ToolEnvironmentExclusions,
        ) -> Result<AcpLaunchSpec, Fault> {
            let mut env = std::collections::BTreeMap::new();
            if !exclusions.names().iter().any(|name| name == "TEST_SETTING") {
                env.insert("TEST_SETTING".into(), "present".into());
            }
            Ok(AcpLaunchSpec {
                command: "./must-not-spawn".into(),
                args: vec![],
                env,
                profile_name: "fixture".into(),
                allow_builtin_tools: false,
            })
        }
    }

    let manager = AcpSessionManager::new(Arc::new(Peer("probe".parse().unwrap())));
    let dir = tempfile::tempdir().unwrap();
    let mut params = json!({"session_id":SessionId::new().unwrap(),"remote_generation":1,
        "model":"echo","workspace":dir.path(),"resume_remote_session_id":"remote","excluded_env_vars":[]});
    assert!(serde_json::from_value::<Prepare>(params.clone()).is_err());
    params["callback_token"] = json!("probe-token");
    for (reply, expected) in [
        (
            json!({"excluded_env_vars":["TEST_SETTING"]}),
            "exclusions changed",
        ),
        (json!({}), "invalid Host environment exclusions"),
    ] {
        let (rpc, mut output) = Rpc::channel();
        let request: Prepare = serde_json::from_value(params.clone()).unwrap();
        let sink = Callbacks::new(
            rpc.clone(),
            request.callback_token.clone(),
            None,
            manager.tracker.clone(),
        );
        let probe = manager.prepare_session(request, CancellationToken::new(), &sink);
        tokio::pin!(probe);
        let bytes = tokio::select! {
            reply = &mut probe => panic!("prepare finished without revalidation: {reply}"),
            bytes = output.recv() => bytes.unwrap(),
        };
        let frame: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(frame["method"], "driver.env_exclusions");
        assert_eq!(frame["params"], json!({"callback_token":"probe-token"}));
        ack(&rpc, &frame["id"], reply);
        let result = probe.await;
        assert_eq!(result["outcome"], "failed");
        assert!(result["reason"].as_str().unwrap().contains(expected));
        assert!(output.try_recv().is_err());
    }
    manager.shutdown_all().await.unwrap();
}

#[tokio::test]
async fn streamed_updates_bound_encoded_size_and_wait_for_each_ack() {
    let (rpc, mut output) = Rpc::channel();
    let callbacks = Callbacks::new(rpc.clone(), "test".into(), None, Default::default());
    let original = "\u{1}\u{2}界🛰\n".repeat(16_000);
    callbacks.emit_model_delta(0, "text", &original);
    callbacks.emit_tool_output("po_1", "stdout", &original);
    let mut flush = callbacks.flush();
    let mut text = String::new();
    let mut tool = String::new();
    loop {
        if let std::task::Poll::Ready(result) = poll!(&mut flush) {
            result.unwrap();
            break;
        }
        let bytes = output.try_recv().unwrap();
        assert!(bytes.len() <= 256 * 1024);
        assert!(output.try_recv().is_err());
        let frame: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(frame["params"]["callback_token"], "test");
        match frame["method"].as_str().unwrap() {
            "turn.delta" => text.push_str(frame["params"]["delta"].as_str().unwrap()),
            "turn.observed_tool_output" => {
                tool.push_str(frame["params"]["chunk"].as_str().unwrap())
            }
            _ => panic!("unexpected method"),
        }
        ack(&rpc, &frame["id"], json!({}));
    }
    assert_eq!(text, original);
    assert_eq!(tool, original);
    callbacks.start_tool_call(
        0,
        "po_1",
        "read",
        json!({"text":"x".repeat(MAX_FRAME_BYTES)}),
    );
    assert!(
        callbacks
            .flush()
            .await
            .unwrap_err()
            .message()
            .contains("4 MiB")
    );
    assert!(output.try_recv().is_err());
}

#[tokio::test]
async fn cancelling_one_tool_keeps_its_permit_until_ack_and_leaves_other_tools_alive() {
    let (rpc, mut output) = Rpc::channel();
    let callbacks = Callbacks::new(rpc.clone(), "turn".into(), None, Default::default());
    let cancel = CancellationToken::new();
    let mut first = callbacks.execute_host_tool("read", json!({}), cancel.clone());
    let mut second = callbacks.execute_host_tool("read", json!({}), CancellationToken::new());
    assert!(poll!(&mut first).is_pending());
    assert!(poll!(&mut second).is_pending());
    let one: Value = serde_json::from_slice(&output.try_recv().unwrap()).unwrap();
    let two: Value = serde_json::from_slice(&output.try_recv().unwrap()).unwrap();
    assert_ne!(one["id"], two["id"]);
    cancel.cancel();
    assert!(poll!(&mut first).is_pending());
    let notice: Value = serde_json::from_slice(&output.try_recv().unwrap()).unwrap();
    assert_eq!(
        notice,
        json!({"jsonrpc":"2.0","method":"$/cancelRequest","params":{"id":one["id"],"callback_token":"turn"}})
    );
    ack(
        &rpc,
        &two["id"],
        json!({"outcome":"success","output":"ok","team_snapshot":"changed"}),
    );
    assert_eq!(second.await.unwrap().output.content().as_str(), "ok");
    assert_eq!(callbacks.team().as_deref(), Some("changed"));
    let mut done = callbacks.try_complete_turn();
    assert!(poll!(&mut done).is_pending());
    assert!(output.try_recv().is_err());
    ack(
        &rpc,
        &one["id"],
        json!({"outcome":"cancelled","output":"cancelled"}),
    );
    first.await.unwrap();
    assert!(poll!(&mut done).is_pending());
    let complete: Value = serde_json::from_slice(&output.try_recv().unwrap()).unwrap();
    assert_eq!(complete["method"], "turn.try_complete");
    ack(
        &rpc,
        &complete["id"],
        json!({"steering":null,"completed":true}),
    );
    assert!(done.await.unwrap().is_none());
    assert!(output.try_recv().is_err());
}

fn read_frame(output: &mut mpsc::UnboundedReceiver<Vec<u8>>) -> Value {
    serde_json::from_slice(&output.try_recv().expect("expected one Host frame")).unwrap()
}

#[tokio::test]
async fn dropped_tool_keeps_window_and_completion_barrier_until_host_reply() {
    let (rpc, mut output) = Rpc::channel();
    let callbacks = Callbacks::new(rpc.clone(), "turn".into(), None, Default::default());
    let tool = || callbacks.execute_host_tool("read", json!({}), CancellationToken::new());
    let mut calls = Vec::new();
    for _ in 0..4 {
        let mut call = tool();
        assert!(poll!(&mut call).is_pending());
        calls.push((read_frame(&mut output)["id"].clone(), call));
    }
    let (id, abandoned) = calls.pop().unwrap();
    drop(abandoned);
    assert_eq!(
        read_frame(&mut output),
        json!({
            "jsonrpc":"2.0", "method":"$/cancelRequest", "params":{"id":id,"callback_token":"turn"}
        })
    );
    let mut fifth = tool();
    let mut done = callbacks.try_complete_turn();
    assert!(poll!(&mut fifth).is_pending());
    assert!(poll!(&mut done).is_pending());
    assert!(output.try_recv().is_err());
    ack(&rpc, &id, json!({"outcome":"cancelled","output":""}));
    assert!(poll!(&mut fifth).is_pending());
    let next = read_frame(&mut output);
    assert_eq!(next["method"], "turn.execute_host_tool");
    calls.push((next["id"].clone(), fifth));
    for (id, call) in calls {
        assert!(poll!(&mut done).is_pending());
        assert!(output.try_recv().is_err());
        ack(&rpc, &id, json!({"outcome":"success","output":"ok"}));
        call.await.unwrap();
    }
    assert!(poll!(&mut done).is_pending());
    let complete = read_frame(&mut output);
    assert_eq!(complete["method"], "turn.try_complete");
    ack(
        &rpc,
        &complete["id"],
        json!({"completed":true,"steering":null}),
    );
    assert!(done.await.unwrap().is_none());
}

#[tokio::test]
async fn dropped_approval_keeps_encoded_byte_budget_and_blocks_completion() {
    let (rpc, mut output) = Rpc::channel();
    let callbacks = Callbacks::new(rpc.clone(), "turn".into(), None, Default::default());
    let mut approval = callbacks.request_approval(
        "read",
        "x".repeat(MAX_FRAME_BYTES / 2),
        minicore_host_protocol::ApprovalRisk::Medium,
        CancellationToken::new(),
    );
    assert!(poll!(&mut approval).is_pending());
    let request = read_frame(&mut output);
    drop(approval);
    let notice = read_frame(&mut output);
    assert_eq!(notice["method"], "$/cancelRequest");
    assert_eq!(notice["params"]["id"], request["id"]);
    let mut second = callbacks.execute_host_tool(
        "read",
        json!({"text":"x".repeat(MAX_FRAME_BYTES/2)}),
        CancellationToken::new(),
    );
    assert!(poll!(&mut second).is_pending());
    assert!(output.try_recv().is_err());
    drop(second); // not yet sent, so this must not produce another cancellation
    let mut done = callbacks.try_complete_turn();
    assert!(poll!(&mut done).is_pending());
    assert!(output.try_recv().is_err());
    ack(&rpc, &request["id"], json!({"approved":false}));
    assert!(poll!(&mut done).is_pending());
    let complete = read_frame(&mut output);
    assert_eq!(complete["method"], "turn.try_complete");
    ack(
        &rpc,
        &complete["id"],
        json!({"completed":true,"steering":null}),
    );
    assert!(done.await.unwrap().is_none());
}
