use super::*;
use crate::{compaction, protocol::AcpClient};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

fn peer(script: &str, preserve_rpc_errors: bool) -> AcpClient {
    AcpClient::spawn(
        if cfg!(windows) { "python" } else { "python3" },
        &["-c".into(), script.into()],
        &std::env::current_dir().unwrap(),
        &std::env::vars().collect(),
        "ACP authentication required",
        (!preserve_rpc_errors).then_some("Open the following link to authenticate the ACP server:"),
        preserve_rpc_errors,
    )
    .unwrap()
}

#[tokio::test]
async fn only_explicit_rpc_rejections_preserve_peer_text() {
    for preserve in [true, false] {
        let client = peer("import sys; sys.stdin.read()", preserve);
        for (method, code, message, generic) in [
            (
                "session/resume",
                -32002,
                "Resource not found",
                FaultKind::TurnExternalSessionNotFound,
            ),
            (
                "session/new",
                -32001,
                "  quota 429\r\n第二行  \n",
                FaultKind::TurnModelUpstreamRateLimited,
            ),
            (
                "session/prompt",
                -32000,
                "Authentication required",
                FaultKind::TurnModelUpstreamAuthenticationFailed,
            ),
            (
                "session/set_config_option",
                -32602,
                "Invalid model",
                FaultKind::SessionConfigInvalid,
            ),
        ] {
            let pending = client
                .start_request(method, json!({"sessionId":"s"}))
                .await
                .unwrap();
            dispatch_frame(
                &client.inner,
                json!({
                    "jsonrpc":"2.0", "id":pending.id,
                    "error":{"code":code, "message":message, "data":{"sessionId":"s", "other":"private"}}
                }),
            );
            let fault = pending.wait(None).await.unwrap_err();
            if preserve {
                assert_eq!(fault.code(), 4299);
                assert_eq!(fault.message(), message);
            } else {
                assert_eq!(fault.kind(), Some(generic));
            }
        }
        client.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn malformed_results_keep_the_adapters_error_code() {
    let script = r#"
import json, sys
for line in sys.stdin:
    req = json.loads(line)
    result = {'usage':1} if req['method'] == 'session/prompt' else {'sessionId':'s', 'configOptions':1}
    print(json.dumps({'jsonrpc':'2.0','id':req['id'],'result':result}), flush=True)
"#;
    for (preserve, code) in [(false, 4299), (true, 4211)] {
        let client = peer(script, preserve);
        let timeout = Duration::from_secs(5);
        let prompt = client
            .start_session_prompt("s", "test", || Ok(()))
            .await
            .unwrap();
        assert_eq!(prompt.wait(Some(timeout)).await.unwrap_err().code(), code);
        let opened = client.session_new(json!({}), timeout).await;
        assert_eq!(opened.unwrap_err().code(), code);
        client.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn login_banner_does_not_hide_a_following_rpc_error() {
    let script = r#"
import json, sys
req = json.loads(sys.stdin.readline())
print('Open the following link to authenticate the ACP server:')
print('https://example.invalid/oauth?code=$CODE')
print(json.dumps({'jsonrpc':'2.0', 'id':req['id'], 'error':{
    'code':-32000, 'message':'Authentication required\r\nPlease sign in.\n'}}), flush=True)
"#;
    for preserve in [true, false] {
        let client = peer(script, preserve);
        let fault = client
            .session_new(json!({}), Duration::from_secs(5))
            .await
            .unwrap_err();
        if preserve {
            assert_eq!(fault.code(), 4299);
            assert_eq!(
                fault.message(),
                "Authentication required\r\nPlease sign in.\n"
            );
        } else {
            assert_eq!(
                fault.kind(),
                Some(FaultKind::TurnModelUpstreamAuthenticationFailed)
            );
            assert_eq!(fault.message(), "ACP authentication required");
        }
        client.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn session_creation_without_a_valid_rejection_stays_uncertain() {
    let client = peer("import sys; sys.stdin.read()", true);
    let timeout = client
        .session_new(json!({}), Duration::ZERO)
        .await
        .unwrap_err();
    assert_eq!(timeout.code(), 4211);
    assert!(timeout.message().contains("timed out"));
    client.shutdown().await.unwrap();

    for script in [
        "import sys; sys.stdin.readline(); print('private', file=sys.stderr)",
        "import sys; sys.stdin.readline(); print('Open the following link to authenticate the ACP server: https://private.invalid')",
        r#"import sys; sys.stdin.readline(); print('{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"data":"private"}}')"#,
        r#"import sys; sys.stdin.readline(); print('{"jsonrpc":"2.0","id":1,"result":{"configOptions":"private"}}')"#,
        r#"import sys; sys.stdin.readline(); print('{"jsonrpc":"2.0","id":1,"result":{},"error":{"code":1,"message":"private"}}')"#,
    ] {
        let client = peer(script, true);
        let fault = client
            .session_new(json!({}), Duration::from_secs(5))
            .await
            .unwrap_err();
        assert_eq!(fault.kind(), Some(FaultKind::TurnModelRequestFailed));
        assert!(!fault.message().contains("private"));
        assert!(!fault.message().contains("timed out"));
        client.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn compact_reports_only_explicit_peer_error_text() {
    let client = peer(
        r#"
import json, sys
for line in sys.stdin:
    req = json.loads(line)
    update = {'sessionUpdate':'compaction_update', 'compactionId':'c', 'status':'failed',
              'error':{'message':'  compact\nfailed\n', 'data':'private'}}
    print(json.dumps({'jsonrpc':'2.0','method':'session/update','params':{'sessionId':'s','update':update}}))
    print(json.dumps({'jsonrpc':'2.0','id':req['id'],'result':{'stopReason':'end_turn'}}), flush=True)
"#,
        true,
    );
    dispatch_frame(
        &client.inner,
        json!({"method":"session/update","params":{
            "sessionId":"s", "update":{"sessionUpdate":"available_commands_update","availableCommands":[{"name":"compact"}]}
        }}),
    );
    let result = compaction::compact(
        &client,
        "s",
        "compact",
        &CancellationToken::new(),
        Duration::from_secs(5),
    )
    .await;
    let fault = result.outcome.err().expect("failed compaction");
    assert_eq!(fault.code(), 4299);
    assert_eq!(fault.message(), "  compact\nfailed\n");
    client.shutdown().await.unwrap();
}

#[tokio::test]
async fn dispatcher_preserves_response_errors_permissions_and_buffered_updates() {
    let client = peer("import sys; sys.stdin.read()", false);
    let result = json!({"nested": [{"text": "保留内容", "data": [1, 2, 3]}]});
    let (tx, rx) = oneshot::channel();
    client.inner.pending.lock().unwrap().insert(41, tx);
    dispatch_frame(&client.inner, json!({"id": 41, "result": result}));
    assert_eq!(rx.await.unwrap().unwrap(), result);
    let (tx, rx) = oneshot::channel();
    client.inner.pending.lock().unwrap().insert(42, tx);
    dispatch_frame(
        &client.inner,
        json!({
            "id": 42, "result": {"ignored": true}, "error": {"code": -32002, "message": "upstream failure"}
        }),
    );
    let error = rx.await.unwrap().unwrap_err();
    assert_eq!(error.code, -32002);
    assert_eq!(error.message, "upstream failure");

    let usage = json!({"sessionUpdate": "usage_update", "used": 120, "size": 1000});
    dispatch_frame(
        &client.inner,
        json!({"method": "session/update", "params": {"sessionId": "session", "update": usage}}),
    );
    let (updates, mut received) = mpsc::unbounded_channel();
    let (permissions, mut requested) = mpsc::unbounded_channel();
    client.attach_session(
        "session".into(),
        updates,
        Arc::new(move |params, _| {
            let permissions = permissions.clone();
            Box::pin(async move {
                permissions.send(params).unwrap();
                json!({"outcome": {"outcome": "cancelled"}}).into()
            })
        }),
    );
    assert_eq!(received.try_recv().unwrap(), usage);
    let live = json!({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "live text"}});
    dispatch_frame(
        &client.inner,
        json!({"method": "session/update", "params": {"sessionId": "session", "update": live}}),
    );
    assert_eq!(received.try_recv().unwrap(), live);
    let params = json!({"sessionId": "session", "toolCall": {"toolCallId": "call", "rawInput": {"path": "file"}}, "options": []});
    dispatch_frame(
        &client.inner,
        json!({"id": "permission", "method": "session/request_permission", "params": params}),
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), requested.recv())
            .await
            .unwrap()
            .unwrap(),
        params
    );
    dispatch_frame(
        &client.inner,
        json!({"id":"stale","method":"session/request_permission","params":params}),
    );
    client.detach_session("session");
    dispatch_frame(
        &client.inner,
        json!({"method":"session/update","params":{"sessionId":"session","update":usage}}),
    );
    let (next, mut next_updates) = mpsc::unbounded_channel();
    let (calls, mut calls_rx) = mpsc::unbounded_channel();
    client.attach_session(
        "session".into(),
        next,
        Arc::new(move |params, _| {
            let calls = calls.clone();
            Box::pin(async move {
                calls.send(params).unwrap();
                Value::Null.into()
            })
        }),
    );
    assert!(next_updates.try_recv().is_err());
    let live_request = json!({"sessionId":"session","toolCall":{"toolCallId":"next"}});
    dispatch_frame(
        &client.inner,
        json!({"id":"new","method":"session/request_permission","params":live_request}),
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), calls_rx.recv())
            .await
            .unwrap(),
        Some(live_request.clone())
    );
    assert!(requested.try_recv().is_err());
    // Dispatch and seal without yielding. The spawned task must count toward
    // the barrier even before its first poll, independently of a blocked write.
    let blocked = client.inner.stdin.lock().await;
    dispatch_frame(
        &client.inner,
        json!({"id":"last","method":"session/request_permission","params":live_request}),
    );
    tokio::time::timeout(Duration::from_secs(2), client.finish_session("session"))
        .await
        .unwrap();
    assert_eq!(
        calls_rx.try_recv().unwrap()["toolCall"]["toolCallId"],
        "next"
    );
    drop(blocked);
    for raw in [
        json!({"usage":{"totalTokens":13}}),
        json!({"stopReason":" ","usage":{"totalTokens":13}}),
    ] {
        let prompt = client
            .start_session_prompt("session", "test", || Ok(()))
            .await
            .unwrap();
        dispatch_frame(&client.inner, json!({"id":prompt.inner.id,"result":raw}));
        let result = prompt.wait(None).await.unwrap();
        assert_eq!(result.stop_reason.as_deref(), raw["stopReason"].as_str());
        assert_eq!(result.usage.unwrap().total_tokens, Some(13));
    }
    let pending = client.start_request("test", Value::Null).await.unwrap();
    assert_eq!(client.inner.pending.lock().unwrap().len(), 1);
    drop(pending);
    assert!(client.inner.pending.lock().unwrap().is_empty());
    client.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn command_catalog_wait_handles_notifications_timeout_cancellation_and_close() {
    // An idle boundary double supplies real child pipes; frames below exercise
    // the same dispatcher as stdout without process scheduling races.
    let client = peer("import sys; sys.stdin.read()", false);
    let timeout = Duration::from_secs(5);
    let wait = client.wait_for_command("late", "compact", timeout);
    tokio::pin!(wait);
    assert!(futures_util::poll!(&mut wait).is_pending());
    dispatch_frame(
        &client.inner,
        json!({
            "method": "session/update",
            "params": {
                "sessionId": "late",
                "update": {
                    "sessionUpdate": "available_commands_update",
                    "availableCommands": [{"name": "compact"}]
                }
            }
        }),
    );
    assert!(wait.await.unwrap());
    assert!(
        !client
            .wait_for_command("late", "missing", timeout)
            .await
            .unwrap()
    );

    let cancellation = CancellationToken::new();
    let cancelled = compaction::compact(&client, "cancel", "compact", &cancellation, timeout);
    tokio::pin!(cancelled);
    assert!(futures_util::poll!(&mut cancelled).is_pending());
    cancellation.cancel();
    assert!(matches!(
        cancelled.await.outcome,
        Ok(compaction::AcpCompactOutcome::Cancelled)
    ));

    let expired = client.wait_for_command("timeout", "compact", timeout);
    tokio::pin!(expired);
    assert!(futures_util::poll!(&mut expired).is_pending());
    tokio::time::advance(timeout).await;
    assert!(expired.await.unwrap_err().message().contains("timed out"));

    let closed = client.wait_for_command("closed", "compact", timeout);
    tokio::pin!(closed);
    assert!(futures_util::poll!(&mut closed).is_pending());
    let _ = client.shutdown().await;
    assert!(closed.await.unwrap_err().message().contains("closed"));
}

#[tokio::test]
async fn force_close_interrupts_a_blocked_writer_and_reaps_without_stdin() {
    let client = peer("import sys; sys.stdin.read()", false);
    let _blocked = client.inner.stdin.lock().await;
    let request = client.start_request("blocked", Value::Null);
    tokio::pin!(request);
    assert!(futures_util::poll!(&mut request).is_pending());
    assert_eq!(client.inner.pending.lock().unwrap().len(), 1);
    client.force_close();
    assert!(request.await.is_err());
    assert!(!client.is_alive());
    assert!(client.inner.pending.lock().unwrap().is_empty());
    client.shutdown().await.unwrap();
    assert!(client.inner.child.lock().await.is_none());
}

#[tokio::test]
async fn eof_and_blocked_grants_resolve_local_cancellation_before_the_barrier() {
    use crate::{
        AcpPermissionDecision,
        permissions::{PermissionOutcome, build_permission_handler},
        projector::tests::RecordingSink,
    };
    use minicore_host_protocol::ApprovalMode;
    for eof in [true, false] {
        let client = peer("import sys; sys.stdin.read()", false);
        let (tx, mut rx) = mpsc::unbounded_channel();
        let (ready, mut decision) = mpsc::unbounded_channel();
        let handler = build_permission_handler(
            ApprovalMode::Auto,
            true,
            |_| AcpPermissionDecision::HostTool,
            Arc::new(RecordingSink::default()),
            CancellationToken::new(),
            tx,
        );
        client.attach_session(
            "sid".into(),
            mpsc::unbounded_channel().0,
            Arc::new(move |params, closing| {
                let reply = handler(params, closing);
                let ready = ready.clone();
                Box::pin(async move {
                    let reply = reply.await;
                    ready.send(reply.is_grant()).unwrap();
                    reply
                })
            }),
        );
        let blocked = client.inner.stdin.lock().await;
        dispatch_frame(
            &client.inner,
            json!({"id":"req","method":"session/request_permission","params":{
            "sessionId":"sid","toolCall":{"toolCallId":"r","name":"read"},"options":[{"kind":"allow_once","optionId":"yes"}]}}),
        );
        assert_eq!(rx.try_recv().unwrap().outcome, PermissionOutcome::Pending);
        if eof {
            // Reader receives the prompt response and EOF before the spawned decision is polled.
            let (tx, rx) = oneshot::channel();
            client.inner.pending.lock().unwrap().insert(73, tx);
            dispatch_frame(
                &client.inner,
                json!({"id":73,"result":{"stopReason":"end_turn"}}),
            );
            force_close(&client.inner);
            assert_eq!(rx.await.unwrap().unwrap()["stopReason"], "end_turn");
            assert_eq!(decision.recv().await, Some(false));
        } else {
            assert_eq!(decision.recv().await, Some(true));
        }
        tokio::time::timeout(Duration::from_secs(2), client.finish_session("sid"))
            .await
            .unwrap();
        let event = rx.try_recv().unwrap();
        assert_eq!(event.tool_call_id, "r");
        assert_eq!(event.outcome, PermissionOutcome::Cancelled);
        assert!(rx.try_recv().is_err());
        drop(blocked);
        client.shutdown().await.unwrap();
    }
}
