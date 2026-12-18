use super::*;

#[test]
fn mirrored_inputs_route_only_unambiguous_registered_mcp_calls() {
    use AcpPermissionDecision::{Deny, HostTool};
    use minicore_host_protocol::ApprovalMode;
    let registered = HashSet::from(["read".into()]);
    let options = [
        json!({"kind":"allow_once","optionId":"yes"}),
        json!({"kind":"reject_once","optionId":"no"}),
    ];
    for (name, input) in [
        (
            "call_mcp_tool",
            json!({"ServerName":"minicore","ToolName":"read","Arguments":{"path":"file"}}),
        ),
        ("mcp_minicore_read", json!({"path":"file"})),
    ] {
        for (args, expected, id) in [
            (input.clone(), HostTool, "yes"),
            (json!({}), Deny, "no"),
            (Value::Null, Deny, "no"),
        ] {
            let request = json!({"toolCall":{"toolCallId":"remote","name":name,"rawInput":input,"args":args}});
            let decision = classify_permission(&request, &registered);
            assert_eq!(decision, expected);
            assert_eq!(
                decision
                    .immediate_outcome(&options, true, ApprovalMode::Auto)
                    .unwrap()["outcome"]["optionId"],
                id
            );
        }
    }
    for call in [
        json!({"toolCallId":"r","name":"call_mcp_tool","args":{"ServerName":"other","ToolName":"read"}}),
        json!({"toolCallId":"r","name":"call_mcp_tool","args":{"ServerName":"minicore","ToolName":"read","Arguments":[]}}),
        json!({"toolCallId":"r","name":"minicore:read","toolName":"edit"}),
        json!({"toolCallId":"r","name":"mcp_minicore_unknown"}),
        json!({"toolCallId":"  ","name":"mcp_minicore_read"}),
        json!({"toolCallId":"r","name":"minicore:read","rawInput":[],"args":[]}),
    ] {
        assert_eq!(
            classify_permission(&json!({"toolCall":call}), &registered),
            Deny
        );
    }
}

#[test]
fn unwraps_call_mcp_tool_for_minicore_server() {
    let update = json!({
        "sessionUpdate": "tool_call",
        "toolCallId": "call_1",
        "name": "call_mcp_tool",
        "title": "MCP Tool bash",
        "rawInput": {
            "ServerName": "minicore",
            "ToolName": "bash",
            "Arguments": { "command": "git status" }
        }
    });
    let norm = normalize_for_display(&update);
    assert!(norm.is_minicore_mcp);
    assert_eq!(norm.tool_name, "bash");
    assert_eq!(norm.arguments, json!({ "command": "git status" }));
}

#[test]
fn unwrap_eager_mcp_tool_call_strips_synthetic_tool_summary() {
    let update = json!({
        "name": "mcp_minicore_agent",
        "title": "Run mcp_minicore_agent",
        "rawInput": {
            "action": "inspect",
            "target": { "kind": "team" },
            "toolSummary": "Inspect team status"
        }
    });
    let norm = normalize_for_display(&update);
    assert!(norm.is_minicore_mcp);
    assert_eq!(norm.tool_name, "agent");
    assert_eq!(
        norm.arguments,
        json!({ "action": "inspect", "target": { "kind": "team" } })
    );

    let title_only = json!({
        "title": "Run mcp_minicore_edit",
        "rawInput": {
            "path": "src/lib.rs",
            "old_text": "a",
            "new_text": "b",
            "toolSummary": "Edit lib.rs"
        }
    });
    let norm2 = normalize_for_display(&title_only);
    assert!(norm2.is_minicore_mcp);
    assert_eq!(norm2.tool_name, "edit");
    assert_eq!(
        norm2.arguments,
        json!({ "path": "src/lib.rs", "old_text": "a", "new_text": "b" })
    );
}

#[tokio::test]
async fn only_unambiguous_registered_routes_can_bypass_builtin_deny() {
    use minicore_host_protocol::ApprovalMode;
    for mode in [ApprovalMode::Ask, ApprovalMode::Auto] {
        let registered = HashSet::from(["read".into()]);
        let handler = async |request: Value| {
            classify_permission(&request, &registered)
                .immediate_outcome(request["options"].as_array().unwrap(), false, mode)
                .unwrap()
        };
        for (call, id) in [
            (
                json!({"name":"call_mcp_tool","rawInput":{"ServerName":"minicore","ToolName":"read","Arguments":{}}}),
                "yes",
            ),
            (json!({"name":"minicore:read"}), "yes"),
            (json!({"name":"mcp_minicore_read"}), "yes"),
            (json!({"title":"Run mcp_minicore_read"}), "no"),
            (
                json!({"name":"mcp_minicore_read","rawInput":{"ServerName":"other"}}),
                "no",
            ),
            (json!({"name":"minicore:read","rawInput":[]}), "no"),
            (json!({"name":"minicore:unknown"}), "no"),
            (
                json!({"name":"call_mcp_tool","rawInput":{"ServerName":"minicore","ToolName":"read","Arguments":null}}),
                "no",
            ),
            (
                json!({"name":"call_mcp_tool","rawInput":{"ServerName":"minicore","serverName":"other","ToolName":"read"}}),
                "no",
            ),
            (
                json!({"name":"other","rawInput":{"ServerName":"minicore","ToolName":"read"}}),
                "no",
            ),
        ] {
            let mut request = json!({"toolCall":call,"options":[{"optionId":"yes","kind":"allow_once"},{"optionId":"no","kind":"reject_once"}]});
            assert_eq!(handler(request.clone()).await["outcome"]["optionId"], "no");
            request["toolCall"]["toolCallId"] = json!("remote");
            assert_eq!(handler(request.clone()).await["outcome"]["optionId"], id);
            request["options"]
                .as_array_mut()
                .unwrap()
                .push(json!({"optionId":"extra","kind":"allow_once"}));
            assert_eq!(handler(request).await["outcome"]["optionId"], "no");
        }
    }
}

#[test]
fn builtin_auto_cannot_authorize_mcp_hints_without_a_valid_route() {
    use minicore_host_protocol::ApprovalMode;
    let registered = HashSet::from(["read".into()]);
    let options = [
        json!({"kind":"allow_once","optionId":"yes"}),
        json!({"kind":"reject_once","optionId":"no"}),
    ];
    let check = |request: Value, expected: AcpPermissionDecision, id: &str| {
        let decision = classify_permission(&request, &registered);
        assert_eq!(decision, expected, "{request}");
        assert_eq!(
            decision
                .immediate_outcome(&options, true, ApprovalMode::Auto)
                .unwrap()["outcome"]["optionId"],
            id
        );
    };
    let deny = |request| check(request, AcpPermissionDecision::Deny, "no");
    let native = json!({"toolCall":{"name":"run_command","title":"Run shell command","toolCallId":"r","rawInput":{"command":"example"}}});
    check(native.clone(), AcpPermissionDecision::BuiltinTool, "yes");
    for key in [
        "ServerName",
        "serverName",
        "server_name",
        "ToolName",
        "toolName",
        "tool_name",
    ] {
        for path in ["", "/toolCall", "/toolCall/rawInput", "/toolCall/args"] {
            let mut request = native.clone();
            if path.ends_with("args") {
                request["toolCall"]
                    .as_object_mut()
                    .unwrap()
                    .remove("rawInput");
                request["toolCall"]["args"] = json!({});
            }
            request.pointer_mut(path).unwrap()[key] = json!("minicore");
            deny(request);
        }
    }
    for call in [
        json!({"title":"Run mcp_minicore_read"}),
        json!({"title":"MCP Tool bash"}),
        json!({"title":"mcp_minicore_read"}),
        json!({"title":"  mCp ToOl  "}),
        json!({"title":"  McP tOoL read "}),
        json!({"title":"call_mcp_tool"}),
        json!({"title":"minicore:read"}),
        json!({"title":"Run mcp_minicore_read","rawInput":{"serverName":"minicore","toolName":"unknown"}}),
        json!({"name":"call_mcp_tool","args":{"ToolName":"read"}}),
        json!({"name":"minicore:read","title":"Run mcp_minicore_other"}),
        json!({"name":"mcp_minicore_read","args":null}),
        json!({"name":"minicore:read","rawInput":{},"args":{"command":"other"}}),
    ] {
        let mut request = json!({"toolCall":call});
        request["toolCall"]["toolCallId"] = json!("r");
        deny(request);
    }
}
