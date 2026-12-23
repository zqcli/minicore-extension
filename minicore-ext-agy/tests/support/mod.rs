use super::*;
pub mod process;

pub fn agy_host_config(mut config: HostConfig) -> HostConfig {
    config.extensions = serde_json::from_value(process::extensions()).unwrap();
    config
}

/// Read all native history records for `target` across pages.
pub async fn all_history(
    host: &Host,
    caller: &CallerContext,
    target: &SessionTarget,
) -> Result<Vec<HistoryRecordData>, Fault> {
    let mut records = Vec::new();
    let mut cursor = None;
    loop {
        let page = host
            .history_read(
                caller,
                target,
                &HistoryReadRequest {
                    cursor,
                    limit: 500,
                    direction: HistoryDirection::Forward,
                },
            )
            .await?
            .data;
        records.extend(page.items);
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    Ok(records)
}

/// Wait until `count` live retained finished turns settle and no turn/save work is active.
pub async fn settled_turn_infos(
    host: &Host,
    caller: &CallerContext,
    target: &SessionTarget,
    count: usize,
) -> Vec<TurnInfo> {
    let mut states = host.session_states(caller, target).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let history = all_history(host, caller, target).await.unwrap();
            let state = states.snapshot().unwrap().data;
            let finished_ids: Vec<TurnId> = history
                .iter()
                .filter_map(|row| match &row.item {
                    HistoryItemData::TurnFinished { .. } => row.turn_id.clone(),
                    _ => None,
                })
                .collect();
            if finished_ids.len() >= count && state.active_turn_id.is_none() {
                let mut infos = Vec::new();
                let mut active_race = false;
                for turn_id in finished_ids {
                    let Ok(snap) = host.turn_result_snapshot(caller, target, &turn_id).await else {
                        // A just-published TurnFinished can precede state.completed insertion if
                        // turn finalization finishes concurrently; retry on the next tick.
                        active_race = true;
                        break;
                    };
                    let Some(state) = snap.info().cloned() else {
                        continue;
                    };
                    let load_id = snap.load_id().cloned().expect("live Turn LoadId");
                    let config = snap.config().cloned().expect("live Turn config");
                    infos.push(TurnInfo {
                        id: snap.turn_id,
                        session_id: snap.session.session_id,
                        load_id,
                        state: state.state,
                        config_revision: state.config_revision,
                        config,
                        outcome: state.outcome,
                        requests: state.requests,
                        tool_rounds: state.tool_rounds,
                        phase: state.phase,
                        model_retry: state.model_retry,
                        model_attempts: state.model_attempts,
                        fault: state.fault,
                        cleanup_faults: state.cleanup_faults,
                        context_used_tokens: state.context_used_tokens,
                        context_window_tokens: state.context_window_tokens,
                    });
                }
                if !active_race && infos.len() >= count {
                    return infos;
                }
                if active_race {
                    tokio::task::yield_now().await;
                    continue;
                }
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .expect("actual Turn completion")
}

// Forward the real service's output unchanged. Only the armed callback is held:
// its launch snapshot has already been taken, but Host has not answered yet.
const GATE: &str = r#"
import json, os, socket, subprocess, sys
if sys.argv[4] == 'driver.env_exclusions':
    os.environ['HTTPS_PROXY'] = 'fixture-proxy'
    os.environ['AGY_GATE_SENTINEL'] = 'not-allowlisted'
with subprocess.Popen([sys.argv[1], 'serve'], stdout=subprocess.PIPE) as child:
    for line in child.stdout:
        msg = json.loads(line)
        method = msg.get('method')
        if method == 'turn.remote_creation' and msg['params']['action'] != 'bind':
            method = None
        if method == sys.argv[4] and os.path.exists(sys.argv[2]):
            os.unlink(sys.argv[2])
            with socket.create_connection(('127.0.0.1', int(sys.argv[3])), timeout=10) as gate:
                release = gate.recv(1)
                if release == b'X':
                    child.kill()
                    sys.exit(child.wait())
                assert release == b'1'
        sys.stdout.buffer.write(line)
        sys.stdout.buffer.flush()
    sys.exit(child.wait())
"#;

pub async fn callback_gate(
    workspace: &Path,
    method: &str,
) -> (HostConfig, tokio::net::TcpListener, PathBuf) {
    use tokio::net::TcpListener;
    let gate = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let armed = workspace.join("armed");
    let mut extensions = process::extensions();
    let process = &mut extensions["agy"]["backend"]["process"];
    let command = process["command"].take();
    process["command"] = if cfg!(windows) { "python" } else { "python3" }.into();
    process["args"] = serde_json::json!([
        "-u",
        "-c",
        GATE,
        command,
        armed,
        gate.local_addr().unwrap().port().to_string(),
        method
    ]);
    let mut host_config = super::agy_host_config(workspace);
    host_config.extensions = serde_json::from_value(extensions).unwrap();
    (host_config, gate, armed)
}
