//! Separate native team membership from a formal Superagent assignment.
//! Members have no business role or ledger rows: Host's actual delegation
//! snapshots, the current primary assignment and explicit profiles are authority.
use super::*;

fn member_allowed(policy: &Value, id: &str) -> bool {
    policy["member_agents"]
        .as_array()
        .is_some_and(|ids| ids.iter().any(|v| v == id))
}
fn policy(root: &Value) -> Result<Value> {
    let contract: Value = serde_json::from_str(field(root, "contract")?)?;
    Ok(contract["native_policy"].clone())
}
fn listed_fields(p: &Value, names: &str) -> bool {
    p.as_object()
        .is_some_and(|o| o.keys().all(|k| names.split_whitespace().any(|n| n == k)))
}
fn leaf_delegation(p: &Value) -> bool {
    p.get("allow_delegation").is_none() || p["allow_delegation"] == false
}
fn profile_allowed(p: &Value, root: &Value, actual: bool) -> Result<()> {
    ensure!(
        p.get("source").is_none_or(|v| v == "native") && p["web_search"] == "off",
        "member must be native with web_search disabled"
    );
    let tools = p["tools"]
        .as_array()
        .ok_or_else(|| anyhow!("member tools unavailable"))?;
    let allowed = root["tools"]
        .as_array()
        .ok_or_else(|| anyhow!("primary tools unavailable"))?;
    ensure!(
        tools.iter().all(|t| t["name"]
            .as_str()
            .is_some_and(|n| !n.starts_with("superagent_") && allowed.iter().any(|v| v == n))),
        "member must not expand the primary's tools or use Superagent business tools"
    );
    if actual {
        ensure!(
            p["workspace"]["path"].as_str() == root["workspace"].as_str()
                && p["execution"]["approval"] == root["approval"],
            "member workspace or approval differs from the delegated primary"
        );
    } else if root["workspace"].is_null() {
        ensure!(
            p["workspace"]["path"].is_null(),
            "member must not introduce a different workspace"
        );
    }
    Ok(())
}

// The native parent task ID and its exact Turn are more precise than the
// reusable parent SessionID. A prior Task's child is never a current member.
fn same_team(d: &Value, parent: &str, root: &Value, host: &str, inc: &str) -> bool {
    d["host_id"] == host
        && d["host_incarnation"] == inc
        && d["caller"]["session_id"] == parent
        && d["caller"]["agent_id"] == root["agent"]
        && d["parent_task_message_id"] == root["task_message_id"]
        && d["origin"]["turn_id"] == root["turn_id"]
        && root["kind"] == "worker"
        && root["task_message_id"].is_string()
        && root["turn_id"].is_string()
}

// Query the candidate leaf's incoming associations, not the primary's entire
// retained roster. The same exact current parent/task/Turn check still applies.
fn incoming_team_member<'a>(
    result: &'a Value,
    parent: &str,
    root: &Value,
    target: &str,
    host: &str,
    inc: &str,
) -> Option<&'a Value> {
    result["incoming"]
        .as_array()?
        .iter()
        .find(|d| d["target"]["session_id"] == target && same_team(d, parent, root, host, inc))
}

impl Running {
    fn worker_root(&self, sid: &str) -> Result<Value> {
        let root = self.with_store(|s| ledger::active(&s.conn, &self.host, &self.inc, sid))?;
        ensure!(
            root["kind"] == "worker",
            "member parent is not an active primary Worker"
        );
        Ok(root)
    }

    fn team_target(&self, parent: &str, root: &Value, target: &str) -> Result<Option<String>> {
        let p = policy(root)?;
        if p["member_agents"].as_array().is_none_or(|v| v.is_empty()) {
            return Ok(None);
        }
        let result = self.rpc.call(
            "session.delegations",
            json!({"target":{"session_id":target}}),
        )?;
        ensure!(
            result["host_id"] == self.host && result["host_incarnation"] == self.inc,
            "foreign Host delegation snapshot"
        );
        if let Some(d) = incoming_team_member(&result, parent, root, target, &self.host, &self.inc)
        {
            let agent = field(&d["target"], "agent_id")?;
            ensure!(
                self.cfg.worker_members.contains(agent) && member_allowed(&p, agent),
                "member profile no longer authorized"
            );
            let info = self.info_modes(target, agent, &["memory", "persistent"])?;
            profile_allowed(&info["config"], &p, true)?;
            return Ok(Some(agent.to_owned()));
        }
        Ok(None)
    }

    /// true means this is an authorized native team action. Only an unrelated
    /// formal-peer send may proceed to the existing independent executor check.
    pub(super) fn worker_collaboration(&self, caller: &CallContext, a: &Value) -> Result<bool> {
        let action = field(a, "action")?;
        let root = self.worker_root(&caller.session_id)?;
        let p = policy(&root)?;
        let team = |target: &str| self.team_target(&caller.session_id, &root, target);
        match action {
            "create" => {
                ensure!(
                    listed_fields(
                        a,
                        "action agent alias text mode model reasoning allow_delegation"
                    ) && a
                        .get("mode")
                        .is_none_or(|v| matches!(v.as_str(), Some("memory" | "persistent")))
                        && leaf_delegation(a),
                    "create a leaf native member with no workspace or instruction override"
                );
                let agent = field(a, "agent")?;
                crate::common::text_size(field(a, "text")?)?;
                ensure!(
                    self.cfg.worker_members.contains(agent) && member_allowed(&p, agent),
                    "use an explicitly authorized worker member Agent ID"
                );
                profile_allowed(&self.defaults(agent)?, &p, false)?;
            }
            "delegate" => {
                ensure!(
                    listed_fields(
                        a,
                        "action target alias text model reasoning allow_delegation"
                    ) && leaf_delegation(a),
                    "delegate only to a leaf of your current team"
                );
                crate::common::text_size(field(a, "text")?)?;
                ensure!(
                    team(field(a, "target")?)?.is_some(),
                    "target is not your native team member"
                );
            }
            "inspect" => {
                let target = a["target"].as_str().unwrap_or("overview");
                if !matches!(target, "self" | "overview") && target != caller.session_id {
                    ensure!(
                        team(target)?.is_some(),
                        "inspect only your current native team member"
                    );
                }
            }
            "send" => {
                let target = field(a, "target")?;
                ensure!(
                    matches!(a["mode"].as_str(), Some("steer" | "follow_up")),
                    "explicit send mode required"
                );
                crate::common::text_size(field(a, "text")?)?;
                if target == "parent" || target == self.cfg.session {
                    ensure!(
                        target != "parent" || root["dispatch_origin"] == "live",
                        "Independent Task: send to the explicit router_session_id, not a fabricated parent"
                    );
                    let mid = field(&root, "task_message_id")?;
                    let result = self
                        .rpc
                        .call("session.delegations", json!({"task_message_id":mid}))?;
                    let d = &result["lookup"]["delegation"];
                    ensure!(
                        result["lookup"]["status"] == "found"
                            && d["host_id"] == self.host
                            && d["host_incarnation"] == self.inc
                            && d["task_message_id"] == mid
                            && d["target"]["session_id"] == caller.session_id
                            && d["target"]["agent_id"] == caller.agent_id
                            && d["execution"]["status"] == "running"
                            && d["execution"]["turn_id"] == caller.turn_id
                            && self.owns_formal_delegation(d, mid)?,
                        "not the actual current authorized Task"
                    );
                } else if team(target)?.is_none() {
                    return Ok(false);
                }
            }
            "wait" => {
                // Native omission means waiting on the caller's own active
                // children; explicit target lists still require team identity.
                if let Some(value) = a.get("targets") {
                    let targets = value
                        .as_array()
                        .filter(|v| !v.is_empty())
                        .ok_or_else(|| anyhow!("invalid native wait targets"))?;
                    for t in targets {
                        ensure!(
                            team(
                                t.as_str()
                                    .ok_or_else(|| anyhow!("invalid member Session ID"))?
                            )?
                            .is_some(),
                            "wait only on your current native team members"
                        );
                    }
                }
            }
            "control" => {
                ensure!(
                    matches!(field(a, "command")?, "cancel" | "close"),
                    "unsupported control"
                );
                ensure!(
                    team(field(a, "target")?)?.is_some(),
                    "control only your current native team members"
                );
            }
            _ => bail!("unsupported native team action"),
        }
        Ok(true)
    }

    pub(super) fn member_gate(&self, hook: &Value) -> Result<()> {
        let sid = field(hook, "session_id")?;
        let agent = field(hook, "agent_id")?;
        let turn = field(hook, "turn_id")?;
        let mid = field(hook, "task_message_id")?;
        ensure!(hook["host_id"] == self.host, "foreign Host");
        let result = self
            .rpc
            .call("session.delegations", json!({"task_message_id":mid}))?;
        let d = &result["lookup"]["delegation"];
        ensure!(
            result["lookup"]["status"] == "found"
                && d["task_message_id"] == mid
                && d["target"]["session_id"] == sid
                && d["target"]["agent_id"] == agent
                && d["execution"]["status"] == "running"
                && d["execution"]["turn_id"] == turn,
            "member is not executing an actual delegated Turn"
        );
        let parent = field(&d["caller"], "session_id")?;
        let root = self.worker_root(parent)?;
        let p = policy(&root)?;
        ensure!(
            same_team(d, parent, &root, &self.host, &self.inc) && member_allowed(&p, agent),
            "native member does not belong to this primary Turn"
        );
        let info = self.info_modes(sid, agent, &["memory", "persistent"])?;
        profile_allowed(&info["config"], &p, true)?;
        let name = field(hook, "tool_name")?;
        ensure!(
            !name.starts_with("superagent_"),
            "native members have no formal Superagent tools"
        );
        ensure!(
            hook["workspace"].as_str() == p["workspace"].as_str()
                && p["tools"]
                    .as_array()
                    .is_some_and(|v| v.iter().any(|t| t == name)),
            "member tool or workspace is outside the primary's approved execution"
        );
        if name != "agent" {
            return Ok(());
        }
        let a = &hook["arguments"];
        let action = field(a, "action")?;
        match action {
            "send" => {
                let target = field(a, "target")?;
                ensure!(
                    matches!(a["mode"].as_str(), Some("steer" | "follow_up")),
                    "explicit send mode required"
                );
                crate::common::text_size(field(a, "text")?)?;
                if target != "parent" && target != parent {
                    ensure!(
                        target != sid && self.team_target(parent, &root, target)?.is_some(),
                        "send only to your native parent or current sibling"
                    );
                }
            }
            "inspect" => {
                let target = field(a, "target")?;
                if target != "self" && target != sid {
                    ensure!(
                        self.team_target(parent, &root, target)?.is_some(),
                        "inspect only self or current native sibling"
                    );
                }
            }
            _ => bail!(
                "native members are leaves; their primary Worker controls delegation and final reports"
            ),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn incoming_target_lookup_keeps_only_the_current_exact_team() {
        let root = json!({"kind":"worker","agent":"w","task_message_id":"main","turn_id":"turn"});
        let member = json!({"host_id":"h","host_incarnation":"inc","caller":{"agent_id":"w","session_id":"parent"},"parent_task_message_id":"main","origin":{"turn_id":"turn"},"target":{"agent_id":"leaf","session_id":"child"}});
        let mut prior = member.clone();
        prior["parent_task_message_id"] = json!("prior-task");
        let mut unrelated = member.clone();
        unrelated["caller"]["session_id"] = json!("other-parent");
        let mut different_turn = member.clone();
        different_turn["origin"]["turn_id"] = json!("old-turn");
        let mut foreign = member.clone();
        foreign["host_incarnation"] = json!("other");
        let mut result = json!({"incoming":[prior, unrelated, different_turn, foreign, member],"outgoing":[member]});
        assert_eq!(
            incoming_team_member(&result, "parent", &root, "child", "h", "inc"),
            Some(&member)
        );
        result["incoming"].as_array_mut().unwrap().pop();
        // An outgoing relation is not evidence of this target's membership.
        assert!(incoming_team_member(&result, "parent", &root, "child", "h", "inc").is_none());
        assert!(incoming_team_member(&json!({}), "parent", &root, "child", "h", "inc").is_none());
        let allowed = json!({"member_agents":["leaf"]});
        assert!(member_allowed(&allowed, "leaf"));
        assert!(!member_allowed(&allowed, "another-profile"));
    }

    #[test]
    fn native_lineage_and_primary_tool_subset() {
        let root = json!({"kind":"worker","agent":"w","task_message_id":"main","turn_id":"turn"});
        let mut member = json!({"host_id":"h","host_incarnation":"inc","caller":{"agent_id":"w","session_id":"s"},"parent_task_message_id":"main","origin":{"turn_id":"turn"}});
        assert!(same_team(&member, "s", &root, "h", "inc"));
        member["parent_task_message_id"] = json!("past");
        assert!(!same_team(&member, "s", &root, "h", "inc"));
        let p = json!({"tools":["read","agent","superagent_report"],"approval":"ask","workspace":"/task"});
        let mut config = json!({"web_search":"off","tools":[{"name":"read"},{"name":"agent"}],"execution":{"approval":"ask"},"workspace":{"path":"/task"}});
        assert!(profile_allowed(&config, &p, true).is_ok());
        config["tools"][0]["name"] = json!("superagent_report");
        assert!(profile_allowed(&config, &p, true).is_err());
        config["tools"][0]["name"] = json!("bash");
        assert!(profile_allowed(&config, &p, true).is_err());
        config["tools"][0]["name"] = json!("read");
        config["workspace"]["path"] = json!("/other");
        assert!(profile_allowed(&config, &p, true).is_err());
        config["workspace"]["path"] = json!("/task");
        config["execution"]["approval"] = json!("auto");
        assert!(profile_allowed(&config, &p, true).is_err());
    }
}
