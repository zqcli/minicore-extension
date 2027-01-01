//! Ext v4 does not let a backend override model, tools, or approval at creation.
use super::*;
use std::collections::{BTreeMap, BTreeSet};
#[derive(Clone)]
pub(super) struct Config {
    pub router: String,
    pub session: String,
    pub agents: BTreeMap<String, Role>,
    pub worker_members: BTreeSet<String>,
    pub instance: String,
    pub settings: Value,
    pub commands: BTreeMap<String, command::CommandSpec>,
    pub trigger_sources: BTreeMap<String, crate::ipc::TriggerSource>,
    pub ext: String,
}
pub(super) fn field<'a>(v: &'a Value, k: &str) -> Result<&'a str> {
    v[k].as_str()
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| anyhow!("missing {k}"))
}
fn contains(v: &Value, s: &str) -> bool {
    v.as_array().is_some_and(|xs| xs.iter().any(|i| i == s))
}
impl Config {
    pub fn parse(p: &Value) -> Result<Self> {
        ensure!(
            p["ext_protocol_version"] == 4
                && ["automation", "tools", "hooks.before_toolcall"]
                    .iter()
                    .all(|s| contains(&p["grants"], s))
                && contains(&p["host_capabilities"], "automation"),
            "requires v4 tools/hooks.before_toolcall/automation"
        );
        let s = &p["settings"];
        let router = field(s, "router_agent")?.to_owned();
        let mut agents = BTreeMap::from([(router.clone(), Role::Router)]);
        for (k, role) in [
            ("worker_agents", Role::Worker),
            ("helper_agents", Role::Helper),
        ] {
            for v in s[k].as_array().ok_or_else(|| anyhow!("missing {k} list"))? {
                let id = v
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| anyhow!("invalid agent id"))?;
                ensure!(
                    agents.insert(id.to_owned(), role).is_none(),
                    "duplicate configured Agent"
                );
            }
        }
        if !matches!(
            s["knowledge_maintenance"]["mode"].as_str(),
            None | Some("off")
        ) {
            ensure!(
                matches!(
                    s["knowledge_maintenance"]["mode"].as_str(),
                    Some("manual" | "idle")
                ),
                "invalid knowledge maintenance configuration"
            );
            let id = field(&s["knowledge_maintenance"], "helper_agent")?.to_owned();
            ensure!(
                matches!(agents.get(&id), None | Some(Role::Helper)),
                "maintenance profile conflicts with Router or Worker"
            );
            agents.insert(id, Role::Maintenance);
        }
        let mut worker_members = BTreeSet::new();
        if let Some(v) = s.get("worker_member_agents") {
            for member in v
                .as_array()
                .ok_or_else(|| anyhow!("invalid worker_member_agents list"))?
            {
                let id = member
                    .as_str()
                    .filter(|v| !v.is_empty())
                    .ok_or_else(|| anyhow!("invalid member Agent ID"))?;
                ensure!(
                    !agents.contains_key(id) && worker_members.insert(id.to_owned()),
                    "member Agent must be distinct from formal executors and other members"
                );
            }
        }
        Ok(Self {
            router,
            agents,
            worker_members,
            session: field(s, "router_session")?.into(),
            instance: p["instance_id"]
                .as_u64()
                .ok_or_else(|| anyhow!("missing numeric instance_id"))?
                .to_string(),
            ext: field(p, "extension_id")?.into(),
            settings: s.clone(),
            commands: command::registry(s.get("commands"))?,
            trigger_sources: crate::ipc::trigger_sources(s.get("trigger_sources"))?,
        })
    }
    pub fn hook_id(&self, a: &str) -> Result<String> {
        Ok(match self.agents.get(a) {
            Some(Role::Router) => "sa-router-policy".into(),
            Some(Role::Worker) => format!("sa-worker-{a}"),
            Some(Role::Helper) => format!("sa-helper-{a}"),
            Some(Role::Maintenance) => format!("sa-maintenance-{a}"),
            None if self.worker_members.contains(a) => format!("sa-member-{a}"),
            None => bail!("unconfigured Agent"),
        })
    }
    pub fn declarations(&self) -> Value {
        let hooks:Vec<_>=self.agents.keys().chain(self.worker_members.iter()).map(|a|json!({"scope":{"agent":a},"hook_id":self.hook_id(a).expect("configured agent"),"point":"toolcall.before","required":true})).collect();
        json!({"ext_protocol_version":4,"tools":crate::tools::specs(),"commands":[],"hooks":hooks,"automation":{}})
    }
    pub fn check_ready(&self, p: &Value) -> Result<()> {
        let a = &p["automation"];
        ensure!(
            a["id"] == self.ext
                && self
                    .agents
                    .keys()
                    .chain(self.worker_members.iter())
                    .all(|x| contains(&a["agents"], x)),
            "Automation agent grant mismatch"
        );
        ensure!(
            a["permissions"]["allow_message_events"] == true,
            "Automation requires allow_message_events to bind the actual incoming turn"
        );
        ensure!(
            a["permissions"]["allow_delegate"] == true,
            "Automation requires explicit allow_delegate for direct dispatch"
        );
        ensure!(
            a["permissions"]["allow_root_delegate"] == true,
            "Automation requires explicit allow_root_delegate for root task dispatch"
        );
        field(p, "host_id")?;
        field(p, "host_incarnation")?;
        Ok(())
    }
}
pub(super) fn safe_tools(c: &Value, role: Role) -> Result<()> {
    ensure!(
        c.get("source").is_none_or(|s| s == "native"),
        "requires native profile"
    );
    let approval = field(&c["execution"], "approval")?;
    ensure!(matches!(approval, "auto" | "ask"), "unknown approval mode");
    let names = c["tools"]
        .as_array()
        .ok_or_else(|| anyhow!("missing effective tools"))?
        .iter()
        .map(|b| field(b, "name"))
        .collect::<Result<Vec<_>>>()?;
    match role {
        Role::Router => {
            ensure!(c["web_search"] == "off", "Router web_search must be off");
            ensure!(
                names.contains(&"superagent_inbox")
                    && names.contains(&"superagent_reply")
                    && names.contains(&"agent")
                    && names.iter().all(|n| matches!(
                        *n,
                        "superagent_inbox"
                            | "superagent_reply"
                            | "superagent_task"
                            | "superagent_assign"
                            | "superagent_memory"
                            | "superagent_recall"
                            | "agent"
                            | "find_history"
                    )),
                "Router tool profile not restricted or incomplete"
            );
        }
        Role::Maintenance => {
            ensure!(
                c["web_search"] == "off"
                    && names.contains(&"superagent_memory")
                    && names
                        .iter()
                        .all(|n| matches!(*n, "superagent_memory" | "superagent_recall")),
                "maintenance profile requires only memory maintenance and optional bounded recall"
            );
        }
        Role::Helper if approval == "auto" => {
            ensure!(
                c["web_search"] == "off"
                    && names.iter().all(|n| matches!(
                        *n,
                        "superagent_memory"
                            | "superagent_recall"
                            | "superagent_report"
                            | "superagent_assign"
                            | "agent"
                            | "read"
                            | "find_history"
                    )),
                "unsafe automatic Helper profile"
            );
        }
        Role::Worker if approval == "auto" => {
            ensure!(
                c["web_search"] == "off"
                    && names.iter().all(|n| matches!(
                        *n,
                        "superagent_memory"
                            | "superagent_recall"
                            | "superagent_report"
                            | "superagent_assign"
                            | "agent"
                            | "read"
                            | "find_history"
                    )),
                "unbounded auto Worker; use native ask"
            );
        }
        _ => {}
    }
    Ok(())
}
