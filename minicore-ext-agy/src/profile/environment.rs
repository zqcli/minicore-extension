//! Read only named platform variables. Host credential exclusion lists are not
//! exposed to adapters, so no fallback may enumerate the parent environment.
use minicore_host_core::config::{DollarValue, parse_dollar_value};
use minicore_host_protocol::{Fault, FaultKind};
use std::collections::BTreeMap;

type Env = BTreeMap<String, String>;

#[cfg(windows)]
const PLATFORM: &[&str] = &[
    "SystemRoot",
    "WINDIR",
    "PATH",
    "PATHEXT",
    "TEMP",
    "TMP",
    "USERPROFILE",
    "APPDATA",
    "LOCALAPPDATA",
];
#[cfg(not(windows))]
const PLATFORM: &[&str] = &["PATH", "HOME", "LANG", "LC_ALL", "LC_CTYPE", "TMPDIR"];
const ACP: &[&str] = &[
    "HOME",
    "USER",
    "LOGNAME",
    "SHELL",
    "LANG",
    "LC_ALL",
    "LC_CTYPE",
    "TERM",
    "COLORTERM",
    "TMPDIR",
    "TEMP",
    "TMP",
    "XDG_CONFIG_HOME",
    "XDG_CACHE_HOME",
    "XDG_DATA_HOME",
    "XDG_STATE_HOME",
    "XDG_RUNTIME_DIR",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "NO_PROXY",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "NODE_EXTRA_CA_CERTS",
    "SSH_AUTH_SOCK",
];

fn inherit(keys: &[&str]) -> impl Iterator<Item = (String, String)> {
    keys.iter()
        .filter_map(|&key| std::env::var(key).ok().map(|v| (key.to_owned(), v)))
}

pub(super) fn base() -> Env {
    inherit(PLATFORM).collect()
}

pub(super) fn acp(config: &Env) -> Result<Env, Fault> {
    let mut inherited = base();
    inherited.extend(inherit(ACP));
    #[cfg(not(windows))]
    inherited.extend(inherit(&[
        "http_proxy",
        "https_proxy",
        "all_proxy",
        "no_proxy",
    ]));
    #[cfg(windows)]
    inherited.extend(inherit(&[
        "COMSPEC",
        "SystemDrive",
        "ProgramData",
        "ProgramFiles",
        "ProgramFiles(x86)",
        "HOMEDRIVE",
        "HOMEPATH",
        "USERNAME",
    ]));
    let mut extra = Env::new();
    for (key, raw) in config {
        let upper = key.to_ascii_uppercase();
        if ["ANTIGRAVITY_", "AGY_", "MINICORE_"]
            .iter()
            .any(|prefix| upper.starts_with(prefix))
            || matches!(upper.as_str(), "GEMINI_HOME" | "SSH_CONNECTION")
        {
            return Err(Fault::new(
                FaultKind::SessionConfigInvalid,
                "reserved AGY environment key",
            ));
        }
        let value = match parse_dollar_value(raw)? {
            DollarValue::Literal(lit) => lit.into_owned(),
            DollarValue::Env(name) => inherited.get(name).cloned().ok_or_else(|| {
                Fault::new(
                    FaultKind::SessionResourceMissing,
                    "AGY environment reference is unavailable or outside the inherited allowlist",
                )
            })?,
        };
        extra.insert(key.clone(), value);
    }
    inherited.extend(extra);
    Ok(inherited)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AgyAdapter, AgyConfig};
    use minicore_ext_acp::AcpAdapter;

    #[tokio::test]
    async fn parent_secrets_do_not_reach_turn_or_compaction() {
        const CHILD: &str = "AGY_TEST_ENV_CHILD";
        const PRIVATE: [&str; 5] = [
            "MINICORE_REMOTE_KEY",
            "CUSTOM_REMOTE_SECRET",
            "AGY_TEST_ENV_CHILD",
            "ANTIGRAVITY_API_KEY",
            "GOOGLE_API_KEY",
        ];
        if std::env::var(CHILD).as_deref() != Ok("fixture-only") {
            let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
            cmd.args([
                "--exact",
                "profile::environment::tests::parent_secrets_do_not_reach_turn_or_compaction",
            ]);
            for key in PRIVATE {
                cmd.env(key, "fixture-only");
            }
            let output = cmd.output().unwrap();
            assert!(
                output.status.success()
                    && String::from_utf8_lossy(&output.stdout).contains("1 passed")
            );
            return;
        }
        let cfg = AgyConfig {
            agent: Some("test".into()),
            env: Env::from([("MOCK_AGY_LOG".into(), "fixture".into())]),
            ..Default::default()
        }
        .canonical()
        .unwrap();
        let adapter = AgyAdapter;
        // Both runner and compaction use prepare_launch; driver preflight uses resolve_launch.
        for spec in [
            adapter.resolve_launch(Some(&cfg)).unwrap(),
            adapter.prepare_launch(Some(&cfg)).await.unwrap(),
        ] {
            assert_eq!(spec.env["MOCK_AGY_LOG"], "fixture");
            for key in PRIVATE {
                assert!(!spec.env.contains_key(key));
            }
        }
        for key in PRIVATE {
            assert!(acp(&Env::from([("ALIAS".into(), format!("${key}"))])).is_err());
        }
        for key in [
            "AGY_CLI_FORCE_FILE_TOKEN_STORAGE",
            "antigravity_test",
            "MiniCore_remote_key",
            "GEMINI_HOME",
        ] {
            assert!(acp(&Env::from([(key.into(), "fixture-only".into())])).is_err());
        }
    }
}
