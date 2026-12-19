//! Read only named platform variables, after checking the Host's launch policy.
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

pub(super) fn excluded(names: &[String], key: &str) -> bool {
    names.iter().any(|name| {
        if cfg!(windows) {
            name.eq_ignore_ascii_case(key)
        } else {
            name == key
        }
    })
}

pub(super) fn user_home(names: &[String]) -> Result<std::path::PathBuf, Fault> {
    for key in ["HOME", "USERPROFILE"] {
        if excluded(names, key) {
            return Err(Fault::new(
                FaultKind::SessionResourceMissing,
                format!("Host excludes {key}; set an explicit AGY profile_dir without ~"),
            ));
        }
        if let Ok(home) = std::env::var(key)
            && !home.trim().is_empty()
        {
            return Ok(home.into());
        }
    }
    Err(Fault::new(
        FaultKind::SessionResourceMissing,
        "cannot determine user home directory for agy external agent",
    ))
}

fn inherit(keys: &[&str], names: &[String]) -> impl Iterator<Item = (String, String)> {
    keys.iter()
        .filter(move |key| !excluded(names, key))
        .filter_map(|&key| std::env::var(key).ok().map(|v| (key.to_owned(), v)))
}

pub(super) fn base(names: &[String]) -> Env {
    inherit(PLATFORM, names).collect()
}

pub(super) fn acp(config: &Env, names: &[String]) -> Result<Env, Fault> {
    let mut inherited = base(names);
    inherited.extend(inherit(ACP, names));
    #[cfg(not(windows))]
    inherited.extend(inherit(
        &["http_proxy", "https_proxy", "all_proxy", "no_proxy"],
        names,
    ));
    #[cfg(windows)]
    inherited.extend(inherit(
        &[
            "COMSPEC",
            "SystemDrive",
            "ProgramData",
            "ProgramFiles",
            "ProgramFiles(x86)",
            "HOMEDRIVE",
            "HOMEPATH",
            "USERNAME",
        ],
        names,
    ));
    let mut extra = Env::new();
    for (key, raw) in config {
        if excluded(names, key) {
            return Err(Fault::new(
                FaultKind::SessionConfigInvalid,
                "Host excludes the AGY environment override target",
            ));
        }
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
            // Resolve only from the filtered snapshot, never from overrides.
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
    use minicore_host_core::{ToolEnvironmentExclusions, runtime_resources::HostResourceBuilder};

    fn exclusions(keys: &[&str]) -> ToolEnvironmentExclusions {
        let view = ToolEnvironmentExclusions::default();
        HostResourceBuilder::builtins()
            .unwrap()
            .with_environment_exclusions(view.clone())
            .with_excluded_env_names(keys.iter().map(|key| key.to_string()));
        view
    }

    #[test]
    fn isolated_profile_cannot_restore_excluded_keys() {
        let dir = tempfile::tempdir().unwrap();
        for subdir in ["home", "tmp"] {
            std::fs::create_dir(dir.path().join(subdir)).unwrap();
        }
        let config = AgyConfig {
            profile_dir: Some(dir.path().display().to_string()),
            ..Default::default()
        }
        .canonical()
        .unwrap();
        let keys = ["HOME", "USERPROFILE", "TMPDIR", "GEMINI_HOME"];
        let spec = AgyAdapter
            .resolve_launch(Some(&config), &exclusions(&keys))
            .unwrap();
        for key in keys {
            assert!(!spec.env.contains_key(key));
        }
        assert_eq!(excluded(&["Home".into()], "HOME"), cfg!(windows));
    }

    #[tokio::test]
    async fn excluded_home_never_reaches_arguments_or_plugin_writes() {
        const CHILD: &str = "AGY_TEST_HOME_SOURCE";
        let Ok(key) = std::env::var(CHILD) else {
            for key in ["HOME", "USERPROFILE"] {
                let home = tempfile::tempdir().unwrap();
                let status = std::process::Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        "profile::environment::tests::excluded_home_never_reaches_arguments_or_plugin_writes",
                    ])
                    .env_remove("HOME")
                    .env(key, home.path())
                    .env(CHILD, key)
                    .status()
                    .unwrap();
                assert!(status.success());
                assert!(!home.path().join(".gemini").exists());
                assert!(!home.path().join("isolated").exists());
            }
            return;
        };
        let view = exclusions(&[&key]);
        for profile_dir in [None, Some("~/isolated".into())] {
            let cfg = AgyConfig {
                profile_dir,
                ..Default::default()
            }
            .canonical()
            .unwrap();
            for result in [
                AgyAdapter.resolve_launch(Some(&cfg), &view),
                AgyAdapter.prepare_launch(Some(&cfg), &view).await,
            ] {
                assert!(result.err().unwrap().message().contains("Host excludes"));
            }
        }
    }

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
            cmd.env("HTTPS_PROXY", "fixture-only");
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
        let view = exclusions(&["HTTPS_PROXY"]);
        assert_eq!(
            acp(&Env::new(), &[]).unwrap()["HTTPS_PROXY"],
            "fixture-only"
        );
        // Both runner and compaction use prepare_launch; driver preflight uses resolve_launch.
        for spec in [
            adapter.resolve_launch(Some(&cfg), &view).unwrap(),
            adapter.prepare_launch(Some(&cfg), &view).await.unwrap(),
        ] {
            assert!(!spec.env.contains_key("HTTPS_PROXY"));
            assert_eq!(spec.env["MOCK_AGY_LOG"], "fixture");
            for key in PRIVATE {
                assert!(!spec.env.contains_key(key));
            }
        }
        for key in PRIVATE.into_iter().chain(["HTTPS_PROXY"]) {
            let env = Env::from([("ALIAS".into(), format!("${key}"))]);
            assert!(acp(&env, &view.names()).is_err());
        }
        for key in [
            "AGY_CLI_FORCE_FILE_TOKEN_STORAGE",
            "antigravity_test",
            "MiniCore_remote_key",
            "GEMINI_HOME",
            "HTTPS_PROXY",
        ] {
            let env = Env::from([(key.into(), "fixture-only".into())]);
            assert!(acp(&env, &view.names()).is_err());
        }
    }
}
