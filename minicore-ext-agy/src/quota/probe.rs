use super::{clean, cli};
use jiff::{Timestamp, tz::TimeZone};
use minicore_ext_agy::AgyUsageProfile;
use serde_json::Value;
use std::{process::Stdio, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::Command,
};
use tokio_util::sync::CancellationToken;

const LIMIT: u64 = 256 * 1024;
const MALFORMED: &str = "malformed quota payload";

#[derive(Debug, PartialEq)]
pub(super) struct Bucket {
    pub(super) name: String,
    pub(super) window: String,
    pub(super) remaining: Option<f64>,
    pub(super) disabled: bool,
    pub(super) description: Option<String>,
    pub(super) reset: Option<String>,
    pub(super) reset_at: Option<Timestamp>,
}

#[derive(Debug, PartialEq)]
pub(super) struct Group {
    pub(super) name: String,
    pub(super) models: Vec<String>,
    pub(super) buckets: Vec<Bucket>,
}

#[derive(Debug, PartialEq)]
pub(super) enum ProfileStatus {
    Loading,
    Ready(Vec<Group>),
    Empty,
    Unavailable(&'static str),
    Error(&'static str),
}

fn field(value: &Value) -> Option<String> {
    value.as_str().map(clean).filter(|s| !s.is_empty())
}

fn parse_models(value: &Value) -> Vec<String> {
    let Some(text) = value.as_str() else {
        return Vec::new();
    };
    let Some((_, rest)) = text.split_once("Models within this group:") else {
        return Vec::new();
    };
    let Some(line) = rest.trim_start().lines().next() else {
        return Vec::new();
    };
    line.split(',')
        .map(|item| clean(item).trim_end_matches('.').trim().to_owned())
        .filter(|s| !s.is_empty())
        .collect()
}

fn reset(value: &Value) -> Result<(Option<String>, Option<Timestamp>), &'static str> {
    if value.is_null() {
        return Ok((None, None));
    }
    let text = value.as_str().ok_or(MALFORMED)?.trim();
    if text.is_empty() {
        return Ok((None, None));
    }
    let time = text
        .parse::<Timestamp>()
        .map_err(|_| "invalid reset time")?;
    if time <= Timestamp::constant(1, 0) {
        return Ok((None, None));
    }
    let formatted = time
        .to_zoned(TimeZone::system())
        .strftime("%m-%d %H:%M")
        .to_string();
    Ok((Some(formatted), Some(time)))
}

fn decode(bytes: &[u8]) -> Result<ProfileStatus, &'static str> {
    let root: Value = serde_json::from_slice(bytes).map_err(|_| MALFORMED)?;
    let cmd = &root["command"];
    if root["status"] != "SUCCESS" || cmd["name"] != "usage" {
        return Err(MALFORMED);
    }
    let groups = cmd["data"]["groups"].as_array().ok_or(MALFORMED)?;
    if groups.is_empty() {
        return Ok(ProfileStatus::Empty);
    }
    let mut result = Vec::new();
    for group in groups {
        let name = field(&group["name"]).ok_or(MALFORMED)?;
        let models = parse_models(&group["description"]);
        let mut buckets = Vec::new();
        for bucket in group["buckets"].as_array().ok_or(MALFORMED)? {
            let remaining = match &bucket["remaining_fraction"] {
                Value::Null => None,
                value => Some(
                    value
                        .as_f64()
                        .filter(|n| n.is_finite() && (0.0..=1.0).contains(n))
                        .ok_or("invalid quota fraction")?,
                ),
            };
            let disabled = match &bucket["disabled"] {
                Value::Null => false,
                Value::Bool(flag) => *flag,
                _ => return Err(MALFORMED),
            };
            let description = field(&bucket["description"]);
            let window = field(&bucket["window"]).unwrap_or_default();
            let name = field(&bucket["name"])
                .or_else(|| field(&bucket["id"]))
                .or_else(|| (!window.is_empty()).then(|| window.clone()))
                .ok_or(MALFORMED)?;
            let (reset, reset_at) = reset(&bucket["reset_time"])?;
            buckets.push(Bucket {
                name,
                window,
                remaining,
                disabled,
                description,
                reset,
                reset_at,
            });
        }
        result.push(Group {
            name,
            models,
            buckets,
        });
    }
    Ok(ProfileStatus::Ready(result))
}

pub(super) fn parse(bytes: &[u8]) -> ProfileStatus {
    decode(bytes).unwrap_or_else(ProfileStatus::Error)
}

async fn bounded(stream: impl AsyncRead + Unpin) -> Result<Vec<u8>, &'static str> {
    let mut buf = Vec::new();
    stream
        .take(LIMIT + 1)
        .read_to_end(&mut buf)
        .await
        .map_err(|_| "failed to read AGY output")?;
    if buf.len() > LIMIT as usize {
        return Err("AGY output exceeded 256 KiB");
    }
    Ok(buf)
}

/// `None` means the owning generation was cancelled; never publish it as a probe error.
pub(super) async fn run(
    bin: &str,
    profile: &AgyUsageProfile,
    cancel: &CancellationToken,
    timeout: Duration,
) -> Option<ProfileStatus> {
    if cancel.is_cancelled() {
        return None;
    }
    let Some(path) = cli::executable(bin, profile.env.get("PATH").map(String::as_str)) else {
        return Some(ProfileStatus::Error("AGY executable not found"));
    };
    let mut cmd = Command::new(path);
    cmd.arg("--gemini_dir")
        .arg(&profile.gemini_dir)
        .arg("--app_data_dir")
        .arg(&profile.app_data_dir)
        .args(["usage", "--json"])
        .env_clear()
        .envs(&profile.env)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let deadline = tokio::time::Instant::now() + timeout;
    let mut backoff = [10, 20, 40].into_iter();
    let mut child = loop {
        if cancel.is_cancelled() {
            return None;
        }
        match cmd.spawn() {
            Ok(child) => break child,
            Err(error) if error.kind() == std::io::ErrorKind::ExecutableFileBusy => {
                let Some(ms) = backoff.next() else {
                    return Some(ProfileStatus::Error("could not launch AGY"));
                };
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return None,
                    _ = tokio::time::sleep_until(deadline) => return Some(ProfileStatus::Error("AGY usage timed out")),
                    _ = tokio::time::sleep(Duration::from_millis(ms)) => (),
                }
            }
            Err(_) => return Some(ProfileStatus::Error("could not launch AGY")),
        }
    };
    let stdout = child.stdout.take().expect("piped stdout");
    let stderr = child.stderr.take().expect("piped stderr");
    let result = tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(None),
        _ = tokio::time::sleep_until(deadline) => Err(Some("AGY usage timed out")),
        output = async {
            tokio::try_join!(bounded(stdout), bounded(stderr), async { child.wait().await.map_err(|_| "failed to wait for AGY") })
        } => output.map_err(Some),
    };
    match result {
        Err(message) => {
            // Always reap, including when one pipe overflowed while the other was idle.
            let _ = child.start_kill();
            if child.wait().await.is_err() {
                return Some(ProfileStatus::Error("failed to reap AGY"));
            }
            message.map(ProfileStatus::Error)
        }
        Ok((out, _, status)) if status.success() => Some(parse(&out)),
        Ok((_, err, _)) => {
            let text = String::from_utf8_lossy(&err).to_ascii_lowercase();
            if ["auth", "sign in", "login", "unauthorized"]
                .iter()
                .any(|s| text.contains(s))
            {
                Some(ProfileStatus::Unavailable("Authentication required"))
            } else {
                Some(ProfileStatus::Error("AGY usage failed"))
            }
        }
    }
}
