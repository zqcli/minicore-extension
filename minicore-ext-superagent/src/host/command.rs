//! An operator-registered foreground command. The task ledger, not this runner, owns its lifecycle.
use std::{
    collections::BTreeMap,
    path::PathBuf,
    process::{ExitStatus, Stdio},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use process_wrap::tokio::{ChildWrapper, CommandWrap};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    runtime::{Builder, Runtime},
};

const CAP: usize = 16 * 1024;
const TICK: Duration = Duration::from_millis(40);

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CommandSpec {
    pub revision: String,
    pub program: PathBuf,
    #[serde(default)]
    pub args: Vec<String>,
    pub cwd: PathBuf,
    pub timeout_secs: u64,
}

pub(super) fn registry(input: Option<&Value>) -> Result<BTreeMap<String, CommandSpec>> {
    let Some(input) = input else {
        return Ok(BTreeMap::new());
    };
    let entries: BTreeMap<String, CommandSpec> = serde_json::from_value(input.clone())
        .context("settings.commands must map IDs to fixed command specifications")?;
    for (id, spec) in &entries {
        ensure!(
            !id.trim().is_empty() && !spec.revision.trim().is_empty(),
            "command ID and revision are required"
        );
        ensure!(
            spec.program.is_absolute() && spec.cwd.is_absolute() && spec.timeout_secs != 0,
            "command {id} requires an absolute program, absolute cwd and positive timeout"
        );
        #[cfg(windows)]
        ensure!(
            !spec
                .program
                .extension()
                .and_then(|s| s.to_str())
                .is_some_and(|s| s.eq_ignore_ascii_case("bat") || s.eq_ignore_ascii_case("cmd")),
            "command {id}: register an explicit executable, not a shell batch file"
        );
    }
    Ok(entries)
}

pub(super) struct RunningCommand {
    child: Box<dyn ChildWrapper>,
    runtime: Runtime,
    started: Instant,
    timeout: Duration,
}

impl CommandSpec {
    /// Call only after rechecking the frozen spec against the current registry and claiming the execution.
    pub fn start(&self) -> Result<RunningCommand> {
        // One blocking extension worker owns this runtime, child and pipes. No DB lock is held.
        let runtime = Builder::new_current_thread().enable_all().build()?;
        let child = {
            let _entered = runtime.enter();
            let mut command = CommandWrap::with_new(&self.program, |c| {
                c.args(&self.args)
                    .current_dir(&self.cwd)
                    .env_clear()
                    .stdin(Stdio::null())
                    .stdout(Stdio::piped())
                    .stderr(Stdio::piped());
                #[cfg(windows)]
                if let Some(v) = std::env::var_os("SystemRoot") {
                    c.env("SystemRoot", v);
                }
            });
            #[cfg(unix)]
            command.wrap(process_wrap::tokio::ProcessGroup::leader());
            #[cfg(windows)]
            command
                .wrap(process_wrap::tokio::KillOnDrop)
                .wrap(process_wrap::tokio::JobObject);
            command
                .spawn()
                .context("could not start the registered command")?
        };
        Ok(RunningCommand {
            child,
            runtime,
            started: Instant::now(),
            timeout: Duration::from_secs(self.timeout_secs),
        })
    }
}

#[derive(Debug, Serialize)]
pub(super) struct CommandOutcome {
    pub status: &'static str,
    pub exit_code: Option<i32>,
    pub duration_ms: u64,
    pub stdout: String,
    pub stderr: String,
    pub stdout_truncated: bool,
    pub stderr_truncated: bool,
}

#[derive(Default)]
struct Capture {
    bytes: Vec<u8>,
    truncated: bool,
    eof: bool,
}

impl Capture {
    async fn read(&mut self, mut pipe: impl AsyncRead + Unpin) {
        let mut chunk = [0; 8192];
        loop {
            match pipe.read(&mut chunk).await {
                Ok(0) => {
                    self.eof = true;
                    break;
                }
                Ok(n) => {
                    let keep = n.min(CAP - self.bytes.len());
                    self.bytes.extend_from_slice(&chunk[..keep]);
                    self.truncated |= keep < n;
                }
                Err(_) => break, // captured exit is authoritative; explicitly mark the partial log below.
            }
        }
    }

    fn finish(self) -> (String, bool) {
        let mut text = String::new();
        let mut truncated = self.truncated || !self.eof;
        for c in String::from_utf8_lossy(&self.bytes).chars() {
            // PTY/inspect displays diagnostics, never raw terminal instructions.
            if c == '\r' {
                continue;
            }
            let c = if c.is_control() && !matches!(c, '\n' | '\t') {
                '�'
            } else {
                c
            };
            if text.len() + c.len_utf8() > CAP {
                truncated = true;
                break;
            }
            text.push(c);
        }
        (text, truncated)
    }
}

impl RunningCommand {
    /// Background thread; the caller owns cancellation. A wait error is an unknown outcome, never success.
    pub fn wait(mut self, cancel: impl Fn() -> bool) -> Result<CommandOutcome> {
        let stdout = self
            .child
            .stdout()
            .take()
            .context("command stdout unavailable")?;
        let stderr = self
            .child
            .stderr()
            .take()
            .context("command stderr unavailable")?;
        let (mut out, mut err) = (Capture::default(), Capture::default());
        let (status, exit) = self.runtime.block_on(async {
            let process = monitor(self.child.as_mut(), self.started, self.timeout, cancel);
            let pipes = async {
                tokio::join!(out.read(stdout), err.read(stderr));
            };
            tokio::pin!(process, pipes);
            tokio::select! {
                result = &mut process => {
                    // A detached descendant can inherit the pipes; don't mistake open stdout for a live task.
                    let _ = tokio::time::timeout(Duration::from_millis(250), pipes).await;
                    result
                },
                () = &mut pipes => process.await,
            }
        })?;
        let (stdout, stdout_truncated) = out.finish();
        let (stderr, stderr_truncated) = err.finish();
        Ok(CommandOutcome {
            status,
            exit_code: exit.code(),
            duration_ms: self.started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64,
            stdout,
            stderr,
            stdout_truncated,
            stderr_truncated,
        })
    }
}

async fn monitor(
    child: &mut dyn ChildWrapper,
    started: Instant,
    timeout: Duration,
    cancel: impl Fn() -> bool,
) -> Result<(&'static str, ExitStatus)> {
    fn finished(exit: ExitStatus) -> (&'static str, ExitStatus) {
        (
            if exit.success() {
                "completed"
            } else {
                "failed"
            },
            exit,
        )
    }
    let reason = loop {
        if let Some(exit) = child.try_wait()? {
            return Ok(finished(exit));
        }
        if cancel() {
            break "cancelled";
        }
        if started.elapsed() >= timeout {
            break "timed_out";
        }
        tokio::time::sleep(TICK).await;
    };
    if let Err(error) = child.start_kill() {
        // If it exited between observation and termination, report its real status instead.
        if let Some(exit) = child.try_wait()? {
            return Ok(finished(exit));
        }
        return Err(error).context("command termination could not be requested");
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(exit) = child.try_wait()? {
                return Ok((reason, exit));
            }
            tokio::time::sleep(TICK).await;
        }
    })
    .await
    .context("command termination could not be confirmed")?
}

// An error between spawn and wait must not leave the owned foreground children running.
impl Drop for RunningCommand {
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(None)) {
            let _ = self.child.start_kill();
        }
    }
}

#[cfg(test)]
mod tests;
