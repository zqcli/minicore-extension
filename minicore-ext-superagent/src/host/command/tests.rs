use super::*;
use serde_json::json;

#[test]
fn registry_is_operator_owned_typed_and_revisions_are_not_a_substitute_for_the_frozen_spec() {
    let mut settings = json!({"test":{
        "revision":"v1", "program":std::env::current_exe().unwrap(), "args":["a"],
        "cwd":std::env::current_dir().unwrap(), "timeout_secs":10}});
    let approved = registry(Some(&settings)).unwrap().remove("test").unwrap();
    assert_eq!(registry(None).unwrap().len(), 0);
    settings["test"]["args"] = json!(["b"]);
    let changed = &registry(Some(&settings)).unwrap()["test"];
    assert_eq!(approved.revision, changed.revision);
    assert_ne!(&approved, changed);
    for (k, v) in [
        ("program", json!("relative")),
        ("cwd", json!("relative")),
        ("timeout_secs", json!(0)),
        ("revision", json!(" ")),
        ("shell", json!(true)),
    ] {
        let mut bad = settings.clone();
        bad["test"][k] = v;
        assert!(registry(Some(&bad)).is_err(), "invalid {k} accepted");
    }
}

#[cfg(unix)]
fn fixture(cwd: &std::path::Path, script: &str, timeout_secs: u64) -> CommandSpec {
    // Fixed operator-owned test input; no CLI expression is supplied to the script at dispatch time.
    let p = cwd.join("fixture.sh");
    std::fs::write(&p, script).unwrap();
    CommandSpec {
        revision: "v1".into(),
        program: "/bin/sh".into(),
        args: vec![p.to_string_lossy().into_owned()],
        cwd: cwd.into(),
        timeout_secs,
    }
}

#[cfg(unix)]
#[test]
fn program_receives_only_fixed_argv_cwd_and_clean_environment() {
    let dir = tempfile::tempdir().unwrap();
    let mut cmd = fixture(
        dir.path(),
        "printf '%s|%s' \"$1\" \"${HOME:-absent}\"; pwd >&2; exit 7",
        5,
    );
    cmd.args.push("; touch should-not-exist".into());
    let o = cmd.start().unwrap().wait(|| false).unwrap();
    assert_eq!((o.status, o.exit_code), ("failed", Some(7)));
    assert_eq!(o.stdout, "; touch should-not-exist|absent");
    assert_eq!(
        o.stderr.trim(),
        dir.path().canonicalize().unwrap().to_str().unwrap()
    );
    assert!(!dir.path().join("should-not-exist").exists());
    assert!(!o.stdout_truncated && !o.stderr_truncated);
}

#[cfg(unix)]
#[test]
fn independent_large_pipes_are_drained_but_bounded_and_safe_for_inspect() {
    let dir = tempfile::tempdir().unwrap();
    let cmd = fixture(
        dir.path(),
        "printf '\\033[2J'; yes out | head -c 131072; yes err | head -c 131072 >&2; exit 0",
        15,
    );
    let o = cmd.start().unwrap().wait(|| false).unwrap();
    assert_eq!((o.status, o.exit_code), ("completed", Some(0)));
    assert!(o.stdout.len() <= CAP && o.stdout.len() >= CAP - 4 && o.stdout_truncated);
    assert_eq!(o.stderr.len(), CAP);
    assert!(o.stderr_truncated);
    assert!(!o.stdout.contains('\x1b'));
}

#[cfg(unix)]
#[test]
fn timeout_and_cancel_stop_owned_child_group_and_return_a_terminal_outcome() {
    let dir = tempfile::tempdir().unwrap();
    for (timeout, cancel, expected) in [(1, false, "timed_out"), (5, true, "cancelled")] {
        let cmd = fixture(
            dir.path(),
            "(sleep 2; echo leaked > marker) & echo ready > ready; wait",
            timeout,
        );
        let o = cmd
            .start()
            .unwrap()
            .wait(|| cancel && dir.path().join("ready").exists())
            .unwrap();
        assert_eq!(o.status, expected);
        std::fs::remove_file(dir.path().join("ready")).unwrap();
    }
    std::thread::sleep(Duration::from_millis(2100));
    assert!(
        !dir.path().join("marker").exists(),
        "descendant survived cancellation"
    );
}

#[cfg(unix)]
#[test]
fn descendant_holding_pipe_after_foreground_exit_does_not_block_report() {
    let dir = tempfile::tempdir().unwrap();
    let cmd = fixture(dir.path(), "sleep 3 & printf result", 10);
    let o = cmd.start().unwrap().wait(|| false).unwrap();
    assert_eq!(
        (o.status, o.exit_code, o.stdout.as_str()),
        ("completed", Some(0), "result")
    );
    assert!(o.duration_ms < 2500 && o.stdout_truncated);
}

#[cfg(windows)]
#[test]
fn windows_foreground_process_captures_exit_and_diagnostics() {
    let dir = tempfile::tempdir().unwrap();
    let cmd = CommandSpec {
        revision: "v1".into(),
        program: PathBuf::from(std::env::var_os("SystemRoot").unwrap()).join(r"System32\cmd.exe"),
        args: ["/d", "/c", "echo smoke & exit /b 17"]
            .map(String::from)
            .to_vec(),
        cwd: dir.path().into(),
        timeout_secs: 10,
    };
    let o = cmd.start().unwrap().wait(|| false).unwrap();
    assert_eq!((o.status, o.exit_code), ("failed", Some(17)));
    assert!(o.stdout.contains("smoke"));
}
