use super::{
    app::{Action, App},
    cli::{self, Config},
    probe::{self, ProfileStatus::*},
    ui,
};
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use minicore_ext_agy::AgyUsageProfile;
use ratatui::{
    Terminal,
    backend::{Backend, CrosstermBackend, TestBackend},
    buffer::Buffer,
    style::Color,
};
use serde_json::json;

const SAMPLE: &str = r#"{"status":"SUCCESS","command":{"name":"usage","data":{"description":"Shared limits","groups":[{"name":"Gemini Models","buckets":[{"id":"gemini-weekly","name":"Weekly Limit Remaining","window":"weekly","remaining_fraction":0.9895,"reset_time":"2026-12-20T01:01:11Z"},{"id":"3p-5h","name":"Five Hour Limit Remaining","window":"5h","remaining_fraction":1},{"name":"Unknown","remaining_fraction":null},{"name":"Low","remaining_fraction":0.12}]}]}}}"#;

fn arguments(args: &[&str]) -> Result<Option<Config>, &'static str> {
    cli::parse(&args.iter().map(|s| s.to_string()).collect::<Vec<_>>())
}
fn config(args: &[&str]) -> Config {
    arguments(args).unwrap().unwrap()
}

#[test]
fn cli_never_parses_panel_input_as_options() {
    assert!(arguments(&["quota", "--help"]).unwrap().is_none());
    assert!(arguments(&["unknown"]).is_err());
    assert!(arguments(&["quota", "--require-separator"]).is_err());
    assert!(arguments(&["quota", "--agy-bin", "./agy"]).is_err());
    assert!(arguments(&["quota", "--default", "--default"]).is_err());
    assert!(arguments(&["quota", "--profile", "=root"]).is_err());
    assert!(arguments(&["quota", "--profile", "x="]).is_err());
    assert!(arguments(&["quota", "--profile", "x=.", "--profile", "X=."]).is_err());
    for name in ["..", "nested/name", "a\\b", "a b", "."] {
        assert!(arguments(&["quota", "--app-data-dir", name]).is_err());
    }
    let c = config(&[
        "quota",
        "--require-separator",
        "--agy-bin",
        "safe",
        "--",
        "--agy-bin",
        "evil",
    ]);
    assert_eq!(c.bin, "safe");
    assert!(c.notice.is_some());
    assert_eq!(c.profiles[0].0, "default");
    assert!(c.profiles[0].1.gemini_dir.ends_with(".gemini"));
    let c = config(&["quota", "--", "--help"]);
    assert_eq!(c.notice, Some("No matching profile; showing all"));
    let c = config(&[
        "quota",
        "--default",
        "--profile",
        "wo\x1brk=.",
        "--",
        "WORK",
    ]);
    assert_eq!(c.profiles.len(), 1);
    assert_eq!(c.profiles[0].0, "work");
    assert!(c.profiles[0].1.gemini_dir.is_absolute());
    assert!(cli::executable("agy", Some(":.:../bin")).is_none());
}

#[test]
fn isolated_usage_profile_has_no_side_effects_or_ambient_credentials() {
    let root = tempfile::tempdir().unwrap();
    for dir in ["home", "tmp"] {
        std::fs::create_dir(root.path().join(dir)).unwrap();
    }
    let profile = AgyUsageProfile::resolve(root.path().to_str(), None).unwrap();
    assert_eq!(profile.app_data_dir, "antigravity-cli");
    assert_eq!(profile.gemini_dir, root.path().join("gemini"));
    assert!(!profile.gemini_dir.exists());
    let env = &profile.env;
    assert_eq!(env["GEMINI_HOME"], profile.gemini_dir.to_string_lossy());
    assert_eq!(env["HOME"], root.path().join("home").to_string_lossy());
    assert_eq!(env["USERPROFILE"], env["HOME"]);
    assert_eq!(env["TMPDIR"], root.path().join("tmp").to_string_lossy());
    assert_eq!(env["AGY_CLI_DISABLE_AUTO_UPDATE"], "true");
    assert_eq!(env["AGY_CLI_FORCE_FILE_TOKEN_STORAGE"], "1");
    assert_eq!(env["AGY_ACP_FORCE_FILE_STORAGE"], "1");
    assert_eq!(env["SSH_CONNECTION"], "127.0.0.1 0 127.0.0.1 0");
    for key in [
        "TOKEN",
        "API_KEY",
        "AGY_API_KEY",
        "GOOGLE_API_KEY",
        "SSH_AUTH_SOCK",
        "RUST_LOG",
        "SHELL",
    ] {
        assert!(!env.contains_key(key));
    }
}

#[test]
fn parses_real_usage_and_rejects_unconfirmed_or_invalid_values() {
    let Ready(groups) = probe::parse(SAMPLE.as_bytes()) else {
        panic!("expected groups")
    };
    assert_eq!(groups[0].name, "Gemini Models");
    let rows = &groups[0].buckets;
    assert_eq!(rows[0].remaining, Some(0.9895));
    assert_eq!(rows[0].reset.as_ref().unwrap().len(), 11);
    assert_eq!(rows[1].remaining, Some(1.0));
    assert_eq!(rows[1].reset, None);
    assert_eq!(rows[2].remaining, None);
    let payload = |data| {
        probe::parse(
            json!({"status":"SUCCESS","command":{"name":"usage","data":data}})
                .to_string()
                .as_bytes(),
        )
    };
    for data in [
        json!({}),
        json!({"groups":null}),
        json!({"groups":[{}]}),
        json!({"groups":[{"name":"x"}]}),
    ] {
        assert_eq!(payload(data), Error("malformed quota payload"));
    }
    assert_eq!(payload(json!({"groups":[]})), Empty);
    for f in [json!(-0.1), json!(1.5), json!("NaN")] {
        assert_eq!(
            payload(
                json!({"groups":[{"name":"x","buckets":[{"name":"test","remaining_fraction":f}]}]})
            ),
            Error("invalid quota fraction")
        );
    }
    for epoch in ["", "1970-01-01T00:00:00Z", "1970-01-01T00:00:01Z"] {
        let Ready(groups) = payload(
            json!({"groups":[{"name":"x\u{9b}","buckets":[{"name":"\x1bname\n","window":"\x075h","reset_time":epoch}]}]}),
        ) else {
            panic!("unexpected payload")
        };
        assert_eq!(groups[0].name, "x");
        let bucket = &groups[0].buckets[0];
        assert_eq!(bucket.name, "name");
        assert_eq!(bucket.window, "5h");
        assert_eq!(bucket.remaining, None);
        assert_eq!(bucket.reset, None);
    }
}

#[test]
fn percentage_thresholds_follow_rounded_display_values() {
    for (fraction, label, color) in [
        (0.0, "! 0%", Color::Rgb(243, 139, 168)),
        (0.009, "! <1%", Color::Rgb(243, 139, 168)),
        (0.154, "! 15%", Color::Rgb(243, 139, 168)),
        (0.156, "16%", Color::Rgb(249, 226, 175)),
        (0.354, "35%", Color::Rgb(249, 226, 175)),
        (0.356, "36%", Color::Rgb(137, 180, 250)),
        (0.999, ">99%", Color::Rgb(137, 180, 250)),
        (1.0, "100%", Color::Rgb(137, 180, 250)),
    ] {
        assert_eq!(ui::percentage(Some(fraction)), (label.into(), color));
    }
    assert_eq!(ui::percentage(None).0, "—");
}

fn render(app: &mut App, width: u16, height: u16) -> (String, Buffer) {
    let mut term = Terminal::new(TestBackend::new(width, height)).unwrap();
    term.draw(|frame| ui::draw(frame, app)).unwrap();
    let buf = term.backend().buffer().clone();
    let text = buf
        .content()
        .chunks(usize::from(width))
        .map(|row| row.iter().map(|cell| cell.symbol()).collect::<String>())
        .collect::<Vec<_>>()
        .join("\n");
    (text, buf)
}

#[test]
fn standard_and_compact_keep_bucket_identity_and_real_percentages() {
    let mut app = App::new(&config(&["quota"]));
    app.accept(0, 0, probe::parse(SAMPLE.as_bytes()), "12:30:00".into());
    for (w, h) in [(91, 26), (58, 14)] {
        let (text, buf) = render(&mut app, w, h);
        for label in [
            "› default",
            "AGY quota",
            "updated 12:30:00",
            "Group",
            "Bucket / Window",
            "Remaining",
            "Resets (local)",
            "Weekly Limit / weekly",
            "Five Hour Limit / 5h",
            "! 12%",
            "100%",
            "99%",
            "F6 close",
        ] {
            assert!(text.contains(label), "{label}: {text}");
        }
        assert_eq!(text.matches("Gemini Models").count(), 1);
        assert_eq!(text.contains('█'), w == 91);
        assert!(
            text.lines()
                .any(|line| line.contains("Unknown") && line.contains('—') && !line.contains("0%"))
        );
        assert!(
            buf.content()
                .iter()
                .any(|c| c.symbol() == "!" && c.fg == Color::Rgb(243, 139, 168))
        );
        assert!(buf.content().iter().all(|c| c.bg == Color::Reset));
        if w == 58 {
            let mut bytes = Vec::new();
            let mut backend = CrosstermBackend::new(&mut bytes);
            backend
                .draw(
                    (0..h)
                        .flat_map(|y| (0..w).map(move |x| (x, y)))
                        .map(|(x, y)| (x, y, &buf[(x, y)])),
                )
                .unwrap();
            let mut vt = vt100::Parser::default();
            vt.process(&bytes);
            assert!(vt.screen().contents().contains("Weekly Limit / weekly"));
        }
    }
}

#[test]
fn compact_profile_switch_keeps_active_account_its_quota_and_close_hint_visible() {
    let mut app = App::new(&config(&["quota", "--default", "--profile", "work=."]));
    app.accept(0, 0, probe::parse(SAMPLE.as_bytes()), "01:02:03".into());
    app.accept(0, 1, Empty, "04:05:06".into());
    let first = render(&mut app, 36, 10).0;
    assert!(first.contains("› default") && first.contains("work") && first.contains("99%"));
    app.key(KeyCode::Right.into());
    let next = render(&mut app, 36, 10).0;
    for part in [
        "default",
        "› work",
        "04:05:06",
        "No quota groups",
        "F6 close",
        "Tab profile",
    ] {
        assert!(next.contains(part), "{part}: {next}");
    }
    assert!(!next.contains("99%") && !next.contains("01:02:03"));
    let tiny = render(&mut app, 8, 2).0;
    assert!(tiny.contains("› work") && tiny.contains("F6 close"));
}

#[test]
fn stale_state_keeps_each_profiles_last_success_and_discards_late_results() {
    let mut app = App::new(&config(&["quota", "--default", "--profile", "work=."]));
    assert!(render(&mut app, 91, 26).0.contains("Loading quota"));
    app.accept(0, 0, probe::parse(SAMPLE.as_bytes()), "01:02:03".into());
    app.accept(0, 1, Empty, "04:05:06".into());
    app.generation += 1;
    app.accept(1, 0, Loading, String::new());
    app.accept(1, 0, Error("failed"), "11:12:13".into());
    app.accept(0, 0, Empty, "11:12:13".into());
    let text = render(&mut app, 91, 26).0;
    assert!(
        text.contains("stale")
            && text.contains("01:02:03")
            && text.contains("Gemini Models")
            && !text.contains("11:12:13")
    );
    app.key(KeyCode::Tab.into());
    let text = render(&mut app, 91, 26).0;
    assert!(text.contains("Empty") && text.contains("04:05:06") && !text.contains("01:02:03"));
    app.key(KeyCode::BackTab.into());
    assert_eq!(app.selected, 0);
    assert_eq!(app.key(KeyCode::Char('r').into()), Action::Refresh);
    assert_eq!(
        app.key(KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL)),
        Action::Quit
    );
    for (status, label) in [
        (Unavailable("Authentication required"), "Unavailable"),
        (Error("bad data"), "Error"),
    ] {
        let mut app = App::new(&config(&["quota"]));
        app.accept(0, 0, status, "01:02:03".into());
        let text = render(&mut app, 58, 14).0;
        assert!(text.contains(label) && text.contains("r retry") && !text.contains("01:02:03"));
    }
}

#[test]
fn scrolling_keeps_group_context_and_clamps_after_resize() {
    let mut app = App::new(&config(&["quota"]));
    app.accept(0, 0, probe::parse(SAMPLE.as_bytes()), "12:00:00".into());
    render(&mut app, 58, 8);
    assert_eq!(app.page, 2);
    app.key(KeyCode::PageDown.into());
    let text = render(&mut app, 58, 8).0;
    assert!(
        text.contains("Gemini Models")
            && text.contains("Unknown")
            && !text.contains("Weekly Limit")
    );
    app.key(KeyCode::Char('k').into());
    assert_eq!(app.profiles[0].scroll, 1);
    render(&mut app, 91, 26);
    assert_eq!(app.profiles[0].scroll, 0);
}

#[cfg(unix)]
mod processes {
    use super::*;
    use std::{
        fs,
        os::unix::fs::PermissionsExt,
        path::Path,
        sync::atomic::{AtomicUsize, Ordering},
        time::{Duration, Instant},
    };
    use tokio_util::sync::CancellationToken;

    // Concurrent fork can briefly inherit another test's open script writer.
    static PROCESS_TEST: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    fn script(root: &Path, body: &str) -> String {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = root.join(format!("mock-agy-{}", NEXT.fetch_add(1, Ordering::Relaxed)));
        let text = format!(
            r#"#!/usr/bin/env python3
import os, signal, sys
from pathlib import Path
assert sys.argv[1:] == ['--gemini_dir', os.environ['GEMINI_HOME'], '--app_data_dir', 'antigravity-cli', 'usage', '--json']
assert sys.stdin.read() == ''
assert 'SHELL' not in os.environ and 'SSH_AUTH_SOCK' not in os.environ
{body}
"#
        );
        fs::write(&path, text).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
        path.to_str().unwrap().to_owned()
    }

    #[tokio::test]
    async fn drains_both_pipes_and_never_exposes_raw_failures() {
        let _guard = PROCESS_TEST.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let profile = AgyUsageProfile::resolve(dir.path().to_str(), None).unwrap();
        let cancel = CancellationToken::new();
        let timeout = Duration::from_secs(10);
        let bin = script(
            dir.path(),
            &format!("sys.stderr.write('x'*160000)\nprint(r'{SAMPLE}')"),
        );
        assert_eq!(
            probe::run(&bin, &profile, &cancel, timeout).await,
            Some(probe::parse(SAMPLE.as_bytes()))
        );
        for (body, expected) in [
            (
                "sys.exit('Please SIGN IN private-text')",
                Unavailable("Authentication required"),
            ),
            ("sys.exit('private-text')", Error("AGY usage failed")),
            ("print('private-text')", Error("malformed quota payload")),
            (
                "sys.stdout.write('x'*300000);sys.stdout.flush();signal.pause()",
                Error("AGY output exceeded 256 KiB"),
            ),
            (
                "sys.stderr.write('x'*300000);sys.stderr.flush();signal.pause()",
                Error("AGY output exceeded 256 KiB"),
            ),
        ] {
            let bin = script(dir.path(), body);
            assert_eq!(
                probe::run(&bin, &profile, &cancel, timeout).await,
                Some(expected)
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn timeout_and_refresh_cancel_kill_and_reap_the_live_child() {
        let _guard = PROCESS_TEST.lock().await;
        for refresh in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let profile = AgyUsageProfile::resolve(dir.path().to_str(), None).unwrap();
            let bin = script(
                dir.path(),
                "Path(__file__).with_name('ready').write_text(str(os.getpid()))\nsignal.pause()",
            );
            let cancel = CancellationToken::new();
            let token = cancel.clone();
            let job = tokio::spawn(async move {
                probe::run(&bin, &profile, &token, Duration::from_secs(30)).await
            });
            let start = Instant::now();
            let pid = loop {
                if let Ok(id) = fs::read_to_string(dir.path().join("ready"))
                    && !id.is_empty()
                {
                    break id;
                }
                assert!(
                    !job.is_finished() && start.elapsed() < Duration::from_secs(10),
                    "mock did not reach readiness"
                );
                tokio::task::yield_now().await;
            };
            if refresh {
                cancel.cancel();
            } else {
                tokio::time::advance(Duration::from_secs(31)).await;
            }
            let result = job.await.unwrap();
            assert_eq!(
                result,
                if refresh {
                    None
                } else {
                    Some(Error("AGY usage timed out"))
                }
            );
            let check = std::process::Command::new("/bin/kill")
                .args(["-0", &pid])
                .output()
                .unwrap();
            assert!(!check.status.success(), "child was not reaped");
        }
    }
}
