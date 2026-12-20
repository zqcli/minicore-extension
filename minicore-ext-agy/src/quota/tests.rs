use super::{
    app::{Action, App, ViewMode},
    cli::{self, Config},
    probe::{self, ProfileStatus::*},
    ui::{self, Theme},
};
use crossterm::event::{
    KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseButton, MouseEvent, MouseEventKind,
};
use jiff::Timestamp;
use minicore_ext_agy::AgyUsageProfile;
use ratatui::{
    Terminal,
    backend::{Backend, CrosstermBackend, TestBackend},
    buffer::Buffer,
    style::Color,
};
use serde_json::json;
use unicode_width::UnicodeWidthStr;

const SAMPLE: &str = r#"{"status":"SUCCESS","command":{"name":"usage","data":{"description":"Shared limits","groups":[{"name":"Gemini Models","description":"Models within this group: Gemini Neon, Gemini Carbon, Gemini Helium, Gemini Hydrogen","buckets":[{"id":"gemini-weekly","name":"Weekly Limit Remaining","window":"weekly","remaining_fraction":0.9895,"reset_time":"2026-12-20T01:01:11Z"},{"id":"3p-5h","name":"Five Hour Limit Remaining","window":"5h","remaining_fraction":1},{"name":"Unknown","remaining_fraction":null},{"name":"Low","remaining_fraction":0.12}]}]}}}"#;

fn ts(text: &str) -> Timestamp {
    text.parse::<Timestamp>().unwrap()
}

fn fixed_now() -> Timestamp {
    ts("2026-12-18T04:00:00Z")
}

fn arguments(args: &[&str]) -> Result<Option<Config>, &'static str> {
    cli::parse(&args.iter().map(|s| s.to_string()).collect::<Vec<_>>())
}

fn config(args: &[&str]) -> Config {
    arguments(args).unwrap().unwrap()
}

fn render_with_theme(app: &mut App, width: u16, height: u16, theme: &Theme) -> (String, Buffer) {
    let mut term = Terminal::new(TestBackend::new(width, height)).unwrap();
    let now = fixed_now();
    term.draw(|frame| ui::draw_with_theme(frame, app, theme, now))
        .unwrap();
    let buf = term.backend().buffer().clone();
    let text = if width == 0 || height == 0 {
        String::new()
    } else {
        buf.content()
            .chunks(usize::from(width))
            .map(|row| row.iter().map(|cell| cell.symbol()).collect::<String>())
            .collect::<Vec<_>>()
            .join("\n")
    };
    (text, buf)
}

fn render(app: &mut App, width: u16, height: u16) -> (String, Buffer) {
    let theme = Theme::dark();
    render_with_theme(app, width, height, &theme)
}

fn click(col: u16, row: u16) -> MouseEvent {
    MouseEvent {
        kind: MouseEventKind::Down(MouseButton::Left),
        column: col,
        row,
        modifiers: KeyModifiers::NONE,
    }
}

fn wheel(kind: MouseEventKind) -> MouseEvent {
    MouseEvent {
        kind,
        column: 0,
        row: 0,
        modifiers: KeyModifiers::NONE,
    }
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
    assert_eq!(
        groups[0].models,
        vec![
            "Gemini Neon",
            "Gemini Carbon",
            "Gemini Helium",
            "Gemini Hydrogen",
        ]
    );
    let rows = &groups[0].buckets;
    assert_eq!(rows[0].remaining, Some(0.9895));
    assert!(!rows[0].disabled);
    assert_eq!(rows[0].description, None);
    assert_eq!(rows[0].reset.as_ref().unwrap().len(), 11);
    assert_eq!(rows[0].reset_at, Some(ts("2026-12-20T01:01:11Z")));
    assert_eq!(rows[1].remaining, Some(1.0));
    assert_eq!(rows[1].reset, None);
    assert_eq!(rows[1].reset_at, None);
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
    for bad_disabled in [json!("true"), json!(1), json!({})] {
        assert_eq!(
            payload(
                json!({"groups":[{"name":"x","buckets":[{"name":"test","disabled":bad_disabled}]}]})
            ),
            Error("malformed quota payload")
        );
    }
    for epoch in ["", "1970-01-01T00:00:00Z", "1970-01-01T00:00:01Z"] {
        let Ready(groups) = payload(
            json!({"groups":[{"name":"x\u{9b}","buckets":[{"name":"\x1bname\n","window":"\x075h","reset_time":epoch}]}]}),
        ) else {
            panic!("unexpected payload")
        };
        assert_eq!(groups[0].name, "x");
        assert!(groups[0].models.is_empty());
        let bucket = &groups[0].buckets[0];
        assert_eq!(bucket.name, "name");
        assert_eq!(bucket.window, "5h");
        assert_eq!(bucket.remaining, None);
        assert!(!bucket.disabled);
        assert_eq!(bucket.reset, None);
        assert_eq!(bucket.reset_at, None);
    }
}

#[test]
fn parses_and_renders_disabled_buckets_honestly() {
    let payload = json!({
        "status": "SUCCESS",
        "command": {
            "name": "usage",
            "data": {
                "groups": [
                    {
                        "name": "Gemini Models",
                        "buckets": [
                            {
                                "name": "Weekly Limit Remaining",
                                "window": "weekly",
                                "remaining_fraction": 0.0,
                                "disabled": false,
                                "reset_time": "2026-12-20T01:01:11Z"
                            },
                            {
                                "name": "Five Hour Limit Remaining",
                                "window": "5h",
                                "remaining_fraction": 1.0,
                                "disabled": true,
                                "description": "\x1bDisabled because weekly limit reached\n"
                            }
                        ]
                    },
                    {
                        "name": "Paused Group",
                        "buckets": [
                            {
                                "name": "Daily Cap",
                                "window": "daily",
                                "remaining_fraction": 1.0,
                                "disabled": true,
                                "description": "Temporarily unavailable"
                            }
                        ]
                    }
                ]
            }
        }
    });
    let status = probe::parse(payload.to_string().as_bytes());
    let Ready(groups) = &status else {
        panic!("expected Ready")
    };
    assert!(groups[0].buckets[1].disabled);
    assert_eq!(
        groups[0].buckets[1].description.as_deref(),
        Some("Disabled because weekly limit reached")
    );
    let mut app = App::new(&config(&["quota"]));
    app.accept(0, 0, status, "12:00:00".into());
    let text = render(&mut app, 91, 20).0;
    let five_hour_line = text
        .lines()
        .find(|line| line.contains("5-Hour"))
        .expect("5-Hour line missing");
    assert!(five_hour_line.contains("paused"), "{five_hour_line}");
    assert!(
        five_hour_line.contains("weekly limit active"),
        "{five_hour_line}"
    );
    assert!(!five_hour_line.contains("100%"), "{five_hour_line}");
    assert!(!five_hour_line.contains('█'), "{five_hour_line}");
    let daily_line = text
        .lines()
        .find(|line| line.contains("Daily Cap"))
        .expect("Daily Cap line missing");
    assert!(daily_line.contains("paused") && daily_line.contains("disabled"));
    assert!(!daily_line.contains("100%") && !daily_line.contains('█'));
    assert!(text.contains("Weekly exhausted"));
    assert!(text.contains("Paused"));
}

#[test]
fn group_model_list_degrades_silently_on_unexpected_formats() {
    for (desc, expected) in [
        (json!(null), vec![]),
        (json!(123), vec![]),
        (json!("No prefix here: A, B"), vec![]),
        (json!("Models within this group:   ,  , . "), vec![]),
        (
            json!("Models within this group:\n\x1bAlpha One, Alpha Two.\nExtra line ignored"),
            vec!["Alpha One", "Alpha Two"],
        ),
        (
            json!("Summary. Models within this group: Claude Opus, GPT OSS"),
            vec!["Claude Opus", "GPT OSS"],
        ),
    ] {
        let payload = json!({
            "status": "SUCCESS",
            "command": {
                "name": "usage",
                "data": {
                    "groups": [{"name": "G", "description": desc, "buckets": []}]
                }
            }
        });
        let Ready(groups) = probe::parse(payload.to_string().as_bytes()) else {
            panic!("expected Ready for {desc}")
        };
        assert_eq!(groups[0].models, expected, "desc={desc}");
    }
}

#[test]
fn format_reset_covers_all_countdown_and_fallback_boundaries() {
    let now = ts("2026-12-18T04:00:00Z");
    assert_eq!(
        ui::format_reset(
            Some("12-20 09:01"),
            Some(ts("2026-12-20T01:01:11Z")),
            now,
            Some(0.5),
            false
        ),
        "resets in 1d 21h (12-20 09:01)"
    );
    assert_eq!(
        ui::format_reset(
            Some("12-20 09:01"),
            Some(ts("2026-12-20T01:01:11Z")),
            now,
            Some(0.5),
            true
        ),
        "in 1d 21h"
    );
    assert_eq!(
        ui::format_reset(None, Some(ts("2026-12-20T04:00:00Z")), now, None, true),
        "in 2d"
    );
    assert_eq!(
        ui::format_reset(None, Some(ts("2026-12-18T07:15:00Z")), now, None, false),
        "resets in 3h 15m"
    );
    assert_eq!(
        ui::format_reset(None, Some(ts("2026-12-18T07:00:00Z")), now, None, true),
        "in 3h"
    );
    assert_eq!(
        ui::format_reset(None, Some(ts("2026-12-18T04:12:30Z")), now, None, true),
        "in 12m"
    );
    assert_eq!(
        ui::format_reset(None, Some(ts("2026-12-18T04:00:45Z")), now, None, true),
        "in <1m"
    );
    assert_eq!(
        ui::format_reset(None, Some(ts("2026-12-18T04:00:00Z")), now, None, true),
        "due"
    );
    assert_eq!(
        ui::format_reset(
            Some("12-18 03:59"),
            Some(ts("2026-12-18T03:59:00Z")),
            now,
            None,
            false
        ),
        "due (12-18 03:59)"
    );
    assert_eq!(
        ui::format_reset(Some("12-20 12:00"), None, now, Some(0.5), false),
        "12-20 12:00"
    );
    assert_eq!(
        ui::format_reset(None, None, now, Some(1.0), false),
        "full · no reset timer"
    );
    assert_eq!(ui::format_reset(None, None, now, Some(1.0), true), "full");
    assert_eq!(ui::format_reset(None, None, now, Some(0.5), false), "—");
}

#[test]
fn percentage_thresholds_follow_rounded_display_values() {
    for (fraction, label, color) in [
        (0.0, "! 0%", Color::Rgb(243, 139, 168)),
        (0.009, "! <1%", Color::Rgb(243, 139, 168)),
        (0.154, "! 15%", Color::Rgb(243, 139, 168)),
        (0.156, "16%", Color::Rgb(249, 226, 175)),
        (0.504, "50%", Color::Rgb(249, 226, 175)),
        (0.506, "51%", Color::Rgb(166, 227, 161)),
        (0.999, ">99%", Color::Rgb(166, 227, 161)),
        (1.0, "100%", Color::Rgb(166, 227, 161)),
    ] {
        assert_eq!(ui::percentage(Some(fraction)), (label.into(), color));
    }
    assert_eq!(
        ui::percentage(None),
        ("—".into(), Color::Rgb(166, 173, 200))
    );
}

#[test]
fn standard_and_narrow_keep_bars_group_cards_and_vt100_roundtrip() {
    let mut app = App::new(&config(&["quota"]));
    app.accept(0, 0, probe::parse(SAMPLE.as_bytes()), "12:30:00".into());
    for (w, h) in [(91, 26), (68, 16), (58, 14)] {
        let (text, buf) = render(&mut app, w, h);
        for label in [
            "default",
            "updated 12:30:00",
            "Gemini Models",
            "Neon · Carbon",
            "Critical",
            "Weekly",
            "5-Hour",
            "! 12%",
            "100%",
            "99%",
            "1d 21h",
            "esc/F6 close",
        ] {
            assert!(text.contains(label), "{w}x{h} missing {label}: {text}");
        }
        assert!(!text.contains('│'), "{w}x{h} should not use pipe table");
        assert_eq!(text.matches("Gemini Models").count(), 1);
        assert!(text.contains('█'), "{w}x{h} should keep solid bar");
        assert!(text.contains('░'), "{w}x{h} should keep track bar");
        assert!(
            text.lines()
                .any(|line| line.contains("Unknown") && line.contains('—') && !line.contains("0%"))
        );
        assert!(
            buf.content()
                .iter()
                .any(|c| c.symbol() == "!" && c.fg == Color::Rgb(243, 139, 168))
        );
        assert!(buf.content().iter().any(|c| c.bg == Color::Rgb(54, 62, 92)));
        assert!(
            buf.content()
                .iter()
                .skip(usize::from(w))
                .all(|c| c.bg == Color::Reset)
        );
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
            let screen = vt.screen().contents();
            assert!(screen.contains("Weekly") && screen.contains("1d 21h"));
        }
    }
}

#[test]
fn no_color_theme_uses_reset_colors_and_preserves_semantic_symbols() {
    assert_eq!(
        Theme::detect().plain,
        std::env::var_os("NO_COLOR").is_some()
    );
    let mut app = App::new(&config(&["quota", "--default", "--profile", "work=."]));
    let exhausted = json!({
        "status": "SUCCESS",
        "command": {"name": "usage", "data": {"groups": [{
            "name": "Gemini Models",
            "buckets": [
                {"name": "Weekly Limit Remaining", "window": "weekly", "remaining_fraction": 0.0},
                {"name": "Five Hour Limit Remaining", "window": "5h", "remaining_fraction": 1.0, "disabled": true}
            ]
        }]}}
    });
    let healthy = json!({
        "status": "SUCCESS",
        "command": {"name": "usage", "data": {"groups": [{
            "name": "Gemini Models",
            "buckets": [
                {"name": "Weekly Limit Remaining", "window": "weekly", "remaining_fraction": 0.99}
            ]
        }]}}
    });
    app.accept(
        0,
        0,
        probe::parse(exhausted.to_string().as_bytes()),
        "01:02:03".into(),
    );
    app.accept(
        0,
        1,
        probe::parse(healthy.to_string().as_bytes()),
        "04:05:06".into(),
    );
    let plain = Theme::plain();
    for mode in [ViewMode::Detail, ViewMode::Overview] {
        app.mode = mode;
        let (text, buf) = render_with_theme(&mut app, 80, 14, &plain);
        assert!(
            buf.content()
                .iter()
                .all(|c| c.fg == Color::Reset && c.bg == Color::Reset)
        );
        assert!(text.contains("esc/F6 close"));
        if mode == ViewMode::Detail {
            assert!(text.contains("› ") && text.contains("! 0%") && text.contains("paused"));
            assert!(text.contains("exhausted"));
        } else {
            assert!(text.contains("› ") && text.contains("default") && text.contains("work"));
        }
    }
}

#[test]
fn compact_profile_switch_keeps_active_account_its_quota_and_close_hint_visible() {
    let mut app = App::new(&config(&["quota", "--default", "--profile", "work=."]));
    app.accept(0, 0, probe::parse(SAMPLE.as_bytes()), "01:02:03".into());
    app.accept(0, 1, Empty, "04:05:06".into());
    let first = render(&mut app, 36, 10).0;
    assert!(first.contains("default") && first.contains("work") && first.contains("12%"));
    assert!(!first.contains('█'));
    app.key(KeyCode::Right.into());
    let next = render(&mut app, 36, 10).0;
    for part in [
        "default",
        "work",
        "04:05:06",
        "No quota groups",
        "esc/F6 close",
        "Tab/1-2 profile",
    ] {
        assert!(next.contains(part), "{part}: {next}");
    }
    assert!(!next.contains("99%") && !next.contains("01:02:03"));
    let tiny = render(&mut app, 8, 2).0;
    assert!(tiny.contains("› work") && tiny.contains("F6 close"));
}

#[test]
fn keyboard_and_mouse_navigation_cover_tabs_overview_and_scroll() {
    let mut app = App::new(&config(&[
        "quota",
        "--default",
        "--profile",
        "work=.",
        "--profile",
        "lab=.",
    ]));
    app.accept(0, 0, probe::parse(SAMPLE.as_bytes()), "01:02:03".into());
    app.accept(0, 1, Empty, "04:05:06".into());
    app.accept(0, 2, Error("boom"), "07:08:09".into());

    assert_eq!(app.key(KeyCode::Esc.into()), Action::Quit);
    assert_eq!(app.key(KeyCode::Char('q').into()), Action::Quit);
    assert_eq!(app.key(KeyCode::F(6).into()), Action::Quit);
    assert_eq!(
        app.key(KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL)),
        Action::Quit
    );
    assert_eq!(
        app.key(KeyEvent::new_with_kind(
            KeyCode::Esc,
            KeyModifiers::NONE,
            KeyEventKind::Release
        )),
        Action::None
    );

    app.key(KeyCode::Char('2').into());
    assert_eq!((app.selected, app.mode), (1, ViewMode::Detail));
    app.key(KeyCode::Char('9').into());
    assert_eq!(app.selected, 1);
    app.key(KeyCode::Char('l').into());
    assert_eq!(app.selected, 2);
    app.key(KeyCode::Char('h').into());
    assert_eq!(app.selected, 1);

    app.key(KeyCode::Char('a').into());
    assert_eq!(app.mode, ViewMode::Overview);
    let overview_text = render(&mut app, 90, 14).0;
    assert!(overview_text.contains("default") && overview_text.contains("work"));
    assert!(overview_text.contains("lab") && overview_text.contains("Error · boom"));
    assert_eq!(app.overview_hits.len(), 3);

    app.key(KeyCode::Char('j').into());
    assert_eq!(app.selected, 2);
    app.key(KeyCode::Char('j').into());
    assert_eq!(app.selected, 2);
    app.key(KeyCode::Char('k').into());
    assert_eq!(app.selected, 1);
    app.mouse(wheel(MouseEventKind::ScrollUp));
    assert_eq!(app.selected, 0);
    app.mouse(wheel(MouseEventKind::ScrollDown));
    assert_eq!(app.selected, 1);

    app.key(KeyCode::Enter.into());
    assert_eq!((app.selected, app.mode), (1, ViewMode::Detail));

    render(&mut app, 90, 14);
    let all_hit = app
        .tab_hits
        .iter()
        .find(|(_, target)| target.is_none())
        .unwrap()
        .0;
    app.mouse(click(all_hit.x, all_hit.y));
    assert_eq!(app.mode, ViewMode::Overview);

    render(&mut app, 90, 14);
    let lab_row = app
        .overview_hits
        .iter()
        .find(|(_, idx)| *idx == 2)
        .unwrap()
        .0;
    app.mouse(click(lab_row.x + 2, lab_row.y));
    assert_eq!((app.selected, app.mode), (2, ViewMode::Detail));

    render(&mut app, 90, 14);
    let default_tab = app
        .tab_hits
        .iter()
        .find(|(_, target)| *target == Some(0))
        .unwrap()
        .0;
    app.mouse(click(default_tab.x, default_tab.y));
    assert_eq!((app.selected, app.mode), (0, ViewMode::Detail));

    app.mouse(wheel(MouseEventKind::ScrollDown));
    assert_eq!(app.profiles[0].scroll, 1);
    app.mouse(wheel(MouseEventKind::ScrollUp));
    assert_eq!(app.profiles[0].scroll, 0);
}

#[test]
fn switch_tip_appears_only_when_current_exhausted_and_sibling_available() {
    let make = |frac: f64| {
        probe::parse(
            json!({
                "status": "SUCCESS",
                "command": {"name": "usage", "data": {"groups": [{
                    "name": "Gemini Models",
                    "buckets": [{"name": "Weekly Limit Remaining", "window": "weekly", "remaining_fraction": frac}]
                }]}}
            })
            .to_string()
            .as_bytes(),
        )
    };
    let mut app = App::new(&config(&["quota", "--default", "--profile", "account2=."]));
    app.accept(0, 0, make(0.0), "01:00:00".into());
    app.accept(0, 1, make(0.99), "01:00:00".into());
    let (wide, buf) = render(&mut app, 91, 14);
    assert!(
        wide.contains("Gemini Models exhausted on default · press Tab or 2 for account2 (99%)"),
        "{wide}"
    );
    assert!(buf.content().iter().any(|c| c.bg == Color::Rgb(37, 40, 58)));
    let narrow = render(&mut app, 58, 14).0;
    assert!(
        narrow.contains("Gemini exhausted · press 2 for account2 (99%)"),
        "{narrow}"
    );

    // Sibling too low (<= 15%) suppresses the tip.
    app.accept(0, 1, make(0.15), "01:01:00".into());
    assert!(!render(&mut app, 91, 14).0.contains("exhausted on"));

    // Sibling errored suppresses the tip.
    app.accept(0, 1, Error("down"), "01:02:00".into());
    assert!(!render(&mut app, 91, 14).0.contains("exhausted on"));

    // Both healthy suppresses the tip.
    app.accept(0, 0, make(0.8), "01:03:00".into());
    app.accept(0, 1, make(0.99), "01:03:00".into());
    assert!(!render(&mut app, 91, 14).0.contains("exhausted"));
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
    render(&mut app, 58, 7);
    assert_eq!(app.page, 2);
    app.key(KeyCode::PageDown.into());
    let text = render(&mut app, 58, 7).0;
    assert!(
        text.contains("Gemini Models") && text.contains("Unknown") && !text.contains("Weekly"),
        "{text}"
    );
    app.key(KeyCode::Char('k').into());
    assert_eq!(app.profiles[0].scroll, 1);
    render(&mut app, 91, 26);
    assert_eq!(app.profiles[0].scroll, 0);
}

#[test]
fn extreme_terminal_sizes_do_not_panic() {
    let mut app = App::new(&config(&["quota", "--default", "--profile", "work=."]));
    app.accept(0, 0, probe::parse(SAMPLE.as_bytes()), "12:30:00".into());
    app.accept(0, 1, Empty, "12:31:00".into());
    for mode in [ViewMode::Detail, ViewMode::Overview] {
        app.mode = mode;
        let (zero, _) = render(&mut app, 0, 0);
        assert!(zero.is_empty());
        let _ = render(&mut app, 1, 1);
        let wide = render(&mut app, 140, 40).0;
        assert!(wide.contains("default") && wide.contains("work"));
        assert!(wide.contains("esc/F6 close"));
        if mode == ViewMode::Detail {
            assert!(wide.contains("resets in 1d 21h"));
            assert!(wide.contains('█'));
        }
    }
}

#[test]
fn stale_honesty_across_narrow_plain_overview_and_empty_previous() {
    let mut app = App::new(&config(&["quota", "--default", "--profile", "work=."]));
    app.accept(0, 0, probe::parse(SAMPLE.as_bytes()), "01:02:03".into());
    app.accept(0, 1, Empty, "04:05:06".into());
    app.generation += 1;
    app.accept(
        1,
        0,
        Unavailable("Authentication required"),
        "09:00:00".into(),
    );
    app.accept(1, 1, Error("down"), "09:00:00".into());

    for theme in [Theme::dark(), Theme::plain()] {
        let (text, buf) = render_with_theme(&mut app, 36, 10, &theme);
        assert!(
            text.contains("stale") && text.contains("Unavailable"),
            "{text}"
        );
        let tab_row = text.lines().next().unwrap();
        assert!(
            !tab_row.contains("12%") && !tab_row.contains("99%"),
            "{tab_row}"
        );
        if theme.plain {
            assert!(
                buf.content()
                    .iter()
                    .all(|c| c.fg == Color::Reset && c.bg == Color::Reset)
            );
        }
    }

    app.mode = ViewMode::Overview;
    let ov = render(&mut app, 90, 14).0;
    let default_line = ov.lines().skip(2).find(|l| l.contains("default")).unwrap();
    assert!(
        default_line.contains("unavail/stale · "),
        "default={default_line}"
    );
    let work_line = ov.lines().skip(2).find(|l| l.contains("work")).unwrap();
    assert!(
        work_line.contains("err/stale · empty · down"),
        "work={work_line}"
    );

    let narrow_ov = render(&mut app, 26, 8).0;
    let default_narrow = narrow_ov
        .lines()
        .skip(2)
        .find(|l| l.contains("default"))
        .unwrap();
    assert!(default_narrow.contains("stale"), "{default_narrow}");
    assert!(
        !default_narrow.contains("12%") && !default_narrow.contains("99%"),
        "{default_narrow}"
    );

    // Refreshing over previous Empty must preserve loading/stale state.
    let mut loading_app = App::new(&config(&["quota", "--default", "--profile", "work=."]));
    loading_app.accept(0, 0, probe::parse(SAMPLE.as_bytes()), "01:00:00".into());
    loading_app.accept(0, 1, Empty, "01:00:00".into());
    loading_app.generation += 1;
    loading_app.accept(1, 0, Loading, String::new());
    loading_app.accept(1, 1, Loading, String::new());
    loading_app.mode = ViewMode::Overview;
    let loading_ov = render(&mut loading_app, 90, 14).0;
    let p0 = loading_ov
        .lines()
        .skip(2)
        .find(|l| l.contains("default"))
        .unwrap();
    let p1 = loading_ov
        .lines()
        .skip(2)
        .find(|l| l.contains("work"))
        .unwrap();
    assert!(p0.contains("loading/stale · "), "{p0}");
    assert!(p1.contains("loading/stale · empty"), "{p1}");

    // Ultra-narrow 18x10 detail keeps `stale` at the front of the banner line;
    // below 5 columns hides stale data instead of showing old percentages.
    app.mode = ViewMode::Detail;
    let narrow_detail = render(&mut app, 18, 10).0;
    let banner = narrow_detail.lines().nth(2).unwrap();
    assert!(banner.starts_with("stale · Unavail"), "{narrow_detail}");
    let tiny_stale = render(&mut app, 4, 10).0;
    assert!(
        !tiny_stale.contains('%'),
        "old percentage leaked at 4x10: {tiny_stale}"
    );
}

#[test]
fn incomplete_groups_are_never_marked_available_or_recommended() {
    let make = |buckets: serde_json::Value| {
        probe::parse(
            json!({
                "status": "SUCCESS",
                "command": {"name": "usage", "data": {"groups": [{
                    "name": "Gemini Models",
                    "buckets": buckets
                }]}}
            })
            .to_string()
            .as_bytes(),
        )
    };
    let exhausted = make(json!([
        {"name": "Weekly Limit Remaining", "window": "weekly", "remaining_fraction": 0.0}
    ]));
    let partial = make(json!([
        {"name": "Weekly Limit Remaining", "window": "weekly", "remaining_fraction": 1.0},
        {"name": "Five Hour Limit Remaining", "window": "5h", "remaining_fraction": null}
    ]));
    let unknown = make(json!([
        {"name": "Weekly Limit Remaining", "window": "weekly", "remaining_fraction": null}
    ]));
    let exhausted_partial = make(json!([
        {"name": "Weekly Limit Remaining", "window": "weekly", "remaining_fraction": 0.0},
        {"name": "Five Hour Limit Remaining", "window": "5h", "remaining_fraction": null}
    ]));
    let healthy = make(json!([
        {"name": "Weekly Limit Remaining", "window": "weekly", "remaining_fraction": 0.99}
    ]));

    let mut app = App::new(&config(&["quota", "--default", "--profile", "partial=."]));
    app.accept(0, 0, exhausted, "01:00:00".into());
    app.accept(0, 1, partial, "01:00:00".into());
    // Sibling with unknown active bucket must not be recommended.
    let detail_cur = render(&mut app, 91, 14).0;
    assert!(!detail_cur.contains("press Tab"), "{detail_cur}");
    assert!(!detail_cur.contains("for partial"), "{detail_cur}");

    app.selected = 1;
    let partial_detail = render(&mut app, 91, 14).0;
    assert!(partial_detail.contains("Partial"), "{partial_detail}");
    assert!(!partial_detail.contains("Available"), "{partial_detail}");
    let tab_row = partial_detail.lines().next().unwrap();
    assert!(!tab_row.contains("partial 100%"), "{tab_row}");

    app.mode = ViewMode::Overview;
    let ov = render(&mut app, 90, 14).0;
    let p_line = ov.lines().skip(2).find(|l| l.contains("partial")).unwrap();
    assert!(p_line.contains("Gemini partial"), "{p_line}");
    assert!(!p_line.contains("100%"), "{p_line}");

    app.mode = ViewMode::Detail;
    app.accept(0, 1, unknown, "01:01:00".into());
    assert!(render(&mut app, 91, 14).0.contains("Unknown"));
    app.accept(0, 1, exhausted_partial, "01:02:00".into());
    assert!(render(&mut app, 91, 14).0.contains("Weekly exhausted"));

    // Stale current or stale candidate must never trigger switch tip.
    app.selected = 0;
    app.accept(0, 1, healthy, "01:03:00".into());
    app.generation += 1;
    app.accept(1, 0, Error("stale-cur"), "01:04:00".into());
    assert!(!render(&mut app, 91, 14).0.contains("exhausted on"));

    let mut app2 = App::new(&config(&["quota", "--default", "--profile", "cand=."]));
    app2.accept(
        0,
        0,
        make(json!([
            {"name": "Weekly Limit Remaining", "window": "weekly", "remaining_fraction": 0.0}
        ])),
        "01:00:00".into(),
    );
    app2.accept(
        0,
        1,
        make(json!([
            {"name": "Weekly Limit Remaining", "window": "weekly", "remaining_fraction": 0.99}
        ])),
        "01:00:00".into(),
    );
    app2.generation += 1;
    app2.accept(1, 1, Loading, String::new());
    assert!(!render(&mut app2, 91, 14).0.contains("exhausted on"));
}

#[test]
fn switch_tip_shortcut_matches_exact_profile_position() {
    let make = |frac: f64| {
        probe::parse(
            json!({
                "status": "SUCCESS",
                "command": {"name": "usage", "data": {"groups": [{
                    "name": "Gemini Models",
                    "buckets": [{"name": "Weekly Limit Remaining", "window": "weekly", "remaining_fraction": frac}]
                }]}}
            })
            .to_string()
            .as_bytes(),
        )
    };
    // 3 accounts: A exhausted, B low (15%), C healthy (99%) -> must suggest 3, never Tab.
    let mut app3 = App::new(&config(&[
        "quota",
        "--default",
        "--profile",
        "b=.",
        "--profile",
        "c=.",
    ]));
    app3.accept(0, 0, make(0.0), "01:00:00".into());
    app3.accept(0, 1, make(0.15), "01:00:00".into());
    app3.accept(0, 2, make(0.99), "01:00:00".into());
    let text3 = render(&mut app3, 91, 14).0;
    assert!(text3.contains("press 3 for c (99%)"), "{text3}");
    assert!(!text3.contains("press Tab"), "{text3}");

    // 11 accounts: non-adjacent index 10 (> 9) -> must suggest `a`, never Tab or a digit.
    let mut args = vec!["quota".to_owned(), "--default".to_owned()];
    for i in 1..=10 {
        args.push("--profile".to_owned());
        args.push(format!("p{i}=."));
    }
    let cfg = cli::parse(&args).unwrap().unwrap();
    let mut app11 = App::new(&cfg);
    app11.accept(0, 0, make(0.0), "01:00:00".into());
    for i in 1..10 {
        app11.accept(0, i, make(0.10), "01:00:00".into());
    }
    app11.accept(0, 10, make(0.99), "01:00:00".into());
    let wide = render(&mut app11, 100, 14).0;
    assert!(wide.contains("press a, select p10 (99%)"), "{wide}");
    assert!(!wide.contains("press Tab"), "{wide}");
    let narrow = render(&mut app11, 58, 14).0;
    assert!(narrow.contains("a: select p10 (99%)"), "{narrow}");

    // Adjacent index 9 (>= 9): next via Tab without misleading digit.
    app11.selected = 8;
    app11.accept(0, 8, make(0.0), "01:00:00".into());
    app11.accept(0, 9, make(0.99), "01:00:00".into());
    app11.accept(0, 10, make(0.10), "01:00:00".into());
    let next_over_9 = render(&mut app11, 100, 14).0;
    assert!(
        next_over_9.contains("press Tab for p9 (99%)"),
        "{next_over_9}"
    );
    assert!(!next_over_9.contains("Tab or"), "{next_over_9}");
}

#[test]
fn grapheme_truncation_preserves_zwj_combining_and_emoji_width() {
    let heart = ui::truncate("❤️X", 2);
    assert!(heart.width() <= 2, "{heart:?} width={}", heart.width());
    assert!(
        !heart.contains('\u{2764}') || heart.contains('\u{fe0f}'),
        "torn variation selector: {heart:?}"
    );
    assert_eq!(ui::cell("❤️X", 2).width(), 2);

    let family = ui::truncate("👨‍👩‍👧‍👦X", 2);
    assert_eq!(family, "…");
    assert!(family.width() <= 2);

    assert_eq!(ui::truncate("A👨‍👩‍👧‍👦B", 3), "A…");
    assert_eq!(ui::truncate("e\u{0301}X", 2), "e\u{0301}X");
    assert_eq!(ui::truncate("e\u{0301}YZ", 2), "e\u{0301}…");

    for sample in ["❤️X", "👨‍👩‍👧‍👦X", "A👨‍👩‍👧‍👦B", "e\u{0301}YZ", "你好世界"]
    {
        for w in 0..=6 {
            let out = ui::truncate(sample, w);
            assert!(
                out.width() <= w,
                "sample={sample:?} w={w} out={out:?} got={}",
                out.width()
            );
        }
    }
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
