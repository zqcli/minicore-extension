use super::*;
use super::{input::Act, knowledge::proposal_text};
use crossterm::event::{KeyCode as K, KeyEvent, KeyModifiers as M};
use ratatui::{Terminal, backend::TestBackend};
use serde_json::json;
fn key(c: K, m: M) -> KeyEvent {
    KeyEvent::new(c, m)
}
fn app() -> App {
    App::new(Saved::default())
}
fn shot(app: &mut App, w: u16, h: u16, s: Styles) -> String {
    let mut t = Terminal::new(TestBackend::new(w, h)).unwrap();
    let mut p = Paint::default();
    t.draw(|f| p.draw(f, app, s)).unwrap();
    let b = t.backend().buffer();
    (0..h)
        .map(|y| (0..w).map(|x| b[(x, y)].symbol()).collect::<String>())
        .collect::<Vec<_>>()
        .join("\n")
}
#[test]
fn simultaneous_acceptances_have_separate_ids_and_never_erase_the_next_draft() {
    let mut a = app();
    a.paste("first 中文");
    a.send();
    a.paste("second 🎈");
    a.send();
    a.paste("third");
    let ids: Vec<_> = a.outbox.iter().map(|d| d.op.clone()).collect();
    assert_ne!(ids[0], ids[1]);
    a.complete(
        Route::Send(ids[1].clone()),
        Ok(json!({"event_id":a.outbox[1].msg,"seq":2,"state":"pending"})),
    );
    a.complete(Route::Send(ids[0].clone()), Err("timeout".into()));
    assert_eq!(a.composer.text(), "third");
    assert_eq!(a.outbox.len(), 1);
    assert_eq!(a.outbox[0].text, "first 中文");
    a.action(Act::Switch);
    a.back();
    assert_eq!(a.composer.text(), "third");
    let p = a.outbox[0].params();
    assert_eq!(p["operation_id"], ids[0]);
    assert_eq!(p["message_id"], a.outbox[0].msg);
}
#[test]
fn search_replacement_rejects_late_rows_and_blank_search_clears_prior_results() {
    let mut a = app();
    a.action(Act::Search);
    a.paste("武汉");
    a.key(key(K::Enter, M::NONE));
    let first = a.version;
    a.action(Act::Filter);
    a.paste("工厂");
    a.key(key(K::Enter, M::NONE));
    a.complete(Route::Page(first), Ok(json!({"rows":[{"id":"old"}]})));
    assert!(a.p.rows.is_empty());
    a.complete(Route::Page(a.version), Ok(json!({"rows":[{"id":"new"}]})));
    assert_eq!(a.p.selected, "new");
    a.overlay = Some(Overlay::Filter(String::new()));
    a.key(key(K::Enter, M::NONE));
    assert!(a.p.rows.is_empty());
    assert!(!a.p.loading)
}
#[test]
fn chinese_paste_is_one_draft_no_actions_from_readonly_inspect() {
    let mut a = app();
    a.paste("你好！\r\n世界");
    assert_eq!(a.composer.text(), "你好！\n世界");
    a.enter(View::Inspect("worker".into()));
    a.paste("not delivered");
    a.key(key(K::Enter, M::NONE));
    assert!(a.outbox.is_empty());
    a.back();
    a.send();
    let target = a.outbox.first().unwrap().params();
    assert!(target.get("direct").is_none() && target.get("task_id").is_none());
    assert_eq!(target["text"], "你好！\n世界");
}
#[test]
fn chat_scroll_prevents_late_result_from_moving_reader() {
    let mut a = app();
    let ev=(1..=30).map(|i|json!({"event_id":format!("u{i}"),"seq":i,"direction":"user","text":format!("第{i}条"),"kind":"user"})).collect::<Vec<_>>();
    a.complete(Route::ChatLatest, Ok(json!({"rows":ev})));
    let styles = Styles::of(Palette::dark());
    let _ = shot(&mut a, 60, 20, styles);
    a.scroll_chat(-5);
    let before = a.anchor.clone();
    a.complete(Route::ChatAfter(30),Ok(json!({"rows":[{"event_id":"out","seq":31,"direction":"reply","text":"later","reply_to":"u7"}]})));
    let s = shot(&mut a, 60, 20, styles);
    assert_eq!(a.anchor, before);
    assert_eq!(a.new_count, 1);
    assert!(s.contains("Latest (1)"));
    a.action(Act::Latest);
    assert!(a.anchor.is_none())
}
#[test]
fn compact_and_wide_views_use_real_counts_and_no_fabricated_usage() {
    for (w, h, theme) in [
        (60, 20, Palette::light()),
        (120, 35, Palette::dark()),
        (80, 24, Palette::plain()),
        (8, 2, Palette::plain()),
    ] {
        let mut a = app();
        a.status = Some(json!({"host_ready":true}));
        let out = shot(&mut a, w, h, Styles::of(theme));
        assert!(!out.contains("0 tokens"));
        if w >= 100 {
            assert!(out.contains("NEEDS YOU") && out.contains("Unavailable"))
        } else {
            assert!(!out.contains("NEEDS YOU"))
        }
    }
}
#[test]
fn host_ready_does_not_imply_observation_freshness() {
    let mut a = app();
    a.status = Some(json!({"host_ready":true,"observation_ready":false}));
    assert!(shot(&mut a, 120, 35, Styles::of(Palette::dark())).contains("Host ready · view stale"));
    a.status = Some(json!({"host_ready":true,"observation_ready":true}));
    assert!(!shot(&mut a, 120, 35, Styles::of(Palette::dark())).contains("view stale"));
}
#[test]
fn save_and_restore_unconfirmed_drafts_without_caching_chat() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("panel.json");
    let mut a = app();
    a.composer.insert("one");
    a.send();
    a.composer.insert("next");
    save(&path, &a.saved()).unwrap();
    let b = App::new(load(&path).unwrap());
    assert_eq!(a.outbox[0].op, b.outbox[0].op);
    assert_eq!(b.composer.text(), "next");
    assert!(b.events.is_empty());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(path).unwrap().permissions().mode() & 0o777,
            0o600
        )
    }
}

/// Opt-in real CLI/Unix terminal capture. Uses production ledger, knowledge and authenticated IPC,
/// not a running Host/model. Requires Python with pexpect, pyte and Pillow for the verifier.
#[cfg(unix)]
#[test]
#[ignore = "requires built panel and Unix PTY screenshot tooling"]
fn real_cli_pty() {
    use crate::{
        common::{CallContext, Role},
        knowledge::Knowledge,
        store::Store,
    };
    use std::sync::{Arc, Mutex};
    let binary = std::env::var("SUPERAGENT_TEST_BINARY").expect("set a built --bin path");
    let tmp = tempfile::tempdir().unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(tmp.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let db = tmp.path().join("workspace.sqlite");
    let mut store = Store::open(&db).unwrap();
    let knowledge = Knowledge::new(&tmp.path().join("notes"), "suggest").unwrap();
    store.ipc("chat_send",json!({"message_id":"seed","operation_id":"seed","text":"Investigate the weekly build. Do not push."})).unwrap();
    let ctx = CallContext {
        host_id: "test-host".into(),
        host_incarnation: "test-boot".into(),
        agent_id: "router".into(),
        session_id: "s".into(),
        turn_id: "t".into(),
        tool_call_id: "call".into(),
        task_message_id: None,
        role: Role::Router,
        scope: "owner".into(),
    };
    store
        .tool(&ctx, "inbox", json!({"action":"claim"}))
        .unwrap();
    store.tool(&ctx,"task",json!({"action":"create","event_id":"seed","title":"Weekly build","goal":"Locate the failing Windows build.","constraints":["Do not push."],"acceptance":["Explain the cause."]})).unwrap();
    let shared = Arc::new(Mutex::new(store));
    let backend = shared.clone();
    let _server = crate::ipc::start(
        &db,
        "unittest",
        Arc::new(move |m, p| {
            crate::tools::ipc_dispatch(&mut backend.lock().unwrap(), &knowledge, m, p)
        }),
        None,
    )
    .unwrap();
    let result = std::process::Command::new("python")
        .args([
            concat!(env!("CARGO_MANIFEST_DIR"), "/src/ui/pty_smoke.py"),
            &binary,
            db.to_str().unwrap(),
        ])
        .status()
        .unwrap();
    assert!(result.success());
    let events = shared
        .lock()
        .unwrap()
        .ipc("chat_page", json!({"limit":40}))
        .unwrap();
    assert!(
        rows(&events)
            .iter()
            .any(|r| r["text"] == "第一条消息\n保留换行")
    );
    let received = rows(&events);
    for i in 0..20 {
        let value = format!("parallel-input-{i:02}");
        assert_eq!(
            received.iter().filter(|r| r["text"] == value).count(),
            1,
            "no merged or duplicate topic for {value}"
        );
    }
}
#[test]
fn a_receipt_for_another_message_cannot_acknowledge_this_draft() {
    let mut a = app();
    a.paste("first");
    a.send();
    a.paste("second");
    a.send();
    let op = a.outbox[0].op.clone();
    a.complete(
        Route::Check(op.clone()),
        Ok(json!({"event_id":a.outbox[1].msg,"seq":2,"state":"claimed"})),
    );
    assert_eq!(a.outbox.len(), 2);
    assert!(a.unknown.contains_key(&op));
    a.complete(
        Route::Check(op.clone()),
        Ok(json!({"event_id":a.outbox[0].msg,"seq":1,"state":"pending"})),
    );
    assert_eq!(a.outbox.len(), 1);
    assert!(!a.unknown.contains_key(&op));
}

#[test]
fn a_late_source_neighborhood_does_not_replace_current_transcript() {
    let mut a = app();
    a.complete(
        Route::ChatLatest,
        Ok(json!({"rows":[{"seq":1000,"event_id":"latest"}]})),
    );
    let serial = a.version;
    a.enter(View::Work);
    a.complete(
        Route::Around(1, serial),
        Ok(json!({"rows":[{"seq":1,"event_id":"old"}]})),
    );
    assert!(a.events.contains_key(&1000) && !a.events.contains_key(&1));
}
#[test]
fn task_stop_binds_to_queued_execution_or_exact_running_turn_never_the_session() {
    let mut a = app();
    a.enter(View::Detail("task".into()));
    for (state, tid, allow) in [
        ("queued", None, true),
        ("running", Some("turn-a"), true),
        ("running", None, false),
        ("completed", Some("turn-b"), false),
        ("unknown", None, false),
    ] {
        a.p.detail = json!({"current_execution_id":"e","execution":{"id":"e","execution_status":state,"execution_turn_id":tid}});
        assert_eq!(a.options().iter().any(|v| v == "Stop execution"), allow);
        a.overlay = None;
        a.action(Act::Command("Stop execution".into()));
        if allow {
            let Some(Overlay::Confirm(_, call)) = &a.overlay else {
                panic!("stop must be confirmed");
            };
            assert_eq!(call.params["execution_id"], "e");
            assert_eq!(call.params["expected_turn_id"], json!(tid));
        } else {
            assert!(a.overlay.is_none());
        }
    }
}

#[test]
fn proposal_review_is_revision_bound_and_confirmation_does_not_silently_apply() {
    let mut a = app();
    a.enter(View::Candidates);
    a.complete(
        Route::Page(a.version),
        Ok(json!({"items":[{"source_ref":"k1","status":"review_required","scope":"owner"}]})),
    );
    a.action(Act::Command("Review proposal".into()));
    assert_eq!(a.p.view, View::Candidate("k1".into()));
    let last = a.calls.last().unwrap();
    assert_eq!(last.method, "memory_page");
    assert_eq!(last.params, json!({"view":"candidate","candidate_id":"k1"}));
    assert!(a.options().is_empty());
    a.complete(Route::Page(a.version),Ok(json!({"source_ref":"k1","status":"review_required","scope":"owner","current_section":"old observation","current_revision":12,"report_id":"r1","doc_ref":"LESSONS.md","heading_key":"build","proposal":{"target_section":"new observation","observed_section":"old observation","observed_revision":12,"reason":"verified","evidence":["r1"]}})));
    let panel = shot(&mut a, 80, 28, Styles::of(Palette::dark()));
    assert!(
        panel.contains("BEFORE (CURRENT)")
            && panel.contains("AFTER (PROPOSED)")
            && panel.contains("new observation")
            && panel.contains("r1")
    );
    a.action(Act::Command("Apply proposal".into()));
    let Some(Overlay::Confirm(_, call)) = &a.overlay else {
        panic!("missing decision confirmation")
    };
    assert_eq!(call.params["candidate_id"], "k1");
    assert_eq!(call.params["expected_revision"], 12);
    assert_eq!(call.params["observed_section"], "old observation");
    assert_eq!(call.params["decision"], "apply");
    let op = call.params["operation_id"].clone();
    assert!(op.is_string());
    a.key(key(K::Enter, M::NONE));
    assert_eq!(a.calls.last().unwrap().params["operation_id"], op);
    a.complete(Route::Action,Ok(json!({"status":"suggested","candidate_status":"review_required","before":"old observation","after":"new observation","file_changed":false})));
    assert!(matches!(a.overlay,Some(Overlay::Info(ref title,_)) if title.contains("not applied")));
    a.overlay = None;
    a.p.loading = false;
    a.p.detail["current_revision"] = json!(13);
    assert!(!a.options().iter().any(|x| x == "Apply proposal"));
    assert!(a.options().iter().any(|x| x == "Reject proposal"));
    a.action(Act::Command("Apply proposal".into()));
    assert!(a.overlay.is_none());
    a.complete(
        Route::Page(a.version),
        Ok(json!({"source_ref":"k1","status":"saved"})),
    );
    assert!(a.options().is_empty());
    a.action(Act::Command("Reject proposal".into()));
    assert!(a.overlay.is_none());
}

#[test]
fn an_unknown_attention_item_inspects_the_old_exact_execution_not_the_new_task_turn() {
    let mut a = app();
    a.enter(View::Work);
    a.complete(Route::Page(a.version),Ok(json!({"rows":[{"id":"notice","type":"unknown","task_id":"current-task","execution_id":"old-execution"}]})));
    a.action(Act::OpenRow(0));
    assert_eq!(a.p.view, View::Inspect("old-execution".into()));
    assert_eq!(
        a.calls.last().unwrap().params["execution_id"],
        "old-execution"
    );
}

#[test]
fn executors_use_observed_state_and_never_redirect_the_draft() {
    let mut a = app();
    a.paste("draft to Router");
    a.status = Some(json!({"host_ready":true}));
    let seen = json!({"rows":[
        {"id":"x-1","role":"worker","agent_id":"build","execution_id":"x-1","turn_id":"actual-turn","session_id":"session-a","task_id":"task-a","task_title":"Weekly build","source_event_id":"original","scope":"owner","state":"running","is_live":true,"native_available":true,"last_seen_at":1767210000000i64,"latest_report_id":"report-a","latest_report_summary":"Tests started","latest_report_at":1767210000000i64},
        {"id":"x-2","role":"helper","agent_id":"research","execution_id":"x-2","session_id":"session-b","state":"running","is_live":false,"native_available":false,"last_seen_at":1767210000000i64}
    ],"next_cursor":null});
    a.complete(Route::ExecutorSummary, Ok(seen.clone()));
    let wide = shot(&mut a, 120, 35, Styles::of(Palette::dark()));
    assert!(wide.contains("ACTIVE EXECUTORS") && wide.contains("Worker"));
    assert!(wide.contains("Tests started") && wide.contains("Last seen"));
    let narrow = shot(&mut a, 60, 20, Styles::of(Palette::light()));
    assert!(!narrow.contains("ACTIVE EXECUTORS"));
    a.key(key(K::Char('e'), M::CONTROL));
    assert_eq!(a.p.view, View::Executors);
    assert_eq!(a.calls.last().unwrap().method, "active_executors");
    a.complete(Route::Page(a.version), Ok(seen.clone()));
    assert_eq!(a.p.selected, "x-1");
    a.refresh();
    let pre_menu = a.version;
    a.key(key(K::Enter, M::NONE));
    a.complete(
        Route::Page(pre_menu),
        Ok(json!({"rows":[seen["rows"][1].clone()]})),
    );
    assert_eq!(
        a.p.selected, "x-1",
        "a refresh may not redirect an open action menu"
    );
    a.overlay = None;
    a.action(Act::Command("Open latest report".into()));
    assert_eq!(a.p.view, View::Note("report-a".into(), "owner".into()));
    a.back();
    a.action(Act::Command("Inspect executor".into()));
    assert_eq!(a.p.view, View::Inspect("x-1".into()));
    assert_eq!(a.calls.last().unwrap().params["execution_id"], "x-1");
    a.back();
    a.p.select(1);
    assert!(!a.options().iter().any(|v| v == "Inspect executor"));
    a.action(Act::Command("Executor details".into()));
    let Some(Overlay::Info(_, details)) = &a.overlay else {
        panic!("missing read-only detail")
    };
    assert!(details.contains("Unknown") && details.contains("Native observation unavailable"));
    a.back();
    a.back();
    assert_eq!(a.composer.text(), "draft to Router");
    assert!(a.reference.is_none());
    assert!(a.outbox.is_empty());
}

#[test]
fn memory_summary_distinguishes_counts_actual_changes_and_forgotten_metadata() {
    let mut a = app();
    a.enter(View::Memory);
    a.status = Some(json!({"host_ready":true,"router":{"maintenance":{"state":"idle"}}}));
    a.complete(Route::Page(a.version), Ok(json!({
        "items":[],
        "maintenance_summary":{
            "pending_count":2,"review_count":1,
            "last_change":{"status":"saved","doc_ref":"LESSONS.md","heading_key":"Build","source_ref":"source-a","scope":"owner","report_id":"report-proof","changed_at":1767210000000i64}
        }
    })));
    let output = shot(&mut a, 100, 25, Styles::of(Palette::light()));
    assert!(output.contains("Maintenance: idle") && output.contains("Pending 2 · Review 1"));
    assert!(output.contains("Last change: saved") && output.contains("Build"));
    a.action(Act::Command("Last memory change".into()));
    assert!(matches!(&a.overlay, Some(Overlay::Info(_, text)) if text.contains("report-proof")));
    a.overlay = None;
    a.action(Act::Command("Open changed source".into()));
    assert_eq!(a.p.view, View::Note("source-a".into(), "owner".into()));
    a.back();
    a.p.detail["maintenance_summary"]["last_change"]["status"] = json!("forgotten");
    assert!(!a.options().iter().any(|v| v == "Open changed source"));
    a.action(Act::Command("Open changed source".into()));
    assert_eq!(a.p.view, View::Memory);
    a.offline = Some("disconnected".into());
    a.p.detail = json!({});
    let output = shot(&mut a, 120, 25, Styles::of(Palette::dark()));
    assert!(output.contains("Maintenance: Unavailable") && !output.contains("Pending 0"));
}

#[test]
fn retirement_proposal_and_unknown_release_are_exact_explicit_confirmations() {
    let mut a = app();
    a.enter(View::Candidate("k".into()));
    a.complete(Route::Page(a.version),Ok(json!({"source_ref":"k","status":"review_required","scope":"owner","current_section":"old","current_revision":2,"report_id":"r","doc_ref":"LESSONS.md","heading_key":"old","proposal":{"change":"deprecate","target_section":"not a new lesson","observed_section":"old","observed_revision":2,"reason":"retired","evidence":["r"]}})));
    assert!(proposal_text(&a.p.detail).contains("AFTER (RETIREMENT)"));
    assert!(!proposal_text(&a.p.detail).contains("not a new lesson"));
    assert!(!a.options().iter().any(|v| v == "Apply proposal"));
    a.action(Act::Command("Apply proposal".into()));
    assert!(a.overlay.is_none());
    a.action(Act::Command("Retire / stop recall".into()));
    assert!(
        matches!(&a.overlay, Some(Overlay::Confirm(text, call)) if text.contains("retain historical section") && call.params["decision"] == "apply" && call.params["candidate_id"] == "k")
    );
    a.overlay = None;
    a.enter(View::Inspect("old-exec".into()));
    a.complete(
        Route::Page(a.version),
        Ok(json!({"execution_id":"other","can_retire_unknown":true,"status":"unknown"})),
    );
    assert!(a.options().is_empty());
    a.complete(
        Route::Page(a.version),
        Ok(json!({"execution_id":"old-exec","can_retire_unknown":true,"status":"unknown"})),
    );
    a.action(Act::Command("Release old unknown execution".into()));
    let Some(Overlay::Confirm(text, call)) = &a.overlay else {
        panic!("missing release confirmation")
    };
    assert!(text.contains("outcome remains unknown") && text.contains("never resumes"));
    assert_eq!(call.method, "retire_unknown_execution");
    assert_eq!(
        call.params,
        json!({"execution_id":"old-exec","confirm":true})
    );
}

#[test]
fn task_timer_controls_select_and_pin_one_row_not_the_replacement_or_whole_task() {
    let mut a = app();
    a.enter(View::Detail("task".into()));
    let mut rows = vec![
        json!({"id":"backup","epoch":3,"enabled":1,"spec":r#"{"mode":"interval","interval_seconds":300}"#,"actions":["pause_schedule","stop_schedule"]}),
        json!({"id":"brief","epoch":9,"enabled":1,"spec":r#"{"mode":"daily","local_time":"09:00","timezone":"Asia/Shanghai"}"#,"actions":["pause_schedule","stop_schedule"]}),
        json!({"id":"audit","epoch":5,"enabled":0,"spec":r#"{"mode":"weekly","weekday":5,"local_time":"17:00","timezone":"Asia/Shanghai"}"#,"actions":["resume_schedule"]}),
        json!({"id":"ended","end_requested":1,"epoch":12,"spec":r#"{"mode":"once","at":1000}"#,"actions":[]}),
    ];
    a.p.detail = json!({"revision":4,"schedules":rows,"actions":["pause_schedule","resume_schedule","stop_schedule","end_monitoring","cancel"]});
    let s = Styles::of(Palette::dark());
    let screen = shot(&mut a, 112, 32, s);
    for part in [
        "SCHEDULES (4)",
        "#backup · Every 300s · active",
        "#brief · Daily 09:00 Asia/Shanghai",
        "#audit · Weekly Fri",
        "#ended · Once",
    ] {
        assert!(screen.contains(part), "{screen}");
    }

    a.key(key(K::Char('a'), M::NONE));
    let Some(Overlay::Menu(menu, _)) = &a.overlay else {
        panic!("expected task actions")
    };
    let idx = menu
        .iter()
        .position(|v| v.title() == "Pause a schedule…")
        .unwrap();
    a.menu_click(idx);
    let Some(Overlay::Menu(menu, _)) = &a.overlay else {
        panic!("expected timer picker")
    };
    assert_eq!(menu.len(), 2); // stopped/ended rows have no pause action
    a.key(key(K::Down, M::NONE));
    rows.reverse();
    rows[2]["epoch"] = json!(10);
    a.p.detail["schedules"] = json!(rows);
    a.p.detail["revision"] = json!(8);
    a.key(key(K::Enter, M::NONE));
    assert!(shot(&mut a, 112, 32, s).contains("Schedule: brief"));
    a.key(key(K::Enter, M::NONE));
    let sent = a.calls.last().unwrap();
    assert_eq!(sent.method, "task_action");
    assert_eq!(sent.params["expected_epoch"], 9);
    assert_eq!(sent.params["expected_revision"], 4);
    assert_eq!(sent.params["schedule_id"], "brief");
    assert_eq!(sent.params["task_id"], "task");
    assert!(sent.params["operation_id"].is_string());
    for (action, want, count) in [
        ("resume_schedule", "audit", 1),
        ("stop_schedule", "brief", 2),
    ] {
        a.action(Act::Command(action.into()));
        let Some(Overlay::Menu(menu, _)) = &a.overlay else {
            panic!("expected timer picker")
        };
        assert_eq!(menu.len(), count);
        a.menu_click(0);
        let Some(Overlay::Confirm(_, c)) = &a.overlay else {
            panic!("confirmation missing")
        };
        assert_eq!(c.params["schedule_id"], want);
        assert_eq!(c.params["action"], action);
    }
    for action in ["end_monitoring", "cancel"] {
        a.action(Act::Command(action.into()));
        let Some(Overlay::Confirm(_, c)) = &a.overlay else {
            panic!("confirmation missing")
        };
        assert_eq!(c.params["task_id"], "task");
        assert!(c.params.get("schedule_id").is_none() && c.params.get("expected_epoch").is_none());
    }
}

#[test]
fn long_schedule_picker_scrolls_and_mouse_hit_matches_visible_row() {
    let mut a = app();
    a.enter(View::Detail("task".into()));
    a.p.detail = json!({"revision":3,"schedules":(0..30).map(|n|json!({"id":format!("timer{n:02}"),"spec":r#"{"mode":"interval","interval_seconds":60}"#,"epoch":1,"actions":["pause_schedule"]})).collect::<Vec<_>>()});
    a.action(Act::Command("pause_schedule".into()));
    for _ in 0..25 {
        a.key(key(K::Down, M::NONE));
    }
    let mut t = Terminal::new(TestBackend::new(60, 14)).unwrap();
    let mut paint = Paint::default();
    t.draw(|f| paint.draw(f, &mut a, Styles::of(Palette::dark())))
        .unwrap();
    let (r, idx) = paint
        .hits
        .iter()
        .find_map(|(r, hit)| match hit {
            Hit::Menu(i) if *i == 25 => Some((*r, *i)),
            _ => None,
        })
        .unwrap();
    let line = (r.x..r.right())
        .map(|x| t.backend().buffer()[(x, r.y)].symbol())
        .collect::<String>();
    assert!(line.contains("› pause #timer25"), "{line}");
    a.menu_click(idx);
    let Some(Overlay::Confirm(_, call)) = a.overlay else {
        panic!("expected exact target confirmation")
    };
    assert_eq!(call.params["schedule_id"], "timer25");
}

#[test]
fn work_tags_compose_with_existing_filters_and_appear_in_task_views() {
    let mut a = app();
    a.enter(View::Work);
    a.p.filter = Filter::Open;
    a.p.query = "project:p1 scope:owner status:todo tag:Windows tag:渲染 UI fix".into();
    let (method, params) = a.p.params().unwrap();
    assert_eq!(method, "work_page");
    assert_eq!(
        params,
        json!({
            "mode":"tasks","view":"open","limit":LIMIT,"project_id":"p1",
            "scope":"owner","status":"todo","tags":["Windows","渲染"],"search":"UI fix"
        })
    );
    a.p.filter = Filter::Scheduled;
    assert_eq!(a.p.params().unwrap().1["tags"], params["tags"]);
    a.p.filter = Filter::Attention;
    assert_eq!(a.p.params().unwrap().1["tags"], params["tags"]);
    a.p.filter = Filter::All;
    a.p.query.clear();
    assert!(a.p.params().unwrap().1.get("tags").is_none());
    let task = json!({
        "id":"task-tagged","title":"Fix UI","status":"todo","project_id":"p1",
        "tags":["windows","rendering"],"revision":1
    });
    a.complete(Route::Page(a.version), Ok(json!({"rows":[task.clone()]})));
    let frame = shot(&mut a, 72, 24, Styles::of(Palette::dark()));
    assert!(frame.contains("#windows #rendering"));
    a.enter(View::Detail("task-tagged".into()));
    a.complete(Route::Page(a.version), Ok(task));
    let detail = shot(&mut a, 72, 24, Styles::of(Palette::dark()));
    assert!(detail.contains("Tags · #windows #rendering"));
}

#[test]
fn automation_tabs_pin_trigger_edits_to_the_observed_id_and_epoch() {
    let mut a = app();
    a.action(Act::Work(Filter::Scheduled));
    assert_eq!(a.p.params().unwrap().1["mode"], "schedules");
    a.key(key(K::Tab, M::NONE));
    assert_eq!(a.p.params().unwrap().0, "triggers");
    let row = json!({"id":"opaque-123","source_id":"builds","name":"Windows failures","enabled":1,"revoked":0,"epoch":3,"task_id":null,"action":r#"{"kind":"notify","target":{"kind":"router"},"message":"Review CI"}"#});
    a.complete(
        Route::Page(a.version),
        Ok(json!({"triggers":[row.clone()]})),
    );
    let styles = Styles::of(Palette::dark());
    assert!(shot(&mut a, 120, 30, styles).contains("Trigger ID: opaque-123"));
    a.key(key(K::Enter, M::NONE));
    assert!(shot(&mut a, 70, 20, styles).contains("State: enabled"));
    a.key(key(K::Esc, M::NONE));
    a.refresh();
    let stale_version = a.version;
    a.action(Act::Actions);
    a.complete(
        Route::Page(stale_version),
        Ok(json!({"triggers":[{"id":"changed","epoch":5}]})),
    );
    assert_eq!(a.p.selected, "opaque-123");
    a.key(key(K::Down, M::NONE)); // no associated task; second item is Pause
    a.key(key(K::Enter, M::NONE));
    assert!(matches!(a.overlay, Some(Overlay::Confirm(..))));
    assert!(!a.calls.iter().any(|c| c.method == "trigger_action"));
    a.key(key(K::Enter, M::NONE));
    let c = a.calls.last().unwrap();
    assert_eq!(c.method, "trigger_action");
    assert_eq!(
        (&c.params["trigger_id"], &c.params["expected_epoch"]),
        (&json!("opaque-123"), &json!(3))
    );
    assert_eq!(c.params["action"], "pause");
    assert!(c.params["operation_id"].is_string());
    let mut revoked = row;
    revoked["revoked"] = json!(1);
    assert_eq!(super::triggers::options(&revoked), vec!["Trigger details"]);
    a.key(key(K::Tab, M::NONE));
    assert_eq!(a.p.params().unwrap().1["mode"], "schedules");
    assert!(a.p.selection().is_none());
}

#[test]
fn linked_triggers_are_a_filtered_page_and_the_task_survives_navigation() {
    let mut a = app();
    a.enter(View::Detail("task-9".into()));
    a.p.detail = json!({"trigger_count":2});
    assert!(a.options().contains(&"Linked triggers".into()));
    a.action(Act::Command("Linked triggers".into()));
    assert_eq!(a.p.params().unwrap().1["task_id"], "task-9");
    a.p.query = "source:factory task:task-9 alarms".into();
    assert_eq!(
        a.p.params().unwrap().1,
        json!({"source_id":"factory","task_id":"task-9","limit":LIMIT,"query":"alarms"})
    );
    a.back();
    assert_eq!(a.p.view, View::Detail("task-9".into()));
}
