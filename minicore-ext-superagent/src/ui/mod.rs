//! Super-agent's private, read-only-by-default workspace. The native TUI owns F6.
mod executor;
mod input;
mod knowledge;
mod model;
mod navigation;
mod render;
mod response;
mod schedules;
mod triggers;
#[cfg(test)]
mod tests;
use crate::ipc::Client;
use anyhow::{Context, Result};
use crossterm::{
    cursor::Show,
    event::{
        self, DisableBracketedPaste, DisableMouseCapture, EnableBracketedPaste, EnableMouseCapture,
        Event, MouseButton, MouseEventKind,
    },
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use minicore_ui_kit::{
    composer,
    theme::{Palette, Styles, ThemeKind},
};
use model::*;
use ratatui::{Terminal, backend::CrosstermBackend, layout::Position};
use render::{Hit, Paint};
use serde_json::Value;
use std::{
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

struct Screen;
impl Screen {
    fn enter() -> Result<Self> {
        enable_raw_mode()?;
        let guard = Self;
        execute!(
            io::stdout(),
            EnterAlternateScreen,
            crossterm::terminal::Clear(crossterm::terminal::ClearType::All),
            crossterm::cursor::MoveTo(0, 0),
            EnableBracketedPaste,
            EnableMouseCapture
        )?;
        Ok(guard)
    }
}
impl Drop for Screen {
    fn drop(&mut self) {
        let _ = execute!(
            io::stdout(),
            DisableMouseCapture,
            DisableBracketedPaste,
            LeaveAlternateScreen,
            Show
        );
        let _ = disable_raw_mode();
    }
}
// UI-local drafts and unconfirmed operation IDs only. No business state, tool output or history.
fn draft_path(db: &Path) -> PathBuf {
    let mut name = db.as_os_str().to_owned();
    name.push(".ui-draft.json");
    name.into()
}
fn load(path: &Path) -> Result<Saved> {
    match fs::File::open(path) {
        Ok(f) => Ok(serde_json::from_reader(f)?),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Saved::default()),
        Err(e) => Err(e.into()),
    }
}
fn save(path: &Path, d: &Saved) -> Result<()> {
    if d.text.is_empty() && d.outbox.is_empty() && d.target.is_none() {
        return match fs::remove_file(path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e.into()),
        };
    }
    let mut tmp = tempfile::NamedTempFile::new_in(path.parent().context("draft location")?)?;
    serde_json::to_writer(&mut tmp, d)?;
    tmp.flush()?;
    tmp.as_file().sync_all()?;
    tmp.persist(path)?;
    Ok(())
}
enum Io {
    Request(Call, Option<Saved>),
    Save(Saved),
}
enum Reply {
    Result(Route, Result<Value, String>),
    DraftError(String),
}
fn io_worker(db: &Path, res: mpsc::Sender<Reply>) -> (mpsc::Sender<Io>, thread::JoinHandle<()>) {
    let (tx, rx) = mpsc::channel();
    let db = db.to_owned();
    let handle = thread::spawn(move || {
        let client = Client::new(&db);
        let draft = draft_path(&db);
        for m in rx {
            let msg = match m {
                Io::Request(c, checkpoint) => {
                    let result = (|| {
                        if let Some(d) = checkpoint {
                            save(&draft, &d)?
                        }
                        if let Route::Around(seq, _) = c.route {
                            let left = client.call(
                                "chat_page",
                                serde_json::json!({"before_seq":seq,"limit":LIMIT/2}),
                            )?;
                            let right = client.call(
                                "chat_page",
                                serde_json::json!({"after_seq":seq-1,"limit":LIMIT/2+1}),
                            )?;
                            let mut all = rows(&left);
                            all.extend(rows(&right));
                            Ok(serde_json::json!({"rows":all}))
                        } else {
                            client.call(c.method, c.params)
                        }
                    })();
                    Reply::Result(c.route, result.map_err(|e| format!("{e:#}")))
                }
                Io::Save(d) => {
                    if let Err(e) = save(&draft, &d) {
                        Reply::DraftError(format!("Draft backup failed: {e}"))
                    } else {
                        continue;
                    }
                }
            };
            if res.send(msg).is_err() {
                break;
            }
        }
    });
    (tx, handle)
}
fn update(app: &mut App, paint: &mut Paint, event: Event) {
    match event {
        Event::Key(e) => app.key(e),
        Event::Paste(s) => app.paste(&s),
        Event::Resize(..) => app.dirty = true,
        Event::Mouse(m) => {
            let p = Position::new(m.column, m.row);
            match m.kind {
                MouseEventKind::ScrollUp | MouseEventKind::ScrollDown => {
                    if app.overlay.is_some() {
                        return;
                    }
                    let d = if m.kind == MouseEventKind::ScrollUp {
                        -3isize
                    } else {
                        3
                    };
                    if app.p.view == View::Chat && paint.transcript.contains(p) {
                        app.scroll_chat(d)
                    } else if app.p.view != View::Chat {
                        if app.p.rows.is_empty()
                            || matches!(
                                app.p.view,
                                View::Note(..) | View::Candidate(_) | View::Inspect(_)
                            )
                        {
                            app.p.top = app.p.top.saturating_add_signed(d)
                        } else {
                            app.p.select(
                                app.p
                                    .index()
                                    .saturating_add_signed(d)
                                    .min(app.p.rows.len().saturating_sub(1)),
                            )
                        }
                    }
                    app.dirty = true
                }
                MouseEventKind::Down(MouseButton::Left) => {
                    if let Some((_, h)) = paint.hits.iter().rev().find(|(r, _)| r.contains(p)) {
                        match h.clone() {
                            Hit::A(act) => app.action(act),
                            Hit::Edit(rect) => {
                                app.chat_focus = false;
                                let pos =
                                    composer::hit_test_rect(&app.composer, rect, m.column, m.row);
                                app.composer.place_cursor(pos, false)
                            }
                            Hit::Menu(i) => app.menu_click(i),
                            Hit::Accept => app.accept_overlay(),
                            Hit::Cancel => app.overlay = None,
                        }
                        app.dirty = true
                    }
                }
                _ => {}
            }
        }
        _ => {}
    }
}

/// Enter the extension's full-screen workspace. Queries run off the terminal input thread.
pub fn run(db: &Path) -> Result<()> {
    let draft = draft_path(db);
    let saved = load(&draft).context("read local unsent draft (not overwritten)")?;
    let mut app = App::new(saved);
    let (out, rx) = mpsc::channel();
    let (read, _reader) = io_worker(db, out.clone());
    let (send, writer) = io_worker(db, out);
    let _guard = Screen::enter()?;
    let mut term = Terminal::new(CrosstermBackend::new(io::BufWriter::new(io::stdout())))?;
    // PTY panels need not answer cursor-position reports. The alternate screen was cleared directly.
    let styles = Styles::of(Palette::for_kind(ThemeKind::detect_from_env()));
    let mut paint = Paint::default();
    let mut next = Instant::now();
    let mut next_save = Instant::now();
    app.refresh();
    for op in app.unknown.keys().cloned().collect::<Vec<_>>() {
        app.retry_lookup(&op)
    }
    while !app.exit {
        let now = Instant::now();
        while let Ok(res) = rx.try_recv() {
            match res {
                Reply::Result(tag, v) => app.complete(tag, v),
                Reply::DraftError(e) => {
                    app.notices = e;
                    app.dirty = true
                }
            }
        }
        if now >= next {
            app.status();
            if app.p.view == View::Chat {
                app.refresh_chat();
                let size = term.size()?;
                if app.wide_summary && size.width >= 100 && size.height >= 15 {
                    app.summaries()
                }
            } else if (matches!(app.p.view, View::Work | View::Detail(_) | View::Executors)
                || (app.p.view == View::Memory && app.p.query.is_empty()))
                && app.overlay.is_none()
                && !app.p.loading
            {
                app.refresh()
            }
            next = now + Duration::from_secs(2)
        }
        let calls = std::mem::take(&mut app.calls);
        for call in calls {
            if matches!(call.route, Route::Send(_)) {
                send.send(Io::Request(call, Some(app.saved())))?
            } else if matches!(
                call.route,
                Route::Action | Route::Check(_) | Route::DeletePreview(_)
            ) {
                send.send(Io::Request(call, None))?
            } else {
                read.send(Io::Request(call, None))?
            }
        }
        if app.draft_dirty && now >= next_save {
            send.send(Io::Save(app.saved()))?;
            app.draft_dirty = false;
            next_save = now + Duration::from_millis(300)
        }
        if app.dirty {
            term.draw(|f| paint.draw(f, &mut app, styles))?;
            app.dirty = false
        }
        if event::poll(Duration::from_millis(35))? {
            update(&mut app, &mut paint, event::read()?);
        }
    }
    // Preserve a last keystroke even on an immediate user-initiated close; no need to await observers.
    send.send(Io::Save(app.saved()))?;
    drop(send);
    drop(read);
    drop(_guard);
    writer
        .join()
        .map_err(|_| anyhow::anyhow!("draft writer stopped"))?;
    for res in rx.try_iter() {
        if let Reply::DraftError(e) = res {
            return Err(anyhow::anyhow!(e));
        }
    }
    Ok(())
}
