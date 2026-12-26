//! Terminal lifecycle guard: raw mode, alternate screen, bracketed paste,
//! SGR mouse capture, optional Kitty keyboard enhancement, and a process-wide
//! panic hook that restores the terminal cleanly.

use std::io::{self, Write};
use std::sync::Once;
use std::sync::atomic::{AtomicU8, Ordering};

use crossterm::cursor::{Hide, SetCursorStyle, Show};
use crossterm::event::{
    DisableBracketedPaste, DisableMouseCapture, EnableBracketedPaste, EnableMouseCapture,
    KeyboardEnhancementFlags, PopKeyboardEnhancementFlags, PushKeyboardEnhancementFlags,
};
use crossterm::execute;
use crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
};
use minicore_ui_kit::clipboard::osc52_copy_sequence;
use ratatui::backend::{Backend, CrosstermBackend};
use ratatui::layout::Position;
use ratatui::{Frame, Terminal};

pub type Term = Terminal<CrosstermBackend<io::Stdout>>;

#[derive(Default)]
struct ScreenModes(AtomicU8);

static SCREEN: ScreenModes = ScreenModes(AtomicU8::new(0));
static PANIC_HOOK: Once = Once::new();

impl ScreenModes {
    const ALTERNATE: u8 = 1;
    const WITH_KEYS: u8 = 2;

    fn enter(&self, out: &mut impl Write) -> io::Result<()> {
        self.0.store(Self::ALTERNATE, Ordering::Relaxed);
        execute!(
            out,
            EnterAlternateScreen,
            SetCursorStyle::SteadyBlock,
            EnableBracketedPaste,
            EnableMouseCapture,
            Hide
        )?;
        match execute!(
            out,
            PushKeyboardEnhancementFlags(
                KeyboardEnhancementFlags::DISAMBIGUATE_ESCAPE_CODES
                    | KeyboardEnhancementFlags::REPORT_EVENT_TYPES
            )
        ) {
            Ok(()) => self.0.store(Self::WITH_KEYS, Ordering::Relaxed),
            Err(err) if err.kind() == io::ErrorKind::Unsupported => {}
            Err(err) => return Err(err),
        }
        Ok(())
    }

    fn leave(&self, out: &mut impl Write) -> Option<io::Result<()>> {
        let keys = match self.0.swap(0, Ordering::Relaxed) {
            0 => return None,
            Self::WITH_KEYS => execute!(out, PopKeyboardEnhancementFlags),
            _ => Ok(()),
        };
        Some(keys.and(execute!(
            out,
            DisableMouseCapture,
            DisableBracketedPaste,
            LeaveAlternateScreen,
            SetCursorStyle::DefaultUserShape,
            Show
        )))
    }
}

fn restore_terminal() -> io::Result<()> {
    let mut out = io::stdout().lock();
    match SCREEN.leave(&mut out) {
        Some(result) => result.and(disable_raw_mode()),
        None => Ok(()),
    }
}

/// Installs an idempotent panic hook that leaves alternate screen / raw mode
/// before chaining the previous hook.
pub fn install_panic_hook() {
    PANIC_HOOK.call_once(|| {
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            let _ = restore_terminal();
            previous(info);
        }));
    });
}

/// Draws with the cursor hidden and reveals it only at the returned caret
/// position, eliminating cursor flicker across cells.
pub fn draw_frame<B: Backend>(
    terminal: &mut Terminal<B>,
    render: impl FnOnce(&mut Frame) -> Option<Position>,
) -> Result<(), B::Error> {
    terminal.hide_cursor()?;
    let mut cursor = None;
    terminal.draw(|frame| cursor = render(frame))?;
    if let Some(position) = cursor {
        terminal.set_cursor_position(position)?;
        terminal.show_cursor()?;
    }
    Ok(())
}

/// Emits an OSC 52 clipboard write directly to stdout (wrapping for tmux when
/// `$TMUX` is present).
pub fn write_osc52(text: &str) -> io::Result<()> {
    if text.is_empty() {
        return Ok(());
    }
    let sequence = osc52_copy_sequence(text);
    let mut out = io::stdout().lock();
    out.write_all(sequence.as_bytes())?;
    out.flush()
}

/// Owns the interactive terminal session and restores every mode on drop.
pub struct Guard {
    terminal: Term,
}

impl Guard {
    pub fn enter() -> io::Result<Self> {
        install_panic_hook();
        {
            let mut out = io::stdout().lock();
            enable_raw_mode()?;
            if let Err(err) = SCREEN.enter(&mut out) {
                drop(out);
                let _ = restore_terminal();
                return Err(err);
            }
        }
        let terminal = match Terminal::new(CrosstermBackend::new(io::stdout())) {
            Ok(term) => term,
            Err(err) => {
                let _ = restore_terminal();
                return Err(err);
            }
        };
        Ok(Self { terminal })
    }

    pub fn draw(&mut self, render: impl FnOnce(&mut Frame) -> Option<Position>) -> io::Result<()> {
        draw_frame(&mut self.terminal, render)
    }

    pub fn restore(&mut self) -> io::Result<()> {
        restore_terminal()
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        let _ = self.restore();
    }
}
