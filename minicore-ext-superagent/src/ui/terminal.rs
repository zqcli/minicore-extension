//! Terminal lifecycle guard: raw mode, alternate screen, bracketed paste,
//! SGR mouse capture, optional Kitty keyboard enhancement, and a process-wide
//! panic hook that restores the terminal cleanly.

use std::io::{self, Write};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex, Once};
use std::time::{Duration, Instant};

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

/// DEC private mode 2026 synchronized output begin (`CSI ? 2026 h`).
pub const SYNC_OUTPUT_BEGIN: &[u8] = b"\x1b[?2026h";
/// DEC private mode 2026 synchronized output end (`CSI ? 2026 l`).
pub const SYNC_OUTPUT_END: &[u8] = b"\x1b[?2026l";

/// Single-frame buffering writer that coalesces all terminal output from one
/// render pass (`hide_cursor` -> `draw` -> `set_cursor_position` -> `show_cursor`)
/// into a single atomic DEC 2026 synchronized output write and flush.
pub struct FrameWriter<W: Write> {
    inner: W,
    buf: Vec<u8>,
}

impl<W: Write> FrameWriter<W> {
    pub fn new(inner: W) -> Self {
        Self {
            inner,
            buf: Vec::with_capacity(8192),
        }
    }

    pub fn inner(&self) -> &W {
        &self.inner
    }

    pub fn inner_mut(&mut self) -> &mut W {
        &mut self.inner
    }

    pub fn into_inner(self) -> W {
        self.inner
    }

    pub fn buffered_len(&self) -> usize {
        self.buf.len()
    }

    pub fn clear_buffer(&mut self) {
        self.buf.clear();
    }

    /// Atomically writes `\x1b[?2026h` + buffered frame + `\x1b[?2026l` to the
    /// underlying writer with a single `write_all` and a single `flush`, then
    /// clears the internal buffer. Empty buffers are a no-op.
    pub fn commit_synchronized(&mut self) -> io::Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let mut frame =
            Vec::with_capacity(SYNC_OUTPUT_BEGIN.len() + self.buf.len() + SYNC_OUTPUT_END.len());
        frame.extend_from_slice(SYNC_OUTPUT_BEGIN);
        frame.extend_from_slice(&self.buf);
        frame.extend_from_slice(SYNC_OUTPUT_END);
        self.buf.clear();
        let res = self
            .inner
            .write_all(&frame)
            .and_then(|()| self.inner.flush());
        if let Err(err) = res {
            // Best-effort exit from DEC 2026 synchronized output mode so a
            // partial write or flush failure never leaves the terminal frozen.
            let _ = self.inner.write_all(SYNC_OUTPUT_END);
            let _ = self.inner.flush();
            return Err(err);
        }
        Ok(())
    }
}

impl<W: Write> Write for FrameWriter<W> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.buf.extend_from_slice(data);
        Ok(data.len())
    }

    /// Intentionally a no-op so intermediate `CrosstermBackend::flush` calls
    /// inside `hide_cursor` / `draw` / `set_cursor_position` / `show_cursor`
    /// never split a frame across multiple PTY writes.
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Shared handle wrapping a [`FrameWriter`] so [`CrosstermBackend`] and the
/// frame committer can drive the same single-frame buffer without relying on
/// unstable ratatui backend-writer getters.
pub struct SharedFrameWriter<W: Write>(Arc<Mutex<FrameWriter<W>>>);

impl<W: Write> SharedFrameWriter<W> {
    pub fn new(writer: Arc<Mutex<FrameWriter<W>>>) -> Self {
        Self(writer)
    }
}

impl<W: Write> Clone for SharedFrameWriter<W> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<W: Write> Write for SharedFrameWriter<W> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let mut guard = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.write(data)
    }

    fn flush(&mut self) -> io::Result<()> {
        let mut guard = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.flush()
    }
}

pub type Term = Terminal<CrosstermBackend<SharedFrameWriter<io::Stdout>>>;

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
        let mode = self.0.swap(0, Ordering::Relaxed);
        if mode == 0 {
            return None;
        }
        // Best-effort exit from DEC 2026 synchronized output mode before leaving
        // alternate screen so panics or interrupted writes never leave the host
        // terminal stuck in synchronized-update buffering.
        let _ = out.write_all(SYNC_OUTPUT_END);
        let keys = match mode {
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

/// Draws one frame into `terminal` backed by `frame_writer` and atomically
/// commits the entire frame (cursor hide + cell diff + cursor reposition +
/// cursor reveal) in a single DEC 2026 synchronized output flush.
pub fn draw_frame_synchronized<B: Backend, W: Write>(
    terminal: &mut Terminal<B>,
    frame_writer: &Arc<Mutex<FrameWriter<W>>>,
    render: impl FnOnce(&mut Frame) -> Option<Position>,
) -> io::Result<()>
where
    B::Error: Into<io::Error>,
{
    let draw_res = draw_frame(terminal, render).map_err(Into::into);
    let mut fw = frame_writer
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if draw_res.is_err() {
        fw.clear_buffer();
        return draw_res;
    }
    fw.commit_synchronized()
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

/// Transport used to complete a clipboard copy request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CopyMethod {
    Native,
    Osc52,
}

/// Copies `text` to the system clipboard.
///
/// Prefers trusted native OS clipboard utilities (`pbcopy` on macOS, `clip` on
/// Windows, `wl-copy` / `xclip` / `xsel` on Linux/Unix with an active display)
/// so copying works inside embedded PTYs (e.g. `minicore-tui` panels whose
/// `vt100` parser does not forward OSC 52). On Linux embedded panels lacking
/// both `DISPLAY`/`WAYLAND_DISPLAY` and SSH/tmux passthrough, returns an
/// honest error instead of silently emitting discarded OSC 52; in standalone
/// terminals / SSH / tmux, falls back to OSC 52 and reports [`CopyMethod::Osc52`].
pub fn copy_to_clipboard(text: &str) -> Result<CopyMethod, String> {
    if text.is_empty() {
        return Ok(CopyMethod::Native);
    }
    if try_native_clipboard(text).is_ok() {
        return Ok(CopyMethod::Native);
    }
    if is_embedded_panel_without_display() {
        return Err(
            "clipboard unavailable in embedded panel (no DISPLAY/WAYLAND_DISPLAY)".to_owned(),
        );
    }
    write_osc52(text)
        .map(|()| CopyMethod::Osc52)
        .map_err(|err| format!("clipboard unavailable (OSC 52 failed: {err})"))
}

fn is_embedded_panel_without_display() -> bool {
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        let has_display = std::env::var_os("DISPLAY").is_some_and(|v| !v.is_empty())
            || std::env::var_os("WAYLAND_DISPLAY").is_some_and(|v| !v.is_empty());
        let has_remote_or_mux = std::env::var_os("SSH_TTY").is_some_and(|v| !v.is_empty())
            || std::env::var_os("SSH_CONNECTION").is_some_and(|v| !v.is_empty())
            || std::env::var_os("TMUX").is_some_and(|v| !v.is_empty());
        let is_embedded = std::env::var_os("MINICORE_THEME").is_some_and(|v| !v.is_empty());
        !has_display && !has_remote_or_mux && is_embedded
    }
    #[cfg(not(all(unix, not(target_os = "macos"))))]
    {
        false
    }
}

fn try_native_clipboard(text: &str) -> Result<(), String> {
    #[cfg(target_os = "macos")]
    {
        run_clipboard_command("pbcopy", &[], text)
    }
    #[cfg(windows)]
    {
        run_clipboard_command("clip", &[], text)
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        let has_wayland = std::env::var_os("WAYLAND_DISPLAY").is_some_and(|v| !v.is_empty());
        let has_x11 = std::env::var_os("DISPLAY").is_some_and(|v| !v.is_empty());
        let mut errs = Vec::new();
        if has_wayland {
            match run_clipboard_command("wl-copy", &[], text) {
                Ok(()) => return Ok(()),
                Err(err) => errs.push(err),
            }
        }
        if has_x11 {
            match run_clipboard_command("xclip", &["-selection", "clipboard"], text) {
                Ok(()) => return Ok(()),
                Err(err) => errs.push(err),
            }
            match run_clipboard_command("xsel", &["--clipboard", "--input"], text) {
                Ok(()) => return Ok(()),
                Err(err) => errs.push(err),
            }
        }
        if errs.is_empty() {
            Err(String::from("no native clipboard utility available"))
        } else {
            Err(errs.join("; "))
        }
    }
}

fn run_clipboard_command(program: &str, args: &[&str], text: &str) -> Result<(), String> {
    let mut child = Command::new(program)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|err| format!("{program} spawn failed: {err}"))?;

    // Write stdin on a helper thread so the 1.5s deadline covers both large
    // writes and process exit without ever stalling the UI event loop.
    let writer_handle = child.stdin.take().map(|mut stdin| {
        let payload = text.as_bytes().to_vec();
        std::thread::spawn(move || -> io::Result<()> {
            stdin.write_all(&payload)?;
            drop(stdin);
            Ok(())
        })
    });

    let deadline = Instant::now() + Duration::from_millis(1500);
    let wait_res = loop {
        match child.try_wait() {
            Ok(Some(status)) => break Ok(status),
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    break Err(format!("{program} timed out"));
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(err) => {
                let _ = child.kill();
                let _ = child.wait();
                break Err(format!("{program} wait failed: {err}"));
            }
        }
    };

    let write_err = writer_handle.and_then(|handle| match handle.join() {
        Ok(Ok(())) => None,
        Ok(Err(err)) => Some(format!("{program} stdin write failed: {err}")),
        Err(_) => Some(format!("{program} stdin writer panicked")),
    });

    let status = wait_res?;
    if let Some(err) = write_err {
        return Err(err);
    }
    if status.success() {
        Ok(())
    } else {
        Err(format!("{program} exited with {status}"))
    }
}

/// Owns the interactive terminal session and restores every mode on drop.
pub struct Guard {
    terminal: Term,
    frame_writer: Arc<Mutex<FrameWriter<io::Stdout>>>,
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
        let frame_writer = Arc::new(Mutex::new(FrameWriter::new(io::stdout())));
        let shared = SharedFrameWriter::new(Arc::clone(&frame_writer));
        let terminal = match Terminal::new(CrosstermBackend::new(shared)) {
            Ok(term) => term,
            Err(err) => {
                let _ = restore_terminal();
                return Err(err);
            }
        };
        Ok(Self {
            terminal,
            frame_writer,
        })
    }

    pub fn draw(&mut self, render: impl FnOnce(&mut Frame) -> Option<Position>) -> io::Result<()> {
        draw_frame_synchronized(&mut self.terminal, &self.frame_writer, render)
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

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::layout::Rect;
    use ratatui::style::Style;
    use ratatui::{TerminalOptions, Viewport};

    #[derive(Default)]
    struct CountingWriter {
        bytes: Vec<u8>,
        write_calls: usize,
        flush_calls: usize,
    }

    impl Write for CountingWriter {
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            self.write_calls += 1;
            self.bytes.extend_from_slice(data);
            Ok(data.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            self.flush_calls += 1;
            Ok(())
        }
    }

    #[test]
    fn frame_writer_batches_into_single_dec2026_flush() {
        let mut fw = FrameWriter::new(CountingWriter::default());
        fw.write_all(b"part-1").unwrap();
        fw.flush().unwrap();
        fw.write_all(b"-part-2").unwrap();
        fw.flush().unwrap();
        assert_eq!(fw.inner().write_calls, 0);
        assert_eq!(fw.inner().flush_calls, 0);
        assert!(fw.inner().bytes.is_empty());

        fw.commit_synchronized().unwrap();
        assert_eq!(fw.buffered_len(), 0);
        assert_eq!(fw.inner().write_calls, 1);
        assert_eq!(fw.inner().flush_calls, 1);
        assert!(fw.inner().bytes.starts_with(SYNC_OUTPUT_BEGIN));
        assert!(fw.inner().bytes.ends_with(SYNC_OUTPUT_END));
        let inner_payload = &fw.inner().bytes
            [SYNC_OUTPUT_BEGIN.len()..fw.inner().bytes.len() - SYNC_OUTPUT_END.len()];
        assert_eq!(inner_payload, b"part-1-part-2");

        // Empty commit after clear emits nothing and performs zero flushes.
        fw.commit_synchronized().unwrap();
        assert_eq!(fw.inner().write_calls, 1);
        assert_eq!(fw.inner().flush_calls, 1);
    }

    #[test]
    fn draw_frame_synchronized_emits_single_atomic_dec2026_frame_with_cursor() {
        let fw = Arc::new(Mutex::new(FrameWriter::new(CountingWriter::default())));
        let backend = CrosstermBackend::new(SharedFrameWriter::new(Arc::clone(&fw)));
        let mut terminal = Terminal::with_options(
            backend,
            TerminalOptions {
                viewport: Viewport::Fixed(Rect::new(0, 0, 32, 6)),
            },
        )
        .unwrap();

        draw_frame_synchronized(&mut terminal, &fw, |frame| {
            frame
                .buffer_mut()
                .set_string(1, 1, "hello", Style::default());
            Some(Position::new(6, 1))
        })
        .unwrap();

        let guard = fw.lock().unwrap();
        assert_eq!(guard.inner().write_calls, 1);
        assert_eq!(guard.inner().flush_calls, 1);
        let out = &guard.inner().bytes;
        assert!(out.starts_with(SYNC_OUTPUT_BEGIN));
        assert!(out.ends_with(SYNC_OUTPUT_END));
        let text = String::from_utf8_lossy(out);
        assert!(
            text.contains("\x1b[?25l"),
            "frame must hide cursor first: {text:?}"
        );
        assert!(
            text.contains("hello"),
            "frame must include rendered content: {text:?}"
        );
        assert!(
            text.contains("\x1b[?25h"),
            "frame must reveal cursor before sync end: {text:?}"
        );
    }

    #[test]
    fn commit_synchronized_emits_best_effort_sync_end_on_partial_write_error() {
        #[derive(Default)]
        struct PartialFailWriter {
            bytes: Vec<u8>,
            calls: usize,
            flushes: usize,
        }

        impl Write for PartialFailWriter {
            fn write(&mut self, data: &[u8]) -> io::Result<usize> {
                self.calls += 1;
                match self.calls {
                    1 => {
                        // Short-write a prefix that already includes SYNC_OUTPUT_BEGIN.
                        let n = (SYNC_OUTPUT_BEGIN.len() + 2).min(data.len());
                        self.bytes.extend_from_slice(&data[..n]);
                        Ok(n)
                    }
                    2 => Err(io::Error::new(
                        io::ErrorKind::BrokenPipe,
                        "simulated partial frame write failure",
                    )),
                    _ => {
                        self.bytes.extend_from_slice(data);
                        Ok(data.len())
                    }
                }
            }

            fn flush(&mut self) -> io::Result<()> {
                self.flushes += 1;
                Ok(())
            }
        }

        let mut fw = FrameWriter::new(PartialFailWriter::default());
        fw.write_all(b"partial-frame-body").unwrap();
        let err = fw.commit_synchronized().unwrap_err();
        assert_eq!(
            err.kind(),
            io::ErrorKind::BrokenPipe,
            "original write error must be preserved"
        );
        assert_eq!(fw.buffered_len(), 0);
        assert!(fw.inner().bytes.starts_with(SYNC_OUTPUT_BEGIN));
        assert!(
            fw.inner().bytes.ends_with(SYNC_OUTPUT_END),
            "best-effort SYNC_OUTPUT_END must be emitted after partial failure: {:?}",
            String::from_utf8_lossy(&fw.inner().bytes)
        );
        assert!(fw.inner().flushes >= 1);

        // ScreenModes::leave (used by Guard::Drop & panic hook) also emits SYNC_OUTPUT_END first.
        let modes = ScreenModes(AtomicU8::new(ScreenModes::ALTERNATE));
        let mut leave_buf = Vec::new();
        modes.leave(&mut leave_buf).unwrap().unwrap();
        assert!(
            leave_buf.starts_with(SYNC_OUTPUT_END),
            "ScreenModes::leave must emit SYNC_OUTPUT_END before leaving alternate screen"
        );
    }
}
