use super::{
    cli::Config,
    probe::{self, ProfileStatus},
    ui,
};
use crossterm::{
    event::{
        DisableMouseCapture, EnableMouseCapture, Event, EventStream, KeyCode, KeyEvent,
        KeyEventKind, KeyModifiers, MouseButton, MouseEvent, MouseEventKind,
    },
    execute,
};
use futures_util::StreamExt;
use ratatui::layout::{Position, Rect};
use std::{io, sync::Arc, time::Duration};
use tokio::{sync::Semaphore, task::JoinSet};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ViewMode {
    Detail,
    Overview,
}

pub(super) struct Profile {
    pub(super) label: String,
    pub(super) status: ProfileStatus,
    pub(super) previous: Option<ProfileStatus>,
    pub(super) updated: Option<String>,
    pub(super) scroll: usize,
}

impl Profile {
    fn store(&mut self, status: ProfileStatus, now: String) {
        if matches!(status, ProfileStatus::Ready(_) | ProfileStatus::Empty) {
            self.updated = Some(now);
            self.previous = None;
        } else if matches!(self.status, ProfileStatus::Ready(_) | ProfileStatus::Empty) {
            self.previous = Some(std::mem::replace(&mut self.status, status));
            return;
        }
        self.status = status;
    }
}

pub(super) struct App {
    pub(super) profiles: Vec<Profile>,
    pub(super) selected: usize,
    pub(super) mode: ViewMode,
    pub(super) generation: u64,
    pub(super) notice: Option<&'static str>,
    pub(super) page: usize,
    pub(super) tab_hits: Vec<(Rect, Option<usize>)>,
    pub(super) overview_hits: Vec<(Rect, usize)>,
}

impl App {
    pub(super) fn new(config: &Config) -> Self {
        Self {
            profiles: config
                .profiles
                .iter()
                .map(|(label, _)| Profile {
                    label: label.clone(),
                    status: ProfileStatus::Loading,
                    previous: None,
                    updated: None,
                    scroll: 0,
                })
                .collect(),
            selected: 0,
            mode: ViewMode::Detail,
            generation: 0,
            notice: config.notice,
            page: 1,
            tab_hits: Vec::new(),
            overview_hits: Vec::new(),
        }
    }

    pub(super) fn accept(
        &mut self,
        generation: u64,
        index: usize,
        status: ProfileStatus,
        now: String,
    ) {
        if generation == self.generation {
            self.profiles[index].store(status, now);
        }
    }

    fn move_up(&mut self, step: usize) {
        match self.mode {
            ViewMode::Detail => {
                let scroll = &mut self.profiles[self.selected].scroll;
                *scroll = scroll.saturating_sub(step);
            }
            ViewMode::Overview => {
                self.selected = self.selected.saturating_sub(step);
            }
        }
    }

    fn move_down(&mut self, step: usize) {
        match self.mode {
            ViewMode::Detail => {
                let scroll = &mut self.profiles[self.selected].scroll;
                *scroll = scroll.saturating_add(step);
            }
            ViewMode::Overview => {
                let max = self.profiles.len().saturating_sub(1);
                self.selected = self.selected.saturating_add(step).min(max);
            }
        }
    }

    pub(super) fn key(&mut self, key: KeyEvent) -> Action {
        if key.kind == KeyEventKind::Release {
            return Action::None;
        }
        let total = self.profiles.len();
        match key.code {
            KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                return Action::Quit;
            }
            KeyCode::Esc | KeyCode::Char('q') | KeyCode::F(6) => return Action::Quit,
            KeyCode::Char('r') => return Action::Refresh,
            KeyCode::Char('a') if total > 1 => {
                self.mode = match self.mode {
                    ViewMode::Detail => ViewMode::Overview,
                    ViewMode::Overview => ViewMode::Detail,
                };
            }
            KeyCode::Char(c @ '1'..='9') => {
                let index = usize::from(c as u8 - b'1');
                if index < total {
                    self.selected = index;
                    self.mode = ViewMode::Detail;
                }
            }
            KeyCode::BackTab | KeyCode::Left | KeyCode::Char('h') => {
                self.selected = (self.selected + total - 1) % total;
                self.mode = ViewMode::Detail;
            }
            KeyCode::Tab | KeyCode::Right | KeyCode::Char('l') => {
                self.selected = (self.selected + 1) % total;
                self.mode = ViewMode::Detail;
            }
            KeyCode::Enter if self.mode == ViewMode::Overview => {
                self.mode = ViewMode::Detail;
            }
            KeyCode::Up | KeyCode::Char('k') => self.move_up(1),
            KeyCode::Down | KeyCode::Char('j') => self.move_down(1),
            KeyCode::PageUp => self.move_up(self.page),
            KeyCode::PageDown => self.move_down(self.page),
            _ => (),
        }
        Action::None
    }

    pub(super) fn mouse(&mut self, mouse: MouseEvent) -> Action {
        let pos = Position::new(mouse.column, mouse.row);
        match mouse.kind {
            MouseEventKind::Down(MouseButton::Left) => {
                if let Some((_, target)) = self.tab_hits.iter().find(|(rect, _)| rect.contains(pos))
                {
                    match *target {
                        Some(index) if index < self.profiles.len() => {
                            self.selected = index;
                            self.mode = ViewMode::Detail;
                        }
                        None if self.profiles.len() > 1 => {
                            self.mode = ViewMode::Overview;
                        }
                        _ => (),
                    }
                } else if self.mode == ViewMode::Overview
                    && let Some((_, index)) = self
                        .overview_hits
                        .iter()
                        .find(|(rect, _)| rect.contains(pos))
                    && *index < self.profiles.len()
                {
                    self.selected = *index;
                    self.mode = ViewMode::Detail;
                }
            }
            MouseEventKind::ScrollUp => self.move_up(1),
            MouseEventKind::ScrollDown => self.move_down(1),
            _ => (),
        }
        Action::None
    }
}

#[derive(Debug, PartialEq)]
pub(super) enum Action {
    Quit,
    Refresh,
    None,
}

struct MouseGuard(bool);

impl MouseGuard {
    fn enable() -> io::Result<Self> {
        let guard = Self(true);
        execute!(io::stdout(), EnableMouseCapture)?;
        Ok(guard)
    }

    fn disable(&mut self) -> io::Result<()> {
        if !self.0 {
            return Ok(());
        }
        execute!(io::stdout(), DisableMouseCapture)?;
        self.0 = false;
        Ok(())
    }
}

impl Drop for MouseGuard {
    fn drop(&mut self) {
        if self.0 {
            self.0 = false;
            let _ = execute!(io::stdout(), DisableMouseCapture);
        }
    }
}

type Reply = (u64, usize, Option<ProfileStatus>);
struct Probes {
    jobs: JoinSet<Reply>,
    slots: Arc<Semaphore>,
    cancel: CancellationToken,
}

impl Probes {
    fn refresh(&mut self, config: &Config, app: &mut App) {
        self.cancel.cancel();
        self.cancel = CancellationToken::new();
        app.generation += 1;
        let generation = app.generation;
        for (index, (_, profile)) in config.profiles.iter().enumerate() {
            app.profiles[index].store(ProfileStatus::Loading, String::new());
            let (slots, cancel, profile, bin) = (
                self.slots.clone(),
                self.cancel.clone(),
                profile.clone(),
                config.bin.clone(),
            );
            self.jobs.spawn(async move {
                let _permit = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return (generation,index,None),
                    permit = slots.acquire() => permit.expect("probe semaphore stays open"),
                };
                let result = probe::run(&bin, &profile, &cancel, Duration::from_secs(30)).await;
                (generation, index, result)
            });
        }
    }
}

async fn panel(
    terminal: &mut ratatui::DefaultTerminal,
    config: &Config,
    probes: &mut Probes,
) -> io::Result<()> {
    #[cfg(unix)]
    use tokio::signal::unix::{SignalKind, signal};
    #[cfg(unix)]
    let (mut term, mut hup) = (
        signal(SignalKind::terminate())?,
        signal(SignalKind::hangup())?,
    );
    let shutdown = async {
        #[cfg(unix)]
        tokio::select! {
            _ = term.recv() => (),
            _ = hup.recv() => (),
            _ = tokio::signal::ctrl_c() => (),
        }
        #[cfg(not(unix))]
        let _ = tokio::signal::ctrl_c().await;
    };
    tokio::pin!(shutdown);
    let mut events = EventStream::new();
    let mut app = App::new(config);
    probes.refresh(config, &mut app);
    loop {
        terminal.draw(|frame| ui::draw(frame, &mut app))?;
        tokio::select! {
            _ = &mut shutdown => return Ok(()),
            event = events.next() => match event.transpose()? {
                Some(Event::Key(key)) => match app.key(key) {
                    Action::Quit => return Ok(()),
                    Action::Refresh => probes.refresh(config, &mut app),
                    Action::None => (),
                },
                Some(Event::Mouse(mouse)) => {
                    let _ = app.mouse(mouse);
                }
                Some(Event::Resize(..)) => terminal.autoresize()?,
                Some(_) => (),
                None => return Ok(()),
            },
            Some(reply) = probes.jobs.join_next() => {
                let (generation,index,status) = reply.map_err(io::Error::other)?;
                if let Some(status) = status {
                    app.accept(generation,index,status,jiff::Zoned::now().strftime("%H:%M:%S").to_string());
                }
            }
        }
    }
}

pub(crate) async fn run(config: Config) -> io::Result<()> {
    let mut probes = Probes {
        jobs: JoinSet::new(),
        slots: Arc::new(Semaphore::new(3)),
        cancel: CancellationToken::new(),
    };
    let (result, mouse_restored) = match ratatui::try_init() {
        Ok(mut terminal) => match MouseGuard::enable() {
            Ok(mut mouse) => {
                let panel_result = panel(&mut terminal, &config, &mut probes).await;
                let mouse_result = mouse.disable();
                (panel_result, mouse_result)
            }
            Err(error) => (Err(error), Ok(())),
        },
        Err(error) => (Err(error), Ok(())),
    };
    probes.cancel.cancel();
    let restored = ratatui::try_restore();
    let mut joined = Ok(());
    while let Some(reply) = probes.jobs.join_next().await {
        if let Err(error) = reply {
            joined = Err(io::Error::other(error));
        }
    }
    result.and(mouse_restored).and(restored).and(joined)
}
