use super::{
    cli::Config,
    probe::{self, ProfileStatus},
    ui,
};
use crossterm::event::{Event, EventStream, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use futures_util::StreamExt;
use std::{io, sync::Arc, time::Duration};
use tokio::{sync::Semaphore, task::JoinSet};
use tokio_util::sync::CancellationToken;

pub struct Profile {
    pub label: String,
    pub status: ProfileStatus,
    pub previous: Option<ProfileStatus>,
    pub updated: Option<String>,
    pub scroll: usize,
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

pub struct App {
    pub profiles: Vec<Profile>,
    pub selected: usize,
    pub generation: u64,
    pub notice: Option<&'static str>,
    pub page: usize,
}

impl App {
    pub fn new(config: &Config) -> Self {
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
            generation: 0,
            notice: config.notice,
            page: 1,
        }
    }

    pub fn accept(&mut self, generation: u64, index: usize, status: ProfileStatus, now: String) {
        if generation == self.generation {
            self.profiles[index].store(status, now);
        }
    }

    pub fn key(&mut self, key: KeyEvent) -> Action {
        if key.kind == KeyEventKind::Release {
            return Action::None;
        }
        let total = self.profiles.len();
        let scroll = &mut self.profiles[self.selected].scroll;
        match key.code {
            KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                return Action::Quit;
            }
            KeyCode::Char('q') | KeyCode::F(6) => return Action::Quit,
            KeyCode::Char('r') => return Action::Refresh,
            KeyCode::BackTab | KeyCode::Left => self.selected = (self.selected + total - 1) % total,
            KeyCode::Tab | KeyCode::Right => self.selected = (self.selected + 1) % total,
            KeyCode::Up | KeyCode::Char('k') => *scroll = scroll.saturating_sub(1),
            KeyCode::Down | KeyCode::Char('j') => *scroll = scroll.saturating_add(1),
            KeyCode::PageUp => *scroll = scroll.saturating_sub(self.page),
            KeyCode::PageDown => *scroll = scroll.saturating_add(self.page),
            _ => (),
        }
        Action::None
    }
}

#[derive(Debug, PartialEq)]
pub enum Action {
    Quit,
    Refresh,
    None,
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

pub async fn run(config: Config) -> io::Result<()> {
    let mut probes = Probes {
        jobs: JoinSet::new(),
        slots: Arc::new(Semaphore::new(3)),
        cancel: CancellationToken::new(),
    };
    let result = match ratatui::try_init() {
        Ok(mut terminal) => panel(&mut terminal, &config, &mut probes).await,
        Err(error) => Err(error),
    };
    probes.cancel.cancel();
    let restored = ratatui::try_restore();
    let mut joined = Ok(());
    while let Some(reply) = probes.jobs.join_next().await {
        if let Err(error) = reply {
            joined = Err(io::Error::other(error));
        }
    }
    result.and(restored).and(joined)
}
