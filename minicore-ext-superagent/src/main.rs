use minicore_ext_superagent::{server, store::ReadOnlyLedger, ui};
use std::{
    env,
    io::{self, IsTerminal},
    path::{Path, PathBuf},
    process::ExitCode,
};

fn plain(path: &Path, scope: Option<&str>) -> Result<(), String> {
    let ledger = ReadOnlyLedger::open(path)?;
    let board = ledger.board_snapshot(scope, None, 12)?;
    let c = board.counts;
    let label = |text: &str| {
        text.chars()
            .filter(|ch| !ch.is_control())
            .take(100)
            .collect::<String>()
    };
    println!("Task board / {}", label(scope.unwrap_or("All projects")));
    println!(
        "Done {}/{}  ·  {} tasks  ·  {} blocked",
        c.done,
        c.total - c.backlog - c.cancelled,
        c.total,
        c.blocked
    );
    for col in board.columns {
        println!("{} ({})", col.status, col.total);
        for row in col.tasks {
            println!(
                "  {}{}",
                if row.blocked_reason.is_some() {
                    "! "
                } else {
                    ""
                },
                label(&row.title)
            )
        }
    }
    Ok(())
}
fn run() -> Result<(), String> {
    const USAGE: &str =
        "usage: minicore-ext-superagent serve|chat|board --db <path> [--scope <scope>]";
    let mut args = env::args_os().skip(1);
    let command = args.next().ok_or(USAGE)?;
    let command = command.to_str().ok_or(USAGE)?;
    if matches!(command, "--version" | "-V") {
        println!("{} {}", env!("CARGO_PKG_NAME"), env!("CARGO_PKG_VERSION"));
        return Ok(());
    }
    if matches!(command, "--help" | "-h") {
        println!("{USAGE}");
        return Ok(());
    }
    let mut db = None;
    let mut scope = None;
    while let Some(key) = args.next() {
        let arg = args.next().filter(|s| !s.is_empty()).ok_or(USAGE)?;
        match key.to_str() {
            Some("--db") if db.is_none() => db = Some(PathBuf::from(arg)),
            Some("--scope") if command == "board" && scope.is_none() => {
                scope = Some(arg.into_string().map_err(|_| USAGE)?)
            }
            _ => return Err(USAGE.into()),
        }
    }
    let mut db = db.ok_or(USAGE)?;
    if let Ok(rest) = db.strip_prefix("~") {
        db = env::var_os("HOME")
            .map(PathBuf::from)
            .ok_or("HOME unavailable")?
            .join(rest)
    }
    let db = std::path::absolute(db).map_err(|e| e.to_string())?;
    match command {
        "serve" => server::serve(&db),
        "chat" => ui::run_chat_panel(&db),
        "board" if !io::stdout().is_terminal() => plain(&db, scope.as_deref()),
        "board" => ui::run_board_panel(&db, scope.as_deref()),
        _ => Err(USAGE.into()),
    }
}
fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}
