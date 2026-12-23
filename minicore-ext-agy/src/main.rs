mod quota;

use std::process::ExitCode;

const HELP: &str = "Usage: minicore-ext-agy <COMMAND>
  serve                  Serve the MiniCore extension over stdin/stdout (JSON-RPC)
  quota [OPTIONS] [-- [FILTER]]
                         Open the interactive AGY quota panel
  -h, --help             Show help
  -V, --version          Show version";

#[tokio::main]
async fn main() -> ExitCode {
    let args = std::env::args_os()
        .skip(1)
        .map(|s| s.into_string())
        .collect::<Result<Vec<_>, _>>();
    let Ok(args) = args else {
        eprintln!("Arguments must be valid UTF-8");
        return ExitCode::FAILURE;
    };
    match args.first().map(String::as_str) {
        Some("-h" | "--help") if args.len() == 1 => println!("{HELP}"),
        Some("-V" | "--version") if args.len() == 1 => {
            println!("minicore-ext-agy {}", env!("CARGO_PKG_VERSION"));
        }
        Some("serve") if args.len() == 1 => {
            if let Err(error) = tracing_subscriber::fmt()
                .with_writer(std::io::stderr)
                .with_max_level(tracing::Level::WARN)
                .try_init()
            {
                eprintln!("Failed to initialize tracing: {error}");
                return ExitCode::FAILURE;
            }
            if let Err(error) = minicore_ext_agy::serve().await {
                eprintln!("AGY extension failed: {}", error.message());
                return ExitCode::FAILURE;
            }
        }
        Some("quota") => return run_quota(&args).await,
        _ => {
            eprintln!("Missing or invalid command arguments\n{HELP}");
            return ExitCode::FAILURE;
        }
    }
    ExitCode::SUCCESS
}

async fn run_quota(args: &[String]) -> ExitCode {
    match quota::cli::parse(args) {
        Ok(None) => println!("{}", quota::cli::HELP),
        Ok(Some(config)) => {
            if quota::app::run(config).await.is_err() {
                eprintln!("Quota panel failed; use an interactive terminal");
                return ExitCode::FAILURE;
            }
        }
        Err(message) => {
            eprintln!("{message}\n{}", quota::cli::HELP);
            return ExitCode::FAILURE;
        }
    }
    ExitCode::SUCCESS
}
