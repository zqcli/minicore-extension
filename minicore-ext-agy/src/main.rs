mod quota;

use std::process::ExitCode;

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
    match quota::cli::parse(&args) {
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
