#![forbid(unsafe_code)]
fn main() {
    if let Err(error) = minicore_ext_superagent::ipc::run_cli() {
        eprintln!("minicore-ext-superagent: {error}");
        std::process::exit(1);
    }
}
