//! Placeholder until the timing harness lands. It refuses to run so nothing can mistake it for a result.
fn main() -> std::process::ExitCode {
    eprintln!("tynbase-bench: harness_missing");
    std::process::ExitCode::from(2)
}
