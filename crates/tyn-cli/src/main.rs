use std::process::ExitCode;

mod cell {
    pub const USAGE: &str = "usage: tynbase cell run --seed <id> --script <file>";

    pub fn run(_args: &[&str]) -> Result<String, (u8, String)> {
        Err((4, "cell run is not implemented yet".into()))
    }
}
mod seed;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let done = match args.as_slice() {
        ["seed", "build", rest @ ..] => seed::build(rest),
        ["cell", "run", rest @ ..] => cell::run(rest),
        _ => Err((2, format!("{}\n{}", seed::USAGE, cell::USAGE))),
    };
    match done {
        Ok(line) => {
            println!("{line}");
            ExitCode::SUCCESS
        }
        Err((code, why)) => {
            eprintln!("tynbase: {why}");
            ExitCode::from(code)
        }
    }
}
