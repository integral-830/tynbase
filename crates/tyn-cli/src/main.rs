use std::process::ExitCode;

mod seed;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let done = match args.as_slice() {
        ["seed", "build", rest @ ..] => seed::build(rest),
        _ => Err((2, seed::USAGE.into())),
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
