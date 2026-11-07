use std::process::ExitCode;

mod cell;
mod cell_session;
mod seed;
mod sign;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let done = match args.as_slice() {
        ["seed", "build", rest @ ..] => seed::build(rest),
        ["seed", "verify", rest @ ..] => seed::verify(rest),
        ["seed", "public-key"] => seed::public_key(),
        ["cell", "run", rest @ ..] => cell::run(rest),
        ["cell", "capture", rest @ ..] => cell::capture(rest),
        ["cell", "session", rest @ ..] => cell_session::session(rest),
        #[cfg(feature = "acceptance-drills")]
        ["cell", "drill", rest @ ..] => cell::drill(rest),
        _ => Err((
            2,
            format!(
                "{}\n{}\nusage: tynbase seed public-key\n{}\n{}\n{}",
                seed::USAGE,
                sign::VERIFY_USAGE,
                cell::USAGE,
                cell::CAPTURE_USAGE,
                cell_session::USAGE
            ),
        )),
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
