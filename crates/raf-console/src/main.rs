#![forbid(unsafe_code)]
//! Binary entrypoint for `raf-console`.

use std::process::ExitCode;

use raf_console::{ConsoleCliArgs, run_console_cli};

fn main() -> ExitCode {
    let args = match ConsoleCliArgs::parse_from(std::env::args().skip(1)) {
        Ok(parsed) => parsed,
        Err(err) => {
            eprintln!("raf-console error: {err}\n\n{}", ConsoleCliArgs::USAGE);
            return ExitCode::from(2);
        }
    };

    match run_console_cli(&args, |output| println!("{output}")) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("raf-console runtime error: {err}");
            ExitCode::FAILURE
        }
    }
}
