use std::process::{Command, ExitCode};

fn print_help() {
    println!(
        "\
Mini LSM development tasks

Usage:
  cargo x <COMMAND>

Commands:
  check, scheck  Format, check, test, and run Clippy
  ci             Check formatting, compile, test, and run Clippy
  fmt            Format the workspace
  test           Run all workspace tests
  clippy         Run Clippy for all targets
  show           Show the workspace directory
  help           Show this help"
    );
}

fn run(args: &[&str]) -> Result<(), String> {
    println!("$ cargo {}", args.join(" "));
    let status = Command::new("cargo")
        .args(args)
        .status()
        .map_err(|error| format!("failed to run cargo: {error}"))?;
    if status.success() {
        Ok(())
    } else {
        Err(format!("cargo {} failed with {status}", args.join(" ")))
    }
}

fn run_check(format_only: bool) -> Result<(), String> {
    if format_only {
        run(&["fmt", "--all", "--", "--check"])?;
    } else {
        run(&["fmt", "--all"])?;
    }
    run(&["check", "--workspace", "--all-targets"])?;
    run(&["test", "--workspace", "--all-targets"])?;
    run(&["clippy", "--workspace", "--all-targets"])
}

fn main() -> ExitCode {
    let command = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "help".to_string());

    let result = match command.as_str() {
        "check" | "scheck" => run_check(false),
        "ci" => run_check(true),
        "fmt" => run(&["fmt", "--all"]),
        "test" => run(&["test", "--workspace", "--all-targets"]),
        "clippy" => run(&["clippy", "--workspace", "--all-targets"]),
        "show" => std::env::current_dir()
            .map(|path| println!("workspace={}", path.display()))
            .map_err(|error| format!("failed to read current directory: {error}")),
        "help" | "-h" | "--help" => {
            print_help();
            Ok(())
        }
        other => {
            print_help();
            Err(format!("unknown command: {other}"))
        }
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::FAILURE
        }
    }
}
