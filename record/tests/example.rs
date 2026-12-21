//! Runs the examples of this crate as programs.

use std::path::PathBuf;
use std::process::Command;

/// Run an example with an argument, in a directory of its own for its recording, and return
/// what it printed.
fn run_example(name: &str, argument: &str) -> String {
    let directory = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("{name}_example"));
    std::fs::create_dir_all(&directory).unwrap();
    // Cargo builds the example into the `examples` directory of the profile directory
    // (`target/debug`), which is some levels above this test's own program.
    let test = std::env::current_exe().unwrap();
    let mut programs = test
        .ancestors()
        .map(|directory| directory.join("examples").join(name));
    let program = programs.find(|program| program.is_file()).unwrap();
    let mut example = Command::new(program);
    let output = example.arg(argument).current_dir(directory).output();
    let output = output.unwrap();
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn record() {
    let recorded = run_example("record", "record");
    let lines: Vec<&str> = recorded.lines().collect();
    assert_eq!(lines.len(), 4, "{recorded}");
    for (sample, line) in (1..=3).zip(&lines) {
        let start = format!("sample {sample} at ");
        assert!(line.starts_with(&start), "{recorded}");
    }
    assert!(lines[3].starts_with("the sensor stopped at "), "{recorded}");
    // Each sample has the wall clock of the recorded run as its timestamp.
    assert_eq!(run_example("record", "replay"), recorded);
}

#[test]
fn record_spawn() {
    let recorded = run_example("record_spawn", "record");
    let goal_line = recorded
        .strip_prefix("asking the server\n")
        .expect(&recorded);
    assert!(goal_line.starts_with("goal "), "{recorded}");
    // The replay asks no server, and prints the goal and the timestamp of the recorded run.
    assert_eq!(run_example("record_spawn", "replay"), goal_line);
}
