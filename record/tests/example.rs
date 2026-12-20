//! Runs the example of this crate as a program.

use std::path::{Path, PathBuf};
use std::process::Command;

/// Run the `record` example with an argument in a directory, and return what it printed.
fn run_example(argument: &str, directory: &Path) -> String {
    // Cargo builds the example into the `examples` directory of the profile directory
    // (`target/debug`), which is some levels above this test's own program.
    let test = std::env::current_exe().unwrap();
    let mut programs = test
        .ancestors()
        .map(|directory| directory.join("examples/record"));
    let program = programs.find(|program| program.is_file()).unwrap();
    let mut example = Command::new(program);
    let output = example.arg(argument).current_dir(directory).output();
    let output = output.unwrap();
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn record() {
    let directory = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("record_example");
    std::fs::create_dir_all(&directory).unwrap();
    let recorded = run_example("record", &directory);
    let lines: Vec<&str> = recorded.lines().collect();
    assert_eq!(lines.len(), 4, "{recorded}");
    for (sample, line) in (1..=3).zip(&lines) {
        let start = format!("sample {sample} at ");
        assert!(line.starts_with(&start), "{recorded}");
    }
    assert!(lines[3].starts_with("the sensor stopped at "), "{recorded}");
    // Each sample has the wall clock of the recorded run as its timestamp.
    assert_eq!(run_example("replay", &directory), recorded);
}
