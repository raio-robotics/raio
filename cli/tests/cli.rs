//! The `raio` command against the `pipeline` example, with a registry of each test's own.

use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Child, Command, Output};
use std::time::{Duration, Instant};

/// An example of this package, which cargo builds beside the `raio` binary.
fn example(name: &str) -> PathBuf {
    let raio = std::path::Path::new(env!("CARGO_BIN_EXE_raio"));
    raio.parent().unwrap().join("examples").join(name)
}

/// A registry directory for one test.
fn runtime_dir(test: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("raio-cli-{test}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn raio(dir: &PathBuf, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_raio"))
        .args(args)
        .env("RAIO_RUNTIME_DIR", dir)
        .output()
        .unwrap()
}

fn stdout(output: &Output) -> String {
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout.clone()).unwrap()
}

/// Stop and reap the fixture even if registration or an assertion fails.
struct Pipeline(Child);

impl Drop for Pipeline {
    fn drop(&mut self) {
        if matches!(self.0.try_wait(), Ok(Some(_))) {
            return;
        }
        let pid = libc::pid_t::try_from(self.0.id()).unwrap();
        // SAFETY: This unreaped child is the launcher for the test's process group.
        unsafe { libc::kill(pid, libc::SIGINT) };
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            if matches!(self.0.try_wait(), Ok(Some(_))) {
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        // SAFETY: The fixture was started in its own process group.
        unsafe { libc::kill(-pid, libc::SIGKILL) };
        let _ = self.0.wait();
    }
}

/// Start the pipeline and wait until the registry lists it.
fn start_pipeline(dir: &PathBuf) -> Pipeline {
    let child = Command::new(example("pipeline"))
        .env("RAIO_RUNTIME_DIR", dir)
        .env("RAIO_DESCRIBE", "")
        .process_group(0)
        .spawn()
        .unwrap();
    let pipeline = Pipeline(child);
    let deadline = Instant::now() + Duration::from_secs(10);
    while !stdout(&raio(dir, &["ps"])).contains(&pipeline.0.id().to_string()) {
        assert!(Instant::now() < deadline, "the pipeline never registered");
        std::thread::sleep(Duration::from_millis(20));
    }
    pipeline
}

#[test]
fn graph_describes_a_program_without_running_it() {
    let dir = runtime_dir("graph");
    let program = example("pipeline");
    let text = stdout(&raio(&dir, &["graph", program.to_str().unwrap()]));
    assert!(
        text.contains("Camera (node 1)\n  output   frame\n  task     capture\n"),
        "{text}"
    );
    assert!(text.contains("  reaction detect <- frame\n"), "{text}");
    assert!(
        text.contains("  Camera.frame -> Detector.frame after 5ms\n"),
        "{text}"
    );
    // Nothing was launched, so nothing registered.
    assert_eq!(stdout(&raio(&dir, &["ps"])).lines().count(), 1);
    let json = stdout(&raio(&dir, &["graph", program.to_str().unwrap(), "--json"]));
    let description: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(description["schema"], 1);
    assert_eq!(description["connections"][0]["to"]["node"], 2);
}

#[test]
fn graph_draws_a_diagram() {
    let dir = runtime_dir("svg");
    std::fs::create_dir_all(&dir).unwrap();
    let svg = dir.join("pipeline.svg");
    let program = example("pipeline");
    let args = [
        "graph",
        program.to_str().unwrap(),
        "-o",
        svg.to_str().unwrap(),
    ];
    assert_eq!(stdout(&raio(&dir, &args)), "");
    let drawn = std::fs::read_to_string(&svg).unwrap();
    assert!(drawn.starts_with("<svg") && drawn.contains("Detector"));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn ps_lists_a_running_app_and_stop_ends_it() {
    let dir = runtime_dir("stop");
    let mut pipeline = start_pipeline(&dir);
    let pid = pipeline.0.id().to_string();
    let listed = stdout(&raio(&dir, &["ps", "--json"]));
    let apps: serde_json::Value = serde_json::from_str(&listed).unwrap();
    assert_eq!(apps[0]["pid"].to_string(), pid);
    assert_eq!(apps[0]["nodes"].as_array().unwrap().len(), 2);
    let graph = stdout(&raio(&dir, &["graph", &pid]));
    assert!(graph.contains("Detector (node 2)"), "{graph}");
    stdout(&raio(&dir, &["stop", &pid]));
    // The app shuts down as it does on ^C, which ends it successfully, and leaves the registry.
    assert!(pipeline.0.wait().unwrap().success());
    assert_eq!(stdout(&raio(&dir, &["ps"])).lines().count(), 1);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn stop_refuses_a_process_that_is_not_a_registered_app() {
    let dir = runtime_dir("refuse");
    let mut sleeper = Command::new("sleep").arg("10").spawn().unwrap();
    let output = raio(&dir, &["stop", &sleeper.id().to_string()]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("no running raio app"));
    // The process was not signaled.
    assert!(sleeper.try_wait().unwrap().is_none());
    sleeper.kill().unwrap();
    sleeper.wait().unwrap();
}

#[test]
fn graph_reports_a_program_that_runs_no_app() {
    let dir = runtime_dir("noapp");
    let output = raio(&dir, &["graph", "true"]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("ended without running an app"));
}

#[test]
fn graph_reports_a_missing_file_and_version_takes_v() {
    let dir = runtime_dir("missing");
    let output = raio(&dir, &["graph", "missing.py"]);
    assert!(!output.status.success());
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "raio: missing.py: no such file\n"
    );
    assert!(stdout(&raio(&dir, &["-v"])).starts_with("raio 0."));
}
