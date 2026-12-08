//! The `raio` command against the `pipeline` example, with a runtime directory of each test's own.

use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Child, Command, Output};
use std::time::{Duration, Instant};

/// An example of this package, which cargo builds beside the `raio` binary.
fn example(name: &str) -> PathBuf {
    let raio = std::path::Path::new(env!("CARGO_BIN_EXE_raio"));
    raio.parent().unwrap().join("examples").join(name)
}

/// A runtime directory for one test, removed when the test ends.
struct RuntimeDir(PathBuf);

impl std::ops::Deref for RuntimeDir {
    type Target = PathBuf;
    fn deref(&self) -> &PathBuf {
        &self.0
    }
}

impl Drop for RuntimeDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn runtime_dir(test_name: &str) -> RuntimeDir {
    let runtime_path =
        std::env::temp_dir().join(format!("raio-cli-{test_name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&runtime_path);
    RuntimeDir(runtime_path)
}

fn raio(runtime_dir: &PathBuf, raio_args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_raio"))
        .args(raio_args)
        .env("RAIO_RUNTIME_DIR", runtime_dir)
        .output()
        .unwrap()
}

fn stdout(raio_output: &Output) -> String {
    assert!(raio_output.status.success(), "{raio_output:?}");
    String::from_utf8(raio_output.stdout.clone()).unwrap()
}

/// Stop and reap the fixture even if an assertion fails.
struct Pipeline(Child);

impl Drop for Pipeline {
    fn drop(&mut self) {
        if matches!(self.0.try_wait(), Ok(Some(_))) {
            return;
        }
        let launcher_pid = libc::pid_t::try_from(self.0.id()).unwrap();
        // SAFETY: This unreaped child is the launcher for the test's process group.
        unsafe { libc::kill(launcher_pid, libc::SIGINT) };
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            if matches!(self.0.try_wait(), Ok(Some(_))) {
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        // SAFETY: The fixture was started in its own process group.
        unsafe { libc::kill(-launcher_pid, libc::SIGKILL) };
        let _ = self.0.wait();
    }
}

/// Start the pipeline and wait until it answers; return it and its id.
fn start_pipeline(runtime_dir: &PathBuf) -> (Pipeline, String) {
    let launcher = Command::new(example("pipeline"))
        .env("RAIO_RUNTIME_DIR", runtime_dir)
        .process_group(0)
        .spawn()
        .unwrap();
    let pipeline = Pipeline(launcher);
    let launcher_pid = u64::from(pipeline.0.id());
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let listed_apps = json(&raio(runtime_dir, &["ps", "--json"]));
        if let Some(app_status) = (listed_apps.as_array().unwrap().iter())
            .find(|app_status| app_status["pid"] == launcher_pid)
        {
            return (pipeline, app_status["id"].as_str().unwrap().to_string());
        }
        assert!(Instant::now() < deadline, "the pipeline never answered");
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn json(raio_output: &Output) -> serde_json::Value {
    serde_json::from_str(&stdout(raio_output)).unwrap()
}

#[test]
fn ps_lists_a_running_app_with_its_nodes() {
    let runtime_dir = runtime_dir("ps");
    let (pipeline, app_id) = start_pipeline(&runtime_dir);
    let ps_table = stdout(&raio(&runtime_dir, &["ps"]));
    let app_row = ps_table.lines().nth(1).unwrap();
    assert!(
        app_row.starts_with(&format!("{app_id}  {}  2  ", pipeline.0.id())),
        "{ps_table}"
    );
    let app_status = &json(&raio(&runtime_dir, &["ps", "--json"]))[0];
    assert_eq!(app_status["schema"], 1);
    let node_statuses = app_status["nodes"].as_array().unwrap();
    let node_names: Vec<_> = (node_statuses.iter())
        .map(|node_status| node_status["name"].as_str().unwrap())
        .collect();
    assert_eq!(node_names, ["Camera", "Detector"]);
    assert!(
        (node_statuses.iter()).all(|node_status| node_status["state"] == "running"),
        "{app_status}"
    );
}

#[test]
fn graph_describes_a_running_app() {
    let runtime_dir = runtime_dir("graph");
    let (pipeline, app_id) = start_pipeline(&runtime_dir);
    let graph_text = stdout(&raio(&runtime_dir, &["graph", &app_id]));
    assert!(
        graph_text.contains("Camera (node 1)\n  output   frame\n  task     capture\n"),
        "{graph_text}"
    );
    assert!(
        graph_text.contains("  reaction detect <- frame\n"),
        "{graph_text}"
    );
    assert!(
        graph_text.contains("  Camera.frame -> Detector.frame after 5ms\n"),
        "{graph_text}"
    );
    // The launcher's process id names the app too.
    let launcher_pid = pipeline.0.id().to_string();
    let graph_text_by_pid = stdout(&raio(&runtime_dir, &["graph", &launcher_pid]));
    assert_eq!(graph_text_by_pid, graph_text);
    let description = json(&raio(&runtime_dir, &["graph", &app_id, "--json"]));
    assert_eq!(description["schema"], 1);
    assert_eq!(description["connections"][0]["to"]["node"], 2);
}

#[test]
fn graph_draws_a_diagram_of_the_app_at_an_endpoint() {
    let runtime_dir = runtime_dir("svg");
    let (_pipeline, _) = start_pipeline(&runtime_dir);
    let socket_path = json(&raio(&runtime_dir, &["ps", "--json"]))[0]["socket_path"]
        .as_str()
        .unwrap()
        .to_string();
    let svg_path = runtime_dir.join("pipeline.svg");
    let graph_args = [
        "graph",
        "--endpoint",
        &socket_path,
        "-o",
        svg_path.to_str().unwrap(),
    ];
    assert_eq!(stdout(&raio(&runtime_dir, &graph_args)), "");
    let drawn_svg = std::fs::read_to_string(&svg_path).unwrap();
    assert!(drawn_svg.starts_with("<svg") && drawn_svg.contains("Detector"));
}

#[test]
fn shutdown_ends_a_running_app_once_its_nodes_have_exited() {
    let runtime_dir = runtime_dir("shutdown");
    let (mut pipeline, app_id) = start_pipeline(&runtime_dir);
    // The start of the id is enough while it names one app.
    assert_eq!(stdout(&raio(&runtime_dir, &["shutdown", &app_id[..6]])), "");
    // The command returned after the nodes exited; the app ends as it does on ^C, successfully.
    assert!(pipeline.0.wait().unwrap().success());
    assert_eq!(
        stdout(&raio(&runtime_dir, &["ps"])),
        "ID  PID  NODES  UPTIME  COMMAND\n"
    );
}

#[test]
fn shutdown_refuses_a_process_that_is_not_a_running_app() {
    let runtime_dir = runtime_dir("refuse");
    let mut sleep_process = Command::new("sleep").arg("10").spawn().unwrap();
    let sleep_pid = sleep_process.id().to_string();
    let refused_output = raio(&runtime_dir, &["shutdown", &sleep_pid]);
    assert!(!refused_output.status.success());
    let refusal = String::from_utf8_lossy(&refused_output.stderr);
    assert!(refusal.contains("no running raio app matches"));
    // The process was not signaled.
    assert!(sleep_process.try_wait().unwrap().is_none());
    sleep_process.kill().unwrap();
    sleep_process.wait().unwrap();
}

#[test]
fn graph_asks_for_an_app_and_version_takes_v() {
    let runtime_dir = runtime_dir("noapp");
    let refused_output = raio(&runtime_dir, &["graph"]);
    assert!(!refused_output.status.success());
    assert!(String::from_utf8_lossy(&refused_output.stderr).contains("name an app"));
    assert!(stdout(&raio(&runtime_dir, &["-v"])).starts_with("raio 0."));
}
