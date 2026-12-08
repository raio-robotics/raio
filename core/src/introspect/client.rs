//! A tool's side of the API: list the running apps and send them requests.

use std::fs;
use std::io;
use std::os::unix::fs::FileTypeExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::Duration;

use super::{AppStatus, SCHEMA, apps_dir, http, runtime_dir};

/// How long listing waits for each app to answer.
const LIST_TIMEOUT: Duration = Duration::from_secs(1);

/// An app that answers: the socket it answers on, and what it answered to `GET /app`.
#[derive(Clone, PartialEq, Debug)]
pub struct RunningApp {
    pub socket_path: PathBuf,
    pub app_status: AppStatus,
}

/// A socket in the runtime directory whose app accepts connections but did not answer.
#[derive(Debug)]
pub struct UnansweredApp {
    pub socket_path: PathBuf,
    pub request_error: io::Error,
}

/// The apps in a runtime directory: those that answered, oldest first, and those that did not.
#[derive(Debug, Default)]
pub struct AppListing {
    pub running_apps: Vec<RunningApp>,
    pub unanswered_apps: Vec<UnansweredApp>,
}

/// Send a request to the app at this socket and return the body of its answer. An answer other
/// than 200 is an error that carries the app's message. `answer_timeout` bounds the wait for the
/// answer; `None` waits as long as the app takes.
pub fn request(
    socket_path: &Path,
    http_method: &str,
    request_path: &str,
    answer_timeout: Option<Duration>,
) -> io::Result<Vec<u8>> {
    let mut socket_stream = UnixStream::connect(socket_path)?;
    // Set before the app can close the connection, which some systems refuse afterwards.
    socket_stream.set_read_timeout(answer_timeout)?;
    socket_stream.set_write_timeout(answer_timeout)?;
    http::write_request(&mut socket_stream, http_method, request_path)?;
    let (status_code, response_body) =
        http::read_response(&mut socket_stream).map_err(|read_error| match read_error.kind() {
            io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut => io::Error::new(
                io::ErrorKind::TimedOut,
                format!("no answer to {http_method} {request_path} within {answer_timeout:?}"),
            ),
            _ => read_error,
        })?;
    if status_code == 200 {
        return Ok(response_body);
    }
    let error_message = serde_json::from_slice::<serde_json::Value>(&response_body)
        .ok()
        .and_then(|error_json| error_json["error"].as_str().map(str::to_string))
        .unwrap_or_else(|| format!("answer {status_code}"));
    Err(io::Error::other(error_message))
}

/// The app's answer to `GET /app`, refusing an answer of another schema.
fn read_app_status(socket_path: &Path, answer_timeout: Option<Duration>) -> io::Result<AppStatus> {
    let response_body = request(socket_path, "GET", "/app", answer_timeout)?;
    let invalid_data = |json_error| io::Error::new(io::ErrorKind::InvalidData, json_error);
    let status_json: serde_json::Value =
        serde_json::from_slice(&response_body).map_err(invalid_data)?;
    if status_json["schema"] != SCHEMA {
        let schema_message = format!(
            "app answered schema {}, not {SCHEMA}",
            status_json["schema"]
        );
        return Err(io::Error::new(io::ErrorKind::InvalidData, schema_message));
    }
    serde_json::from_value(status_json).map_err(invalid_data)
}

impl RunningApp {
    /// The app that answers on this socket, as `--endpoint` names it.
    pub fn at(socket_path: &Path) -> io::Result<Self> {
        Ok(Self {
            socket_path: socket_path.to_path_buf(),
            app_status: read_app_status(socket_path, Some(LIST_TIMEOUT))?,
        })
    }
}

/// The apps in the runtime directory.
pub fn list_apps() -> io::Result<AppListing> {
    list_apps_in(&runtime_dir())
}

/// The apps in this runtime directory. The socket of an app that has ended refuses connections,
/// and is removed.
pub fn list_apps_in(runtime_dir: &Path) -> io::Result<AppListing> {
    let apps_dir = match apps_dir(runtime_dir, false) {
        Ok(apps_dir) => apps_dir,
        Err(dir_error) if dir_error.kind() == io::ErrorKind::NotFound => {
            return Ok(AppListing::default());
        }
        Err(dir_error) => return Err(dir_error),
    };
    let mut app_listing = AppListing::default();
    for dir_entry in fs::read_dir(&apps_dir)? {
        let dir_entry = dir_entry?;
        let socket_path = dir_entry.path();
        let is_app_socket = dir_entry.file_type()?.is_socket()
            && socket_path.extension().is_some_and(|ext| ext == "sock");
        if !is_app_socket {
            continue;
        }
        match read_app_status(&socket_path, Some(LIST_TIMEOUT)) {
            Ok(app_status) => app_listing.running_apps.push(RunningApp {
                socket_path,
                app_status,
            }),
            // No app will bind this path again: every app has a new id. Another tool may have
            // removed it first.
            Err(request_error) if request_error.kind() == io::ErrorKind::ConnectionRefused => {
                match fs::remove_file(&socket_path) {
                    Err(remove_error) if remove_error.kind() != io::ErrorKind::NotFound => {
                        return Err(remove_error);
                    }
                    _ => {}
                }
            }
            Err(request_error) => app_listing.unanswered_apps.push(UnansweredApp {
                socket_path,
                request_error,
            }),
        }
    }
    (app_listing.running_apps).sort_by_key(|running_app| {
        (
            running_app.app_status.started_ms,
            running_app.app_status.pid,
        )
    });
    Ok(app_listing)
}

#[cfg(test)]
mod tests {
    use std::os::unix::net::UnixListener;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::super::server::{AppServer, NodeProcess};
    use super::super::tests::{diagram, private_runtime_dir};
    use super::super::{Description, NodeState};
    use super::*;

    fn node_processes() -> [NodeProcess; 2] {
        [
            NodeProcess { id: 1, pid: 11 },
            NodeProcess { id: 2, pid: 12 },
        ]
    }

    fn start_app_server(runtime_dir: &Path, shutdown: impl Fn() + Send + 'static) -> AppServer {
        AppServer::start_in(
            runtime_dir,
            "127.0.0.1:1",
            &node_processes(),
            &diagram(),
            shutdown,
        )
        .unwrap()
    }

    fn only_running_app(runtime_dir: &Path) -> RunningApp {
        let mut app_listing = list_apps_in(runtime_dir).unwrap();
        assert_eq!(app_listing.running_apps.len(), 1);
        assert!(app_listing.unanswered_apps.is_empty());
        app_listing.running_apps.remove(0)
    }

    #[test]
    fn a_running_app_is_listed_with_its_nodes_and_answers_its_graph() {
        let runtime_dir = private_runtime_dir();
        let app_server = start_app_server(runtime_dir.path(), || {});
        app_server.node_exited(2, Some(3));
        let running_app = only_running_app(runtime_dir.path());
        let app_status = &running_app.app_status;
        // The id names the socket.
        assert_eq!(
            running_app.socket_path.file_stem().unwrap(),
            app_status.id.as_str()
        );
        assert_eq!(app_status.socket_path, running_app.socket_path);
        assert_eq!(app_status.pid, std::process::id());
        assert_eq!(app_status.nodes[0].name, "Source");
        assert_eq!(app_status.nodes[0].state, NodeState::Running);
        assert_eq!(
            app_status.nodes[1].state,
            NodeState::Exited { code: Some(3) }
        );
        let graph_json = request(&running_app.socket_path, "GET", "/graph", None).unwrap();
        let graph_description: Description = serde_json::from_slice(&graph_json).unwrap();
        assert_eq!(graph_description, Description::from(&diagram()));
        drop(app_server);
        let app_listing = list_apps_in(runtime_dir.path()).unwrap();
        assert!(app_listing.running_apps.is_empty());
        assert!(!running_app.socket_path.exists());
    }

    #[test]
    fn a_shutdown_request_is_answered_once_the_app_has_finished() {
        let runtime_dir = private_runtime_dir();
        let is_shutdown_requested = Arc::new(AtomicBool::new(false));
        let app_server = {
            let is_shutdown_requested = is_shutdown_requested.clone();
            start_app_server(runtime_dir.path(), move || {
                is_shutdown_requested.store(true, Ordering::Release)
            })
        };
        let socket_path = only_running_app(runtime_dir.path()).socket_path;
        let shutdown_client =
            std::thread::spawn(move || request(&socket_path, "POST", "/shutdown", None));
        while !is_shutdown_requested.load(Ordering::Acquire) {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(!shutdown_client.is_finished());
        app_server.finish();
        let shutdown_answer = shutdown_client.join().unwrap().unwrap();
        assert_eq!(shutdown_answer, br#"{"finished": true}"#);
    }

    #[test]
    fn an_unanswered_shutdown_request_times_out() {
        let runtime_dir = private_runtime_dir();
        let _app_server = start_app_server(runtime_dir.path(), || {});
        let socket_path = only_running_app(runtime_dir.path()).socket_path;
        let answer_timeout = Some(Duration::from_millis(50));
        let request_error = request(&socket_path, "POST", "/shutdown", answer_timeout).unwrap_err();
        assert_eq!(request_error.kind(), io::ErrorKind::TimedOut);
    }

    #[test]
    fn an_unknown_path_is_refused_with_the_apps_message() {
        let runtime_dir = private_runtime_dir();
        let _app_server = start_app_server(runtime_dir.path(), || {});
        let socket_path = only_running_app(runtime_dir.path()).socket_path;
        let path_error = request(&socket_path, "GET", "/nodes", None).unwrap_err();
        assert_eq!(path_error.to_string(), "no such path: /nodes");
        let method_error = request(&socket_path, "POST", "/graph", None).unwrap_err();
        assert_eq!(method_error.to_string(), "method not allowed");
    }

    #[test]
    fn the_socket_of_an_app_that_ended_without_cleaning_up_is_removed() {
        let runtime_dir = private_runtime_dir();
        let socket_path = (apps_dir(runtime_dir.path(), true).unwrap()).join("ended.sock");
        drop(UnixListener::bind(&socket_path).unwrap());
        assert!(socket_path.exists());
        let app_listing = list_apps_in(runtime_dir.path()).unwrap();
        assert!(app_listing.running_apps.is_empty() && app_listing.unanswered_apps.is_empty());
        assert!(!socket_path.exists());
    }

    #[test]
    fn an_app_that_accepts_but_does_not_answer_is_listed_as_unanswered() {
        let runtime_dir = private_runtime_dir();
        let socket_path = (apps_dir(runtime_dir.path(), true).unwrap()).join("silent.sock");
        let _silent_listener = UnixListener::bind(&socket_path).unwrap();
        let app_listing = list_apps_in(runtime_dir.path()).unwrap();
        assert!(app_listing.running_apps.is_empty());
        let unanswered_app = &app_listing.unanswered_apps[0];
        assert_eq!(unanswered_app.socket_path, socket_path);
        assert_eq!(unanswered_app.request_error.kind(), io::ErrorKind::TimedOut);
        assert!(socket_path.exists());
    }
}
