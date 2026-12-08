//! The launcher's side of the API: a thread that answers on the app's socket.

use std::fs;
use std::hash::{BuildHasher, Hasher, RandomState};
use std::io;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::http::{self, Request};
use super::{AppStatus, Description, NodeState, NodeStatus, SCHEMA, apps_dir, runtime_dir};
use crate::diagram::Diagram;
use crate::node::NodeId;

/// The longest path of a Unix socket on macOS, with its terminator; Linux allows 108.
const MAX_SOCKET_PATH: usize = 104;
/// How long the server waits for a client to send its request.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);

/// The process of one node, as the launcher started it.
#[derive(Clone, Copy, PartialEq, Debug)]
pub struct NodeProcess {
    pub id: NodeId,
    pub pid: u32,
}

/// What the server thread answers from, and the shutdown requests that wait for an answer.
struct AppServerState {
    app_status: AppStatus,
    graph_description: Description,
    /// The clients of `POST /shutdown`, answered once every node process has exited.
    shutdown_clients: Vec<UnixStream>,
    is_finished: bool,
}

/// Serves an app's API on its socket until `finish`, or until it is dropped.
pub struct AppServer {
    server_state: Arc<Mutex<AppServerState>>,
    socket_path: PathBuf,
    is_stopping: Arc<AtomicBool>,
    server_thread: Option<JoinHandle<()>>,
}

impl AppServer {
    /// Serve the API of this process's app in the runtime directory. `shutdown` shuts the app
    /// down, as ^C in the launcher's terminal does.
    pub fn start(
        coordinator_endpoint: &str,
        node_processes: &[NodeProcess],
        diagram: &Diagram,
        shutdown: impl Fn() + Send + 'static,
    ) -> io::Result<Self> {
        Self::start_in(
            &runtime_dir(),
            coordinator_endpoint,
            node_processes,
            diagram,
            shutdown,
        )
    }

    pub(super) fn start_in(
        runtime_dir: &Path,
        coordinator_endpoint: &str,
        node_processes: &[NodeProcess],
        diagram: &Diagram,
        shutdown: impl Fn() + Send + 'static,
    ) -> io::Result<Self> {
        let app_id = new_app_id();
        let socket_path = apps_dir(runtime_dir, true)?.join(format!("{app_id}.sock"));
        if socket_path.as_os_str().len() >= MAX_SOCKET_PATH {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "socket path {} is too long; set RAIO_RUNTIME_DIR to a shorter directory",
                    socket_path.display()
                ),
            ));
        }
        let socket_listener = UnixListener::bind(&socket_path)?;
        fs::set_permissions(&socket_path, fs::Permissions::from_mode(0o600))?;
        let since_epoch = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("the clock is after 1970");
        // The ids of the nodes count from 1, and the diagram lists the nodes in that order.
        let node_statuses = node_processes.iter().map(|node_process| NodeStatus {
            id: node_process.id,
            name: diagram.nodes[node_process.id - 1].name.clone(),
            pid: node_process.pid,
            state: NodeState::Running,
        });
        let app_status = AppStatus {
            schema: SCHEMA,
            id: app_id,
            pid: std::process::id(),
            command: std::env::args().collect(),
            working_dir: std::env::current_dir()?,
            started_ms: since_epoch.as_millis() as u64,
            coordinator_endpoint: coordinator_endpoint.to_string(),
            socket_path: socket_path.clone(),
            nodes: node_statuses.collect(),
        };
        let server_state = Arc::new(Mutex::new(AppServerState {
            app_status,
            graph_description: Description::from(diagram),
            shutdown_clients: Vec::new(),
            is_finished: false,
        }));
        let is_stopping = Arc::new(AtomicBool::new(false));
        let server_thread = {
            let (server_state, is_stopping) = (server_state.clone(), is_stopping.clone());
            std::thread::Builder::new()
                .name("raio-app-api".to_string())
                .spawn(move || serve(socket_listener, &server_state, &is_stopping, &shutdown))?
        };
        Ok(Self {
            server_state,
            socket_path,
            is_stopping,
            server_thread: Some(server_thread),
        })
    }

    /// Record that a node's process has exited, with this code unless a signal ended it.
    pub fn node_exited(&self, node_id: NodeId, exit_code: Option<i32>) {
        let mut server_state = lock(&self.server_state);
        let node_status = (server_state.app_status.nodes.iter_mut())
            .find(|node_status| node_status.id == node_id)
            .expect("the launcher started a process for this node");
        node_status.state = NodeState::Exited { code: exit_code };
    }

    /// Answer the shutdown requests, once every node process of the app has exited, and stop
    /// serving.
    pub fn finish(self) {
        let mut server_state = lock(&self.server_state);
        server_state.is_finished = true;
        for mut client_stream in std::mem::take(&mut server_state.shutdown_clients) {
            // A client that has stopped waiting needs no answer.
            let _ = http::write_response(&mut client_stream, 200, FINISHED);
        }
    }
}

impl Drop for AppServer {
    fn drop(&mut self) {
        self.is_stopping.store(true, Ordering::Release);
        if let Some(server_thread) = self.server_thread.take() {
            // A connection makes the thread return from accept and see that it should stop. If
            // none can be made, the thread is left to end with the process.
            if UnixStream::connect(&self.socket_path).is_ok() {
                // A panic of the thread has already been printed.
                let _ = server_thread.join();
            }
        }
        // A tool that lists the apps no longer finds this one.
        let _ = fs::remove_file(&self.socket_path);
    }
}

/// The answer to `POST /shutdown` once every node process has exited.
const FINISHED: &[u8] = br#"{"finished": true}"#;

/// The state, also after a thread panicked while it held the lock.
fn lock(server_state: &Mutex<AppServerState>) -> std::sync::MutexGuard<'_, AppServerState> {
    server_state
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Answer requests one at a time, until the server stops.
fn serve(
    socket_listener: UnixListener,
    server_state: &Mutex<AppServerState>,
    is_stopping: &AtomicBool,
    shutdown: &dyn Fn(),
) {
    for accepted in socket_listener.incoming() {
        if is_stopping.load(Ordering::Acquire) {
            return;
        }
        // A connection that fails before it is accepted has no client to answer.
        let Ok(mut client_stream) = accepted else {
            continue;
        };
        client_stream
            .set_read_timeout(Some(REQUEST_TIMEOUT))
            .expect("the request timeout is not zero");
        let Ok(http_request) = http::read_request(&mut client_stream) else {
            let _ = http::write_response(&mut client_stream, 400, &error_body("malformed request"));
            continue;
        };
        let mut server_state = lock(server_state);
        let Request { method, path } = http_request;
        let (status_code, response_body) = match (method.as_str(), path.as_str()) {
            ("GET", "/app") => json_body(&server_state.app_status),
            ("GET", "/graph") => json_body(&server_state.graph_description),
            ("POST", "/shutdown") if server_state.is_finished => (200, FINISHED.to_vec()),
            ("POST", "/shutdown") => {
                // Answered by `finish`, once every node process has exited.
                server_state.shutdown_clients.push(client_stream);
                shutdown();
                continue;
            }
            (_, "/app" | "/graph" | "/shutdown") => (405, error_body("method not allowed")),
            _ => (404, error_body(&format!("no such path: {path}"))),
        };
        drop(server_state);
        // A client that has stopped waiting needs no answer.
        let _ = http::write_response(&mut client_stream, status_code, &response_body);
    }
}

/// A 200 answer with this value as JSON, or a 500 answer that says why it cannot be written.
fn json_body(value: &impl serde::Serialize) -> (u16, Vec<u8>) {
    match serde_json::to_vec_pretty(value) {
        Ok(json) => (200, json),
        Err(error) => (
            500,
            error_body(&format!("cannot write the answer as JSON: {error}")),
        ),
    }
}

fn error_body(message: &str) -> Vec<u8> {
    serde_json::json!({ "error": message })
        .to_string()
        .into_bytes()
}

/// An id that no other app on this machine has or had: 12 hex digits from a randomly keyed hash
/// of this process and the time.
fn new_app_id() -> String {
    let mut id_hasher = RandomState::new().build_hasher();
    id_hasher.write_u32(std::process::id());
    let since_epoch = SystemTime::now().duration_since(UNIX_EPOCH);
    id_hasher.write_u128(since_epoch.expect("the clock is after 1970").as_nanos());
    format!("{:012x}", id_hasher.finish() & 0xffff_ffff_ffff)
}
