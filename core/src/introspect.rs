//! What an app tells tools about itself, such as the `raio` command: its description, and the
//! registry of apps that are running.
//!
//! An app writes its description and returns at once, without launching, when `RAIO_DESCRIBE`
//! names a file. While an app runs, its launcher keeps a file in the registry, which names the
//! app's processes and its coordinator and holds its description. Both are JSON with a schema
//! version, so a tool can refuse what a newer raio wrote.

use std::fs;
use std::io::{self, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::coordinator::{Connection, PortId};
use crate::diagram::{Diagram, DiagramNode, DiagramTask, PortKind};
use crate::node::NodeId;
use crate::time::Time;

mod shutdown;

/// The version of the description and of registry entries; a change that drops or changes a
/// field raises it.
pub const SCHEMA: u32 = 1;
/// The variable that asks an app to write its description to the file it names, and return.
pub const DESCRIBE: &str = "RAIO_DESCRIBE";
/// The variable that sets the directory of the registry, instead of the default.
pub const RUNTIME_DIR: &str = "RAIO_RUNTIME_DIR";

/// The nodes of an app, their ports, tasks and reactions, and the connections between them.
#[derive(Serialize, Deserialize, Clone, PartialEq, Debug)]
pub struct Description {
    pub schema: u32,
    /// The nodes in the order of their ids, which count from 1.
    pub nodes: Vec<NodeDescription>,
    pub connections: Vec<ConnectionDescription>,
}

impl Description {
    /// Check the invariants used by the text and SVG renderers.
    pub fn validate(&self) -> io::Result<()> {
        let invalid = |message| io::Error::new(io::ErrorKind::InvalidData, message);
        if self.schema != SCHEMA {
            return Err(invalid(format!(
                "description schema {} is not {SCHEMA}",
                self.schema
            )));
        }
        for (index, node) in self.nodes.iter().enumerate() {
            if node.id != index + 1 {
                return Err(invalid(format!(
                    "expected node {}, found {}",
                    index + 1,
                    node.id
                )));
            }
            for trigger in node
                .tasks
                .iter()
                .flat_map(|task| task.triggers.iter().flatten())
            {
                let kind = node.ports.get(*trigger).map(|port| port.kind);
                if !matches!(kind, Some(PortKind::Input | PortKind::Action)) {
                    return Err(invalid(format!(
                        "invalid trigger port {trigger} on node {}",
                        node.id
                    )));
                }
            }
        }
        for link in &self.connections {
            for port in [link.from, link.to] {
                let node = port
                    .node
                    .checked_sub(1)
                    .and_then(|index| self.nodes.get(index));
                if node.and_then(|node| node.ports.get(port.port)).is_none() {
                    return Err(invalid(format!(
                        "invalid port {} on node {}",
                        port.port, port.node
                    )));
                }
            }
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize, Clone, PartialEq, Debug)]
pub struct NodeDescription {
    pub id: NodeId,
    pub name: String,
    /// The ports in the order of their positions.
    pub ports: Vec<PortDescription>,
    /// The tasks and reactions in the order in which the node declares them.
    pub tasks: Vec<DiagramTask>,
}

#[derive(Serialize, Deserialize, Clone, PartialEq, Debug)]
pub struct PortDescription {
    pub name: String,
    pub kind: PortKind,
}

#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Debug)]
pub struct PortRef {
    pub node: NodeId,
    /// The port's position among the ports of its node.
    pub port: usize,
}

#[derive(Serialize, Deserialize, Clone, PartialEq, Debug)]
pub struct ConnectionDescription {
    pub from: PortRef,
    pub to: PortRef,
    pub delay: Time,
    pub physical: bool,
}

impl From<&Diagram> for Description {
    fn from(diagram: &Diagram) -> Self {
        let nodes = (1..).zip(&diagram.nodes).map(|(id, node)| NodeDescription {
            id,
            name: node.name.clone(),
            ports: (node.ports.iter())
                .map(|(name, kind)| PortDescription {
                    name: name.clone(),
                    kind: *kind,
                })
                .collect(),
            tasks: node.tasks.clone(),
        });
        let port = |port: PortId| PortRef {
            node: port.node_id,
            port: port.port_id,
        };
        let connections = diagram.connections.iter().map(|c| ConnectionDescription {
            from: port(c.from),
            to: port(c.to),
            delay: c.delay,
            physical: c.physical,
        });
        Self {
            schema: SCHEMA,
            nodes: nodes.collect(),
            connections: connections.collect(),
        }
    }
}

impl From<&Description> for Diagram {
    fn from(description: &Description) -> Self {
        let nodes = description.nodes.iter().map(|node| DiagramNode {
            name: node.name.clone(),
            ports: (node.ports.iter())
                .map(|port| (port.name.clone(), port.kind))
                .collect(),
            tasks: node.tasks.clone(),
        });
        let port = |port: PortRef| PortId {
            node_id: port.node,
            port_id: port.port,
        };
        let connections = description.connections.iter().map(|c| Connection {
            from: port(c.from),
            to: port(c.to),
            delay: c.delay,
            physical: c.physical,
        });
        Self {
            nodes: nodes.collect(),
            connections: connections.collect(),
        }
    }
}

/// The file that `RAIO_DESCRIBE` names, if a tool asked this program for its description.
pub fn describe_requested() -> Option<PathBuf> {
    std::env::var_os(DESCRIBE)
        .filter(|path| !path.is_empty())
        .map(PathBuf::from)
}

/// Write the description of an app to a file.
pub fn write_description(path: impl AsRef<Path>, diagram: &Diagram) -> io::Result<()> {
    let json = serde_json::to_vec_pretty(&Description::from(diagram))?;
    fs::write(path, json)
}

/// One running app, as its launcher registered it.
#[derive(Serialize, Deserialize, Clone, PartialEq, Debug)]
pub struct AppEntry {
    pub schema: u32,
    /// The process of the launcher.
    pub pid: u32,
    /// The program and its arguments, as the launcher was started.
    pub command: Vec<String>,
    pub cwd: PathBuf,
    /// When the app's nodes started, in milliseconds since the Unix epoch.
    pub started_ms: u64,
    /// Where the app's coordinator listens.
    pub coordinator: String,
    /// The process of each node.
    pub nodes: Vec<NodeProcess>,
    pub description: Description,
    /// An endpoint owned by this launcher instance for coordinating shutdown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    shutdown_socket: Option<PathBuf>,
}

#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Debug)]
pub struct NodeProcess {
    pub id: NodeId,
    pub pid: u32,
}

impl AppEntry {
    /// The entry of this process's app, which the launcher registers once its nodes started.
    pub fn new(coordinator: &str, nodes: Vec<NodeProcess>, diagram: &Diagram) -> Self {
        let started = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        Self {
            schema: SCHEMA,
            pid: std::process::id(),
            command: std::env::args().collect(),
            cwd: std::env::current_dir().unwrap_or_default(),
            started_ms: started.as_millis() as u64,
            coordinator: coordinator.to_string(),
            nodes,
            description: Description::from(diagram),
            shutdown_socket: None,
        }
    }

    /// Request shutdown and wait for the launcher to confirm it reaped its nodes.
    pub fn stop(&self, timeout: Duration) -> io::Result<()> {
        let path = self.shutdown_socket.as_ref().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::Unsupported,
                "launcher has no shutdown endpoint",
            )
        })?;
        shutdown::request(path, timeout)
    }
}

/// The directory of the registry: `RAIO_RUNTIME_DIR`, else `raio` in `XDG_RUNTIME_DIR`, else
/// `raio-<uid>` in the temporary directory.
pub fn runtime_dir() -> PathBuf {
    if let Some(dir) = std::env::var_os(RUNTIME_DIR) {
        return PathBuf::from(dir);
    }
    if let Some(dir) = std::env::var_os("XDG_RUNTIME_DIR") {
        return PathBuf::from(dir).join("raio");
    }
    std::env::temp_dir().join(format!("raio-{}", effective_uid()))
}

/// The registry of running apps: one file per launcher, named after its process id.
pub struct Registry {
    root: PathBuf,
}

impl Default for Registry {
    fn default() -> Self {
        Self::at(runtime_dir())
    }
}

impl Registry {
    pub fn at(runtime_dir: impl Into<PathBuf>) -> Self {
        Self {
            root: runtime_dir.into(),
        }
    }

    fn directory(&self, create: bool) -> io::Result<PathBuf> {
        let root = std::path::absolute(&self.root)?;
        let (parent, name) = root.parent().zip(root.file_name()).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "registry must name a private directory",
            )
        })?;
        let parent = trusted_directory(parent, create)?;
        let root = parent.join(name);
        private_directory(&root, create)?;
        let apps = root.join("apps");
        private_directory(&apps, create)?;
        Ok(apps)
    }

    /// Add an app; the returned registration removes it again when dropped.
    pub fn register(&self, mut entry: AppEntry) -> io::Result<Registration> {
        let directory = self.directory(true)?;
        let shutdown = shutdown::Listener::new()?;
        entry.shutdown_socket = Some(shutdown.path());
        let path = directory.join(format!("{}.json", entry.pid));
        // A reader never sees a partly written entry.
        let mut partial = tempfile::NamedTempFile::new_in(&directory)?;
        lock(partial.as_file(), libc::LOCK_EX)?;
        partial.write_all(&serde_json::to_vec_pretty(&entry)?)?;
        let _registry = lock_registry(&directory)?;
        let entry_file = partial.persist(&path)?;
        Ok(Registration {
            path,
            shutdown,
            _entry_file: entry_file,
        })
    }

    /// The entry of the app whose launcher has this process id, if it still runs.
    pub fn find(&self, pid: u32) -> io::Result<Option<AppEntry>> {
        match self.directory(false) {
            Ok(directory) => Self::find_in(&directory, pid),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn find_in(directory: &Path, pid: u32) -> io::Result<Option<AppEntry>> {
        let path = directory.join(format!("{pid}.json"));
        if !is_alive(pid) {
            return Ok(None);
        }
        let file = fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&path);
        match file {
            Ok(mut file) if file.metadata()?.is_file() => {
                let entry = read_entry(&mut file)?;
                if entry.pid != pid {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "registry PID mismatch",
                    ));
                }
                // The launcher owns an exclusive lock for the life of this record. PID reuse
                // cannot make a released record live again.
                if entry.shutdown_socket.is_some() {
                    match lock(&file, libc::LOCK_SH | libc::LOCK_NB) {
                        Ok(()) => return Ok(None),
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                        Err(error) => return Err(error),
                    }
                }
                Ok(Some(entry))
            }
            Ok(_) => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "registry entry is not a file",
            )),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// The running apps, oldest first. An entry whose launcher has exited is removed, and one
    /// that cannot be read is skipped.
    pub fn list(&self) -> io::Result<Vec<AppEntry>> {
        let directory = match self.directory(false) {
            Ok(directory) => directory,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(vec![]),
            Err(error) => return Err(error),
        };
        let entries: Vec<_> = fs::read_dir(&directory)?.filter_map(Result::ok).collect();
        let mut apps = vec![];
        for file in entries {
            let name = file.file_name();
            let pid = name.to_str().and_then(|name| name.strip_suffix(".json"));
            let Some(pid) = pid.and_then(|pid| pid.parse().ok()) else {
                continue;
            };
            match Self::find_in(&directory, pid) {
                Ok(Some(app)) => apps.push(app),
                Ok(None) => {
                    // A new launcher may have published this PID while the directory was read.
                    let _registry = lock_registry(&directory)?;
                    if matches!(Self::find_in(&directory, pid), Ok(None)) {
                        let _ = fs::remove_file(file.path());
                    }
                }
                Err(_) => {}
            }
        }
        apps.sort_by_key(|app| (app.started_ms, app.pid));
        Ok(apps)
    }
}

/// Removes an app's entry from the registry when dropped.
pub struct Registration {
    path: PathBuf,
    shutdown: shutdown::Listener,
    _entry_file: fs::File,
}

impl Registration {
    /// True once, when a CLI first asks this launcher to shut down.
    pub fn shutdown_requested(&mut self) -> bool {
        self.shutdown.requested()
    }

    /// Confirm shutdown after all of the app's node processes have been reaped.
    pub fn finish(mut self) {
        let _ = fs::remove_file(&self.path);
        self.shutdown.confirm();
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

fn read_entry(file: &mut fs::File) -> io::Result<AppEntry> {
    use std::io::Read;
    #[derive(Deserialize)]
    struct Versioned {
        schema: u32,
    }
    let mut bytes = vec![];
    file.read_to_end(&mut bytes)?;
    let invalid = |error| io::Error::new(io::ErrorKind::InvalidData, error);
    let version: Versioned = serde_json::from_slice(&bytes).map_err(invalid)?;
    if version.schema != SCHEMA {
        let message = format!("registry schema {} is not {SCHEMA}", version.schema);
        return Err(io::Error::new(io::ErrorKind::InvalidData, message));
    }
    serde_json::from_slice(&bytes).map_err(invalid)
}

fn lock(file: &fs::File, operation: libc::c_int) -> io::Result<()> {
    loop {
        // SAFETY: file owns the descriptor throughout the lock operation.
        if unsafe { libc::flock(file.as_raw_fd(), operation) } == 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

fn lock_registry(directory: &Path) -> io::Result<fs::File> {
    let file = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(directory.join(".lock"))?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "registry lock is not a file",
        ));
    }
    lock(&file, libc::LOCK_EX)?;
    Ok(file)
}

/// Create a per-invocation directory with private permissions from the start.
pub fn private_temp_dir(prefix: &str) -> io::Result<tempfile::TempDir> {
    private_temp_dir_in(prefix, &std::env::temp_dir())
}

fn private_temp_dir_in(prefix: &str, parent: &Path) -> io::Result<tempfile::TempDir> {
    tempfile::Builder::new()
        .prefix(prefix)
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in(trusted_directory(parent, false)?)
}

fn effective_uid() -> u32 {
    // SAFETY: geteuid has no preconditions and cannot fail.
    unsafe { libc::geteuid() }
}

fn untrusted(dir: &Path) -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        format!("untrusted directory {}", dir.display()),
    )
}

fn create_private_dir(dir: &Path) -> io::Result<()> {
    match fs::DirBuilder::new().mode(0o700).create(dir) {
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        result => result,
    }
}

fn private_directory(dir: &Path, create: bool) -> io::Result<()> {
    if create {
        create_private_dir(dir)?;
    }
    let meta = fs::symlink_metadata(dir)?;
    if !meta.is_dir() || meta.uid() != effective_uid() || meta.mode() & 0o077 != 0 {
        return Err(untrusted(dir));
    }
    Ok(())
}

/// Resolve parent aliases such as macOS /var, then make sure the resolved path cannot be replaced
/// by other users. Sticky shared directories may contain private, user-owned entries.
fn trusted_directory(dir: &Path, create: bool) -> io::Result<PathBuf> {
    let canonical = match dir.canonicalize() {
        Ok(canonical) => canonical,
        Err(error) if error.kind() == io::ErrorKind::NotFound && create => {
            let (parent, name) = dir.parent().zip(dir.file_name()).ok_or(error)?;
            let created = trusted_directory(parent, true)?.join(name);
            private_directory(&created, true)?;
            return Ok(created);
        }
        Err(error) => return Err(error),
    };
    let uid = effective_uid();
    let ancestors: Vec<_> = canonical.ancestors().collect();
    for ancestor in ancestors.into_iter().rev() {
        let meta = fs::symlink_metadata(ancestor)?;
        if !meta.is_dir()
            || (meta.uid() != uid && meta.uid() != 0)
            || (meta.mode() & 0o022 != 0 && meta.mode() & 0o1000 == 0)
        {
            return Err(untrusted(ancestor));
        }
    }
    Ok(canonical)
}

/// True if a process with this id exists.
pub fn is_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    let Ok(pid) = libc::pid_t::try_from(pid) else {
        return false;
    };
    // SAFETY: Signal 0 only checks that the process exists and may be signaled.
    let result = unsafe { libc::kill(pid, 0) };
    result == 0 || io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::time::MS;

    fn diagram() -> Diagram {
        let node = |name: &str, kind| DiagramNode {
            name: name.to_string(),
            ports: vec![("value".to_string(), kind)],
            tasks: vec![DiagramTask {
                name: "run".to_string(),
                triggers: None,
            }],
        };
        Diagram {
            nodes: vec![
                node("Source", PortKind::Output),
                node("Sink", PortKind::Input),
            ],
            connections: vec![Connection {
                from: PortId {
                    node_id: 1,
                    port_id: 0,
                },
                to: PortId {
                    node_id: 2,
                    port_id: 0,
                },
                delay: 5 * MS,
                physical: false,
            }],
        }
    }

    #[test]
    fn a_description_survives_json_and_gives_back_its_diagram() {
        let description = Description::from(&diagram());
        let json = serde_json::to_string(&description).unwrap();
        assert!(json.contains(r#""kind":"output""#), "{json}");
        let read: Description = serde_json::from_str(&json).unwrap();
        assert_eq!(read, description);
        let redrawn = Diagram::from(&read);
        assert_eq!(redrawn.nodes[1].name, "Sink");
        assert_eq!(redrawn.connections[0].delay, 5 * MS);
        assert!(read.validate().is_ok());
    }

    /// A registry in a private directory that is removed even if the test fails.
    fn registry() -> (Registry, tempfile::TempDir) {
        let dir = private_temp_dir("raio-registry-").unwrap();
        (Registry::at(dir.path()), dir)
    }

    #[test]
    fn a_description_with_an_invalid_reference_is_rejected() {
        let mut description = Description::from(&diagram());
        description.connections[0].to.node = 0;
        assert!(
            description
                .validate()
                .unwrap_err()
                .to_string()
                .contains("node 0")
        );
    }

    #[test]
    fn a_registration_lists_this_app_until_it_is_dropped() {
        let (registry, _dir) = registry();
        let mut entry = AppEntry::new("127.0.0.1:1", vec![], &diagram());
        let registration = registry.register(entry.clone()).unwrap();
        entry.shutdown_socket = Some(registration.shutdown.path());
        assert_eq!(registry.list().unwrap(), std::slice::from_ref(&entry));
        assert_eq!(registry.find(entry.pid).unwrap(), Some(entry));
        drop(registration);
        assert!(registry.list().unwrap().is_empty());
    }

    #[test]
    fn an_entry_whose_launcher_has_exited_is_removed() {
        let (registry, _dir) = registry();
        let mut exited = std::process::Command::new("true").spawn().unwrap();
        exited.wait().unwrap();
        let mut entry = AppEntry::new("127.0.0.1:1", vec![], &diagram());
        entry.pid = exited.id();
        let path = registry
            .directory(true)
            .unwrap()
            .join(format!("{}.json", entry.pid));
        fs::write(&path, serde_json::to_vec(&entry).unwrap()).unwrap();
        assert!(registry.list().unwrap().is_empty());
        assert!(!path.exists());
    }

    #[test]
    fn a_stale_entry_is_pruned_even_if_its_pid_exists() {
        let (registry, _dir) = registry();
        let entry = AppEntry::new("127.0.0.1:1", vec![], &diagram());
        let pid = entry.pid;
        let registration = registry.register(entry).unwrap();
        let path = registration.path.clone();
        let stale_entry = fs::read(&path).unwrap();
        drop(registration);
        fs::write(&path, stale_entry).unwrap();
        assert_eq!(registry.find(pid).unwrap(), None);
        assert!(registry.list().unwrap().is_empty());
        assert!(!path.exists());
    }

    #[test]
    fn an_entry_of_another_schema_is_refused() {
        let (registry, _dir) = registry();
        let mut entry = AppEntry::new("127.0.0.1:1", vec![], &diagram());
        entry.schema = SCHEMA + 1;
        let pid = entry.pid;
        let _registration = registry.register(entry).unwrap();
        let error = registry.find(pid).unwrap_err();
        assert!(error.to_string().contains("schema"), "{error}");
    }

    #[test]
    fn registry_refuses_a_nonprivate_directory_for_reads_and_writes() {
        let (registry, dir) = registry();
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o755)).unwrap();
        let entry = AppEntry::new("127.0.0.1:1", vec![], &diagram());
        assert_eq!(
            registry.find(entry.pid).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            registry.register(entry).err().unwrap().kind(),
            io::ErrorKind::PermissionDenied
        );
    }
}
