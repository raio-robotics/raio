//! Launching an app: one process per node. The launcher reports what it sees to the
//! coordinator, a ^C or the exit of a node's process, and the coordinator shuts the app down.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::process::{Child, Command, ExitStatus};
use std::thread::JoinHandle;
use std::time::Duration;

use super::interrupt;
use super::run::Assignment;
use crate::coordinator::{self, CoordinatorHandle, Failure, Graph};
use crate::diagram::Diagram;
use crate::introspect::{AppServer, NodeProcess};
use crate::node::NodeId;

/// Start this program once for each node, wire the nodes through a coordinator, and wait
/// until the app has ended. A node that fails ends the app. While it runs, the app answers tools
/// such as the `raio` command on a socket of its own.
pub(super) fn launch(graph: Graph, diagram: &Diagram) {
    let exe = std::env::current_exe().unwrap();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let nodes = graph.nodes;
    // Every node is this program, so the coordinator holds no code for them.
    let (endpoint, coordinator, handle) = coordinator::spawn(graph, HashMap::new());
    // On ^C every node runs its shutdown function at once, and the app ends as it otherwise does.
    let interrupted = handle.clone();
    interrupt::on_interrupt(move || interrupted.shutdown_now());
    // The coordinator is 0, so the ids of the nodes count from 1.
    let mut children: BTreeMap<NodeId, Child> = (1..=nodes)
        .map(|node_id| {
            let assignment = Assignment {
                node_id,
                coordinator_endpoint: endpoint.clone(),
            };
            // The program's own arguments keep their positions.
            let child = Command::new(&exe)
                .args(&args)
                .args(assignment.args())
                .spawn();
            (node_id, child.unwrap())
        })
        .collect();
    let processes: Vec<_> = (children.iter())
        .map(|(&id, child)| NodeProcess {
            id,
            pid: child.id(),
        })
        .collect();
    // A request to shut down acts as ^C does.
    let shutdown = handle.clone();
    let server = AppServer::start(&endpoint, &processes, diagram, move || {
        shutdown.shutdown_now()
    });
    // Tools cannot see an app whose server failed to start, but the app runs the same.
    let server = server
        .inspect_err(|error| eprintln!("raio: cannot serve the app's API: {error}"))
        .ok();
    report_exits(&mut children, &coordinator, &handle, server.as_ref());
    let outcome = coordinator
        .join()
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
    // The coordinator has given up on the nodes that went silent, so nothing waits for them.
    if let Err(Failure::Nodes { silent, .. }) = &outcome {
        for node_id in silent {
            children.get_mut(node_id).unwrap().kill().unwrap();
        }
    }
    let statuses: BTreeMap<NodeId, ExitStatus> = children
        .iter_mut()
        .map(|(node_id, child)| (*node_id, child.wait().unwrap()))
        .collect();
    if let Some(server) = server {
        for (node_id, status) in &statuses {
            server.node_exited(*node_id, status.code());
        }
        server.finish();
    }
    match outcome {
        Err(Failure::Refused(refusal)) => panic!("{refusal}"),
        Err(Failure::Nodes { failed, silent }) if silent.contains(&failed[0]) => {
            panic!("node {} stopped responding", failed[0])
        }
        Err(Failure::Nodes { failed, .. }) => {
            panic!("node {} exited with {}", failed[0], statuses[&failed[0]])
        }
        Ok(()) => {
            // A node may still fail once the coordinator has seen it end.
            if let Some((node_id, status)) = statuses.iter().find(|(_, status)| !status.success()) {
                panic!("node {node_id} exited with {status}");
            }
        }
    }
}

/// Report the exit of each node's process to the coordinator, until it has ended the app.
fn report_exits<T>(
    children: &mut BTreeMap<NodeId, Child>,
    coordinator: &JoinHandle<T>,
    handle: &CoordinatorHandle,
    server: Option<&AppServer>,
) {
    let mut reported = BTreeSet::new();
    while !coordinator.is_finished() {
        for (node_id, child) in children.iter_mut() {
            if !reported.contains(node_id)
                && let Some(status) = child.try_wait().unwrap()
            {
                handle.node_exited(*node_id, status.success());
                if let Some(server) = server {
                    server.node_exited(*node_id, status.code());
                }
                reported.insert(*node_id);
            }
        }
        // The launcher only looks on, so it need not see an exit the moment it happens.
        std::thread::sleep(Duration::from_millis(10));
    }
}
