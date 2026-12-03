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
use crate::introspect::{AppEntry, NodeProcess, Registration, Registry};
use crate::node::NodeId;

/// Start this program once for each node, wire the nodes through a coordinator, and wait
/// until the app has ended. A node that fails ends the app. The registry lists the app while it
/// runs.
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
    let processes = children.iter().map(|(&id, child)| NodeProcess {
        id,
        pid: child.id(),
    });
    let entry = AppEntry::new(&endpoint, processes.collect(), diagram);
    // Tools cannot list an app that failed to register, but the app runs the same.
    let mut registration = Registry::default()
        .register(entry)
        .inspect_err(|error| eprintln!("raio: cannot register the app: {error}"))
        .ok();
    report_exits(&mut children, &coordinator, &handle, registration.as_mut());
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
    if let Some(registration) = registration {
        registration.finish();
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
    mut registration: Option<&mut Registration>,
) {
    let mut reported = BTreeSet::new();
    while !coordinator.is_finished() {
        if registration
            .as_deref_mut()
            .is_some_and(Registration::shutdown_requested)
        {
            handle.shutdown_now();
        }
        for (node_id, child) in children.iter_mut() {
            if !reported.contains(node_id)
                && let Some(status) = child.try_wait().unwrap()
            {
                handle.node_exited(*node_id, status.success());
                reported.insert(*node_id);
            }
        }
        // The launcher only looks on, so it need not see an exit the moment it happens.
        std::thread::sleep(Duration::from_millis(10));
    }
}
