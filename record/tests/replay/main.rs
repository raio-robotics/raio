//! Records nodes that run in this process, and replays them.

mod closing;
mod faithful;
mod recording;
mod shutdown;

use raio::app::{Assignment, CreatedNode, InputPort, OutputPort, Ports, node, run_node_as};
use raio::coordinator::{self, Connection, CoordinatorHandle, Failure, Graph, PortId};
use raio::time::Time;
use std::cell::RefCell;
use std::collections::HashMap;
use std::path::PathBuf;
use std::rc::Rc;
use std::thread::{self, JoinHandle};

/// A connection without options from an output to an input, each given as (node id, port id).
fn connection(from: (usize, usize), to: (usize, usize)) -> Connection {
    let port = |(node_id, port_id)| PortId { node_id, port_id };
    Connection {
        from: port(from),
        to: port(to),
        delay: Time::ZERO,
        maxwait: None,
        physical: false,
    }
}

/// Start the coordinator of an app with this many nodes and these connections. Return its
/// thread, its handle, and what gives the node with an id its assignment.
fn coordinate(
    nodes: usize,
    connections: Vec<Connection>,
) -> (
    JoinHandle<Result<(), Failure>>,
    CoordinatorHandle,
    impl Fn(usize) -> Assignment,
) {
    let graph = Graph { nodes, connections };
    let (coordinator_endpoint, coordinator, coordinator_handle) =
        coordinator::spawn(graph, HashMap::new());
    let assign = move |node_id| Assignment {
        node_id,
        coordinator_endpoint: coordinator_endpoint.clone(),
    };
    (coordinator, coordinator_handle, assign)
}

/// What a node saw, in the order in which it saw it.
type Log<Entry = String> = Rc<RefCell<Vec<Entry>>>;

/// Run a node on a thread of its own, which returns the log that `create` gave to the node.
fn run_logged<N: 'static, Entry: Send + 'static>(
    assignment: Assignment,
    create: impl FnOnce(Log<Entry>) -> CreatedNode<N> + Send + 'static,
) -> JoinHandle<Vec<Entry>> {
    thread::spawn(move || {
        let log = Log::default();
        run_node_as(assignment, create(log.clone()));
        log.take()
    })
}

/// The path of a recording that only the test of this name uses.
fn recording_path(test_name: &str) -> PathBuf {
    let directory = PathBuf::from(env!("CARGO_TARGET_TMPDIR"));
    directory.join(format!("{test_name}.recording"))
}

/// Replies to each count with the count plus 10, at the timestamp of the count.
#[derive(Ports)]
struct Echo {
    count: InputPort<i64>,
    out: OutputPort<i64>,
}

#[node]
impl Echo {
    #[reaction(count)]
    fn reply(&self) {
        self.out.set(*self.count.get().unwrap() + 10);
    }
}
