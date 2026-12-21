//! The building blocks of a node program: the ports, actions and reactions of a node, and the
//! `App` that connects nodes and launches them.

mod action;
mod builder;
mod connection;
mod external_task;
mod interrupt;
mod launch;
mod port;
mod reaction;
mod run;
mod setting;
mod supply;

use std::path::Path;
use std::rc::Rc;

use crate::coordinator::{Connection, Graph, Link};
use crate::diagram::Diagram;
pub use crate::node::{ExecutionMode, Node};
use crate::serializer::Serializer;
use crate::time::Time;
use crate::transport::{AnyTransport, Transport};
pub use action::{Action, ActionHandle};
pub use builder::{Builder, Field, OtherField, PortField, Ports};
pub use external_task::{ExternalTask, spawn_refusal};
pub use port::{InputPort, OutputPort};
pub use raio_macros::{Ports, node};
pub use reaction::{Trigger, next_event};
use run::Runner;
pub use run::{
    Assignment, CreatedNode, Start, Tasks, create_node, run_node, run_node_as, run_node_on,
};

/// Stores the node graph and launches one process per node.
#[derive(Default)]
pub struct App {
    connections: Vec<Connection>,
    /// The nodes in the order of their ids, which count from 1.
    nodes: Vec<Runner>,
}

impl App {
    pub fn new() -> Self {
        Self::default()
    }

    /// Connect an output to an input; the returned options replace the defaults.
    pub fn connect<'a, T: 'static>(
        &'a mut self,
        from: &'a OutputPort<T>,
        to: &'a InputPort<T>,
    ) -> ConnectionOptions<'a, T> {
        self.connections.push(Connection {
            from: from.channel.setting.id,
            to: to.setting.id,
            delay: Time::ZERO,
            maxwait: None,
            physical: false,
        });
        ConnectionOptions {
            connection: self.connections.last_mut().unwrap(),
            from,
            to,
        }
    }

    /// Build a node; the process assigned to it runs this same node.
    pub fn create_node<N: Ports + Tasks + 'static>(
        &mut self,
        constructor: impl FnOnce(&mut Builder) -> N,
    ) -> CreatedNode<N> {
        let created = CreatedNode::new(self.nodes.len() + 1, constructor);
        self.nodes.push(created.runner.clone());
        created
    }

    /// Draw the app's nodes and connections to an SVG file, in the style of Lingua Franca.
    pub fn diagram(&self, path: impl AsRef<Path>) {
        // The process of each node runs this program too; only the launcher draws.
        if Assignment::from_args().is_some() {
            return;
        }
        let diagram = Diagram {
            nodes: self.nodes.iter().map(|node| node.diagram.clone()).collect(),
            connections: self.connections.clone(),
        };
        let written = diagram.write(&path);
        written.unwrap_or_else(|error| {
            panic!(
                "cannot write the diagram to {}: {error}",
                path.as_ref().display()
            )
        });
    }

    /// Run this process's node, or launch a process for each node and coordinate them.
    pub fn run(self) {
        match Assignment::from_args() {
            Some(assignment) => {
                interrupt::ignore_interrupt();
                let link = Link::open(assignment.node_id, &assignment.coordinator_endpoint);
                self.nodes[assignment.node_id - 1].run(link)
            }
            None => launch::launch(self.graph()),
        }
    }

    /// The app's graph. A connection without a maxwait of its own has the maxwait of the node
    /// that it leads to; a physical connection takes none.
    fn graph(self) -> Graph {
        let mut connections = self.connections;
        for connection in &mut connections {
            if connection.maxwait.is_none() && !connection.physical {
                connection.maxwait = self.nodes[connection.to.node_id - 1].maxwait.get();
            }
        }
        Graph {
            nodes: self.nodes.len(),
            connections,
        }
    }
}

/// Sets the options of the connection that `App::connect` just made.
pub struct ConnectionOptions<'a, T> {
    connection: &'a mut Connection,
    from: &'a OutputPort<T>,
    to: &'a InputPort<T>,
}

impl<T> ConnectionOptions<'_, T> {
    /// Deliver each value at its timestamp plus this delay.
    pub fn delay(self, delay: Time) -> Self {
        self.connection.delay = delay;
        self
    }

    /// Wait for the sender no longer than this on the wall clock: the receiver handles a
    /// timestamp once the sender can send nothing at or before it, or once the wall clock has
    /// reached the timestamp plus this maxwait, which is zero or more.
    ///
    /// A value is late when the receiver is at or past the timestamp that the value was sent
    /// for. The receiver handles it one microstep after its current timestamp, and the value
    /// keeps its own timestamp.
    pub fn maxwait(self, maxwait: Time) -> Self {
        self.connection.maxwait = Some(maxwait);
        self
    }

    /// Give each value a timestamp from the receiver's clock when it arrives; the receiver never
    /// waits for the sender. A physical connection takes no delay and no maxwait.
    pub fn physical(self) -> Self {
        self.connection.physical = true;
        self
    }

    /// Use this serializer for the connection.
    pub fn serializer(self, serializer: impl Serializer<T> + 'static) -> Self {
        let serializer: Rc<dyn Serializer<T>> = Rc::new(serializer);
        let name = serializer.name().to_string();
        // The output keeps what its other connections use; the input has only this connection.
        let (output, input) = (&self.from.channel.setting, &self.to.setting);
        output.serializers.add(name.clone(), serializer.clone());
        input.serializers.set(name, serializer);
        self
    }

    /// Use this transport for the connection.
    pub fn transport(self, transport: impl Transport + 'static) -> Self {
        let transport: Rc<dyn AnyTransport> = Rc::new(transport);
        let name = transport.name().to_string();
        let (output, input) = (&self.from.channel.setting, &self.to.setting);
        output.transports.add(name.clone(), transport.clone());
        input.transports.set(name, transport);
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::diagram::{DiagramTask, PortKind};
    use crate::serializer::tests::Decimal;
    use crate::time::MS;
    use crate::transport::Transport;
    use crate::transport::tests::Loopback;

    /// Create an app with a source and a sink node, and return their ports.
    fn pair() -> (
        App,
        CreatedNode<OutputPort<i64>>,
        CreatedNode<InputPort<i64>>,
    ) {
        let mut app = App::new();
        let out = app.create_node(|builder| builder.output());
        let input = app.create_node(|builder| builder.input());
        (app, out, input)
    }

    #[test]
    fn a_connection_records_its_ports() {
        let (mut app, out, input) = pair();
        app.connect(&out, &input);
        let connection = &app.connections[0];
        assert_eq!(connection.from.to_string(), "port 0 of node 1");
        assert_eq!(connection.to.to_string(), "port 0 of node 2");
        assert_eq!(connection.delay, Time::ZERO);
        assert_eq!(connection.maxwait, None);
        assert!(!connection.physical);
    }

    /// A node whose fields only give its ports their names.
    #[allow(dead_code)]
    #[derive(Ports)]
    struct Camera {
        node: Node,
        image: OutputPort<i64>,
        shutter: crate::app::Action<()>,
        exposure: InputPort<i64>,
    }

    #[node]
    impl Camera {
        #[task]
        async fn capture(self: Rc<Self>) {}

        #[reaction(exposure, shutter)]
        fn expose(&self) {}
    }

    /// The name and the kind of each port that a diagram shows of the app's second node.
    fn shown_ports(app: &App) -> Vec<(&str, PortKind)> {
        let ports = app.nodes[1].diagram.ports.iter();
        ports.map(|(name, kind)| (name.as_str(), *kind)).collect()
    }

    #[test]
    fn a_diagram_names_a_node_after_its_type_and_its_tasks_and_ports_after_methods_and_fields() {
        let mut app = App::new();
        let constructor = |builder: &mut Builder| {
            // The ports are added in another order than the fields are declared in.
            let exposure = builder.input();
            Camera {
                node: builder.node(),
                image: builder.output(),
                shutter: builder.action(),
                exposure,
            }
        };
        app.create_node(|builder| builder.output::<i64>());
        app.create_node(constructor);
        let camera = &app.nodes[1].diagram;
        assert_eq!(camera.name, "Camera");
        // A task has no triggers; a reaction has the positions of the ports that trigger it.
        let tasks = [("capture", None), ("expose", Some(vec![0, 2]))];
        let tasks = tasks.map(|(name, triggers)| DiagramTask {
            name: name.to_string(),
            triggers,
        });
        assert_eq!(camera.tasks, tasks);
        // A port has the name of the field that holds it, at the position it was added at.
        let ports = [
            ("exposure", PortKind::Input),
            ("image", PortKind::Output),
            ("shutter", PortKind::Action),
        ];
        assert_eq!(shown_ports(&app), ports);
    }

    #[test]
    fn a_port_that_no_field_holds_is_shown_by_its_position() {
        let (app, _, _) = pair();
        assert_eq!(shown_ports(&app), [("0", PortKind::Input)]);
    }

    #[test]
    fn one_output_may_feed_several_inputs() {
        let (mut app, out, input) = pair();
        let other = app.create_node(|builder| builder.input::<i64>());
        app.connect(&out, &input);
        app.connect(&out, &other).delay(10 * MS);
        assert_eq!(app.connections.len(), 2);
        assert_eq!(app.connections[1].delay, 10 * MS);
    }

    #[test]
    fn a_connection_has_the_maxwait_and_the_delay_it_was_given() {
        let (mut app, out, input) = pair();
        app.connect(&out, &input).maxwait(5 * MS).delay(10 * MS);
        assert_eq!(app.connections[0].maxwait, Some(5 * MS));
        assert_eq!(app.connections[0].delay, 10 * MS);
    }

    #[test]
    fn a_connection_without_a_maxwait_takes_that_of_the_node_it_leads_to() {
        let (mut app, out, input) = pair();
        let input = input.maxwait(5 * MS);
        app.connect(&out, &input);
        assert_eq!(app.graph().connections[0].maxwait, Some(5 * MS));
    }

    #[test]
    fn a_connection_with_a_maxwait_keeps_it_when_its_node_has_another() {
        let (mut app, out, input) = pair();
        let input = input.maxwait(5 * MS);
        app.connect(&out, &input).maxwait(Time::ZERO);
        assert_eq!(app.graph().connections[0].maxwait, Some(Time::ZERO));
    }

    #[test]
    fn a_connection_does_not_take_the_maxwait_of_the_node_it_comes_from() {
        let (mut app, out, input) = pair();
        let out = out.maxwait(5 * MS);
        app.connect(&out, &input);
        assert_eq!(app.graph().connections[0].maxwait, None);
    }

    #[test]
    fn a_physical_connection_does_not_take_the_maxwait_of_its_node() {
        let (mut app, out, input) = pair();
        let input = input.maxwait(5 * MS);
        app.connect(&out, &input).physical();
        assert_eq!(app.graph().connections[0].maxwait, None);
    }

    #[test]
    fn a_connection_is_physical_only_if_asked() {
        let (mut app, out, input) = pair();
        let other = app.create_node(|builder| builder.input::<i64>());
        app.connect(&out, &input).physical();
        app.connect(&out, &other);
        assert!(app.connections[0].physical && !app.connections[1].physical);
    }

    #[test]
    fn a_connection_hands_its_serializer_and_transport_to_both_ports() {
        let (mut app, out, input) = pair();
        app.connect(&out, &input)
            .serializer(Decimal)
            .transport(Loopback);
        let (decimal, loopback) = (Decimal.name(), Transport::name(&Loopback));
        // The output keeps its defaults for other connections; the input has only this one.
        let output = out.channel.setting.describe();
        assert_eq!(output.serializers, ["bincode", decimal]);
        assert_eq!(output.transports, ["tcp", loopback]);
        assert_eq!(input.setting.serializers.names(), [decimal]);
        assert_eq!(input.setting.transports.names(), [loopback]);
    }
}
