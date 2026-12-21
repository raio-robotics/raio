use crate::{connection, coordinate};
use raio::app::{Builder, InputPort, Node, OutputPort, Ports, create_node, node, run_node_as};
use raio::coordinator::Connection;
use raio::time::{MS, Time};
use std::cell::RefCell;
use std::rc::Rc;

/// Sends a count to `Pong` each millisecond and goes on without the reply, which is therefore
/// late. Forwards each count and each reply.
#[derive(Ports)]
struct Ping {
    node: Node,
    reply: InputPort<i64>,
    out: OutputPort<i64>,
    forwarded: OutputPort<i64>,
    /// Each reply, the timestamp that it was sent for, and the timestamp at which it was handled.
    replies: Rc<RefCell<Vec<(i64, Time, Time)>>>,
}

#[node]
impl Ping {
    #[task]
    async fn start(&self) {
        for count in 0..2 {
            self.node.wait(1 * MS).await;
            self.out.set(count);
            self.forwarded.set(count);
            let (reply, sent_for) = self.reply.wait().await.unwrap();
            self.replies
                .borrow_mut()
                .push((*reply, sent_for, self.node.now()));
            self.forwarded.set(*reply);
        }
    }
}

/// Replies to each count with the count plus 10, at the timestamp of the count.
#[derive(Ports)]
struct Pong {
    count: InputPort<i64>,
    out: OutputPort<i64>,
}

#[node]
impl Pong {
    #[reaction(count)]
    fn start(&self) {
        self.out.set(*self.count.get().unwrap() + 10);
    }
}

#[derive(Ports)]
struct Sink {
    input: InputPort<i64>,
    /// Each value and its timestamp.
    received: Rc<RefCell<Vec<(i64, Time)>>>,
}

#[node]
impl Sink {
    #[task]
    async fn start(&self) {
        while let Some((value, timestamp)) = self.input.wait().await {
            self.received.borrow_mut().push((*value, timestamp));
        }
    }
}

#[test]
fn a_node_forwards_late_values_over_a_connection_with_a_delay() {
    // Ping is node 1 with the ports `reply`, `out` and `forwarded`; Pong is node 2 and the
    // sink is node 3.
    let connections = vec![
        connection((1, 1), (2, 0)),
        // Ping never waits for Pong, so the loop needs no delay.
        Connection {
            maxwait: Some(Time::ZERO),
            ..connection((2, 1), (1, 0))
        },
        Connection {
            delay: 10 * MS,
            ..connection((1, 2), (3, 0))
        },
    ];
    let (coordinator, _, assign) = coordinate(3, connections);

    let assignment = assign(1);
    let ping = std::thread::spawn(move || {
        let replies = Rc::new(RefCell::new(Vec::new()));
        let log = replies.clone();
        let constructor = move |builder: &mut Builder| Ping {
            node: builder.node(),
            reply: builder.input(),
            out: builder.output(),
            forwarded: builder.output(),
            replies: log,
        };
        run_node_as(assignment, create_node(constructor));
        replies.take()
    });
    let assignment = assign(2);
    let pong = std::thread::spawn(move || {
        let constructor = |builder: &mut Builder| Pong {
            count: builder.input(),
            out: builder.output(),
        };
        run_node_as(assignment, create_node(constructor));
    });
    let assignment = assign(3);
    let sink = std::thread::spawn(move || {
        let received = Rc::new(RefCell::new(Vec::new()));
        let log = received.clone();
        let constructor = move |builder: &mut Builder| Sink {
            input: builder.input(),
            received: log,
        };
        run_node_as(assignment, create_node(constructor));
        received.take()
    });

    assert_eq!(coordinator.join().unwrap(), Ok(()));
    pong.join().unwrap();
    // Ping handles each reply one microstep after the timestamp that the reply was sent for.
    let (first_tick, second_tick) = (1 * MS, 2 * MS);
    assert_eq!(
        ping.join().unwrap(),
        [
            (10, first_tick, first_tick.next_microstep()),
            (11, second_tick, second_tick.next_microstep()),
        ]
    );
    // The delay keeps the microstep, so a count and its reply arrive at two timestamps.
    assert_eq!(
        sink.join().unwrap(),
        [
            (0, 11 * MS),
            (10, (11 * MS).next_microstep()),
            (1, 12 * MS),
            (11, (12 * MS).next_microstep()),
        ]
    );
}
