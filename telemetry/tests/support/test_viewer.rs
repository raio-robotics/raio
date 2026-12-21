//! Stands in for the Rerun viewer in the tests of both languages: receives with Rerun's own
//! server what a `Telemetry` sends, and prints it.
//!
//! The first line is the address at which the program listens. Then comes a line for each
//! recording that a node names, for each view of a layout and each layout that a node makes
//! active, for the name of each line and for each value of a line. Once its standard input has
//! ended, the program prints what it received until then and exits.

use std::io::Read;
use std::thread;

use raio::time::Time;
use re_log_channel::DataSourceMessage;
use rerun::RecordingStreamBuilder;
use rerun::external::re_relay_server::{
    IfPortInUse, ServerListener, ServerOptions, shutdown, spawn_with_recv,
};
use rerun::log::{Chunk, LogMsg};

/// The application of the recording that the program sends to itself. The server passes every
/// message on in the order in which it received them, so all that came before has been printed
/// when this recording arrives.
const END_APPLICATION_ID: &str = "test_viewer_end";

fn main() {
    let server_runtime = tokio::runtime::Runtime::new().unwrap();
    let _server_runtime = server_runtime.enter();
    let any_port = "127.0.0.1:0".parse().unwrap();
    let listener = ServerListener::bind(any_port, IfPortInUse::Fail).unwrap();
    let address = listener.local_addr();
    let (message_receiver, _server) =
        spawn_with_recv(listener, ServerOptions::default(), shutdown::never());
    println!("{address}");

    thread::spawn(move || {
        std::io::stdin().read_to_end(&mut Vec::new()).unwrap();
        let end = RecordingStreamBuilder::new(END_APPLICATION_ID);
        let end = end.connect_grpc_opts(format!("rerun+http://{address}/relay"));
        // Dropping the recording sends it. The program exits when its first message arrives.
        drop(end.unwrap());
    });

    loop {
        let message = message_receiver.recv().unwrap();
        let Some(DataSourceMessage::LogMsg(message)) = message.into_data() else {
            continue;
        };
        match message {
            LogMsg::SetStoreInfo(store) => {
                let store_id = store.info.store_id;
                let application_id = store_id.application_id();
                if application_id.as_str() == END_APPLICATION_ID {
                    return;
                }
                if store_id.is_recording() {
                    println!("recording {} of {application_id}", store_id.recording_id());
                }
            }
            LogMsg::ArrowMsg(_, chunk) => print_chunk(&Chunk::from_arrow_msg(&chunk).unwrap()),
            LogMsg::BlueprintActivationCommand(layout) => {
                let (is_active, is_default) = (layout.make_active, layout.make_default);
                println!("layout made active: {is_active}, default: {is_default}");
            }
        }
    }
}

/// Print what a chunk has of a view, of the name of a line and of the values of a line.
fn print_chunk(chunk: &Chunk) {
    let entity_path = chunk.entity_path();
    let texts = |component: &'static str| chunk.iter_slices::<String>(component.into()).flatten();

    let view_names = texts("ViewBlueprint:display_name");
    let view_origins = texts("ViewBlueprint:space_origin");
    let views = texts("ViewBlueprint:class_identifier").zip(view_names.zip(view_origins));
    for (class, (name, origin)) in views {
        println!("view {class} named {name} of {origin}");
    }
    for line_name in texts("SeriesLines:names") {
        println!("line {entity_path} named {line_name}");
    }
    for (timeline, times) in chunk.timelines() {
        let values = chunk.iter_slices::<f64>("Scalars:scalars".into()).flatten();
        for (time, value) in times.times_raw().iter().zip(values) {
            println!("{entity_path} at {timeline} {}: {value}", Time::new(*time));
        }
    }
}
