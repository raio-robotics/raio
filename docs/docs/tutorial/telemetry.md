---
sidebar_position: 13
---

# Telemetry

<LanguageSelector />

A node is behind when its wall clock has passed the timestamp that it handles: it has a [lag](../concepts/time.md#lag). A **`Telemetry`** shows the lag of a node as a line in a live plot of the [Rerun](https://rerun.com) viewer.

`Telemetry` is a [plugin](../developer/plugins.md). It is in a package of its own, `raio_telemetry`, which is not yet on PyPI and crates.io. Until it is, Raio and `raio_telemetry` are installed together from the repository.

<Python>

```bash
git clone https://github.com/raio-robotics/raio
pip install ./raio/python ./raio/telemetry/python
```

pip builds both packages from source, which needs the [Rust toolchain](https://rustup.rs). `raio_telemetry` contains the Rerun SDK: its build takes some minutes and needs Rust 1.98 or later.

</Python>
<Rust>

```toml title="Cargo.toml"
[dependencies]
raio-rs = { git = "https://github.com/raio-robotics/raio" }
raio-telemetry-rs = { git = "https://github.com/raio-robotics/raio" }
```

`raio_telemetry` contains the Rerun SDK: its first build takes some minutes and needs Rust 1.98 or later.

</Rust>

## The Viewer

`Telemetry` sends to a Rerun viewer and never starts one: the viewer has to run when the app starts. Rerun asks for a viewer of the same version as its SDK, which is 0.47.0 in `raio_telemetry`. This installs the viewer and starts it:

```bash
pip install rerun-sdk==0.47.0
rerun
```

`rerun-sdk` 0.47.0 needs Python 3.10 or later. The viewer is a program of its own, so it can be in another Python environment than the app. Rerun describes [other ways to install the viewer](https://rerun.com/docs/getting-started/installing-viewer).

## Showing the Lag

<Python>

**`node.plugin(Telemetry())`** shows a node in the viewer on this machine. It is called before `raio.run`, and each node that is shown has a call of its own.

</Python>
<Rust>

**`node.plugin(Telemetry::new())`** shows a node in the viewer on this machine. `node` is what `app.create_node` returns. The call comes before `app.run`, and each node that is shown has a call of its own.

</Rust>

Below, `Camera` sends a frame every `10ms`, for 2.2 seconds. `Detector` works on every fiftieth frame for `35ms`, and three more frames arrive in that time.

![Diagram of telemetry.py](img/telemetry.svg)

<Python>

```python title="telemetry.py" {27-28}
import time
import raio
from raio import MS, InputPort, Node, OutputPort, reaction, task
from raio_telemetry import Telemetry

class Camera(Node):
    out = OutputPort[int]()

    @task
    async def capture(self):
        for frame in range(1, 221):
            await raio.wait(10 * MS)
            self.out.set(frame)

class Detector(Node):
    frame = InputPort[int]()

    @reaction(frame)
    def detect(self):
        frame = self.frame.value
        if frame % 50 == 0:
            time.sleep(0.035)
            print(f"frame {frame} at {raio.now()} took long")

camera, detector = Camera(), Detector()
raio.connect(camera.out, detector.frame)
camera.plugin(Telemetry())
detector.plugin(Telemetry())
raio.run(camera, detector)
```

```console
$ python telemetry.py
frame 50 at 500ms took long
frame 100 at 1s took long
frame 150 at 1500ms took long
frame 200 at 2s took long
```

</Python>
<Rust>

```rust title="src/main.rs" {61-62}
use raio::app::{App, Builder, InputPort, Node, OutputPort, Ports, node};
use raio::time::MS;
use raio_telemetry::Telemetry;
use std::thread;
use std::time::Duration;

#[derive(Ports)]
struct Camera {
    node: Node,
    out: OutputPort<u32>,
}

#[node]
impl Camera {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
            out: builder.output(),
        }
    }

    #[task]
    async fn capture(&self) {
        for frame in 1..=220 {
            self.node.wait(10 * MS).await;
            self.out.set(frame);
        }
    }
}

#[derive(Ports)]
struct Detector {
    node: Node,
    frame: InputPort<u32>,
}

#[node]
impl Detector {
    fn new(builder: &mut Builder) -> Self {
        Self {
            node: builder.node(),
            frame: builder.input(),
        }
    }

    #[reaction(frame)]
    fn detect(&self) {
        let frame = *self.frame.get().unwrap();
        if frame % 50 == 0 {
            thread::sleep(Duration::from_millis(35));
            println!("frame {frame} at {} took long", self.node.now());
        }
    }
}

fn main() {
    let mut app = App::new();
    let camera = app.create_node(Camera::new);
    let detector = app.create_node(Detector::new);
    app.connect(&camera.out, &detector.frame);
    camera.plugin(Telemetry::new());
    detector.plugin(Telemetry::new());
    app.run();
}
```

```console
$ cargo run
frame 50 at 500ms took long
frame 100 at 1s took long
frame 150 at 1500ms took long
frame 200 at 2s took long
```

</Rust>

While the app runs, the viewer draws this plot:

![The plot of the lag of Camera and Detector in the Rerun viewer](img/telemetry_plot.png)

The plot shows the lag in milliseconds against the timestamp. Each node is a line, named after the node and its number as the [diagram](diagram.md) shows them. A value reaches the viewer at most about 20 milliseconds after the node measured it.

The line of `Camera` stays near zero. `Detector` is behind after each long frame: its work on the frame of `500ms` ends when its wall clock is at `535ms`, so it moves to `510ms` with a lag of 25 milliseconds, to `520ms` with 15 and to `530ms` with 5, and it has caught up at `540ms`.

The plot has four peaks, one for each long frame.

The lag of a node at a timestamp is the time of its wall clock at the moment when it moves to the timestamp, minus the timestamp. The plugin measures it once for each timestamp that the node moves to, before a task handles the timestamp.

A node also moves to the timestamp at which an input closes and to the timestamp of its shutdown, and each has a value. A node starts at the timestamp zero and does not move to it, so zero has no value. Timestamps that differ only in their [microstep](../concepts/time.md#microsteps) are at the same place of the plot.

The nodes of one run are the lines of one plot. The viewer keeps a run as a recording, lists the recordings under the application `raio`, and shows the latest.

The plugin names the recording of a run after the address of the app's coordinator, whose port the system picks anew for each run. A run that gets the port of an earlier run that the viewer still has continues the recording of that run: the viewer then draws both runs in one plot.

Each run sends the layout of the plot to the viewer, which resets what the user changed in the layout.

## A Viewer on Another Machine

<Python>

**`Telemetry(viewer=address)`** sends to the viewer at `address`, which is a host and a port, as in `Telemetry(viewer="192.168.1.20:9876")`. Without it, the address is `127.0.0.1:9876`, where a viewer on this machine listens unless it got another port.

</Python>
<Rust>

**`Telemetry::new().viewer(address)`** sends to the viewer at `address`, which is a host and a port, as in `Telemetry::new().viewer("192.168.1.20:9876")`. Without it, the address is `127.0.0.1:9876`, where a viewer on this machine listens unless it got another port.

</Rust>

A viewer accepts connections from other machines only if it was started for that, with `rerun --bind 0.0.0.0`. The process of each node connects to the viewer by itself.

An address that is not a host with a port stops the node at its start:

<Python>

```console
ValueError: `viewer` is not the address of a viewer: invalid socket address
```

</Python>
<Rust>

```console
`viewer` is not the address of a viewer: invalid socket address
```

</Rust>

A host name that the lookup does not find does not stop the node. It counts as an address at which no viewer answers. The node waits for the lookup of a host name as long as the resolver of the system takes.

## No Delay for the Node

While its node runs, the plugin never makes it wait for the viewer or for the network. At each timestamp the node reads its wall clock and leaves the two times to a thread of the plugin, which sends what it has to the viewer every 20 milliseconds.

<Python>

In a measurement, this took a node 0.7 microseconds at each timestamp.

</Python>
<Rust>

In a measurement, this took a node 0.2 microseconds at each timestamp.

</Rust>

At most 4096 values wait for the thread. A value that finds as many waiting is dropped, so a node that measures faster than the thread sends has gaps in its line.

A node checks at its start whether a viewer answers at the address, and waits for the answer for at most one second. If none answers, the node says so on its standard error:

```console
raio_telemetry: no viewer answers at 127.0.0.1:9876, so the lag of Detector 2 is not shown
```

The node then has no line and runs as it does without the plugin. A viewer that starts later shows nothing of the node.

If the viewer ends during the run, the node runs on, and the values that it measures from then on are dropped. A viewer that starts again at the address does not get them.

A viewer that still runs but takes no values, such as one that hangs, does not make the node wait either. The values first wait in the memory of the node's process, up to a limit, and are dropped from then on. In a measurement at 100 values a second, the process grew by 16 MiB a minute for 12 minutes, by 187 MiB in all, and then stopped growing.

When the node ends, the plugin sends the values that are left, and waits for the viewer to take them for at most one second.

## Fast-Forward Mode

<Python>

In [fast-forward mode](../concepts/time.md#fast-forward) the wall clock does not pace a node, so there is no lag. An app that runs with `fast_forward=True` shows nothing, and its nodes do not connect to the viewer.

</Python>
<Rust>

In [fast-forward mode](../concepts/time.md#fast-forward) the wall clock does not pace a node, so there is no lag. A node in fast-forward mode shows nothing and does not connect to the viewer. The mode is that of one node: the other nodes of the app still have their lines.

</Rust>

## Recording and Replay

The lag is not an event of the node, so a [recording](recording.md) of a node with a `Telemetry` does not hold it. The plugin writes no file.

A replayed node with a `Telemetry` shows the lag of the replay. It handles the recorded timestamps and never waits for a sender, so its lag comes from its own work alone.

<Python>

## Rust Nodes

A [`RustNode`](rust-and-python.md) takes its plugins in its own program, with `node.plugin(Telemetry::new())` of the Rust API before `run_node`. Its line is in the plot of the app, beside the lines of the Python nodes. The line is named after the type of the node in the Rust program, which can differ from the name of the node in the diagram of the Python app.

</Python>
