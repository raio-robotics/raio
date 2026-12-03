---
sidebar_position: 3
---

# Command line

The `raio` command inspects and controls Raio apps, whether their nodes are written in Rust or in Python. `pip install raio-py` installs it, as does `cargo install raio-cli`. `python -m raio` runs the same command.

| Command | What it does |
| --- | --- |
| `raio graph app.py` | Print the nodes, ports, tasks, reactions and connections of an app, without launching it. |
| `raio graph app.py -o app.svg` | Draw the app's [diagram](../tutorial/diagram.md). |
| `raio graph app.py --json` | Print the app's description as JSON. |
| `raio ps` | List the apps that run on this machine: the launcher's process id, the number of nodes, the uptime and the command. |
| `raio graph <pid>` | Describe a running app. |
| `raio stop <pid>` | Request the same coordinated shutdown as Ctrl+C. Wait for the launcher to confirm that every node has exited. |

`raio graph` takes a Python file, a program such as a Rust app's binary, or the process id of a running app. When given a file or executable, it runs that code until the app describes itself. Use code you trust. Pass arguments to the program after `--`.

```bash
raio graph target/release/my_app -- --config robot.yaml
```

```text
Camera (node 1)
  output   frame
  task     capture
Detector (node 2)
  input    frame
  reaction detect <- frame
connections
  Camera.frame -> Detector.frame after 5ms
```

## How apps answer

The command reads only what apps publish; it never connects to their ports.

- **Description.** When the variable `RAIO_DESCRIBE` names a file, `App::run` in Rust and `raio.run` in Python write the app's description to it and return without launching any node. The program runs as usual up to that call.
- **Registry.** While an app runs, its launcher keeps a file named after its process id in `$XDG_RUNTIME_DIR/raio/apps`, or in `raio-<uid>/apps` in the temporary directory. The file holds the command, node process IDs, coordinator address, app description, and the launcher's private shutdown socket. The launcher removes the file after it reaps its nodes. `raio ps` prunes stale entries. To override the location, set `RAIO_RUNTIME_DIR` to a private directory owned by your user.

Both are JSON with a `schema` number. The command refuses files of a schema it does not know.
