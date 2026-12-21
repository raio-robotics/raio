---
sidebar_position: 3
---

# Command line

The `raio` command inspects and controls running Raio apps, whether their nodes are written in Rust or in Python. `pip install raio-py` installs it, as does `cargo install raio-cli`. `python -m raio` runs the same command.

| Command                       | What it does                                                                                                                      |
| ----------------------------- | --------------------------------------------------------------------------------------------------------------------------------- |
| `raio ps`                     | List the apps that run on this machine: the app's id, the launcher's process id, the number of nodes, the uptime and the command. |
| `raio graph <app>`            | Print the nodes, ports, tasks, reactions and connections of a running app.                                                        |
| `raio graph <app> -o app.svg` | Draw the app's [diagram](../tutorial/diagram.md).                                                                                 |
| `raio graph <app> --json`     | Print the app's description as JSON.                                                                                              |
| `raio shutdown <app>`         | Request the same coordinated shutdown as Ctrl+C, and wait until every node process has exited.                                    |

`<app>` is the id that `raio ps` lists, the start of it, or the launcher's process id. With `--endpoint <socket>`, a command asks the app that answers on that socket instead.

```text
$ raio ps
ID            PID    NODES  UPTIME  COMMAND
3f9a1c22b8e0  41207  2      12s     python pipeline.py
$ raio graph 3f9a
Camera (node 1)
  output   frame
  task     capture
Detector (node 2)
  input    frame
  reaction detect <- frame
connections
  Camera.frame -> Detector.frame after 5ms
```

To draw an app without running it, call `app.diagram(path)` in Rust or `raio.diagram(path, *nodes)` in Python.

## How apps answer

While an app runs, its launcher serves a small HTTP API on a Unix socket of its own, `<id>.sock` in `$XDG_RUNTIME_DIR/raio/apps`, or in `raio-<uid>/apps` in the temporary directory. To override the location, set `RAIO_RUNTIME_DIR` to a
private directory owned by your user.

| Request          | Answer                                                                                                                                                          |
| ---------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `GET /app`       | The app's id, launcher process id, command, start time, coordinator address, and each node's name, process id and state (`running`, or `exited` with its code). |
| `GET /graph`     | The app's description: its nodes with their ports, tasks and reactions, and its connections.                                                                    |
| `POST /shutdown` | Shuts the app down as Ctrl+C does, and answers once every node process has exited.                                                                              |

Answers are JSON with a `schema` number, and the command refuses a schema it does not know. Any HTTP client can ask too:

```bash
curl --unix-socket "$XDG_RUNTIME_DIR/raio/apps/3f9a1c22b8e0.sock" http://raio/app
```

`raio ps` lists the apps by listing the sockets. The socket of an app that ended without removing it refuses connections, and `raio ps` removes it. Every app gets a new id, so no app ever answers on another's socket.
