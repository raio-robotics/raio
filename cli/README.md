# raio-cli

The `raio` command inspects and controls running [raio](https://github.com/raio-robotics/raio)
apps, whether their nodes are written in Rust or in Python.

```bash
raio ps                         # the apps that run on this machine, with their ids
raio graph 3f9a                 # the nodes, ports, tasks and connections of a running app
raio graph 3f9a -o app.svg      # its diagram
raio graph 3f9a --json          # its description as JSON
raio shutdown 3f9a              # shut it down, as ^C would, and wait until it has ended
```

Each running app answers a small HTTP API on a Unix socket of its own; `--endpoint <socket>`
asks one directly. Install the command with `cargo install raio-cli`. The `raio-py` package
installs the same command.
