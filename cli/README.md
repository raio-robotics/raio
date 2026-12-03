# raio-cli

The `raio` command inspects and controls [raio](https://github.com/raio-robotics/raio) apps,
whether their nodes are written in Rust or in Python.

```bash
raio graph app.py              # nodes, ports, tasks and connections of an app
raio graph app.py -o app.svg   # its diagram
raio ps                        # the apps that run on this machine
raio graph 4242 --json         # the description of a running app
raio stop 4242                 # shut a running app down, as ^C would
```

Install it with `cargo install raio-cli`. The `raio-py` package installs the same command.
