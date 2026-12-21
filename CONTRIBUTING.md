# Contributing to RAIO

## Layout

```
core/src
  app/           what a node program is written with: App, ports, actions, reactions, connections
  node/          the scheduler that orders the events of one node by timestamp
  coordinator/   the graph of an app; wires its nodes at startup and shuts them down
  diagram/       draws an app in the style of Lingua Franca
  messages.rs    what crosses process boundaries
  serializer/    converting port values to and from bytes
  transport/     carrying bytes between processes
  runtime/       the single-threaded executor under each node
  driver/        its I/O and timers
  worker_threads.rs  the threads of a process that run spawned futures
  plugin.rs      the hooks at which a plugin observes or supplies the events of a node
core/macros     the `Ports` derive macro and the `#[node]` attribute, a separate crate as Rust requires
python
  src/           the Rust half of the binding: Python coroutines run as raio tasks or on worker threads
  python/raio/   the Python half: Node, ports, connect, run
record           raio_record, the plugin that records and replays a node; it depends on raio
  src/           the crate raio-record-rs: Recorder, Replayer and the recording file
  python/        the Python package raio-record-py: the same Rust code in two raio.Plugin classes
telemetry        raio_telemetry, the plugin that shows the lag of a node in the Rerun viewer; it
                 depends on raio and, alone in the repository, on Rerun. A Cargo workspace of its
                 own with its own Cargo.lock, so that raio's workspace does not contain Rerun
  src/           the crate raio-telemetry-rs: Telemetry and the line of a node in the viewer
  python/        the Python package raio-telemetry-py: the same Rust code in a raio.Plugin class
  tests/support/ the program that stands in for the viewer in the tests of both languages
docs             the website, built with Docusaurus
```

## Setup

RAIO builds on Linux and macOS. You need a stable Rust toolchain, Python 3.9 or later, and
[maturin](https://www.maturin.rs), which builds the Python packages.

### Rust

```bash
cargo build
cargo test --all
```

`cargo test --all` also runs the tests of `raio-record-rs`; `cargo test -p raio-record-rs` runs
only those.

`telemetry` is a workspace of its own, so the commands above do not see it. Its commands run in
its folder, or take its manifest:

```bash
cargo fmt --all --manifest-path telemetry/Cargo.toml
cargo test --manifest-path telemetry/Cargo.toml
```

Its first build compiles Rerun, which takes some minutes and needs Rust 1.98 or later.

`telemetry/Cargo.lock` also holds the dependencies of `core`, `core/macros` and `record`. After a
change of those, run the second command, which updates it, and commit it with the change:
otherwise the `telemetry` job of CI fails, because it runs with `--locked`.

### Python

Run these in a virtual environment or a conda environment; `maturin develop` installs the package
into it.

```bash
cd python
pip install maturin pytest
maturin develop
python -m pytest tests/
```

`raio_record` and `raio_telemetry` are Python packages of their own, which need `raio` in the same
environment. The tests of `raio_telemetry` also use `raio_record`, and the program that
`cargo test` builds in `telemetry`:

```bash
cd record/python
maturin develop
python -m pytest tests/
cd ../../telemetry/python
maturin develop
python -m pytest tests/
```

### Website

```bash
cd docs
yarn
yarn start
```

## Checks before a commit and a push

```bash
pip install pre-commit
pre-commit install
```

The hooks then run `cargo fmt` in both workspaces, format the changed files of the website with
Prettier and check the commit message on every commit, and run the Rust tests of both workspaces
and the Python tests of the three packages on every push. The Prettier hook needs the packages of
the website: run `yarn` in `docs` once.
`pre-commit run --all-files` runs the commit hooks by hand.

## Commits and pull requests

- Commit messages follow [Conventional Commits](https://www.conventionalcommits.org), such as
  `feat: tcp transport` or `fix(py): shutdown order`. The type decides the next version: `fix` is
  a patch, `feat` a minor version, and `feat!` a breaking change.
- A pull request is squashed into one commit named by its title, so the title follows the same
  format. A check on the pull request enforces it.
- Start each pull request from a new branch off `main`. A branch whose pull request was
  squash-merged no longer shares history with `main`.
- CI runs `cargo fmt --check`, the Rust tests, and the Python tests of `raio` and of `raio_record`
  on Linux and macOS. A job of its own does the same for `raio_telemetry`, so that only this job
  builds Rerun.

## Release

`raio.__version__` (Python) and `raio::VERSION` (Rust) report the version. A build from a git
checkout appends its commit hash, such as `0.2.0+abc1234`; a published package reports `0.2.0`.

Releases are made on GitHub with [release-please](https://github.com/googleapis/release-please):

1. On every push to `main`, release-please opens or updates a release pull request. It bumps
   the version and writes `CHANGELOG.md` from the conventional commit messages: `fix` bumps the
   patch version, `feat` the minor version, and a breaking change (`feat!`) the minor version
   until 1.0.0 and the major version after. To choose the version yourself, push a commit whose
   message ends with the line `Release-As: 1.0.0`.
2. The pull request runs the tests and builds and tests every wheel. Merge it to release;
   release-please then tags the commit `v<version>` and creates the GitHub release.
3. The **Release** workflow runs the same checks on `main` in the `release` environment, which
   can require the approval of a member of the Admin team. It then publishes `raio-macros` and
   `raio-rs` to crates.io and the wheels of `raio-py` to PyPI.

`raio_record` and `raio_telemetry` are not published yet: their users install them from the
repository. release-please already keeps their versions, their dependencies on `raio-rs` and
their pins of `raio-py` in step with the release. Publishing them still needs, for `record` and
for `telemetry`:

- the crate (`raio-record-rs`, `raio-telemetry-rs`) on crates.io, with the repository as its
  trusted publisher, and the crate after `raio-rs` in the loop of the Release workflow that
  publishes the crates. `raio-telemetry-rs` is published from `telemetry`, its own workspace;
- the project (`raio-record-py`, `raio-telemetry-py`) on PyPI, with the repository as its trusted
  publisher;
- jobs in `wheels.yml` that build and test the wheels and the source distribution of its `python`
  directory, as they do for `python`, so that the Release workflow publishes them with the wheels
  of `raio-py`;
- the install commands of the registries in its tutorial page (`docs/docs/tutorial/recording.md`,
  `docs/docs/tutorial/telemetry.md`), in place of the install from the repository;
- for `raio-telemetry-py`, a readme inside `telemetry`: maturin takes none from outside the
  workspace of a package, so the package has no `readme` now.
