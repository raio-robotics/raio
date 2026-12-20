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

### Python

Run these in a virtual environment or a conda environment; `maturin develop` installs the package
into it.

```bash
cd python
pip install maturin pytest
maturin develop
python -m pytest tests/
```

`raio_record` is a Python package of its own, which needs `raio` in the same environment:

```bash
cd record/python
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

The hooks then run `cargo fmt`, format the changed files of the website with Prettier and check the
commit message on every commit, and run the Rust tests and the Python tests of both packages on
every push. The Prettier hook needs the packages of the website: run `yarn` in `docs` once.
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
  on Linux and macOS.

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

`raio_record` is not published yet: its users install it from the repository. release-please
already keeps its version, its dependency on `raio-rs` and its pin of `raio-py` in step with the
release. Publishing it still needs:

- the crate `raio-record-rs` on crates.io, with the repository as its trusted publisher, and
  `raio-record-rs` after `raio-rs` in the loop of the Release workflow that publishes the crates;
- the project `raio-record-py` on PyPI, with the repository as its trusted publisher;
- jobs in `wheels.yml` that build and test the wheels and the source distribution of
  `record/python`, as they do for `python`, so that the Release workflow publishes them with
  the wheels of `raio-py`;
- the install commands of the registries in `docs/docs/tutorial/recording.md`, in place of the
  install from the repository.
