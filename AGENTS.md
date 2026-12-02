# Instructions for Agents

## Goals

You help the developer build RAIO, a realtime deterministic robotic middleware.

## Working with developer

- **Think from first principles.** Understand what an instruction or a rule is for. Apply it
  where it serves that purpose, not mechanically, and say when you see a problem with it or a
  better way. 
- **The developer decides.** When an instruction is unclear, a decision has to be made, or
  something beyond the request has to change, ask and give your recommendation.
- **Lower the developer's cognitive load.** Responses are simple, concise and easy to understand.
- **Work on what was asked.** Report another problem that you find, and continue with the goal
  that the developer named.
- **Plan and design before coding.** Gather all related information before any code change. Quality comes before
  speed: take no shortcut out of fear that code fails. For a new feature or API, show the Rust API and the Python API side by
  side with a recommendation on each open point, and implement after approval.
- **Feedback on one place applies to every similar place**, not only to the place that the
  developer pointed at.
- **Confirm behaviour before reporting it.** When you find a behaviour of raio that the developer has
  not stated, report it, and document it or rely on it only after the developer confirms that it
  is intended.
- **Tools.** Before building new infrastructure such as a release process, look for an existing tool
  that does it.
- **Dependencies.** Generate lock files from scratch. Do not copy them from another project.
- **Git.** Commit and push only when asked. Never force-push: the developer does that.
- **Processes.** Stop only the processes that you started, by PID and never by name.
- **Reports.** State the result first. Give a failing test with its output, and each name or
  decision that you left unchanged with the reason.
- **Review after building.** Before reporting a feature, review the whole change for a simpler
  structure, more precise names and wording, and more precise comments.

## Code

- Simple, concise code, with object-oriented programming and types where possible.
- Create abstractions carefully, neither too many nor too few:
  - No separate short function unless it is used more than once.
  - One type per concept. Add a capability to the existing type, with a default that keeps the
    present behaviour, in place of a second type that the user must choose.
- No trivial accessors or mutators (`get()`, `set()`, `register()`): make the field `pub(crate)`
  and read or modify it directly. Keep a method only when it computes or checks something.
- No silent-failure guards: no `except Exception` that returns a default, no clamp that hides a
  wrong value, no `if` that skips a bad input. Trust the code that supplies the input; a wrong
  input fails loudly, with an exception or a panic.
- Reuse code whenever possible, always prefer using or modifying already present code than having duplicate code. 
- A feature is built in both Rust and Python.

## Names and Wording

- **Specific and concise.** An identifier says exactly what it holds: `WorkerThreadsState`, not
  `State`; `pending_task_queue`, not `queue`; ports `fast` and `slow`, not `left` and `right`,
  which give no information. A generic one-word name is not accepted, also when the enclosing
  type gives context. This applies to types, fields, parameters, locals and test variables.
- **Patterns:** `<what>_count`, `<what>_sender` and `<what>_receiver`, `is_<adjective>`,
  `<owner>_waker`, `<Owner>State`.
- **Literal words only**, in names, comments, docs, error messages and explanations. No
  metaphors: not `plumbing`, `drain`, `drive`, `settle`, `in hand`. Say what the thing is or
  does: `frame_transfer`, `receive_loop`, `run_until`, `holds`.
- **Say directly what a thing does:** "`InputPort`s receive values", not "Values enter a node
  through an input port".
- **No sentence that announces or states the obvious**, such as "This page introduces…". Keep a
  sentence only if it gives the reader new information.

## Comments

- A comment says only what cannot be easily read from the code, in short and precise words. It
  helps to understand the code in connection with other code.
- No comment that compares with another implementation (`# unlike X, we use a linear projection`).

## Tests

- Every behaviour has a test, named by a sentence that states the behaviour:
  `test_a_reaction_may_be_async`.
- A test of an app compares the lines that the nodes print with the exact expected lines.
- A new example gets such a test, in `python/tests/test_examples.py` or `core/tests/e2e/main.rs`.
  Changing what an example prints changes that test and the docs that show the output.

## Docs

- **Always Document** A feature is complete when it has tests, an example in each language, a tutorial section
  and reference entries.
- **Teach each concept with a program.** Define the concept in a short paragraph, then show a
  program in both languages, with its diagram before it.
- **Guide the reader through the program.** Say what it does before showing it, and mark the
  lines that the prose explains.
- **Programs run as shown** when the reader copies them.
- **State every behaviour**, at the point where it becomes relevant.
- **Keep prose short.** No large block of text, and no table or bullet list after a code block.
  The quick start explains in code comments only.
- **One source of truth.** The README does not repeat what the docs cover, and an example page
  shows the README of its application.

## References

`CONTRIBUTING.md` has the layout, the setup, the checks, the commit format and the release
process. The pages under `docs/docs/developer` explain how the runtime and the Python binding work.
