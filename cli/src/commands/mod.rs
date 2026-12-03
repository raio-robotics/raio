//! One module per command, each with the `Args` it takes and the `run` that carries it out.

pub(crate) mod graph;
pub(crate) mod ps;
pub(crate) mod stop;

use raio::introspect::{AppEntry, Registry};

use crate::Result;

/// The registry entry of a running app.
fn running_app(pid: u32) -> Result<AppEntry> {
    match Registry::default().find(pid) {
        Ok(Some(app)) => Ok(app),
        Ok(None) => Err(format!("no running raio app has process id {pid}")),
        Err(error) => Err(format!("cannot read the entry of app {pid}: {error}")),
    }
}
