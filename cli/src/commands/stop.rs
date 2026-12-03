//! `raio stop`: shut a running app down as ^C would.

use std::time::Duration;

use super::running_app;
use crate::Result;

#[derive(clap::Args, Debug)]
pub(crate) struct Args {
    /// The process id of the app, as `raio ps` lists it.
    pid: u32,
    /// How long to wait for the app to end, in seconds.
    #[arg(long, default_value_t = 10.0)]
    timeout: f64,
}

pub(crate) fn run(args: Args) -> Result<()> {
    let pid = args.pid;
    let timeout = Duration::try_from_secs_f64(args.timeout)
        .map_err(|_| "timeout must be a finite, nonnegative number of seconds".to_string())?;
    running_app(pid)?
        .stop(timeout)
        .map_err(|error| format!("cannot confirm shutdown of app {pid}: {error}"))
}
