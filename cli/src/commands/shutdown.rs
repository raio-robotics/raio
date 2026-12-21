//! `raio shutdown`: shut a running app down as ^C would, and wait until it has ended.

use std::path::Path;
use std::time::Duration;

use super::select_app;
use crate::Result;

#[derive(clap::Args, Debug)]
pub(crate) struct Args {
    /// The app's id as `raio ps` lists it, the start of the id, or its process id.
    #[arg(value_name = "APP")]
    app_name: Option<String>,
    /// How long to wait for the app to end, in seconds.
    #[arg(long = "timeout", value_name = "TIMEOUT", default_value_t = 10.0)]
    timeout_seconds: f64,
}

pub(crate) fn run(args: Args, endpoint_socket: Option<&Path>) -> Result<()> {
    let answer_timeout = Duration::try_from_secs_f64(args.timeout_seconds)
        .map_err(|_| "timeout must be a finite, nonnegative number of seconds".to_string())?;
    let running_app = select_app(args.app_name.as_deref(), endpoint_socket)?;
    let app_id = &running_app.app_status.id;
    // The app answers once every node process has exited.
    raio::introspect::request(
        &running_app.socket_path,
        "POST",
        "/shutdown",
        Some(answer_timeout),
    )
    .map(|_| ())
    .map_err(|request_error| format!("cannot confirm that app {app_id} ended: {request_error}"))
}
