//! `raio ps`: the apps that run on this machine.

use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use raio::introspect::{AppStatus, RunningApp};

use super::running_apps;
use crate::Result;
use crate::output::{print_json, print_table};

#[derive(clap::Args, Debug)]
pub(crate) struct Args {
    /// Print what each app answers, as JSON.
    #[arg(long = "json")]
    is_json: bool,
}

pub(crate) fn run(args: Args, endpoint_socket: Option<&Path>) -> Result<()> {
    let listed_apps = match endpoint_socket {
        Some(socket_path) => vec![RunningApp::at(socket_path).map_err(|request_error| {
            format!(
                "no app answers at {}: {request_error}",
                socket_path.display()
            )
        })?],
        None => running_apps()?,
    };
    let app_statuses: Vec<&AppStatus> = (listed_apps.iter())
        .map(|running_app| &running_app.app_status)
        .collect();
    if args.is_json {
        return print_json(&app_statuses);
    }
    let table_rows = app_statuses.iter().map(|app_status| {
        [
            app_status.id.clone(),
            app_status.pid.to_string(),
            app_status.nodes.len().to_string(),
            uptime(app_status),
            app_status.command.join(" "),
        ]
    });
    print_table(["ID", "PID", "NODES", "UPTIME", "COMMAND"], table_rows)
}

/// How long an app has run, in the largest units that fit, such as `3h12m` or `42s`.
fn uptime(app_status: &AppStatus) -> String {
    let since_epoch = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("the clock is after 1970");
    let run_seconds = (since_epoch.as_millis() as u64).saturating_sub(app_status.started_ms) / 1000;
    match run_seconds {
        0..60 => format!("{run_seconds}s"),
        60..3600 => format!("{}m{}s", run_seconds / 60, run_seconds % 60),
        _ => format!("{}h{}m", run_seconds / 3600, run_seconds / 60 % 60),
    }
}
