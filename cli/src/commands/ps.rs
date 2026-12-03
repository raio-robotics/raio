//! `raio ps`: the apps that run on this machine.

use std::time::{SystemTime, UNIX_EPOCH};

use raio::introspect::{AppEntry, Registry};

use crate::Result;
use crate::output::{print_json, print_table};

#[derive(clap::Args, Debug)]
pub(crate) struct Args {
    /// Print the registry entries as JSON.
    #[arg(long)]
    json: bool,
}

pub(crate) fn run(args: Args) -> Result<()> {
    let apps = Registry::default().list().map_err(|e| e.to_string())?;
    if args.json {
        return print_json(&apps);
    }
    let rows = apps.iter().map(|app| {
        let nodes = app.description.nodes.len().to_string();
        [
            app.pid.to_string(),
            nodes,
            uptime(app),
            app.command.join(" "),
        ]
    });
    print_table(["PID", "NODES", "UPTIME", "COMMAND"], rows)
}

/// How long an app has run, in the largest units that fit, such as `3h12m` or `42s`.
fn uptime(app: &AppEntry) -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let seconds = (now.as_millis() as u64).saturating_sub(app.started_ms) / 1000;
    match seconds {
        0..60 => format!("{seconds}s"),
        60..3600 => format!("{}m{}s", seconds / 60, seconds % 60),
        _ => format!("{}h{}m", seconds / 3600, seconds / 60 % 60),
    }
}
