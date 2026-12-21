//! One module per command, each with the `Args` it takes and the `run` that carries it out.

pub(crate) mod graph;
pub(crate) mod ps;
pub(crate) mod shutdown;

use std::path::Path;

use raio::introspect::{RunningApp, list_apps};

use crate::Result;

/// The apps that answer in the runtime directory, oldest first. Each app that accepts a
/// connection but does not answer is named in a warning.
fn running_apps() -> Result<Vec<RunningApp>> {
    let app_listing =
        list_apps().map_err(|list_error| format!("cannot list the running apps: {list_error}"))?;
    for unanswered_app in &app_listing.unanswered_apps {
        eprintln!(
            "raio: the app at {} does not answer: {}",
            unanswered_app.socket_path.display(),
            unanswered_app.request_error
        );
    }
    Ok(app_listing.running_apps)
}

/// The running app that a command names: the app at `--endpoint`, or the one whose id, the
/// start of its id, or launcher's process id is `app_name`.
fn select_app(app_name: Option<&str>, endpoint_socket: Option<&Path>) -> Result<RunningApp> {
    if let Some(socket_path) = endpoint_socket {
        return RunningApp::at(socket_path).map_err(|request_error| {
            format!(
                "no app answers at {}: {request_error}",
                socket_path.display()
            )
        });
    }
    let app_name =
        app_name.ok_or("name an app, by the id that `raio ps` lists, or give --endpoint")?;
    let mut matching_apps: Vec<RunningApp> = (running_apps()?.into_iter())
        .filter(|running_app| {
            let app_status = &running_app.app_status;
            app_status.id.starts_with(app_name) || app_status.pid.to_string() == app_name
        })
        .collect();
    match matching_apps.len() {
        0 => Err(format!("no running raio app matches {app_name}")),
        1 => Ok(matching_apps.remove(0)),
        _ => {
            let matching_ids: Vec<_> = (matching_apps.iter())
                .map(|running_app| running_app.app_status.id.as_str())
                .collect();
            Err(format!(
                "{app_name} matches several apps: {}",
                matching_ids.join(", ")
            ))
        }
    }
}
