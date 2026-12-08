//! Compile the rcl shim against the ROS 2 installation that the environment names.

use std::path::PathBuf;

fn main() {
    println!("cargo:rerun-if-changed=src/shim.c");
    println!("cargo:rerun-if-env-changed=AMENT_PREFIX_PATH");
    println!("cargo:rerun-if-env-changed=ROS_DISTRO");
    // A sourced ROS environment lists its prefixes, overlays first; /opt/ros/<distro> is the usual
    // one. A dependency may come from any of them, so every prefix supplies headers and libraries.
    let mut ros_prefixes: Vec<PathBuf> = std::env::var("AMENT_PREFIX_PATH")
        .map(|paths| {
            paths
                .split(':')
                .filter(|p| !p.is_empty())
                .map(PathBuf::from)
                .collect()
        })
        .unwrap_or_default();
    if let Ok(distro) = std::env::var("ROS_DISTRO") {
        let distro_prefix = PathBuf::from(format!("/opt/ros/{distro}"));
        if !ros_prefixes.contains(&distro_prefix) {
            ros_prefixes.push(distro_prefix);
        }
    }
    assert!(
        ros_prefixes.iter().any(|p| p.join("include/rcl").exists()),
        "source a ROS 2 environment (setup.bash) to build raio-ros2"
    );
    let mut build = cc::Build::new();
    build.file("src/shim.c").warnings(true);
    for prefix in &ros_prefixes {
        // Since Humble every package installs its headers under include/<package>.
        if let Ok(packages) = std::fs::read_dir(prefix.join("include")) {
            for package in packages {
                build.include(package.unwrap().path());
            }
        }
        let lib = prefix.join("lib");
        if lib.exists() {
            println!("cargo:rustc-link-search=native={}", lib.display());
            println!("cargo:rustc-link-arg=-Wl,-rpath,{}", lib.display());
        }
    }
    build.compile("raio_ros2_shim");
    for library in ["rcl", "rmw", "rmw_implementation", "rcutils", "dl"] {
        println!("cargo:rustc-link-lib={library}");
    }
}
