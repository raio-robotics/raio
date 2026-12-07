//! Compile the rcl shim against the ROS 2 installation that the environment names.

use std::path::PathBuf;

fn main() {
    println!("cargo:rerun-if-changed=src/shim.c");
    println!("cargo:rerun-if-env-changed=AMENT_PREFIX_PATH");
    // A sourced ROS environment lists its prefixes; /opt/ros/<distro> is the usual one.
    let prefix = std::env::var("AMENT_PREFIX_PATH")
        .ok()
        .and_then(|paths| {
            paths
                .split(':')
                .map(PathBuf::from)
                .find(|p| p.join("include/rcl").exists())
        })
        .or_else(|| {
            let distro = std::env::var("ROS_DISTRO").ok()?;
            Some(PathBuf::from(format!("/opt/ros/{distro}")))
        })
        .expect("source a ROS 2 environment (setup.bash) to build raio-ros2");
    let include = prefix.join("include");
    let mut build = cc::Build::new();
    build.file("src/shim.c").warnings(true);
    // Since Humble every package installs its headers under include/<package>.
    for entry in std::fs::read_dir(&include).expect("the ROS prefix has no include directory") {
        build.include(entry.unwrap().path());
    }
    build.compile("raio_ros2_shim");
    let lib = prefix.join("lib");
    println!("cargo:rustc-link-search=native={}", lib.display());
    println!("cargo:rustc-link-arg=-Wl,-rpath,{}", lib.display());
    for library in ["rcl", "rmw", "rcutils", "dl"] {
        println!("cargo:rustc-link-lib={library}");
    }
}
