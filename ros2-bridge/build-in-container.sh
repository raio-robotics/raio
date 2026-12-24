#!/bin/bash
# Build raio-ros2 in a ROS 2 Jazzy container with a C compiler, using the host's Rust toolchain.
# The image is ros:jazzy-ros-core plus build-essential (tag raio-ros2-build:jazzy).
# Cargo must be in $CARGO_HOME/bin (by default ~/.cargo/bin), where rustup installs it.
set -eu
repo=$(cd "$(dirname "$0")/.." && pwd)
cargo_home=${CARGO_HOME:-$HOME/.cargo}
rustup_home=${RUSTUP_HOME:-$HOME/.rustup}
# The container builds offline, so download the locked dependencies on the host first.
"${CARGO:-$cargo_home/bin/cargo}" fetch --locked --manifest-path "$repo/ros2-bridge/Cargo.toml"
docker run --rm --user "$(id -u):$(id -g)" --network none \
    -e CARGO_HOME=/cargo -e RUSTUP_HOME=/rustup -e CARGO_NET_OFFLINE=true \
    -v "$cargo_home:/cargo" -v "$rustup_home:/rustup:ro" -v "$repo:/raio" -w /raio/ros2-bridge \
    raio-ros2-build:jazzy bash -c 'source /opt/ros/jazzy/setup.bash && /cargo/bin/cargo "$@"' bash "$@"
