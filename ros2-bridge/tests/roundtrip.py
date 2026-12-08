#!/usr/bin/env python3
"""Relay images ROS -> raio -> ROS and check that every one comes back intact, in order.

Usage: roundtrip.py RELAY [COUNT]

RELAY is the built `ros_relay` example. The middleware is the one RMW_IMPLEMENTATION names; for
rmw_zenoh_cpp the script starts a Zenoh router first. The check fails unless:
- every image reaches the ROS subscriber, in order, with the pixels it was sent with;
- the raio node took every image into a lent ROS buffer (no copies);
- the raio node's output was acknowledged before it stopped, or, on rmw_zenoh_cpp, which cannot
  report acknowledgements, the node was told so.
"""
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import rclpy
from sensor_msgs.msg import Image

relay, count = sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 30
rmw = os.environ.get("RMW_IMPLEMENTATION", "rmw_fastrtps_cpp")
TOPIC_IN, TOPIC_OUT = "/raio_ci/in", "/raio_ci/out"


def image(i):
    msg = Image()
    msg.width, msg.height, msg.step, msg.encoding = 320, 240, 960, "rgb8"
    msg.data = bytes([i % 256]) * (960 * 240)
    msg.header.frame_id = str(i)
    return msg


def wait_for(condition, what, seconds, spin=None):
    deadline = time.monotonic() + seconds
    while not condition():
        if time.monotonic() > deadline:
            raise SystemExit(f"FAIL ({rmw}): timed out waiting for {what}")
        if spin:
            rclpy.spin_once(spin, timeout_sec=0.05)
        else:
            time.sleep(0.05)


def main():
    processes, node, received = [], None, []
    out = Path(tempfile.mkdtemp()) / "relay"
    try:
        if rmw == "rmw_zenoh_cpp":
            processes.append(subprocess.Popen(["/opt/ros/jazzy/lib/rmw_zenoh_cpp/rmw_zenohd"],
                                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
            time.sleep(2)
        env = dict(os.environ, RELAY_FROM=TOPIC_IN, RELAY_TO=TOPIC_OUT,
                   RELAY_TYPE="sensor_msgs/msg/Image", RELAY_COUNT=str(count), TRACE_OUT=str(out))
        relay_process = subprocess.Popen([relay], env=env)
        processes.append(relay_process)

        rclpy.init(args=[])
        node = rclpy.create_node("raio_ci_roundtrip")
        node.create_subscription(Image, TOPIC_OUT, lambda m: received.append(
            (m.header.frame_id, bytes(m.data) == bytes(image(int(m.header.frame_id)).data))), 10)
        publisher = node.create_publisher(Image, TOPIC_IN, 10)
        wait_for(lambda: publisher.get_subscription_count() and node.count_publishers(TOPIC_OUT),
                 "the raio node to subscribe and advertise", 30, spin=node)
        time.sleep(0.5)  # Let both ends finish matching before the first image.
        for i in range(count):
            publisher.publish(image(i))
            rclpy.spin_once(node, timeout_sec=0.03)
        wait_for(lambda: len(received) >= count, f"{count} images", 30, spin=node)
        relay_process.wait(timeout=30)
    finally:
        for process in processes:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=10)
        if node is not None:
            node.destroy_node()
        if rclpy.ok():
            rclpy.shutdown()

    problems = []
    if relay_process.returncode != 0:
        problems.append(f"ros_relay exited with {relay_process.returncode}")
    if [frame for frame, _ in received] != [str(i) for i in range(count)]:
        problems.append(f"frames out of order or missing: {[frame for frame, _ in received]}")
    if not all(ok for _, ok in received):
        problems.append("some images came back with different pixels")
    rows = [json.loads(line) for line in (out / "relay.jsonl").read_text().splitlines()]
    hops, acked = [r for r in rows if "receipt_ns" in r], rows[-1].get("acked")
    if sum(r["loaned"] for r in hops) != count:
        problems.append(f"only {sum(r['loaned'] for r in hops)} of {len(hops)} images were lent")
    expected_acked = ('Err("the middleware cannot report acknowledgements")'
                      if rmw == "rmw_zenoh_cpp" else "Ok(true)")
    if acked != expected_acked:
        problems.append(f"acknowledgements: expected {expected_acked}, got {acked}")
    if problems:
        raise SystemExit(f"FAIL ({rmw}): " + "; ".join(problems))
    print(f"OK ({rmw}): {count} images relayed through raio and lent; acknowledgements {acked}")


if __name__ == "__main__":
    main()
