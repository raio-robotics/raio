import os
import socket
import subprocess
import sys

import pytest

GREETER_PROGRAM = """
import sys
from raio import Node, run, task

class Greeter(Node):
    @task
    async def greet(self):
        print("hello", file=sys.{stream})
        print("hello", "world", file=sys.{stream})

run(Greeter())
"""


@pytest.mark.parametrize("stream", ["stdout", "stderr"])
@pytest.mark.parametrize("unbuffered", ["", "1"])
def test_a_node_prints_each_line_in_one_write(stream, unbuffered):
    # A datagram socket keeps each write apart, where a pipe joins them.
    stream_receiver, stream_sender = socket.socketpair(socket.AF_UNIX, socket.SOCK_DGRAM)
    with stream_receiver, stream_sender:
        subprocess.run(
            [sys.executable, "-c", GREETER_PROGRAM.format(stream=stream)],
            env={**os.environ, "PYTHONUNBUFFERED": unbuffered},
            check=True,
            timeout=60,
            **{stream: stream_sender},
        )
        stream_receiver.setblocking(False)
        stream_writes = []
        while True:
            try:
                stream_writes.append(stream_receiver.recv(1024).decode())
            except BlockingIOError:
                break
    assert stream_writes == ["hello\n", "hello world\n"]
