"""The `raio` command, which the Rust half of raio implements: `raio` or `python -m raio`."""

import os
import sys

from ._rs import core


def main() -> None:
    # A Python app that the command describes runs on this interpreter.
    os.environ.setdefault("RAIO_PYTHON", sys.executable)
    sys.exit(core.cli(["raio", *sys.argv[1:]]))


if __name__ == "__main__":
    main()
