"""The `raio` command, which the Rust half of raio implements: `raio` or `python -m raio`."""

import sys

from ._rs import core


def main() -> None:
    sys.exit(core.cli(["raio", *sys.argv[1:]]))


if __name__ == "__main__":
    main()
