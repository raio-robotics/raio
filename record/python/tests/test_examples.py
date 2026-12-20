import subprocess
import sys
from pathlib import Path

EXAMPLE = Path(__file__).parent.parent / "examples" / "record.py"


def run_example(argument, directory):
    """Run the example with an argument in a directory, and return the lines that it printed."""
    command = [sys.executable, str(EXAMPLE), argument]
    result = subprocess.run(command, cwd=directory, capture_output=True, text=True, timeout=60)
    assert result.returncode == 0, result.stderr
    return result.stdout.splitlines()


def test_record(tmp_path):
    recorded = run_example("record", tmp_path)
    assert len(recorded) == 4, recorded
    for sample, line in zip((1, 2, 3), recorded):
        assert line.startswith(f"sample {sample} at "), recorded
    assert recorded[3].startswith("the sensor stopped at "), recorded
    # Each sample has the wall clock of the recorded run as its timestamp.
    assert run_example("replay", tmp_path) == recorded
