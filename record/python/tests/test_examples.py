import subprocess
import sys
from pathlib import Path

EXAMPLES = Path(__file__).parent.parent / "examples"


def run_example(name, argument, directory):
    """Run an example with an argument in a directory, and return the lines that it printed."""
    command = [sys.executable, str(EXAMPLES / f"{name}.py"), argument]
    result = subprocess.run(command, cwd=directory, capture_output=True, text=True, timeout=60)
    assert result.returncode == 0, result.stderr
    assert result.stderr == ""
    return result.stdout.splitlines()


def test_record(tmp_path):
    recorded = run_example("record", "record", tmp_path)
    assert len(recorded) == 4, recorded
    for sample, line in zip((1, 2, 3), recorded):
        assert line.startswith(f"sample {sample} at "), recorded
    assert recorded[3].startswith("the sensor stopped at "), recorded
    # Each sample has the wall clock of the recorded run as its timestamp.
    assert run_example("record", "replay", tmp_path) == recorded


def test_record_spawn(tmp_path):
    asking_line, goal_line = run_example("record_spawn", "record", tmp_path)
    assert asking_line == "asking the server"
    assert goal_line.startswith("goal "), goal_line
    # The replay asks no server, and prints the goal and the timestamp of the recorded run.
    assert run_example("record_spawn", "replay", tmp_path) == [goal_line]
