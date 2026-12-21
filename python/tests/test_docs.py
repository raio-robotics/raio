import re
from pathlib import Path

REPOSITORY = Path(__file__).parent.parent.parent
# A code block with a title, such as ```python title="python/examples/hello.py" {3}
TITLED_CODE_BLOCK = re.compile(r'^```\w+ title="([^"]+)"[^\n]*\n(.*?)^```$', re.M | re.S)


def test_a_code_block_titled_with_the_path_of_an_example_shows_the_file_as_it_is():
    shown_paths = []
    for page in sorted((REPOSITORY / "docs" / "docs").rglob("*.md")):
        for title, code in TITLED_CODE_BLOCK.findall(page.read_text()):
            if "examples/" in title:
                assert code == (REPOSITORY / title).read_text(), f"{page.name} shows {title}"
                shown_paths.append(title)
    # A pattern that finds no code block would compare nothing and pass.
    assert "python/examples/maxwait.py" in shown_paths
