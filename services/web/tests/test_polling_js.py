"""Runs the pages' JavaScript polling tests with Node (LM-011, LM-051).

CI's runners have Node; locally the test is skipped if Node isn't installed.
"""

import shutil
import subprocess
from pathlib import Path

import pytest

TESTS = Path(__file__).parent / "polling.test.mjs"


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js is not installed")
def test_polling_never_stops_on_an_unfinished_redemption():
    result = subprocess.run(
        ["node", "--test", str(TESTS)], capture_output=True, text=True, check=False
    )

    assert result.returncode == 0, result.stdout + result.stderr


STATIC = Path(__file__).parents[1] / "app" / "static"


@pytest.mark.parametrize(("page_name", "script_name"), [("console", "app"), ("demo", "demo")])
def test_the_page_loads_the_polling_module_and_offers_check_now(page_name, script_name):
    page = (STATIC / f"{page_name}.html").read_text()
    script = (STATIC / f"{script_name}.js").read_text()

    assert f'<script type="module" src="/static/{script_name}.js">' in page
    assert 'id="check-now"' in page
    assert 'id="notice"' in page
    assert 'from "./polling.js"' in script
    assert "POLL_LIMIT" not in script
    # One polling loop: the page goes through createPoller, not its own timers.
    assert "createPoller" in script
    assert "setTimeout" not in script
