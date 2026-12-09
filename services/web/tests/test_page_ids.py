"""Every element a page script looks up by id must exist on its page.

A missing id makes ``$(...)`` return null, and the first
``addEventListener`` on it stops the whole script, leaving the page blank.
The hosted checks call the API, not the page, so they cannot see this.
"""

import re
from pathlib import Path

import pytest

STATIC = Path(__file__).resolve().parents[1] / "app" / "static"

PAGES = {
    "demo.html": "demo.js",
    "lab.html": "lab.js",
    "signin.html": "signin.js",
}


@pytest.mark.parametrize(("page", "script"), sorted(PAGES.items()))
def test_every_id_the_script_uses_is_on_the_page(page, script):
    ids = set(re.findall(r'\bid="([^"]+)"', (STATIC / page).read_text()))
    used = set(re.findall(r'\$\("([^"]+)"\)', (STATIC / script).read_text()))

    assert used, f"{script} should look up elements with $()"
    assert used <= ids, f"{script} uses ids missing from {page}: {sorted(used - ids)}"
