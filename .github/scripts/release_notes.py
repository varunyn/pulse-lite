"""Print the release version or its CHANGELOG.md notes.

    python3 .github/scripts/release_notes.py version   # e.g. 0.4.0 (from plugin.yaml)
    python3 .github/scripts/release_notes.py notes     # body of "## [0.4.0] ..." in CHANGELOG.md

`plugin.yaml` is the single source of the version; CHANGELOG.md must carry a
non-empty section for it, or this exits non-zero and the release fails.
"""

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def version() -> str:
    match = re.search(r"^version:\s*['\"]?([^'\"\s]+)", (ROOT / "plugin.yaml").read_text(), re.M)
    if not match:
        sys.exit("plugin.yaml has no version")
    return match.group(1)


def notes(ver: str) -> str:
    lines = (ROOT / "CHANGELOG.md").read_text().splitlines()
    heading = f"## [{ver}]"
    try:
        start = next(i for i, line in enumerate(lines) if line.startswith(heading))
    except StopIteration:
        sys.exit(f"CHANGELOG.md has no '{heading}' section")
    end = next((i for i in range(start + 1, len(lines)) if lines[i].startswith("## [")), len(lines))
    body = "\n".join(lines[start + 1:end]).strip()
    if not body:
        sys.exit(f"CHANGELOG.md section '{heading}' is empty")
    return body


if __name__ == "__main__":
    command = sys.argv[1] if len(sys.argv) > 1 else ""
    if command == "version":
        print(version())
    elif command == "notes":
        print(notes(version()))
    else:
        sys.exit(__doc__)
