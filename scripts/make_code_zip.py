"""Zip src/ghostbusters into build/ghostbusters.zip for Dataproc --py-files.

Python's zipfile always writes forward slashes, which Linux needs (PowerShell 5's Compress-Archive does not).
"""

import sys
import zipfile
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]


def main():
    src = REPO / "src"
    out = REPO / "build" / "ghostbusters.zip"
    out.parent.mkdir(exist_ok=True)
    n = 0
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
        for p in sorted((src / "ghostbusters").rglob("*.py")):
            if "__pycache__" in p.parts:
                continue
            z.write(p, p.relative_to(src).as_posix())
            n += 1
    print(f"{out} ({n} files, {out.stat().st_size / 1024:.0f} KB)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
