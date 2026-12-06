"""Summarize LLVM line counts for the library (src/) as Markdown."""

import json
from pathlib import Path
import sys

src = Path(__file__).resolve().parents[1] / "src"
covered = count = 0
for unit in json.load(sys.stdin)["data"]:
    for source in unit["files"]:
        if Path(source["filename"]).resolve().is_relative_to(src):
            lines = source["summary"]["lines"]
            covered += lines["covered"]
            count += lines["count"]

if not count:
    sys.exit("No measured source lines under src/")
percentage = f"{covered / count:.1%}"
print("| Crate | Covered lines | Line coverage |")
print("| --- | ---: | ---: |")
print(f"| outcome-hydromancer-rs | {covered}/{count} | {percentage} |")
if len(sys.argv) > 1:
    Path(sys.argv[1]).write_text(percentage + "\n", encoding="ascii")
