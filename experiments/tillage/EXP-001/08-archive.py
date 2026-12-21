"""Archive verified outputs only. Keep inputs and scratch intact."""

import hashlib
import os
import subprocess
from pathlib import Path

from common import ROOT, C, read, require, save, start

start()
require(
    read("validation/comparison.json")["status"] in ("PASS", "WARN"), "Comparison gate"
)
dest = C["drive_root"] + "/" + ROOT.name
manifest = read("execution.json")
manifest.update(destination=dest, artifacts={})
for folder in ("input", "fits", "predictions", "validation", "results", "logs"):
    for p in sorted(Path(folder).rglob("*")):
        if not p.is_file():
            continue
        with p.open("rb") as f:
            manifest["artifacts"][p.as_posix()] = {
                "bytes": p.stat().st_size,
                "md5": hashlib.file_digest(f, "md5").hexdigest(),
            }
save("manifest.json", manifest)
files = list(manifest["artifacts"]) + ["manifest.json", "config.yaml"]
Path("archive.list").write_text("\n".join(files) + "\n")
args = [".", dest, "--files-from", "archive.list"]
r = os.getenv("RCLONE", "rclone")
subprocess.run(
    [r, "copy", *args, "--checksum", "--immutable", "--drive-chunk-size", "32M"],
    check=True,
)
subprocess.run([r, "check", *args, "--one-way"], check=True)
save("verified.json", {"destination": dest, "files": len(files)})
