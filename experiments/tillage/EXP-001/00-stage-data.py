"""Resolve catalog representations and verify all bytes before joining."""

import hashlib
import os
import shutil
import subprocess
import zipfile
from pathlib import Path

import pandas as pd
import yaml

from common import HERE, SOURCES, gate, require, save, start


def digest(p, algo):
    with p.open("rb") as stream:
        return hashlib.file_digest(stream, algo).hexdigest()


def fetch(remote, out, *args):
    # A local mirror avoids downloading the same multi-GB Drive snapshots.
    # All staging paths still pass the catalog checksums below.
    if cache := os.getenv("EXP_INPUT_CACHE"):
        remote = str(Path(cache) / remote.removeprefix("gdrive:"))
    subprocess.run(
        [
            os.getenv("RCLONE", "rclone"),
            "copy",
            remote,
            str(out),
            "--max-depth",
            "1",
            "--checksum",
            *args,
        ],
        check=True,
    )


def run():
    catalog = Path(os.environ["EXP_CATALOG"])
    records = []
    seen = {}
    for key, ds in SOURCES.items():
        entry = yaml.safe_load((catalog / "datasets/stage" / (ds + ".yml")).read_text())
        require(entry["dataset_id"] == ds, ds)
        rep = next(
            r
            for r in entry["representations"]
            if r["uri"].startswith("landcore-drive://Data/ETL/")
        )
        remote = rep["uri"].replace("landcore-drive://", "gdrive:")
        info = rep["details"]
        out = Path("raw")
        if key == "rotation":
            folder = out / "rotation"
            fetch(remote, folder, "--include", "*.rci.csv")
            parts = sorted(folder.glob("*.rci.csv"))
            require(len(parts) == info["files"], "Unexpected RCI tile count")
            lines = "".join(f"{p.name};{digest(p, 'md5')}\n" for p in parts).encode()
            require(
                hashlib.sha256(lines).hexdigest() == info["manifest_sha256"],
                "RCI digest",
            )
            Path("input/rotation.md5").write_bytes(lines)
        elif key == "corn_panel":
            fetch(remote, out, "--include", info["file"])
            require(digest(out / info["file"], "md5") == info["md5"], ds)
            save("input/conversion.json", entry["derived_fields"][0])
        else:
            archive = out / remote.split("/")[-1]
            if remote not in seen:
                fetch(remote.rsplit("/", 1)[0], out, "--include", archive.name)
                require(
                    digest(archive, "sha256") == info["sha256"],
                    "Staging archive digest",
                )
                seen[remote] = info["sha256"]
            require(seen[remote] == info["sha256"], "Inconsistent catalog digest")
            member = info["member"]
            target = out / Path(member).name
            with (
                zipfile.ZipFile(archive) as z,
                z.open(member) as src,
                target.open("wb") as dst,
            ):
                shutil.copyfileobj(src, dst)
            require(digest(target, "md5") == info["member_md5"], member)
        records.append(
            dict(
                source=key,
                dataset_id=ds,
                path=remote,
                cache=os.getenv("EXP_INPUT_CACHE"),
                **info,
            )
        )
    pd.DataFrame(records).to_csv("input/sources.csv", index=False)
    shutil.copy(HERE / "config.yaml", "config.yaml")
    return {"sources": len(records)}


if __name__ == "__main__":
    start()
    gate("sources", run)
