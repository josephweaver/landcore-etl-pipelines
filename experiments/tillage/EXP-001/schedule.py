"""Submit on the HPCC from clean, published checkouts of both repositories."""

import argparse
import os
import re
import shlex
import subprocess
import sys
from pathlib import Path

from common import HERE, SOURCES, TASKS, C, read, require, save


def cmd(*args):
    return subprocess.check_output(args, text=True).strip()


def revision(directory):
    def git(*args):
        return cmd("git", "-C", str(directory), *args)

    require(not git("status", "--porcelain"), f"Uncommitted changes in {directory}")
    sha = git("rev-parse", "HEAD")
    require(git("branch", "-r", "--contains", sha), f"Push and fetch {sha} first")
    return {"commit": sha, "url": git("remote", "get-url", "origin")}


def main():
    parser = argparse.ArgumentParser()
    actions = parser.add_mutually_exclusive_group(required=True)
    for action in ("dry-run", "status", "submit", "resume", "retry-failed"):
        actions.add_argument("--" + action, action="store_true")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--catalog", type=Path)
    parser.add_argument("--prepare-only", action="store_true")
    parser.add_argument(
        "--archive", action="store_true", help="Include stage 08 after review"
    )
    a = parser.parse_args()
    require(re.fullmatch("[A-Za-z0-9][A-Za-z0-9_-]*", a.run_id), "Invalid run ID")
    root = Path(C["scratch"]) / a.run_id
    limit = 2 if a.prepare_only else 8 if a.archive else 7
    if a.dry_run:
        print(root, C["partition"], C["time"], "stages 00 through", limit)
        print(SOURCES)
        if limit >= 3:
            for i, (model, fold) in enumerate(TASKS):
                print(i, model, fold or "all fields")
        if limit == 8:
            print(C["drive_root"] + "/" + a.run_id)
        return
    record = root / "execution.json"
    if a.status:
        jobs = read(record)["jobs"]
        print(
            cmd(
                "sacct",
                "-X",
                "-j",
                ",".join(j["id"] for j in jobs),
                "-o",
                "JobID,State,Elapsed,ExitCode",
            )
        )
        for f in sorted((root / "validation").glob("*.json")):
            print(f.stem, read(f)["status"])
        print("Drive verified:", (root / "verified.json").exists())
        return
    require(a.catalog is not None, "Supply --catalog /path/to/landcore-data-catalog")
    catalog = a.catalog.resolve()
    identity = {
        "experiment": revision(HERE),
        "catalog": revision(catalog),
        "run_id": a.run_id,
    }
    if a.submit:
        root.mkdir(parents=True, exist_ok=False)
        (root / "logs").mkdir()
        state = dict(**identity, jobs=[])
        save(record, state)
    else:
        state = read(record)
        require(
            all(state[k] == v for k, v in identity.items()),
            "Changed checkout. Use a new run ID.",
        )
        active = cmd("squeue", "-h", "-u", os.environ["USER"], "-o", "%F").splitlines()
        require(
            not any(j["id"] in active for j in state["jobs"]),
            "Run still active. Check --status.",
        )
    os.environ.update(
        EXP_RUN=str(root),
        EXP_CATALOG=str(catalog),
        OPENBLAS_NUM_THREADS="2",
        OMP_NUM_THREADS="2",
    )

    def submit(stage, command, dep=None, tasks=None):
        log = root / ("archive-%j.log" if stage == 8 else f"logs/{stage:02d}-%A_%a.log")
        args = [
            "sbatch",
            "--parsable",
            "--partition",
            C["partition"],
            "--time",
            C["time"],
            "--job-name",
            f"EXP001-{stage}",
            "--mem",
            "32G" if stage == 1 else "8G",
            "--cpus-per-task",
            "2",
            "--output",
            str(log),
            "--kill-on-invalid-dep=yes",
        ]
        if tasks:
            args += ["--array", ",".join(map(str, tasks))]
        if dep:
            args += ["--dependency", "afterok:" + dep]
        job = cmd(*args, "--wrap", "set -e; " + command).split(";")[0]
        state["jobs"].append(
            {"stage": stage, "id": job, "dependency": dep, "tasks": tasks}
        )
        save(record, state)
        print(stage, job)
        return job

    def done(name):
        p = root / "validation" / (name + ".json")
        return p.exists() and read(p)["status"] in ("PASS", "WARN")

    def command(i):
        return shlex.join([sys.executable, str(next(HERE.glob(f"{i:02d}-*.py")))])

    dep = None
    for i, name in enumerate(["sources", "assembly", "input_validation"]):
        if dep or not done(name):
            dep = submit(i, command(i), dep)
    if limit == 2:
        return
    tasks = [
        j for j, (m, f) in enumerate(TASKS) if dep or not done(f"predictions_{m}-{f}")
    ]
    if tasks:
        # Bundle the four dependent steps per task. A failed gate stops only this worker.
        worker = "; ".join(
            command(i) + ' --task-id "$SLURM_ARRAY_TASK_ID"' for i in range(3, 7)
        )
        dep = submit(3, worker, dep, tasks)
    if dep or not done("comparison"):
        dep = submit(7, command(7), dep)
    if limit == 8 and not (root / "verified.json").exists():
        submit(8, command(8), dep)


if __name__ == "__main__":
    main()
