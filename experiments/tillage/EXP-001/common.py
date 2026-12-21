"""Run-local paths, configuration, task identity and validation gates."""

import argparse
import json
import os
from pathlib import Path

import duckdb
import yaml

HERE = Path(__file__).resolve().parent
C = yaml.safe_load((HERE / "config.yaml").read_text())
SOURCES = yaml.safe_load((HERE / "sources.yaml").read_text())["sources"]
TASKS = [(m, f) for m in C["models"] for f in range(C["folds"] + 1)]
ROOT = Path(os.environ.get("EXP_RUN", HERE / ".run")).resolve()


def require(ok, why):
    if not ok:
        raise ValueError(why)


def save(path, data):
    path = Path(path)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2, allow_nan=False), encoding="utf8")
    tmp.replace(path)


def read(path):
    return json.loads(Path(path).read_text(encoding="utf8"))


def task():
    parser = argparse.ArgumentParser()
    parser.add_argument("--task-id", type=int, required=True, choices=range(len(TASKS)))
    model, fold = TASKS[parser.parse_args().task_id]
    return model, fold, f"{model}-{fold}"


def db():
    return duckdb.connect(config={"threads": 2, "memory_limit": "16GB"})


def gate(name, run):
    report = {"stage": name, "run": ROOT.name, "status": "FAIL"}
    path = Path("validation") / (name + ".json")
    try:
        report.update(run() or {})
        report["status"] = "WARN" if report.get("warnings") else "PASS"
    except Exception as exc:
        report["reason"] = str(exc)
        raise
    finally:
        save(path, report)
        print(name, report["status"])


def start():
    ROOT.mkdir(parents=True, exist_ok=True)
    os.chdir(ROOT)
    for d in ("raw", "input", "validation", "fits", "predictions", "results", "logs"):
        Path(d).mkdir(exist_ok=True)
