import ast
import contextlib
import hashlib
import json
import logging
import os
import shutil
import subprocess
from datetime import UTC, datetime
from pathlib import Path

from common import config

logger = logging.getLogger(__name__)


def write_json(path, payload):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    # Atomic JSON update.
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(payload, indent=2))
    temporary.replace(path)


def read_json(path):
    path = Path(path)
    return json.loads(path.read_text()) if path.is_file() else None


def has_parquet_files(folder):
    files = list(Path(folder).glob("*.parquet"))
    return bool(files) and all(path.is_file() and path.stat().st_size > 0 for path in files)


def read_ready(layer_dir):
    return read_json(Path(layer_dir) / "_READY.json")


def publish_run(layer_dir, run_id, manifest, **details):
    run_dir = Path(layer_dir) / "runs" / run_id
    if not (run_dir / manifest).is_file():
        raise RuntimeError(f"Cannot publish run {run_id}: missing {manifest}")

    write_json(
        Path(layer_dir) / "_READY.json",
        {
            "run_id": run_id,
            "status": "READY",
            "run_path": f"runs/{run_id}",
            "published_utc": datetime.now(UTC).isoformat(),
            **details,
        },
    )


def current_run(layer_dir):
    ready = read_ready(layer_dir)
    if ready is None:
        raise RuntimeError(f"No published run in {layer_dir}")

    run_dir = Path(layer_dir) / "runs" / ready["run_id"]
    if ready.get("status") != "READY" or not run_dir.is_dir():
        raise RuntimeError(f"Invalid published run in {layer_dir}: {ready}")
    return run_dir


def published_manifest(layer_dir, manifest):
    if read_ready(layer_dir) is None:
        return None

    run_dir = current_run(layer_dir)
    content = read_json(run_dir / manifest)
    if content is None:
        raise RuntimeError(f"Missing {manifest} in {run_dir}. Rebuild with DAT535_FULL_REFRESH=1.")
    return content


def fingerprint(*parts):
    digest = hashlib.sha256()
    for part in parts:
        if isinstance(part, Path) and part.suffix == ".py" and part.is_file():
            # Hash the parsed Python code so comments and formatting do not invalidate reuse.
            digest.update(ast.dump(ast.parse(part.read_text())).encode())
        elif isinstance(part, Path):
            digest.update(part.read_bytes() if part.is_file() else b"<missing>")
        else:
            digest.update(json.dumps(part, sort_keys=True).encode())
        digest.update(b"|")
    return digest.hexdigest()[:16]


def link_tree(source, target):
    source, target = Path(source), Path(target)
    for path in source.rglob("*"):
        destination = target / path.relative_to(source)
        if path.is_dir():
            destination.mkdir(parents=True, exist_ok=True)
            continue
        destination.parent.mkdir(parents=True, exist_ok=True)
        try:
            os.link(path, destination)
        except OSError:
            shutil.copy2(path, destination)


def prune_runs(layer_dir, keep, protect=()):
    layer_dir = Path(layer_dir)
    runs_dir = layer_dir / "runs"
    if keep is None or keep < 0 or not runs_dir.is_dir():
        return []

    ready = read_ready(layer_dir) or {}
    # Never prune the published run or runs still needed by another layer.
    keep_ids = {ready.get("run_id"), *protect}
    runs = sorted(
        (p for p in runs_dir.iterdir() if p.is_dir()),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )
    removed = []
    for run_dir in runs[keep:]:
        if run_dir.name in keep_ids:
            continue
        for report in run_dir.glob("*.json"):
            archive = layer_dir / "reports" / f"{run_dir.name}_{report.name}"
            archive.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(report, archive)
        shutil.rmtree(run_dir)
        removed.append(run_dir.name)

    if removed:
        logger.info(f"Removed {len(removed)} old runs from {runs_dir}")
    return removed


def code_version():
    if os.getenv("GITHUB_SHA"):
        return os.getenv("GITHUB_SHA")
    try:
        git = ["git", "-C", str(config.ROOT)]
        sha = subprocess.run(
            [*git, "rev-parse", "HEAD"], capture_output=True, text=True, check=True
        ).stdout.strip()
        dirty = subprocess.run(
            [*git, "status", "--porcelain", "--untracked-files=no"],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return "unknown"
    return f"{sha}-dirty" if dirty else sha


@contextlib.contextmanager
def pipeline_lock(folder):
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    lock = folder / ".pipeline.lock"

    if lock.exists():
        owner = (lock.read_text() or "0").strip()
        try:
            os.kill(int(owner), 0)
        except (OSError, ValueError):
            logger.warning(f"Removing stale lock (PID {owner})")
            lock.unlink()
        else:
            raise RuntimeError(f"Pipeline locked: {folder} (PID {owner})")

    try:
        descriptor = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError:
        raise RuntimeError(f"Pipeline already locked: {folder}") from None

    try:
        os.write(descriptor, str(os.getpid()).encode())
        os.close(descriptor)
        yield
    finally:
        lock.unlink(missing_ok=True)
