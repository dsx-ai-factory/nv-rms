# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""
FastAPI add-on module that exposes NVSSVT as an HTTP service.

This is intentionally kept separate from the NVSSVT CLI: it launches NVSSVT
as a subprocess and tracks the run by reading the same JSON artifacts NVSSVT
already writes to its log directory.

It always launches the standalone NVSSVT PyInstaller binary from an NVSSVT
release bundle (see docker/nvssvt/Dockerfile), never the CLI source directly -
set NVSSVT_BIN to that binary's path. The binary runs with cwd set to this
file's parent.parent, which must hold the bundle's config files.

The API has no authentication, so it listens on loopback only. RMS runs in
the same pod and reaches it on 127.0.0.1.

DUT addresses and credentials never appear on the NVSSVT command line, which
the kernel publishes at /proc/<pid>/cmdline to every process in the PID
namespace. Each run instead gets its own dut_config.yaml in its run directory
(mode 0600) inside a launcher-owned subdirectory, built from the bundle's
template and passed with --dutconfig. The
launcher deletes it as soon as the process exits (a watcher thread per run),
and again, as part of _cleanup_old_runs(), at the first request it handles
after the process has exited, which also covers runs left by an earlier
launcher process.

Run with:
    NVSSVT_BIN=/app/nvssvt uvicorn nvssvt_server:app --host 127.0.0.1 --port 8000
or:
    NVSSVT_BIN=/app/nvssvt python nvssvt_server.py
"""

import json
import logging
import os
import re
import shutil
import subprocess
import threading
import time
import uuid
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Set

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, ConfigDict, Field, field_validator

REPO_ROOT = Path(__file__).resolve().parent.parent
NVSSVT_BIN = os.environ.get("NVSSVT_BIN")
RUNS_ROOT = REPO_ROOT / "api_runs"

# Qualification level a run uses when the request names none. Without it NVSSVT
# would fall back to the level in the bundle's config.yaml, which is not the
# profile RMS validates against.
DEFAULT_QUALLEVEL = "NICo"

# The bundle's dut_config.yaml, the base of every run's DUT config, and the
# name each run's copy of it is written under.
DUT_CONFIG_TEMPLATE = REPO_ROOT / "dut_config.yaml"
DUT_CONFIG_FILENAME = "dut_config.yaml"
# Run subdirectory that holds the credentials file and nothing else. Keeping it
# apart from NVSSVT's own output means cleaning it up can never remove results.
CREDENTIALS_DIRNAME = ".credentials"

# Request field -> dut_config.yaml key, for every value that identifies or
# authenticates to a DUT.
DUT_CONFIG_FIELDS = (
    ("bmc_ip", "BMC_IP"),
    ("bmc_user", "BMC_USERNAME"),
    ("bmc_pwd", "BMC_PASSWORD"),
    ("host_ip", "HOST_IP"),
    ("host_user", "HOST_USERNAME"),
    ("host_pwd", "HOST_PASSWORD"),
)

# A top-level key in dut_config.yaml: the name of a DUT entry.
DUT_ENTRY_PATTERN = re.compile(r"[A-Za-z0-9_.-]+:")
# The template's defaults section and the YAML anchor it defines, which each
# DUT entry merges in.
DUT_DEFAULTS_PATTERN = re.compile(r"DUT_Defaults:\s*&([A-Za-z0-9_-]+)")

logger = logging.getLogger("uvicorn.error")

# Number of most-recent run directories to keep under RUNS_ROOT; older ones
# are deleted on each new run request to avoid unbounded disk usage.
DEFAULT_MAX_RETAINED_RUNS = 12
MAX_RETAINED_RUNS_ENV = "NVSSVT_MAX_RETAINED_RUNS"

# Run directories modified more recently than this are never deleted, even
# beyond the retention limit, so RMS has time to poll a run's final result.
DEFAULT_MIN_RUN_AGE_SECONDS = 3600
MIN_RUN_AGE_ENV = "NVSSVT_MIN_RUN_AGE_SECONDS"

NODE_SERVICE_STATUS_FILE = "Node_service_status.json"
RESULT_SUMMARY_FILENAMES = (
    "NVSSVTSummaryReport.json",
    "NVSSVTMultiNodeSummaryReport.json",
    "NVFWPunishMultiNodeSummaryReport.json",
)
TAIL_BYTES = 4000


app = FastAPI(title="NVSSVT Launcher API", version="1.0")

RUN_ID_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")

# A qualification level is a short bare token. Each element becomes its own
# argv entry, so a value starting with "-" would reach the NVSSVT CLI as a
# flag and reinstate the options this model deliberately does not expose.
# Matched on shape rather than against a list of levels: the set of valid
# levels lives in the bundle, not here.
QUALLEVEL_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,31}")

_runs: Dict[str, dict] = {}
# run_ids claimed by an in-flight launch_run() that hasn't registered in _runs yet.
_reserved_run_ids: Set[str] = set()
_runs_lock = threading.Lock()


class LaunchRequest(BaseModel):
    """
    Attributes needed to launch an NVSSVT run. Fields map directly to NVSSVT
    CLI flags; anything left unset falls back to the NVSSVT CLI's own defaults
    (e.g. config.yaml/dut_config.yaml in the repo root).

    Deliberately limited to the fields RMS sends: the DUT's addresses and
    credentials, and the qualification level, which defaults to NICo. Every
    other NVSSVT option is rejected, so a caller cannot run anything beyond
    that profile. Add a field here, and to the RMS client, only when RMS needs
    to drive it.
    """

    # Reject keys this server does not implement instead of silently dropping
    # them, so a caller sending a removed option gets a 422.
    model_config = ConfigDict(extra="forbid")

    run_id: Optional[str] = None
    bmc_ip: Optional[str] = None
    bmc_user: Optional[str] = None
    bmc_pwd: Optional[str] = None
    host_ip: Optional[str] = None
    host_user: Optional[str] = None
    host_pwd: Optional[str] = None
    quallevel: List[str] = Field(default_factory=lambda: [DEFAULT_QUALLEVEL])

    @field_validator("quallevel")
    @classmethod
    def _reject_unparsable_quallevels(cls, levels: List[str]) -> List[str]:
        for level in levels:
            if not QUALLEVEL_PATTERN.fullmatch(level):
                raise ValueError(
                    "quallevel entries must be 1-32 characters of [A-Za-z0-9._-] and "
                    f"start with a letter or digit; got {level!r}"
                )
        return levels


class LaunchResponse(BaseModel):
    run_id: str
    pid: int
    log_dir: str
    started_at: str


def _yaml_scalar(field: str, value: str) -> str:
    """
    Quote value as a YAML scalar that keeps its text verbatim, without YAML
    escapes. Values that cannot be written verbatim are refused.
    """
    # U+0085 folds to a space inside a quoted scalar, which would change the
    # value that is sent. The rest of 0x7F-0x9F is outside YAML's printable set
    # and fails the parse outright, and U+2028 and U+2029 are line breaks under
    # YAML 1.1.
    if any(ord(char) < 32 or 0x7F <= ord(char) <= 0x9F or char in "\u2028\u2029" for char in value):
        raise HTTPException(status_code=400, detail=f"{field} must not contain control characters")
    if "'" not in value:
        return f"'{value}'"
    if '"' not in value and "\\" not in value:
        return f'"{value}"'
    raise HTTPException(
        status_code=400,
        detail=f"{field} contains a mix of quote and backslash characters that cannot be written verbatim",
    )


def _render_dut_config(req: LaunchRequest) -> str:
    """
    The run's dut_config.yaml: the bundle's template up to its first DUT entry
    (so NVSSVT's defaults are unchanged), then that one entry with the request's
    addresses and credentials filled in. Any further template entries are
    dropped, since a run scans a single DUT.
    """
    try:
        lines = DUT_CONFIG_TEMPLATE.read_text(encoding="utf-8").splitlines()
        defaults = next(i for i, line in enumerate(lines) if DUT_DEFAULTS_PATTERN.match(line))
        anchor = DUT_DEFAULTS_PATTERN.match(lines[defaults]).group(1)
        entry = next(i for i in range(defaults + 1, len(lines)) if DUT_ENTRY_PATTERN.match(lines[i]))
    except (OSError, StopIteration) as exc:
        raise HTTPException(
            status_code=500,
            detail=(
                f"NVSSVT DUT config template {DUT_CONFIG_TEMPLATE} is missing, has no "
                "'DUT_Defaults: &<anchor>' section, or has no DUT entry after it"
            ),
        ) from exc

    values = [(key, getattr(req, field)) for field, key in DUT_CONFIG_FIELDS]
    rendered = lines[:entry] + [lines[entry].split(":", 1)[0] + ":", f"  <<: *{anchor}"]
    rendered += [f"  {key}: {_yaml_scalar(key, value)}" for key, value in values if value]
    return "\n".join(rendered) + "\n"


def _write_dut_config(run_dir: Path, text: str) -> Path:
    credentials_dir = run_dir / CREDENTIALS_DIRNAME
    credentials_dir.mkdir(mode=0o700)
    path = credentials_dir / DUT_CONFIG_FILENAME
    # Created 0600 and never overwritten: it holds the DUT's credentials.
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as dut_config:
        dut_config.write(text)
    return path


def _build_argv(req: LaunchRequest, dut_config: Path, run_dir: Path) -> List[str]:
    argv = [NVSSVT_BIN, "--dutconfig", str(dut_config)]
    # Safe to splat: QUALLEVEL_PATTERN has already rejected any element the
    # CLI would read as a flag rather than as a value for -q.
    # An explicitly empty list means "unspecified" too, not "NVSSVT's default".
    argv += ["-q", *(req.quallevel or [DEFAULT_QUALLEVEL])]

    # Keep results as a browsable folder (not a .zip) so the status endpoint
    # can read the JSON artifacts while, and after, the run is in progress.
    argv += ["--logdir", str(run_dir), "--nologcompression"]
    return argv


def _max_retained_runs() -> int:
    try:
        return max(0, int(os.environ.get(MAX_RETAINED_RUNS_ENV, DEFAULT_MAX_RETAINED_RUNS)))
    except ValueError:
        return DEFAULT_MAX_RETAINED_RUNS


def _min_run_age_seconds() -> float:
    try:
        return max(0.0, float(os.environ.get(MIN_RUN_AGE_ENV, DEFAULT_MIN_RUN_AGE_SECONDS)))
    except ValueError:
        return float(DEFAULT_MIN_RUN_AGE_SECONDS)


def _mtime(path: Path) -> Optional[float]:
    try:
        return path.stat().st_mtime
    except OSError:
        # Another request deleted it after it was listed.
        return None


def _remove_credentials(run_dir: Path) -> None:
    def warn(_func, path, exc):
        # Already removed by the other of the two removal paths.
        if not isinstance(exc, FileNotFoundError):
            logger.warning("could not remove %s, which holds DUT credentials: %s", path, exc)

    shutil.rmtree(run_dir / CREDENTIALS_DIRNAME, onexc=warn)


def _remove_credentials_on_exit(process: subprocess.Popen, run_dir: Path) -> None:
    """Remove a run's credentials the moment its NVSSVT process exits."""
    process.wait()
    _remove_credentials(run_dir)


def _remove_credentials_unless_in_progress(run_dir: Path) -> None:
    credentials_dir = run_dir / CREDENTIALS_DIRNAME
    if not credentials_dir.is_dir():
        return
    # A launch never reuses an existing run directory (it answers 409), so a
    # run that is not in progress here cannot start while it is being removed.
    with _runs_lock:
        record = _runs.get(run_dir.name)
        if run_dir.name in _reserved_run_ids or (record and record["process"].poll() is None):
            return
    _remove_credentials(run_dir)


def _cleanup_old_runs() -> None:
    """
    Delete the oldest run directories under RUNS_ROOT beyond the retention
    limit (NVSSVT_MAX_RETAINED_RUNS, default DEFAULT_MAX_RETAINED_RUNS) so
    disk usage doesn't grow unbounded. Runs that are reserved or still in
    progress are kept regardless of age/position, as are directories modified
    within the last NVSSVT_MIN_RUN_AGE_SECONDS.

    Also removes the credentials directory of every run that is neither
    reserved nor in progress, whatever its age, so DUT credentials do not
    outlive the NVSSVT process that needed them. That includes runs this
    launcher process has no record of: leftovers of an earlier one. This
    assumes a single launcher process owns RUNS_ROOT, as the image's CMD runs.
    """
    retain = _max_retained_runs()
    min_age = _min_run_age_seconds()
    if not RUNS_ROOT.is_dir():
        return

    dated_dirs = []
    for run_dir in RUNS_ROOT.iterdir():
        mtime = _mtime(run_dir)
        if mtime is not None and run_dir.is_dir():
            dated_dirs.append((mtime, run_dir))
            _remove_credentials_unless_in_progress(run_dir)
    dated_dirs.sort(key=lambda dated: dated[0], reverse=True)

    now = time.time()
    for mtime, run_dir in dated_dirs[retain:]:
        if now - mtime < min_age:
            continue
        # Check and unregister under the lock so a launch can't reserve or
        # register this run_id in between.
        with _runs_lock:
            record = _runs.get(run_dir.name)
            if run_dir.name in _reserved_run_ids or (record and record["process"].poll() is None):
                continue
            _runs.pop(run_dir.name, None)
        shutil.rmtree(run_dir, ignore_errors=True)


def _tail(path: Path, size: int = TAIL_BYTES) -> Optional[str]:
    if not path.exists():
        return None
    try:
        with open(path, "rb") as f:
            f.seek(0, 2)
            file_size = f.tell()
            f.seek(max(0, file_size - size))
            return f.read().decode("utf-8", errors="replace")
    except OSError:
        return None


def _find_result_dir(run_dir: Path) -> Optional[Path]:
    candidates = sorted(run_dir.glob("NVSSVT_Logs_*"))
    return candidates[0] if candidates else None


def _read_json(path: Path) -> Optional[dict]:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        # Node_service_status.json can be read mid-write by NVSSVT; treat a
        # transient parse failure as "not available yet" rather than an error.
        return None


@app.post("/runs", response_model=LaunchResponse)
def launch_run(req: LaunchRequest) -> LaunchResponse:
    """
    Launch an NVSSVT process for the given DUT/config attributes.
    """
    if not NVSSVT_BIN:
        raise HTTPException(status_code=500, detail="NVSSVT_BIN environment variable is not set")
    if not Path(NVSSVT_BIN).exists():
        raise HTTPException(status_code=500, detail=f"NVSSVT binary not found at {NVSSVT_BIN}")
    dut_config_text = _render_dut_config(req)

    _cleanup_old_runs()

    run_id = req.run_id or uuid.uuid4().hex[:12]
    # run_id becomes a directory name under RUNS_ROOT, so reject anything that
    # could escape it (path separators, "..", absolute paths).
    if not RUN_ID_PATTERN.fullmatch(run_id):
        raise HTTPException(
            status_code=400,
            detail="run_id must be 1-64 characters of [A-Za-z0-9._-] and start with a letter or digit",
        )

    # Reserve the run_id under the lock so concurrent requests can't both pass
    # the duplicate check before either registers its run.
    with _runs_lock:
        if run_id in _runs or run_id in _reserved_run_ids:
            raise HTTPException(status_code=409, detail=f"run_id '{run_id}' already exists")
        _reserved_run_ids.add(run_id)

    run_dir = RUNS_ROOT / run_id
    try:
        RUNS_ROOT.mkdir(parents=True, exist_ok=True)
        # exist_ok=False: a directory left by an earlier server process (whose
        # _runs registry is gone) must not be reused or overwritten.
        run_dir.mkdir()
    except FileExistsError as exc:
        with _runs_lock:
            _reserved_run_ids.discard(run_id)
        raise HTTPException(status_code=409, detail=f"run_id '{run_id}' already exists") from exc
    except BaseException:
        with _runs_lock:
            _reserved_run_ids.discard(run_id)
        raise

    try:
        dut_config = _write_dut_config(run_dir, dut_config_text)
        argv = _build_argv(req, dut_config, run_dir)
        stdout_path = run_dir / "server_stdout.log"
        stderr_path = run_dir / "server_stderr.log"

        with open(stdout_path, "w", encoding="utf-8") as stdout_f, open(
            stderr_path, "w", encoding="utf-8"
        ) as stderr_f:
            process = subprocess.Popen(argv, cwd=str(REPO_ROOT), stdout=stdout_f, stderr=stderr_f)
    except BaseException:
        # Only this request created run_dir, so it is safe to remove.
        with _runs_lock:
            _reserved_run_ids.discard(run_id)
        shutil.rmtree(run_dir, ignore_errors=True)
        raise

    started_at = datetime.now()
    with _runs_lock:
        _reserved_run_ids.discard(run_id)
        _runs[run_id] = {
            "process": process,
            "run_dir": run_dir,
            "stdout_path": stdout_path,
            "stderr_path": stderr_path,
            "started_at": started_at,
        }

    # Deterministic removal; the cleanup on later requests stays as a backstop.
    threading.Thread(
        target=_remove_credentials_on_exit, args=(process, run_dir), name=f"credentials-{run_id}", daemon=True
    ).start()

    return LaunchResponse(
        run_id=run_id,
        pid=process.pid,
        log_dir=str(run_dir),
        started_at=started_at.isoformat(),
    )


@app.get("/runs/{run_id}")
def get_run_status(run_id: str) -> dict:
    """
    Track progress of a previously launched NVSSVT run and return results
    once available.
    """
    # Backstop for the per-run watcher thread: also removes the credentials of
    # a run that ended while this launcher was not running.
    _cleanup_old_runs()
    with _runs_lock:
        record = _runs.get(run_id)
    if record is None:
        raise HTTPException(status_code=404, detail=f"Unknown run_id '{run_id}'")

    process = record["process"]
    return_code = process.poll()
    run_dir = record["run_dir"]
    result_dir = _find_result_dir(run_dir)

    if return_code is None:
        state = "running" if result_dir else "starting"
    else:
        state = "completed" if return_code == 0 else "failed"

    duts = {}
    overall_progress = None
    if result_dir:
        service_status = _read_json(result_dir / NODE_SERVICE_STATUS_FILE) or {}
        duts = service_status
        progresses = [
            info["OVERALL_NVSSVT_PROGRESS"]
            for info in service_status.values()
            if isinstance(info, dict) and isinstance(info.get("OVERALL_NVSSVT_PROGRESS"), (int, float))
        ]
        if progresses:
            overall_progress = sum(progresses) / len(progresses)

    summary = None
    if return_code is not None and result_dir:
        for filename in RESULT_SUMMARY_FILENAMES:
            summary_path = result_dir / filename
            if summary_path.exists():
                summary = _read_json(summary_path)
                break

    error = None
    if return_code not in (None, 0):
        error = _tail(record["stderr_path"]) or _tail(record["stdout_path"])

    return {
        "run_id": run_id,
        "pid": process.pid,
        "state": state,
        "return_code": return_code,
        "started_at": record["started_at"].isoformat(),
        "log_dir": str(result_dir) if result_dir else str(run_dir),
        "overall_progress": overall_progress,
        "duts": duts,
        "summary": summary,
        "error": error,
    }


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="127.0.0.1", port=8000)
