"""Condense dbt's run_results.json into a short summary, since --quiet hides
per-node results and a clean run looks like one that selected nothing."""

import json
import logging
import os
from collections import Counter

from pydantic import BaseModel, ConfigDict, ValidationError

logger = logging.getLogger(__name__)

# Statuses listed node by node, failures first so the cap never hides one;
# every other status (pass, success, skipped, ...) is only counted.
_LISTED_STATUS_RANK = {"error": 0, "fail": 0, "runtime error": 0, "warn": 1}

# Cap the listed non-OK nodes so a large failing build cannot flood the context.
MAX_LISTED_NODES = 20
# dbt-core warn/skip messages can run long; clip each so the list stays small.
MAX_MESSAGE_CHARS = 200


class RunResult(BaseModel):
    model_config = ConfigDict(extra="ignore")

    unique_id: str
    status: str
    message: str | None = None
    failures: int | None = None


class RunResults(BaseModel):
    model_config = ConfigDict(extra="ignore")

    results: list[RunResult]
    elapsed_time: float | None = None


def run_results_mtime(path: str) -> float | None:
    try:
        return os.stat(path).st_mtime
    except OSError:
        return None


def load_run_results(path: str, *, previous_mtime: float | None) -> RunResults | None:
    """Load run_results.json only if it was written after `previous_mtime`.

    Comparing against the mtime seen before the command ran (rather than the
    wall clock) avoids filesystem timestamp granularity and ensures a file
    left by an earlier invocation is never reported as this one's result.
    """
    current_mtime = run_results_mtime(path)
    if current_mtime is None or current_mtime == previous_mtime:
        return None
    try:
        with open(path, encoding="utf-8") as f:
            return RunResults.model_validate(json.load(f))
    except (OSError, json.JSONDecodeError, ValidationError) as e:
        logger.debug("Could not read run results from %s: %s", path, e)
        return None


def summarize_run_results(run_results: RunResults) -> str:
    results = run_results.results
    if not results:
        return (
            "No nodes were selected, so nothing ran. "
            "Check node_selection or the YAML selector."
        )

    counts = Counter(r.status.lower() for r in results)
    count_text = ", ".join(f"{n} {status}" for status, n in counts.most_common())
    elapsed = (
        f", {run_results.elapsed_time:.2f}s"
        if run_results.elapsed_time is not None
        else ""
    )
    lines = [f"Results: {count_text} ({len(results)} total{elapsed})"]

    needs_attention = sorted(
        (r for r in results if r.status.lower() in _LISTED_STATUS_RANK),
        key=lambda r: _LISTED_STATUS_RANK[r.status.lower()],
    )
    for r in needs_attention[:MAX_LISTED_NODES]:
        message = " ".join((r.message or "").split())
        if len(message) > MAX_MESSAGE_CHARS:
            message = message[: MAX_MESSAGE_CHARS - 3] + "..."
        # dbt v2's message is only "Warn"/"Error", so the row count carries
        # the useful part; dbt-core's message already includes it.
        if r.failures and str(r.failures) not in message:
            message = f"{message} (failures: {r.failures})".strip()
        detail = f": {message}" if message else ""
        lines.append(f"- {r.status.lower()} {r.unique_id}{detail}")
    if len(needs_attention) > MAX_LISTED_NODES:
        lines.append(f"- ...and {len(needs_attention) - MAX_LISTED_NODES} more")
    return "\n".join(lines)
