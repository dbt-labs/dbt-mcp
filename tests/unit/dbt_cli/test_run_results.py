import json
import os
from pathlib import Path
from typing import Any

import pytest
from pytest import MonkeyPatch

from dbt_mcp.config.config import DbtCliConfig
from dbt_mcp.dbt_cli.binary_type import BinaryType
from dbt_mcp.dbt_cli.run_results import (
    MAX_LISTED_NODES,
    MAX_MESSAGE_CHARS,
    RunResult,
    RunResults,
    summarize_run_results,
)
from dbt_mcp.dbt_cli.tools import register_dbt_cli_tools


def _results(*statuses: str) -> list[dict[str, Any]]:
    return [
        {"unique_id": f"test.proj.t{i}", "status": s, "message": f"msg {i}"}
        for i, s in enumerate(statuses)
    ]


@pytest.mark.parametrize(
    "statuses,elapsed,expected",
    [
        (("pass", "pass"), 1.234, ["Results: 2 pass (2 total, 1.23s)"]),
        (
            ("pass", "warn"),
            None,
            ["Results: 1 pass, 1 warn (2 total)", "- warn test.proj.t1: msg 1"],
        ),
    ],
)
def test_summary_counts_ok_statuses_and_lists_the_rest(
    statuses: tuple[str, ...], elapsed: float | None, expected: list[str]
) -> None:
    summary = summarize_run_results(
        RunResults(
            results=[RunResult(**r) for r in _results(*statuses)],
            elapsed_time=elapsed,
        )
    )
    assert summary.splitlines() == expected


@pytest.mark.parametrize(
    "message,expected",
    [
        ("Error", "- fail test.p.t: Error (failures: 1)"),
        (
            "Got 1 result, configured to fail if != 0",
            "- fail test.p.t: Got 1 result, configured to fail if != 0",
        ),
    ],
)
def test_summary_adds_failure_count_when_message_lacks_it(
    message: str, expected: str
) -> None:
    summary = summarize_run_results(
        RunResults(
            results=[
                RunResult(
                    unique_id="test.p.t", status="fail", message=message, failures=1
                )
            ]
        )
    )
    assert summary.splitlines()[1] == expected


def test_summary_flags_empty_selection() -> None:
    assert "No nodes were selected" in summarize_run_results(RunResults(results=[]))


def test_summary_lists_failures_then_warnings_and_caps_them() -> None:
    statuses = ["skipped", "warn", *["error"] * MAX_LISTED_NODES, "fail"]
    summary = summarize_run_results(
        RunResults(results=[RunResult(**r) for r in _results(*statuses)])
    )
    lines = summary.splitlines()
    assert lines[0].startswith(f"Results: {MAX_LISTED_NODES} error, 1 skipped")
    listed = [line.split()[1] for line in lines[1:-1]]
    assert listed == ["error"] * MAX_LISTED_NODES
    assert lines[-1] == "- ...and 2 more"


def test_summary_flattens_and_clips_messages() -> None:
    summary = summarize_run_results(
        RunResults(
            results=[
                RunResult(
                    unique_id="test.p.t", status="warn", message="line\n" + "x" * 500
                )
            ]
        )
    )
    lines = summary.splitlines()
    assert len(lines) == 2
    detail = lines[1].removeprefix("- warn test.p.t: ")
    assert detail.startswith("line x")
    assert len(detail) == MAX_MESSAGE_CHARS
    assert detail.endswith("...")


def _register(
    project_dir: Path,
    mock_fastmcp: Any,
    binary_type: BinaryType = BinaryType.DBT_CORE,
) -> dict[str, Any]:
    config = DbtCliConfig(
        project_dir=str(project_dir),
        dbt_path="/path/to/dbt",
        dbt_cli_timeout=10,
        binary_type=binary_type,
    )
    fastmcp, tools = mock_fastmcp
    register_dbt_cli_tools(
        fastmcp,
        config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )
    return tools


def _fake_dbt(
    monkeypatch: MonkeyPatch,
    *,
    stdout: str,
    writes: Path | None,
    payload: dict[str, Any] | None = None,
) -> None:
    """Patch Popen with a process that optionally writes run_results.json,
    the way dbt does, while it 'runs'."""

    class FakeProcess:
        returncode = 0

        def communicate(self, timeout: float | None = None) -> tuple[str, str]:
            if writes is not None:
                writes.parent.mkdir(parents=True, exist_ok=True)
                writes.write_text(json.dumps(payload))
            return stdout, ""

    monkeypatch.setattr("subprocess.Popen", lambda *a, **kw: FakeProcess())


@pytest.mark.parametrize("tool", ["build", "run", "test", "clone"])
async def test_success_returns_run_results_summary(
    monkeypatch: MonkeyPatch, mock_fastmcp: Any, tmp_path: Path, tool: str
) -> None:
    run_results = tmp_path / "target" / "run_results.json"
    _fake_dbt(
        monkeypatch,
        stdout="",
        writes=run_results,
        payload={"results": _results("pass", "pass"), "elapsed_time": 0.5},
    )
    tools = _register(tmp_path, mock_fastmcp)

    assert await tools[tool]() == "Results: 2 pass (2 total, 0.50s)"


async def test_summary_keeps_remaining_quiet_output(
    monkeypatch: MonkeyPatch, mock_fastmcp: Any, tmp_path: Path
) -> None:
    _fake_dbt(
        monkeypatch,
        stdout="Created invocation id abc-123\n",
        writes=tmp_path / "target" / "run_results.json",
        payload={"results": _results("pass")},
    )
    tools = _register(tmp_path, mock_fastmcp)

    assert await tools["test"]() == (
        "Created invocation id abc-123\nResults: 1 pass (1 total)"
    )


async def test_stale_run_results_are_not_reported(
    monkeypatch: MonkeyPatch, mock_fastmcp: Any, tmp_path: Path
) -> None:
    stale = tmp_path / "target" / "run_results.json"
    stale.parent.mkdir(parents=True)
    stale.write_text(json.dumps({"results": _results("error")}))
    os.utime(stale, (1_000_000, 1_000_000))
    _fake_dbt(monkeypatch, stdout="", writes=None)
    tools = _register(tmp_path, mock_fastmcp)

    assert await tools["build"]() == "OK"


async def test_reads_run_results_from_dbt_target_path(
    monkeypatch: MonkeyPatch, mock_fastmcp: Any, tmp_path: Path
) -> None:
    monkeypatch.setenv("DBT_TARGET_PATH", "target-mcp")
    _fake_dbt(
        monkeypatch,
        stdout="",
        writes=tmp_path / "target-mcp" / "run_results.json",
        payload={"results": _results("pass")},
    )
    tools = _register(tmp_path, mock_fastmcp)

    assert await tools["run"]() == "Results: 1 pass (1 total)"


async def test_unparseable_run_results_fall_back_to_stdout(
    monkeypatch: MonkeyPatch, mock_fastmcp: Any, tmp_path: Path
) -> None:
    _fake_dbt(
        monkeypatch,
        stdout="",
        writes=tmp_path / "target" / "run_results.json",
        payload={"not": "run results"},
    )
    tools = _register(tmp_path, mock_fastmcp)

    assert await tools["build"]() == "OK"


async def test_cloud_cli_without_run_results_warns_instead_of_implying_success(
    monkeypatch: MonkeyPatch, mock_fastmcp: Any, tmp_path: Path
) -> None:
    _fake_dbt(monkeypatch, stdout="Created invocation id abc-123\n", writes=None)
    tools = _register(tmp_path, mock_fastmcp, BinaryType.DBT_CLOUD_CLI)

    result = await tools["test"]()

    assert result.startswith("Created invocation id abc-123\nRun results were not")
    assert "dbt Platform" in result
