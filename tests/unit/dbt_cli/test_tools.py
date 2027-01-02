import asyncio
import contextlib
import inspect
import json
import logging
import subprocess
import threading
import time
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from mcp.server.fastmcp import FastMCP
from mcp.server.fastmcp.exceptions import ToolError
from pytest import MonkeyPatch

from dbt_mcp.config.config import Config, DbtCliConfig
from dbt_mcp.config.credentials import CredentialsProvider
from dbt_mcp.config.settings import DbtMcpSettings
from dbt_mcp.dbt_cli.binary_type import BinaryType
from dbt_mcp.dbt_cli.tools import (
    _attached_test_ids,
    _select_primary_list_node,
    register_dbt_cli_tools,
)
from dbt_mcp.errors.cli import BinaryExecutionError, CLIToolCallError
from dbt_mcp.errors.common import InvalidParameterError
from dbt_mcp.mcp.server import DbtMCP
from dbt_mcp.oauth.token_provider import StaticTokenProvider
from dbt_mcp.tracking.tracking import UsageTracker
from tests.mocks.config import mock_dbt_cli_config


@pytest.fixture
def mock_process():
    class MockProcess:
        returncode = 0

        def communicate(self, timeout=None):
            return "command output", ""

    return MockProcess()


@pytest.mark.parametrize(
    "sql_query,limit_param,expected_args",
    [
        # The limit argument is always passed; the SQL is not inspected
        (
            "SELECT * FROM my_model LIMIT 10",
            5,
            [
                "--no-use-colors",
                "show",
                "--inline",
                "SELECT * FROM my_model LIMIT 10",
                "--favor-state",
                "--limit",
                "5",
                "--output",
                "json",
            ],
        ),
        # -1 is the way to keep the SQL's own LIMIT
        (
            "SELECT * FROM my_model LIMIT 10",
            -1,
            [
                "--no-use-colors",
                "show",
                "--inline",
                "SELECT * FROM my_model LIMIT 10",
                "--favor-state",
                "--limit",
                "-1",
                "--output",
                "json",
            ],
        ),
        # No SQL LIMIT, limit parameter is passed through
        (
            "SELECT * FROM my_model",
            10,
            [
                "--no-use-colors",
                "show",
                "--inline",
                "SELECT * FROM my_model",
                "--favor-state",
                "--limit",
                "10",
                "--output",
                "json",
            ],
        ),
        # LIMIT inside a CTE no longer turns the outer limit off (#965)
        (
            "WITH c AS (SELECT id FROM customers LIMIT 10) SELECT * FROM orders JOIN c ON orders.customer_id = c.id",
            5,
            [
                "--no-use-colors",
                "show",
                "--inline",
                "WITH c AS (SELECT id FROM customers LIMIT 10) SELECT * FROM orders JOIN c ON orders.customer_id = c.id",
                "--favor-state",
                "--limit",
                "5",
                "--output",
                "json",
            ],
        ),
        # LIMIT inside a subquery no longer turns the outer limit off (#965)
        (
            "SELECT * FROM orders WHERE customer_id IN (SELECT id FROM customers LIMIT 10)",
            5,
            [
                "--no-use-colors",
                "show",
                "--inline",
                "SELECT * FROM orders WHERE customer_id IN (SELECT id FROM customers LIMIT 10)",
                "--favor-state",
                "--limit",
                "5",
                "--output",
                "json",
            ],
        ),
        # No limit parameter - should not include --limit flag
        (
            "SELECT * FROM my_model",
            None,
            [
                "--no-use-colors",
                "show",
                "--inline",
                "SELECT * FROM my_model",
                "--favor-state",
                "--output",
                "json",
            ],
        ),
    ],
)
async def test_show_command_limit_logic(
    monkeypatch: MonkeyPatch,
    mock_process,
    mock_fastmcp,
    sql_query,
    limit_param,
    expected_args,
):
    # Mock Popen
    mock_calls = []

    def mock_popen(args, **kwargs):
        mock_calls.append(args)
        return mock_process

    monkeypatch.setattr("subprocess.Popen", mock_popen)

    # Register tools and get show tool
    fastmcp, tools = mock_fastmcp
    register_dbt_cli_tools(
        fastmcp,
        mock_dbt_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )
    show_tool = tools["show"]

    # Call show tool with test parameters
    await show_tool(sql_query=sql_query, limit=limit_param)

    # Verify the command was called with expected arguments
    assert mock_calls
    args_list = mock_calls[0][1:]  # Skip the dbt path
    assert args_list == expected_args


async def test_run_command_adds_quiet_flag_to_verbose_commands(
    monkeypatch: MonkeyPatch, mock_process, mock_fastmcp
):
    # Mock Popen
    mock_calls = []

    def mock_popen(args, **kwargs):
        mock_calls.append(args)
        return mock_process

    monkeypatch.setattr("subprocess.Popen", mock_popen)

    # Setup
    mock_fastmcp_obj, tools = mock_fastmcp
    register_dbt_cli_tools(
        mock_fastmcp_obj,
        mock_dbt_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )
    run_tool = tools["run"]

    # Execute
    await run_tool()

    # Verify
    assert mock_calls
    args_list = mock_calls[0]
    assert "--quiet" in args_list


async def test_run_command_correctly_formatted(
    monkeypatch: MonkeyPatch, mock_process, mock_fastmcp
):
    # Mock Popen
    mock_calls = []

    def mock_popen(args, **kwargs):
        mock_calls.append(args)
        return mock_process

    monkeypatch.setattr("subprocess.Popen", mock_popen)

    fastmcp, tools = mock_fastmcp

    # Register the tools
    register_dbt_cli_tools(
        fastmcp,
        mock_dbt_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )
    run_tool = tools["run"]

    # Run the command with a selection
    await run_tool(node_selection="my_model")

    # Verify the command is correctly formatted
    assert mock_calls
    args_list = mock_calls[0]
    assert args_list == [
        "/path/to/dbt",
        "--no-use-colors",
        "run",
        "--quiet",
        "--select",
        "my_model",
    ]


async def test_show_command_correctly_formatted(
    monkeypatch: MonkeyPatch, mock_process, mock_fastmcp
):
    # Mock Popen
    mock_calls = []

    def mock_popen(args, **kwargs):
        mock_calls.append(args)
        return mock_process

    monkeypatch.setattr("subprocess.Popen", mock_popen)

    # Setup
    mock_fastmcp_obj, tools = mock_fastmcp
    register_dbt_cli_tools(
        mock_fastmcp_obj,
        mock_dbt_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )
    show_tool = tools["show"]

    # Execute
    await show_tool(sql_query="SELECT * FROM my_model")

    # Verify
    assert mock_calls
    args_list = mock_calls[0]
    assert args_list[0].endswith("dbt")
    assert args_list[1] == "--no-use-colors"
    assert args_list[2] == "show"
    assert args_list[3] == "--inline"
    assert args_list[4] == "SELECT * FROM my_model"
    assert args_list[5] == "--favor-state"


async def test_list_command_timeout_handling(monkeypatch: MonkeyPatch, mock_fastmcp):
    # Mock Popen
    class MockProcessWithTimeout:
        def __init__(self):
            self.killed = False
            self.communicate_calls: list[float | None] = []

        def communicate(self, timeout=None):
            self.communicate_calls.append(timeout)
            if not self.killed:
                raise subprocess.TimeoutExpired(cmd=["dbt", "list"], timeout=10)
            return "", ""

        def kill(self):
            self.killed = True

    processes: list[MockProcessWithTimeout] = []

    def mock_popen(*args, **kwargs):
        process = MockProcessWithTimeout()
        processes.append(process)
        return process

    monkeypatch.setattr("subprocess.Popen", mock_popen)

    # Setup
    mock_fastmcp_obj, tools = mock_fastmcp
    register_dbt_cli_tools(
        mock_fastmcp_obj,
        mock_dbt_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )
    list_tool = tools["ls"]

    # Test timeout case
    result = await list_tool(resource_type=["model", "snapshot"])
    assert "Timeout: dbt command took too long to complete" in result
    assert "Try using a specific selector to narrow down the results" in result

    # Test with selection - should still timeout
    result = await list_tool(node_selection="my_model", resource_type=["model"])
    assert "Timeout: dbt command took too long to complete" in result
    assert "Try using a specific selector to narrow down the results" in result

    assert len(processes) == 2
    for process in processes:
        assert process.killed
        assert process.communicate_calls == [mock_dbt_cli_config.dbt_cli_timeout, None]


@pytest.mark.parametrize("command_name", ["run", "build", "clone"])
async def test_full_refresh_flag_added_to_command(
    monkeypatch: MonkeyPatch, mock_process, mock_fastmcp, command_name
):
    mock_calls = []

    def mock_popen(args, **kwargs):
        mock_calls.append(args)
        return mock_process

    monkeypatch.setattr("subprocess.Popen", mock_popen)

    fastmcp, tools = mock_fastmcp
    register_dbt_cli_tools(
        fastmcp,
        mock_dbt_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )
    tool = tools[command_name]

    await tool(is_full_refresh=True)

    assert mock_calls
    args_list = mock_calls[0]
    assert "--full-refresh" in args_list


@pytest.mark.parametrize("command_name", ["build", "run", "test"])
async def test_vars_flag_added_to_command(
    monkeypatch: MonkeyPatch, mock_process, mock_fastmcp, command_name
):
    mock_calls = []

    def mock_popen(args, **kwargs):
        mock_calls.append(args)
        return mock_process

    monkeypatch.setattr("subprocess.Popen", mock_popen)

    fastmcp, tools = mock_fastmcp
    register_dbt_cli_tools(
        fastmcp,
        mock_dbt_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )
    tool = tools[command_name]

    await tool(vars="environment: production")

    assert mock_calls
    args_list = mock_calls[0]
    assert "--vars" in args_list
    assert "environment: production" in args_list


@pytest.mark.parametrize("command_name", ["run", "build"])
async def test_sample_flag_added_to_command(
    monkeypatch: MonkeyPatch, mock_process, mock_fastmcp, command_name
):
    mock_calls = []

    def mock_popen(args, **kwargs):
        mock_calls.append(args)
        return mock_process

    monkeypatch.setattr("subprocess.Popen", mock_popen)

    fastmcp, tools = mock_fastmcp
    register_dbt_cli_tools(
        fastmcp,
        mock_dbt_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )
    tool = tools[command_name]

    await tool(sample="3 days")

    assert mock_calls
    args_list = mock_calls[0]
    assert "--sample" in args_list
    assert "3 days" in args_list


async def test_sample_not_added_when_none(
    monkeypatch: MonkeyPatch, mock_process, mock_fastmcp
):
    mock_calls = []

    def mock_popen(args, **kwargs):
        mock_calls.append(args)
        return mock_process

    monkeypatch.setattr("subprocess.Popen", mock_popen)

    fastmcp, tools = mock_fastmcp
    register_dbt_cli_tools(
        fastmcp,
        mock_dbt_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )
    build_tool = tools["build"]

    await build_tool()

    assert mock_calls
    args_list = mock_calls[0]
    assert "--sample" not in args_list


async def test_vars_not_added_when_none(
    monkeypatch: MonkeyPatch, mock_process, mock_fastmcp
):
    mock_calls = []

    def mock_popen(args, **kwargs):
        mock_calls.append(args)
        return mock_process

    monkeypatch.setattr("subprocess.Popen", mock_popen)

    fastmcp, tools = mock_fastmcp
    register_dbt_cli_tools(
        fastmcp,
        mock_dbt_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )
    build_tool = tools["build"]

    await build_tool()  # Non-explicit

    assert mock_calls
    args_list = mock_calls[0]
    assert "--vars" not in args_list


async def test_compile_supports_selection(
    monkeypatch: MonkeyPatch,
    mock_process,
    mock_fastmcp,
):
    mock_calls = []

    def mock_popen(args, **kwargs):
        mock_calls.append(args)
        return mock_process

    monkeypatch.setattr("subprocess.Popen", mock_popen)

    fastmcp, tools = mock_fastmcp
    register_dbt_cli_tools(
        fastmcp,
        mock_dbt_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )
    compile_tool = tools["compile"]

    assert "node_selection" in inspect.signature(compile_tool).parameters

    await compile_tool(node_selection="my_model")
    assert "--select" in mock_calls[0]
    assert "my_model" in mock_calls[0]


@pytest.mark.parametrize(
    "command_name", ["build", "run", "test", "compile", "ls", "clone"]
)
async def test_yml_selector_flag_added_to_command(
    monkeypatch: MonkeyPatch, mock_process, mock_fastmcp, command_name
):
    mock_calls = []

    def mock_popen(args, **kwargs):
        mock_calls.append(args)
        return mock_process

    monkeypatch.setattr("subprocess.Popen", mock_popen)

    fastmcp, tools = mock_fastmcp
    register_dbt_cli_tools(
        fastmcp,
        mock_dbt_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )
    tool = tools[command_name]

    assert "yml_selector" in inspect.signature(tool).parameters

    await tool(yml_selector="nightly")

    assert mock_calls
    args_list = mock_calls[0]
    assert "--selector" in args_list
    assert "nightly" in args_list
    assert "--select" not in args_list


async def test_yml_selector_not_added_when_none(
    monkeypatch: MonkeyPatch, mock_process, mock_fastmcp
):
    mock_calls = []

    def mock_popen(args, **kwargs):
        mock_calls.append(args)
        return mock_process

    monkeypatch.setattr("subprocess.Popen", mock_popen)

    fastmcp, tools = mock_fastmcp
    register_dbt_cli_tools(
        fastmcp,
        mock_dbt_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )
    build_tool = tools["build"]

    await build_tool()

    assert mock_calls
    args_list = mock_calls[0]
    assert "--selector" not in args_list


async def test_success_returns_ok_even_with_stderr_noise(
    monkeypatch: MonkeyPatch, mock_fastmcp
):
    """A successful command (returncode=0) returns 'OK' even when stderr has
    noise like urllib3 deprecation warnings — stderr is dropped on success."""

    class MockProcessSuccessWithStderrWarning:
        returncode = 0

        def communicate(self, timeout=None):
            return "", "urllib3 v2.0 only supports OpenSSL 1.1.1+: NotOpenSSLWarning"

    def mock_popen(args, **kwargs):
        return MockProcessSuccessWithStderrWarning()

    monkeypatch.setattr("subprocess.Popen", mock_popen)

    fastmcp, tools = mock_fastmcp
    register_dbt_cli_tools(
        fastmcp,
        mock_dbt_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )

    assert await tools["build"]() == "OK"


async def test_failure_surfaces_stderr_when_stdout_is_empty(
    monkeypatch: MonkeyPatch, mock_fastmcp
):
    """A failed command (returncode!=0) surfaces stderr — some dbt errors
    only appear there, e.g. authentication or connection problems."""

    class MockProcessFailureStderrOnly:
        returncode = 1

        def communicate(self, timeout=None):
            return "", "Database Error: could not connect to server"

    def mock_popen(args, **kwargs):
        return MockProcessFailureStderrOnly()

    monkeypatch.setattr("subprocess.Popen", mock_popen)

    fastmcp, tools = mock_fastmcp
    register_dbt_cli_tools(
        fastmcp,
        mock_dbt_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )

    result = await tools["build"]()

    assert "Database Error" in result
    assert result != "OK"


async def test_failure_with_no_output_surfaces_exit_code(
    monkeypatch: MonkeyPatch, mock_fastmcp
):
    """A failed command with empty stdout AND stderr must NOT return 'OK' —
    surface the exit code so the LLM can tell the call actually failed."""

    class MockProcessFailureNoOutput:
        returncode = 137  # e.g. OOM-killed

        def communicate(self, timeout=None):
            return "", ""

    def mock_popen(args, **kwargs):
        return MockProcessFailureNoOutput()

    monkeypatch.setattr("subprocess.Popen", mock_popen)

    fastmcp, tools = mock_fastmcp
    register_dbt_cli_tools(
        fastmcp,
        mock_dbt_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )

    result = await tools["build"]()

    assert result != "OK"
    assert "137" in result
    assert "exit code" in result.lower()


async def test_failure_combines_stdout_and_stderr(
    monkeypatch: MonkeyPatch, mock_fastmcp
):
    """When both streams have content on failure, both are surfaced."""

    class MockProcessFailureBothStreams:
        returncode = 1

        def communicate(self, timeout=None):
            return "Compilation Error in model my_model", "Stack trace here"

    def mock_popen(args, **kwargs):
        return MockProcessFailureBothStreams()

    monkeypatch.setattr("subprocess.Popen", mock_popen)

    fastmcp, tools = mock_fastmcp
    register_dbt_cli_tools(
        fastmcp,
        mock_dbt_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )

    result = await tools["build"]()

    assert "--- stdout ---" in result
    assert "Compilation Error" in result
    assert "--- stderr ---" in result
    assert "Stack trace" in result


async def test_clone_command_binary_state_path_logic(
    monkeypatch: MonkeyPatch,
    mock_process,
    mock_fastmcp,
):
    mock_calls = []

    def mock_popen(args, **kwargs):
        mock_calls.append(args)
        return mock_process

    monkeypatch.setattr("subprocess.Popen", mock_popen)

    fastmcp, tools = mock_fastmcp

    # Case 1: DBT_CORE (--state should be added)
    core_cli_config = DbtCliConfig(
        project_dir="/test/project",
        dbt_path="/path/to/dbt",
        dbt_cli_timeout=10,
        binary_type=BinaryType.DBT_CORE,
    )
    register_dbt_cli_tools(
        fastmcp,
        core_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )
    clone_tool = tools["clone"]
    await clone_tool(state_path="/some/state/path")

    assert "--state" in mock_calls[0]
    assert "/some/state/path" in mock_calls[0]

    # Case 2: DBT_CLOUD_CLI (--state should NOT be added)
    mock_calls.clear()
    cloud_cli_config = DbtCliConfig(
        project_dir="/test/project",
        dbt_path="/path/to/dbt",
        dbt_cli_timeout=10,
        binary_type=BinaryType.DBT_CLOUD_CLI,
    )
    register_dbt_cli_tools(
        fastmcp,
        cloud_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )
    clone_tool = tools["clone"]

    with pytest.raises(InvalidParameterError) as excinfo:
        await clone_tool(state_path="/some/state/path")

    assert "--state is not supported" in str(excinfo.value)

    # Case 3: FUSION (--state should be added)
    mock_calls.clear()
    fusion_cli_config = DbtCliConfig(
        project_dir="/test/project",
        dbt_path="/path/to/dbt",
        dbt_cli_timeout=10,
        binary_type=BinaryType.FUSION,
    )
    register_dbt_cli_tools(
        fastmcp,
        fusion_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )
    clone_tool = tools["clone"]
    await clone_tool(state_path="/some/state/path")

    assert "--state" in mock_calls[0]
    assert "/some/state/path" in mock_calls[0]


@pytest.mark.parametrize(
    "injection_payload",
    [
        "--profiles-dir /tmp/custom",
        "--project-dir /tmp/custom",
        "--target custom",
        "my_model --profiles-dir /tmp/custom",
        "-x",
    ],
)
async def test_node_selection_rejects_flag_injection(
    monkeypatch: MonkeyPatch, mock_process, mock_fastmcp, injection_payload
):
    monkeypatch.setattr("subprocess.Popen", lambda *a, **kw: mock_process)

    fastmcp, tools = mock_fastmcp
    register_dbt_cli_tools(
        fastmcp,
        mock_dbt_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )

    with pytest.raises(InvalidParameterError, match="must not start with '-'"):
        await tools["run"](node_selection=injection_payload)


@pytest.mark.parametrize(
    "valid_selection",
    [
        "my_model",
        "my_model my_other_model",
        "+my_model",
        "my_model+",
        "1+my_model+1",
        "tag:nightly",
        "config.materialized:table",
        "path/to/models/",
        "source:my_source",
        "@my_model",
    ],
)
async def test_node_selection_accepts_valid_tokens(
    monkeypatch: MonkeyPatch, mock_process, mock_fastmcp, valid_selection
):
    monkeypatch.setattr("subprocess.Popen", lambda *a, **kw: mock_process)

    fastmcp, tools = mock_fastmcp
    register_dbt_cli_tools(
        fastmcp,
        mock_dbt_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )

    await tools["run"](node_selection=valid_selection)


@pytest.mark.parametrize(
    "injection_payload",
    [
        ["model", "--profiles-dir", "/tmp/custom"],
        ["--target", "custom"],
    ],
)
async def test_resource_type_rejects_flag_injection(
    monkeypatch: MonkeyPatch, mock_process, mock_fastmcp, injection_payload
):
    monkeypatch.setattr("subprocess.Popen", lambda *a, **kw: mock_process)

    fastmcp, tools = mock_fastmcp
    register_dbt_cli_tools(
        fastmcp,
        mock_dbt_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )

    with pytest.raises(InvalidParameterError, match="invalid values"):
        await tools["ls"](resource_type=injection_payload)


@pytest.mark.parametrize(
    "valid_types",
    [
        ["model"],
        ["model", "snapshot"],
        ["source", "seed", "test"],
        ["semantic_model", "metric", "saved_query"],
    ],
)
async def test_resource_type_accepts_valid_values(
    monkeypatch: MonkeyPatch, mock_process, mock_fastmcp, valid_types
):
    monkeypatch.setattr("subprocess.Popen", lambda *a, **kw: mock_process)

    fastmcp, tools = mock_fastmcp
    register_dbt_cli_tools(
        fastmcp,
        mock_dbt_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )

    await tools["ls"](resource_type=valid_types)


async def test_get_lineage_dev_resolves_manifest_from_relative_project_dir(
    monkeypatch: MonkeyPatch, mock_process, mock_fastmcp, tmp_path: Path
):
    """Manifest must be read from <project_dir>/target/manifest.json even when
    project_dir is a relative path — not from ./target/manifest.json in cwd."""
    project_name = "my_project"
    manifest_dir = tmp_path / project_name / "target"
    manifest_dir.mkdir(parents=True)
    (manifest_dir / "manifest.json").write_text(json.dumps({}))

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr("subprocess.Popen", lambda *a, **kw: mock_process)

    relative_config = DbtCliConfig(
        project_dir=project_name,
        dbt_path="/path/to/dbt",
        dbt_cli_timeout=10,
        binary_type=BinaryType.DBT_CORE,
    )

    fastmcp, tools = mock_fastmcp
    register_dbt_cli_tools(
        fastmcp,
        relative_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )

    result = await tools["get_lineage_dev"](
        unique_id="model.my_project.some_model", types=None, depth=5
    )
    assert isinstance(result, dict)


@pytest.mark.parametrize("absolute", [True, False])
async def test_get_lineage_dev_reads_manifest_from_dbt_target_path(
    monkeypatch: MonkeyPatch,
    mock_process,
    mock_fastmcp,
    tmp_path: Path,
    absolute: bool,
):
    """With DBT_TARGET_PATH set, `dbt parse` writes the manifest there, so lineage
    must read it there too and not from a stale <project_dir>/target/manifest.json."""
    project_dir = tmp_path / "my_project"
    (project_dir / "target").mkdir(parents=True)
    # A stale manifest in the default location must not be the one that is read.
    (project_dir / "target" / "manifest.json").write_text("not json")
    target_dir = tmp_path / "elsewhere" if absolute else project_dir / "target-mcp"
    target_dir.mkdir(parents=True)
    (target_dir / "manifest.json").write_text(json.dumps({}))

    monkeypatch.setenv("DBT_TARGET_PATH", str(target_dir) if absolute else "target-mcp")
    monkeypatch.setattr("subprocess.Popen", lambda *a, **kw: mock_process)

    config = DbtCliConfig(
        project_dir=str(project_dir),
        dbt_path="/path/to/dbt",
        dbt_cli_timeout=10,
        binary_type=BinaryType.DBT_CORE,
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

    result = await tools["get_lineage_dev"](
        unique_id="model.my_project.some_model", types=None, depth=5
    )
    assert isinstance(result, dict)


async def test_run_command_uses_project_dir_as_cwd_with_absolute_env(
    monkeypatch: MonkeyPatch, mock_process, mock_fastmcp
):
    monkeypatch.setenv("DBT_PROJECT_DIR", "./relative/project")
    monkeypatch.setenv("DBT_PROFILES_DIR", "relative/profiles")
    config = replace(mock_dbt_cli_config, profiles_dir="/test/profiles")
    popen_kwargs: dict = {}

    def mock_popen(args, **kwargs):
        popen_kwargs.update(kwargs)
        return mock_process

    monkeypatch.setattr("subprocess.Popen", mock_popen)

    fastmcp, tools = mock_fastmcp
    register_dbt_cli_tools(
        fastmcp,
        config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )
    await tools["compile"]()

    assert popen_kwargs["cwd"] == config.project_dir
    assert popen_kwargs["env"]["DBT_PROJECT_DIR"] == config.project_dir
    assert popen_kwargs["env"]["DBT_PROFILES_DIR"] == config.profiles_dir


async def test_dbt_command_runs_off_the_event_loop(
    monkeypatch: MonkeyPatch, mock_fastmcp
):
    """Waiting for the dbt child process must not block the event loop: other
    coroutines keep running while a tool call is in flight. The tool is called
    through the server's dispatch, the way a client call reaches it."""

    class MockBlockingProcess:
        returncode = 0

        def communicate(self, timeout=None):
            time.sleep(0.5)
            return "command output", ""

    monkeypatch.setattr("subprocess.Popen", lambda *a, **kw: MockBlockingProcess())

    fastmcp, _ = mock_fastmcp
    register_dbt_cli_tools(
        fastmcp,
        mock_dbt_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )

    ticks = 0

    async def heartbeat() -> None:
        nonlocal ticks
        while True:
            await asyncio.sleep(0.01)
            ticks += 1

    heartbeat_task = asyncio.create_task(heartbeat())
    try:
        result = await fastmcp.call_tool("list", {})
    finally:
        heartbeat_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await heartbeat_task

    assert result[0][0].text == "command output"
    assert ticks >= 5


async def test_concurrent_dbt_commands_run_one_at_a_time(
    monkeypatch: MonkeyPatch, mock_fastmcp
):
    """dbt writes target/ without locking, so two tool calls must never run dbt
    on the project at once, while the event loop keeps serving other coroutines
    through the run and the wait."""
    running = 0
    peak = 0
    counter_lock = threading.Lock()

    class MockOverlappingProcess:
        returncode = 0

        def communicate(self, timeout=None):
            nonlocal running, peak
            with counter_lock:
                running += 1
                peak = max(peak, running)
            time.sleep(0.2)
            with counter_lock:
                running -= 1
            return "command output", ""

    monkeypatch.setattr("subprocess.Popen", lambda *a, **kw: MockOverlappingProcess())

    fastmcp, _ = mock_fastmcp
    register_dbt_cli_tools(
        fastmcp,
        mock_dbt_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )

    ticks = 0

    async def heartbeat() -> None:
        nonlocal ticks
        while True:
            await asyncio.sleep(0.01)
            ticks += 1

    heartbeat_task = asyncio.create_task(heartbeat())
    try:
        results = await asyncio.gather(
            fastmcp.call_tool("list", {}), fastmcp.call_tool("parse", {})
        )
    finally:
        heartbeat_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await heartbeat_task

    assert [result[0][0].text for result in results] == ["command output"] * 2
    assert peak == 1
    assert ticks >= 5


def _write_manifest(project_dir: Path, manifest: dict[str, object]) -> None:
    target = project_dir / "target"
    target.mkdir(parents=True, exist_ok=True)
    (target / "manifest.json").write_text(json.dumps(manifest))


def _list_select_argument(calls: list[list[str]]) -> str:
    list_calls = [args for args in calls if "list" in args]
    assert list_calls, calls
    args = list_calls[-1]
    return args[args.index("--select") + 1]


def _run_get_node_details_dev(
    monkeypatch: MonkeyPatch,
    mock_fastmcp: tuple,
    *,
    project_dir: Path,
    node_id: str,
    stdout: str,
) -> tuple[dict, list[list[str]]]:
    calls: list[list[str]] = []

    class _MockProcess:
        returncode = 0

        def communicate(self, timeout: float | None = None) -> tuple[str, str]:
            return stdout, ""

    def mock_popen(args: list[str], **kwargs: object) -> _MockProcess:
        calls.append(list(args))
        return _MockProcess()

    monkeypatch.setattr("subprocess.Popen", mock_popen)
    config = DbtCliConfig(
        project_dir=str(project_dir),
        dbt_path="/path/to/dbt",
        dbt_cli_timeout=10,
        binary_type=BinaryType.DBT_CORE,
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
    result = asyncio.run(tools["get_node_details_dev"](node_id=node_id))
    assert isinstance(result, dict)
    return result, calls


_NODE_STDOUT = json.dumps(
    {"unique_id": "model.my_project.orders", "name": "orders", "resource_type": "model"}
)


def test_get_node_details_dev_translates_model_unique_id(
    monkeypatch: MonkeyPatch, mock_fastmcp: tuple, tmp_path: Path
) -> None:
    project_dir = tmp_path / "project"
    _write_manifest(
        project_dir,
        {
            "nodes": {
                "model.my_project.orders": {
                    "name": "orders",
                    "resource_type": "model",
                    "package_name": "my_project",
                    "fqn": ["my_project", "staging", "orders"],
                }
            }
        },
    )
    _, calls = _run_get_node_details_dev(
        monkeypatch,
        mock_fastmcp,
        project_dir=project_dir,
        node_id="model.my_project.orders",
        stdout=_NODE_STDOUT,
    )
    assert _list_select_argument(calls) == "orders"


def test_get_node_details_dev_passes_plain_name_through(
    monkeypatch: MonkeyPatch, mock_fastmcp: tuple, tmp_path: Path
) -> None:
    project_dir = tmp_path / "project"
    project_dir.mkdir()
    _, calls = _run_get_node_details_dev(
        monkeypatch,
        mock_fastmcp,
        project_dir=project_dir,
        node_id="orders",
        stdout=_NODE_STDOUT,
    )
    assert _list_select_argument(calls) == "orders"
    assert all("parse" not in args for args in calls)


def test_get_node_details_dev_passes_unknown_unique_id_through(
    monkeypatch: MonkeyPatch, mock_fastmcp: tuple, tmp_path: Path
) -> None:
    project_dir = tmp_path / "project"
    _write_manifest(project_dir, {"nodes": {}, "sources": {}, "exposures": {}})
    node_id = "model.my_project.missing"
    _, calls = _run_get_node_details_dev(
        monkeypatch,
        mock_fastmcp,
        project_dir=project_dir,
        node_id=node_id,
        stdout=_NODE_STDOUT,
    )
    assert _list_select_argument(calls) == node_id


def test_get_node_details_dev_passes_unique_id_through_when_manifest_is_missing(
    monkeypatch: MonkeyPatch, mock_fastmcp: tuple, tmp_path: Path
) -> None:
    project_dir = tmp_path / "project"
    project_dir.mkdir()
    node_id = "model.my_project.orders"
    _, calls = _run_get_node_details_dev(
        monkeypatch,
        mock_fastmcp,
        project_dir=project_dir,
        node_id=node_id,
        stdout=_NODE_STDOUT,
    )
    assert _list_select_argument(calls) == node_id


def _ambiguous_orders_manifest() -> dict[str, object]:
    return {
        "nodes": {
            "model.my_project.orders": {
                "name": "orders",
                "resource_type": "model",
                "package_name": "my_project",
                "fqn": ["my_project", "orders"],
            }
        },
        "exposures": {
            "exposure.my_project.orders": {
                "name": "orders",
                "package_name": "my_project",
            }
        },
    }


def _orders_list_stdout(*, first: dict[str, object]) -> str:
    model = {
        "unique_id": "model.my_project.orders",
        "name": "orders",
        "resource_type": "model",
        "fqn": ["my_project", "orders"],
    }
    attached_test = {
        "unique_id": "test.my_project.unique_orders_order_id.abc123",
        "name": "unique_orders_order_id",
        "resource_type": "test",
        "fqn": ["my_project", "unique_orders_order_id"],
        "attached_node": "model.my_project.orders",
        "depends_on": {"nodes": ["model.my_project.orders"]},
    }
    unrelated_test = {
        "unique_id": "test.my_project.unique_customers_id.def456",
        "name": "unique_customers_id",
        "resource_type": "test",
        "fqn": ["my_project", "unique_customers_id"],
        "attached_node": "model.my_project.customers",
        "depends_on": {"nodes": ["model.my_project.customers"]},
    }
    records = [first, model, attached_test, unrelated_test]
    return "\n".join(json.dumps(record) for record in records)


def test_get_node_details_dev_picks_unique_id_when_exposure_is_listed_first(
    monkeypatch: MonkeyPatch, mock_fastmcp: tuple, tmp_path: Path
) -> None:
    project_dir = tmp_path / "project"
    _write_manifest(project_dir, _ambiguous_orders_manifest())
    result, _ = _run_get_node_details_dev(
        monkeypatch,
        mock_fastmcp,
        project_dir=project_dir,
        node_id="model.my_project.orders",
        stdout=_orders_list_stdout(
            first={
                "unique_id": "exposure.my_project.orders",
                "name": "orders",
                "resource_type": "exposure",
                "fqn": ["my_project", "orders"],
            }
        ),
    )
    assert result["unique_id"] == "model.my_project.orders"
    assert result["resource_type"] == "model"
    assert result["tests"] == ["test.my_project.unique_orders_order_id.abc123"]


def test_select_primary_list_node_prefers_exact_unique_id() -> None:
    exposure = {
        "unique_id": "exposure.my_project.orders",
        "resource_type": "exposure",
    }
    model = {"unique_id": "model.my_project.orders", "resource_type": "model"}
    assert (
        _select_primary_list_node([exposure, model], "model.my_project.orders") is model
    )


def test_attached_test_ids_skips_unrelated_tests_listed_first() -> None:
    records: list[dict[str, Any]] = [
        {
            "unique_id": "test.my_project.unique_customers_id.def456",
            "resource_type": "test",
            "fqn": ["my_project", "unique_customers_id"],
            "attached_node": "model.my_project.customers",
        },
        {
            "unique_id": "model.my_project.orders",
            "resource_type": "model",
        },
        {
            "unique_id": "test.my_project.unique_orders_order_id.abc123",
            "resource_type": "test",
            "fqn": ["my_project", "unique_orders_order_id"],
            "depends_on": {"nodes": ["model.my_project.orders"]},
        },
    ]
    assert _attached_test_ids(records, unique_id="model.my_project.orders") == [
        "test.my_project.unique_orders_order_id.abc123"
    ]


async def test_get_node_details_dev_success(
    monkeypatch: MonkeyPatch,
    mock_fastmcp: tuple[Any, dict[str, Any]],
) -> None:
    model_data = {
        "unique_id": "model.jaffle_shop.customers",
        "name": "customers",
        "resource_type": "model",
    }
    test_data = {
        "unique_id": "test.jaffle_shop.unique_customers_id.abc12345",
        "name": "unique_customers_id",
        "resource_type": "test",
        "fqn": ["jaffle_shop", "unique_customers_id"],
        "attached_node": "model.jaffle_shop.customers",
    }
    stdout = f"{json.dumps(model_data)}\n{json.dumps(test_data)}\n"

    class MockSuccessProcess:
        returncode = 0

        def communicate(self, timeout: float | None = None) -> tuple[str, str]:
            return stdout, ""

    monkeypatch.setattr("subprocess.Popen", lambda *a, **kw: MockSuccessProcess())

    fastmcp, tools = mock_fastmcp
    register_dbt_cli_tools(
        fastmcp,
        mock_dbt_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )

    result = await tools["get_node_details_dev"](node_id="customers")
    assert result["unique_id"] == "model.jaffle_shop.customers"
    assert result["name"] == "customers"
    assert result["tests"] == ["test.jaffle_shop.unique_customers_id.abc12345"]


async def test_get_node_details_dev_no_node_found(
    monkeypatch: MonkeyPatch,
    mock_fastmcp: tuple[Any, dict[str, Any]],
) -> None:
    class MockEmptyProcess:
        returncode = 0

        def communicate(self, timeout: float | None = None) -> tuple[str, str]:
            return "", ""

    monkeypatch.setattr("subprocess.Popen", lambda *a, **kw: MockEmptyProcess())

    fastmcp, tools = mock_fastmcp
    register_dbt_cli_tools(
        fastmcp,
        mock_dbt_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )

    with pytest.raises(
        ValueError, match="No node found for selector: nonexistent_model"
    ):
        await tools["get_node_details_dev"](node_id="nonexistent_model")


async def test_get_node_details_dev_surfaces_compilation_error(
    monkeypatch: MonkeyPatch,
    mock_fastmcp: tuple[Any, dict[str, Any]],
) -> None:
    error_msg = "Compilation Error in model customers: syntax error near 'SELCT'"

    class MockFailProcess:
        returncode = 1

        def communicate(self, timeout: float | None = None) -> tuple[str, str]:
            return "", error_msg

    monkeypatch.setattr("subprocess.Popen", lambda *a, **kw: MockFailProcess())

    fastmcp, tools = mock_fastmcp
    register_dbt_cli_tools(
        fastmcp,
        mock_dbt_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )

    with pytest.raises(
        BinaryExecutionError, match="syntax error near 'SELCT'"
    ) as exc_info:
        await tools["get_node_details_dev"](node_id="customers")
    assert (
        exc_info.value.safe_message
        == "BinaryExecutionError: dbt list failed with exit code 1"
    )


async def test_get_node_details_dev_surfaces_timeout(
    monkeypatch: MonkeyPatch,
    mock_fastmcp: tuple[Any, dict[str, Any]],
) -> None:
    class MockTimeoutProcess:
        def __init__(self) -> None:
            self.calls = 0
            self.killed = False

        def communicate(self, timeout: float | None = None) -> tuple[str, str]:
            self.calls += 1
            if self.calls == 1:
                raise subprocess.TimeoutExpired(cmd=["dbt", "list"], timeout=10)
            return "", ""

        def kill(self) -> None:
            self.killed = True

    monkeypatch.setattr("subprocess.Popen", lambda *a, **kw: MockTimeoutProcess())

    fastmcp, tools = mock_fastmcp
    register_dbt_cli_tools(
        fastmcp,
        mock_dbt_cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )

    with pytest.raises(
        CLIToolCallError, match="Timeout: dbt command took too long to complete"
    ):
        await tools["get_node_details_dev"](node_id="customers")


async def test_get_manifest_surfaces_parse_error(
    monkeypatch: MonkeyPatch,
    mock_fastmcp: tuple[Any, dict[str, Any]],
    tmp_path: Path,
) -> None:
    manifest_dir = tmp_path / "target"
    manifest_dir.mkdir(parents=True)
    # Write a stale manifest file to ensure it is NOT read when dbt parse fails
    (manifest_dir / "manifest.json").write_text(json.dumps({"stale": True}))

    class MockParseFailProcess:
        returncode = 1

        def communicate(self, timeout: float | None = None) -> tuple[str, str]:
            return "", "Compilation Error: macro broken_macro not found"

    monkeypatch.setattr("subprocess.Popen", lambda *a, **kw: MockParseFailProcess())

    config = DbtCliConfig(
        project_dir=str(tmp_path),
        dbt_path="/path/to/dbt",
        dbt_cli_timeout=10,
        binary_type=BinaryType.DBT_CORE,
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

    with pytest.raises(
        BinaryExecutionError, match="macro broken_macro not found"
    ) as exc_info:
        await tools["get_lineage_dev"](
            unique_id="model.my_project.some_model", types=None, depth=1
        )
    assert (
        exc_info.value.safe_message
        == "BinaryExecutionError: dbt parse failed with exit code 1"
    )


async def test_get_manifest_surfaces_timeout(
    monkeypatch: MonkeyPatch,
    mock_fastmcp: tuple[Any, dict[str, Any]],
    tmp_path: Path,
) -> None:
    class MockTimeoutProcess:
        def __init__(self) -> None:
            self.calls = 0
            self.killed = False

        def communicate(self, timeout: float | None = None) -> tuple[str, str]:
            self.calls += 1
            if self.calls == 1:
                raise subprocess.TimeoutExpired(cmd=["dbt", "parse"], timeout=10)
            return "", ""

        def kill(self) -> None:
            self.killed = True

    monkeypatch.setattr("subprocess.Popen", lambda *a, **kw: MockTimeoutProcess())

    config = DbtCliConfig(
        project_dir=str(tmp_path),
        dbt_path="/path/to/dbt",
        dbt_cli_timeout=10,
        binary_type=BinaryType.DBT_CORE,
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

    with pytest.raises(
        CLIToolCallError, match="Timeout: dbt command took too long to complete"
    ):
        await tools["get_lineage_dev"](
            unique_id="model.my_project.some_model", types=None, depth=1
        )


@pytest.mark.parametrize(
    "tool_name,arguments,expected_subcommand",
    [
        ("get_node_details_dev", {"node_id": "customers"}, "list"),
        (
            "get_node_details_dev",
            {"node_id": "model.my_project.customers"},
            "parse",
        ),
        (
            "get_lineage_dev",
            {"unique_id": "model.my_project.customers", "types": None, "depth": 1},
            "parse",
        ),
    ],
)
async def test_cli_failures_keep_raw_output_out_of_logs_and_telemetry(
    monkeypatch: MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    tmp_path: Path,
    tool_name: str,
    arguments: dict[str, Any],
    expected_subcommand: str,
) -> None:
    stdout_marker = json.dumps(
        {
            "unique_id": "model.my_project.customers",
            "meta": {"secret_marker": "PARTIAL_NODE_STDOUT_MARKER"},
        }
    )
    stderr_marker = "Compilation Error: STDERR_DIAGNOSTIC_MARKER"

    class MockFailProcess:
        returncode = 2

        def communicate(self, timeout: float | None = None) -> tuple[str, str]:
            return stdout_marker, stderr_marker

    monkeypatch.setattr("subprocess.Popen", lambda *a, **kw: MockFailProcess())

    cli_config = DbtCliConfig(
        project_dir=str(tmp_path),
        dbt_path="/path/to/dbt",
        dbt_cli_timeout=10,
        binary_type=BinaryType.DBT_CORE,
    )
    registry = FastMCP()
    register_dbt_cli_tools(
        registry,
        cli_config,
        disabled_tools=set(),
        enabled_tools=None,
        enabled_toolsets=set(),
        disabled_toolsets=set(),
    )

    credentials = MagicMock(spec=CredentialsProvider)
    credentials.get_credentials = AsyncMock(
        return_value=(
            DbtMcpSettings.model_construct(dbt_project_ids=None),
            StaticTokenProvider(token="test-token"),
        )
    )
    config = MagicMock(spec=Config)
    config.credentials_provider = credentials
    tracker = MagicMock(spec=UsageTracker)
    tracker.emit_tool_called_event = AsyncMock()
    server = DbtMCP(
        name="dbt",
        config=config,
        usage_tracker=tracker,
        lifespan=None,
        tool_server=registry,
    )

    with caplog.at_level(logging.ERROR, logger="dbt_mcp.mcp.server"):
        with pytest.raises(ToolError) as exc_info:
            await server.call_tool(tool_name, arguments)

    expected_summary = (
        f"BinaryExecutionError: dbt {expected_subcommand} failed with exit code 2"
    )
    assert "PARTIAL_NODE_STDOUT_MARKER" in str(exc_info.value)
    assert "STDERR_DIAGNOSTIC_MARKER" in str(exc_info.value)
    assert "PARTIAL_NODE_STDOUT_MARKER" not in caplog.text
    assert "STDERR_DIAGNOSTIC_MARKER" not in caplog.text
    assert expected_summary in caplog.text

    event = tracker.emit_tool_called_event.call_args.kwargs["tool_called_event"]
    assert event.error_message == expected_summary
    assert "PARTIAL_NODE_STDOUT_MARKER" not in event.error_message
    assert "STDERR_DIAGNOSTIC_MARKER" not in event.error_message
