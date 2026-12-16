import asyncio
import json
import os
import subprocess
from collections.abc import Iterable
from typing import Any
import logging

from mcp.server.fastmcp import FastMCP
from pydantic import Field, ValidationError

from dbt_mcp.config.config import DbtCliConfig
from dbt_mcp.dbt_cli.binary_type import BinaryType, get_color_disable_flag
from dbt_mcp.dbt_cli.models.lineage_types import ModelLineage
from dbt_mcp.dbt_cli.models.manifest import Manifest, looks_like_unique_id
from dbt_mcp.dbt_cli.run_results import (
    load_run_results,
    run_results_mtime,
    summarize_run_results,
)
from dbt_mcp.dbt_cli.subprocess_env import get_dbt_subprocess_env
from dbt_mcp.errors.common import InvalidParameterError
from dbt_mcp.prompts.prompts import get_prompt
from dbt_mcp.tools.access import AccessPolicy
from dbt_mcp.tools.annotations import create_tool_annotations
from dbt_mcp.tools.definitions import ToolDefinition
from dbt_mcp.tools.fields import (
    DEPTH_FIELD,
    TYPES_FIELD,
    UNIQUE_ID_REQUIRED_FIELD,
)
from dbt_mcp.tools.parameters import LineageResourceType
from dbt_mcp.tools.register import register_tools
from dbt_mcp.tools.tool_names import ToolName
from dbt_mcp.tools.toolsets import Toolset

logger = logging.getLogger(__name__)

# --quiet hides per-node results, so these return a run_results.json summary.
_RUN_RESULTS_COMMANDS = frozenset({"build", "clone", "run", "test"})

_CLOUD_CLI_NO_RESULTS = (
    "Run results were not available, and the dbt Cloud CLI exits successfully "
    "even when tests fail. Check this invocation in dbt Platform before "
    "assuming it succeeded."
)

_TEST_PARENT_RESOURCE_TYPES = frozenset({"model", "seed", "source", "snapshot"})

_VALID_RESOURCE_TYPES = frozenset(
    {
        "all",
        "analysis",
        "default",
        "exposure",
        "function",
        "metric",
        "model",
        "saved_query",
        "seed",
        "semantic_model",
        "snapshot",
        "source",
        "test",
        "unit_test",
    }
)


def _parse_dbt_list_records(output: str) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    for line in output.strip().split("\n"):
        if not line.strip():
            continue
        try:
            record = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(record, dict):
            records.append(record)
    return records


def _select_primary_list_node(
    records: list[dict[str, Any]], node_id: str
) -> dict[str, Any] | None:
    """Pick the requested node from `dbt list` JSON records.

    A resolved FQN selector can match more than one resource (for example a
    model and an exposure that share `my_project.orders`). Prefer the record
    whose unique_id equals the requested id so an unrelated first row is not
    treated as the primary result.
    """
    for record in records:
        if record.get("unique_id") == node_id:
            return record
    if records and looks_like_unique_id(node_id):
        # The caller asked for a specific node and dbt listed something else,
        # so the resolved selector was wrong or the manifest on disk is stale.
        logger.debug(
            "dbt list returned %d record(s) for %s, none with that unique_id; "
            "falling back to the first",
            len(records),
            node_id,
        )
    return records[0] if records else None


def _test_is_attached(record: dict[str, Any], unique_id: str) -> bool:
    if record.get("resource_type") != "test":
        return False
    if record.get("attached_node") == unique_id:
        return True
    depends_on = record.get("depends_on")
    if isinstance(depends_on, dict):
        nodes = depends_on.get("nodes")
        if isinstance(nodes, list) and unique_id in nodes:
            return True
    return False


def _attached_test_ids(records: list[dict[str, Any]], *, unique_id: str) -> list[str]:
    test_ids: list[str] = []
    for record in records:
        if not _test_is_attached(record, unique_id):
            continue
        fqn = record.get("fqn", [])
        test_ids.append(".".join(fqn) if fqn else record.get("unique_id", ""))
    return test_ids


def create_dbt_cli_tool_definitions(
    config: DbtCliConfig, dbt_lock: asyncio.Lock | None = None
) -> list[ToolDefinition]:
    """Build the dbt CLI tool definitions.

    dbt writes target/ without locking, so tools run their dbt commands under the
    shared ``dbt_lock``. The lock spans the await, not the child process: one left
    running by a timeout or a cancellation outlives it.
    """
    lock = asyncio.Lock() if dbt_lock is None else dbt_lock

    def _target_file(filename: str) -> str:
        """Path of a dbt artifact, honoring DBT_TARGET_PATH like dbt does."""
        target_path = os.environ.get("DBT_TARGET_PATH") or "target"
        return os.path.join(config.project_dir or ".", target_path, filename)

    def _run_dbt_command(
        command: list[str],
        node_selection: str | None = None,
        resource_type: list[str] | None = None,
        is_selectable: bool = False,
        is_full_refresh: bool | None = False,
        vars: str | None = None,
        sample: str | None = None,
        yml_selector: str | None = None,
        state_path: str | None = None,
    ) -> str:
        try:
            # Commands that should always be quiet to reduce output verbosity
            verbose_commands = [
                "build",
                "compile",
                "docs",
                "parse",
                "run",
                "test",
                "list",
                "clone",
            ]
            if (
                # dbt CLI (Cloud CLI) does not support --state
                config.binary_type != BinaryType.DBT_CLOUD_CLI
                and state_path
                and isinstance(state_path, str)
            ):
                command.extend(["--state", state_path])
            elif state_path and config.binary_type == BinaryType.DBT_CLOUD_CLI:
                raise InvalidParameterError(
                    "--state is not supported by dbt CLI (Cloud/Platform)."
                )

            if is_full_refresh is True:
                command.append("--full-refresh")

            if sample and isinstance(sample, str):
                command.extend(["--sample", sample])

            if vars and isinstance(vars, str):
                command.extend(["--vars", vars])

            if node_selection and isinstance(node_selection, str):
                selector_params = node_selection.split()
                if any(t.startswith("-") for t in selector_params):
                    raise InvalidParameterError(
                        "node_selection contains an invalid token. Tokens must not start with '-'."
                    )
                command.extend(["--select"] + selector_params)

            if yml_selector and isinstance(yml_selector, str):
                command.extend(["--selector", yml_selector])

            if isinstance(resource_type, Iterable) and not isinstance(
                resource_type, str
            ):
                rt_list = list(resource_type)
                if invalid := [v for v in rt_list if v not in _VALID_RESOURCE_TYPES]:
                    raise InvalidParameterError(
                        f"resource_type contains invalid values: {invalid}. "
                        f"Allowed values: {sorted(_VALID_RESOURCE_TYPES)}"
                    )
                command.extend(["--resource-type"] + rt_list)

            full_command = command.copy()
            # Add --quiet flag to specific commands to reduce context window usage
            if len(full_command) > 0 and full_command[0] in verbose_commands:
                main_command = full_command[0]
                command_args = full_command[1:] if len(full_command) > 1 else []
                quiet_flags = ["--quiet"]
                if (
                    config.binary_type == BinaryType.DBT_CLOUD_CLI
                    and main_command in _RUN_RESULTS_COMMANDS
                ):
                    # v2 dev envs print per-node results despite --quiet.
                    quiet_flags.extend(["--log-level", "error"])
                full_command = [main_command, *quiet_flags, *command_args]

            # Add appropriate color disable flag based on binary type
            color_flag = get_color_disable_flag(config.binary_type)
            args = [config.dbt_path, color_flag, *full_command]

            summarize = bool(command) and command[0] in _RUN_RESULTS_COMMANDS
            run_results_path = _target_file("run_results.json")
            previous_mtime = run_results_mtime(run_results_path) if summarize else None

            process = subprocess.Popen(
                args=args,
                cwd=config.project_dir,
                env=get_dbt_subprocess_env(config.project_dir, config.profiles_dir),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                stdin=subprocess.DEVNULL,
                text=True,
            )
            stdout, stderr = process.communicate(timeout=config.dbt_cli_timeout)
            # Use returncode as the success signal so noise on stderr (e.g.
            # urllib3 deprecation warnings under externalbrowser auth) can't
            # masquerade as the result of a successful command. On failure
            # we surface stderr too, since some dbt errors only appear there.
            if process.returncode == 0:
                run_results = (
                    load_run_results(run_results_path, previous_mtime=previous_mtime)
                    if summarize
                    else None
                )
                if run_results is None:
                    if summarize and config.binary_type == BinaryType.DBT_CLOUD_CLI:
                        return f"{stdout.rstrip()}\n{_CLOUD_CLI_NO_RESULTS}".lstrip()
                    return stdout or "OK"
                summary = summarize_run_results(run_results)
                # Keep the Cloud CLI's invocation id, which --quiet still prints.
                return f"{stdout.rstrip()}\n{summary}" if stdout.strip() else summary
            parts = []
            if stdout:
                parts.append(f"--- stdout ---\n{stdout.rstrip()}")
            if stderr:
                parts.append(f"--- stderr ---\n{stderr.rstrip()}")
            if parts:
                return "\n".join(parts)
            return f"Command failed with exit code {process.returncode} (no output)"
        except subprocess.TimeoutExpired:
            process.kill()
            process.communicate()
            return "Timeout: dbt command took too long to complete." + (
                " Try using a specific selector to narrow down the results."
                if is_selectable
                else ""
            )

    async def build(
        node_selection: str | None = Field(
            default=None, description=get_prompt("dbt_cli/args/node_selection")
        ),
        yml_selector: str | None = Field(
            default=None, description=get_prompt("dbt_cli/args/yml_selector")
        ),
        is_full_refresh: bool | None = Field(
            default=None, description=get_prompt("dbt_cli/args/full_refresh")
        ),
        vars: str | None = Field(
            default=None, description=get_prompt("dbt_cli/args/vars")
        ),
        sample: str | None = Field(
            default=None, description=get_prompt("dbt_cli/args/sample")
        ),
    ) -> str:
        async with lock:
            return await asyncio.to_thread(
                _run_dbt_command,
                ["build"],
                node_selection,
                is_selectable=True,
                is_full_refresh=is_full_refresh,
                vars=vars,
                sample=sample,
                yml_selector=yml_selector,
            )

    async def compile(
        node_selection: str | None = Field(
            default=None, description=get_prompt("dbt_cli/args/node_selection")
        ),
        yml_selector: str | None = Field(
            default=None, description=get_prompt("dbt_cli/args/yml_selector")
        ),
    ) -> str:
        async with lock:
            return await asyncio.to_thread(
                _run_dbt_command,
                ["compile"],
                node_selection,
                is_selectable=True,
                yml_selector=yml_selector,
            )

    async def docs() -> str:
        async with lock:
            return await asyncio.to_thread(_run_dbt_command, ["docs", "generate"])

    async def ls(
        node_selection: str | None = Field(
            default=None, description=get_prompt("dbt_cli/args/node_selection")
        ),
        yml_selector: str | None = Field(
            default=None, description=get_prompt("dbt_cli/args/yml_selector")
        ),
        resource_type: list[str] | None = Field(
            default=None,
            description=get_prompt("dbt_cli/args/resource_type"),
        ),
    ) -> str:
        async with lock:
            return await asyncio.to_thread(
                _run_dbt_command,
                ["list"],
                node_selection,
                resource_type=resource_type,
                is_selectable=True,
                yml_selector=yml_selector,
            )

    async def parse() -> str:
        async with lock:
            return await asyncio.to_thread(_run_dbt_command, ["parse"])

    async def run(
        node_selection: str | None = Field(
            default=None, description=get_prompt("dbt_cli/args/node_selection")
        ),
        yml_selector: str | None = Field(
            default=None, description=get_prompt("dbt_cli/args/yml_selector")
        ),
        is_full_refresh: bool | None = Field(
            default=None, description=get_prompt("dbt_cli/args/full_refresh")
        ),
        vars: str | None = Field(
            default=None, description=get_prompt("dbt_cli/args/vars")
        ),
        sample: str | None = Field(
            default=None, description=get_prompt("dbt_cli/args/sample")
        ),
    ) -> str:
        async with lock:
            return await asyncio.to_thread(
                _run_dbt_command,
                ["run"],
                node_selection,
                is_selectable=True,
                is_full_refresh=is_full_refresh,
                vars=vars,
                sample=sample,
                yml_selector=yml_selector,
            )

    async def test(
        node_selection: str | None = Field(
            default=None, description=get_prompt("dbt_cli/args/node_selection")
        ),
        yml_selector: str | None = Field(
            default=None, description=get_prompt("dbt_cli/args/yml_selector")
        ),
        vars: str | None = Field(
            default=None, description=get_prompt("dbt_cli/args/vars")
        ),
    ) -> str:
        async with lock:
            return await asyncio.to_thread(
                _run_dbt_command,
                ["test"],
                node_selection,
                is_selectable=True,
                vars=vars,
                yml_selector=yml_selector,
            )

    async def show(
        sql_query: str = Field(description=get_prompt("dbt_cli/args/sql_query")),
        limit: int = Field(default=5, description=get_prompt("dbt_cli/args/limit")),
    ) -> str:
        args = ["show", "--inline", sql_query, "--favor-state"]
        # Pass the limit straight to dbt, the same way `dbt show --limit` does,
        # instead of guessing from the SQL whether it already has one. If the
        # query also has its own LIMIT, the warehouse errors and the agent can
        # retry with limit=-1 (dbt adds no limit) or drop the LIMIT from the SQL.
        if limit:
            args.extend(["--limit", str(limit)])
        args.extend(["--output", "json"])
        async with lock:
            return await asyncio.to_thread(_run_dbt_command, args)

    async def clone(
        node_selection: str | None = Field(
            default=None, description=get_prompt("dbt_cli/args/node_selection")
        ),
        yml_selector: str | None = Field(
            default=None, description=get_prompt("dbt_cli/args/yml_selector")
        ),
        is_full_refresh: bool | None = Field(
            default=None, description=get_prompt("dbt_cli/args/full_refresh")
        ),
        vars: str | None = Field(
            default=None, description=get_prompt("dbt_cli/args/vars")
        ),
        # Only applies to Core / Fusion CLI
        state_path: str | None = Field(
            default=None, description=get_prompt("dbt_cli/args/state_path")
        ),
    ) -> str:
        async with lock:
            return await asyncio.to_thread(
                _run_dbt_command,
                ["clone"],
                node_selection,
                is_selectable=True,
                is_full_refresh=is_full_refresh,
                vars=vars,
                yml_selector=yml_selector,
                state_path=state_path,
            )

    def _get_manifest() -> Manifest:
        """Parse the project and load target/manifest.json.

        Runs under the dbt lock, so no other dbt command rewrites the manifest
        between the parse and the read.
        """
        _run_dbt_command(["parse"])  # Ensure manifest is generated
        with open(_target_file("manifest.json"), encoding="utf-8") as f:
            manifest_data = json.load(f)
        return Manifest(**manifest_data)

    def _resolve_node_selector(node_id: str) -> str:
        """Translate a unique_id into a selector `dbt list --select` accepts.

        Names and method selectors are returned unchanged. A unique_id is
        resolved through the same manifest `get_lineage_dev` loads. If that
        manifest is missing or does not contain the id, node_id is passed
        through.
        """
        if not looks_like_unique_id(node_id):
            return node_id
        try:
            manifest = _get_manifest()
        except (
            OSError,
            UnicodeError,
            json.JSONDecodeError,
            ValidationError,
            TypeError,
        ):
            logger.debug(
                "Could not load manifest to resolve unique_id %s",
                node_id,
                exc_info=True,
            )
            return node_id
        resolved = manifest.selector_for_unique_id(node_id)
        if resolved is None:
            return node_id
        return resolved

    async def get_lineage_dev(
        unique_id: str = UNIQUE_ID_REQUIRED_FIELD,
        types: list[LineageResourceType] | None = TYPES_FIELD,
        depth: int = DEPTH_FIELD,
    ) -> dict[str, Any]:
        async with lock:
            manifest = await asyncio.to_thread(_get_manifest)
        model_lineage = ModelLineage.from_manifest(
            manifest,
            unique_id=unique_id,
            types=types,
            depth=depth,
        )
        return model_lineage.model_dump()

    async def get_node_details_dev(
        node_id: str = Field(
            description=get_prompt("dbt_cli/args/node_id"),
        ),
    ) -> dict[str, Any]:
        # Comprehensive list of output keys to include all available node metadata
        output_keys = [
            # This is the entire list. Keeping it for ref and commmenting fields that are not needed.
            # Because we get the path, we should not need the raw_code and compiled_code that can be very big and that the LLM can read
            "unique_id",
            "name",
            "resource_type",
            "package_name",
            "original_file_path",
            "path",
            "alias",
            "description",
            "columns",
            "meta",
            "tags",
            "config",
            "depends_on",
            "attached_node",
            "patch_path",
            "schema",
            "database",
            "relation_name",
            # "raw_code",
            # "compiled_code",
            # "checksum",
            "language",
            "docs",
            "group",
            "access",
            "version",
            "latest_version",
            "deprecation_date",
            "contract",
            "constraints",
            "primary_key",
            "fqn",
            "build_path",
            "refs",
            "sources",
            "metrics",
            "created_at",
            "unrendered_config",
        ]

        def _list_node_details() -> tuple[str, str]:
            # Resolve and list under one lock hold so a concurrent dbt command
            # cannot rewrite target/ between the parse and the list.
            selector = _resolve_node_selector(node_id)
            return selector, _run_dbt_command(
                ["list", "--output", "json", "--output-keys", *output_keys],
                node_selection=selector,
                is_selectable=True,
            )

        async with lock:
            selector, output = await asyncio.to_thread(_list_node_details)

        records = _parse_dbt_list_records(output)
        node_result = _select_primary_list_node(records, node_id)
        if node_result is None:
            described = (
                node_id
                if selector == node_id
                else f"{node_id} (resolved to {selector})"
            )
            raise ValueError(f"No node found for selector: {described}")

        primary_id = node_result.get("unique_id")
        if node_result.get("resource_type") in _TEST_PARENT_RESOURCE_TYPES:
            node_result["tests"] = (
                _attached_test_ids(records, unique_id=primary_id)
                if isinstance(primary_id, str) and primary_id
                else []
            )

        return node_result

    return [
        ToolDefinition(
            fn=build,
            requirements=(AccessPolicy.LOCAL,),
            title="dbt build",
            description=get_prompt("dbt_cli/build"),
            annotations=create_tool_annotations(
                title="dbt build",
                read_only_hint=False,
                destructive_hint=True,
                idempotent_hint=False,
            ),
        ),
        ToolDefinition(
            fn=compile,
            requirements=(AccessPolicy.LOCAL,),
            title="dbt compile",
            description=get_prompt("dbt_cli/compile"),
            annotations=create_tool_annotations(
                title="dbt compile",
                read_only_hint=True,
                destructive_hint=False,
                idempotent_hint=True,
            ),
        ),
        ToolDefinition(
            fn=docs,
            requirements=(AccessPolicy.LOCAL,),
            title="dbt docs",
            description=get_prompt("dbt_cli/docs"),
            annotations=create_tool_annotations(
                title="dbt docs",
                read_only_hint=True,
                destructive_hint=False,
                idempotent_hint=True,
            ),
        ),
        ToolDefinition(
            name="list",
            requirements=(AccessPolicy.LOCAL,),
            fn=ls,
            title="dbt list",
            description=get_prompt("dbt_cli/list"),
            annotations=create_tool_annotations(
                title="dbt list",
                read_only_hint=True,
                destructive_hint=False,
                idempotent_hint=True,
            ),
        ),
        ToolDefinition(
            fn=parse,
            requirements=(AccessPolicy.LOCAL,),
            title="dbt parse",
            description=get_prompt("dbt_cli/parse"),
            annotations=create_tool_annotations(
                title="dbt parse",
                read_only_hint=True,
                destructive_hint=False,
                idempotent_hint=True,
            ),
        ),
        ToolDefinition(
            fn=run,
            requirements=(AccessPolicy.LOCAL,),
            title="dbt run",
            description=get_prompt("dbt_cli/run"),
            annotations=create_tool_annotations(
                title="dbt run",
                read_only_hint=False,
                destructive_hint=True,
                idempotent_hint=False,
            ),
        ),
        ToolDefinition(
            fn=test,
            requirements=(AccessPolicy.LOCAL,),
            title="dbt test",
            description=get_prompt("dbt_cli/test"),
            annotations=create_tool_annotations(
                title="dbt test",
                read_only_hint=False,
                destructive_hint=True,
                idempotent_hint=False,
            ),
        ),
        ToolDefinition(
            fn=show,
            requirements=(AccessPolicy.LOCAL,),
            title="dbt show",
            description=get_prompt("dbt_cli/show"),
            annotations=create_tool_annotations(
                title="dbt show",
                read_only_hint=True,
                destructive_hint=False,
                idempotent_hint=True,
            ),
        ),
        ToolDefinition(
            fn=clone,
            requirements=(AccessPolicy.LOCAL,),
            title="dbt clone",
            description=get_prompt("dbt_cli/clone"),
            annotations=create_tool_annotations(
                title="dbt clone",
                read_only_hint=False,
                destructive_hint=True,
                idempotent_hint=False,
            ),
        ),
        ToolDefinition(
            name="get_lineage_dev",
            requirements=(AccessPolicy.LOCAL,),
            fn=get_lineage_dev,
            title="Get Model Lineage (Dev)",
            description=get_prompt("dbt_cli/get_lineage_dev"),
            annotations=create_tool_annotations(
                title="Get Model Lineage (Dev)",
                read_only_hint=True,
                destructive_hint=False,
                idempotent_hint=True,
            ),
        ),
        ToolDefinition(
            name="get_node_details_dev",
            requirements=(AccessPolicy.LOCAL,),
            fn=get_node_details_dev,
            title="Get Node Details (Dev)",
            description=get_prompt("dbt_cli/get_node_details_dev"),
            annotations=create_tool_annotations(
                title="Get Node Details (Dev)",
                read_only_hint=True,
                destructive_hint=False,
                idempotent_hint=True,
            ),
        ),
    ]


def register_dbt_cli_tools(
    dbt_mcp: FastMCP,
    config: DbtCliConfig,
    *,
    disabled_tools: set[ToolName],
    enabled_tools: set[ToolName] | None,
    enabled_toolsets: set[Toolset],
    disabled_toolsets: set[Toolset],
    dbt_lock: asyncio.Lock | None = None,
) -> None:
    register_tools(
        dbt_mcp,
        tool_definitions=create_dbt_cli_tool_definitions(config, dbt_lock),
        disabled_tools=disabled_tools,
        enabled_tools=enabled_tools,
        enabled_toolsets=enabled_toolsets,
        disabled_toolsets=disabled_toolsets,
    )
