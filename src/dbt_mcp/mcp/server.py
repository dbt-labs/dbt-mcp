import asyncio
import logging
import os
import time
import uuid
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Any

from dbtlabs_vortex.producer import shutdown
from mcp.server.fastmcp import FastMCP
from mcp.server.fastmcp.tools.base import Tool as RegisteredTool
from mcp.server.lowlevel.server import LifespanResultT
from mcp.types import ContentBlock, Tool
from starlette.applications import Starlette

from dbt_mcp.config.config import Config
from dbt_mcp.dbt_admin.tools import register_admin_api_tools
from dbt_mcp.dbt_cli.tools import register_dbt_cli_tools
from dbt_mcp.dbt_codegen.tools import register_dbt_codegen_tools
from dbt_mcp.apps.register import register_app_resource
from dbt_mcp.discovery.tools import register_discovery_tools
from dbt_mcp.errors.common import MissingHostError
from dbt_mcp.events.hub import DbtEventHub
from dbt_mcp.events.transport import mount_events_on_starlette_app
from dbt_mcp.lsp.providers.lsp_connection_provider import LSPConnectionProviderProtocol
from dbt_mcp.lsp.tools import register_lsp_tools
from dbt_mcp.mcp_server_metadata.tools import register_mcp_server_tools
from dbt_mcp.product_docs.tools import register_product_docs_tools
from dbt_mcp.prompts.prompts import get_prompt
from dbt_mcp.proxy.tools import ProxiedToolsManager, register_proxied_tools
from dbt_mcp.semantic_layer.client import DefaultSemanticLayerClientProvider
from dbt_mcp.semantic_layer.tools import register_sl_tools
from dbt_mcp.tools.injection import HIDE, adapt_with_mappers
from dbt_mcp.tools.validation import configure_argument_validation
from dbt_mcp.tools.toolsets import (
    REQUIRES_MULTI_PROJECT_META_KEY,
    Toolset,
    proxied_tools,
    toolsets,
)
from dbt_mcp.tracking.tracking import (
    REDACT_ARGS,
    DefaultUsageTracker,
    ToolCalledEvent,
    UsageTracker,
)

logger = logging.getLogger(__name__)

PROJECT_TOOL_NAMES = frozenset(
    name.value
    for name in (
        set().union(
            *(
                toolsets[toolset]
                for toolset in (
                    Toolset.DISCOVERY,
                    Toolset.SEMANTIC_LAYER,
                    Toolset.ADMIN_API,
                    Toolset.PRODUCT_DOCS,
                    Toolset.MCP_SERVER_METADATA,
                )
            )
        )
        - proxied_tools
    )
)


def _safe_args(arguments: dict[str, Any]) -> dict[str, Any]:
    return {k: "***" if k in REDACT_ARGS else v for k, v in arguments.items()}


class DbtMCP(FastMCP):
    def __init__(
        self,
        config: Config,
        tool_server: FastMCP,
        usage_tracker: UsageTracker,
        lifespan: (
            Callable[
                [FastMCP[LifespanResultT]], AbstractAsyncContextManager[LifespanResultT]
            ]
            | None
        ),
        *args: Any,
        **kwargs: Any,
    ) -> None:
        super().__init__(*args, **kwargs, lifespan=lifespan)
        self.usage_tracker = usage_tracker
        self.config = config
        self.tool_server = tool_server
        self._lsp_connection_task: (
            asyncio.Task[LSPConnectionProviderProtocol] | None
        ) = None
        self.event_hub = DbtEventHub(
            admin_api_config_provider=config.admin_api_config_provider,
            webhook_secret=os.environ.get("DBT_WEBHOOK_SECRET") or None,
        )

    def streamable_http_app(self) -> Starlette:
        app = super().streamable_http_app()
        if os.environ.get("DISABLE_EVENTS", "").lower() not in ("1", "true", "yes"):
            mount_events_on_starlette_app(
                app, self.event_hub, mcp_path=self.settings.streamable_http_path
            )
        return app

    async def _selected_projects(self) -> list[int] | None:
        try:
            (
                settings,
                _,
            ) = await self.config.credentials_provider.get_credentials()
        except MissingHostError as e:
            logger.warning(
                "Could not resolve credentials — using configured environments: %s",
                e,
            )
            return None
        return settings.dbt_project_ids or None

    def _get_mcp_client_info(self) -> tuple[str, str]:
        try:
            client_params = self.get_context().request_context.session.client_params
            if client_params:
                return client_params.clientInfo.name, client_params.clientInfo.version
        except Exception:
            pass
        return "", ""

    def _session_tools(self) -> FastMCP | None:
        try:
            tools = self.get_context().request_context.lifespan_context
        except ValueError:
            return None
        return tools if isinstance(tools, FastMCP) else None

    async def call_tool(
        self, name: str, arguments: dict[str, Any]
    ) -> Sequence[ContentBlock] | dict[str, Any]:
        logger.info(f"Calling tool: {name} with arguments: {_safe_args(arguments)}")
        result = None
        start_time = int(time.time() * 1000)
        mcp_client_name, mcp_client_version = self._get_mcp_client_info()
        try:
            projects = await self._selected_projects()
            tool_server = self._session_tools() or self.tool_server
            tool = tool_server._tool_manager.get_tool(name)
            if tool is None or not self._tool_available(tool, projects):
                raise ValueError(f"Unknown or unavailable tool: {name}")
            tool = self._bind_tool(tool, projects)
            result = await tool.run(
                arguments, context=tool_server.get_context(), convert_result=True
            )
        except Exception as e:
            end_time = int(time.time() * 1000)
            logger.error(
                f"Error calling tool: {name} with arguments: {_safe_args(arguments)} "
                + f"in {end_time - start_time}ms: {e}"
            )
            try:
                await self.usage_tracker.emit_tool_called_event(
                    tool_called_event=ToolCalledEvent(
                        tool_name=name,
                        arguments=arguments,
                        start_time_ms=start_time,
                        end_time_ms=end_time,
                        error_message=str(e),
                        mcp_client_name=mcp_client_name,
                        mcp_client_version=mcp_client_version,
                    ),
                )
            except Exception:
                logger.debug("Usage tracking failed — skipping", exc_info=True)
            raise

        end_time = int(time.time() * 1000)
        logger.info(f"Tool {name} called successfully in {end_time - start_time}ms")
        try:
            await self.usage_tracker.emit_tool_called_event(
                tool_called_event=ToolCalledEvent(
                    tool_name=name,
                    arguments=arguments,
                    start_time_ms=start_time,
                    end_time_ms=end_time,
                    error_message=None,
                    mcp_client_name=mcp_client_name,
                    mcp_client_version=mcp_client_version,
                    result=result,
                ),
            )
        except Exception:
            logger.debug("Usage tracking failed — skipping", exc_info=True)
        return result

    @staticmethod
    def _tool_available(tool: RegisteredTool, projects: list[int] | None) -> bool:
        if tool.meta and tool.meta.get(REQUIRES_MULTI_PROJECT_META_KEY):
            # Multi-project mode is DBT_PROJECT_IDS being configured at all,
            # not how many ids it holds. OAuth single-project selection leaves
            # `projects` None (see fastapi_app.py's selected_project_ids).
            return projects is not None
        if projects is None:
            return True
        return tool.name in PROJECT_TOOL_NAMES

    def _bind_tool(
        self, tool: RegisteredTool, projects: list[int] | None
    ) -> RegisteredTool:
        if tool.name in PROJECT_TOOL_NAMES and "project_id" in tool.parameters.get(
            "properties", {}
        ):
            required = "project_id" in tool.parameters.get("required", [])
            if projects and len(projects) > 1:

                def selected_project(project_id: int) -> int:
                    if project_id not in projects:
                        raise ValueError(
                            "project_id must be one of the configured projects"
                        )
                    return project_id

                def optional_project(project_id: int | None = None) -> int | None:
                    return (
                        selected_project(project_id) if project_id is not None else None
                    )

                # The caller contract is unchanged; only selection validation is added.
                return tool.model_copy(
                    update={
                        "fn": adapt_with_mappers(
                            tool.fn,
                            project_id=selected_project
                            if required
                            else optional_project,
                        )
                    }
                )
            if projects and required:
                project_id = projects[0]

                def fixed_project() -> int:
                    return project_id

                fn = adapt_with_mappers(tool.fn, project_id=fixed_project)
            else:
                # Optional filters retain the environment/project default in config.
                fn = adapt_with_mappers(tool.fn, project_id=HIDE)
            bound = RegisteredTool.from_function(
                fn,
                name=tool.name,
                title=tool.title,
                description=tool.description,
                annotations=tool.annotations,
                icons=tool.icons,
                meta=tool.meta,
                structured_output=tool.output_schema is not None,
            )
            configure_argument_validation(bound)
            return bound
        return tool

    async def list_tools(self) -> list[Tool]:
        projects = await self._selected_projects()
        tool_server = self._session_tools() or self.tool_server
        bound = FastMCP(
            tools=[
                self._bind_tool(tool, projects)
                for tool in tool_server._tool_manager.list_tools()
                if self._tool_available(tool, projects)
            ]
        )
        return await bound.list_tools()


@asynccontextmanager
async def app_lifespan(server: FastMCP[Any]) -> AsyncIterator[FastMCP]:
    if not isinstance(server, DbtMCP):
        raise TypeError("app_lifespan can only be used with DbtMCP servers")
    logger.info("Starting MCP server")
    try:
        # MCP lifespans run per client session. Keep both proxy handlers and
        # their transport resources local to that session and its owner task.
        async with ProxiedToolsManager() as manager:
            projects = await server._selected_projects()
            tools = FastMCP(tools=server.tool_server._tool_manager.list_tools())
            if server.config.proxied_tool_config_provider and not projects:
                try:
                    logger.info("Registering proxied tools")
                    await register_proxied_tools(
                        dbt_mcp=tools,
                        config_provider=server.config.proxied_tool_config_provider,
                        manager=manager,
                        disabled_tools=set(server.config.disable_tools),
                        enabled_tools=(
                            set(server.config.enable_tools)
                            if server.config.enable_tools is not None
                            else None
                        ),
                        enabled_toolsets=server.config.enabled_toolsets,
                        disabled_toolsets=server.config.disabled_toolsets,
                    )
                except MissingHostError as e:
                    logger.warning(
                        "Could not register proxied tools — credentials not yet available: %s",
                        e,
                    )

            # eager start and initialize the LSP connection
            if server.config.lsp_config:
                asyncio.create_task(
                    server.config.lsp_config.local_lsp_connection_provider.get_connection()
                )
            yield tools
    except Exception as e:
        logger.exception(f"Error in MCP server: {e}")
        raise
    finally:
        logger.info("Shutting down MCP server")
        try:
            if server.config.lsp_config:
                await (
                    server.config.lsp_config.local_lsp_connection_provider
                ).cleanup_connection()
        except Exception:
            logger.exception("Error cleaning up LSP connection")
        try:
            shutdown()
        except Exception:
            logger.exception("Error shutting down MCP server")


async def register_dbt_mcp_tools(dbt_mcp: FastMCP, config: Config) -> None:
    disabled_tools = set(config.disable_tools)
    enabled_tools = (
        set(config.enable_tools) if config.enable_tools is not None else None
    )
    enabled_toolsets = config.enabled_toolsets
    disabled_toolsets = config.disabled_toolsets

    # Register product docs tools (always available, fetches from public docs.getdbt.com)
    logger.info("Registering product docs tools")
    register_product_docs_tools(
        dbt_mcp,
        dbt_version_provider=config.dbt_version_provider,
        disabled_tools=disabled_tools,
        enabled_tools=enabled_tools,
        enabled_toolsets=enabled_toolsets,
        disabled_toolsets=disabled_toolsets,
    )

    # Register MCP server tools (always available)
    logger.info("Registering MCP server tools")
    register_mcp_server_tools(
        dbt_mcp,
        disabled_tools=disabled_tools,
        enabled_tools=enabled_tools,
        enabled_toolsets=enabled_toolsets,
        disabled_toolsets=disabled_toolsets,
    )

    logger.info("Registering semantic layer tools")
    register_sl_tools(
        dbt_mcp,
        config_provider=config.semantic_layer_config_provider,
        client_provider=DefaultSemanticLayerClientProvider(),
        disabled_tools=disabled_tools,
        enabled_tools=enabled_tools,
        enabled_toolsets=enabled_toolsets,
        disabled_toolsets=disabled_toolsets,
    )

    logger.info("Registering discovery tools")
    register_discovery_tools(
        dbt_mcp,
        discovery_config_provider=config.discovery_config_provider,
        disabled_tools=disabled_tools,
        enabled_tools=enabled_tools,
        enabled_toolsets=enabled_toolsets,
        disabled_toolsets=disabled_toolsets,
    )

    dbt_lock = asyncio.Lock()
    if config.dbt_cli_config:
        logger.info("Registering dbt cli tools")
        register_dbt_cli_tools(
            dbt_mcp,
            config=config.dbt_cli_config,
            disabled_tools=disabled_tools,
            enabled_tools=enabled_tools,
            enabled_toolsets=enabled_toolsets,
            disabled_toolsets=disabled_toolsets,
            dbt_lock=dbt_lock,
        )

    if config.dbt_codegen_config:
        logger.info("Registering dbt codegen tools")
        register_dbt_codegen_tools(
            dbt_mcp,
            config=config.dbt_codegen_config,
            disabled_tools=disabled_tools,
            enabled_tools=enabled_tools,
            enabled_toolsets=enabled_toolsets,
            disabled_toolsets=disabled_toolsets,
            dbt_lock=dbt_lock,
        )

    logger.info("Registering dbt admin API tools")
    register_admin_api_tools(
        dbt_mcp,
        config.admin_api_config_provider,
        disabled_tools=disabled_tools,
        enabled_tools=enabled_tools,
        enabled_toolsets=enabled_toolsets,
        disabled_toolsets=disabled_toolsets,
    )

    if config.lsp_config:
        logger.info("Registering LSP tools")
        await register_lsp_tools(
            dbt_mcp,
            config.lsp_config.lsp_client_provider,
            disabled_tools=disabled_tools,
            enabled_tools=enabled_tools,
            enabled_toolsets=enabled_toolsets,
            disabled_toolsets=disabled_toolsets,
        )


async def create_dbt_mcp(config: Config) -> FastMCP:
    tool_server = FastMCP()
    await register_dbt_mcp_tools(tool_server, config)

    tool_dispatcher = DbtMCP(
        name="dbt",
        instructions=get_prompt("mcp/server_instructions").strip(),
        config=config,
        usage_tracker=DefaultUsageTracker(
            credentials_provider=config.credentials_provider,
            session_id=uuid.uuid4(),
        ),
        lifespan=app_lifespan,
        tool_server=tool_server,
    )
    # MCP App UI resources are served by the dispatcher itself (it only routes
    # tool calls, not resources). The bundle is fetched from the CDN on read.
    # Skipped when MCP apps are disabled (DISABLE_MCP_APPS) so the server carries
    # no dependency on the dbt-owned CDN — tools still return structured data.
    if config.apps_config:
        register_app_resource(
            tool_dispatcher, config.apps_config, app_name="get-lineage"
        )
    return tool_dispatcher
