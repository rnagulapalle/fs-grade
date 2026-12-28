"""fs-grade-mcp-workflows: Multi-turn cross-service stateful SaaS MCP RLVR environment."""
from __future__ import annotations

__all__ = [
    "FetchSandboxSaaSToolset",
    "McpWorkflowState",
    "McpWorkflowTask",
    "McpWorkflowTaskConfig",
    "McpWorkflowTaskData",
    "McpWorkflowsConfig",
    "McpWorkflowsTaskset",
]


def __getattr__(name: str):
    if name in __all__:
        from . import env

        return getattr(env, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
