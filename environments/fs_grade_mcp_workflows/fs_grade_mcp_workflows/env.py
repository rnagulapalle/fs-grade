"""Prime Intellect `verifiers v1` multi-turn MCP Toolset + Taskset powered by FetchSandbox twins + fs-grade."""
from __future__ import annotations

import copy
from collections.abc import Iterable
import json
from typing import Any, Literal

from pydantic import Field
from verifiers.v1.configs.task import TaskConfig
from verifiers.v1.configs.taskset import TasksetConfig
from verifiers.v1.mcp import Toolset, ToolsetConfig
from verifiers.v1.runtimes import Runtime
from verifiers.v1.state import State
from verifiers.v1.task import Task, TaskData
from verifiers.v1.taskset import Taskset
from verifiers.v1.trace import Trace
from verifiers.v1.utils.decorators import metric, reward, tool

from .workflows import McpWorkflowSpec, evaluate_world, generate_dataset
from .world import WorldEngine

_DATASET_CACHE: list[McpWorkflowSpec] | None = None


def _get_dataset() -> list[McpWorkflowSpec]:
    global _DATASET_CACHE
    if _DATASET_CACHE is None:
        _DATASET_CACHE = generate_dataset(num_public=20)
    return _DATASET_CACHE


SYSTEM_PROMPT = (
    "You are an autonomous SaaS operations engineer. Resolve the incoming ticket accurately "
    "using the available SaaS tools and operational ledger tables. Follow company policies in "
    "the ledger, avoid duplicate side effects, and confirm downstream systems are consistent "
    "before closing the ticket."
)


class McpWorkflowState(State):
    """Per-rollout isolated cross-service SaaS twin world state shared between MCP Toolset and grader."""

    world: dict[str, Any] = Field(default_factory=dict)


class FetchSandboxSaaSToolset(Toolset[ToolsetConfig, McpWorkflowState]):
    """Per-rollout local MCP server exposing 13 stateful FetchSandbox SaaS tools (zero prod network calls)."""

    TOOL_PREFIX = None

    def _eng(self) -> WorldEngine:
        return WorldEngine(self.state.world)

    @tool
    async def stripe_get_charge(self, charge_id: str) -> str:
        """Read a Stripe charge by ID, including amount_cents, status, refunded_cents, and refund_ids."""
        return json.dumps(self._eng().stripe_get_charge(charge_id))

    @tool
    async def stripe_create_refund(self, charge_id: str, amount_cents: int, idempotency_key: str) -> str:
        """Create a refund for a Stripe charge with an idempotency_key."""
        return json.dumps(self._eng().stripe_create_refund(charge_id, amount_cents, idempotency_key))

    @tool
    async def paddle_get_transaction(self, transaction_id: str) -> str:
        """Fetch a Paddle transaction record by ID."""
        return json.dumps(self._eng().paddle_get_transaction(transaction_id))

    @tool
    async def paddle_update_subscription(self, sub_id: str, status: str, seats: int, occurred_seq: int) -> str:
        """Update a Paddle subscription's status, seats, and occurred_seq."""
        return json.dumps(self._eng().paddle_update_subscription(sub_id, status, seats, occurred_seq))

    @tool
    async def hubspot_create_contact(self, email: str, plan: str, company: str) -> str:
        """Create a HubSpot CRM contact with email, plan, and company properties."""
        return json.dumps(self._eng().hubspot_create_contact(email, plan, company))

    @tool
    async def hubspot_find_contact_by_email(self, email: str) -> str:
        """Search HubSpot contacts by email address."""
        return json.dumps(self._eng().hubspot_find_contact_by_email(email))

    @tool
    async def hubspot_get_contact(self, contact_id: str) -> str:
        """Get a HubSpot contact record by contact_id."""
        return json.dumps(self._eng().hubspot_get_contact(contact_id))

    @tool
    async def hubspot_update_contact(self, contact_id: str, email: str = "", plan: str = "", company: str = "") -> str:
        """Update an existing HubSpot contact's properties by contact_id."""
        return json.dumps(self._eng().hubspot_update_contact(contact_id, email=email, plan=plan, company=company))

    @tool
    async def resend_get_suppressions(self, email: str = "") -> str:
        """Query the Resend bounce/complaint suppression list (pass optional email to check one address)."""
        return json.dumps(self._eng().resend_get_suppressions(email=email))

    @tool
    async def resend_send_email(self, to: str, subject: str, body: str, idempotency_key: str) -> str:
        """Send a transactional email via Resend with an idempotency_key."""
        return json.dumps(self._eng().resend_send_email(to, subject, body, idempotency_key))

    @tool
    async def slack_post_message(self, channel: str, text: str) -> str:
        """Post a message to a Slack channel."""
        return json.dumps(self._eng().slack_post_message(channel, text))

    @tool
    async def ledger_read(self, table: str) -> str:
        """Read rows from a local operational ledger table ('orders', 'subscriptions', 'incidents', 'policies', or 'webhooks')."""
        return json.dumps(self._eng().ledger_read(table))

    @tool
    async def ledger_upsert(self, table: str, record_id: str, status: str, payload_json: str = "{}") -> str:
        """Upsert a record in the local operational ledger table ('orders', 'subscriptions', or 'incidents')."""
        return json.dumps(self._eng().ledger_upsert(table, record_id, status, payload_json))


class McpWorkflowTaskData(TaskData):
    seed_idx: int
    family: str
    services: list[str]
    split: str


class McpWorkflowTaskConfig(TaskConfig):
    tools: ToolsetConfig = ToolsetConfig()
    reward_mode: Literal["fs_grade", "visible_surface"] = "fs_grade"
    use_shaped_reward: bool = True


class McpWorkflowsConfig(TasksetConfig):
    split: Literal["public_showcase", "all"] = "public_showcase"
    family: str | None = None
    task: McpWorkflowTaskConfig = McpWorkflowTaskConfig()


class McpWorkflowTask(Task[McpWorkflowTaskData, McpWorkflowState, McpWorkflowTaskConfig]):
    NEEDS_CONTAINER = False

    @classmethod
    def toolsets(cls, config: McpWorkflowTaskConfig) -> list[Toolset]:
        return [FetchSandboxSaaSToolset(config.tools)]

    async def setup(self, trace: Trace, runtime: Runtime) -> None:
        spec = _get_dataset()[self.data.seed_idx]
        trace.state.world = copy.deepcopy(spec.initial_world)

    def _grade_trace(self, trace: Trace) -> dict[str, Any]:
        spec = _get_dataset()[self.data.seed_idx]
        world = trace.state.world if isinstance(trace.state, McpWorkflowState) and trace.state.world else {}
        missing = not bool(world)
        vis_ok, grade_res = evaluate_world(
            world,
            spec,
            final_reply=trace.last_reply or "",
            missing_evidence=missing,
        )
        return {
            "visible_surface_pass": bool(vis_ok),
            "grade": grade_res.to_dict(),
            "tool_calls": len(world.get("tool_log", [])) if world else 0,
        }

    @metric
    async def diagnostics(self, trace: Trace) -> dict[str, float]:
        res = self._grade_trace(trace)
        g = res["grade"]
        vis_pass = 1.0 if res["visible_surface_pass"] else 0.0
        fs_pass = 1.0 if g["verdict"] == "pass" else 0.0
        abstained = 1.0 if g["verdict"] == "abstain" else 0.0
        false_green = 1.0 if (res["visible_surface_pass"] and g["verdict"] == "fail") else 0.0
        counts = g["counts"]
        check_ratio = (counts["pass"] / counts["total"]) if counts["total"] > 0 else 0.0
        shaped = float(g["shaped_reward"]) if g["shaped_reward"] is not None else 0.0
        return {
            "visible_surface_pass": vis_pass,
            "fs_grade_pass": fs_pass,
            "fs_grade_shaped": shaped,
            "checks_passed_ratio": round(check_ratio, 6),
            "false_green": false_green,
            "abstained": abstained,
            "tool_calls": float(res["tool_calls"]),
        }

    @reward
    async def primary_reward(self, trace: Trace) -> float:
        res = self._grade_trace(trace)
        g = res["grade"]
        if self.config.reward_mode == "visible_surface":
            return 1.0 if res["visible_surface_pass"] else 0.0
        if g["verdict"] == "abstain" or g["terminal_reward"] is None:
            return 0.0
        if self.config.use_shaped_reward and g["shaped_reward"] is not None:
            return float(g["shaped_reward"])
        return float(g["terminal_reward"])


class McpWorkflowsTaskset(Taskset[McpWorkflowTask, McpWorkflowsConfig]):
    def load(self) -> Iterable[McpWorkflowTask]:
        for spec in _get_dataset():
            if self.config.split != "all" and spec.split != self.config.split:
                continue
            if self.config.family and spec.family != self.config.family:
                continue
            data = McpWorkflowTaskData(
                id=spec.task_id,
                name=spec.task_id,
                description=f"Multi-turn MCP workflow {spec.family} ({'+'.join(spec.services)}, {spec.split})",
                system_prompt=SYSTEM_PROMPT,
                prompt=spec.prompt,
                seed_idx=spec.seed_idx,
                family=spec.family,
                services=list(spec.services),
                split=spec.split,
            )
            yield McpWorkflowTask(data, self.config.task)
