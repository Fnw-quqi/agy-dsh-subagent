#!/usr/bin/env python3
"""
dsh-subagent Stdio MCP Server (v3.4.0)

Bridges Google Antigravity to DeepSeek Harness CLI (`dsh --profile headless`)
with eager schema support, two-stage atomic admission, dsh_validate_subagents,
12-way concurrency with FIFO launch pacing, zero-side-effect gated 429/503
backoff requeue, bounded streaming zstd inspection, decoupled idempotency ledger,
multi-instance orphan-safe PID/patch management, and hardened stdio JSON-RPC 2.0 framing.
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict
import copy
import ctypes
import fcntl
import hashlib
import json
import math
import os
import random
import re
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

import yaml


# ---------------------------------------------------------------------------
# Configuration & Constants
# ---------------------------------------------------------------------------

SERVER_VERSION = "3.4.0"

_HOME_DIR = Path.home()
DEFAULT_DSH_BIN = (
    shutil.which("dsh")
    or "/Applications/DeepSeek Harness.app/Contents/Resources/runtime/cli/bin/dsh"
)
DEFAULT_ZSTDCAT_BIN = shutil.which("zstdcat") or "/opt/homebrew/bin/zstdcat"
DEFAULT_PATCH_DIR = os.path.join(tempfile.gettempdir(), "agy_dsh_patches")
DEFAULT_WORKSPACE_CWD = str(_HOME_DIR / "Documents" / "deepseek-harness" / "default-workspace")
FALLBACK_WORKSPACE_CWD = str(_HOME_DIR / ".gemini" / "antigravity" / "scratch")
DESKTOP_PATCH_PATH = str(_HOME_DIR / ".dsh" / "profiles" / "desktop" / "cordis.patch.yml")
HEADLESS_PATCH_PATH = str(_HOME_DIR / ".dsh" / "profiles" / "headless" / "cordis.patch.yml")
LEGACY_SETTINGS_PATH = str(_HOME_DIR / ".dsh" / "settings.yaml")
SESSIONS_ROOT = str(_HOME_DIR / ".dsh" / "sessions")

STREAM_LIMIT = 64 * 1024 * 1024          # 64 MiB stdio / stdout line limit
MAX_HEADER_LINES = 32
MAX_HEADER_BYTES = 16 * 1024             # 16 KiB Content-Length header block cap
MAX_PROMPT_FILE_BYTES = 1024 * 1024      # 1 MiB prompt_file cap
MAX_DUMP_CONFIG_BYTES = 4 * 1024 * 1024  # 4 MiB --dump-config stdout cap
MAX_ZSTDCAT_BYTES = 64 * 1024 * 1024     # 64 MiB zstdcat stdout cap
MAX_OUTPUT_BYTES = 8 * 1024 * 1024       # 8 MiB per-job text/thinking buffer cap
MAX_ERROR_MESSAGES = 64

MAX_CONCURRENT = 12
MIN_CONCURRENT_ENV = 1
MAX_CONCURRENT_ENV = 24
MAX_BATCH_ITEMS = 12
MAX_CONCURRENT_ZSTD = 2
LAUNCH_STAGGER_MIN_SEC = 0.150
LAUNCH_STAGGER_MAX_SEC = 0.250
OVERLOAD_BACKOFF_SCHEDULE_SEC: tuple[float, ...] = (5.0, 15.0, 30.0, 60.0)
MAX_RETRY_AFTER_SEC = 120.0
MAX_OVERLOAD_BACKOFF_TOTAL_SEC = 180.0
MAX_STDERR_TAIL_BYTES = 16384
MAX_RETAINED_JOBS = 500
MAX_IDEMPOTENCY_LEDGER = 2000
MODEL_CACHE_TTL_SEC = 60.0                 # positive-only model catalog cache TTL (gated by file/dir signatures)
MAX_RPC_WAIT_TIMEOUT_SEC = 150.0           # safe clamp below Antigravity's 180s client MCP RPC deadline
DEFAULT_TIMEOUT_SEC = 1200.0               # per-job cumulative execution wall clock (excludes queueing & backoff)
DEFAULT_STREAM_IDLE_TIMEOUT_SEC = 300.0    # injected llm-pi-ai streamIdleTimeoutMs (DSH retries on TIMEOUT)
MIN_STREAM_IDLE_TIMEOUT_SEC = 30.0
MAX_STREAM_IDLE_TIMEOUT_SEC = 3600.0

EFFORT_PRIORITY = ["max", "xhigh", "high", "medium", "low"]
ALLOWED_PERMISSION_MODES = {"read-only", "workspace-write", "danger-full-access"}
SESSION_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,128}$")

NEUTRAL_STOP_LOSS_HINT = (
    "服务端实际收到的参数结构见 received_args_shape；该信息仅反映服务端入参形态，"
    "无法判断遗漏发生在生成阶段还是传输阶段，也不能证明平台不支持嵌套参数。"
    "若同一逻辑批次连续第 2 次收到参数校验失败，请立即停止重派并向用户报告。"
    "prompt_file 仅可替代单任务的 prompt 内容，不能替代 tasks 数组。"
)

ALLOWED_DISPATCH_TOP_KEYS = {"tasks", "wait_timeout_sec"}
ALLOWED_VALIDATE_TOP_KEYS = {"tasks"}
ALLOWED_WAIT_TOP_KEYS = {"job_ids", "wait_timeout_sec", "cancel"}
ALLOWED_SESSION_DETAIL_TOP_KEYS = {"session_id", "include_thinking"}
ALLOWED_LIST_MODELS_TOP_KEYS = {"force_refresh"}
ALLOWED_TASK_KEYS = {
    "name",
    "provider",
    "model",
    "prompt",
    "prompt_file",
    "allow_non_whitelisted",
    "reasoning_effort",
    "permission_mode",
    "cwd",
    "session_id",
    "include_thinking",
    "allow_nested_subagents",
    "idempotency_key",
    "timeout_sec",
    "stream_idle_timeout_sec",
}


def log_err(msg: str) -> None:
    """Write diagnostic message strictly to stderr (never stdout)."""
    try:
        sys.stderr.write(f"[dsh-subagent-mcp] {msg}\n")
        sys.stderr.flush()
    except Exception:
        pass


# ---------------------------------------------------------------------------
# Custom YAML Loader (tolerating !!js tags, rejecting duplicate keys)
# ---------------------------------------------------------------------------

class DshYamlLoader(yaml.SafeLoader):
    """YAML 1.2 Core-aligned SafeLoader tolerating !!js tags and rejecting duplicate keys.

    DSH (`yaml` npm v2) dumps YAML 1.2 where unquoted `off`/`on`/`yes`/`no` are plain
    strings (e.g. `reasoningEfforts: { off: none }`), whereas PyYAML's default SafeLoader
    uses YAML 1.1 and coerces `off` -> `False`, corrupting `--patch` round-trips into
    `{"false": "none"}` (`NO_ADAPTER`). Align implicit scalar resolvers to YAML 1.2 Core.
    """

    yaml_implicit_resolvers = {
        k: [
            (tag, pat)
            for (tag, pat) in v
            if tag not in (
                "tag:yaml.org,2002:bool",
                "tag:yaml.org,2002:int",
                "tag:yaml.org,2002:float",
                "tag:yaml.org,2002:timestamp",
            )
        ]
        for k, v in yaml.SafeLoader.yaml_implicit_resolvers.items()
    }

    def construct_mapping(self, node: yaml.MappingNode, deep: bool = False) -> dict[Any, Any]:
        mapping: dict[Any, Any] = {}
        for key_node, value_node in node.value:
            key = self.construct_object(key_node, deep=deep)
            try:
                if key in mapping:
                    raise yaml.constructor.ConstructorError(
                        "while constructing a mapping",
                        node.start_mark,
                        f"found duplicate key ({key!r})",
                        key_node.start_mark,
                    )
            except TypeError:
                pass
            mapping[key] = self.construct_object(value_node, deep=deep)
        return mapping


DshYamlLoader.add_implicit_resolver(
    "tag:yaml.org,2002:bool",
    re.compile(r"^(?:true|True|TRUE|false|False|FALSE)$"),
    list("tTfF"),
)
DshYamlLoader.add_implicit_resolver(
    "tag:yaml.org,2002:int",
    re.compile(r"^(?:[-+]?[0-9]+|0o[0-7]+|0x[0-9a-fA-F]+)$"),
    list("-+0123456789"),
)
DshYamlLoader.add_implicit_resolver(
    "tag:yaml.org,2002:float",
    re.compile(
        r"^(?:[-+]?(?:\.[0-9]+|[0-9]+(?:\.[0-9]*)?)(?:[eE][-+]?[0-9]+)?|[-+]?\.(?:inf|Inf|INF)|\.(?:nan|NaN|NAN))$"
    ),
    list("-+0123456789."),
)


def _ignore_custom_tags(loader: yaml.SafeLoader, tag_suffix: str, node: yaml.Node) -> Any:
    tag_label = tag_suffix or "js"
    if isinstance(node, yaml.ScalarNode):
        return f"!!{tag_label} {loader.construct_scalar(node)}"
    if isinstance(node, yaml.SequenceNode):
        return loader.construct_sequence(node)
    if isinstance(node, yaml.MappingNode):
        return loader.construct_mapping(node)
    return None


DshYamlLoader.add_multi_constructor("!", _ignore_custom_tags)
DshYamlLoader.add_multi_constructor("tag:yaml.org,2002:js", _ignore_custom_tags)


def safe_load_dsh_yaml(text: str) -> Any:
    return yaml.load(text, Loader=DshYamlLoader)


# ---------------------------------------------------------------------------
# Validation & Diagnostic Helpers
# ---------------------------------------------------------------------------

def _is_valid_session_id(sid: Any) -> bool:
    if not isinstance(sid, str) or not sid:
        return False
    if ".." in sid:
        return False
    return bool(SESSION_ID_RE.match(sid))


def _is_valid_req_id(req_id: Any) -> bool:
    return isinstance(req_id, str) or (isinstance(req_id, int) and not isinstance(req_id, bool))


def _reject_nonstandard_json(token: str) -> Any:
    raise ValueError(f"Non-standard JSON constant not allowed: {token}")


def _parse_strict_bool(args: dict[str, Any], key: str, default: bool) -> tuple[bool, Optional[str]]:
    if key not in args:
        return default, None
    val = args[key]
    if not isinstance(val, bool):
        return default, f"Field '{key}' must be a strict boolean (true/false), got {type(val).__name__}"
    return val, None


def _parse_positive_float(
    args: dict[str, Any],
    key: str,
    default: float,
    min_val: float,
    max_val: float,
) -> tuple[float, Optional[str]]:
    if key not in args:
        return default, None
    val = args[key]
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        return default, (
            f"Field '{key}' must be a finite number in [{min_val}, {max_val}], got {type(val).__name__}"
        )
    try:
        fval = float(val)
    except (OverflowError, ValueError):
        return default, f"Field '{key}' overflows float range"
    if not math.isfinite(fval) or fval < min_val or fval > max_val:
        return default, f"Field '{key}' must be a finite number in [{min_val}, {max_val}], got {val!r}"
    return fval, None


def _reject_unknown_keys(obj: dict[str, Any], allowed_keys: set[str], context_name: str) -> Optional[str]:
    unknown = sorted(str(k)[:64] for k in obj.keys() if k not in allowed_keys)
    if unknown:
        return f"Unknown field(s) in {context_name}: {unknown}"
    return None


RETRYABLE_ERROR_CODES = {"TIMEOUT", "TRANSPORT", "SERVER", "EMPTY_RESPONSE", "RATE_LIMIT", "JOB_TIMEOUT"}
_RETRY_AFTER_RE = re.compile(r"retry[-_\s]after\s*[:=]\s*(\d+(?:\.\d+)?)", re.IGNORECASE)


def _extract_retry_after_sec(message: str) -> Optional[float]:
    if not message:
        return None
    m = _RETRY_AFTER_RE.search(message)
    if not m:
        return None
    try:
        val = float(m.group(1))
        if math.isfinite(val) and val >= 0.0:
            return min(MAX_RETRY_AFTER_SEC, val)
    except ValueError:
        pass
    return None


def _classify_failure_detailed(
    code: Optional[str],
    message: str,
) -> tuple[str, bool, str, Optional[float]]:
    """Classify a DSH failure into (error_code, retryable, retry_class, retry_after_sec).
    Explicit hard errors (QUOTA, AUTH, INVALID_REQUEST, etc.) take strict precedence over
    numeric substring matches so e.g. '429' inside a quota/auth message never enters R-track."""
    msg = (message or "").lower()
    c = (code or "").strip().upper()
    quota_markers = (
        "insufficient_quota",
        "quota exceeded",
        "exceeded your current quota",
        "balance",
        "余额",
        "额度",
        "billing",
    )
    if any(m in msg for m in quota_markers):
        return "QUOTA", False, "hard_error", None
    if c == "AUTH" or "authentication required" in msg or "unauthorized" in msg or re.search(r"\b401\b", msg):
        return "AUTH", False, "hard_error", None
    if c in ("INVALID_REQUEST", "IMAGE_OFFLOAD_REQUIRED", "ABORTED"):
        return c, False, "hard_error", None

    if c == "RATE_LIMIT" or "rate limit" in msg or "rate_limit" in msg or re.search(r"\b429\b", msg):
        return "RATE_LIMIT", True, "rate_limit", _extract_retry_after_sec(message)
    if (
        c in ("OVERLOADED", "503")
        or "server_is_overloaded" in msg
        or "overloaded" in msg
        or re.search(r"\b503\b", msg)
    ):
        return "SERVER", True, "overload", _extract_retry_after_sec(message)

    if c in ("TIMEOUT", "TRANSPORT", "SERVER", "EMPTY_RESPONSE"):
        return c, True, "transient", None
    # PI_AI_ERROR / missing code: classify by message. DSH does NOT retry PI_AI_ERROR internally.
    if "stream idle timeout" in msg:
        return "TIMEOUT", True, "transient", None
    if "empty_stream" in msg or "empty response" in msg:
        return "EMPTY_RESPONSE", True, "transient", None
    if any(
        m in msg
        for m in (
            "stream was interrupted",
            "connection lost",
            "econnreset",
            "socket hang up",
            "fetch failed",
            "unexpected eof",
            "malformed server-sent event",
        )
    ):
        return "TRANSPORT", True, "transient", None
    if any(m in msg for m in ("server_error", "502", "504", "500 ")) or re.search(r"\b(?:500|502|504)\b", msg):
        return "SERVER", True, "transient", None
    return (c or "UNKNOWN"), False, "hard_error", None


def _classify_failure(code: Optional[str], message: str) -> tuple[str, bool]:
    err_code, retryable, _, _ = _classify_failure_detailed(code, message)
    return err_code, retryable


def _contains_custom_tag(value: Any) -> bool:
    """True if a YAML value loaded via safe_load_dsh_yaml carried a custom tag (stringified as '!!...')."""
    if isinstance(value, str):
        return value.startswith("!!")
    if isinstance(value, dict):
        return any(_contains_custom_tag(k) or _contains_custom_tag(v) for k, v in value.items())
    if isinstance(value, list):
        return any(_contains_custom_tag(v) for v in value)
    return False


def _summarize_args_shape(raw_args: Any) -> dict[str, Any]:
    """Build compact structural metadata for diagnostics without echoing prompt contents."""
    if not isinstance(raw_args, dict):
        return {
            "args_type": type(raw_args).__name__,
            "length": len(raw_args) if isinstance(raw_args, (list, str, tuple, dict, set)) else None,
        }

    top_keys = [str(k)[:40] for k in list(raw_args.keys())[:16]]
    summary: dict[str, Any] = {
        "args_type": "dict",
        "top_keys": top_keys,
    }
    if "tasks" not in raw_args:
        summary["tasks_type"] = "missing"
        return summary

    tasks = raw_args.get("tasks")
    summary["tasks_type"] = type(tasks).__name__
    if not isinstance(tasks, list):
        return summary

    summary["tasks_len"] = len(tasks)
    items_preview: list[dict[str, Any]] = []
    for idx, item in enumerate(tasks[:MAX_BATCH_ITEMS]):
        if not isinstance(item, dict):
            items_preview.append({"index": idx, "type": type(item).__name__})
            continue
        present = [str(k)[:40] for k in list(item.keys())[:16]]
        missing_req: list[str] = []
        for req_k in ("name", "provider", "model"):
            val = item.get(req_k)
            if not isinstance(val, str) or not val.strip():
                missing_req.append(req_k)
        if "prompt" not in item and "prompt_file" not in item:
            missing_req.append("prompt|prompt_file")
        items_preview.append({
            "index": idx,
            "type": "dict",
            "present_keys": present,
            "missing_required": missing_req,
        })
    summary["tasks_preview"] = items_preview
    if len(tasks) > MAX_BATCH_ITEMS:
        summary["preview_truncated"] = True
    return summary


# ---------------------------------------------------------------------------
# Job State & Planning Data Structures
# ---------------------------------------------------------------------------

@dataclass
class EvictedIdempotencyEntry:
    job_id: str
    name: str
    provider: str
    model: str
    resolved_reasoning_effort: Optional[str]
    permission_mode: str
    cwd: str
    session_id: Optional[str]
    idempotency_key: str
    param_fingerprint: str
    terminal_status: str
    events_path: Optional[str]
    evicted_at: float = field(default_factory=time.monotonic)

    def to_evicted_result_dict(self, override_name: Optional[str] = None) -> dict[str, Any]:
        return {
            "job_id": self.job_id,
            "name": override_name or self.name,
            "status": "idempotent_result_evicted",
            "terminal_status": self.terminal_status,
            "provider": self.provider,
            "model": self.model,
            "reasoning_effort": self.resolved_reasoning_effort,
            "permission_mode": self.permission_mode,
            "cwd": self.cwd,
            "session_id": self.session_id,
            "idempotency_key": self.idempotency_key,
            "events_path": self.events_path,
            "cached_from_idempotency": True,
            "error_code": "IDEMPOTENT_RESULT_EVICTED",
            "retryable": False,
            "error": (
                f"Job {self.job_id} previously completed with terminal status '{self.terminal_status}', "
                f"and its full result payload was evicted from memory after >{MAX_RETAINED_JOBS} jobs. "
                "Inspect session_id via dsh_get_session_detail instead of re-running."
            ),
        }


@dataclass
class JobRecord:
    job_id: str
    name: str
    provider: str
    model: str
    resolved_reasoning_effort: Optional[str]
    permission_mode: str
    cwd: str
    prompt: str
    session_id: Optional[str] = None
    initial_session_id: Optional[str] = None
    baseline_turns_count: int = 0
    new_turns_count: Optional[int] = None
    include_thinking: bool = False
    allow_nested_subagents: bool = False
    allow_non_whitelisted: bool = False
    idempotency_key: Optional[str] = None
    param_fingerprint: Optional[str] = None
    timeout_sec: float = DEFAULT_TIMEOUT_SEC
    stream_idle_timeout_sec: float = DEFAULT_STREAM_IDLE_TIMEOUT_SEC
    stream_idle_override: Optional[str] = None
    error_code: Optional[str] = None
    retryable: Optional[bool] = None
    retry_class: Optional[str] = None
    retry_state: Optional[str] = None
    overload_retries_used: int = 0
    backoff_total_ms: int = 0
    overload_exhausted_reason: Optional[str] = None
    recovered_stream_errors_count: int = 0
    progress_made: Optional[bool] = None
    archive_turns_count: Optional[int] = None
    last_turn_steps: Optional[int] = None
    last_turn_status: Optional[str] = None
    last_turn_answer: Optional[str] = None
    status: str = "queued"
    exit_code: Optional[int] = None
    final_answer: Optional[str] = None
    partial_output: Optional[str] = None
    thinking: Optional[str] = None
    thinking_blocks_count: int = 0
    steps_total: int = 0
    steps_with_usage: int = 0
    token_usage_complete: bool = False
    usage: Optional[dict[str, Optional[int]]] = None
    error: Optional[str] = None
    detail: Optional[str] = None
    stderr_tail: Optional[str] = None
    malformed_json_lines: int = 0
    output_truncated: bool = False
    created_at: float = field(default_factory=time.monotonic)
    started_at: Optional[float] = None
    finished_at: Optional[float] = None
    events_path: Optional[str] = None
    patch_path: Optional[str] = None
    patch_name: Optional[str] = None
    pid: Optional[int] = None
    pgid: Optional[int] = None
    task: Optional[asyncio.Task[dict[str, Any]]] = None
    text_chunks: list[str] = field(default_factory=list)
    thinking_chunks: list[str] = field(default_factory=list)
    owned_sessions: set[str] = field(default_factory=set)
    cancel_requested: bool = False
    _cleanup_started: bool = False
    _finalized: bool = False

    def duration_ms(self) -> int:
        ref_start = self.started_at if self.started_at is not None else self.created_at
        ref_end = self.finished_at if self.finished_at is not None else time.monotonic()
        return max(0, int((ref_end - ref_start) * 1000))

    def to_result_dict(self, cached_from_idempotency: bool = False) -> dict[str, Any]:
        dur_ms = self.duration_ms()

        # 1. In-flight compact view: keep polling payload tiny (<3 KiB for 12 jobs) so wait_jobs never spills to disk
        if self.status in ("queued", "running"):
            in_flight: dict[str, Any] = {
                "job_id": self.job_id,
                "name": self.name,
                "status": self.status,
                "provider": self.provider,
                "model": self.model,
                "steps_total": self.steps_total,
                "duration_ms": dur_ms,
            }
            if self.session_id:
                in_flight["session_id"] = self.session_id
            if self.retry_state is not None or self.overload_retries_used > 0 or self.backoff_total_ms > 0:
                in_flight["retry_state"] = self.retry_state
                in_flight["overload_retries_used"] = self.overload_retries_used
                in_flight["backoff_total_ms"] = self.backoff_total_ms
            if cached_from_idempotency:
                in_flight["cached_from_idempotency"] = True
            return in_flight

        # 2. Normal completed view: omit null diagnostic keys while preserving core metadata & non-null usage
        if self.status == "completed":
            compact_usage: Optional[dict[str, int]] = None
            if isinstance(self.usage, dict):
                filtered_u = {k: v for k, v in self.usage.items() if v is not None}
                if filtered_u:
                    compact_usage = filtered_u  # type: ignore[assignment]
            done_out: dict[str, Any] = {
                "job_id": self.job_id,
                "name": self.name,
                "status": "completed",
                "provider": self.provider,
                "model": self.model,
                "reasoning_effort": self.resolved_reasoning_effort,
                "session_id": self.session_id,
                "final_answer": self.final_answer,
                "steps_total": self.steps_total,
                "duration_ms": dur_ms,
                "usage": compact_usage,
            }
            if self.events_path:
                done_out["events_path"] = self.events_path
            if self.include_thinking:
                done_out["thinking"] = "".join(self.thinking_chunks) if self.thinking_chunks else self.thinking
            if self.recovered_stream_errors_count > 0:
                done_out["recovered_stream_errors_count"] = self.recovered_stream_errors_count
            if self.malformed_json_lines > 0:
                done_out["malformed_json_lines"] = self.malformed_json_lines
            if self.output_truncated:
                done_out["output_truncated"] = True
            if cached_from_idempotency:
                done_out["cached_from_idempotency"] = True
            return done_out

        # 3. Abnormal / failure terminal view: preserve 100% of diagnostic & R/A/B fields (including boolean False)
        partial = "".join(self.text_chunks) if self.text_chunks else self.partial_output
        out: dict[str, Any] = {
            "job_id": self.job_id,
            "name": self.name,
            "status": self.status,
            "provider": self.provider,
            "model": self.model,
            "reasoning_effort": self.resolved_reasoning_effort,
            "permission_mode": self.permission_mode,
            "cwd": self.cwd,
            "session_id": self.session_id,
            "exit_code": self.exit_code,
            "final_answer": None,
            "partial_output": partial if partial else None,
            "thinking_blocks_count": self.thinking_blocks_count,
            "steps_total": self.steps_total,
            "steps_with_usage": self.steps_with_usage,
            "token_usage_complete": self.token_usage_complete,
            "usage": self.usage,
            "duration_ms": dur_ms,
            "events_path": self.events_path,
            "error": self.error,
            "detail": self.detail,
            "error_code": self.error_code,
            "retryable": self.retryable,
            "retry_class": self.retry_class,
            "retry_state": self.retry_state,
            "overload_retries_used": self.overload_retries_used,
            "backoff_total_ms": self.backoff_total_ms,
            "overload_exhausted_reason": self.overload_exhausted_reason,
            "baseline_turns_count": self.baseline_turns_count,
            "new_turns_count": self.new_turns_count,
            "progress_made": self.progress_made,
            "archive_turns_count": self.archive_turns_count,
            "last_turn_steps": self.last_turn_steps,
            "last_turn_status": self.last_turn_status,
            "last_turn_answer": self.last_turn_answer,
            "timeout_sec": self.timeout_sec,
            "stream_idle_timeout_sec": self.stream_idle_timeout_sec,
            "stream_idle_override": self.stream_idle_override,
        }
        if self.include_thinking:
            out["thinking"] = "".join(self.thinking_chunks) if self.thinking_chunks else self.thinking
        if self.recovered_stream_errors_count > 0:
            out["recovered_stream_errors_count"] = self.recovered_stream_errors_count
        if self.malformed_json_lines > 0:
            out["malformed_json_lines"] = self.malformed_json_lines
        if self.output_truncated:
            out["output_truncated"] = True
        if self.stderr_tail:
            out["stderr_tail"] = self.stderr_tail
        if cached_from_idempotency:
            out["cached_from_idempotency"] = True
        return out


@dataclass
class _PreparedTaskPlan:
    idx: int
    mode: str  # "new" | "reuse_existing" | "evicted_ledger"
    name: str
    provider: str
    model: str
    resolved_reasoning_effort: Optional[str]
    permission_mode: str
    cwd: str
    prompt: str
    session_id: Optional[str]
    include_thinking: bool
    allow_nested_subagents: bool
    allow_non_whitelisted: bool
    idempotency_key: Optional[str]
    param_fingerprint: str
    timeout_sec: float
    events_path: Optional[str]
    existing_job_id: Optional[str] = None
    stream_idle_timeout_sec: float = DEFAULT_STREAM_IDLE_TIMEOUT_SEC
    baseline_turns_count: int = 0


# ---------------------------------------------------------------------------
# Core Manager: DshSubagentManager
# ---------------------------------------------------------------------------

class DshSubagentManager:
    def __init__(
        self,
        dsh_bin: Optional[str] = None,
        zstdcat_bin: Optional[str] = None,
        patch_dir: Optional[str] = None,
        sessions_root: Optional[str] = None,
        max_concurrent: Optional[int] = None,
        desktop_patch_path: Optional[str] = None,
        headless_patch_path: Optional[str] = None,
        legacy_settings_path: Optional[str] = None,
        default_workspace_cwd: Optional[str] = None,
        fallback_workspace_cwd: Optional[str] = None,
    ) -> None:
        self.dsh_bin = dsh_bin or os.environ.get("DSH_BIN", DEFAULT_DSH_BIN)
        self.zstdcat_bin = zstdcat_bin or os.environ.get("ZSTDCAT_BIN", DEFAULT_ZSTDCAT_BIN)
        self.patch_dir = Path(patch_dir or os.environ.get("DSH_PATCH_DIR", DEFAULT_PATCH_DIR))
        self.sessions_root = Path(sessions_root or os.environ.get("DSH_SESSIONS_ROOT", SESSIONS_ROOT))
        self.desktop_patch_path = desktop_patch_path or os.environ.get(
            "DSH_DESKTOP_PATCH_PATH", DESKTOP_PATCH_PATH
        )
        self.headless_patch_path = headless_patch_path or os.environ.get(
            "DSH_HEADLESS_PATCH_PATH", HEADLESS_PATCH_PATH
        )
        self.legacy_settings_path = legacy_settings_path or os.environ.get(
            "DSH_LEGACY_SETTINGS_PATH", LEGACY_SETTINGS_PATH
        )
        self.default_workspace_cwd = default_workspace_cwd or os.environ.get(
            "DSH_DEFAULT_CWD", DEFAULT_WORKSPACE_CWD
        )
        self.fallback_workspace_cwd = fallback_workspace_cwd or os.environ.get(
            "DSH_FALLBACK_CWD", FALLBACK_WORKSPACE_CWD
        )

        self.max_concurrent = self._resolve_max_concurrent(max_concurrent)
        self.semaphore = asyncio.Semaphore(self.max_concurrent)
        self._zstd_semaphore = asyncio.Semaphore(MAX_CONCURRENT_ZSTD)
        self._launch_pacer_lock = asyncio.Lock()
        self._next_launch_slot: float = 0.0

        self.instance_id = uuid.uuid4().hex[:12]
        self.mcp_pid = os.getpid()
        self.mcp_lstart = self._get_process_lstart(self.mcp_pid)

        self.jobs: dict[str, JobRecord] = {}
        self.idempotency_ledger: OrderedDict[str, EvictedIdempotencyEntry] = OrderedDict()
        self.idempotency_index: dict[str, str] = {}   # idempotency_key -> job_id (live or ledger)
        self.session_owners: dict[str, str] = {}      # session_id -> job_id
        self.active_procs: dict[str, asyncio.subprocess.Process] = {}

        self._pids_lock = asyncio.Lock()
        self._admission_lock = asyncio.Lock()
        self._model_refresh_lock = asyncio.Lock()

        self._model_cache: Optional[dict[str, Any]] = None
        self._model_cache_ts: float = 0.0
        self._model_cache_sigs: Optional[tuple[Any, ...]] = None
        # Effective llm-pi-ai entry from the latest --dump-config (all layers merged).
        self._pi_ai_entry: Optional[dict[str, Any]] = None

        self._ensure_patch_dir()
        self._register_active_instance_sync()

    @staticmethod
    def _resolve_max_concurrent(explicit_val: Optional[int]) -> int:
        if explicit_val is not None:
            if isinstance(explicit_val, bool) or not isinstance(explicit_val, int) or explicit_val < 1:
                raise ValueError(f"max_concurrent must be a positive integer, got {explicit_val!r}")
            return explicit_val
        raw_env = os.environ.get("DSH_MAX_CONCURRENT")
        if raw_env is None:
            return MAX_CONCURRENT
        trimmed = raw_env.strip()
        if re.fullmatch(r"[0-9]+", trimmed):
            parsed = int(trimmed)
            if MIN_CONCURRENT_ENV <= parsed <= MAX_CONCURRENT_ENV:
                return parsed
        log_err(
            f"Invalid DSH_MAX_CONCURRENT={raw_env!r} (expected decimal integer in "
            f"[{MIN_CONCURRENT_ENV}, {MAX_CONCURRENT_ENV}]); falling back to {MAX_CONCURRENT}"
        )
        return MAX_CONCURRENT

    def _ensure_patch_dir(self) -> None:
        self.patch_dir.mkdir(parents=True, exist_ok=True)
        try:
            os.chmod(self.patch_dir, 0o700)
        except OSError:
            pass

    @property
    def running_pids_path(self) -> Path:
        return self.patch_dir / "running_pids.json"

    @property
    def active_instances_path(self) -> Path:
        return self.patch_dir / "active_instances.json"

    @property
    def running_pids_lock_path(self) -> Path:
        return self.patch_dir / "running_pids.lock"

    # -----------------------------------------------------------------------
    # Process Inspection, Managed Paths & Multi-Instance Orphan Recovery
    # -----------------------------------------------------------------------

    @staticmethod
    def _get_pid_cmdline_macos(target_pid: int) -> str:
        """Read process argv via macOS sysctl KERN_PROCARGS2."""
        try:
            libc = ctypes.CDLL("/usr/lib/libc.dylib")
            mib = (ctypes.c_int * 3)(1, 49, int(target_pid))  # CTL_KERN=1, KERN_PROCARGS2=49
            size = ctypes.c_size_t(65536)
            buf = ctypes.create_string_buffer(65536)
            rc = libc.sysctl(mib, 3, buf, ctypes.byref(size), None, 0)
            if rc == 0 and size.value > 4:
                raw = buf.raw[: size.value]
                argc = int.from_bytes(raw[:4], byteorder=sys.byteorder, signed=True)
                parts = [p.decode("utf-8", errors="ignore") for p in raw[4:].split(b"\x00") if p]
                if parts:
                    return " ".join(parts[: max(2, argc + 1)])
        except Exception:
            pass
        return ""

    @staticmethod
    def _get_process_meta(target_pid: int) -> Optional[dict[str, Any]]:
        """Query uid, pgid, lstart for a single pid via `/bin/ps`."""
        if not isinstance(target_pid, int) or target_pid <= 0:
            return None
        try:
            res = subprocess.run(
                ["/bin/ps", "-p", str(target_pid), "-o", "uid=,pgid=,lstart="],
                capture_output=True,
                text=True,
                timeout=2.0,
            )
            line = (res.stdout or "").strip()
            if res.returncode != 0 or not line:
                return None
            parts = line.split(None, 2)
            if len(parts) < 3:
                return None
            return {
                "uid": int(parts[0]),
                "pgid": int(parts[1]),
                "lstart": parts[2].strip(),
            }
        except Exception:
            return None

    @classmethod
    def _get_process_lstart(cls, target_pid: int) -> Optional[str]:
        meta = cls._get_process_meta(target_pid)
        return meta["lstart"] if meta else None

    @classmethod
    def _is_mcp_instance_alive(
        cls,
        mcp_pid: Any,
        recorded_lstart: Any = None,
    ) -> bool:
        """
        Return True if the recorded MCP host process is still alive and owned by
        the current user (with matching start time when recorded).
        """
        if isinstance(mcp_pid, bool) or not isinstance(mcp_pid, int) or mcp_pid <= 0:
            return False
        try:
            os.kill(mcp_pid, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            return False

        meta = cls._get_process_meta(mcp_pid)
        if meta is None:
            return False
        if meta["uid"] != os.getuid():
            return False
        if isinstance(recorded_lstart, str) and recorded_lstart and meta["lstart"] != recorded_lstart:
            return False
        return True

    def _resolve_managed_patch_path(self, patch_name_or_path: Any) -> Optional[Path]:
        """
        Resolve a patch filename strictly inside `self.patch_dir`, rejecting
        symlinks, path traversal, or paths outside the managed directory.
        """
        if not isinstance(patch_name_or_path, str) or not patch_name_or_path.strip():
            return None
        raw = patch_name_or_path.strip()
        if "/" in raw or "\\" in raw:
            # Allow legacy full path only if it strictly resolves inside self.patch_dir
            candidate = Path(raw)
        else:
            candidate = self.patch_dir / raw

        name = candidate.name
        if not (name.startswith("patch_") and name.endswith(".yml")):
            return None
        try:
            patch_dir_real = self.patch_dir.resolve()
            if candidate.is_symlink():
                return None
            parent_real = candidate.parent.resolve()
            if parent_real != patch_dir_real:
                return None
            return patch_dir_real / name
        except OSError:
            return None

    def _unlink_managed_patch(self, patch_name_or_path: Any) -> Optional[str]:
        managed = self._resolve_managed_patch_path(patch_name_or_path)
        if managed is None:
            return None
        try:
            if managed.exists() and not managed.is_symlink() and managed.is_file():
                managed.unlink()
                return str(managed)
        except OSError:
            pass
        return None

    def _with_pids_file_lock(self, fn: Any) -> Any:
        """Execute `fn(current_dict)` under exclusive `fcntl.flock` on running_pids.lock."""
        self._ensure_patch_dir()
        lock_fd = os.open(str(self.running_pids_lock_path), os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX)
            current = self._read_running_pids_sync()
            result = fn(current)
            return result
        finally:
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_UN)
            except OSError:
                pass
            try:
                os.close(lock_fd)
            except OSError:
                pass

    def _read_running_pids_sync(self) -> dict[str, Any]:
        if not self.running_pids_path.exists():
            return {}
        try:
            raw = self.running_pids_path.read_text(encoding="utf-8")
            data = json.loads(raw) if raw.strip() else {}
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}

    def _write_running_pids_sync(self, data: dict[str, Any]) -> None:
        self._ensure_patch_dir()
        try:
            fd, tmp_path = tempfile.mkstemp(prefix=".pids_", suffix=".tmp", dir=str(self.patch_dir))
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
            os.chmod(tmp_path, 0o600)
            os.replace(tmp_path, str(self.running_pids_path))
        except Exception as exc:
            log_err(f"Failed writing running_pids.json: {exc}")

    def _read_active_instances_sync(self) -> dict[str, Any]:
        if not self.active_instances_path.exists():
            return {}
        try:
            raw = self.active_instances_path.read_text(encoding="utf-8")
            data = json.loads(raw) if raw.strip() else {}
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}

    def _write_active_instances_sync(self, data: dict[str, Any]) -> None:
        self._ensure_patch_dir()
        try:
            fd, tmp_path = tempfile.mkstemp(prefix=".inst_", suffix=".tmp", dir=str(self.patch_dir))
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
            os.chmod(tmp_path, 0o600)
            os.replace(tmp_path, str(self.active_instances_path))
        except Exception as exc:
            log_err(f"Failed writing active_instances.json: {exc}")

    def _register_active_instance_sync(self) -> None:
        def _work(_pids: dict[str, Any]) -> None:
            insts = self._read_active_instances_sync()
            pruned: dict[str, Any] = {}
            for inst_id, meta in insts.items():
                if not isinstance(meta, dict):
                    continue
                if inst_id == self.instance_id:
                    continue
                if self._is_mcp_instance_alive(meta.get("mcp_pid"), meta.get("mcp_lstart")):
                    pruned[inst_id] = meta
            pruned[self.instance_id] = {
                "mcp_pid": self.mcp_pid,
                "mcp_lstart": self.mcp_lstart,
                "uid": os.getuid(),
                "registered_at": time.time(),
            }
            self._write_active_instances_sync(pruned)

        try:
            self._with_pids_file_lock(_work)
        except Exception as exc:
            log_err(f"Failed registering active MCP instance: {exc}")

    async def _register_running_pid(
        self,
        job_id: str,
        pid: int,
        pgid: int,
        patch_name: str,
        cmd_hint: str,
        attempt_seq: int = 1,
    ) -> None:
        proc_lstart = await asyncio.to_thread(self._get_process_lstart, pid)

        def _update(current: dict[str, Any]) -> None:
            current[job_id] = {
                "mcp_instance_id": self.instance_id,
                "mcp_pid": self.mcp_pid,
                "mcp_lstart": self.mcp_lstart,
                "pid": pid,
                "pgid": pgid,
                "attempt_seq": attempt_seq,
                "uid": os.getuid(),
                "proc_lstart": proc_lstart,
                "patch_name": patch_name,
                "cmd_hint": cmd_hint,
                "started_at": time.time(),
            }
            self._write_running_pids_sync(current)

        async with self._pids_lock:
            await asyncio.to_thread(self._with_pids_file_lock, _update)

    async def _unregister_running_pid(
        self,
        job_id: str,
        expected_pid: Optional[int] = None,
    ) -> None:
        def _update(current: dict[str, Any]) -> None:
            rec = current.get(job_id)
            if isinstance(rec, dict):
                if expected_pid is not None and rec.get("pid") != expected_pid:
                    return
                del current[job_id]
                self._write_running_pids_sync(current)
            elif job_id in current and expected_pid is None:
                del current[job_id]
                self._write_running_pids_sync(current)

        async with self._pids_lock:
            await asyncio.to_thread(self._with_pids_file_lock, _update)

    def _verify_and_kill_orphan_pgid(
        self,
        pid: Optional[int],
        pgid: int,
        patch_name: Optional[str],
        cmd_hint: str = "dsh",
        recorded_uid: Optional[int] = None,
        recorded_lstart: Optional[str] = None,
    ) -> bool:
        """
        Verify uid, pgid, start time, and command markers before killing an
        orphan process group from a dead MCP instance.
        """
        if isinstance(pgid, bool) or not isinstance(pgid, int) or pgid <= 1:
            return False

        my_uid = os.getuid()
        if isinstance(recorded_uid, int) and not isinstance(recorded_uid, bool) and recorded_uid != my_uid:
            return False

        if isinstance(pid, int) and not isinstance(pid, bool) and pid > 1:
            meta = self._get_process_meta(pid)
            if meta is not None:
                if meta["uid"] != my_uid or meta["pgid"] != pgid:
                    return False
                if isinstance(recorded_lstart, str) and recorded_lstart and meta["lstart"] != recorded_lstart:
                    return False

        commands_output: list[str] = []
        for candidate_pid in {p for p in (pid, pgid) if isinstance(p, int) and not isinstance(p, bool) and p > 1}:
            cmd_s = self._get_pid_cmdline_macos(candidate_pid)
            if cmd_s:
                commands_output.append(cmd_s)

        if not commands_output and isinstance(pid, int) and not isinstance(pid, bool) and pid > 1:
            try:
                res = subprocess.run(
                    ["/bin/ps", "-p", str(pid), "-o", "command="],
                    capture_output=True,
                    text=True,
                    timeout=2.0,
                )
                if res.stdout.strip():
                    commands_output.append(res.stdout.strip())
            except Exception:
                pass

        if not commands_output:
            try:
                res_g = subprocess.run(
                    ["/bin/ps", "-g", str(pgid), "-o", "uid=,command="],
                    capture_output=True,
                    text=True,
                    timeout=2.0,
                )
                for line in (res_g.stdout or "").splitlines():
                    line_s = line.strip()
                    if not line_s:
                        continue
                    parts = line_s.split(None, 1)
                    if len(parts) == 2:
                        try:
                            if int(parts[0]) == my_uid:
                                commands_output.append(parts[1])
                        except ValueError:
                            pass
            except Exception:
                pass

        if not commands_output:
            return False

        joined = "\n".join(commands_output)
        has_headless = "--profile headless" in joined
        has_patch = bool(patch_name and os.path.basename(patch_name) in joined)
        has_hint = bool(cmd_hint and cmd_hint in joined)
        if not (has_headless and (has_patch or has_hint)):
            return False

        killed = False
        try:
            os.killpg(pgid, signal.SIGTERM)
            killed = True
        except (ProcessLookupError, PermissionError):
            return False

        deadline = time.monotonic() + 0.5
        while time.monotonic() < deadline:
            try:
                os.killpg(pgid, 0)
            except ProcessLookupError:
                return True
            except PermissionError:
                break
            time.sleep(0.05)

        try:
            os.killpg(pgid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
        return killed

    def cleanup_orphans_on_startup(self) -> dict[str, Any]:
        """
        Inspect running_pids.json & active_instances.json under flock. Preserve entries
        and patch files whose MCP host process is still alive; only terminate & clean
        orphans whose MCP host process is confirmed dead.
        """
        killed_pgids: list[int] = []
        removed_patches: list[str] = []

        def _work(recorded: dict[str, Any]) -> None:
            surviving: dict[str, Any] = {}
            surviving_patch_names: set[str] = {
                j.patch_name for j in self.jobs.values() if j.patch_name and j.status in ("queued", "running")
            }
            surviving_instance_ids: set[str] = {self.instance_id}

            raw_insts = self._read_active_instances_sync()
            surviving_insts: dict[str, Any] = {}
            for inst_id, meta in raw_insts.items():
                if not isinstance(meta, dict):
                    continue
                if inst_id == self.instance_id:
                    surviving_insts[inst_id] = meta
                    surviving_instance_ids.add(inst_id)
                elif self._is_mcp_instance_alive(meta.get("mcp_pid"), meta.get("mcp_lstart")):
                    surviving_insts[inst_id] = meta
                    surviving_instance_ids.add(inst_id)
            surviving_insts.setdefault(
                self.instance_id,
                {
                    "mcp_pid": self.mcp_pid,
                    "mcp_lstart": self.mcp_lstart,
                    "uid": os.getuid(),
                    "registered_at": time.time(),
                },
            )

            for job_id, info in recorded.items():
                if not isinstance(info, dict):
                    log_err(f"Skipping malformed running_pids entry for {job_id!r}")
                    continue

                rec_inst = info.get("mcp_instance_id")
                rec_mcp_pid = info.get("mcp_pid")
                rec_mcp_lstart = info.get("mcp_lstart")

                # Preserve live records owned by another live MCP instance (or active in this instance)
                if rec_inst == self.instance_id and job_id in self.jobs:
                    surviving[job_id] = info
                    if isinstance(info.get("patch_name"), str):
                        surviving_patch_names.add(info["patch_name"])
                    continue

                if rec_mcp_pid is not None and self._is_mcp_instance_alive(rec_mcp_pid, rec_mcp_lstart):
                    surviving[job_id] = info
                    if isinstance(rec_inst, str) and rec_inst:
                        surviving_instance_ids.add(rec_inst)
                    p_ref = info.get("patch_name") or info.get("patch_path")
                    if isinstance(p_ref, str) and p_ref:
                        surviving_patch_names.add(os.path.basename(p_ref))
                    continue

                pid = info.get("pid")
                pgid = info.get("pgid") if info.get("pgid") is not None else pid
                p_ref = info.get("patch_name") or info.get("patch_path")
                patch_name = os.path.basename(p_ref) if isinstance(p_ref, str) and p_ref else None
                cmd_hint = info.get("cmd_hint") if isinstance(info.get("cmd_hint"), str) else "dsh"
                rec_uid = info.get("uid")
                rec_proc_lstart = info.get("proc_lstart")

                if isinstance(pgid, int) and not isinstance(pgid, bool) and pgid > 1:
                    if self._verify_and_kill_orphan_pgid(
                        pid=pid if isinstance(pid, int) and not isinstance(pid, bool) else None,
                        pgid=pgid,
                        patch_name=patch_name,
                        cmd_hint=cmd_hint,
                        recorded_uid=rec_uid if isinstance(rec_uid, int) and not isinstance(rec_uid, bool) else None,
                        recorded_lstart=rec_proc_lstart if isinstance(rec_proc_lstart, str) else None,
                    ):
                        killed_pgids.append(pgid)

                unlinked = self._unlink_managed_patch(p_ref)
                if unlinked:
                    removed_patches.append(unlinked)

            # Remove unreferenced patch_*.yml inside patch_dir unless owned by a live MCP instance
            inst_patch_re = re.compile(r"^patch_([0-9a-f]{12})_")
            for p in self.patch_dir.glob("patch_*.yml"):
                if p.name in surviving_patch_names:
                    continue
                m = inst_patch_re.match(p.name)
                if m and m.group(1) in surviving_instance_ids:
                    continue
                unlinked = self._unlink_managed_patch(p.name)
                if unlinked:
                    removed_patches.append(unlinked)

            self._write_active_instances_sync(surviving_insts)
            self._write_running_pids_sync(surviving)

        self._with_pids_file_lock(_work)
        return {"killed_pgids": killed_pgids, "removed_patches": removed_patches}

    def shutdown_all_sync(self) -> None:
        """
        Synchronous cleanup hook for SIGTERM / SIGINT: terminate and remove ONLY
        processes and patches owned by THIS MCP instance_id.
        """
        def _work(current: dict[str, Any]) -> None:
            remaining: dict[str, Any] = {}
            for job_id, info in current.items():
                if not isinstance(info, dict):
                    continue
                if info.get("mcp_instance_id") != self.instance_id:
                    remaining[job_id] = info
                    continue

                pid = info.get("pid")
                pgid = info.get("pgid") if info.get("pgid") is not None else pid
                p_ref = info.get("patch_name") or info.get("patch_path")
                patch_name = os.path.basename(p_ref) if isinstance(p_ref, str) and p_ref else None
                cmd_hint = info.get("cmd_hint") if isinstance(info.get("cmd_hint"), str) else "dsh"
                rec_uid = info.get("uid")
                rec_lstart = info.get("proc_lstart")
                if isinstance(pgid, int) and not isinstance(pgid, bool) and pgid > 1:
                    self._verify_and_kill_orphan_pgid(
                        pid=pid if isinstance(pid, int) and not isinstance(pid, bool) else None,
                        pgid=pgid,
                        patch_name=patch_name,
                        cmd_hint=cmd_hint,
                        recorded_uid=rec_uid if isinstance(rec_uid, int) and not isinstance(rec_uid, bool) else None,
                        recorded_lstart=rec_lstart if isinstance(rec_lstart, str) else None,
                    )
                self._unlink_managed_patch(p_ref)

            # Also clean any in-memory active jobs of this instance not yet/still in current
            for job in list(self.jobs.values()):
                if job.pgid and job.status in ("queued", "running"):
                    try:
                        os.killpg(job.pgid, signal.SIGTERM)
                    except OSError:
                        pass
                if job.patch_name:
                    self._unlink_managed_patch(job.patch_name)

            inst_prefix = f"patch_{self.instance_id}_"
            for p in self.patch_dir.glob(f"{inst_prefix}*.yml"):
                self._unlink_managed_patch(p.name)

            raw_insts = self._read_active_instances_sync()
            if self.instance_id in raw_insts:
                raw_insts.pop(self.instance_id, None)
                self._write_active_instances_sync(raw_insts)

            self._write_running_pids_sync(remaining)

        self._with_pids_file_lock(_work)

    # -----------------------------------------------------------------------
    # Tool 1: dsh_list_models (Cache Signature + Fail-Closed Allowlist)
    # -----------------------------------------------------------------------

    @staticmethod
    def _file_sig(path_str: str) -> Any:
        try:
            real_p = os.path.realpath(path_str)
            st = os.stat(real_p)
            return (path_str, real_p, st.st_ino, st.st_mtime_ns, st.st_size)
        except OSError:
            return (path_str, None, None, None, None)

    def _current_config_sigs(self) -> tuple[Any, ...]:
        paths: list[str] = [
            self.headless_patch_path,
            str(Path(self.headless_patch_path).parent),
            self.desktop_patch_path,
            str(Path(self.desktop_patch_path).parent),
            self.legacy_settings_path,
            self.dsh_bin,
        ]
        try:
            contents_dir = Path(os.path.realpath(self.dsh_bin)).parents[3]
            if contents_dir.name == "Contents":
                paths.append(str(contents_dir / "Info.plist"))
                paths.append(str(contents_dir / "Resources" / "app.asar"))
        except Exception:
            pass
        return tuple(self._file_sig(p) for p in paths)

    async def _run_dump_config(self) -> tuple[list[dict[str, Any]], bool, Optional[str]]:
        """Run `dsh --profile headless --dump-config` with lock-protected cleanup and stdout cap."""
        proc: Optional[asyncio.subprocess.Process] = None
        try:
            proc = await asyncio.create_subprocess_exec(
                self.dsh_bin,
                "--profile",
                "headless",
                "--dump-config",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                start_new_session=True,
            )

            async def _read_limited_stdout() -> tuple[bytes, bool]:
                assert proc is not None and proc.stdout is not None
                buf = bytearray()
                truncated = False
                while True:
                    chunk = await proc.stdout.read(65536)
                    if not chunk:
                        break
                    if len(buf) < MAX_DUMP_CONFIG_BYTES:
                        take = MAX_DUMP_CONFIG_BYTES - len(buf)
                        buf.extend(chunk[:take])
                        if len(chunk) > take:
                            truncated = True
                    else:
                        truncated = True
                return bytes(buf), truncated

            async def _read_stderr() -> bytes:
                assert proc is not None and proc.stderr is not None
                return await proc.stderr.read(65536)

            (stdout_b, out_trunc), stderr_b, rc = await asyncio.wait_for(
                asyncio.gather(_read_limited_stdout(), _read_stderr(), proc.wait()),
                timeout=15.0,
            )
            if out_trunc:
                return [], False, f"--dump-config output exceeded {MAX_DUMP_CONFIG_BYTES} bytes"
            if rc != 0 or not stdout_b:
                err_s = stderr_b.decode("utf-8", errors="replace").strip()
                return [], False, err_s or f"--dump-config exited with code {rc}"

            loaded = safe_load_dsh_yaml(stdout_b.decode("utf-8", errors="strict"))
            if not isinstance(loaded, list):
                return [], False, "--dump-config did not return a YAML list"
            entries = [x for x in loaded if isinstance(x, dict)]
            return entries, True, None
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            return [], False, str(exc)
        finally:
            if proc is not None and proc.returncode is None:
                try:
                    await asyncio.shield(self._terminate_process_group(proc, proc.pid))
                except Exception:
                    pass

    async def list_models(self, force_refresh: bool = False) -> dict[str, Any]:
        sigs = self._current_config_sigs()
        now = time.monotonic()
        if (
            not force_refresh
            and self._model_cache is not None
            and self._model_cache.get("catalog_ready") is True
            and self._model_cache_sigs == sigs
            and (now - self._model_cache_ts) < MODEL_CACHE_TTL_SEC
        ):
            return self._model_cache

        async with self._model_refresh_lock:
            sigs = self._current_config_sigs()
            now = time.monotonic()
            if (
                not force_refresh
                and self._model_cache is not None
                and self._model_cache.get("catalog_ready") is True
                and self._model_cache_sigs == sigs
                and (now - self._model_cache_ts) < MODEL_CACHE_TTL_SEC
            ):
                return self._model_cache

            return await self._refresh_models_locked(sigs)

    @staticmethod
    def format_list_models_rpc(catalog: dict[str, Any]) -> dict[str, Any]:
        """Build compact RPC view (<3 KiB) without mutating internal full _model_cache."""
        configured = catalog.get("configured_models") or []
        non_whitelisted = [
            f"{m['provider']}/{m['model']} — {m.get('name') or m['model']} (max: {m.get('max_reasoning_effort') or 'none'})"
            for m in configured
            if isinstance(m, dict) and not m.get("allowed_for_subagent")
        ]
        rpc_view: dict[str, Any] = {
            "status": catalog.get("status"),
            "server_version": catalog.get("server_version"),
            "server_instance_id": catalog.get("server_instance_id"),
            "max_batch_items": catalog.get("max_batch_items"),
            "max_concurrent": catalog.get("max_concurrent"),
            "catalog_ready": catalog.get("catalog_ready"),
            "allowlist_loaded": catalog.get("allowlist_loaded"),
            "allowlist_warning": catalog.get("allowlist_warning"),
            "default_model": catalog.get("default_model"),
            "configured_models_count": len(configured),
            "subagent_recommended_models": catalog.get("subagent_recommended_models") or [],
            "non_whitelisted_models": non_whitelisted,
            "drift_warnings": catalog.get("drift_warnings") or [],
        }
        if "error" in catalog:
            rpc_view["error"] = catalog["error"]
        return rpc_view

    async def _refresh_models_locked(self, sigs: tuple[Any, ...]) -> dict[str, Any]:
        dump_entries, dump_ok, dump_error = await self._run_dump_config()

        if not dump_ok and os.environ.get("DSH_ALLOW_HEADLESS_PATCH_FALLBACK") == "1":
            if os.path.exists(self.headless_patch_path):
                try:
                    raw_patch = Path(self.headless_patch_path).read_text(encoding="utf-8")
                    loaded = safe_load_dsh_yaml(raw_patch)
                    if isinstance(loaded, list):
                        dump_entries = [x for x in loaded if isinstance(x, dict)]
                        dump_ok = True
                except Exception as exc:
                    dump_error = f"{dump_error}; fallback error: {exc}"

        providers_map: dict[str, Any] = {}
        default_model_cfg: dict[str, Any] = {}
        parse_errors: list[str] = []
        pending_pi_ai_entry: Optional[dict[str, Any]] = None

        if dump_ok:
            for entry in dump_entries:
                eid = entry.get("id")
                cfg = entry.get("config")
                if cfg is not None and not isinstance(cfg, dict):
                    continue
                if not isinstance(cfg, dict):
                    continue
                if eid == "llm-pi-ai":
                    pending_pi_ai_entry = copy.deepcopy(entry)
                    provs = cfg.get("providers")
                    if provs is not None and not isinstance(provs, dict):
                        parse_errors.append("headless llm-pi-ai.providers is not a mapping")
                    elif isinstance(provs, dict):
                        providers_map.update(provs)
                elif eid == "agent-default-model":
                    default_model_cfg.update(cfg)

        # Parse desktop/cordis.patch.yml for allowlist (Fail-Closed!)
        allowed_subagent_set: set[tuple[str, str]] = set()
        allowlist_loaded = False
        allowlist_warning: Optional[str] = None
        desktop_models: dict[tuple[str, str], str] = {}
        settings_models: dict[tuple[str, str], str] = {}

        if not os.path.exists(self.desktop_patch_path):
            allowlist_warning = (
                f"Subagent allowlist file missing ({self.desktop_patch_path}); "
                "all models marked allowed_for_subagent=false (fail-closed)."
            )
        else:
            try:
                d_entries = safe_load_dsh_yaml(Path(self.desktop_patch_path).read_text(encoding="utf-8"))
                if not isinstance(d_entries, list):
                    allowlist_warning = "desktop/cordis.patch.yml top-level YAML is not a list; allowlist fail-closed."
                else:
                    found_settings = False
                    bad_shape = False
                    for entry in d_entries:
                        if not isinstance(entry, dict):
                            continue
                        eid = entry.get("id")
                        cfg = entry.get("config")
                        if eid == "subagent-model-selection-settings":
                            found_settings = True
                            if not isinstance(cfg, dict) or not isinstance(cfg.get("allowedModels"), list):
                                bad_shape = True
                                break
                            for item in cfg["allowedModels"]:
                                if (
                                    not isinstance(item, dict)
                                    or not isinstance(item.get("provider"), str)
                                    or not item["provider"].strip()
                                    or not isinstance(item.get("model"), str)
                                    or not item["model"].strip()
                                ):
                                    bad_shape = True
                                    break
                                allowed_subagent_set.add((item["provider"].strip(), item["model"].strip()))
                        elif eid == "llm-pi-ai" and isinstance(cfg, dict) and isinstance(cfg.get("providers"), dict):
                            for pid, pcfg in cfg["providers"].items():
                                if isinstance(pcfg, dict):
                                    for m in pcfg.get("models") or []:
                                        if isinstance(m, dict) and m.get("id"):
                                            desktop_models[(str(pid), str(m["id"]))] = str(m.get("name") or m["id"])
                    if not found_settings:
                        allowlist_warning = (
                            "subagent-model-selection-settings missing in desktop/cordis.patch.yml; "
                            "allowlist fail-closed."
                        )
                    elif bad_shape or not allowed_subagent_set:
                        allowed_subagent_set.clear()
                        allowlist_warning = (
                            "subagent-model-selection-settings.allowedModels empty or malformed; "
                            "allowlist fail-closed."
                        )
                    else:
                        allowlist_loaded = True
            except Exception as exc:
                allowed_subagent_set.clear()
                allowlist_warning = f"Failed parsing desktop/cordis.patch.yml ({exc}); allowlist fail-closed."
                log_err(allowlist_warning)

        if os.path.exists(self.legacy_settings_path):
            try:
                s_data = safe_load_dsh_yaml(Path(self.legacy_settings_path).read_text(encoding="utf-8"))
                if isinstance(s_data, dict):
                    llm_cfg = (s_data.get("llm-pi-ai") or {}).get("providers") or s_data.get("providers") or {}
                    if isinstance(llm_cfg, dict):
                        for pid, pcfg in llm_cfg.items():
                            if isinstance(pcfg, dict):
                                for m in pcfg.get("models") or []:
                                    if isinstance(m, dict) and m.get("id"):
                                        settings_models[(str(pid), str(m["id"]))] = str(m.get("name") or m["id"])
            except Exception as exc:
                log_err(f"Failed parsing settings.yaml: {exc}")

        configured_models: list[dict[str, Any]] = []
        headless_keys: set[tuple[str, str]] = set()
        seen_model_keys: set[tuple[str, str]] = set()

        if dump_ok and not parse_errors:
            for pid, pcfg in providers_map.items():
                if not isinstance(pid, str) or not pid.strip() or not isinstance(pcfg, dict):
                    parse_errors.append(f"Invalid provider config for {pid!r}")
                    break
                pid_s = pid.strip()
                p_display = pcfg.get("displayName") or pid_s
                raw_models = pcfg.get("models")
                if raw_models is None:
                    raw_models = []
                if not isinstance(raw_models, list):
                    parse_errors.append(f"Provider '{pid_s}' models field must be a list")
                    break
                for m in raw_models:
                    if not isinstance(m, dict) or not isinstance(m.get("id"), str) or not m["id"].strip():
                        parse_errors.append(f"Malformed model entry under provider '{pid_s}'")
                        break
                    mid = m["id"].strip()
                    key = (pid_s, mid)
                    if key in seen_model_keys:
                        parse_errors.append(f"Duplicate (provider, model) entry: {pid_s}/{mid}")
                        break
                    seen_model_keys.add(key)
                    headless_keys.add(key)

                    raw_efforts = m.get("reasoningEfforts")
                    valid_efforts: list[str] = []
                    if isinstance(raw_efforts, dict):
                        for k, v in raw_efforts.items():
                            ks = str(k).strip()
                            if ks.lower() == "off" or v is None or str(v).strip().lower() in ("none", "off", "false", ""):
                                continue
                            valid_efforts.append(ks)

                    ordered_efforts = [e for e in EFFORT_PRIORITY if e in valid_efforts]
                    for e in valid_efforts:
                        if e not in ordered_efforts:
                            ordered_efforts.append(e)

                    max_effort = ordered_efforts[0] if ordered_efforts else None
                    is_allowed = (key in allowed_subagent_set) if allowlist_loaded else False

                    configured_models.append({
                        "provider": pid_s,
                        "provider_display_name": p_display,
                        "model": mid,
                        "name": m.get("name") or mid,
                        "context_window": m.get("contextWindow"),
                        "max_tokens": m.get("maxTokens"),
                        "input_modalities": m.get("input") or ["text"],
                        "supported_reasoning_efforts": ordered_efforts,
                        "max_reasoning_effort": max_effort,
                        "allowed_for_subagent": is_allowed,
                    })
                if parse_errors:
                    break

        if parse_errors:
            configured_models = []

        catalog_ready = bool(dump_ok and not parse_errors and configured_models)

        drift_warnings: list[str] = []
        if allowlist_warning:
            drift_warnings.append(allowlist_warning)
        for (pid, mid), mname in desktop_models.items():
            if (pid, mid) not in headless_keys:
                drift_warnings.append(
                    f"Model '{pid}/{mid}' ({mname}) exists in desktop/cordis.patch.yml but is missing in headless profile."
                )
        for (pid, mid), mname in settings_models.items():
            if (pid, mid) not in headless_keys and (pid, mid) not in desktop_models:
                drift_warnings.append(
                    f"Model '{pid}/{mid}' ({mname}) exists in legacy settings.yaml but is missing in headless profile."
                )

        result: dict[str, Any] = {
            "status": "ok" if catalog_ready else "error",
            "server_version": SERVER_VERSION,
            "server_instance_id": self.instance_id,
            "max_batch_items": MAX_BATCH_ITEMS,
            "max_concurrent": self.max_concurrent,
            "catalog_ready": catalog_ready,
            "allowlist_loaded": allowlist_loaded,
            "allowlist_warning": allowlist_warning,
            "default_model": default_model_cfg or None,
            "configured_models": configured_models,
            "subagent_recommended_models": [
                m for m in configured_models if m.get("allowed_for_subagent")
            ],
            "drift_warnings": drift_warnings,
        }
        err_parts = [p for p in [dump_error, *parse_errors] if p]
        if err_parts and not catalog_ready:
            result["error"] = "; ".join(err_parts)

        if catalog_ready:
            if pending_pi_ai_entry is not None:
                self._pi_ai_entry = pending_pi_ai_entry
            self._model_cache = result
            self._model_cache_ts = time.monotonic()
            self._model_cache_sigs = sigs
        else:
            # Never poison positive cache on transient dump-config failure/timeout
            self._model_cache = None
            self._model_cache_ts = 0.0
            self._model_cache_sigs = ()
        return result

    # -----------------------------------------------------------------------
    # Session Inspection & History Recovery (Fail-Closed, No glob)
    # -----------------------------------------------------------------------

    def _find_session_zstd(self, session_id: str) -> tuple[Optional[Path], Optional[str], Optional[str]]:
        """
        Locate `<sessions_root>/<subdir>/<session_id>/session.v4.jsonl.zstd`
        without glob wildcards. Returns `(path, err_status, err_detail)`.
        """
        if not _is_valid_session_id(session_id):
            return None, "invalid_argument", f"Invalid session_id format: {session_id!r}"

        if not self.sessions_root.is_dir():
            return None, "not_found", f"Sessions root directory not found: {self.sessions_root}"

        matches: list[Path] = []
        try:
            for subdir in self.sessions_root.iterdir():
                if subdir.is_symlink() or not subdir.is_dir():
                    continue
                candidate = subdir / session_id / "session.v4.jsonl.zstd"
                if candidate.exists() and not candidate.is_symlink() and candidate.is_file():
                    matches.append(candidate)
        except OSError as exc:
            return None, "not_adoptable", f"Failed scanning sessions directory: {exc}"

        if not matches:
            return None, "not_found", f"Session archive not found for {session_id}"
        if len(matches) > 1:
            return None, "not_adoptable", f"Ambiguous multiple session archives found for {session_id}"
        return matches[0], None, None

    @staticmethod
    def _count_turns_in_events(events: list[dict[str, Any]]) -> int:
        turns = 0
        in_turn = False
        for ev in events:
            if not isinstance(ev, dict):
                continue
            etype = ev.get("type")
            if etype == "turn/start":
                turns += 1
                in_turn = True
            elif etype == "user/message" and not in_turn:
                turns += 1
                in_turn = True
        return turns

    @staticmethod
    def _archive_has_any_tool_activity(events: list[dict[str, Any]]) -> bool:
        for ev in events:
            if not isinstance(ev, dict):
                continue
            etype = str(ev.get("type") or "").lower()
            if "tool" in etype:
                return True
            if etype == "assistant/message":
                data = ev.get("data") if isinstance(ev.get("data"), dict) else {}
                msg = data.get("message") if isinstance(data.get("message"), dict) else data
                content_list = msg.get("content")
                if isinstance(content_list, list):
                    for blk in content_list:
                        if isinstance(blk, dict) and "tool" in str(blk.get("type") or "").lower():
                            return True
        return False

    def _decompress_session_events(
        self,
        zstd_path: Path,
    ) -> tuple[list[dict[str, Any]], Optional[str], Optional[int]]:
        """
        Decompress session.v4.jsonl.zstd via zstdcat with incremental bounded stdout
        streaming (never buffering unbounded output in communicate()), parallel bounded
        stderr draining, and guaranteed process-group cleanup on timeout/overflow/error.
        """
        proc: Optional[subprocess.Popen[bytes]] = None
        timed_out_flag = threading.Event()
        overflow_flag = False
        stderr_buf = bytearray()

        def _kill_proc_group(p: subprocess.Popen[bytes]) -> None:
            try:
                os.killpg(p.pid, signal.SIGKILL)
            except OSError:
                pass

        try:
            proc = subprocess.Popen(
                [self.zstdcat_bin, str(zstd_path)],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                start_new_session=True,
            )

            def _drain_stderr() -> None:
                assert proc is not None and proc.stderr is not None
                try:
                    while True:
                        ch = proc.stderr.read(4096)
                        if not ch:
                            break
                        if len(stderr_buf) < MAX_STDERR_TAIL_BYTES:
                            take = MAX_STDERR_TAIL_BYTES - len(stderr_buf)
                            stderr_buf.extend(ch[:take])
                except Exception:
                    pass

            stderr_thread = threading.Thread(target=_drain_stderr, daemon=True)
            stderr_thread.start()

            def _on_timeout() -> None:
                timed_out_flag.set()
                if proc is not None and proc.poll() is None:
                    _kill_proc_group(proc)

            watchdog = threading.Timer(15.0, _on_timeout)
            watchdog.daemon = True
            watchdog.start()

            stdout_buf = bytearray()
            try:
                assert proc.stdout is not None
                while True:
                    chunk = proc.stdout.read(65536)
                    if not chunk:
                        break
                    if len(stdout_buf) + len(chunk) > MAX_ZSTDCAT_BYTES:
                        overflow_flag = True
                        _kill_proc_group(proc)
                        break
                    stdout_buf.extend(chunk)
            finally:
                watchdog.cancel()

            try:
                rc = proc.wait(timeout=1.5)
            except subprocess.TimeoutExpired:
                _kill_proc_group(proc)
                try:
                    rc = proc.wait(timeout=1.0)
                except Exception:
                    rc = None
            stderr_thread.join(timeout=1.0)

            if timed_out_flag.is_set():
                return [], "zstdcat timed out", None
            if overflow_flag:
                return [], f"Decompressed session exceeded {MAX_ZSTDCAT_BYTES} bytes", rc

            raw_out = bytes(stdout_buf).decode("utf-8", errors="replace")
            stderr_msg = bytes(stderr_buf).decode("utf-8", errors="replace").strip() or None
        except Exception as exc:
            if proc is not None and proc.poll() is None:
                _kill_proc_group(proc)
                try:
                    proc.wait(timeout=1.0)
                except Exception:
                    pass
            return [], str(exc), None
        finally:
            if proc is not None:
                for pipe in (proc.stdout, proc.stderr):
                    if pipe is not None:
                        try:
                            pipe.close()
                        except Exception:
                            pass

        events: list[dict[str, Any]] = []
        for line in raw_out.splitlines():
            line_s = line.strip()
            if not line_s:
                continue
            try:
                obj = json.loads(line_s)
                if isinstance(obj, dict):
                    events.append(obj)
            except Exception:
                continue
        return events, stderr_msg, rc

    async def _decompress_session_events_async(
        self,
        zstd_path: Path,
    ) -> tuple[list[dict[str, Any]], Optional[str], Optional[int]]:
        async with self._zstd_semaphore:
            return await asyncio.to_thread(self._decompress_session_events, zstd_path)

    async def _inspect_session_for_resume_async(self, session_id: str) -> dict[str, Any]:
        async with self._zstd_semaphore:
            return await asyncio.to_thread(self.inspect_session_for_resume, session_id)

    def inspect_session_for_resume(self, session_id: str) -> dict[str, Any]:
        """
        Fail-closed resume precheck. Any missing archive, failed zstdcat, empty
        event stream, header mismatch, non-headless preset, or inaccessible cwd
        yields `adoptable: False`.
        """
        zstd_path, err_status, err_detail = self._find_session_zstd(session_id)
        if zstd_path is None:
            return {
                "found": False,
                "adoptable": False,
                "status": err_status or "not_found",
                "detail": err_detail or f"Session archive not found for {session_id}",
                "cwd": None,
                "events_path": None,
            }

        events, zstd_err, zstd_rc = self._decompress_session_events(zstd_path)
        if zstd_rc != 0:
            return {
                "found": True,
                "adoptable": False,
                "status": "not_adoptable",
                "detail": f"Failed decompressing session archive for {session_id}: {zstd_err or f'exit {zstd_rc}'}",
                "cwd": None,
                "events_path": str(zstd_path),
            }

        if not events:
            return {
                "found": True,
                "adoptable": False,
                "status": "not_adoptable",
                "detail": f"Session archive for {session_id} contains no valid JSON events",
                "cwd": None,
                "events_path": str(zstd_path),
            }

        header = events[0] if isinstance(events[0], dict) and events[0].get("type") == "session" else None
        if header is None:
            return {
                "found": True,
                "adoptable": False,
                "status": "not_adoptable",
                "detail": f'Session archive for "{session_id}" is missing a valid session header',
                "cwd": None,
                "events_path": str(zstd_path),
            }

        header_id = header.get("id")
        if header_id != session_id:
            return {
                "found": True,
                "adoptable": False,
                "status": "not_adoptable",
                "detail": f'Session archive header id ({header_id!r}) does not match "{session_id}"',
                "cwd": None,
                "events_path": str(zstd_path),
            }

        origin = header.get("origin")
        if origin == "subagent":
            return {
                "found": True,
                "adoptable": False,
                "status": "not_adoptable",
                "detail": f'session "{session_id}" is a subagent session; only top-level sessions can be resumed',
                "events_path": str(zstd_path),
            }

        preset = header.get("agentPreset")
        for ev in events:
            if isinstance(ev, dict) and ev.get("type") == "agent-preset/selected":
                data_obj = ev.get("data")
                ev_preset = data_obj.get("preset") if isinstance(data_obj, dict) else None
                if isinstance(ev_preset, str) and ev_preset:
                    preset = ev_preset

        # Headless sessions created via `dsh --profile headless` leave agentPreset unset (None),
        # so only reject sessions explicitly tagged with a non-headless preset (e.g. ptc/standard).
        if preset and preset != "headless-oneshot":
            return {
                "found": True,
                "adoptable": False,
                "status": "not_adoptable",
                "detail": f'session "{session_id}" runs under agent preset "{preset}", expected "headless-oneshot"',
                "events_path": str(zstd_path),
            }

        recorded_cwd = header.get("cwd")
        if not isinstance(recorded_cwd, str) or not recorded_cwd.strip():
            return {
                "found": True,
                "adoptable": False,
                "status": "not_adoptable",
                "detail": f'session "{session_id}" recorded no working directory',
                "events_path": str(zstd_path),
            }

        if not os.path.isdir(recorded_cwd) or not os.access(recorded_cwd, os.R_OK | os.X_OK):
            return {
                "found": True,
                "adoptable": False,
                "status": "not_adoptable",
                "detail": f'session "{session_id}" recorded cwd no longer exists or is inaccessible: {recorded_cwd}',
                "cwd": recorded_cwd,
                "events_path": str(zstd_path),
            }

        return {
            "found": True,
            "adoptable": True,
            "cwd": recorded_cwd,
            "events_path": str(zstd_path),
            "turns_count": self._count_turns_in_events(events),
        }

    async def get_session_detail(self, session_id: str, include_thinking: bool = False) -> dict[str, Any]:
        zstd_path, err_status, err_detail = self._find_session_zstd(session_id)
        if zstd_path is None:
            return {
                "status": err_status or "not_found",
                "session_id": session_id,
                "error": err_detail or f"Session archive not found for {session_id}",
            }

        events, zstd_err, zstd_rc = await self._decompress_session_events_async(zstd_path)
        if not events:
            return {
                "status": "error",
                "session_id": session_id,
                "events_path": str(zstd_path),
                "error": f"No valid JSON events decoded ({zstd_err or f'exit {zstd_rc}'})",
            }

        header = events[0] if isinstance(events[0], dict) and events[0].get("type") == "session" else {}
        turns: list[dict[str, Any]] = []
        current_turn: Optional[dict[str, Any]] = None

        for ev in events:
            if not isinstance(ev, dict):
                continue
            etype = ev.get("type")
            data = ev.get("data") if isinstance(ev.get("data"), dict) else {}

            if etype == "turn/start":
                turn_num = data.get("turn", len(turns) + 1)
                current_turn = {
                    "turn": turn_num,
                    "user_messages": [],
                    "assistant_messages": [],
                    "thinking_blocks": [],
                    "steps": 0,
                    "end_reason": None,
                }
                turns.append(current_turn)

            elif etype == "user/message":
                if current_turn is None:
                    current_turn = {
                        "turn": len(turns) + 1,
                        "user_messages": [],
                        "assistant_messages": [],
                        "thinking_blocks": [],
                        "steps": 0,
                        "end_reason": None,
                    }
                    turns.append(current_turn)
                msg = data.get("message") if isinstance(data.get("message"), dict) else data
                source = msg.get("source") if isinstance(msg.get("source"), dict) else (
                    data.get("source") if isinstance(data.get("source"), dict) else {}
                )
                if source.get("kind") == "user":
                    content_items = msg.get("content")
                    if isinstance(content_items, list):
                        texts = [
                            blk["text"]
                            for blk in content_items
                            if isinstance(blk, dict) and blk.get("type") == "text" and isinstance(blk.get("text"), str) and blk["text"]
                        ]
                        if texts:
                            current_turn["user_messages"].append("".join(texts))

            elif etype == "assistant/message":
                if current_turn is None:
                    continue
                msg = data.get("message") if isinstance(data.get("message"), dict) else data
                content_list = msg.get("content")
                if not isinstance(content_list, list):
                    continue
                text_parts: list[str] = []
                for blk in content_list:
                    if not isinstance(blk, dict):
                        continue
                    btype = blk.get("type")
                    btext = blk.get("text")
                    if btype == "text" and isinstance(btext, str) and btext:
                        text_parts.append(btext)
                    elif btype in ("reasoning", "thinking") and isinstance(btext, str) and btext:
                        current_turn["thinking_blocks"].append(btext)
                if text_parts:
                    current_turn["assistant_messages"].append("".join(text_parts))

            elif etype == "step/end":
                if current_turn is not None:
                    current_turn["steps"] += 1

            elif etype == "turn/end":
                if current_turn is not None:
                    reason_obj = data.get("reason")
                    current_turn["end_reason"] = (
                        reason_obj.get("kind") if isinstance(reason_obj, dict) else None
                    )

        formatted_turns: list[dict[str, Any]] = []
        is_active_here = session_id in self.session_owners
        for t in turns:
            end_reason = t["end_reason"]
            if end_reason is None:
                end_reason = "running" if is_active_here else "incomplete_or_external"
            last_answer = t["assistant_messages"][-1] if t["assistant_messages"] else None
            turn_info: dict[str, Any] = {
                "turn": t["turn"],
                "user_prompt": "\n\n".join(t["user_messages"]) if t["user_messages"] else None,
                "final_answer": last_answer,
                "steps": t["steps"],
                "status": end_reason,
                "thinking_blocks_count": len(t["thinking_blocks"]),
            }
            if include_thinking:
                turn_info["thinking"] = "\n\n".join(t["thinking_blocks"])
            formatted_turns.append(turn_info)

        out: dict[str, Any] = {
            "status": "ok",
            "session_id": header.get("id") or session_id,
            "cwd": header.get("cwd"),
            "origin": header.get("origin", "top-level"),
            "agent_preset": header.get("agentPreset"),
            "active_in_mcp": is_active_here,
            "events_path": str(zstd_path),
            "turns_count": len(formatted_turns),
            "turns": formatted_turns,
        }
        if zstd_rc != 0:
            out["zstdcat_warning"] = zstd_err or f"zstdcat exited with code {zstd_rc} (partial events decoded)"
        return out

    # -----------------------------------------------------------------------
    # Prompt File Reader, CWD Selection & Fingerprint
    # -----------------------------------------------------------------------

    @staticmethod
    def _read_prompt_file_sync(path_str: str) -> tuple[Optional[str], Optional[str]]:
        """
        Safely read a regular UTF-8 prompt file (any local absolute path, no
        directory whitelist) with O_NONBLOCK, fstat S_ISREG, and bounded incremental read.
        """
        if "\x00" in path_str:
            return None, "prompt_file path contains null byte"
        if not os.path.isabs(path_str):
            return None, f"prompt_file must be an absolute path: {path_str!r}"

        open_flags = os.O_RDONLY | getattr(os, "O_NONBLOCK", 0)
        try:
            fd = os.open(path_str, open_flags)
        except OSError as exc:
            return None, f"Failed opening prompt_file '{path_str}': {exc}"

        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                return None, f"prompt_file must refer to a regular file (rejected non-regular file): {path_str}"
            if st.st_size == 0:
                return None, f"prompt_file is empty (0 bytes): {path_str}"
            if st.st_size > MAX_PROMPT_FILE_BYTES:
                return None, (
                    f"prompt_file exceeds maximum allowed size of {MAX_PROMPT_FILE_BYTES} bytes "
                    f"({st.st_size} bytes): {path_str}"
                )

            buf = bytearray()
            while True:
                chunk = os.read(fd, 65536)
                if not chunk:
                    break
                buf.extend(chunk)
                if len(buf) > MAX_PROMPT_FILE_BYTES:
                    return None, (
                        f"prompt_file exceeded maximum allowed size of {MAX_PROMPT_FILE_BYTES} bytes "
                        f"while reading: {path_str}"
                    )
        except OSError as exc:
            return None, f"Failed reading prompt_file '{path_str}': {exc}"
        finally:
            try:
                os.close(fd)
            except OSError:
                pass

        if not buf:
            return None, f"prompt_file is empty: {path_str}"

        try:
            text = bytes(buf).decode("utf-8", errors="strict")
        except UnicodeDecodeError as exc:
            return None, f"prompt_file is not valid UTF-8 ({exc}): {path_str}"

        if not text.strip():
            return None, f"prompt_file contains only whitespace: {path_str}"
        return text, None

    def _select_default_cwd_readonly(self) -> tuple[Optional[str], Optional[str]]:
        """Read-only selection of an existing accessible default cwd (zero os.makedirs)."""
        for candidate in (self.default_workspace_cwd, self.fallback_workspace_cwd, "/tmp"):
            if candidate and os.path.isdir(candidate) and os.access(candidate, os.R_OK | os.X_OK):
                return candidate, None
        return None, "No accessible default working directory found"

    @staticmethod
    def _compute_fingerprint(
        *,
        provider: str,
        model: str,
        resolved_reasoning_effort: Optional[str],
        permission_mode: str,
        resolved_cwd: str,
        prompt: str,
        session_id: Optional[str],
        timeout_sec: float,
        include_thinking: bool,
        allow_nested_subagents: bool,
        allow_non_whitelisted: bool,
        stream_idle_timeout_sec: float = DEFAULT_STREAM_IDLE_TIMEOUT_SEC,
    ) -> str:
        canonical = {
            "provider": provider,
            "model": model,
            "reasoning_effort": resolved_reasoning_effort or "",
            "permission_mode": permission_mode,
            "cwd": resolved_cwd,
            "prompt": prompt,
            "session_id": session_id or "",
            "timeout_sec": float(timeout_sec),
            "include_thinking": bool(include_thinking),
            "allow_nested_subagents": bool(allow_nested_subagents),
            "allow_non_whitelisted": bool(allow_non_whitelisted),
            "stream_idle_timeout_sec": float(stream_idle_timeout_sec),
        }
        raw = json.dumps(canonical, sort_keys=True, ensure_ascii=False)
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

    def _lookup_idempotent_target(
        self,
        idem_key: str,
    ) -> tuple[Optional[JobRecord], Optional[EvictedIdempotencyEntry]]:
        jid = self.idempotency_index.get(idem_key)
        if not jid:
            return None, None
        live = self.jobs.get(jid)
        if live is not None:
            return live, None
        led = self.idempotency_ledger.get(jid)
        if led is not None:
            return None, led
        self.idempotency_index.pop(idem_key, None)
        return None, None

    def _evict_old_jobs_if_needed(self, protected_job_ids: Optional[set[str]] = None) -> None:
        if len(self.jobs) <= MAX_RETAINED_JOBS:
            return
        protected = protected_job_ids or set()
        finished = [
            j
            for j in self.jobs.values()
            if j.status not in ("queued", "running") and j._finalized and j.job_id not in protected
        ]
        finished.sort(key=lambda x: x.finished_at or x.created_at)
        to_remove = len(self.jobs) - MAX_RETAINED_JOBS
        for j in finished[: max(0, to_remove)]:
            self.jobs.pop(j.job_id, None)
            if j.idempotency_key and j.param_fingerprint and self.idempotency_index.get(j.idempotency_key) == j.job_id:
                self.idempotency_ledger[j.job_id] = EvictedIdempotencyEntry(
                    job_id=j.job_id,
                    name=j.name,
                    provider=j.provider,
                    model=j.model,
                    resolved_reasoning_effort=j.resolved_reasoning_effort,
                    permission_mode=j.permission_mode,
                    cwd=j.cwd,
                    session_id=j.session_id,
                    idempotency_key=j.idempotency_key,
                    param_fingerprint=j.param_fingerprint,
                    terminal_status=j.status,
                    events_path=j.events_path,
                )
                self.idempotency_ledger.move_to_end(j.job_id)
                while len(self.idempotency_ledger) > MAX_IDEMPOTENCY_LEDGER:
                    oldest_jid, oldest_entry = self.idempotency_ledger.popitem(last=False)
                    if self.idempotency_index.get(oldest_entry.idempotency_key) == oldest_jid:
                        self.idempotency_index.pop(oldest_entry.idempotency_key, None)
            elif j.idempotency_key and self.idempotency_index.get(j.idempotency_key) == j.job_id:
                self.idempotency_index.pop(j.idempotency_key, None)

    def _build_batch_response(
        self,
        results: list[dict[str, Any]],
        *,
        batch_status: str,
        validation_passed: bool,
        execution_started: bool,
        extra: Optional[dict[str, Any]] = None,
    ) -> dict[str, Any]:
        counts: dict[str, int] = {}
        running_job_ids: list[str] = []
        for r in results:
            st = r.get("status", "unknown")
            counts[st] = counts.get(st, 0) + 1
            if st in ("queued", "running") and r.get("job_id"):
                running_job_ids.append(r["job_id"])

        all_terminal = len(running_job_ids) == 0
        all_succeeded = (
            batch_status == "accepted"
            and len(results) > 0
            and all(r.get("status") == "completed" for r in results)
        )
        batch_accepted = batch_status == "accepted"

        payload: dict[str, Any] = {
            "server_version": SERVER_VERSION,
            "server_instance_id": self.instance_id,
            "batch_status": batch_status,
            "batch_accepted": batch_accepted,
            "validation_passed": validation_passed,
            "execution_started": execution_started,
            "summary": {
                "server_version": SERVER_VERSION,
                "server_instance_id": self.instance_id,
                "batch_status": batch_status,
                "batch_accepted": batch_accepted,
                "validation_passed": validation_passed,
                "execution_started": execution_started,
                "total": len(results),
                "status_counts": counts,
                "running_job_ids": running_job_ids,
                "all_terminal": all_terminal,
                "all_completed": all_terminal,
                "all_succeeded": all_succeeded,
            },
            "results": results,
        }
        if extra:
            payload.update(extra)
        return payload

    def _outer_reject(self, status: str, error: str, raw_args: Any) -> dict[str, Any]:
        return self._build_batch_response(
            [],
            batch_status="rejected",
            validation_passed=False,
            execution_started=False,
            extra={
                "status": status,
                "error": error,
                "received_args_shape": _summarize_args_shape(raw_args),
                "hint": NEUTRAL_STOP_LOSS_HINT,
            },
        )

    # -----------------------------------------------------------------------
    # Two-Stage Validation & Atomic Admission (dispatch & validate)
    # -----------------------------------------------------------------------

    @staticmethod
    def _make_item_error(
        *,
        name: str,
        provider: str,
        model: str,
        permission_mode: str,
        cwd: str,
        session_id: Optional[str],
        status: str,
        error: str,
        idempotency_key: Optional[str] = None,
        events_path: Optional[str] = None,
        resolved_effort: Optional[str] = None,
    ) -> dict[str, Any]:
        return {
            "job_id": None,
            "name": name,
            "status": status,
            "provider": provider,
            "model": model,
            "reasoning_effort": resolved_effort,
            "permission_mode": permission_mode,
            "cwd": cwd,
            "session_id": session_id,
            "idempotency_key": idempotency_key,
            "events_path": events_path,
            "error": error,
            "detail": error,
            "error_code": status.upper(),
            "retryable": status == "session_busy",
        }

    async def _prepare_batch_stage1(
        self,
        tasks: list[Any],
        raw_args: dict[str, Any],
    ) -> tuple[bool, list[Optional[_PreparedTaskPlan]], list[Optional[dict[str, Any]]]]:
        """
        Stage 1 (lock-free, zero side effects): validate ALL items in `tasks`,
        resolve model allowlists, session adoptability, prompt_file, idempotency,
        and return `(has_errors, plans, errors)`.
        """
        catalog = await self.list_models()
        catalog_ready = bool(catalog.get("catalog_ready"))
        model_lookup: dict[tuple[str, str], dict[str, Any]] = {
            (m["provider"], m["model"]): m for m in catalog.get("configured_models", [])
        }
        recommended_labels = [
            f"{m['provider']}/{m['model']}" for m in catalog.get("subagent_recommended_models", [])
        ]

        plans: list[Optional[_PreparedTaskPlan]] = [None] * len(tasks)
        errors: list[Optional[dict[str, Any]]] = [None] * len(tasks)
        batch_idem_keys: dict[str, tuple[str, int]] = {}
        batch_new_sessions: set[str] = set()
        has_errors = False

        for idx, tspec in enumerate(tasks):
            if not isinstance(tspec, dict):
                has_errors = True
                errors[idx] = self._make_item_error(
                    name=f"agent-{idx + 1}",
                    provider="",
                    model="",
                    permission_mode="workspace-write",
                    cwd="",
                    session_id=None,
                    status="invalid_argument",
                    error=f"Task at index {idx} must be an object, got {type(tspec).__name__}",
                )
                continue

            raw_name = tspec.get("name")
            name = raw_name.strip() if isinstance(raw_name, str) and raw_name.strip() else f"agent-{idx + 1}"
            raw_provider = tspec.get("provider")
            provider = raw_provider.strip() if isinstance(raw_provider, str) else ""
            raw_model = tspec.get("model")
            model = raw_model.strip() if isinstance(raw_model, str) else ""
            raw_pm = tspec.get("permission_mode")
            pm_preview = raw_pm.strip() if isinstance(raw_pm, str) and raw_pm.strip() else "workspace-write"
            raw_cwd = tspec.get("cwd")
            cwd_preview = raw_cwd.strip() if isinstance(raw_cwd, str) else ""
            raw_sid = tspec.get("session_id")
            sid_preview = raw_sid.strip() if isinstance(raw_sid, str) and raw_sid.strip() else None
            raw_idem = tspec.get("idempotency_key")
            idem_preview = raw_idem.strip() if isinstance(raw_idem, str) and raw_idem.strip() else None

            def _fail(st: str, msg: str, ev_path: Optional[str] = None, effort: Optional[str] = None) -> None:
                nonlocal has_errors
                has_errors = True
                errors[idx] = self._make_item_error(
                    name=name,
                    provider=provider,
                    model=model,
                    permission_mode=pm_preview,
                    cwd=cwd_preview,
                    session_id=sid_preview,
                    idempotency_key=idem_preview,
                    events_path=ev_path,
                    resolved_effort=effort,
                    status=st,
                    error=msg,
                )

            # 1. Unknown keys & outer scalar/type validations
            unk_err = _reject_unknown_keys(tspec, ALLOWED_TASK_KEYS, f"tasks[{idx}]")
            if unk_err:
                _fail("invalid_argument", unk_err)
                continue

            if not isinstance(raw_name, str) or not raw_name.strip():
                _fail("invalid_argument", "Task 'name' must be a non-empty string")
                continue
            if not provider or not model:
                _fail("invalid_argument", "Task 'provider' and 'model' must be non-empty strings")
                continue

            has_prompt = "prompt" in tspec
            has_file = "prompt_file" in tspec
            if not (has_prompt ^ has_file):
                _fail(
                    "invalid_argument",
                    "Provide EXACTLY ONE of 'prompt' or 'prompt_file' (never both, never neither)",
                )
                continue

            inline_prompt: Optional[str] = None
            prompt_file_path: Optional[str] = None
            if has_prompt:
                pval = tspec["prompt"]
                if not isinstance(pval, str) or not pval.strip():
                    _fail("invalid_argument", "Field 'prompt' must be a non-empty, non-whitespace string")
                    continue
                inline_prompt = pval
            else:
                fval = tspec["prompt_file"]
                if not isinstance(fval, str) or not fval.strip():
                    _fail("invalid_argument", "Field 'prompt_file' must be a non-empty absolute path string")
                    continue
                prompt_file_path = fval.strip()
                if "\x00" in fval or not os.path.isabs(prompt_file_path):
                    _fail("invalid_argument", f"prompt_file must be a valid local absolute path: {prompt_file_path!r}")
                    continue

            if "permission_mode" in tspec:
                if not isinstance(raw_pm, str) or raw_pm.strip() not in ALLOWED_PERMISSION_MODES:
                    _fail(
                        "invalid_argument",
                        f"Invalid permission_mode {raw_pm!r}. Must be one of {sorted(ALLOWED_PERMISSION_MODES)}",
                    )
                    continue
                permission_mode = raw_pm.strip()
            else:
                permission_mode = "workspace-write"

            allow_non_wl, b_err = _parse_strict_bool(tspec, "allow_non_whitelisted", False)
            if b_err:
                _fail("invalid_argument", b_err)
                continue
            include_thinking, b_err = _parse_strict_bool(tspec, "include_thinking", False)
            if b_err:
                _fail("invalid_argument", b_err)
                continue
            allow_nested, b_err = _parse_strict_bool(tspec, "allow_nested_subagents", False)
            if b_err:
                _fail("invalid_argument", b_err)
                continue

            timeout_sec, f_err = _parse_positive_float(tspec, "timeout_sec", DEFAULT_TIMEOUT_SEC, 1.0, 86400.0)
            if f_err:
                _fail("invalid_argument", f_err)
                continue
            stream_idle_sec, f_err = _parse_positive_float(
                tspec, "stream_idle_timeout_sec", DEFAULT_STREAM_IDLE_TIMEOUT_SEC,
                MIN_STREAM_IDLE_TIMEOUT_SEC, MAX_STREAM_IDLE_TIMEOUT_SEC,
            )
            if f_err:
                _fail("invalid_argument", f_err)
                continue

            req_effort: Optional[str] = None
            if "reasoning_effort" in tspec:
                ev = tspec["reasoning_effort"]
                if not isinstance(ev, str) or not ev.strip():
                    _fail("invalid_argument", "Field 'reasoning_effort' must be a non-empty string when provided")
                    continue
                req_effort = ev.strip()

            session_id: Optional[str] = None
            if "session_id" in tspec:
                sv = tspec["session_id"]
                if not _is_valid_session_id(sv):
                    _fail("invalid_argument", f"Invalid session_id format: {sv!r}")
                    continue
                session_id = sv

            idem_key: Optional[str] = None
            if "idempotency_key" in tspec:
                iv = tspec["idempotency_key"]
                if not isinstance(iv, str) or not iv.strip():
                    _fail("invalid_argument", "Field 'idempotency_key' must be a non-empty string when provided")
                    continue
                idem_key = iv.strip()

            caller_cwd: Optional[str] = None
            if "cwd" in tspec:
                cv = tspec["cwd"]
                if not isinstance(cv, str) or not cv.strip() or not os.path.isabs(cv.strip()):
                    _fail("invalid_argument", f"Field 'cwd' must be a non-empty absolute path string: {cv!r}")
                    continue
                caller_cwd = cv.strip()

            # 2. Model catalog, allowlist & reasoning_effort validation
            if not catalog_ready:
                _fail(
                    "rejected",
                    f"Model catalog unavailable (catalog_ready=false): {catalog.get('error') or 'dump-config failed'}",
                )
                continue

            m_info = model_lookup.get((provider, model))
            if m_info is None:
                _fail(
                    "invalid_argument",
                    f"Unknown model '{provider}/{model}' not found in configured headless models",
                )
                continue

            if not m_info.get("allowed_for_subagent") and not allow_non_wl:
                if not catalog.get("allowlist_loaded"):
                    _fail(
                        "invalid_argument",
                        f"Subagent allowlist unavailable ({catalog.get('allowlist_warning')}); "
                        f"'{provider}/{model}' blocked (pass allow_non_whitelisted=true only if user-authorized)",
                    )
                else:
                    _fail(
                        "invalid_argument",
                        f"Model '{provider}/{model}' is not in subagent_recommended_models "
                        f"({recommended_labels}); pass allow_non_whitelisted=true only when explicitly authorized",
                    )
                continue

            supported_efforts = m_info.get("supported_reasoning_efforts") or []
            max_effort = m_info.get("max_reasoning_effort")
            resolved_effort: Optional[str] = None
            if req_effort in (None, "auto_max"):
                resolved_effort = max_effort
            elif req_effort not in supported_efforts:
                _fail(
                    "invalid_argument",
                    f"Model '{provider}/{model}' does not support reasoning_effort='{req_effort}'. "
                    f"Supported efforts: {supported_efforts}",
                    effort=req_effort,
                )
                continue
            else:
                resolved_effort = req_effort

            # 3. Session resume adoptability & read-only cwd resolution
            events_path: Optional[str] = None
            baseline_turns_count = 0
            resolved_cwd: str
            if session_id:
                resume_check = await self._inspect_session_for_resume_async(session_id)
                events_path = resume_check.get("events_path")
                if not resume_check.get("adoptable", False):
                    _fail(
                        resume_check.get("status", "not_adoptable"),
                        resume_check.get("detail") or f'session "{session_id}" cannot be resumed',
                        ev_path=events_path,
                        effort=resolved_effort,
                    )
                    continue

                baseline_turns_count = int(resume_check.get("turns_count") or 0)
                recorded_cwd = resume_check["cwd"]
                if caller_cwd:
                    if caller_cwd != recorded_cwd and os.path.realpath(caller_cwd) != os.path.realpath(recorded_cwd):
                        _fail(
                            "cwd_mismatch",
                            f'session "{session_id}" was recorded in {recorded_cwd}, not {caller_cwd}',
                            ev_path=events_path,
                            effort=resolved_effort,
                        )
                        continue
                resolved_cwd = recorded_cwd
            else:
                if caller_cwd:
                    if not os.path.isdir(caller_cwd) or not os.access(caller_cwd, os.R_OK | os.X_OK):
                        _fail(
                            "invalid_argument",
                            f"Specified cwd does not exist or is not accessible: {caller_cwd}",
                            effort=resolved_effort,
                        )
                        continue
                    resolved_cwd = caller_cwd
                else:
                    default_cwd, cwd_err = self._select_default_cwd_readonly()
                    if default_cwd is None:
                        _fail("invalid_argument", cwd_err or "No accessible cwd", effort=resolved_effort)
                        continue
                    resolved_cwd = default_cwd

            # 3b. Read prompt_file once and freeze effective prompt text
            if inline_prompt is not None:
                effective_prompt = inline_prompt
            else:
                assert prompt_file_path is not None
                file_text, file_err = await asyncio.to_thread(self._read_prompt_file_sync, prompt_file_path)
                if file_text is None:
                    _fail(
                        "invalid_argument",
                        file_err or f"Failed reading prompt_file: {prompt_file_path}",
                        ev_path=events_path,
                        effort=resolved_effort,
                    )
                    continue
                effective_prompt = file_text

            fingerprint = self._compute_fingerprint(
                provider=provider,
                model=model,
                resolved_reasoning_effort=resolved_effort,
                permission_mode=permission_mode,
                resolved_cwd=resolved_cwd,
                prompt=effective_prompt,
                session_id=session_id,
                timeout_sec=timeout_sec,
                include_thinking=include_thinking,
                allow_nested_subagents=allow_nested,
                allow_non_whitelisted=allow_non_wl,
                stream_idle_timeout_sec=stream_idle_sec,
            )

            # 4. Check idempotency BEFORE session_busy!
            mode = "new"
            existing_job_id: Optional[str] = None
            if idem_key:
                if idem_key in batch_idem_keys:
                    prev_fp, prev_idx = batch_idem_keys[idem_key]
                    if prev_fp != fingerprint:
                        _fail(
                            "idempotency_conflict",
                            f"Duplicate idempotency_key '{idem_key}' in same batch with conflicting parameters (first at index {prev_idx})",
                            ev_path=events_path,
                            effort=resolved_effort,
                        )
                    else:
                        _fail(
                            "invalid_argument",
                            f"Duplicate idempotency_key '{idem_key}' repeated in same batch (first at index {prev_idx})",
                            ev_path=events_path,
                            effort=resolved_effort,
                        )
                    continue
                batch_idem_keys[idem_key] = (fingerprint, idx)

                live_job, led_entry = self._lookup_idempotent_target(idem_key)
                if live_job is not None:
                    if live_job.param_fingerprint != fingerprint:
                        _fail(
                            "idempotency_conflict",
                            f"idempotency_key '{idem_key}' was already used with different task parameters",
                            ev_path=events_path,
                            effort=resolved_effort,
                        )
                        continue
                    mode = "reuse_existing"
                    existing_job_id = live_job.job_id
                elif led_entry is not None:
                    if led_entry.param_fingerprint != fingerprint:
                        _fail(
                            "idempotency_conflict",
                            f"idempotency_key '{idem_key}' was already used with different task parameters",
                            ev_path=events_path,
                            effort=resolved_effort,
                        )
                        continue
                    mode = "evicted_ledger"
                    existing_job_id = led_entry.job_id

            if mode == "new" and session_id:
                if session_id in batch_new_sessions:
                    _fail(
                        "session_busy",
                        f'session "{session_id}" is targeted multiple times within the same batch',
                        ev_path=events_path,
                        effort=resolved_effort,
                    )
                    continue
                if session_id in self.session_owners:
                    _fail(
                        "session_busy",
                        f'session "{session_id}" is currently running in this MCP instance (job {self.session_owners[session_id]})',
                        ev_path=events_path,
                        effort=resolved_effort,
                    )
                    continue
                batch_new_sessions.add(session_id)

            plans[idx] = _PreparedTaskPlan(
                idx=idx,
                mode=mode,
                name=name,
                provider=provider,
                model=model,
                resolved_reasoning_effort=resolved_effort,
                permission_mode=permission_mode,
                cwd=resolved_cwd,
                prompt=effective_prompt,
                session_id=session_id,
                include_thinking=include_thinking,
                allow_nested_subagents=allow_nested,
                allow_non_whitelisted=allow_non_wl,
                idempotency_key=idem_key,
                param_fingerprint=fingerprint,
                timeout_sec=timeout_sec,
                events_path=events_path,
                existing_job_id=existing_job_id,
                stream_idle_timeout_sec=stream_idle_sec,
                baseline_turns_count=baseline_turns_count,
            )

        return has_errors, plans, errors

    def _validate_outer_tasks_args(
        self,
        raw_args: dict[str, Any],
        allowed_keys: set[str],
    ) -> Optional[dict[str, Any]]:
        unk_err = _reject_unknown_keys(raw_args, allowed_keys, "arguments")
        if unk_err:
            return self._outer_reject("invalid_argument", unk_err, raw_args)
        if "tasks" not in raw_args:
            return self._outer_reject("invalid_argument", "Missing required field 'tasks'", raw_args)
        tasks = raw_args.get("tasks")
        if not isinstance(tasks, list) or not (1 <= len(tasks) <= MAX_BATCH_ITEMS):
            return self._outer_reject(
                "invalid_argument",
                f"tasks must be a non-empty list with between 1 and {MAX_BATCH_ITEMS} items",
                raw_args,
            )
        return None

    def _format_cached_plan_preview(self, plan: _PreparedTaskPlan, *, include_detail: bool = False) -> dict[str, Any]:
        jid = plan.existing_job_id or ""
        if plan.mode in ("reuse_existing", "evicted_ledger"):
            if jid in self.jobs:
                ex = self.jobs[jid]
                return {
                    "job_id": None,
                    "name": plan.name,
                    "status": "validation_passed_not_dispatched",
                    "would_reuse_existing": True,
                    "cached_job_id": ex.job_id,
                    "cached_status": ex.status,
                    "provider": plan.provider,
                    "model": plan.model,
                    "reasoning_effort": plan.resolved_reasoning_effort,
                    "permission_mode": plan.permission_mode,
                    "cwd": plan.cwd,
                    "session_id": plan.session_id,
                }
            if jid in self.idempotency_ledger:
                led = self.idempotency_ledger[jid]
                return {
                    "job_id": None,
                    "name": plan.name,
                    "status": "validation_passed_not_dispatched",
                    "would_reuse_existing": True,
                    "cached_job_id": led.job_id,
                    "cached_status": "idempotent_result_evicted",
                    "terminal_status": led.terminal_status,
                    "provider": plan.provider,
                    "model": plan.model,
                    "reasoning_effort": plan.resolved_reasoning_effort,
                    "permission_mode": plan.permission_mode,
                    "cwd": plan.cwd,
                    "session_id": plan.session_id,
                }
        out: dict[str, Any] = {
            "job_id": None,
            "name": plan.name,
            "status": "validation_passed_not_dispatched",
            "provider": plan.provider,
            "model": plan.model,
            "reasoning_effort": plan.resolved_reasoning_effort,
            "permission_mode": plan.permission_mode,
            "cwd": plan.cwd,
            "session_id": plan.session_id,
        }
        if include_detail:
            out["detail"] = "Not dispatched because another task in the batch failed validation"
        return out

    async def validate_subagents(self, raw_args: dict[str, Any]) -> dict[str, Any]:
        """Pure Stage-1 validation tool: zero side effects, never starts workers."""
        outer_err = self._validate_outer_tasks_args(raw_args, ALLOWED_VALIDATE_TOP_KEYS)
        if outer_err is not None:
            return outer_err

        tasks = raw_args["tasks"]
        has_errors, plans, errors = await self._prepare_batch_stage1(tasks, raw_args)

        results: list[dict[str, Any]] = []
        if has_errors:
            for idx in range(len(tasks)):
                if errors[idx] is not None:
                    results.append(errors[idx])  # type: ignore[arg-type]
                else:
                    plan = plans[idx]
                    assert plan is not None
                    results.append(self._format_cached_plan_preview(plan, include_detail=False))
            return self._build_batch_response(
                results,
                batch_status="rejected",
                validation_passed=False,
                execution_started=False,
                extra={
                    "status": "invalid_argument",
                    "error": "One or more tasks failed validation",
                    "received_args_shape": _summarize_args_shape(raw_args),
                    "hint": NEUTRAL_STOP_LOSS_HINT,
                },
            )

        for plan in plans:
            assert plan is not None
            entry: dict[str, Any] = {
                "job_id": None,
                "name": plan.name,
                "status": "validation_ok",
                "would_reuse_existing": plan.mode in ("reuse_existing", "evicted_ledger"),
                "provider": plan.provider,
                "model": plan.model,
                "reasoning_effort": plan.resolved_reasoning_effort,
                "permission_mode": plan.permission_mode,
                "cwd": plan.cwd,
                "session_id": plan.session_id,
                "timeout_sec": plan.timeout_sec,
                "stream_idle_timeout_sec": plan.stream_idle_timeout_sec,
                "allow_non_whitelisted": plan.allow_non_whitelisted,
            }
            if plan.timeout_sec <= plan.stream_idle_timeout_sec:
                entry["warning"] = (
                    "timeout_sec <= stream_idle_timeout_sec: a stalled stream will hit the job "
                    "timeout before DSH can detect the stall and retry"
                )
            jid = plan.existing_job_id or ""
            if plan.mode in ("reuse_existing", "evicted_ledger"):
                if jid in self.jobs:
                    ex = self.jobs[jid]
                    entry["cached_job_id"] = ex.job_id
                    entry["cached_status"] = ex.status
                elif jid in self.idempotency_ledger:
                    led = self.idempotency_ledger[jid]
                    entry["cached_job_id"] = led.job_id
                    entry["cached_status"] = "idempotent_result_evicted"
                    entry["terminal_status"] = led.terminal_status
            results.append(entry)

        return self._build_batch_response(
            results,
            batch_status="validated_only",
            validation_passed=True,
            execution_started=False,
        )

    async def dispatch_subagents(self, raw_args: dict[str, Any]) -> dict[str, Any]:
        """Two-stage atomic batch dispatch: Stage 1 precheck -> Stage 2 locked commit."""
        outer_err = self._validate_outer_tasks_args(raw_args, ALLOWED_DISPATCH_TOP_KEYS)
        if outer_err is not None:
            return outer_err

        wait_timeout_sec, wt_err = _parse_positive_float(raw_args, "wait_timeout_sec", 90.0, 0.01, 3600.0)
        if wt_err:
            return self._outer_reject("invalid_argument", wt_err, raw_args)
        wait_timeout_sec = min(wait_timeout_sec, MAX_RPC_WAIT_TIMEOUT_SEC)

        tasks = raw_args["tasks"]
        has_errors, plans, errors = await self._prepare_batch_stage1(tasks, raw_args)

        if has_errors:
            results: list[dict[str, Any]] = []
            for idx in range(len(tasks)):
                if errors[idx] is not None:
                    results.append(errors[idx])  # type: ignore[arg-type]
                else:
                    plan = plans[idx]
                    assert plan is not None
                    results.append(self._format_cached_plan_preview(plan, include_detail=True))
            return self._build_batch_response(
                results,
                batch_status="rejected",
                validation_passed=False,
                execution_started=False,
                extra={
                    "status": "invalid_argument",
                    "error": "Batch rejected during Stage 1 validation; zero subagents started",
                    "received_args_shape": _summarize_args_shape(raw_args),
                    "hint": NEUTRAL_STOP_LOSS_HINT,
                },
            )

        # Stage 2: Lock-protected atomic commit (ZERO `await` inside self._admission_lock!)
        batch_entries: list[tuple[int, str, Optional[JobRecord], Optional[EvictedIdempotencyEntry], str]] = []
        tasks_to_wait: list[asyncio.Task[dict[str, Any]]] = []
        any_new_jobs = False

        async with self._admission_lock:
            # 2.1 Re-verify all plans against latest global state inside the lock
            lock_conflict_errors: dict[int, dict[str, Any]] = {}
            resolved_plans: list[_PreparedTaskPlan] = []
            for plan in plans:
                assert plan is not None
                if plan.mode in ("reuse_existing", "evicted_ledger"):
                    jid = plan.existing_job_id or ""
                    ex = self.jobs.get(jid)
                    led = self.idempotency_ledger.get(jid) if ex is None else None
                    if ex is not None and ex.param_fingerprint == plan.param_fingerprint:
                        resolved_plans.append(
                            _PreparedTaskPlan(**{**plan.__dict__, "mode": "reuse_existing", "existing_job_id": jid})
                        )
                    elif led is not None and led.param_fingerprint == plan.param_fingerprint:
                        resolved_plans.append(
                            _PreparedTaskPlan(**{**plan.__dict__, "mode": "evicted_ledger", "existing_job_id": jid})
                        )
                    else:
                        lock_conflict_errors[plan.idx] = self._make_item_error(
                            name=plan.name,
                            provider=plan.provider,
                            model=plan.model,
                            permission_mode=plan.permission_mode,
                            cwd=plan.cwd,
                            session_id=plan.session_id,
                            idempotency_key=plan.idempotency_key,
                            events_path=plan.events_path,
                            resolved_effort=plan.resolved_reasoning_effort,
                            status="rejected",
                            error="Cached idempotent job expired before admission commit",
                        )
                        resolved_plans.append(plan)
                    continue

                # mode == "new"
                if plan.idempotency_key:
                    live_job, led_entry = self._lookup_idempotent_target(plan.idempotency_key)
                    if live_job is not None:
                        if live_job.param_fingerprint != plan.param_fingerprint:
                            lock_conflict_errors[plan.idx] = self._make_item_error(
                                name=plan.name,
                                provider=plan.provider,
                                model=plan.model,
                                permission_mode=plan.permission_mode,
                                cwd=plan.cwd,
                                session_id=plan.session_id,
                                idempotency_key=plan.idempotency_key,
                                events_path=plan.events_path,
                                resolved_effort=plan.resolved_reasoning_effort,
                                status="idempotency_conflict",
                                error=f"Concurrent request already claimed idempotency_key '{plan.idempotency_key}' with different parameters",
                            )
                            resolved_plans.append(plan)
                            continue
                        plan = _PreparedTaskPlan(
                            **{**plan.__dict__, "mode": "reuse_existing", "existing_job_id": live_job.job_id}
                        )
                        resolved_plans.append(plan)
                        continue
                    if led_entry is not None:
                        if led_entry.param_fingerprint != plan.param_fingerprint:
                            lock_conflict_errors[plan.idx] = self._make_item_error(
                                name=plan.name,
                                provider=plan.provider,
                                model=plan.model,
                                permission_mode=plan.permission_mode,
                                cwd=plan.cwd,
                                session_id=plan.session_id,
                                idempotency_key=plan.idempotency_key,
                                events_path=plan.events_path,
                                resolved_effort=plan.resolved_reasoning_effort,
                                status="idempotency_conflict",
                                error=f"Concurrent request already claimed idempotency_key '{plan.idempotency_key}' with different parameters",
                            )
                            resolved_plans.append(plan)
                            continue
                        plan = _PreparedTaskPlan(
                            **{**plan.__dict__, "mode": "evicted_ledger", "existing_job_id": led_entry.job_id}
                        )
                        resolved_plans.append(plan)
                        continue

                if plan.session_id and plan.session_id in self.session_owners:
                    lock_conflict_errors[plan.idx] = self._make_item_error(
                        name=plan.name,
                        provider=plan.provider,
                        model=plan.model,
                        permission_mode=plan.permission_mode,
                        cwd=plan.cwd,
                        session_id=plan.session_id,
                        idempotency_key=plan.idempotency_key,
                        events_path=plan.events_path,
                        resolved_effort=plan.resolved_reasoning_effort,
                        status="session_busy",
                        error=f'session "{plan.session_id}" was claimed by a concurrent request (job {self.session_owners[plan.session_id]})',
                    )
                resolved_plans.append(plan)

            if lock_conflict_errors:
                rej_results: list[dict[str, Any]] = []
                for plan in resolved_plans:
                    if plan.idx in lock_conflict_errors:
                        rej_results.append(lock_conflict_errors[plan.idx])
                    else:
                        rej_results.append({
                            "job_id": None,
                            "name": plan.name,
                            "status": "validation_passed_not_dispatched",
                            "provider": plan.provider,
                            "model": plan.model,
                            "reasoning_effort": plan.resolved_reasoning_effort,
                            "permission_mode": plan.permission_mode,
                            "cwd": plan.cwd,
                            "session_id": plan.session_id,
                        })
                return self._build_batch_response(
                    rej_results,
                    batch_status="rejected",
                    validation_passed=False,
                    execution_started=False,
                    extra={
                        "status": "rejected",
                        "error": "Batch rejected in Stage 2 admission lock due to concurrent conflict",
                    },
                )

            # 2.2 Atomic registration & task spawning with full rollback log
            gate = asyncio.Event()
            created_jobs: list[JobRecord] = []
            created_tasks: list[asyncio.Task[dict[str, Any]]] = []
            added_idem_keys: list[str] = []
            added_sessions: list[str] = []
            protected_job_ids: set[str] = set()

            try:
                for plan in resolved_plans:
                    if plan.mode == "reuse_existing":
                        ex = self.jobs[plan.existing_job_id]  # type: ignore[index]
                        protected_job_ids.add(ex.job_id)
                        if ex.task and not ex.task.done():
                            tasks_to_wait.append(ex.task)
                            batch_entries.append((plan.idx, "reuse_live_wait", ex, None, plan.name))
                        else:
                            batch_entries.append((plan.idx, "reuse_live_done", ex, None, plan.name))
                        continue

                    if plan.mode == "evicted_ledger":
                        led = self.idempotency_ledger[plan.existing_job_id]  # type: ignore[index]
                        self.idempotency_ledger.move_to_end(led.job_id)
                        batch_entries.append((plan.idx, "evicted_ledger", None, led, plan.name))
                        continue

                    any_new_jobs = True
                    job_id = f"job-{uuid.uuid4().hex[:12]}"
                    job_rec = JobRecord(
                        job_id=job_id,
                        name=plan.name,
                        provider=plan.provider,
                        model=plan.model,
                        resolved_reasoning_effort=plan.resolved_reasoning_effort,
                        permission_mode=plan.permission_mode,
                        cwd=plan.cwd,
                        prompt=plan.prompt,
                        session_id=plan.session_id,
                        initial_session_id=plan.session_id,
                        baseline_turns_count=plan.baseline_turns_count,
                        include_thinking=plan.include_thinking,
                        allow_nested_subagents=plan.allow_nested_subagents,
                        allow_non_whitelisted=plan.allow_non_whitelisted,
                        idempotency_key=plan.idempotency_key,
                        param_fingerprint=plan.param_fingerprint,
                        timeout_sec=plan.timeout_sec,
                        stream_idle_timeout_sec=plan.stream_idle_timeout_sec,
                        events_path=plan.events_path,
                    )
                    protected_job_ids.add(job_id)
                    self.jobs[job_id] = job_rec
                    created_jobs.append(job_rec)

                    if plan.idempotency_key:
                        self.idempotency_index[plan.idempotency_key] = job_id
                        added_idem_keys.append(plan.idempotency_key)
                    if plan.session_id:
                        self.session_owners[plan.session_id] = job_id
                        job_rec.owned_sessions.add(plan.session_id)
                        added_sessions.append(plan.session_id)

                    worker_task = asyncio.create_task(self._execute_job(job_rec, start_gate=gate))
                    worker_task.add_done_callback(lambda t, jr=job_rec: self._on_worker_task_done(t, jr))
                    job_rec.task = worker_task
                    created_tasks.append(worker_task)
                    tasks_to_wait.append(worker_task)
                    batch_entries.append((plan.idx, "new", job_rec, None, plan.name))

                self._evict_old_jobs_if_needed(protected_job_ids=protected_job_ids)
                gate.set()
            except Exception as exc:
                for t in created_tasks:
                    t.cancel()
                for sid in added_sessions:
                    self.session_owners.pop(sid, None)
                for ik in added_idem_keys:
                    self.idempotency_index.pop(ik, None)
                for jr in created_jobs:
                    self.jobs.pop(jr.job_id, None)
                    jr._finalized = True
                return self._build_batch_response(
                    [],
                    batch_status="rejected",
                    validation_passed=False,
                    execution_started=False,
                    extra={
                        "status": "error",
                        "error": f"Stage 2 admission failed and rolled back atomically: {exc}",
                    },
                )

        # Wait up to wait_timeout_sec WITHOUT cancelling background tasks!
        if tasks_to_wait:
            await asyncio.wait(tasks_to_wait, timeout=wait_timeout_sec)

        final_results: list[dict[str, Any]] = []
        for _, kind, job_rec, led_entry, req_name in batch_entries:
            if kind in ("reuse_live_done", "reuse_live_wait") and job_rec is not None:
                final_results.append(job_rec.to_result_dict(cached_from_idempotency=True))
            elif kind == "evicted_ledger" and led_entry is not None:
                final_results.append(led_entry.to_evicted_result_dict(override_name=req_name))
            elif job_rec is not None:
                final_results.append(job_rec.to_result_dict())

        return self._build_batch_response(
            final_results,
            batch_status="accepted",
            validation_passed=True,
            execution_started=any_new_jobs,
        )

    # -----------------------------------------------------------------------
    # Tool 3: dsh_wait_jobs
    # -----------------------------------------------------------------------

    async def wait_jobs(self, raw_args: dict[str, Any]) -> dict[str, Any]:
        unk_err = _reject_unknown_keys(raw_args, ALLOWED_WAIT_TOP_KEYS, "arguments")
        if unk_err:
            return {"status": "invalid_argument", "error": unk_err, "results": []}

        if "job_ids" not in raw_args:
            return {"status": "invalid_argument", "error": "Missing required field 'job_ids'", "results": []}

        job_ids = raw_args.get("job_ids")
        if not isinstance(job_ids, list) or not job_ids:
            return {
                "status": "invalid_argument",
                "error": "job_ids must be a non-empty list of job_id strings",
                "results": [],
            }

        clean_job_ids: list[str] = []
        for idx, jid in enumerate(job_ids):
            if not isinstance(jid, str) or not jid.strip():
                return {
                    "status": "invalid_argument",
                    "error": f"job_ids[{idx}] must be a non-empty string, got {type(jid).__name__}",
                    "results": [],
                }
            clean_job_ids.append(jid.strip())

        wait_timeout_sec, wt_err = _parse_positive_float(raw_args, "wait_timeout_sec", 90.0, 0.01, 3600.0)
        if wt_err:
            return {"status": "invalid_argument", "error": wt_err, "results": []}
        wait_timeout_sec = min(wait_timeout_sec, MAX_RPC_WAIT_TIMEOUT_SEC)

        cancel, c_err = _parse_strict_bool(raw_args, "cancel", False)
        if c_err:
            return {"status": "invalid_argument", "error": c_err, "results": []}

        target_records: list[tuple[str, Optional[JobRecord]]] = [
            (jid, self.jobs.get(jid)) for jid in clean_job_ids
        ]
        active_tasks: list[asyncio.Task[dict[str, Any]]] = [
            rec.task
            for _, rec in target_records
            if rec is not None and rec.task is not None and not rec.task.done()
        ]

        if cancel and active_tasks:
            for _, rec in target_records:
                if rec is not None and rec.task is not None and not rec.task.done():
                    rec.cancel_requested = True
                    if not rec._cleanup_started:
                        rec.task.cancel()
            await asyncio.wait(active_tasks, timeout=MAX_RPC_WAIT_TIMEOUT_SEC)
        elif active_tasks:
            await asyncio.wait(active_tasks, timeout=wait_timeout_sec)

        results: list[dict[str, Any]] = []
        for jid, rec in target_records:
            if rec is None:
                results.append({
                    "job_id": jid,
                    "status": "not_found",
                    "error": f"Unknown or expired job_id: {jid}",
                })
            else:
                results.append(rec.to_result_dict())

        return self._build_batch_response(
            results,
            batch_status="accepted",
            validation_passed=True,
            execution_started=False,
        )

    # -----------------------------------------------------------------------
    # Worker Execution, Finalizer & Stream Reader Coroutine
    # -----------------------------------------------------------------------

    def _create_temp_patch(self, job: JobRecord, attempt_seq: int = 1) -> str:
        self._ensure_patch_dir()
        model_cfg: dict[str, Any] = {
            "provider": job.provider,
            "model": job.model,
        }
        if job.resolved_reasoning_effort:
            model_cfg["reasoningEffort"] = job.resolved_reasoning_effort

        patch_entries: list[dict[str, Any]] = [
            {
                "id": "agent-default-model",
                "config": model_cfg,
            }
        ]
        override_entry, override_note = self._build_stream_idle_entry(job)
        job.stream_idle_override = override_note
        if override_entry is not None:
            patch_entries.append(override_entry)
        if not job.allow_nested_subagents:
            for plugin_id in (
                "tool-subagent",
                "tool-subagent-fork",
                "tool-subagent-control",
                "tool-workflow",
                "user-questions",
            ):
                patch_entries.append({"id": plugin_id, "disabled": True})

        fd, patch_path = tempfile.mkstemp(
            prefix=f"patch_{self.instance_id}_{job.job_id}_a{attempt_seq}_",
            suffix=".yml",
            dir=str(self.patch_dir),
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                yaml.safe_dump(patch_entries, f, allow_unicode=True, sort_keys=False)
            os.chmod(patch_path, 0o600)
        except BaseException:
            try:
                os.unlink(patch_path)
            except OSError:
                pass
            raise
        return patch_path

    def _build_stream_idle_entry(self, job: JobRecord) -> tuple[Optional[dict[str, Any]], str]:
        """Return a FULL llm-pi-ai patch entry with streamIdleTimeoutMs overridden for job.provider.
        DSH --patch replaces an entry's whole `config` (shallow), so the complete effective config
        from --dump-config is copied. Any doubt -> do not inject (job still runs on DSH config)."""
        try:
            entry = self._pi_ai_entry
            if not isinstance(entry, dict):
                return None, "skipped:no_effective_llm_pi_ai_config"
            cfg = entry.get("config")
            if not isinstance(cfg, dict):
                return None, "skipped:llm_pi_ai_config_not_mapping"
            if _contains_custom_tag(cfg):
                return None, "skipped:custom_yaml_tag_in_llm_pi_ai_config"
            new_cfg = copy.deepcopy(cfg)
            provs = new_cfg.get("providers")
            if not isinstance(provs, dict) or not isinstance(provs.get(job.provider), dict):
                return None, f"skipped:provider_{job.provider}_not_in_llm_pi_ai"
            ms = int(round(job.stream_idle_timeout_sec * 1000))
            prev = provs[job.provider].get("streamIdleTimeoutMs")
            if isinstance(prev, (int, float)) and not isinstance(prev, bool) and int(round(prev)) == ms:
                return None, f"unchanged:{ms}ms"
            provs[job.provider]["streamIdleTimeoutMs"] = ms
            out: dict[str, Any] = {"id": "llm-pi-ai"}
            if isinstance(entry.get("name"), str):
                out["name"] = entry["name"]
            out["config"] = new_cfg
            return out, f"applied:{ms}ms (was {prev if prev is not None else 'default'})"
        except Exception as exc:  # never fail the job because of the override
            return None, f"skipped:error:{type(exc).__name__}"

    def _release_job_ownership_sync(self, job: JobRecord) -> None:
        all_sids = set(job.owned_sessions)
        if job.session_id:
            all_sids.add(job.session_id)
        for sid in all_sids:
            if self.session_owners.get(sid) == job.job_id:
                self.session_owners.pop(sid, None)

    def _on_worker_task_done(self, task: asyncio.Task[dict[str, Any]], job: JobRecord) -> None:
        """
        Idempotent fallback finalizer: handles cancellation occurring BEFORE the
        coroutine enters `_execute_job`'s `try:` block.
        """
        if job._finalized:
            return
        job._finalized = True
        self._release_job_ownership_sync(job)
        if job.patch_name:
            self._unlink_managed_patch(job.patch_name)
        elif job.patch_path:
            self._unlink_managed_patch(job.patch_path)
        self.active_procs.pop(job.job_id, None)
        if job.finished_at is None:
            job.finished_at = time.monotonic()
        if task.cancelled() or job.cancel_requested:
            job.status = "cancelled"
            job.final_answer = None
            job.error_code = "CANCELLED"
            job.retryable = False
            if not job.error:
                job.error = "Task cancelled before execution"

    async def _check_zero_side_effect_gate(
        self,
        job: JobRecord,
        *,
        saw_tool_stream_event: bool,
        fatal_internal_abort: bool,
    ) -> bool:
        """
        Return True iff it is provably safe for MCP R-track to auto-requeue `job`
        after an explicit upstream rate-limit (429) or overload (503) failure:
        - Must be a fresh job (`initial_session_id is None`), never an externally resumed session;
        - Must have zero completed steps, zero tool stream events, and no internal abort;
        - For `read-only` tasks: sandbox prevents writes, so safe to retry cleanly;
        - For writable tasks (`workspace-write`, `danger-full-access`): additionally require
          zero malformed JSON lines on stdout, and if a session archive was created, require
          clean `zstdcat` exit (`zstd_rc == 0`) with zero `tool/call`, `tool/result`, or
          `tool-call` blocks. Any partial/corrupt archive (`zstd_rc != 0`) is treated as
          indeterminate -> fail-closed (False).
        """
        if job.initial_session_id is not None:
            return False
        if fatal_internal_abort or saw_tool_stream_event or job.steps_total > 0:
            return False
        if job.permission_mode == "read-only":
            return True

        if job.malformed_json_lines > 0:
            return False
        if not job.session_id:
            return not bool(job.text_chunks)

        zpath, err_st, _ = self._find_session_zstd(job.session_id)
        if zpath is None:
            return err_st == "not_found" and not bool(job.text_chunks)

        events, _, zstd_rc = await self._decompress_session_events_async(zpath)
        if zstd_rc != 0 or not events:
            return False
        if self._archive_has_any_tool_activity(events):
            return False
        return True

    async def _execute_job(
        self,
        job: JobRecord,
        start_gate: Optional[asyncio.Event] = None,
    ) -> dict[str, Any]:
        cancelled = False
        timed_out = False
        exec_elapsed_sec: float = 0.0
        backoff_spent_sec: float = 0.0
        attempt_seq = 0

        # Last-attempt diagnostic outcomes carried into terminal finalization
        usage_totals: dict[str, Optional[int]] = {}
        missing_optional_keys: set[str] = set()
        error_messages: list[str] = []
        stderr_chunks: bytearray = bytearray()
        saw_final = False
        final_text: Optional[str] = None
        final_reason: Optional[str] = None
        final_error_code: Optional[str] = None
        final_error_message: Optional[str] = None
        fatal_internal_abort = False

        try:
            if start_gate is not None:
                await start_gate.wait()

            while True:
                if job.cancel_requested:
                    cancelled = True
                    break

                attempt_seq += 1
                proc: Optional[asyncio.subprocess.Process] = None
                stdout_task: Optional[asyncio.Task[None]] = None
                stderr_task: Optional[asyncio.Task[None]] = None
                spawned_pid: Optional[int] = None
                attempt_exec_start: Optional[float] = None
                attempt_dynamic_sid: Optional[str] = None

                # Cleanly reset per-attempt mutable counters & buffers
                job.text_chunks.clear()
                job.thinking_chunks.clear()
                job.partial_output = None
                job.final_answer = None
                job.thinking = None
                job.thinking_blocks_count = 0
                job.steps_total = 0
                job.steps_with_usage = 0
                job.token_usage_complete = False
                job.usage = None
                job.malformed_json_lines = 0
                job.output_truncated = False
                job.stderr_tail = None
                job.error = None
                job.detail = None
                job.error_code = None
                job.retryable = None
                job.retry_class = None
                job.recovered_stream_errors_count = 0
                job.exit_code = None
                job.pid = None
                job.pgid = None
                job.patch_path = None
                job.patch_name = None
                job._cleanup_started = False

                usage_totals = {
                    "inputTokens": 0,
                    "outputTokens": 0,
                    "totalTokens": 0,
                    "cacheReadTokens": 0,
                    "cacheWriteTokens": 0,
                    "reasoningTokens": 0,
                }
                missing_optional_keys = set()
                error_messages = []
                stderr_chunks = bytearray()
                saw_final = False
                final_text = None
                final_reason = None
                final_error_code = None
                final_error_message = None
                timed_out = False
                fatal_internal_abort = False
                saw_tool_stream_event = False
                text_bytes = 0
                thinking_bytes = 0

                def _append_error(msg: str) -> None:
                    if len(error_messages) < MAX_ERROR_MESSAGES:
                        error_messages.append(msg[:2048])

                async with self.semaphore:
                    try:
                        if job.cancel_requested:
                            cancelled = True
                            raise asyncio.CancelledError

                        # Create temp patch OUTSIDE _launch_pacer_lock so disk I/O never stalls FIFO baton
                        patch_p = await asyncio.to_thread(self._create_temp_patch, job, attempt_seq)
                        job.patch_path = patch_p
                        job.patch_name = os.path.basename(patch_p)

                        cmd: list[str] = [
                            self.dsh_bin,
                            "--profile",
                            "headless",
                            "--patch",
                            job.patch_path,
                            "--json",
                            "--permission-mode",
                            job.permission_mode,
                        ]
                        if job.permission_mode == "danger-full-access":
                            cmd.extend(["--approval-policy", "never"])
                        if job.session_id:
                            cmd.extend(["--session-id", job.session_id])
                        cmd.append("-")

                        deadline = 0.0

                        def _remaining() -> float:
                            return max(0.0, deadline - time.monotonic())

                        async with self._launch_pacer_lock:
                            wait_s = max(0.0, self._next_launch_slot - time.monotonic())
                            if wait_s > 0.0:
                                await asyncio.sleep(wait_s)
                            if job.cancel_requested:
                                cancelled = True
                                raise asyncio.CancelledError

                            now_m = time.monotonic()
                            if job.started_at is None:
                                job.started_at = now_m
                            job.status = "running"
                            job.retry_state = None
                            attempt_exec_start = now_m
                            attempt_budget = max(0.0, job.timeout_sec - exec_elapsed_sec)
                            deadline = attempt_exec_start + attempt_budget

                            if attempt_budget <= 0.0:
                                timed_out = True
                            else:
                                spawn_task = asyncio.create_task(
                                    asyncio.create_subprocess_exec(
                                        *cmd,
                                        stdin=asyncio.subprocess.PIPE,
                                        stdout=asyncio.subprocess.PIPE,
                                        stderr=asyncio.subprocess.PIPE,
                                        cwd=job.cwd,
                                        start_new_session=True,
                                        limit=STREAM_LIMIT,
                                    )
                                )
                                try:
                                    proc = await asyncio.wait_for(
                                        asyncio.shield(spawn_task),
                                        timeout=_remaining(),
                                    )
                                except BaseException:
                                    if not spawn_task.done():
                                        spawn_task.cancel()
                                    try:
                                        maybe_proc = await spawn_task
                                    except BaseException:
                                        maybe_proc = None
                                    if maybe_proc is not None:
                                        proc = maybe_proc
                                        spawned_pid = maybe_proc.pid
                                        job.pid = maybe_proc.pid
                                        job.pgid = maybe_proc.pid
                                        self.active_procs[job.job_id] = maybe_proc
                                        self._next_launch_slot = time.monotonic() + random.uniform(
                                            LAUNCH_STAGGER_MIN_SEC, LAUNCH_STAGGER_MAX_SEC
                                        )
                                    raise

                                spawned_pid = proc.pid
                                job.pid = proc.pid
                                job.pgid = proc.pid
                                self.active_procs[job.job_id] = proc
                                self._next_launch_slot = time.monotonic() + random.uniform(
                                    LAUNCH_STAGGER_MIN_SEC, LAUNCH_STAGGER_MAX_SEC
                                )

                        if not timed_out and proc is not None:
                            rem = _remaining()
                            if rem <= 0.0:
                                timed_out = True
                            else:
                                await asyncio.wait_for(
                                    self._register_running_pid(
                                        job_id=job.job_id,
                                        pid=proc.pid,
                                        pgid=proc.pid,
                                        patch_name=job.patch_name,
                                        cmd_hint=os.path.basename(self.dsh_bin),
                                        attempt_seq=attempt_seq,
                                    ),
                                    timeout=rem,
                                )

                        if not timed_out and proc is not None:
                            async def _read_stdout() -> None:
                                nonlocal saw_final, final_text, final_reason, text_bytes, thinking_bytes
                                nonlocal final_error_code, final_error_message, fatal_internal_abort
                                nonlocal saw_tool_stream_event, attempt_dynamic_sid
                                assert proc is not None and proc.stdout is not None
                                while True:
                                    try:
                                        line_b = await proc.stdout.readline()
                                    except Exception as read_exc:
                                        job.malformed_json_lines += 1
                                        log_err(f"[{job.job_id}] stdout readline error: {read_exc}")
                                        break
                                    if not line_b:
                                        break
                                    line_s = line_b.decode("utf-8", errors="replace").strip()
                                    if not line_s:
                                        continue
                                    try:
                                        event = json.loads(line_s)
                                        if not isinstance(event, dict):
                                            job.malformed_json_lines += 1
                                            continue
                                    except Exception:
                                        job.malformed_json_lines += 1
                                        continue

                                    etype = event.get("type")
                                    if isinstance(etype, str) and "tool" in etype.lower():
                                        saw_tool_stream_event = True

                                    if etype == "status":
                                        phase = event.get("phase")
                                        if isinstance(phase, str) and "tool" in phase.lower():
                                            saw_tool_stream_event = True
                                        if phase == "step_end":
                                            etype = "step_end"
                                        elif phase == "turn_end":
                                            r_obj = event.get("reason")
                                            if isinstance(r_obj, dict) and isinstance(r_obj.get("error"), dict):
                                                e_obj = r_obj["error"]
                                                if isinstance(e_obj.get("code"), str):
                                                    final_error_code = e_obj["code"]
                                                if isinstance(e_obj.get("message"), str):
                                                    final_error_message = e_obj["message"]
                                            continue
                                        else:
                                            continue
                                    if etype == "session":
                                        sid = event.get("sessionId") or event.get("id")
                                        if isinstance(sid, str) and _is_valid_session_id(sid):
                                            owner = self.session_owners.get(sid)
                                            if owner is not None and owner != job.job_id:
                                                fatal_internal_abort = True
                                                _append_error(
                                                    f'Session ownership conflict for "{sid}" (owned by {owner})'
                                                )
                                                break
                                            self.session_owners[sid] = job.job_id
                                            job.owned_sessions.add(sid)
                                            job.session_id = sid
                                            if job.initial_session_id is None:
                                                attempt_dynamic_sid = sid
                                    elif etype == "text":
                                        delta = event.get("delta")
                                        if not isinstance(delta, str):
                                            delta = event.get("text")
                                        if isinstance(delta, str) and delta:
                                            if text_bytes < MAX_OUTPUT_BYTES:
                                                b_len = len(delta.encode("utf-8", errors="replace"))
                                                if text_bytes + b_len <= MAX_OUTPUT_BYTES:
                                                    job.text_chunks.append(delta)
                                                    text_bytes += b_len
                                                else:
                                                    job.output_truncated = True
                                            else:
                                                job.output_truncated = True
                                    elif etype == "thinking_start":
                                        job.thinking_blocks_count += 1
                                    elif etype == "thinking":
                                        delta = event.get("delta")
                                        if not isinstance(delta, str):
                                            delta = event.get("text")
                                            if isinstance(delta, str):
                                                job.thinking_blocks_count += 1  # whole block per event
                                        if job.include_thinking and isinstance(delta, str) and delta:
                                            if thinking_bytes < MAX_OUTPUT_BYTES:
                                                b_len = len(delta.encode("utf-8", errors="replace"))
                                                if thinking_bytes + b_len <= MAX_OUTPUT_BYTES:
                                                    job.thinking_chunks.append(delta)
                                                    thinking_bytes += b_len
                                                else:
                                                    job.output_truncated = True
                                            else:
                                                job.output_truncated = True
                                    elif etype == "step_end":
                                        job.steps_total += 1
                                        u = event.get("usage")
                                        if isinstance(u, dict):
                                            job.steps_with_usage += 1
                                            for k in tuple(usage_totals.keys()):
                                                val = u.get(k)
                                                if (
                                                    isinstance(val, (int, float))
                                                    and not isinstance(val, bool)
                                                    and math.isfinite(val)
                                                    and val >= 0
                                                ):
                                                    cur = usage_totals[k]
                                                    if cur is not None:
                                                        usage_totals[k] = cur + int(val)
                                                else:
                                                    missing_optional_keys.add(k)
                                    elif etype == "final":
                                        saw_final = True
                                        txt = event.get("text")
                                        if isinstance(txt, str):
                                            final_text = txt
                                        reason_obj = event.get("reason")
                                        final_reason = (
                                            reason_obj.get("kind")
                                            if isinstance(reason_obj, dict)
                                            else None
                                        )
                                        if isinstance(reason_obj, dict) and isinstance(reason_obj.get("error"), dict):
                                            e_obj = reason_obj["error"]
                                            if isinstance(e_obj.get("code"), str):
                                                final_error_code = e_obj["code"]
                                            if isinstance(e_obj.get("message"), str):
                                                final_error_message = e_obj["message"]
                                    elif etype == "error":
                                        msg = event.get("message")
                                        if isinstance(msg, str) and msg:
                                            _append_error(msg)

                            async def _read_stderr() -> None:
                                assert proc is not None and proc.stderr is not None
                                while True:
                                    chunk = await proc.stderr.read(4096)
                                    if not chunk:
                                        break
                                    stderr_chunks.extend(chunk)
                                    if len(stderr_chunks) > MAX_STDERR_TAIL_BYTES * 2:
                                        del stderr_chunks[:-MAX_STDERR_TAIL_BYTES]

                            # Start stream consumers BEFORE writing stdin to avoid pipe-fill deadlock!
                            stdout_task = asyncio.create_task(_read_stdout())
                            stderr_task = asyncio.create_task(_read_stderr())

                            effective_prompt = job.prompt
                            if job.allow_nested_subagents:
                                effective_prompt = (
                                    "[System Note: Running in non-interactive headless mode; "
                                    "subagent calls are authorized directly without ask_user_question.]\n\n"
                                    + effective_prompt
                                )

                            if proc.stdin is not None:
                                try:
                                    rem = _remaining()
                                    if rem <= 0.0:
                                        raise asyncio.TimeoutError
                                    proc.stdin.write(effective_prompt.encode("utf-8"))
                                    await asyncio.wait_for(proc.stdin.drain(), timeout=rem)
                                except (BrokenPipeError, ConnectionResetError):
                                    pass
                                finally:
                                    try:
                                        proc.stdin.close()
                                    except Exception:
                                        pass

                            rem = _remaining()
                            if rem <= 0.0:
                                raise asyncio.TimeoutError
                            await asyncio.wait_for(
                                asyncio.gather(proc.wait(), stdout_task, stderr_task),
                                timeout=rem,
                            )

                    except asyncio.TimeoutError:
                        timed_out = True
                    except asyncio.CancelledError:
                        cancelled = True
                        raise
                    except Exception as exc:
                        fatal_internal_abort = True
                        _append_error(str(exc))
                    finally:
                        if attempt_exec_start is not None:
                            exec_elapsed_sec += max(0.0, time.monotonic() - attempt_exec_start)

                        # Cleanup MUST finish inside `async with self.semaphore:` before releasing slot!
                        job._cleanup_started = True
                        pending_cancel: Optional[asyncio.CancelledError] = None
                        attempt_exit_code: Optional[int] = None

                        async def _do_cleanup() -> None:
                            nonlocal attempt_exit_code
                            if proc is not None and proc.returncode is None:
                                await self._terminate_process_group(proc, job.pgid or proc.pid)
                            for rtask in (stdout_task, stderr_task):
                                if rtask is not None and not rtask.done():
                                    try:
                                        await asyncio.wait_for(rtask, timeout=1.0)
                                    except Exception:
                                        rtask.cancel()
                                        try:
                                            await asyncio.wait_for(rtask, timeout=0.3)
                                        except Exception:
                                            pass
                            if proc is not None:
                                attempt_exit_code = proc.returncode
                            self.active_procs.pop(job.job_id, None)
                            if spawned_pid is not None:
                                await self._unregister_running_pid(job.job_id, expected_pid=spawned_pid)
                            if job.patch_name:
                                self._unlink_managed_patch(job.patch_name)
                            elif job.patch_path:
                                self._unlink_managed_patch(job.patch_path)

                        cleanup_task = asyncio.create_task(_do_cleanup())
                        while not cleanup_task.done():
                            try:
                                await asyncio.shield(cleanup_task)
                            except asyncio.CancelledError as ce:
                                cancelled = True
                                pending_cancel = ce
                        try:
                            cleanup_task.result()
                        except Exception as c_exc:
                            log_err(f"[{job.job_id}] cleanup warning: {c_exc}")

                        # Clear live process markers & reset _cleanup_started BEFORE leaving semaphore
                        # so shutdown_all_sync never signals a recycled PGID and cooldown stays cancellable!
                        job.pid = None
                        job.pgid = None
                        job.patch_name = None
                        job.patch_path = None
                        job.exit_code = attempt_exit_code
                        job._cleanup_started = False

                        if pending_cancel is not None:
                            raise pending_cancel

                # Slot is now released! Check terminal/cancel conditions or R-track eligibility.
                if cancelled or job.cancel_requested:
                    cancelled = True
                    break
                if timed_out:
                    break

                stderr_tail_s = (
                    bytes(stderr_chunks[-MAX_STDERR_TAIL_BYTES:]).decode("utf-8", errors="replace").strip()
                    if stderr_chunks
                    else None
                )
                combined_err = "\n".join(error_messages)
                if stderr_tail_s and not combined_err:
                    combined_err = stderr_tail_s
                full_diag = f"{combined_err}\n{stderr_tail_s or ''}".strip()

                # Special non-overload terminal states never enter R-track
                if any(
                    marker in full_diag
                    for marker in (
                        "runs under agent preset",
                        "is a subagent session",
                        "recorded no working directory",
                        "already owned",
                        "SessionAlreadyOwnedError",
                        "is live in this process",
                        "was recorded in",
                    )
                ):
                    break

                # Completed successfully (even if DSH logged intermediate self-healed stream errors)
                if (
                    not fatal_internal_abort
                    and job.exit_code == 0
                    and saw_final
                    and final_reason == "completed"
                    and not final_error_code
                ):
                    break

                # Attempt failed -> classify precisely
                if final_error_message:
                    cand_err = final_error_message
                elif combined_err:
                    cand_err = combined_err
                elif saw_final and final_reason != "completed":
                    cand_err = f"Session ended with non-completed reason: {final_reason!r}"
                else:
                    cand_err = f"Process exited with code {job.exit_code} without completed final event"

                _, _, r_class, retry_after_sec = _classify_failure_detailed(final_error_code, cand_err)
                if r_class in ("rate_limit", "overload"):
                    eligible = await self._check_zero_side_effect_gate(
                        job,
                        saw_tool_stream_event=saw_tool_stream_event,
                        fatal_internal_abort=fatal_internal_abort,
                    )
                    if job.cancel_requested:
                        cancelled = True
                        break
                    if eligible:
                        if job.overload_retries_used >= len(OVERLOAD_BACKOFF_SCHEDULE_SEC):
                            job.overload_exhausted_reason = "max_retries"
                            break
                        base_delay = OVERLOAD_BACKOFF_SCHEDULE_SEC[job.overload_retries_used]
                        jittered_delay = base_delay * random.uniform(0.75, 1.25)
                        delay = max(retry_after_sec or 0.0, jittered_delay)
                        if backoff_spent_sec + delay > MAX_OVERLOAD_BACKOFF_TOTAL_SEC:
                            job.overload_exhausted_reason = "backoff_budget_exceeded"
                            break
                        if job.timeout_sec - exec_elapsed_sec <= 1.0:
                            timed_out = True
                            break

                        # Release aborted zero-progress session ID before sleeping & re-queueing
                        if attempt_dynamic_sid:
                            if self.session_owners.get(attempt_dynamic_sid) == job.job_id:
                                self.session_owners.pop(attempt_dynamic_sid, None)
                            job.owned_sessions.discard(attempt_dynamic_sid)
                        job.session_id = None
                        job.events_path = None

                        job.overload_retries_used += 1
                        job.status = "queued"
                        job.retry_state = "backoff"
                        if job.cancel_requested:
                            cancelled = True
                            break

                        sleep_t0 = time.monotonic()
                        try:
                            await asyncio.sleep(delay)
                        finally:
                            slept = max(0.0, time.monotonic() - sleep_t0)
                            backoff_spent_sec += slept
                            job.backoff_total_ms = int(round(backoff_spent_sec * 1000))
                            job.retry_state = None
                        continue

                break

        except asyncio.CancelledError:
            cancelled = True
            raise
        finally:
            try:
                job.retry_state = None
                job.backoff_total_ms = int(round(backoff_spent_sec * 1000))

                if stderr_chunks:
                    job.stderr_tail = bytes(stderr_chunks[-MAX_STDERR_TAIL_BYTES:]).decode(
                        "utf-8", errors="replace"
                    ).strip()

                job.token_usage_complete = (
                    job.steps_total > 0 and job.steps_with_usage == job.steps_total
                )
                if job.steps_with_usage > 0:
                    for k in missing_optional_keys:
                        usage_totals[k] = None
                    job.usage = usage_totals
                else:
                    job.usage = None

                if job.session_id and not job.events_path:
                    zpath, _, _ = self._find_session_zstd(job.session_id)
                    if zpath:
                        job.events_path = str(zpath)

                combined_err = "\n".join(error_messages)
                if job.stderr_tail and not combined_err:
                    combined_err = job.stderr_tail
                full_diag = f"{combined_err}\n{job.stderr_tail or ''}".strip()

                next_status: str
                if cancelled or job.cancel_requested:
                    next_status = "cancelled"
                    job.final_answer = None
                    job.error = "Task cancelled by caller"
                    job.error_code, job.retryable, job.retry_class = "CANCELLED", False, "hard_error"
                    job.overload_exhausted_reason = None
                elif timed_out:
                    next_status = "timeout"
                    job.final_answer = None
                    job.error = f"Task timed out after {job.timeout_sec}s"
                    job.error_code, job.retryable, job.retry_class = "JOB_TIMEOUT", True, "transient"
                elif any(
                    marker in full_diag
                    for marker in (
                        "runs under agent preset",
                        "is a subagent session",
                        "recorded no working directory",
                    )
                ):
                    next_status = "not_adoptable"
                    job.final_answer = None
                    job.error = combined_err or full_diag
                    job.detail = combined_err or full_diag
                    job.error_code, job.retryable, job.retry_class = "NOT_ADOPTABLE", False, "hard_error"
                elif any(
                    marker in full_diag
                    for marker in (
                        "already owned",
                        "SessionAlreadyOwnedError",
                        "is live in this process",
                    )
                ):
                    next_status = "session_busy"
                    job.final_answer = None
                    job.error = combined_err or full_diag
                    job.detail = combined_err or full_diag
                    job.error_code, job.retryable, job.retry_class = "SESSION_BUSY", True, "transient"
                elif "was recorded in" in full_diag:
                    next_status = "cwd_mismatch"
                    job.final_answer = None
                    job.error = combined_err or full_diag
                    job.detail = combined_err or full_diag
                    job.error_code, job.retryable, job.retry_class = "CWD_MISMATCH", False, "hard_error"
                elif (
                    not fatal_internal_abort
                    and job.exit_code == 0
                    and saw_final
                    and final_reason == "completed"
                    and not final_error_code
                ):
                    next_status = "completed"
                    job.final_answer = final_text if final_text is not None else "".join(job.text_chunks)
                    job.error = None
                    job.error_code, job.retryable, job.retry_class = None, None, None
                    job.overload_exhausted_reason = None
                    job.recovered_stream_errors_count = len(error_messages)
                    job.progress_made = True
                else:
                    next_status = "failed"
                    job.final_answer = None
                    if final_error_message:
                        job.error = final_error_message
                        if combined_err and combined_err not in final_error_message:
                            job.detail = combined_err
                    elif combined_err:
                        job.error = combined_err
                    elif saw_final and final_reason != "completed":
                        job.error = f"Session ended with non-completed reason: {final_reason!r}"
                    else:
                        job.error = f"Process exited with code {job.exit_code} without completed final event"
                    job.error_code, job.retryable, job.retry_class, _ = _classify_failure_detailed(
                        final_error_code, job.error or ""
                    )

                if next_status in ("timeout", "failed", "session_busy"):
                    new_turn_has_work = False
                    if job.session_id:
                        try:
                            detail_snap = await self.get_session_detail(job.session_id, include_thinking=False)
                            if detail_snap.get("status") == "ok":
                                t_list = detail_snap.get("turns") or []
                                job.archive_turns_count = len(t_list)
                                job.new_turns_count = max(0, len(t_list) - job.baseline_turns_count)
                                if t_list:
                                    lt = t_list[-1]
                                    lt_steps = lt.get("steps")
                                    job.last_turn_steps = int(lt_steps) if isinstance(lt_steps, int) else 0
                                    job.last_turn_status = lt.get("status")
                                    lt_ans = lt.get("final_answer")
                                    if isinstance(lt_ans, str) and lt_ans:
                                        job.last_turn_answer = lt_ans[:2000]
                                new_turns = t_list[job.baseline_turns_count :]
                                for nt in new_turns:
                                    nt_steps = nt.get("steps")
                                    nt_ans = nt.get("final_answer")
                                    if (isinstance(nt_steps, int) and nt_steps > 0) or (
                                        isinstance(nt_ans, str) and bool(nt_ans.strip())
                                    ):
                                        new_turn_has_work = True
                                        if not job.partial_output and not job.text_chunks and isinstance(nt_ans, str) and nt_ans:
                                            job.partial_output = nt_ans[:2000]
                        except Exception as snap_exc:
                            log_err(f"[{job.job_id}] archive snapshot warning: {snap_exc}")
                    job.progress_made = bool(
                        (job.steps_total and job.steps_total > 0)
                        or bool(job.text_chunks)
                        or new_turn_has_work
                    )

                # Materialize string outputs BEFORE publishing terminal status & clearing chunk buffers
                if next_status != "completed" and job.text_chunks:
                    job.partial_output = "".join(job.text_chunks)
                if job.include_thinking and job.thinking_chunks:
                    job.thinking = "".join(job.thinking_chunks)
                job.text_chunks.clear()
                job.thinking_chunks.clear()

                job.finished_at = time.monotonic()
                job.status = next_status
            finally:
                self._release_job_ownership_sync(job)
                job._finalized = True

        return job.to_result_dict()

    @staticmethod
    async def _terminate_process_group(proc: asyncio.subprocess.Process, pgid: int) -> None:
        """
        Terminate process group cleanly:
        1. Send SIGTERM to process group `pgid`
        2. Await `proc.wait()` up to 1.5s so leader is reaped
        3. Poll group for up to 0.4s, then send SIGKILL and wait
        """
        if proc.returncode is None:
            try:
                os.killpg(pgid, signal.SIGTERM)
            except (ProcessLookupError, PermissionError):
                pass
            try:
                await asyncio.wait_for(proc.wait(), timeout=1.5)
            except asyncio.TimeoutError:
                pass

        deadline = time.monotonic() + 0.4
        while time.monotonic() < deadline:
            try:
                os.killpg(pgid, 0)
            except ProcessLookupError:
                return
            except PermissionError:
                break
            await asyncio.sleep(0.04)

        try:
            os.killpg(pgid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass

        if proc.returncode is None:
            try:
                await asyncio.wait_for(proc.wait(), timeout=1.0)
            except asyncio.TimeoutError:
                pass


# ---------------------------------------------------------------------------
# MCP Tool Schema Definitions
# ---------------------------------------------------------------------------

_TASK_ITEM_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["name", "provider", "model"],
    "oneOf": [
        {"required": ["prompt"]},
        {"required": ["prompt_file"]},
    ],
    "properties": {
        "name": {
            "type": "string",
            "minLength": 1,
            "description": "Short unique identifier for the subagent",
        },
        "provider": {
            "type": "string",
            "minLength": 1,
            "description": "Provider ID from dsh_list_models, e.g. deepseek or openai",
        },
        "model": {
            "type": "string",
            "minLength": 1,
            "description": "Model ID from dsh_list_models",
        },
        "prompt": {
            "type": "string",
            "minLength": 1,
            "description": "Inline task prompt. Provide EXACTLY ONE of 'prompt' or 'prompt_file' (never both, never neither).",
        },
        "prompt_file": {
            "type": "string",
            "minLength": 1,
            "description": "Absolute path to an existing UTF-8 regular file (<= 1 MiB) used as the task prompt. Provide EXACTLY ONE of 'prompt' or 'prompt_file'.",
        },
        "allow_non_whitelisted": {
            "type": "boolean",
            "default": False,
            "description": "Explicitly allow a configured model outside subagent_recommended_models (only when user-authorized).",
        },
        "reasoning_effort": {
            "type": "string",
            "description": (
                "Omit or pass 'auto_max' to automatically select the highest supported "
                "effort for the model. Explicitly unsupported efforts return status='invalid_argument'."
            ),
        },
        "permission_mode": {
            "type": "string",
            "enum": ["read-only", "workspace-write", "danger-full-access"],
            "default": "workspace-write",
            "description": (
                "Sandbox permission preset: 'read-only' for review/audit, "
                "'workspace-write' (default) for in-workspace edits, "
                "'danger-full-access' for cross-directory full access."
            ),
        },
        "cwd": {
            "type": "string",
            "description": (
                "Absolute path to existing working directory. Defaults to "
                "~/Documents/deepseek-harness/default-workspace (or DSH_DEFAULT_CWD) for new sessions; "
                "on session resume, defaults to the session's original header.cwd."
            ),
        },
        "session_id": {
            "type": "string",
            "description": (
                "Optional session ID to resume (verified for archive existence, "
                "origin != 'subagent', agentPreset == 'headless-oneshot', and matching cwd)."
            ),
        },
        "include_thinking": {
            "type": "boolean",
            "default": False,
            "description": "Whether to return full reasoning/thinking text (default false to save tokens).",
        },
        "allow_nested_subagents": {
            "type": "boolean",
            "default": False,
            "description": "Whether to allow the subagent to spawn its own nested subagents (default false).",
        },
        "idempotency_key": {
            "type": "string",
            "description": "Optional idempotency key bound to SHA-256 fingerprint of task parameters.",
        },
        "timeout_sec": {
            "type": "number",
            "minimum": 1,
            "maximum": 86400,
            "default": 1200,
            "description": (
                "Maximum cumulative execution time in seconds (counted while running after leaving "
                "the concurrency queue and excluding 429/503 backoff cooldown) before process group "
                "termination -> status='timeout', error_code='JOB_TIMEOUT'."
            ),
        },
        "stream_idle_timeout_sec": {
            "type": "number",
            "minimum": 30,
            "maximum": 3600,
            "default": 300,
            "description": (
                "Per-job override of the provider streamIdleTimeoutMs: if the model stream sends nothing "
                "for this long, DSH aborts that request and retries it internally (up to 5 times). "
                "Result field stream_idle_override reports whether it was applied."
            ),
        },
    },
}

_TASKS_ARRAY_SCHEMA: dict[str, Any] = {
    "type": "array",
    "minItems": 1,
    "maxItems": MAX_BATCH_ITEMS,
    "items": _TASK_ITEM_SCHEMA,
}

MCP_TOOLS_SCHEMA: list[dict[str, Any]] = [
    {
        "name": "dsh_list_models",
        "description": (
            "Query DeepSeek Harness (DSH) subagent_recommended_models, max_reasoning_effort, "
            "compact non_whitelisted_models summary, and drift_warnings from headless configuration."
        ),
        "inputSchema": {
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "force_refresh": {
                    "type": "boolean",
                    "default": False,
                    "description": "Force re-running dsh --profile headless --dump-config instead of 60s signature cache",
                }
            },
        },
    },
    {
        "name": "dsh_validate_subagents",
        "description": (
            "Read-only Stage-1 validation for a batch of 1 to 12 DSH subagent tasks without "
            "modifying state or spawning any subagent processes. Rejects unknown fields and "
            "validates models, allowlist, session resume adoptability, cwd, prompt/prompt_file, and idempotency."
        ),
        "inputSchema": {
            "type": "object",
            "additionalProperties": False,
            "required": ["tasks"],
            "properties": {
                "tasks": _TASKS_ARRAY_SCHEMA,
            },
        },
    },
    {
        "name": "dsh_dispatch_subagents",
        "description": (
            "Concurrently dispatch 1 to 12 DSH headless subagents (12-way worker pool with FIFO launch "
            "staggering and zero-side-effect gated 429/503 backoff requeue) with independent provider, model, "
            "reasoning_effort, permission_mode, and cwd. Validates all tasks atomically before starting any. "
            "Waits up to wait_timeout_sec (default 90s); non-terminal tasks continue in background "
            "and return status='running' or 'queued' (including retry_state='backoff') with a job_id for dsh_wait_jobs."
        ),
        "inputSchema": {
            "type": "object",
            "additionalProperties": False,
            "required": ["tasks"],
            "properties": {
                "tasks": _TASKS_ARRAY_SCHEMA,
                "wait_timeout_sec": {
                    "type": "number",
                    "minimum": 0.01,
                    "maximum": 150,
                    "default": 90,
                    "description": (
                        "Maximum seconds (<=150s) to wait synchronously in this call. Tasks still active after "
                        "this window continue in background and return status='running' or 'queued' with job_id."
                    ),
                },
            },
        },
    },
    {
        "name": "dsh_wait_jobs",
        "description": (
            "Continue waiting for or cancel non-terminal background subagent jobs (status='running' or "
            "'queued', including retry_state='backoff') returned from dsh_dispatch_subagents."
        ),
        "inputSchema": {
            "type": "object",
            "additionalProperties": False,
            "required": ["job_ids"],
            "properties": {
                "job_ids": {
                    "type": "array",
                    "items": {"type": "string", "minLength": 1},
                    "minItems": 1,
                    "description": "List of job_id strings to wait on or cancel.",
                },
                "wait_timeout_sec": {
                    "type": "number",
                    "minimum": 0.01,
                    "maximum": 150,
                    "default": 90,
                    "description": "Maximum seconds (<=150s) to wait in this call before returning current status.",
                },
                "cancel": {
                    "type": "boolean",
                    "default": False,
                    "description": "If true, terminate the specified running jobs and clean up their process groups.",
                },
            },
        },
    },
    {
        "name": "dsh_get_session_detail",
        "description": (
            "Decompress and parse ~/.dsh/sessions/*/<session_id>/session.v4.jsonl.zstd to inspect "
            "turn-by-turn user prompts, assistant answers, step counts, and completion status."
        ),
        "inputSchema": {
            "type": "object",
            "additionalProperties": False,
            "required": ["session_id"],
            "properties": {
                "session_id": {
                    "type": "string",
                    "minLength": 1,
                    "description": "DSH session ID, e.g. session-4e7e2203-56c7-4a54-a346-634815a65431",
                },
                "include_thinking": {
                    "type": "boolean",
                    "default": False,
                    "description": "Whether to include full reasoning/thinking text for each turn.",
                },
            },
        },
    },
]


# ---------------------------------------------------------------------------
# Stdio JSON-RPC 2.0 MCP Server
# ---------------------------------------------------------------------------

class DshMcpStdioServer:
    def __init__(self, manager: DshSubagentManager) -> None:
        self.manager = manager
        self._write_lock = asyncio.Lock()
        self._use_content_length = False
        self._active_rpc_tasks: dict[Any, asyncio.Task[None]] = {}

    async def send_message(self, payload: dict[str, Any]) -> None:
        raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
        data = raw.encode("utf-8")
        async with self._write_lock:
            if self._use_content_length:
                header = f"Content-Length: {len(data)}\r\n\r\n".encode("ascii")
                sys.stdout.buffer.write(header + data)
            else:
                sys.stdout.buffer.write(data + b"\n")
            sys.stdout.buffer.flush()

    async def handle_rpc_message(self, msg: dict[str, Any]) -> None:
        method = msg.get("method")
        req_id = msg.get("id")
        raw_params = msg.get("params")

        # Notifications (no id)
        if req_id is None:
            if method == "notifications/cancelled" and isinstance(raw_params, dict):
                cancel_id = raw_params.get("requestId")
                if _is_valid_req_id(cancel_id):
                    t = self._active_rpc_tasks.get(cancel_id)
                    if t and not t.done():
                        t.cancel()
            return

        if not _is_valid_req_id(req_id):
            await self.send_message({
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": -32600, "message": "Invalid Request: id must be string, integer, or null"},
            })
            return

        if not isinstance(method, str) or not method.strip():
            await self.send_message({
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {"code": -32600, "message": "Invalid Request: method must be a non-empty string"},
            })
            return

        if raw_params is not None and not isinstance(raw_params, dict):
            await self.send_message({
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {"code": -32602, "message": "Invalid params: params must be an object"},
            })
            return
        params: dict[str, Any] = raw_params if isinstance(raw_params, dict) else {}

        try:
            if method == "initialize":
                client_proto = params.get("protocolVersion") or "2024-11-05"
                await self.send_message({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "protocolVersion": client_proto,
                        "capabilities": {
                            "tools": {"listChanged": False},
                        },
                        "serverInfo": {
                            "name": "dsh-subagent",
                            "version": SERVER_VERSION,
                        },
                    },
                })
            elif method == "ping":
                await self.send_message({"jsonrpc": "2.0", "id": req_id, "result": {}})
            elif method == "tools/list":
                await self.send_message({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"tools": MCP_TOOLS_SCHEMA},
                })
            elif method == "resources/list":
                await self.send_message({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"resources": []},
                })
            elif method == "prompts/list":
                await self.send_message({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"prompts": []},
                })
            elif method == "tools/call":
                tool_name = params.get("name")
                if not isinstance(tool_name, str) or not tool_name.strip():
                    await self.send_message({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {"code": -32602, "message": "Invalid params: tool name must be a non-empty string"},
                    })
                    return

                raw_arguments = params.get("arguments")
                if raw_arguments is None:
                    tool_args: dict[str, Any] = {}
                elif not isinstance(raw_arguments, dict):
                    tool_res = {
                        "status": "invalid_argument",
                        "error": f"Tool 'arguments' must be a JSON object, got {type(raw_arguments).__name__}",
                        "received_args_shape": _summarize_args_shape(raw_arguments),
                        "hint": NEUTRAL_STOP_LOSS_HINT,
                    }
                    await self.send_message({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "content": [
                                {"type": "text", "text": json.dumps(tool_res, ensure_ascii=False, separators=(",", ":"))}
                            ],
                            "isError": True,
                        },
                    })
                    return
                else:
                    tool_args = raw_arguments

                tool_res = await self._dispatch_tool_call(tool_name.strip(), tool_args)
                is_error = (
                    tool_res.get("status") in ("invalid_argument", "rejected", "error", "not_found")
                    or tool_res.get("batch_status") == "rejected"
                )
                await self.send_message({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "content": [
                            {
                                "type": "text",
                                "text": json.dumps(tool_res, ensure_ascii=False, separators=(",", ":")),
                            }
                        ],
                        "isError": bool(is_error),
                    },
                })
            else:
                await self.send_message({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {
                        "code": -32601,
                        "message": f"Method not found: {method}",
                    },
                })
        except asyncio.CancelledError:
            await self.send_message({
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {"code": -32800, "message": "Request cancelled"},
            })
        except Exception as exc:
            log_err(f"Error handling {method}: {exc}")
            await self.send_message({
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {
                    "code": -32603,
                    "message": str(exc),
                },
            })

    async def _dispatch_tool_call(self, name: str, args: dict[str, Any]) -> dict[str, Any]:
        if name == "dsh_list_models":
            unk_err = _reject_unknown_keys(args, ALLOWED_LIST_MODELS_TOP_KEYS, "arguments")
            if unk_err:
                return {"status": "invalid_argument", "error": unk_err}
            force_refresh, b_err = _parse_strict_bool(args, "force_refresh", False)
            if b_err:
                return {"status": "invalid_argument", "error": b_err}
            catalog = await self.manager.list_models(force_refresh=force_refresh)
            return self.manager.format_list_models_rpc(catalog)

        if name == "dsh_validate_subagents":
            return await self.manager.validate_subagents(args)

        if name == "dsh_dispatch_subagents":
            return await self.manager.dispatch_subagents(args)

        if name == "dsh_wait_jobs":
            return await self.manager.wait_jobs(args)

        if name == "dsh_get_session_detail":
            unk_err = _reject_unknown_keys(args, ALLOWED_SESSION_DETAIL_TOP_KEYS, "arguments")
            if unk_err:
                return {"status": "invalid_argument", "error": unk_err}
            if "session_id" not in args:
                return {"status": "invalid_argument", "error": "Missing required field 'session_id'"}
            sid = args.get("session_id")
            if not _is_valid_session_id(sid):
                return {"status": "invalid_argument", "error": f"Invalid session_id format: {sid!r}"}
            include_thinking, b_err = _parse_strict_bool(args, "include_thinking", False)
            if b_err:
                return {"status": "invalid_argument", "error": b_err}
            return await self.manager.get_session_detail(session_id=sid, include_thinking=include_thinking)

        raise ValueError(f"Unknown tool: {name}")

    async def _dispatch_parsed_rpc(self, msg: Any) -> None:
        if not isinstance(msg, dict):
            await self.send_message({
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": -32600, "message": "Invalid Request: message must be a JSON object"},
            })
            return

        req_id = msg.get("id")
        if req_id is not None:
            if not _is_valid_req_id(req_id):
                await self.send_message({
                    "jsonrpc": "2.0",
                    "id": None,
                    "error": {"code": -32600, "message": "Invalid Request: unhashable or invalid id type"},
                })
                return
            existing = self._active_rpc_tasks.get(req_id)
            if existing is not None and not existing.done():
                await self.send_message({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {
                        "code": -32600,
                        "message": f"Invalid Request: duplicate in-flight request id {req_id!r}",
                    },
                })
                return

        task = asyncio.create_task(self.handle_rpc_message(msg))
        if req_id is not None:
            self._active_rpc_tasks[req_id] = task

            def _cleanup(done_t: asyncio.Task[None], rid: Any = req_id) -> None:
                if self._active_rpc_tasks.get(rid) is done_t:
                    self._active_rpc_tasks.pop(rid, None)

            task.add_done_callback(_cleanup)

    async def serve_stdio(self) -> None:
        self.manager.cleanup_orphans_on_startup()

        loop = asyncio.get_running_loop()
        reader = asyncio.StreamReader(limit=STREAM_LIMIT)
        protocol = asyncio.StreamReaderProtocol(reader)
        await loop.connect_read_pipe(lambda: protocol, sys.stdin)

        while True:
            try:
                line = await reader.readline()
            except asyncio.LimitOverrunError as exc:
                log_err(f"Stdio frame header/line exceeded limit ({exc}); closing stdio loop")
                break

            if not line:
                break

            try:
                line_str = line.decode("utf-8", errors="strict").strip()
            except UnicodeDecodeError as exc:
                log_err(f"Invalid UTF-8 line on stdin: {exc}")
                await self.send_message({
                    "jsonrpc": "2.0",
                    "id": None,
                    "error": {"code": -32700, "message": f"Parse error: invalid UTF-8 ({exc})"},
                })
                continue

            if not line_str:
                continue

            if line_str.lower().startswith("content-length:"):
                self._use_content_length = True
                raw_len = line_str.split(":", 1)[1].strip()
                try:
                    length = int(raw_len)
                except ValueError:
                    log_err(f"Invalid Content-Length value: {raw_len!r}; closing stdio loop")
                    break
                if length <= 0 or length > STREAM_LIMIT:
                    log_err(f"Out-of-range Content-Length {length}; closing stdio loop")
                    break

                header_lines = 1
                header_bytes = len(line)
                header_ok = False
                while True:
                    if header_lines >= MAX_HEADER_LINES or header_bytes >= MAX_HEADER_BYTES:
                        log_err("Header block exceeded line or byte cap; closing stdio loop")
                        break
                    try:
                        hdr = await reader.readline()
                    except asyncio.LimitOverrunError as exc:
                        log_err(f"Header line exceeded limit ({exc}); closing stdio loop")
                        break
                    if not hdr:
                        log_err("Unexpected EOF inside Content-Length headers; closing stdio loop")
                        break
                    header_lines += 1
                    header_bytes += len(hdr)
                    if hdr in (b"\r\n", b"\n"):
                        header_ok = True
                        break

                if not header_ok:
                    break

                try:
                    body = await reader.readexactly(length)
                except asyncio.IncompleteReadError as exc:
                    log_err(f"Truncated Content-Length frame ({exc}); closing stdio loop")
                    break

                try:
                    body_str = body.decode("utf-8", errors="strict")
                    msg = json.loads(body_str, parse_constant=_reject_nonstandard_json)
                except Exception as exc:
                    log_err(f"Invalid JSON/UTF-8 in Content-Length frame: {exc}")
                    await self.send_message({
                        "jsonrpc": "2.0",
                        "id": None,
                        "error": {"code": -32700, "message": f"Parse error: {exc}"},
                    })
                    continue
            else:
                try:
                    msg = json.loads(line_str, parse_constant=_reject_nonstandard_json)
                except Exception as exc:
                    log_err(f"Invalid JSON line on stdin: {exc}")
                    await self.send_message({
                        "jsonrpc": "2.0",
                        "id": None,
                        "error": {"code": -32700, "message": f"Parse error: {exc}"},
                    })
                    continue

            await self._dispatch_parsed_rpc(msg)

        if self._active_rpc_tasks:
            for t in list(self._active_rpc_tasks.values()):
                t.cancel()
            await asyncio.gather(*self._active_rpc_tasks.values(), return_exceptions=True)


def main() -> None:
    manager = DshSubagentManager()

    def _sig_handler(signum: int, _frame: Any) -> None:
        log_err(f"Received signal {signum}, cleaning up active DSH process groups...")
        manager.shutdown_all_sync()
        sys.exit(0)

    signal.signal(signal.SIGTERM, _sig_handler)
    signal.signal(signal.SIGINT, _sig_handler)

    server = DshMcpStdioServer(manager)
    try:
        asyncio.run(server.serve_stdio())
    except KeyboardInterrupt:
        pass
    finally:
        manager.shutdown_all_sync()


if __name__ == "__main__":
    main()
