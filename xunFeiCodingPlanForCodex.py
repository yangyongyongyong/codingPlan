#!/usr/bin/env python3
from __future__ import annotations

import asyncio
import base64
import ipaddress
import json
import os
import sqlite3
import time
import uuid
import zlib
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime
from threading import Lock
from typing import Any, AsyncGenerator, Iterable
from urllib.parse import urljoin

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse


DEFAULT_HOST = os.getenv("XUNFEI_PROXY_HOST", "0.0.0.0")
DEFAULT_PORT = int(os.getenv("XUNFEI_PROXY_PORT", "8787"))
LOG_ENABLED = os.getenv("XUNFEI_PROXY_LOG_ENABLED", "1") not in {"0", "false", "False"}
DB_PATH = os.getenv(
    "XUNFEI_PROXY_DB_PATH",
    "/Users/thomas990p/codingPlan/xunFeiCodingPlanForCodex.sqlite3",
)
UPSTREAM_API_KEY = os.getenv("xunfei_api_key", "").strip()
UPSTREAM_MODEL = os.getenv("xunfei_modelid", "astron-code-latest").strip() or "astron-code-latest"
UPSTREAM_BASE_URL = os.getenv(
    "xunfei_openai_url",
    "https://maas-coding-api.cn-huabei-1.xf-yun.com/v2",
).rstrip("/")
UPSTREAM_TIMEOUT = float(os.getenv("XUNFEI_PROXY_TIMEOUT_SECONDS", "600"))
EXPOSED_MODEL_ID = "astron-code-latest"
VALID_REASONING_EFFORTS = {"low", "medium", "high"}
# 讯飞API支持 tools 参数的模型
TOOLS_SUPPORTED_MODELS = {
    "deepseek-v3",
    "deepseek-v3.2",
    "glm-4",
    "glm-4.7",
}
VALID_TOOL_CHOICES = {"auto", "none", "required"}


def log(message: str, **fields: Any) -> None:
    if not LOG_ENABLED:
        return
    if fields:
        suffix = " ".join(f"{key}={json.dumps(value, ensure_ascii=False)}" for key, value in fields.items())
        print(f"[xunfei-codex-proxy] {message} {suffix}", flush=True)
    else:
        print(f"[xunfei-codex-proxy] {message}", flush=True)


def now_ts() -> int:
    return int(time.time())


def today_str() -> str:
    return datetime.now().strftime("%Y-%m-%d")


def gen_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex}"


def coerce_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def parse_json_or_empty(value: str | None, fallback: Any) -> Any:
    if not value:
        return fallback
    try:
        return json.loads(value)
    except json.JSONDecodeError:
        return fallback


def normalize_bool(value: Any) -> bool | None:
    if isinstance(value, bool):
        return value
    return None


def ensure_env() -> None:
    if not UPSTREAM_API_KEY:
        raise RuntimeError("Missing xunfei_api_key")


def is_private_source(host: str | None) -> bool:
    if not host:
        return False
    try:
        ip = ipaddress.ip_address(host)
        return ip.is_loopback or ip.is_private
    except ValueError:
        return host in {"localhost"}


class DB:
    def __init__(self, path: str) -> None:
        self.path = path
        self.lock = Lock()
        self._init()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        return conn

    def _init(self) -> None:
        with self.lock:
            conn = self._connect()
            try:
                conn.executescript(
                    """
                    CREATE TABLE IF NOT EXISTS responses (
                        response_id TEXT PRIMARY KEY,
                        endpoint TEXT NOT NULL,
                        status TEXT NOT NULL,
                        stream INTEGER NOT NULL,
                        response_json TEXT NOT NULL,
                        input_items_json TEXT NOT NULL,
                        created_at INTEGER NOT NULL,
                        completed_at INTEGER
                    );

                    CREATE TABLE IF NOT EXISTS response_input_items (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        response_id TEXT NOT NULL,
                        item_index INTEGER NOT NULL,
                        item_json TEXT NOT NULL,
                        created_at INTEGER NOT NULL
                    );

                    CREATE TABLE IF NOT EXISTS usage_log (
                        id INTEGER NOT NULL,
                        dt TEXT NOT NULL,
                        api_request_num_today INTEGER NOT NULL DEFAULT 0,
                        call_total_today INTEGER NOT NULL DEFAULT 0,
                        total_input_token INTEGER NOT NULL DEFAULT 0,
                        total_input_token_cached INTEGER NOT NULL DEFAULT 0,
                        total_output_token INTEGER NOT NULL DEFAULT 0,
                        PRIMARY KEY (id, dt)
                    );
                    """
                )
                conn.commit()
            finally:
                conn.close()

    def save_response(
        self,
        response_id: str,
        endpoint: str,
        status: str,
        stream: bool,
        response_json: dict[str, Any],
        input_items: list[dict[str, Any]],
        completed: bool,
    ) -> None:
        created_at = response_json.get("created_at", now_ts())
        completed_at = now_ts() if completed else None
        with self.lock:
            conn = self._connect()
            try:
                conn.execute(
                    """
                    INSERT INTO responses(response_id, endpoint, status, stream, response_json, input_items_json, created_at, completed_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(response_id) DO UPDATE SET
                        status=excluded.status,
                        stream=excluded.stream,
                        response_json=excluded.response_json,
                        input_items_json=excluded.input_items_json,
                        completed_at=excluded.completed_at
                    """,
                    (
                        response_id,
                        endpoint,
                        status,
                        1 if stream else 0,
                        coerce_json(response_json),
                        coerce_json(input_items),
                        created_at,
                        completed_at,
                    ),
                )
                conn.execute("DELETE FROM response_input_items WHERE response_id = ?", (response_id,))
                for idx, item in enumerate(input_items):
                    conn.execute(
                        """
                        INSERT INTO response_input_items(response_id, item_index, item_json, created_at)
                        VALUES (?, ?, ?, ?)
                        """,
                        (response_id, idx, coerce_json(item), now_ts()),
                    )
                conn.commit()
            finally:
                conn.close()

    def get_response(self, response_id: str) -> dict[str, Any] | None:
        with self.lock:
            conn = self._connect()
            try:
                row = conn.execute(
                    "SELECT response_json FROM responses WHERE response_id = ?",
                    (response_id,),
                ).fetchone()
                return parse_json_or_empty(row["response_json"], None) if row else None
            finally:
                conn.close()

    def get_response_inputs(self, response_id: str) -> list[dict[str, Any]]:
        with self.lock:
            conn = self._connect()
            try:
                rows = conn.execute(
                    """
                    SELECT item_json
                    FROM response_input_items
                    WHERE response_id = ?
                    ORDER BY item_index ASC
                    """,
                    (response_id,),
                ).fetchall()
                return [parse_json_or_empty(row["item_json"], {}) for row in rows]
            finally:
                conn.close()

    def record_usage(
        self,
        endpoint: str,
        response_id: str,
        status_code: int,
        usage: dict[str, Any],
    ) -> dict[str, int | str]:
        dt = today_str()
        input_tokens = int(usage.get("input_tokens", 0) or 0)
        cached_tokens = int((usage.get("input_tokens_details") or {}).get("cached_tokens", 0) or 0)
        output_tokens = int(usage.get("output_tokens", 0) or 0)
        with self.lock:
            conn = self._connect()
            try:
                # 尝试插入，如果存在则累加更新
                conn.execute(
                    """
                    INSERT INTO usage_log(id, dt, api_request_num_today, call_total_today, total_input_token, total_input_token_cached, total_output_token)
                    VALUES (1, ?, 1, 1, ?, ?, ?)
                    ON CONFLICT(id, dt) DO UPDATE SET
                        api_request_num_today = api_request_num_today + 1,
                        call_total_today = call_total_today + 1,
                        total_input_token = total_input_token + ?,
                        total_input_token_cached = total_input_token_cached + ?,
                        total_output_token = total_output_token + ?
                    """,
                    (dt, input_tokens, cached_tokens, output_tokens, input_tokens, cached_tokens, output_tokens),
                )
                row = conn.execute(
                    "SELECT * FROM usage_log WHERE id = 1 AND dt = ?",
                    (dt,),
                ).fetchone()
                conn.commit()
                return {
                    "dt": dt,
                    "api_request_num_today": row["api_request_num_today"],
                    "call_total_today": row["call_total_today"],
                    "total_input_token": row["total_input_token"],
                    "total_input_token_cached": row["total_input_token_cached"],
                    "total_output_token": row["total_output_token"],
                }
            finally:
                conn.close()


db = DB(DB_PATH)
active_cancellations: dict[str, asyncio.Event] = {}


@dataclass
class ResponseContext:
    response_id: str
    requested_model: str
    upstream_model: str
    input_items: list[dict[str, Any]]
    tools: list[dict[str, Any]]
    extra_body: dict[str, Any]
    extra_headers: dict[str, Any]
    stream: bool
    endpoint: str


class UpstreamClient:
    def __init__(self) -> None:
        ensure_env()
        self.client = httpx.AsyncClient(timeout=UPSTREAM_TIMEOUT)

    async def close(self) -> None:
        await self.client.aclose()

    async def chat_completion(
        self,
        payload: dict[str, Any],
        stream: bool,
    ) -> httpx.Response:
        extra_body = payload.pop("extra_body", {})
        extra_headers = payload.pop("extra_headers", {})
        headers = {
            "Authorization": f"Bearer {UPSTREAM_API_KEY}",
            "Content-Type": "application/json",
        }
        if isinstance(extra_headers, dict):
            for key, value in extra_headers.items():
                if value is not None:
                    headers[str(key)] = str(value)
        url = urljoin(f"{UPSTREAM_BASE_URL}/", "chat/completions")
        outbound_json = {**payload, "stream": stream}
        if isinstance(extra_body, dict):
            outbound_json.update({key: value for key, value in extra_body.items() if value is not None})
        return await self.client.post(url, headers=headers, json=outbound_json)

    async def chat_completion_stream(
        self,
        payload: dict[str, Any],
    ) -> httpx.Response:
        extra_body = payload.pop("extra_body", {})
        extra_headers = payload.pop("extra_headers", {})
        headers = {
            "Authorization": f"Bearer {UPSTREAM_API_KEY}",
            "Content-Type": "application/json",
        }
        if isinstance(extra_headers, dict):
            for key, value in extra_headers.items():
                if value is not None:
                    headers[str(key)] = str(value)
        url = urljoin(f"{UPSTREAM_BASE_URL}/", "chat/completions")
        outbound_json = {**payload, "stream": True}
        if isinstance(extra_body, dict):
            outbound_json.update({key: value for key, value in extra_body.items() if value is not None})
        # 确保流式响应返回 usage 统计信息
        stream_options = outbound_json.get("stream_options") or {}
        if not isinstance(stream_options, dict):
            stream_options = {}
        stream_options.setdefault("include_usage", True)
        outbound_json["stream_options"] = stream_options
        request = self.client.build_request("POST", url, headers=headers, json=outbound_json)
        return await self.client.send(request, stream=True)


upstream: UpstreamClient | None = None


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncGenerator[None, None]:
    global upstream
    ensure_env()
    upstream = UpstreamClient()
    log("service_started", db_path=DB_PATH, upstream=UPSTREAM_BASE_URL, model=UPSTREAM_MODEL)
    try:
        yield
    finally:
        if upstream is not None:
            await upstream.close()
        upstream = None


app = FastAPI(title="Xunfei Coding Plan for Codex", lifespan=lifespan)


@app.middleware("http")
async def private_network_only(request: Request, call_next):
    host = request.client.host if request.client else None
    if not is_private_source(host):
        return JSONResponse(
            status_code=403,
            content={"error": {"message": "Only local and private-network clients are allowed.", "type": "forbidden"}},
        )
    return await call_next(request)


def resolve_model(requested_model: str | None) -> tuple[str, str]:
    _ = requested_model
    return EXPOSED_MODEL_ID, EXPOSED_MODEL_ID


def normalize_text_content(content: Any) -> str:
    if isinstance(content, str):
        return content
    if not isinstance(content, list):
        return ""
    texts: list[str] = []
    for item in content:
        item_type = item.get("type")
        if item_type in {"input_text", "output_text", "text", "summary_text"}:
            texts.append(item.get("text", ""))
        elif item_type == "refusal":
            texts.append(item.get("refusal", ""))
    return "".join(texts)


def encode_compaction(items: list[dict[str, Any]]) -> str:
    payload = {"items": items, "v": 1, "ts": now_ts()}
    raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    return base64.urlsafe_b64encode(zlib.compress(raw)).decode("ascii")


def decode_compaction(token: str) -> list[dict[str, Any]]:
    raw = zlib.decompress(base64.urlsafe_b64decode(token.encode("ascii")))
    data = json.loads(raw.decode("utf-8"))
    return data.get("items", [])


def expand_input_items(items: Any) -> list[dict[str, Any]]:
    if isinstance(items, str):
        return [{"type": "message", "role": "user", "content": [{"type": "input_text", "text": items}]}]
    if not isinstance(items, list):
        return []
    expanded: list[dict[str, Any]] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        if item.get("type") == "compaction" and item.get("encrypted_content"):
            expanded.extend(decode_compaction(item["encrypted_content"]))
        else:
            expanded.append(item)
    return expanded


def response_item_to_chat_messages(item: dict[str, Any]) -> list[dict[str, Any]]:
    item_type = item.get("type", "message")
    if item_type == "message":
        role = item.get("role", "user")
        content = normalize_text_content(item.get("content"))
        if not content and role != "assistant":
            return []
        return [{"role": role, "content": content}]

    if item_type in {"function_call_output", "custom_tool_call_output"}:
        output = item.get("output", "")
        if isinstance(output, list):
            output = normalize_text_content(output)
        return [
            {
                "role": "tool",
                "tool_call_id": item.get("call_id", item.get("id", gen_id("call"))),
                "content": output or "",
            }
        ]

    if item_type in {"function_call", "custom_tool_call"}:
        return [
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {
                        "id": item.get("call_id", item.get("id", gen_id("call"))),
                        "type": "function",
                        "function": {
                            "name": item.get("name", "tool"),
                            "arguments": item.get("arguments") or item.get("input") or "{}",
                        },
                    }
                ],
            }
        ]

    return []


def collect_xfyun_extra_body(payload: dict[str, Any]) -> dict[str, Any]:
    extra_body: dict[str, Any] = {}

    reasoning_effort = payload.get("reasoning_effort")
    if reasoning_effort is None:
        reasoning_effort = payload.get("model_reasoning_effort")
    if reasoning_effort is not None:
        if reasoning_effort in VALID_REASONING_EFFORTS:
            extra_body["reasoning_effort"] = reasoning_effort
        else:
            log("invalid_reasoning_effort_ignored", reasoning_effort=reasoning_effort)

    enable_thinking = normalize_bool(payload.get("enable_thinking"))
    if enable_thinking is not None:
        extra_body["enable_thinking"] = enable_thinking

    search_disable = normalize_bool(payload.get("search_disable"))
    if search_disable is not None:
        extra_body["search_disable"] = search_disable

    show_ref_label = normalize_bool(payload.get("show_ref_label"))
    if show_ref_label is not None:
        extra_body["show_ref_label"] = show_ref_label

    if payload.get("response_format") is not None:
        extra_body["response_format"] = payload["response_format"]

    return extra_body


def collect_xfyun_extra_headers(payload: dict[str, Any]) -> dict[str, Any]:
    extra_headers: dict[str, Any] = {}
    if payload.get("lora_id") is not None:
        extra_headers["lora_id"] = payload["lora_id"]
    return extra_headers


def build_chat_payload(payload: dict[str, Any], input_items: list[dict[str, Any]], upstream_model: str) -> dict[str, Any]:
    messages: list[dict[str, Any]] = []
    instructions = payload.get("instructions")
    if instructions:
        messages.append({"role": "system", "content": instructions})
    for item in input_items:
        messages.extend(response_item_to_chat_messages(item))
    chat_payload: dict[str, Any] = {
        "model": upstream_model,
        "messages": messages,
    }
    if payload.get("tools"):
        # 检查模型是否支持 tools 参数
        model_lower = upstream_model.lower()
        supports_tools = any(m in model_lower for m in TOOLS_SUPPORTED_MODELS)
        if supports_tools:
            # 讯飞API只支持 type: "function" 的工具
            filtered_tools = [t for t in payload["tools"] if t.get("type") == "function"]
            if filtered_tools:
                chat_payload["tools"] = filtered_tools
                tool_choice = payload.get("tool_choice")
                if tool_choice is not None:
                    # 讯飞只支持 auto, none, required
                    if isinstance(tool_choice, str) and tool_choice in VALID_TOOL_CHOICES:
                        chat_payload["tool_choice"] = tool_choice
                    elif tool_choice not in VALID_TOOL_CHOICES:
                        log("invalid_tool_choice_ignored", tool_choice=tool_choice)
        else:
            log("tools_not_supported_by_model", model=upstream_model)
    for passthrough_key in (
        "temperature",
        "top_p",
        "max_output_tokens",
        "max_tokens",
        "presence_penalty",
        "frequency_penalty",
        "parallel_tool_calls",
        "metadata",
    ):
        if payload.get(passthrough_key) is not None:
            chat_payload[passthrough_key] = payload[passthrough_key]
    if chat_payload.get("max_output_tokens") is not None and chat_payload.get("max_tokens") is None:
        chat_payload["max_tokens"] = chat_payload.pop("max_output_tokens")
    # stream_options 放在主参数位置，确保流式响应返回 usage
    if payload.get("stream_options") is not None:
        chat_payload["stream_options"] = payload["stream_options"]
    extra_body = collect_xfyun_extra_body(payload)
    if extra_body:
        chat_payload["extra_body"] = extra_body
    extra_headers = collect_xfyun_extra_headers(payload)
    if extra_headers:
        chat_payload["extra_headers"] = extra_headers
    return chat_payload


def usage_from_chat_usage(chat_usage: dict[str, Any] | None) -> dict[str, Any]:
    chat_usage = chat_usage or {}
    prompt_details = chat_usage.get("prompt_tokens_details") or {}
    completion_details = chat_usage.get("completion_tokens_details") or {}
    input_tokens = int(chat_usage.get("prompt_tokens", 0) or 0)
    cached_tokens = int(prompt_details.get("cached_tokens", 0) or 0)
    output_tokens = int(chat_usage.get("completion_tokens", 0) or 0)
    reasoning_tokens = int(completion_details.get("reasoning_tokens", 0) or 0)
    return {
        "input_tokens": input_tokens,
        "input_tokens_details": {"cached_tokens": cached_tokens},
        "output_tokens": output_tokens,
        "output_tokens_details": {"reasoning_tokens": reasoning_tokens},
        "total_tokens": int(chat_usage.get("total_tokens", input_tokens + output_tokens) or 0),
    }


def build_response_output_from_chat_message(message: dict[str, Any]) -> list[dict[str, Any]]:
    output: list[dict[str, Any]] = []
    tool_calls = message.get("tool_calls") or []
    for tool_call in tool_calls:
        output.append(
            {
                "id": gen_id("fc"),
                "type": "function_call",
                "call_id": tool_call.get("id", gen_id("call")),
                "name": ((tool_call.get("function") or {}).get("name") or "tool"),
                "arguments": ((tool_call.get("function") or {}).get("arguments") or "{}"),
                "status": "completed",
            }
        )
    content = message.get("content")
    if isinstance(content, list):
        text = normalize_text_content(content)
    else:
        text = content or ""
    if text or not output:
        output.append(
            {
                "id": gen_id("msg"),
                "type": "message",
                "status": "completed",
                "role": "assistant",
                "content": [{"type": "output_text", "text": text or "", "annotations": []}],
            }
        )
    return output


def build_response_object(
    ctx: ResponseContext,
    response_id: str,
    message: dict[str, Any],
    usage: dict[str, Any],
    status: str = "completed",
    metadata: dict[str, Any] | None = None,
) -> dict[str, Any]:
    effective_metadata = dict(metadata or {})
    if ctx.extra_body:
        effective_metadata.setdefault("xfyun_extra_body", ctx.extra_body)
    if ctx.extra_headers:
        effective_metadata.setdefault("xfyun_extra_headers", ctx.extra_headers)
    return {
        "id": response_id,
        "object": "response",
        "created_at": now_ts(),
        "status": status,
        "model": ctx.requested_model,
        "output": build_response_output_from_chat_message(message),
        "tools": ctx.tools,
        "usage": usage,
        "metadata": effective_metadata,
    }


def sse_encode(event: dict[str, Any]) -> bytes:
    return f"data: {json.dumps(event, ensure_ascii=False)}\n\n".encode("utf-8")


def extract_output_text(response_obj: dict[str, Any]) -> str:
    texts: list[str] = []
    for item in response_obj.get("output", []):
        if item.get("type") != "message":
            continue
        for part in item.get("content", []):
            if part.get("type") == "output_text":
                texts.append(part.get("text", ""))
    return "".join(texts)


def build_context(endpoint: str, payload: dict[str, Any]) -> ResponseContext:
    requested_model, upstream_model = resolve_model(payload.get("model"))
    input_items = expand_input_items(payload.get("input"))
    extra_body = collect_xfyun_extra_body(payload)
    extra_headers = collect_xfyun_extra_headers(payload)
    return ResponseContext(
        response_id=gen_id("resp"),
        requested_model=requested_model,
        upstream_model=upstream_model,
        input_items=input_items,
        tools=payload.get("tools") or [],
        extra_body=extra_body,
        extra_headers=extra_headers,
        stream=bool(payload.get("stream")),
        endpoint=endpoint,
    )


async def run_responses_once(payload: dict[str, Any], ctx: ResponseContext) -> dict[str, Any]:
    if upstream is None:
        raise HTTPException(status_code=500, detail="Upstream client is not ready.")
    chat_payload = build_chat_payload(payload, ctx.input_items, ctx.upstream_model)
    response = await upstream.chat_completion(chat_payload, stream=False)
    if response.status_code >= 400:
        raise HTTPException(status_code=response.status_code, detail=response.text)
    data = response.json()
    choice = (data.get("choices") or [{}])[0]
    message = choice.get("message") or {}
    usage = usage_from_chat_usage(data.get("usage"))
    response_obj = build_response_object(ctx, ctx.response_id, message, usage, metadata={"upstream_object": data.get("object")})
    db.save_response(ctx.response_id, ctx.endpoint, "completed", False, response_obj, ctx.input_items, completed=True)
    usage_stats = db.record_usage(ctx.endpoint, ctx.response_id, response.status_code, usage)
    log(
        "request_completed",
        endpoint=ctx.endpoint,
        response_id=ctx.response_id,
        status_code=response.status_code,
        dt=usage_stats["dt"],
        api_request_num_today=usage_stats["api_request_num_today"],
        call_total_today=usage_stats["call_total_today"],
        total_input_token=usage_stats["total_input_token"],
        total_input_token_cached=usage_stats["total_input_token_cached"],
        total_output_token=usage_stats["total_output_token"],
    )
    return response_obj


async def stream_responses(payload: dict[str, Any], ctx: ResponseContext) -> AsyncGenerator[bytes, None]:
    if upstream is None:
        raise HTTPException(status_code=500, detail="Upstream client is not ready.")
    cancel_event = asyncio.Event()
    active_cancellations[ctx.response_id] = cancel_event
    chat_payload = build_chat_payload(payload, ctx.input_items, ctx.upstream_model)
    upstream_response = await upstream.chat_completion_stream(chat_payload)
    if upstream_response.status_code >= 400:
        body = await upstream_response.aread()
        active_cancellations.pop(ctx.response_id, None)
        raise HTTPException(status_code=upstream_response.status_code, detail=body.decode("utf-8", errors="ignore"))

    message_item_id = gen_id("msg")
    function_items: dict[int, dict[str, Any]] = {}
    text_chunks: list[str] = []
    final_usage: dict[str, Any] = {}
    final_message: dict[str, Any] = {"content": "", "tool_calls": []}
    created_event = {
        "type": "response.created",
        "response": {
            "id": ctx.response_id,
            "object": "response",
            "created_at": now_ts(),
            "status": "in_progress",
            "model": ctx.requested_model,
            "output": [],
            "tools": ctx.tools,
            "usage": None,
            "metadata": {},
        },
    }
    yield sse_encode(created_event)
    yield sse_encode(
        {
            "type": "response.output_item.added",
            "output_index": 0,
            "item": {
                "id": message_item_id,
                "type": "message",
                "status": "in_progress",
                "role": "assistant",
                "content": [{"type": "output_text", "text": "", "annotations": []}],
            },
        }
    )

    try:
        async for raw_line in upstream_response.aiter_lines():
            if cancel_event.is_set():
                break
            if not raw_line or not raw_line.startswith("data:"):
                continue
            chunk_text = raw_line[5:].strip()
            if chunk_text == "[DONE]":
                break
            try:
                chunk = json.loads(chunk_text)
            except json.JSONDecodeError:
                continue
            choices = chunk.get("choices") or []
            if not choices:
                continue
            delta = choices[0].get("delta") or {}
            if delta.get("content"):
                text = delta["content"]
                text_chunks.append(text)
                yield sse_encode(
                    {
                        "type": "response.output_text.delta",
                        "item_id": message_item_id,
                        "output_index": 0,
                        "content_index": 0,
                        "delta": text,
                    }
                )
            tool_calls = delta.get("tool_calls") or []
            for tool_call in tool_calls:
                idx = int(tool_call.get("index", 0))
                current = function_items.setdefault(
                    idx,
                    {
                        "id": gen_id("fc"),
                        "type": "function_call",
                        "call_id": gen_id("call"),
                        "name": "",
                        "arguments": "",
                        "status": "in_progress",
                    },
                )
                if tool_call.get("id"):
                    current["call_id"] = tool_call["id"]
                fn = tool_call.get("function") or {}
                if fn.get("name"):
                    current["name"] = fn["name"]
                if fn.get("arguments"):
                    current["arguments"] += fn["arguments"]
            if chunk.get("usage"):
                final_usage = usage_from_chat_usage(chunk["usage"])

        text_done = "".join(text_chunks)
        final_message["content"] = text_done
        final_message["tool_calls"] = [
            {
                "id": item["call_id"],
                "type": "function",
                "function": {"name": item["name"], "arguments": item["arguments"]},
            }
            for item in function_items.values()
        ]
        yield sse_encode(
            {
                "type": "response.output_text.done",
                "item_id": message_item_id,
                "output_index": 0,
                "content_index": 0,
                "text": text_done,
            }
        )
        yield sse_encode(
            {
                "type": "response.output_item.done",
                "output_index": 0,
                "item": {
                    "id": message_item_id,
                    "type": "message",
                    "status": "completed",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": text_done, "annotations": []}],
                },
            }
        )
        output_index = 1
        for item in function_items.values():
            completed_item = {**item, "status": "completed"}
            yield sse_encode({"type": "response.output_item.added", "output_index": output_index, "item": completed_item})
            yield sse_encode({"type": "response.output_item.done", "output_index": output_index, "item": completed_item})
            output_index += 1

        if not final_usage:
            final_usage = {
                "input_tokens": 0,
                "input_tokens_details": {"cached_tokens": 0},
                "output_tokens": 0,
                "output_tokens_details": {"reasoning_tokens": 0},
                "total_tokens": 0,
            }
        response_obj = build_response_object(ctx, ctx.response_id, final_message, final_usage, status="completed")
        db.save_response(ctx.response_id, ctx.endpoint, "completed", True, response_obj, ctx.input_items, completed=True)
        usage_stats = db.record_usage(ctx.endpoint, ctx.response_id, upstream_response.status_code, final_usage)
        log(
            "stream_completed",
            endpoint=ctx.endpoint,
            response_id=ctx.response_id,
            status_code=upstream_response.status_code,
            dt=usage_stats["dt"],
            api_request_num_today=usage_stats["api_request_num_today"],
            call_total_today=usage_stats["call_total_today"],
            total_input_token=usage_stats["total_input_token"],
            total_input_token_cached=usage_stats["total_input_token_cached"],
            total_output_token=usage_stats["total_output_token"],
        )
        yield sse_encode({"type": "response.completed", "response": response_obj})
        yield b"data: [DONE]\n\n"
    finally:
        active_cancellations.pop(ctx.response_id, None)
        await upstream_response.aclose()


def response_to_chat_object(response_obj: dict[str, Any], requested_model: str) -> dict[str, Any]:
    assistant_text = extract_output_text(response_obj)
    tool_calls = []
    for item in response_obj.get("output", []):
        if item.get("type") == "function_call":
            tool_calls.append(
                {
                    "id": item.get("call_id", item.get("id")),
                    "type": "function",
                    "function": {
                        "name": item.get("name", "tool"),
                        "arguments": item.get("arguments", "{}"),
                    },
                }
            )
    message = {"role": "assistant", "content": assistant_text}
    if tool_calls:
        message["tool_calls"] = tool_calls
    usage = response_obj.get("usage") or {}
    return {
        "id": response_obj["id"],
        "object": "chat.completion",
        "created": response_obj["created_at"],
        "model": requested_model,
        "choices": [{"index": 0, "message": message, "finish_reason": "stop"}],
        "usage": {
            "prompt_tokens": usage.get("input_tokens", 0),
            "completion_tokens": usage.get("output_tokens", 0),
            "total_tokens": usage.get("total_tokens", 0),
            "prompt_tokens_details": {"cached_tokens": (usage.get("input_tokens_details") or {}).get("cached_tokens", 0)},
            "completion_tokens_details": {"reasoning_tokens": (usage.get("output_tokens_details") or {}).get("reasoning_tokens", 0)},
        },
    }


async def stream_chat_from_responses(payload: dict[str, Any], ctx: ResponseContext) -> AsyncGenerator[bytes, None]:
    async for chunk in stream_responses(payload, ctx):
        if chunk == b"data: [DONE]\n\n":
            yield chunk
            continue
        line = chunk.decode("utf-8")
        if not line.startswith("data: "):
            continue
        event = json.loads(line[6:])
        event_type = event.get("type")
        if event_type == "response.output_text.delta":
            completion_chunk = {
                "id": ctx.response_id,
                "object": "chat.completion.chunk",
                "created": now_ts(),
                "model": ctx.requested_model,
                "choices": [{"index": 0, "delta": {"content": event.get("delta", "")}, "finish_reason": None}],
            }
            yield sse_encode(completion_chunk)
        elif event_type == "response.completed":
            finish_chunk = {
                "id": ctx.response_id,
                "object": "chat.completion.chunk",
                "created": now_ts(),
                "model": ctx.requested_model,
                "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
            }
            yield sse_encode(finish_chunk)


def completion_to_responses_payload(payload: dict[str, Any]) -> dict[str, Any]:
    prompt = payload.get("prompt", "")
    responses_payload = {
        "model": payload.get("model") or UPSTREAM_MODEL,
        "stream": bool(payload.get("stream")),
        "input": [{"type": "message", "role": "user", "content": [{"type": "input_text", "text": prompt}]}],
        "max_output_tokens": payload.get("max_tokens"),
        "temperature": payload.get("temperature"),
        "top_p": payload.get("top_p"),
        "metadata": payload.get("metadata"),
    }
    for key in (
        "model_reasoning_effort",
        "reasoning_effort",
        "enable_thinking",
        "search_disable",
        "show_ref_label",
        "response_format",
        "stream_options",
        "lora_id",
    ):
        if payload.get(key) is not None:
            responses_payload[key] = payload[key]
    return responses_payload


def chat_to_responses_payload(payload: dict[str, Any]) -> dict[str, Any]:
    input_items = []
    for message in payload.get("messages") or []:
        role = message.get("role", "user")
        content = message.get("content", "")
        if role == "tool":
            input_items.append(
                {
                    "type": "function_call_output",
                    "call_id": message.get("tool_call_id", gen_id("call")),
                    "output": content if isinstance(content, str) else normalize_text_content(content),
                }
            )
            continue
        item = {"type": "message", "role": role, "content": []}
        if isinstance(content, str):
            item["content"] = [{"type": "input_text" if role != "assistant" else "output_text", "text": content}]
        else:
            item["content"] = content
        tool_calls = message.get("tool_calls") or []
        input_items.append(item)
        for tool_call in tool_calls:
            input_items.append(
                {
                    "type": "function_call",
                    "call_id": tool_call.get("id", gen_id("call")),
                    "name": ((tool_call.get("function") or {}).get("name") or "tool"),
                    "arguments": ((tool_call.get("function") or {}).get("arguments") or "{}"),
                }
            )
    responses_payload = {
        "model": payload.get("model") or UPSTREAM_MODEL,
        "stream": bool(payload.get("stream")),
        "input": input_items,
        "tools": payload.get("tools") or [],
        "tool_choice": payload.get("tool_choice"),
        "temperature": payload.get("temperature"),
        "top_p": payload.get("top_p"),
        "metadata": payload.get("metadata"),
        "max_output_tokens": payload.get("max_tokens"),
    }
    for key in (
        "model_reasoning_effort",
        "reasoning_effort",
        "enable_thinking",
        "search_disable",
        "show_ref_label",
        "response_format",
        "stream_options",
        "lora_id",
    ):
        if payload.get(key) is not None:
            responses_payload[key] = payload[key]
    return responses_payload


@app.get("/health")
async def health() -> dict[str, Any]:
    return {"ok": True, "upstream": UPSTREAM_BASE_URL, "model": UPSTREAM_MODEL}


@app.get("/v1/models")
async def list_models() -> dict[str, Any]:
    return {
        "object": "list",
        "data": [
            {
                "id": EXPOSED_MODEL_ID,
                "object": "model",
                "created": 0,
                "owned_by": "xunfei-proxy",
            }
        ],
    }


@app.post("/v1/responses")
async def create_response(request: Request) -> Response:
    payload = await request.json()
    ctx = build_context("/v1/responses", payload)
    if ctx.stream:
        return StreamingResponse(stream_responses(payload, ctx), media_type="text/event-stream")
    response_obj = await run_responses_once(payload, ctx)
    return JSONResponse(content=response_obj)


@app.post("/v1/responses/compact")
async def compact_response(request: Request) -> JSONResponse:
    payload = await request.json()
    ctx = build_context("/v1/responses/compact", payload)
    compacted_id = gen_id("cmp")
    compacted_output = [{"id": compacted_id, "type": "compaction", "encrypted_content": encode_compaction(ctx.input_items)}]
    usage = {
        "input_tokens": 0,
        "input_tokens_details": {"cached_tokens": 0},
        "output_tokens": 0,
        "output_tokens_details": {"reasoning_tokens": 0},
        "total_tokens": 0,
    }
    response_obj = {
        "id": ctx.response_id,
        "object": "response.compaction",
        "created_at": now_ts(),
        "output": compacted_output,
        "usage": usage,
    }
    db.save_response(ctx.response_id, ctx.endpoint, "completed", False, response_obj, ctx.input_items, completed=True)
    usage_stats = db.record_usage(ctx.endpoint, ctx.response_id, 200, usage)
    log(
        "compact_completed",
        response_id=ctx.response_id,
        dt=usage_stats["dt"],
        api_request_num_today=usage_stats["api_request_num_today"],
        call_total_today=usage_stats["call_total_today"],
        total_input_token=usage_stats["total_input_token"],
        total_input_token_cached=usage_stats["total_input_token_cached"],
        total_output_token=usage_stats["total_output_token"],
    )
    return JSONResponse(content=response_obj)


@app.get("/v1/responses/{response_id}")
async def get_response(response_id: str) -> JSONResponse:
    response_obj = db.get_response(response_id)
    if response_obj is None:
        raise HTTPException(status_code=404, detail="response_id not found")
    return JSONResponse(content=response_obj)


@app.get("/v1/responses/{response_id}/input_items")
async def get_response_input_items(response_id: str) -> JSONResponse:
    items = db.get_response_inputs(response_id)
    return JSONResponse(content={"object": "list", "data": items, "first_id": items[0].get("id") if items else None, "last_id": items[-1].get("id") if items else None, "has_more": False})


@app.post("/v1/responses/{response_id}/cancel")
async def cancel_response(response_id: str) -> JSONResponse:
    event = active_cancellations.get(response_id)
    if event is None:
        response_obj = db.get_response(response_id)
        if response_obj is None:
            raise HTTPException(status_code=404, detail="response_id not found")
        return JSONResponse(content={"id": response_id, "object": "response", "status": response_obj.get("status", "completed")})
    event.set()
    return JSONResponse(content={"id": response_id, "object": "response", "status": "cancelled"})


@app.post("/v1/chat/completions")
async def chat_completions(request: Request) -> Response:
    payload = await request.json()
    responses_payload = chat_to_responses_payload(payload)
    ctx = build_context("/v1/chat/completions", responses_payload)
    if ctx.stream:
        return StreamingResponse(stream_chat_from_responses(responses_payload, ctx), media_type="text/event-stream")
    response_obj = await run_responses_once(responses_payload, ctx)
    return JSONResponse(content=response_to_chat_object(response_obj, ctx.requested_model))


@app.post("/v1/completions")
async def completions(request: Request) -> Response:
    payload = await request.json()
    responses_payload = completion_to_responses_payload(payload)
    ctx = build_context("/v1/completions", responses_payload)
    if ctx.stream:
        async def completion_stream() -> AsyncGenerator[bytes, None]:
            async for chunk in stream_responses(responses_payload, ctx):
                if chunk == b"data: [DONE]\n\n":
                    yield chunk
                    continue
                line = chunk.decode("utf-8")
                if not line.startswith("data: "):
                    continue
                event = json.loads(line[6:])
                if event.get("type") == "response.output_text.delta":
                    item = {
                        "id": ctx.response_id,
                        "object": "text_completion",
                        "created": now_ts(),
                        "model": ctx.requested_model,
                        "choices": [{"index": 0, "text": event.get("delta", ""), "finish_reason": None}],
                    }
                    yield sse_encode(item)
                elif event.get("type") == "response.completed":
                    item = {
                        "id": ctx.response_id,
                        "object": "text_completion",
                        "created": now_ts(),
                        "model": ctx.requested_model,
                        "choices": [{"index": 0, "text": "", "finish_reason": "stop"}],
                    }
                    yield sse_encode(item)
        return StreamingResponse(completion_stream(), media_type="text/event-stream")
    response_obj = await run_responses_once(responses_payload, ctx)
    text = extract_output_text(response_obj)
    usage = response_obj.get("usage") or {}
    return JSONResponse(
        content={
            "id": response_obj["id"],
            "object": "text_completion",
            "created": response_obj["created_at"],
            "model": ctx.requested_model,
            "choices": [{"index": 0, "text": text, "finish_reason": "stop"}],
            "usage": {
                "prompt_tokens": usage.get("input_tokens", 0),
                "completion_tokens": usage.get("output_tokens", 0),
                "total_tokens": usage.get("total_tokens", 0),
            },
        }
    )


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host=DEFAULT_HOST, port=DEFAULT_PORT)
