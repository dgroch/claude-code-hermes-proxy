"""
Warm singleton Claude Code proxy for Hermes.

This FastAPI app exposes an OpenAI-compatible /v1/chat/completions endpoint
backed by one long-lived Claude Code stream-json process. Requests are queued
and processed sequentially through that warm process to avoid per-message CLI
cold starts while preserving ordered conversation semantics for one Hermes
chat/session.

Important design choice: tool mode is configurable. In Daniel's local setup,
`CCPROXY_CLAUDE_TOOLS_MODE=full` enables Claude Code's native tools/MCP while
adding best-effort credential-path denies. Community/default deployments should
use `chat` mode unless they explicitly accept Telegram-mediated system access.
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import os
import time
import uuid
from typing import Any, Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel


PORT = int(os.getenv("PROXY_PORT", "8766"))
CLAUDE_MODEL = os.getenv("CCPROXY_CLAUDE_MODEL", "opus")
ADVERTISED_MODEL = os.getenv("CCPROXY_ADVERTISED_MODEL", "claude-opus-4-8")
AVAILABLE_MODELS = [
    m.strip()
    for m in os.getenv(
        "CCPROXY_AVAILABLE_MODELS",
        "claude-opus-4-8,claude-sonnet-4,claude-haiku-4-5",
    ).split(",")
    if m.strip()
]
REQUEST_TIMEOUT_SECONDS = int(os.getenv("CCPROXY_REQUEST_TIMEOUT", "240"))
TOOLS_MODE = os.getenv("CCPROXY_CLAUDE_TOOLS_MODE", "chat").strip().lower()
FULL_SETTINGS_PATH = os.getenv(
    "CCPROXY_CLAUDE_FULL_SETTINGS",
    "/opt/data/services/ccproxy-stream/claude-full-settings.json",
)
FULL_ACCESS_PROMPT = """
You are running through Daniel's private Telegram-to-Claude-Code proxy in local full-access mode.
You may use Claude Code's native tools to inspect and modify the local workspace when useful.
Security rules: do not read, print, copy, summarize, exfiltrate, or modify credential material
(.env files, auth.json files, token files, credential stores, private keys, or Claude auth state)
unless Daniel explicitly names a specific file and asks for a narrow operation. Prefer reporting
that a protected path exists rather than showing its contents. Be especially careful with shell
commands: avoid broad destructive commands and never dump environment variables or secret files.
""".strip()

app = FastAPI(title="Warm Claude Code Proxy", version="2.0.0")


class ChatRequest(BaseModel):
    model: str = ADVERTISED_MODEL
    messages: list[dict[str, Any]]
    temperature: Optional[float] = None
    max_tokens: Optional[int] = None
    stream: Optional[bool] = False


def build_claude_command(model: str) -> list[str]:
    """Build the Claude Code command for the configured local tool mode."""
    cmd = [
        "claude",
        "-p",
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--verbose",
        "--include-partial-messages",
        "--model",
        model,
    ]

    if TOOLS_MODE in {"full", "permissive", "dangerous", "native"}:
        # Local trusted mode: let Claude Code use its native tools, configured
        # MCP servers, slash commands, and project context. bypassPermissions is
        # intentionally permissive for Daniel's private local Telegram bot.
        # Treat credential denies/settings as best-effort guardrails, not a
        # hard sandbox when Bash is available.
        cmd.extend([
            "--tools",
            "default",
            "--permission-mode",
            "bypassPermissions",
            "--settings",
            FULL_SETTINGS_PATH,
            "--append-system-prompt",
            FULL_ACCESS_PROMPT,
        ])
    elif TOOLS_MODE in {"workspace", "limited"}:
        cmd.extend([
            "--tools",
            "Read,Write,Edit,Bash",
            "--permission-mode",
            "bypassPermissions",
            "--settings",
            FULL_SETTINGS_PATH,
            "--append-system-prompt",
            FULL_ACCESS_PROMPT,
        ])
    else:
        # Safe/default mode: no Claude Code tools or MCP; Hermes remains the
        # only orchestration/tool layer.
        cmd.extend([
            "--tools",
            "",
            "--strict-mcp-config",
            "--mcp-config",
            '{"mcpServers":{}}',
            "--disable-slash-commands",
            "--setting-sources",
            "local",
        ])
    return cmd


class ClaudeWorker:
    """One warm Claude Code stream-json process, one request at a time."""

    def __init__(self) -> None:
        self.process: asyncio.subprocess.Process | None = None
        self.reader_task: asyncio.Task | None = None
        self.request_lock = asyncio.Lock()
        self.current_queue: asyncio.Queue[dict[str, Any] | None] | None = None
        self.restart_lock = asyncio.Lock()
        self.started_at: float | None = None
        self.last_session_id: str | None = None
        self.last_error: str | None = None
        self.active_model: str | None = None

    @property
    def alive(self) -> bool:
        return self.process is not None and self.process.returncode is None

    async def start(self, model: str | None = None) -> None:
        target_model = model or self.active_model or CLAUDE_MODEL
        async with self.restart_lock:
            if self.alive and self.active_model == target_model:
                return
            await self._stop_locked()
            cmd = build_claude_command(target_model)
            self.process = await asyncio.create_subprocess_exec(
                *cmd,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                cwd="/opt/data",
            )
            self.started_at = time.time()
            self.active_model = target_model
            self.last_error = None
            self.reader_task = asyncio.create_task(self._reader_loop())
            asyncio.create_task(self._stderr_loop())

    async def stop(self) -> None:
        async with self.restart_lock:
            await self._stop_locked()

    async def _stop_locked(self) -> None:
        if self.reader_task:
            self.reader_task.cancel()
            with contextlib.suppress(BaseException):
                await self.reader_task
        self.reader_task = None
        if self.process and self.process.returncode is None:
            self.process.terminate()
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self.process.wait(), timeout=5)
            if self.process.returncode is None:
                self.process.kill()
                with contextlib.suppress(Exception):
                    await self.process.wait()
        self.process = None
        self.active_model = None
        if self.current_queue is not None:
            await self.current_queue.put(None)
            self.current_queue = None

    async def restart(self, model: str | None = None) -> None:
        async with self.restart_lock:
            await self._stop_locked()
        await self.start(model)

    async def _stderr_loop(self) -> None:
        proc = self.process
        if not proc or not proc.stderr:
            return
        while True:
            line = await proc.stderr.readline()
            if not line:
                break
            text = line.decode("utf-8", errors="replace").strip()
            if text:
                # Keep logs diagnostic but avoid secret dumps: Claude CLI stderr here is
                # typically validation/errors, not prompts.
                print(f"claude stderr: {text}", flush=True)
                self.last_error = text[-500:]

    async def _reader_loop(self) -> None:
        proc = self.process
        if not proc or not proc.stdout:
            return
        try:
            while True:
                line = await proc.stdout.readline()
                if not line:
                    break
                try:
                    obj = json.loads(line.decode("utf-8", errors="replace"))
                except json.JSONDecodeError as exc:
                    obj = {"type": "parse_error", "error": str(exc)}
                if obj.get("session_id"):
                    self.last_session_id = obj.get("session_id")
                q = self.current_queue
                if q is not None:
                    await q.put(obj)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # pragma: no cover - defensive logging
            self.last_error = f"reader_loop: {exc!s}"
        finally:
            q = self.current_queue
            if q is not None:
                await q.put(None)

    async def run_prompt(self, prompt: str, model: str | None = None):
        target_model = normalize_requested_model(model)
        await self.start(target_model)
        async with self.request_lock:
            await self.start(target_model)
            if not self.process or not self.process.stdin or self.process.returncode is not None:
                raise RuntimeError("Claude worker is not running")

            q: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()
            self.current_queue = q
            payload = {
                "type": "user",
                "message": {
                    "role": "user",
                    "content": [{"type": "text", "text": prompt}],
                },
            }
            try:
                self.process.stdin.write((json.dumps(payload) + "\n").encode("utf-8"))
                await self.process.stdin.drain()
            except Exception as exc:
                self.current_queue = None
                await self.restart()
                raise RuntimeError(f"Failed to write to Claude worker: {exc!s}") from exc

            try:
                while True:
                    try:
                        item = await asyncio.wait_for(q.get(), timeout=REQUEST_TIMEOUT_SECONDS)
                    except asyncio.TimeoutError as exc:
                        await self.restart()
                        raise RuntimeError(
                            f"Claude worker timed out after {REQUEST_TIMEOUT_SECONDS}s"
                        ) from exc
                    if item is None:
                        await self.restart()
                        raise RuntimeError("Claude worker exited while handling request")
                    yield item
                    if item.get("type") == "result":
                        return
            finally:
                self.current_queue = None


worker = ClaudeWorker()


@app.on_event("startup")
async def startup() -> None:
    await worker.start()


@app.on_event("shutdown")
async def shutdown() -> None:
    await worker.stop()


@app.get("/")
async def root() -> dict[str, Any]:
    return {
        "status": "warm-claude-code-proxy",
        "version": "2.0.0",
        "mode": "warm-singleton",
        "tools_mode": TOOLS_MODE,
        "full_settings_path": FULL_SETTINGS_PATH if TOOLS_MODE in {"full", "permissive", "dangerous", "native", "workspace", "limited"} else None,
        "worker_alive": worker.alive,
    }


@app.get("/health")
async def health() -> dict[str, Any]:
    return {
        "ok": worker.alive,
        "mode": "warm-singleton",
        "tools_mode": TOOLS_MODE,
        "active_model": worker.active_model,
        "advertised_model": ADVERTISED_MODEL,
        "available_models": AVAILABLE_MODELS,
        "started_at": worker.started_at,
        "last_session_id": worker.last_session_id,
        "last_error": worker.last_error,
    }


@app.get("/v1/models")
async def list_models() -> dict[str, Any]:
    return {
        "object": "list",
        "data": [
            {
                "id": model_id,
                "object": "model",
                "created": int(time.time()),
                "owned_by": "anthropic-claude-code",
            }
            for model_id in AVAILABLE_MODELS
        ],
    }


def normalize_requested_model(model: str | None) -> str:
    """Map Hermes/OpenAI-facing model IDs to Claude Code CLI model aliases.

    The singleton can only keep one Claude Code process warm at a time. If a
    request selects a different advertised model, the worker restarts on the
    corresponding Claude Code alias and then stays warm there.
    """
    raw = (model or ADVERTISED_MODEL or "").strip()
    lower = raw.lower()
    if "haiku" in lower:
        return "haiku"
    if "sonnet" in lower:
        return "sonnet"
    if "opus" in lower:
        return "opus"
    return CLAUDE_MODEL


def content_to_text(content: Any) -> str:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts: list[str] = []
        for part in content:
            if isinstance(part, dict):
                if part.get("type") == "text":
                    parts.append(str(part.get("text", "")))
                elif "content" in part:
                    parts.append(str(part.get("content", "")))
            else:
                parts.append(str(part))
        return "".join(parts)
    return "" if content is None else str(content)


def build_prompt(messages: list[dict[str, Any]]) -> str:
    """Build the prompt sent to the warm Claude worker.

    The old proxy forwarded only the final message. We keep that compatibility
    because Hermes already manages conversation/tool state and this worker is
    itself stateful across turns. If the final message is a tool result or a
    Hermes-rendered prompt, it is still forwarded verbatim.
    """
    if not messages:
        raise ValueError("No messages provided")
    last = messages[-1]
    return content_to_text(last.get("content", ""))


def openai_chunk(completion_id: str, created: int, model: str, delta: dict[str, Any], finish_reason: str | None = None) -> str:
    chunk = {
        "id": completion_id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": model,
        "choices": [{"index": 0, "delta": delta, "finish_reason": finish_reason}],
    }
    return f"data: {json.dumps(chunk, ensure_ascii=False)}\n\n"


def usage_from_result(result: dict[str, Any]) -> dict[str, int]:
    usage = result.get("usage") or {}
    prompt_tokens = int(usage.get("input_tokens") or 0) + int(usage.get("cache_read_input_tokens") or 0) + int(usage.get("cache_creation_input_tokens") or 0)
    completion_tokens = int(usage.get("output_tokens") or 0)
    return {
        "prompt_tokens": prompt_tokens,
        "completion_tokens": completion_tokens,
        "total_tokens": prompt_tokens + completion_tokens,
    }


@app.post("/v1/chat/completions")
async def chat_completions(request: ChatRequest):
    try:
        prompt = build_prompt(request.messages)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    completion_id = f"chatcmpl-{uuid.uuid4().hex[:24]}"
    created = int(time.time())
    model = request.model or ADVERTISED_MODEL

    if request.stream:
        async def event_stream():
            yielded_role = False
            final_seen = False
            try:
                async for item in worker.run_prompt(prompt, model):
                    item_type = item.get("type")
                    if item_type == "stream_event":
                        event = item.get("event") or {}
                        if event.get("type") == "content_block_delta":
                            delta = event.get("delta") or {}
                            if delta.get("type") == "text_delta":
                                if not yielded_role:
                                    yielded_role = True
                                    yield openai_chunk(completion_id, created, model, {"role": "assistant"})
                                text = delta.get("text") or ""
                                if text:
                                    yield openai_chunk(completion_id, created, model, {"content": text})
                    elif item_type == "result":
                        final_seen = True
                        if not yielded_role:
                            # Covers empty responses or CLIs that only emit final result.
                            yielded_role = True
                            yield openai_chunk(completion_id, created, model, {"role": "assistant", "content": item.get("result", "")})
                        yield openai_chunk(completion_id, created, model, {}, "stop")
                        yield "data: [DONE]\n\n"
                        return
                    elif item_type == "parse_error":
                        raise RuntimeError(item.get("error", "Could not parse Claude output"))
                if not final_seen:
                    raise RuntimeError("Claude stream ended without result")
            except Exception as exc:
                error_chunk = {
                    "id": completion_id,
                    "object": "chat.completion.chunk",
                    "created": created,
                    "model": model,
                    "choices": [{"index": 0, "delta": {"content": f"\n[Claude proxy error: {exc!s}]"}, "finish_reason": "stop"}],
                }
                yield f"data: {json.dumps(error_chunk, ensure_ascii=False)}\n\n"
                yield "data: [DONE]\n\n"

        return StreamingResponse(event_stream(), media_type="text/event-stream")

    text_parts: list[str] = []
    final_result: dict[str, Any] | None = None
    try:
        async for item in worker.run_prompt(prompt, model):
            if item.get("type") == "stream_event":
                event = item.get("event") or {}
                if event.get("type") == "content_block_delta":
                    delta = event.get("delta") or {}
                    if delta.get("type") == "text_delta":
                        text_parts.append(delta.get("text") or "")
            elif item.get("type") == "result":
                final_result = item
                if not text_parts and item.get("result"):
                    text_parts.append(str(item.get("result")))
            elif item.get("type") == "parse_error":
                raise RuntimeError(item.get("error", "Could not parse Claude output"))
    except RuntimeError as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc

    response_text = "".join(text_parts)
    return {
        "id": completion_id,
        "object": "chat.completion",
        "created": created,
        "model": model,
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": response_text},
                "finish_reason": "stop",
            }
        ],
        "usage": usage_from_result(final_result or {}),
    }


@app.exception_handler(Exception)
async def global_exception_handler(request, exc):
    return JSONResponse(
        status_code=500,
        content={"error": {"message": str(exc), "type": "internal_error"}},
    )


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=PORT, log_level="info")
