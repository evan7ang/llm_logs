"""转发端点：/v1/chat/completions, /v1/completions。

支持阻塞与流式（stream: true）。
"""

from __future__ import annotations

import json
import logging
import time
from datetime import datetime
from typing import Any

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, StreamingResponse

from app.config import get_config_manager
from app.core import request_meta
from app.core.forwarder import forward_blocking, forward_stream
from app.core.instance_resolver import instance_resolver, resolve_from_response
from app.core.pipeline import RequestContext, get_pipeline
from app.core.router import resolve_route
from app.db import insert_log

logger = logging.getLogger("llm_gateway.proxy")
router = APIRouter()


def _client_ip(request: Request) -> str:
    cfg = get_config_manager().current
    if cfg.trust_forwarded_for:
        xff = request.headers.get("x-forwarded-for")
        if xff:
            return xff.split(",")[0].strip()
    if request.client:
        return request.client.host
    return "unknown"


def _truncate(text: str, max_kb: int) -> str:
    if not text:
        return text
    limit = max_kb * 1024
    if len(text.encode("utf-8")) > limit:
        return text[:limit] + "...[truncated]"
    return text


def _response_json(result) -> Any:
    body = getattr(result, "response_body", "") if result is not None else ""
    if not body:
        return None
    try:
        return json.loads(body)
    except Exception:
        return None


def _enrich_meta(data: dict, ctx, cfg, incoming_headers, result,
                 resp_headers, response_json) -> None:
    """在响应结束后的日志阶段补齐会话/分组/开关/实例/预填充分字段。"""
    body = ctx.request_body or {}
    hint_on = ctx.meta.get(
        "agent_hint_enabled", request_meta.is_agent_hint_enabled(body, incoming_headers))
    data["agent_hint_enabled"] = bool(hint_on)

    sid = ctx.session_id
    pid = ctx.parent_session_id
    src = ctx.meta.get("session_source", "")
    if not sid:
        sid, pid2, src = request_meta.extract_session(body, incoming_headers, cfg)
        pid = pid or pid2
    data["session_id"] = sid
    data["parent_session_id"] = pid
    data["session_source"] = src
    data["experiment_group"] = request_meta.extract_group(
        body, incoming_headers, sid, bool(hint_on), cfg)
    parsed = request_meta.parse_session_id(sid, cfg)
    data["run_tag"] = parsed.get("run")
    data["round_tag"] = parsed.get("round")
    data["skill_tag"] = parsed.get("skill")
    data["request_kind"] = request_meta.classify_request(body, sid)

    if result is not None:
        data["prompt_tokens"] = result.prompt_tokens
        data["completion_tokens"] = result.completion_tokens
        data["total_tokens"] = result.total_tokens
        data["cached_tokens"] = result.cached_tokens
        data["reasoning_tokens"] = result.reasoning_tokens
        data["prefill_tokens"] = request_meta.compute_prefill(
            result.prompt_tokens, result.cached_tokens)
        data["upstream_request_id"] = result.response_id
    else:
        data["prefill_tokens"] = request_meta.compute_prefill(
            data.get("prompt_tokens"), data.get("cached_tokens"))

    inst = resolve_from_response(cfg.instance_resolve, resp_headers, response_json)
    req_id = request_meta.normalize_req_id(data.get("upstream_request_id"))
    if inst is None and cfg.instance_resolve.enabled and cfg.instance_resolve.mode == "log_tail":
        inst = instance_resolver.resolve(req_id, cfg.instance_resolve)
    data["instance_id"] = inst


def _persist_log(data: dict, ctx, cfg, incoming_headers, result,
                 resp_headers=None, response_json=None) -> int:
    """补齐元信息后落库；log_tail 模式未命中实例时入队后台回填。"""
    _enrich_meta(data, ctx, cfg, incoming_headers, result, resp_headers, response_json)
    log_id = insert_log(data)
    req_id = request_meta.normalize_req_id(data.get("upstream_request_id"))
    if data.get("instance_id") is None and req_id:
        instance_resolver.enqueue(log_id, req_id, cfg.instance_resolve)
    return log_id


async def _handle(request: Request, path: str) -> Any:
    cfg = get_config_manager().current
    start = time.time()
    source_ip = _client_ip(request)
    route = resolve_route(source_ip, cfg)

    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"error": "invalid JSON body"}, status_code=400)

    is_stream = bool(body.get("stream", False))
    user_agent = request.headers.get("user-agent", "")
    # 只读提取 agent_hint（不改 body，铁律）
    ah = body.get("agent_hint") or {}
    session_id = str(ah.get("session_id") or "")
    parent_session_id = str(ah.get("parent_session_id") or "")

    ctx = RequestContext(
        source_ip=source_ip,
        route_name=route.name,
        method=request.method,
        path=path,
        model=body.get("model"),
        is_stream=is_stream,
        request_body=body,
        session_id=session_id,
        parent_session_id=parent_session_id,
    )
    ctx.meta["agent_hint_enabled"] = bool(ah) or bool(request.headers.get("x-agent-hint"))
    ctx.meta["session_source"] = "agent_hint" if session_id else ""
    pipeline = get_pipeline()
    await pipeline.on_request(ctx, cfg)
    if ctx.aborted:
        # 限流等中止也记录一条日志
        latency = int((time.time() - start) * 1000)
        _persist_log(
            {
                "ts": datetime.utcnow().isoformat(),
                "source_ip": source_ip,
                "route_name": route.name,
                "upstream_url": route.upstream.base_url,
                "session_id": ctx.session_id,
                "parent_session_id": ctx.parent_session_id,
                "method": request.method,
                "path": path,
                "model": body.get("model"),
                "status_code": ctx.abort_status,
                "latency_ms": latency,
                "is_stream": is_stream,
                "request_body": _truncate(
                    json.dumps(body, ensure_ascii=False), cfg.logging.max_body_kb
                ),
                "response_body": ctx.abort_message,
                "error": ctx.abort_message,
                "user_agent": user_agent,
            },
            ctx, cfg, dict(request.headers), None,
        )
        return JSONResponse({"error": ctx.abort_message}, status_code=ctx.abort_status)

    incoming_headers = dict(request.headers)

    if is_stream:
        return await _do_stream(
            request,
            ctx,
            cfg,
            route,
            path,
            body,
            incoming_headers,
            source_ip,
            start,
            user_agent,
        )
    else:
        return await _do_blocking(
            ctx, cfg, route, path, body, incoming_headers, source_ip, start, user_agent
        )


async def _do_blocking(
    ctx, cfg, route, path, body, incoming_headers, source_ip, start, user_agent
) -> Any:
    pipeline = get_pipeline()
    try:
        resp, result = await forward_blocking(
            route, path, body, incoming_headers, float(cfg.upstream_timeout)
        )
    except Exception as e:
        latency = int((time.time() - start) * 1000)
        await pipeline.on_error(ctx, cfg, e)
        _persist_log(
            {
                "ts": datetime.utcnow().isoformat(),
                "source_ip": source_ip,
                "route_name": route.name,
                "upstream_url": route.upstream.base_url,
                "session_id": ctx.session_id,
                "parent_session_id": ctx.parent_session_id,
                "method": "POST",
                "path": path,
                "model": body.get("model"),
                "status_code": 502,
                "latency_ms": latency,
                "is_stream": False,
                "request_body": _truncate(
                    json.dumps(body, ensure_ascii=False), cfg.logging.max_body_kb
                ),
                "error": str(e),
                "user_agent": user_agent,
            },
            ctx, cfg, incoming_headers, None,
        )
        return JSONResponse(
            {"error": "upstream error", "detail": str(e)}, status_code=502
        )

    await pipeline.on_response(ctx, cfg)
    latency = int((time.time() - start) * 1000)
    _persist_log(
        {
            "ts": datetime.utcnow().isoformat(),
            "source_ip": source_ip,
            "route_name": route.name,
            "upstream_url": route.upstream.base_url,
            "session_id": ctx.session_id,
            "parent_session_id": ctx.parent_session_id,
            "method": "POST",
            "path": path,
            "model": result.model or body.get("model"),
            "status_code": result.status_code,
            "latency_ms": latency,
            "is_stream": False,
            "request_body": _truncate(
                json.dumps(ctx.request_body, ensure_ascii=False),
                cfg.logging.max_body_kb,
            ),
            "response_body": _truncate(result.response_body, cfg.logging.max_body_kb),
            "reasoning": _truncate(result.reasoning, cfg.logging.max_body_kb),
            "error": result.error
            or (None if result.status_code < 400 else result.response_body[:500]),
            "user_agent": user_agent,
        },
        ctx, cfg, incoming_headers, result,
        dict(resp.headers), _response_json(result),
    )

    # 原样透传响应
    headers = {"content-type": resp.headers.get("content-type", "application/json")}
    return JSONResponse(
        content=resp.json()
        if resp.headers.get("content-type", "").startswith("application/json")
        else resp.text,
        status_code=resp.status_code,
        headers=headers,
    )


async def _do_stream(
    request: Request,
    ctx,
    cfg,
    route,
    path,
    body,
    incoming_headers,
    source_ip,
    start,
    user_agent,
) -> Any:
    pipeline = get_pipeline()
    try:
        resp, gen, result = await forward_stream(
            route, path, body, incoming_headers, float(cfg.upstream_timeout), start
        )
    except Exception as e:
        latency = int((time.time() - start) * 1000)
        await pipeline.on_error(ctx, cfg, e)
        _persist_log(
            {
                "ts": datetime.utcnow().isoformat(),
                "source_ip": source_ip,
                "route_name": route.name,
                "upstream_url": route.upstream.base_url,
                "session_id": ctx.session_id,
                "parent_session_id": ctx.parent_session_id,
                "method": "POST",
                "path": path,
                "model": body.get("model"),
                "status_code": 502,
                "latency_ms": latency,
                "is_stream": True,
                "request_body": _truncate(
                    json.dumps(body, ensure_ascii=False), cfg.logging.max_body_kb
                ),
                "error": str(e),
                "user_agent": user_agent,
            },
            ctx, cfg, incoming_headers, None,
        )
        return JSONResponse(
            {"error": "upstream error", "detail": str(e)}, status_code=502
        )

    if resp.status_code >= 400:
        # 上游错误：读取完整 body 后透传
        err_body = await resp.aread()
        resp_headers = dict(resp.headers)
        await resp.aclose()
        latency = int((time.time() - start) * 1000)
        _persist_log(
            {
                "ts": datetime.utcnow().isoformat(),
                "source_ip": source_ip,
                "route_name": route.name,
                "upstream_url": route.upstream.base_url,
                "session_id": ctx.session_id,
                "parent_session_id": ctx.parent_session_id,
                "method": "POST",
                "path": path,
                "model": body.get("model"),
                "status_code": resp.status_code,
                "latency_ms": latency,
                "is_stream": True,
                "request_body": _truncate(
                    json.dumps(body, ensure_ascii=False), cfg.logging.max_body_kb
                ),
                "response_body": _truncate(
                    err_body.decode("utf-8", "replace"), cfg.logging.max_body_kb
                ),
                "error": err_body.decode("utf-8", "replace")[:500],
                "user_agent": user_agent,
            },
            ctx, cfg, incoming_headers, None, resp_headers, None,
        )
        return JSONResponse(
            {"error": "upstream error", "detail": err_body.decode("utf-8", "replace")},
            status_code=resp.status_code,
        )

    async def stream_with_log():
        try:
            async for chunk in gen:
                yield chunk
        finally:
            # 客户端提前断开时确保内部生成器收尾（构建完整响应、释放上游连接）
            try:
                await gen.aclose()
            except Exception:
                pass
            await pipeline.on_response(ctx, cfg)
            latency = int((time.time() - start) * 1000)
            _persist_log(
                {
                    "ts": datetime.utcnow().isoformat(),
                    "source_ip": source_ip,
                    "route_name": route.name,
                    "upstream_url": route.upstream.base_url,
                    "session_id": ctx.session_id,
                    "parent_session_id": ctx.parent_session_id,
                    "method": request.method,
                    "path": path,
                    "model": result.model or body.get("model"),
                    "status_code": result.status_code or 200,
                    "latency_ms": latency,
                    "is_stream": True,
                    "ttft_ms": result.ttft_ms,
                    "request_body": _truncate(
                        json.dumps(ctx.request_body, ensure_ascii=False),
                        cfg.logging.max_body_kb,
                    ),
                    "response_body": _truncate(
                        result.response_body, cfg.logging.max_body_kb
                    ),
                    "reasoning": _truncate(result.reasoning, cfg.logging.max_body_kb),
                    "error": result.error or None,
                    "client_disconnected": result.client_disconnected,
                    "user_agent": user_agent,
                },
                ctx, cfg, incoming_headers, result,
                dict(resp.headers), _response_json(result),
            )

    return StreamingResponse(
        stream_with_log(),
        status_code=resp.status_code,
        media_type="text/event-stream",
        headers={"cache-control": "no-cache", "x-accel-buffering": "no"},
    )


@router.post("/chat/completions")
@router.post("/v1/chat/completions")
async def chat_completions(request: Request) -> Any:
    return await _handle(request, "/chat/completions")


@router.post("/completions")
@router.post("/v1/completions")
async def completions(request: Request) -> Any:
    return await _handle(request, "/completions")


@router.get("/models")
@router.get("/v1/models")
async def list_models(request: Request) -> Any:
    """简单透传：转发到上游 /models，原样透传 agent 的 Authorization。"""
    cfg = get_config_manager().current
    source_ip = _client_ip(request)
    route = resolve_route(source_ip, cfg)
    url = route.upstream.base_url.rstrip("/") + "/models"
    headers = {
        k: v
        for k, v in request.headers.items()
        if k.lower() not in ("host", "content-length", "connection")
    }
    import httpx

    async with httpx.AsyncClient(timeout=float(cfg.upstream_timeout)) as client:
        try:
            resp = await client.get(url, headers=headers)
            return JSONResponse(content=resp.json(), status_code=resp.status_code)
        except Exception as e:
            return JSONResponse(
                {"error": "upstream error", "detail": str(e)}, status_code=502
            )
