"""请求元信息提取（全部在响应结束后的日志阶段调用，避免进入转发热路径）。

- 会话标识：agent_hint > 请求头 > body 字段 > prompt 正则
- agent-hint 开关：body 顶层 agent_hint 非空，或存在 X-Agent-Hint 头
- 实验组：显式组头 > session 前缀正则 > hint_on/hint_off
- prefill 计算：prompt_tokens - cached_tokens（cached 缺失按 0 处理）
"""
from __future__ import annotations

import base64
import json
import logging
import re
from functools import lru_cache
from typing import Any, Optional

from app.config import Config, SessionExtractCfg

logger = logging.getLogger("llm_gateway.meta")

_REQ_ID_PREFIXES = ("chatcmpl-", "cmpl-")


def lower_headers(headers: dict[str, Any] | None) -> dict[str, str]:
    if not headers:
        return {}
    return {str(k).lower(): str(v) for k, v in headers.items()}


def _nonempty_str(value: Any) -> Optional[str]:
    if value is None:
        return None
    if isinstance(value, (str, int)):
        s = str(value).strip()
        return s or None
    return None


def decode_agent_hint_header(value: str) -> Optional[dict]:
    """解码 AISBench header 模式的 X-Agent-Hint（base64url(JSON {"session": {...}})）。"""
    try:
        pad = "=" * (-len(value) % 4)
        raw = base64.urlsafe_b64decode(value + pad)
        obj = json.loads(raw)
        if isinstance(obj, dict):
            return obj
    except Exception:
        return None
    return None


def is_agent_hint_enabled(body: dict, headers: dict[str, str] | None = None) -> bool:
    ah = body.get("agent_hint") if isinstance(body, dict) else None
    if isinstance(ah, dict) and ah:
        return True
    lh = headers or {}
    if lh.get("x-agent-hint"):
        return True
    return False


def _agent_hint_session(body: dict, headers: dict[str, str]) -> tuple[Optional[str], Optional[str]]:
    ah = body.get("agent_hint") if isinstance(body, dict) else None
    if isinstance(ah, dict):
        sid = _nonempty_str(ah.get("session_id"))
        pid = _nonempty_str(ah.get("parent_session_id"))
        if sid:
            return sid, pid
    # header 模式（base64 编码）兜底
    raw = headers.get("x-agent-hint")
    if raw:
        obj = decode_agent_hint_header(raw)
        if isinstance(obj, dict):
            sess = obj.get("session") or {}
            if isinstance(sess, dict):
                sid = _nonempty_str(sess.get("session_id"))
                pid = _nonempty_str(sess.get("parent_session_id"))
                if sid:
                    return sid, pid
    return None, None


def _iter_message_text(body: dict):
    msgs = body.get("messages") if isinstance(body, dict) else None
    if isinstance(msgs, list):
        for m in msgs:
            if isinstance(m, dict):
                c = m.get("content")
                if isinstance(c, str):
                    yield c
                elif isinstance(c, list):
                    for part in c:
                        if isinstance(part, dict) and isinstance(part.get("text"), str):
                            yield part["text"]
    prompt = body.get("prompt") if isinstance(body, dict) else None
    if isinstance(prompt, str):
        yield prompt


@lru_cache(maxsize=128)
def _compile(pattern: str):
    try:
        return re.compile(pattern)
    except re.error as e:
        logger.warning("session_extract 正则非法，已忽略: %r (%s)", pattern, e)
        return None


def extract_session(body: dict, headers: dict[str, Any] | None, cfg: Config) -> tuple[str, str, str]:
    """返回 (session_id, parent_session_id, source)。source ∈ agent_hint/header/body/regex/''。"""
    lh = lower_headers(headers)
    sid, pid = _agent_hint_session(body, lh)
    if sid:
        return sid, pid or "", "agent_hint"
    sx: SessionExtractCfg = cfg.session_extract
    if not sx.enabled:
        return "", "", ""
    for h in sx.headers:
        v = _nonempty_str(lh.get(h))
        if v:
            return v, "", "header:" + h
    for k in sx.body_keys:
        if isinstance(body, dict):
            v = _nonempty_str(body.get(k))
            if v:
                return v, "", "body:" + k
    rx = _compile(sx.prompt_regex)
    if rx is not None:
        for text in _iter_message_text(body):
            m = rx.search(text)
            if m:
                v = _nonempty_str(m.group(1) if m.groups() else m.group(0))
                if v:
                    return v, "", "prompt_regex"
    return "", "", ""


def extract_group(
    body: dict,
    headers: dict[str, Any] | None,
    session_id: str,
    hint_enabled: bool,
    cfg: Config,
) -> str:
    lh = lower_headers(headers)
    sx: SessionExtractCfg = cfg.session_extract
    explicit = _nonempty_str(lh.get(sx.group_header))
    if explicit:
        return explicit
    if session_id and sx.enabled:
        rx = _compile(sx.group_regex)
        if rx is not None:
            m = rx.search(session_id)
            if m:
                return m.group(1) if m.groups() else m.group(0)
    return "HINT_ON" if hint_enabled else "HINT_OFF"


def parse_session_id(session_id: str, cfg: Config) -> dict:
    """按配置的命名正则从 session_id 解析 run/round/skill 等字段。"""
    if not session_id or not cfg.session_extract.enabled:
        return {}
    for pat in cfg.session_extract.parse_patterns:
        rx = _compile(pat)
        if rx is None:
            continue
        m = rx.search(session_id)
        if m:
            return {k: v for k, v in m.groupdict().items() if v}
    return {}


def classify_request(body: dict, session_id: str = "") -> str:
    """请求类型：preflight / generation / manage。

    manage = 无 messages/prompt（如 KV 上下文管理、offload/prefetch/evict）。
    """
    sid = (session_id or "").lower()
    if sid.startswith("preflight") or "preflight" in sid or sid.startswith("kvc-verify"):
        return "preflight"
    if isinstance(body, dict):
        msgs = body.get("messages")
        if isinstance(msgs, list) and len(msgs) > 0:
            return "generation"
        prompt = body.get("prompt")
        if isinstance(prompt, str) and prompt.strip():
            return "generation"
    return "manage"


def compute_prefill(prompt_tokens: Optional[int], cached_tokens: Optional[int]) -> Optional[int]:
    if prompt_tokens is None:
        return None
    cached = cached_tokens or 0
    try:
        return max(int(prompt_tokens) - int(cached), 0)
    except (TypeError, ValueError):
        return None


def normalize_req_id(response_id: Optional[str]) -> Optional[str]:
    if not response_id:
        return None
    s = str(response_id)
    for p in _REQ_ID_PREFIXES:
        if s.startswith(p):
            return s[len(p):]
    return s
