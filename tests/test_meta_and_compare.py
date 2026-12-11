"""会话提取 / 分组 / agent-hint 开关 / prefill / 实例解析 / 对比聚合 单测。"""
from __future__ import annotations

import re
from datetime import datetime

import pytest

from app.config import Config
from app.core.instance_resolver import parse_instance_line, resolve_from_response
from app.core.request_meta import (
    classify_request,
    compute_prefill,
    extract_group,
    extract_session,
    is_agent_hint_enabled,
    normalize_req_id,
    parse_session_id,
)
from app.db import compare_stats, init_db, insert_log, query_logs, update_log_instance


def _body_with_prompt(session="SESS-COFF1-3"):
    return {
        "model": "qwen3-30b-a3b",
        "messages": [
            {"role": "system", "content": f"[session {session}]\n你是 skill 执行智能体"},
            {"role": "user", "content": "执行"},
        ],
        "stream": True,
    }


# ---- 会话提取 ----
def test_session_from_agent_hint():
    body = {"agent_hint": {"session_id": "S1", "parent_session_id": "P1"}}
    sid, pid, src = extract_session(body, {}, Config())
    assert (sid, pid, src) == ("S1", "P1", "agent_hint")


def test_session_fallback_prompt_regex_and_group():
    body = _body_with_prompt()
    sid, pid, src = extract_session(body, {}, Config())
    assert sid == "SESS-COFF1-3"
    assert src == "prompt_regex"
    grp = extract_group(body, {}, sid, False, Config())
    assert grp == "SESS-COFF"


def test_session_from_header_precedence():
    body = _body_with_prompt()
    cfg = Config()
    sid, _, src = extract_session(body, {"X-Session-Id": "HDR-1"}, cfg)
    assert sid == "HDR-1" and src == "header:x-session-id"


def test_group_explicit_header_overrides():
    cfg = Config()
    grp = extract_group(_body_with_prompt(), {"X-Experiment-Group": "EXP-A"},
                        "SESS-COFF1-3", False, cfg)
    assert grp == "EXP-A"


def test_agent_hint_switch_and_prefill():
    assert is_agent_hint_enabled({"agent_hint": {"session_id": "x"}}) is True
    assert is_agent_hint_enabled({}) is False
    assert is_agent_hint_enabled({}, {"x-agent-hint": "abc"}) is True
    assert compute_prefill(100, 40) == 60
    assert compute_prefill(100, None) == 100
    assert compute_prefill(None, 10) is None


def test_parse_session_id_and_classify():
    cfg = Config()
    p = parse_session_id("LOAD-FA2XR1-R2-customer-identity-review", cfg)
    assert p == {"run": "FA2XR1", "round": "R2", "skill": "customer-identity-review"}
    assert parse_session_id("SESS-COFF1-3", cfg) == {}
    assert classify_request({"messages": [{"role": "user", "content": "x"}]}) == "generation"
    assert classify_request({"messages": [], "agent_hint": {"session_id": "s"}}) == "manage"
    assert classify_request({"messages": []}, "preflight-abc") == "preflight"


def test_normalize_req_id():
    assert normalize_req_id("chatcmpl-abc123") == "abc123"
    assert normalize_req_id("cmpl-xyz") == "xyz"
    assert normalize_req_id("raw") == "raw"
    assert normalize_req_id(None) is None


# ---- 实例解析 ----
def test_parse_instance_line():
    pat = re.compile(r"req_id=(?P<req_id>\S+).*?instance=(?P<instance>\d+)")
    line = "scheduled role=union req_id=1796824267 instance=3"
    assert parse_instance_line(pat, line) == ("1796824267", 3)
    assert parse_instance_line(pat, "no match") is None


def test_resolve_from_response_header_and_json():
    cfg = Config().instance_resolve
    cfg.enabled = True
    cfg.mode = "header"
    cfg.header = "x-instance-id"
    assert resolve_from_response(cfg, {"X-Instance-Id": "2"}, None) == 2
    cfg.mode = "json_path"
    cfg.json_path = "meta.instance_id"
    assert resolve_from_response(cfg, None, {"meta": {"instance_id": 4}}) == 4


# ---- DB / 对比聚合 ----
@pytest.fixture()
def db(tmp_path):
    path = tmp_path / "t.db"
    init_db(str(path))
    return path


def _insert(rows):
    for r in rows:
        data = {
            "ts": datetime.utcnow().isoformat(),
            "model": "m",
            "status_code": r.get("status_code", 200),
            "latency_ms": r.get("latency_ms", 100),
            "ttft_ms": r.get("ttft_ms", 50),
            "is_stream": True,
            "prompt_tokens": r.get("prompt_tokens", 100),
            "completion_tokens": r.get("completion_tokens", 10),
            "total_tokens": r.get("total_tokens", 110),
            "cached_tokens": r.get("cached_tokens", 0),
            "prefill_tokens": r.get("prefill_tokens", 100),
            "session_id": r.get("session_id"),
            "session_source": r.get("session_source", "prompt_regex"),
            "experiment_group": r.get("experiment_group"),
            "run_tag": r.get("run_tag"),
            "round_tag": r.get("round_tag"),
            "skill_tag": r.get("skill_tag"),
            "request_kind": r.get("request_kind", "generation"),
            "agent_hint_enabled": r.get("agent_hint_enabled", False),
            "instance_id": r.get("instance_id"),
            "upstream_request_id": r.get("upstream_request_id"),
        }
        insert_log(data)


def test_compare_and_filters(db):
    _insert([
        {"experiment_group": "OFF", "agent_hint_enabled": False, "latency_ms": 100, "cached_tokens": 0},
        {"experiment_group": "OFF", "agent_hint_enabled": False, "latency_ms": 300, "cached_tokens": 0},
        {"experiment_group": "ON", "agent_hint_enabled": True, "latency_ms": 80, "cached_tokens": 60},
        {"experiment_group": "ON", "agent_hint_enabled": True, "latency_ms": 120, "cached_tokens": 40},
    ])
    res = compare_stats(group_by="experiment_group", hours=24)
    by = {g["group"]: g for g in res["groups"]}
    assert by["OFF"]["requests"] == 2
    assert by["ON"]["requests"] == 2
    assert by["OFF"]["latency_ms"]["avg"] == 200.0
    assert by["ON"]["cache_hit_ratio"] == 50.0  # (60+40)/(100+100)
    assert by["ON"]["prefill_tokens"] == 200.0

    hint = compare_stats(group_by="agent_hint_enabled", hours=24)
    names = {g["group"] for g in hint["groups"]}
    assert names == {"hint_on", "hint_off"}

    items = query_logs(agent_hint_enabled=True)["items"]
    assert len(items) == 2 and all(i["agent_hint_enabled"] == 1 for i in items)

    items = query_logs(experiment_group="OFF")["items"]
    assert len(items) == 2


def test_compare_scope_excludes_manage_and_errors_from_latency(db):
    _insert([
        {"skill_tag": "A", "request_kind": "generation", "latency_ms": 100, "status_code": 200},
        {"skill_tag": "A", "request_kind": "generation", "latency_ms": 900, "status_code": 500},
        {"skill_tag": "A", "request_kind": "manage", "latency_ms": 5, "status_code": 200},
        {"skill_tag": "B", "request_kind": "generation", "latency_ms": 200, "status_code": 200},
    ])
    res = compare_stats(group_by="skill_tag", hours=24)
    by = {g["group"]: g for g in res["groups"]}
    assert "unknown" not in by  # manage excluded by default
    assert by["A"]["requests"] == 2
    assert by["A"]["errors"] == 1
    assert by["A"]["error_rate"] == 50.0
    assert by["A"]["latency_ms"]["avg"] == 100.0  # 错误请求不计入延迟分布
    assert by["B"]["latency_ms"]["avg"] == 200.0

    incl = compare_stats(group_by="skill_tag", hours=24, include_errors=True)
    by2 = {g["group"]: g for g in incl["groups"]}
    assert by2["A"]["latency_ms"]["avg"] == 500.0  # (100+900)/2

    mg = compare_stats(group_by="skill_tag", hours=24, include_manage=True)
    total = sum(g["requests"] for g in mg["groups"])
    assert total == 4


def test_update_log_instance(db):
    _insert([{"session_id": "s", "experiment_group": "G"}])
    row = query_logs()["items"][0]
    assert row["instance_id"] is None
    assert update_log_instance(row["id"], 3) is True
    row = query_logs()["items"][0]
    assert int(row["instance_id"]) == 3
