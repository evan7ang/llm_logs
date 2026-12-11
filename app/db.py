"""SQLite 日志存储（WAL 模式）。

每次操作打开独立连接（WAL 下并发安全），避免跨线程/async 问题。
"""
from __future__ import annotations

import json
import logging
import sqlite3
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Optional

logger = logging.getLogger("llm_gateway.db")

SCHEMA = """
CREATE TABLE IF NOT EXISTS request_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts TEXT NOT NULL,                  -- ISO8601
    source_ip TEXT,
    route_name TEXT,
    session_id TEXT,
    parent_session_id TEXT,
    session_source TEXT,
    experiment_group TEXT,
    run_tag TEXT,
    round_tag TEXT,
    skill_tag TEXT,
    request_kind TEXT,
    agent_hint_enabled INTEGER DEFAULT 0,
    upstream_request_id TEXT,
    instance_id INTEGER,
    upstream_url TEXT,
    method TEXT,
    path TEXT,
    model TEXT,
    status_code INTEGER,
    latency_ms INTEGER,
    ttft_ms INTEGER,
    is_stream INTEGER DEFAULT 0,
    prompt_tokens INTEGER,
    completion_tokens INTEGER,
    total_tokens INTEGER,
    cached_tokens INTEGER,
    reasoning_tokens INTEGER,
    prefill_tokens INTEGER,
    request_body TEXT,
    response_body TEXT,
    reasoning TEXT,
    error TEXT,
    client_disconnected INTEGER DEFAULT 0,
    user_agent TEXT
);
CREATE INDEX IF NOT EXISTS idx_logs_ts ON request_logs(ts);
CREATE INDEX IF NOT EXISTS idx_logs_source_ip ON request_logs(source_ip);
CREATE INDEX IF NOT EXISTS idx_logs_model ON request_logs(model);
CREATE INDEX IF NOT EXISTS idx_logs_status ON request_logs(status_code);
"""

_db_path: str = "data/llm_gateway.db"


def init_db(path: str) -> None:
    global _db_path
    _db_path = path
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    conn = _conn()
    try:
        conn.executescript(SCHEMA)
        # 轻量迁移：为旧库补列（数值列显式 INTEGER，历史轻量迁移列仍可能是 TEXT，查询侧统一 CAST）
        migrations = {
            "reasoning": "TEXT",
            "cached_tokens": "TEXT",
            "reasoning_tokens": "TEXT",
            "ttft_ms": "TEXT",
            "session_id": "TEXT",
            "parent_session_id": "TEXT",
            "session_source": "TEXT",
            "experiment_group": "TEXT",
            "run_tag": "TEXT",
            "round_tag": "TEXT",
            "skill_tag": "TEXT",
            "request_kind": "TEXT",
            "agent_hint_enabled": "INTEGER",
            "upstream_request_id": "TEXT",
            "instance_id": "INTEGER",
            "prefill_tokens": "INTEGER",
        }
        cols = {r["name"] for r in conn.execute("PRAGMA table_info(request_logs)")}
        for col, typ in migrations.items():
            if col not in cols:
                conn.execute(f"ALTER TABLE request_logs ADD COLUMN {col} {typ}")
        # 索引在补列之后创建（旧库首次启动时列尚不存在）
        conn.execute("CREATE INDEX IF NOT EXISTS idx_logs_session ON request_logs(session_id)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_logs_group ON request_logs(experiment_group)")
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.commit()
        logger.info("SQLite 已初始化: %s", path)
    finally:
        conn.close()


def _conn() -> sqlite3.Connection:
    conn = sqlite3.connect(_db_path, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA busy_timeout=5000;")
    return conn


def insert_log(data: dict[str, Any]) -> int:
    conn = _conn()
    try:
        cur = conn.execute(
            """INSERT INTO request_logs
            (ts, source_ip, route_name, session_id, parent_session_id, session_source,
             experiment_group, run_tag, round_tag, skill_tag, request_kind,
             agent_hint_enabled, upstream_request_id, instance_id,
             upstream_url, method, path, model,
             status_code, latency_ms, ttft_ms, is_stream, prompt_tokens, completion_tokens,
             total_tokens, cached_tokens, reasoning_tokens, prefill_tokens,
             request_body, response_body, reasoning, error, client_disconnected, user_agent)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                data.get("ts") or datetime.utcnow().isoformat(),
                data.get("source_ip"),
                data.get("route_name"),
                data.get("session_id"),
                data.get("parent_session_id"),
                data.get("session_source"),
                data.get("experiment_group"),
                data.get("run_tag"),
                data.get("round_tag"),
                data.get("skill_tag"),
                data.get("request_kind"),
                1 if data.get("agent_hint_enabled") else 0,
                data.get("upstream_request_id"),
                data.get("instance_id"),
                data.get("upstream_url"),
                data.get("method"),
                data.get("path"),
                data.get("model"),
                data.get("status_code"),
                data.get("latency_ms"),
                data.get("ttft_ms"),
                1 if data.get("is_stream") else 0,
                data.get("prompt_tokens"),
                data.get("completion_tokens"),
                data.get("total_tokens"),
                data.get("cached_tokens"),
                data.get("reasoning_tokens"),
                data.get("prefill_tokens"),
                data.get("request_body"),
                data.get("response_body"),
                data.get("reasoning"),
                data.get("error"),
                1 if data.get("client_disconnected") else 0,
                data.get("user_agent"),
            ),
        )
        conn.commit()
        return int(cur.lastrowid)
    finally:
        conn.close()


def _row_to_dict(row: sqlite3.Row) -> dict:
    d = dict(row)
    return d


def query_logs(
    *,
    keyword: Optional[str] = None,
    source_ip: Optional[str] = None,
    model: Optional[str] = None,
    status: Optional[str] = None,      # 'success' | 'error' | 'all'
    is_stream: Optional[bool] = None,
    route_name: Optional[str] = None,
    session_id: Optional[str] = None,
    session_source: Optional[str] = None,
    experiment_group: Optional[str] = None,
    run_tag: Optional[str] = None,
    round_tag: Optional[str] = None,
    skill_tag: Optional[str] = None,
    request_kind: Optional[str] = None,
    agent_hint_enabled: Optional[bool] = None,
    instance_id: Optional[int] = None,
    start: Optional[str] = None,
    end: Optional[str] = None,
    page: int = 1,
    page_size: int = 20,
) -> dict:
    where: list[str] = []
    params: list[Any] = []
    if keyword:
        where.append("(request_body LIKE ? OR response_body LIKE ? OR model LIKE ?)")
        kw = f"%{keyword}%"
        params += [kw, kw, kw]
    if source_ip:
        where.append("source_ip = ?")
        params.append(source_ip)
    if model:
        where.append("model = ?")
        params.append(model)
    if route_name:
        where.append("route_name = ?")
        params.append(route_name)
    if session_id:
        where.append("session_id = ?")
        params.append(session_id)
    if session_source:
        where.append("session_source = ?")
        params.append(session_source)
    if experiment_group:
        where.append("experiment_group = ?")
        params.append(experiment_group)
    if run_tag:
        where.append("run_tag = ?")
        params.append(run_tag)
    if round_tag:
        where.append("round_tag = ?")
        params.append(round_tag)
    if skill_tag:
        where.append("skill_tag = ?")
        params.append(skill_tag)
    if request_kind:
        where.append("request_kind = ?")
        params.append(request_kind)
    if agent_hint_enabled is not None:
        where.append("CAST(agent_hint_enabled AS INTEGER) = ?")
        params.append(1 if agent_hint_enabled else 0)
    if instance_id is not None:
        where.append("CAST(instance_id AS INTEGER) = ?")
        params.append(int(instance_id))
    if is_stream is not None:
        where.append("is_stream = ?")
        params.append(1 if is_stream else 0)
    if status == "success":
        where.append("status_code >= 200 AND status_code < 300")
    elif status == "error":
        where.append("(status_code IS NULL OR status_code >= 400)")
    if start:
        where.append("ts >= ?")
        params.append(start)
    if end:
        where.append("ts <= ?")
        params.append(end)
    where_sql = (" WHERE " + " AND ".join(where)) if where else ""
    conn = _conn()
    try:
        total = conn.execute(f"SELECT COUNT(*) FROM request_logs{where_sql}", params).fetchone()[0]
        rows = conn.execute(
            f"""SELECT id, ts, source_ip, route_name, session_id, parent_session_id, session_source,
                      experiment_group, run_tag, round_tag, skill_tag, request_kind,
                      agent_hint_enabled, upstream_request_id, instance_id,
                      upstream_url, method, path, model,
                      status_code, latency_ms, ttft_ms, is_stream, prompt_tokens, completion_tokens,
                      total_tokens, cached_tokens, reasoning_tokens, prefill_tokens,
                      error, client_disconnected, user_agent
               FROM request_logs{where_sql}
               ORDER BY id DESC LIMIT ? OFFSET ?""",
            params + [page_size, (page - 1) * page_size],
        ).fetchall()
        return {"items": [_row_to_dict(r) for r in rows], "total": total,
                "page": page, "page_size": page_size}
    finally:
        conn.close()


def export_logs(limit: int = 100) -> list[dict]:
    """取最新 N 条记录（全字段），供导出。"""
    limit = max(1, min(limit, 10000))
    conn = _conn()
    try:
        rows = conn.execute(
            """SELECT id, ts, source_ip, route_name, session_id, parent_session_id, session_source,
                      experiment_group, run_tag, round_tag, skill_tag, request_kind,
                      agent_hint_enabled, upstream_request_id, instance_id,
                      upstream_url, method, path, model, status_code, latency_ms, ttft_ms,
                      is_stream, prompt_tokens, completion_tokens, total_tokens,
                      cached_tokens, reasoning_tokens, prefill_tokens, request_body, response_body,
                      reasoning, error, user_agent
               FROM request_logs ORDER BY id DESC LIMIT ?""",
            (limit,),
        ).fetchall()
        return [_row_to_dict(r) for r in rows]
    finally:
        conn.close()


def get_log(log_id: int) -> Optional[dict]:
    conn = _conn()
    try:
        row = conn.execute("SELECT * FROM request_logs WHERE id = ?", (log_id,)).fetchone()
        return _row_to_dict(row) if row else None
    finally:
        conn.close()


def get_stats(hours: int = 24) -> dict:
    since = (datetime.utcnow() - timedelta(hours=hours)).isoformat()
    conn = _conn()
    try:
        agg = conn.execute(
            f"""SELECT COUNT(*) AS total,
                      COALESCE(SUM(CAST(total_tokens AS INTEGER)),0) AS tokens,
                      COALESCE(SUM(CAST(prompt_tokens AS INTEGER)),0) AS prompt,
                      COALESCE(SUM(CAST(cached_tokens AS INTEGER)),0) AS cached,
                      COALESCE(AVG(CAST(latency_ms AS REAL)),0) AS avg_latency,
                      SUM(CASE WHEN status_code IS NULL OR status_code >= 400 THEN 1 ELSE 0 END) AS errors,
                      COALESCE(SUM(CAST(agent_hint_enabled AS INTEGER)),0) AS hint_on
               FROM request_logs WHERE ts >= ?""",
            (since,),
        ).fetchone()
        total = agg["total"]
        tokens = agg["tokens"]
        avg_lat = round(agg["avg_latency"], 1)
        errors = agg["errors"]
        err_rate = round(errors / total * 100, 1) if total else 0.0
        cache_ratio = round(agg["cached"] / agg["prompt"] * 100, 1) if agg["prompt"] else 0.0
        by_model = [dict(r) for r in conn.execute(
            """SELECT model AS name, COUNT(*) AS count,
                      COALESCE(SUM(total_tokens),0) AS tokens
               FROM request_logs WHERE ts >= ? GROUP BY model ORDER BY count DESC""",
            (since,),
        ).fetchall()]
        by_route = [dict(r) for r in conn.execute(
            """SELECT COALESCE(route_name,'?') AS name, COUNT(*) AS count
               FROM request_logs WHERE ts >= ? GROUP BY route_name ORDER BY count DESC""",
            (since,),
        ).fetchall()]
        return {"hours": hours, "total": total, "total_tokens": tokens,
                "prompt_tokens": agg["prompt"], "cached_tokens": agg["cached"],
                "cache_hit_ratio": cache_ratio, "hint_on": agg["hint_on"],
                "hint_off": total - agg["hint_on"],
                "avg_latency_ms": avg_lat, "error_rate": err_rate,
                "by_model": by_model, "by_route": by_route}
    finally:
        conn.close()


def _pct(values: list[float], p: float) -> float:
    """最近秩分位数（nearest-rank），空列表返回 0。"""
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return float(ordered[0])
    k = max(0, min(len(ordered) - 1, int(round((p / 100.0) * (len(ordered) - 1)))))
    return float(ordered[k])


def _num(v) -> float:
    try:
        return float(v) if v is not None else 0.0
    except (TypeError, ValueError):
        return 0.0


_GROUP_COLUMNS = {
    "experiment_group": "COALESCE(NULLIF(experiment_group, ''), '未分组')",
    "agent_hint_enabled": "CASE WHEN CAST(agent_hint_enabled AS INTEGER)=1 THEN 'hint_on' ELSE 'hint_off' END",
    "instance_id": "COALESCE(CAST(instance_id AS TEXT), 'unknown')",
    "session_source": "COALESCE(NULLIF(session_source, ''), 'none')",
    "run_tag": "COALESCE(NULLIF(run_tag, ''), 'unknown')",
    "round_tag": "COALESCE(NULLIF(round_tag, ''), 'unknown')",
    "skill_tag": "COALESCE(NULLIF(skill_tag, ''), 'unknown')",
    "request_kind": "COALESCE(NULLIF(request_kind, ''), 'unknown')",
}


def _parse_ts(v):
    if not v:
        return None
    try:
        return datetime.fromisoformat(str(v).replace("Z", ""))
    except ValueError:
        return None


def compare_stats(
    *,
    group_by: str = "experiment_group",
    start: Optional[str] = None,
    end: Optional[str] = None,
    hours: int = 24,
    source_ip: Optional[str] = None,
    model: Optional[str] = None,
    include_manage: bool = False,
    include_errors: bool = False,
) -> dict:
    """按维度聚合对照指标（延迟/首Token 分位数、吞吐、token、缓存命中、实例分布等）。

    默认口径：仅数据面 generation 请求；错误率按该口径全部请求计；
    延迟/首Token 分位数只用成功请求（include_errors=True 时纳入错误请求）。
    """
    col = _GROUP_COLUMNS.get(group_by)
    if col is None:
        raise ValueError(f"不支持的 group_by: {group_by}")
    where: list[str] = []
    params: list[Any] = []
    if start:
        where.append("ts >= ?")
        params.append(start)
    else:
        since = (datetime.utcnow() - timedelta(hours=hours)).isoformat()
        where.append("ts >= ?")
        params.append(since)
    if end:
        where.append("ts <= ?")
        params.append(end)
    if source_ip:
        where.append("source_ip = ?")
        params.append(source_ip)
    if model:
        where.append("model = ?")
        params.append(model)
    if not include_manage:
        where.append("COALESCE(NULLIF(request_kind, ''), 'generation') = 'generation'")
    where_sql = (" WHERE " + " AND ".join(where)) if where else ""

    conn = _conn()
    try:
        rows = conn.execute(
            f"""SELECT {col} AS grp, ts, session_id, latency_ms, ttft_ms,
                       prompt_tokens, completion_tokens, total_tokens, cached_tokens,
                       prefill_tokens, status_code, instance_id
                FROM request_logs{where_sql}""",
            params,
        ).fetchall()
    finally:
        conn.close()

    buckets: dict[str, dict] = {}
    for r in rows:
        g = str(r["grp"])
        b = buckets.setdefault(g, {
            "group": g, "requests": 0, "errors": 0,
            "_sessions": set(), "_lat": [], "_ttft": [],
            "prompt_tokens": 0.0, "completion_tokens": 0.0, "total_tokens": 0.0,
            "cached_tokens": 0.0, "prefill_tokens": 0.0, "instances": {},
            "_tmin": None, "_tmax": None,
        })
        b["requests"] += 1
        if r["session_id"]:
            b["_sessions"].add(r["session_id"])
        is_err = r["status_code"] is None or _num(r["status_code"]) >= 400
        if is_err:
            b["errors"] += 1
        if include_errors or not is_err:
            if r["latency_ms"] is not None:
                b["_lat"].append(_num(r["latency_ms"]))
            if r["ttft_ms"] is not None:
                b["_ttft"].append(_num(r["ttft_ms"]))
        for k in ("prompt_tokens", "completion_tokens", "total_tokens",
                  "cached_tokens", "prefill_tokens"):
            b[k] += _num(r[k])
        inst = r["instance_id"]
        ik = str(int(inst)) if inst is not None and str(inst) != "" else "unknown"
        b["instances"][ik] = b["instances"].get(ik, 0) + 1
        ts = _parse_ts(r["ts"])
        if ts is not None:
            if b["_tmin"] is None or ts < b["_tmin"]:
                b["_tmin"] = ts
            if b["_tmax"] is None or ts > b["_tmax"]:
                b["_tmax"] = ts

    groups = []
    for g, b in buckets.items():
        lat = b.pop("_lat")
        ttft = b.pop("_ttft")
        sessions = b.pop("_sessions")
        tmin, tmax = b.pop("_tmin"), b.pop("_tmax")
        duration = (tmax - tmin).total_seconds() if tmin and tmax else 0.0
        prompt = b["prompt_tokens"]
        groups.append({
            **b,
            "sessions": len(sessions),
            "error_rate": round(b["errors"] / b["requests"] * 100, 2) if b["requests"] else 0.0,
            "cache_hit_ratio": round(b["cached_tokens"] / prompt * 100, 2) if prompt else 0.0,
            "prefill_ratio": round(b["prefill_tokens"] / prompt * 100, 2) if prompt else 0.0,
            "start_ts": tmin.isoformat() if tmin else None,
            "end_ts": tmax.isoformat() if tmax else None,
            "duration_s": round(duration, 2),
            "rps": round(b["requests"] / duration, 3) if duration > 0 else 0.0,
            "tokens_per_s": round(b["total_tokens"] / duration, 2) if duration > 0 else 0.0,
            "latency_ms": {
                "avg": round(sum(lat) / len(lat), 1) if lat else 0.0,
                "p50": round(_pct(lat, 50), 1), "p90": round(_pct(lat, 90), 1),
                "p95": round(_pct(lat, 95), 1), "p99": round(_pct(lat, 99), 1),
            },
            "ttft_ms": {
                "avg": round(sum(ttft) / len(ttft), 1) if ttft else 0.0,
                "p50": round(_pct(ttft, 50), 1), "p90": round(_pct(ttft, 90), 1),
                "p95": round(_pct(ttft, 95), 1), "p99": round(_pct(ttft, 99), 1),
            },
        })
    groups.sort(key=lambda x: x["requests"], reverse=True)
    return {"group_by": group_by, "start": start, "end": end, "hours": hours,
            "include_manage": include_manage, "include_errors": include_errors,
            "groups": groups}


def query_sessions(
    *,
    hours: int = 24,
    start: Optional[str] = None,
    end: Optional[str] = None,
    limit: int = 200,
    source_ip: Optional[str] = None,
    model: Optional[str] = None,
) -> dict:
    """按 session 聚合：请求数、token、平均延迟/首Token、实例集合、hint 开关。"""
    where = ["session_id IS NOT NULL", "session_id != ''"]
    params: list[Any] = []
    if start:
        where.append("ts >= ?")
        params.append(start)
    else:
        where.append("ts >= ?")
        params.append((datetime.utcnow() - timedelta(hours=hours)).isoformat())
    if end:
        where.append("ts <= ?")
        params.append(end)
    if source_ip:
        where.append("source_ip = ?")
        params.append(source_ip)
    if model:
        where.append("model = ?")
        params.append(model)
    where_sql = " WHERE " + " AND ".join(where)
    conn = _conn()
    try:
        rows = conn.execute(
            f"""SELECT session_id, experiment_group, session_source,
                       CAST(agent_hint_enabled AS INTEGER) AS hint_on,
                       COUNT(*) AS requests,
                       COALESCE(SUM(CAST(total_tokens AS INTEGER)),0) AS total_tokens,
                       COALESCE(SUM(CAST(cached_tokens AS INTEGER)),0) AS cached_tokens,
                       COALESCE(SUM(CAST(prefill_tokens AS INTEGER)),0) AS prefill_tokens,
                       AVG(CAST(latency_ms AS REAL)) AS avg_latency,
                       AVG(CAST(ttft_ms AS REAL)) AS avg_ttft,
                       MIN(ts) AS first_ts, MAX(ts) AS last_ts,
                       GROUP_CONCAT(DISTINCT CAST(instance_id AS TEXT)) AS instances
                FROM request_logs{where_sql}
                GROUP BY session_id
                ORDER BY last_ts DESC LIMIT ?""",
            params + [max(1, min(limit, 2000))],
        ).fetchall()
        return {"items": [dict(r) for r in rows], "total": len(rows)}
    finally:
        conn.close()


def update_log_instance(log_id: int, instance_id: int) -> bool:
    conn = _conn()
    try:
        cur = conn.execute(
            "UPDATE request_logs SET instance_id = ? WHERE id = ? AND (instance_id IS NULL OR CAST(instance_id AS TEXT)='')",
            (int(instance_id), int(log_id)),
        )
        conn.commit()
        return cur.rowcount > 0
    finally:
        conn.close()


def cleanup_old(days: int) -> int:
    cutoff = (datetime.utcnow() - timedelta(days=days)).isoformat()
    conn = _conn()
    try:
        cur = conn.execute("DELETE FROM request_logs WHERE ts < ?", (cutoff,))
        conn.commit()
        return cur.rowcount
    finally:
        conn.close()


def clear_all_logs() -> int:
    """清空全部请求日志，返回删除条数。"""
    conn = _conn()
    try:
        cur = conn.execute("DELETE FROM request_logs")
        conn.commit()
        return cur.rowcount
    finally:
        conn.close()
