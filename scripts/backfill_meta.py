"""一次性回填历史日志的新增列（session 来源/实验组/agent-hint 开关/prefill/上游请求ID）。

只处理 session_source 为空的行；instance_id 无法从历史 ctrl 日志恢复，保持空。
用法： cd llm_logs && .venv/bin/python scripts/backfill_meta.py
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.config import get_config_manager  # noqa: E402
from app.core import request_meta  # noqa: E402
from app.db import _conn  # noqa: E402


def _num(v):
    try:
        return int(float(v)) if v is not None and str(v) != "" else None
    except (TypeError, ValueError):
        return None


def main() -> int:
    cfg = get_config_manager().current
    conn = _conn()
    try:
        ids = [r[0] for r in conn.execute(
            "SELECT id FROM request_logs "
            "WHERE session_source IS NULL OR run_tag IS NULL OR request_kind IS NULL "
            "ORDER BY id")]
    finally:
        conn.close()
    print(f"待回填: {len(ids)} 行")
    done = 0
    for i in range(0, len(ids), 200):
        batch = ids[i:i + 200]
        conn = _conn()
        try:
            q = ",".join("?" * len(batch))
            rows = conn.execute(
                f"SELECT id, session_id, parent_session_id, request_body, response_body, "
                f"prompt_tokens, cached_tokens FROM request_logs WHERE id IN ({q})", batch
            ).fetchall()
            for r in rows:
                try:
                    body = json.loads(r["request_body"]) if r["request_body"] else {}
                except Exception:
                    body = {}
                hint_on = request_meta.is_agent_hint_enabled(body, {})
                sid = r["session_id"] or ""
                src = "agent_hint" if sid else ""
                pid = r["parent_session_id"] or ""
                if not sid:
                    sid2, pid2, src2 = request_meta.extract_session(body, {}, cfg)
                    if sid2:
                        sid, pid, src = sid2, pid or pid2, src2
                grp = request_meta.extract_group(body, {}, sid, hint_on, cfg)
                parsed = request_meta.parse_session_id(sid, cfg)
                kind = request_meta.classify_request(body, sid)
                prefill = request_meta.compute_prefill(
                    _num(r["prompt_tokens"]), _num(r["cached_tokens"]))
                req_id = None
                if r["response_body"]:
                    try:
                        req_id = json.loads(r["response_body"]).get("id")
                    except Exception:
                        req_id = None
                conn.execute(
                    """UPDATE request_logs SET session_id=?, parent_session_id=?, session_source=?,
                       experiment_group=?, run_tag=?, round_tag=?, skill_tag=?, request_kind=?,
                       agent_hint_enabled=?, prefill_tokens=?,
                       upstream_request_id=COALESCE(upstream_request_id, ?)
                       WHERE id=?""",
                    (sid, pid, src or "", grp, parsed.get("run"), parsed.get("round"),
                     parsed.get("skill"), kind, 1 if hint_on else 0, prefill, req_id, r["id"]))
                done += 1
            conn.commit()
        finally:
            conn.close()
        print(f"  {min(i + 200, len(ids))}/{len(ids)}")
    print(f"完成: {done} 行")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
