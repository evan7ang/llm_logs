"""推理实例解析（尽量放在日志阶段，不影响转发路径）。

支持三种来源：
- header:     直接读上游响应头
- json_path:  读上游响应体 JSON 的字段（点分路径）
- log_tail:   后台跟随调度日志，解析 req_id -> instance 映射（如 Motor ctrl 日志）

log_tail 模式的关联键：上游响应 id（去掉 chatcmpl-/cmpl- 前缀）即调度日志中的 req_id。
未命中时请求入队，由后台线程在 TTL 内重试并回填 DB。
"""
from __future__ import annotations

import logging
import os
import queue
import re
import signal
import subprocess
import threading
import time
from typing import Any, Optional

from app.config import Config, InstanceResolveCfg

logger = logging.getLogger("llm_gateway.instance")


def parse_instance_line(pattern: re.Pattern, line: str) -> Optional[tuple[str, int]]:
    """从一行日志解析 (req_id, instance)。解析失败返回 None。"""
    m = pattern.search(line)
    if not m:
        return None
    gd = m.groupdict()
    req_id = gd.get("req_id")
    inst = gd.get("instance")
    if not req_id or inst is None:
        return None
    try:
        return req_id, int(inst)
    except (TypeError, ValueError):
        return None


def _json_path_get(obj: Any, path: str) -> Any:
    cur = obj
    for seg in (path or "").split("."):
        if not seg:
            continue
        if isinstance(cur, dict):
            cur = cur.get(seg)
        else:
            return None
    return cur


def resolve_from_response(cfg: InstanceResolveCfg, resp_headers: dict[str, Any] | None,
                          response_json: Any) -> Optional[int]:
    """header / json_path 模式：直接从响应解析实例号。"""
    if not cfg.enabled or cfg.mode not in ("header", "json_path"):
        return None
    if cfg.mode == "header":
        if not resp_headers:
            return None
        for k, v in resp_headers.items():
            if str(k).lower() == cfg.header:
                try:
                    return int(str(v).strip())
                except (TypeError, ValueError):
                    return None
        return None
    val = _json_path_get(response_json, cfg.json_path)
    try:
        return int(val) if val is not None and str(val) != "" else None
    except (TypeError, ValueError):
        return None


class InstanceResolver:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._sig: tuple | None = None
        self._pattern: re.Pattern | None = None
        self._cfg: InstanceResolveCfg | None = None
        self._map: dict[str, tuple[int, float]] = {}
        self._tailer: threading.Thread | None = None
        self._stop = threading.Event()
        self._proc: subprocess.Popen | None = None
        self._pending: "queue.Queue[tuple[int, str]]" = queue.Queue()
        self._reconciler: threading.Thread | None = None

    # ---- 配置同步（支持热重载）----
    def start(self, cfg: InstanceResolveCfg) -> None:
        """应用启动时调用：立刻开始日志跟随，避免首个请求错过调度日志。"""
        self._sync(cfg)

    def _sync(self, cfg: InstanceResolveCfg) -> None:
        sig = (cfg.enabled, cfg.mode, cfg.log_command, cfg.log_regex, cfg.ttl_seconds)
        with self._lock:
            if sig == self._sig:
                self._cfg = cfg
                return
            self._sig = sig
            self._cfg = cfg
            self._stop_tailer_locked()
            self._pattern = None
            if cfg.enabled and cfg.mode == "log_tail" and cfg.log_command:
                try:
                    self._pattern = re.compile(cfg.log_regex)
                except re.error as e:
                    logger.warning("instance_resolve.log_regex 非法，实例解析关闭: %s", e)
                    self._pattern = None
                if self._pattern is not None:
                    self._stop.clear()
                    self._tailer = threading.Thread(
                        target=self._tail_loop, args=(cfg.log_command, self._pattern),
                        name="instance-log-tail", daemon=True)
                    self._tailer.start()
                    logger.info("实例解析日志跟随已启动: %s", cfg.log_command)
        self._ensure_reconciler()

    def stop(self) -> None:
        """停止日志跟随与后台线程（应用关闭时调用）。"""
        with self._lock:
            self._stop_tailer_locked()
            self._sig = None

    def _terminate_proc(self, proc: subprocess.Popen | None) -> None:
        if proc is None:
            return
        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except Exception:
            try:
                proc.terminate()
            except Exception:
                pass

    def _stop_tailer_locked(self) -> None:
        self._stop.set()
        self._terminate_proc(self._proc)
        self._proc = None
        self._tailer = None

    # ---- 后台日志跟随 ----
    def _tail_loop(self, command: str, pattern: re.Pattern) -> None:
        while not self._stop.is_set():
            try:
                proc = subprocess.Popen(
                    command, shell=True, stdout=subprocess.PIPE,
                    stderr=subprocess.DEVNULL, text=True, bufsize=1,
                    start_new_session=True)
                self._proc = proc
                assert proc.stdout is not None
                for line in proc.stdout:
                    if self._stop.is_set():
                        break
                    hit = parse_instance_line(pattern, line)
                    if hit:
                        req_id, inst = hit
                        self._map[req_id] = (inst, time.time())
                        self._gc()
            except Exception as e:
                logger.warning("实例解析日志跟随异常，2s 后重试: %s", e)
            finally:
                if self._proc is not None:
                    self._terminate_proc(self._proc)
                    self._proc = None
            if not self._stop.is_set():
                self._stop.wait(2.0)

    def _gc(self) -> None:
        ttl = (self._cfg.ttl_seconds if self._cfg else 900)
        now = time.time()
        if len(self._map) < 5000:
            return
        for k, (_, ts) in list(self._map.items()):
            if now - ts > ttl:
                self._map.pop(k, None)

    # ---- 查询 / 回填 ----
    def resolve(self, req_id: Optional[str], cfg: Optional[InstanceResolveCfg] = None) -> Optional[int]:
        if cfg is not None:
            self._sync(cfg)
        if not req_id:
            return None
        with self._lock:
            hit = self._map.get(req_id)
        return hit[0] if hit else None

    def enqueue(self, log_id: int, req_id: Optional[str], cfg: Optional[InstanceResolveCfg] = None) -> None:
        if not req_id:
            return
        if cfg is not None:
            self._sync(cfg)
        if self._cfg is None or self._cfg.mode != "log_tail":
            return
        self._pending.put((int(log_id), str(req_id)))
        self._ensure_reconciler()

    def _ensure_reconciler(self) -> None:
        with self._lock:
            cfg = self._cfg
            if cfg is None or cfg.mode != "log_tail":
                return
            if self._reconciler is not None and self._reconciler.is_alive():
                return
            self._reconciler = threading.Thread(
                target=self._reconcile_loop, name="instance-reconcile", daemon=True)
            self._reconciler.start()

    def _reconcile_loop(self) -> None:
        from app.db import update_log_instance

        retry: list[tuple[int, str, float]] = []
        while True:
            timeout = 1.0
            try:
                log_id, req_id = self._pending.get(timeout=timeout)
                retry.append((log_id, req_id, time.time()))
            except queue.Empty:
                pass
            now = time.time()
            ttl = (self._cfg.ttl_seconds if self._cfg else 900)
            keep: list[tuple[int, str, float]] = []
            for log_id, req_id, first in retry:
                inst = self.resolve(req_id)
                if inst is not None:
                    try:
                        update_log_instance(log_id, inst)
                    except Exception as e:
                        logger.warning("实例回填失败 log_id=%s: %s", log_id, e)
                elif now - first < ttl:
                    keep.append((log_id, req_id, first))
            retry = keep
            # 空闲且无待处理时退出，后续 enqueue 会重新拉起
            if not retry and self._pending.empty():
                time.sleep(timeout)
                if self._pending.empty():
                    with self._lock:
                        self._reconciler = None
                    return


instance_resolver = InstanceResolver()
