"""任务调度与状态持久化。

设计要点：
- SQLite (WAL) 落库，单连接 + RLock，跨线程安全。
- ThreadPoolExecutor 执行同步阻塞的下载流水线，并发数由 MAX_WORKERS 控制；
  独立上传重试线程池避免与下载队列互相阻塞。
- 每个任务一个 threading.Event 用于取消；下载与上传链路均通过 cancel 回调感知。
- SSE 事件通过 asyncio 事件循环 call_soon_threadsafe 推送，不阻塞工作线程。
"""

import asyncio
import os
import re
import sqlite3
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlparse

from baidu_netdisk import sanitize_error
from exceptions import DownloadCancelled

ACTIVE_STATUSES = ("pending", "running")
MAX_SUBSCRIBERS = 50

_VALID_TASK_COLS = frozenset({
    "url", "video_key", "title", "status", "stage", "progress", "message",
    "error", "output_path", "upload_status", "upload_progress", "upload_error",
    "upload_path", "upload_retries", "upload_started_at", "upload_finished_at",
    "upload_bytes", "upload_chunks", "upload_verified", "local_deleted",
    "local_deleted_at", "created_at", "started_at", "finished_at", "updated_at",
})


def video_key(url: str) -> str:
    """把 URL 归一化为安全小写番号，用于去重。

    https://jable.tv/videos/IPX-486/?x=1  →  ipx-486
    http://www.jable.tv/videos/ipx-486/   →  ipx-486
    """
    try:
        path = urlparse(url.strip()).path
    except Exception:
        path = url.strip().split("?")[0]
    parts = [p for p in path.split("/") if p]
    if not parts:
        return ""
    cleaned = re.sub(r"[^\w\-.]", "_", parts[-1]).strip(".").lower()
    if cleaned in ("", ".", ".."):
        return ""
    return cleaned


def _local_mp4_path(folder: str | None) -> str | None:
    """定位下载目录下的最终成品 mp4，兼容尾部斜杠与混用路径分隔符。"""
    if not folder or not os.path.isdir(folder):
        return None
    norm = os.path.normpath(folder)
    name = os.path.basename(norm)
    if not name or name in (".", ".."):
        return None
    candidate = os.path.join(norm, name + ".mp4")
    if os.path.isfile(candidate) and os.path.getsize(candidate) > 0:
        return candidate
    return None


class TaskService:
    def __init__(self, db_path: str, download_dir: str, max_workers: int = 2):
        self.db_path = db_path
        self.download_dir = download_dir
        os.makedirs(os.path.dirname(db_path) or ".", exist_ok=True)
        os.makedirs(download_dir, exist_ok=True)

        self._lock = threading.RLock()
        self._sub_lock = threading.Lock()
        self._closed = False
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA busy_timeout=5000")
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS tasks (
                    id          TEXT PRIMARY KEY,
                    url         TEXT NOT NULL,
                    video_key   TEXT,
                    title       TEXT,
                    status      TEXT NOT NULL,
                    stage       TEXT NOT NULL DEFAULT '',
                    progress    INTEGER NOT NULL DEFAULT 0,
                    message     TEXT NOT NULL DEFAULT '',
                    error       TEXT,
                    output_path TEXT,
                    upload_status TEXT NOT NULL DEFAULT 'disabled',
                    upload_progress INTEGER NOT NULL DEFAULT 0,
                    upload_error TEXT,
                    upload_path TEXT,
                    upload_retries INTEGER NOT NULL DEFAULT 0,
                    upload_started_at REAL,
                    upload_finished_at REAL,
                    upload_bytes INTEGER,
                    upload_chunks INTEGER,
                    upload_verified INTEGER NOT NULL DEFAULT 0,
                    local_deleted INTEGER NOT NULL DEFAULT 0,
                    local_deleted_at REAL,
                    created_at  REAL NOT NULL,
                    started_at  REAL,
                    finished_at REAL,
                    updated_at  REAL NOT NULL
                )
                """
            )
            # 兼容已有数据库：缺列则补
            existing = {r[1] for r in self._conn.execute("PRAGMA table_info(tasks)")}
            for col, ddl in (
                ("video_key", "TEXT"),
                ("upload_status", "TEXT NOT NULL DEFAULT 'disabled'"),
                ("upload_progress", "INTEGER NOT NULL DEFAULT 0"),
                ("upload_error", "TEXT"),
                ("upload_path", "TEXT"),
                ("upload_retries", "INTEGER NOT NULL DEFAULT 0"),
                ("upload_started_at", "REAL"),
                ("upload_finished_at", "REAL"),
                ("upload_bytes", "INTEGER"),
                ("upload_chunks", "INTEGER"),
                ("upload_verified", "INTEGER NOT NULL DEFAULT 0"),
                ("local_deleted", "INTEGER NOT NULL DEFAULT 0"),
                ("local_deleted_at", "REAL"),
            ):
                if col not in existing:
                    self._conn.execute(f"ALTER TABLE tasks ADD COLUMN {col} {ddl}")
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS upload_logs (
                    id         INTEGER PRIMARY KEY AUTOINCREMENT,
                    task_id    TEXT NOT NULL,
                    ts         REAL NOT NULL,
                    phase      TEXT NOT NULL,
                    level      TEXT NOT NULL DEFAULT 'info',
                    message    TEXT NOT NULL
                )
                """
            )
            self._conn.execute("CREATE INDEX IF NOT EXISTS idx_upload_logs_task ON upload_logs(task_id, ts)")
            # 回填旧记录的 video_key
            rows = self._conn.execute("SELECT id, url FROM tasks WHERE video_key IS NULL OR video_key=''").fetchall()
            for r in rows:
                self._conn.execute("UPDATE tasks SET video_key=? WHERE id=?", (video_key(r["url"]), r["id"]))
            self._conn.execute("CREATE INDEX IF NOT EXISTS idx_tasks_video_key ON tasks(video_key)")
            self._conn.execute("CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks(status)")
            self._conn.execute("CREATE INDEX IF NOT EXISTS idx_tasks_created ON tasks(created_at DESC)")
            self._conn.commit()

        self._executor = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="jable-dl")
        self._upload_executor = ThreadPoolExecutor(
            max_workers=max(1, min(2, max_workers)), thread_name_prefix="jable-up"
        )
        self._cancel_events: dict[str, threading.Event] = {}
        self._futures: dict[str, object] = {}
        self._subscribers: list[asyncio.Queue] = []
        self._loop: asyncio.AbstractEventLoop | None = None
        self._last_emit: dict[str, tuple[float, int, str]] = {}

        # 自动重试/巡检/清理配置
        self.upload_retry_max = max(0, int(os.environ.get("UPLOAD_RETRY_MAX", "3")))
        self.cleanup_days = max(0, int(os.environ.get("TASK_RETENTION_DAYS", "30")))
        self.verify_interval = max(0, int(os.environ.get("NETDISK_VERIFY_INTERVAL", "3600")))
        self._stop = threading.Event()
        self._janitor = threading.Thread(
            target=self._janitor_loop, daemon=True, name="jable-janitor"
        )
        self._janitor.start()

        # 进程重启后：残留的 running 视为失败，pending 重新入队；
        # 上传中途中断的任务标记 failed，避免永远卡在 uploading
        with self._lock:
            now = time.time()
            self._conn.execute(
                "UPDATE tasks SET status='failed', error='服务重启导致任务中断', "
                "finished_at=?, updated_at=? WHERE status='running'",
                (now, now),
            )
            interrupted = [
                r["id"] for r in self._conn.execute(
                    "SELECT id FROM tasks WHERE upload_status='uploading'"
                ).fetchall()
            ]
            for tid in interrupted:
                self._conn.execute(
                    "UPDATE tasks SET upload_status='failed', "
                    "upload_error='服务重启导致上传中断，可手动重试', "
                    "upload_finished_at=?, updated_at=? WHERE id=?",
                    (now, now, tid),
                )
                self._conn.execute(
                    "INSERT INTO upload_logs (task_id,ts,phase,level,message) VALUES (?,?,?,?,?)",
                    (tid, now, "restart", "error", "服务重启导致上传中断，本地文件已保留"),
                )
            pending = [
                r["id"] for r in self._conn.execute("SELECT id FROM tasks WHERE status='pending'")
            ]
            self._conn.commit()
        for tid in pending:
            self._submit_existing(tid)

    # ---------- 事件循环 ----------
    def bind_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop

    def subscribe(self) -> asyncio.Queue:
        with self._sub_lock:
            if len(self._subscribers) >= MAX_SUBSCRIBERS:
                raise RuntimeError("实时连接数已达上限，请稍后再试")
            q: asyncio.Queue = asyncio.Queue(maxsize=200)
            self._subscribers.append(q)
            return q

    def unsubscribe(self, q: asyncio.Queue) -> None:
        with self._sub_lock:
            if q in self._subscribers:
                self._subscribers.remove(q)

    def _publish(self, event: dict) -> None:
        loop = self._loop
        if loop is None:
            return
        with self._sub_lock:
            subs = list(self._subscribers)
        if not subs:
            return
        for q in subs:
            try:
                loop.call_soon_threadsafe(self._put, q, event)
            except RuntimeError:
                pass

    @staticmethod
    def _put(q: asyncio.Queue, event: dict) -> None:
        try:
            q.put_nowait(event)
        except asyncio.QueueFull:
            try:
                q.get_nowait()
                q.put_nowait(event)
            except asyncio.QueueEmpty:
                pass

    # ---------- 数据库 ----------
    def _row_to_dict(self, row: sqlite3.Row) -> dict:
        d = dict(row)
        if d.get("finished_at") and d.get("started_at"):
            d["duration"] = round(d["finished_at"] - d["started_at"], 1)
        else:
            d["duration"] = None
        return d

    def get(self, task_id: str) -> dict | None:
        with self._lock:
            if self._closed:
                return None
            row = self._conn.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
        return self._row_to_dict(row) if row else None

    def list_tasks(self, status: str | None = None, limit: int = 200) -> list[dict]:
        limit = max(1, min(500, int(limit)))
        with self._lock:
            if self._closed:
                return []
            if status:
                rows = self._conn.execute(
                    "SELECT * FROM tasks WHERE status=? ORDER BY created_at DESC LIMIT ?",
                    (status, limit),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM tasks ORDER BY created_at DESC LIMIT ?", (limit,)
                ).fetchall()
        return [self._row_to_dict(r) for r in rows]

    def stats(self) -> dict:
        with self._lock:
            if self._closed:
                return {
                    "pending": 0, "running": 0, "success": 0, "failed": 0,
                    "cancelled": 0, "total": 0, "uploads": {},
                }
            rows = self._conn.execute(
                "SELECT status, COUNT(*) AS n FROM tasks GROUP BY status"
            ).fetchall()
            uploads = self._conn.execute(
                "SELECT upload_status, COUNT(*) AS n FROM tasks GROUP BY upload_status"
            ).fetchall()
        result = {s: 0 for s in ("pending", "running", "success", "failed", "cancelled")}
        for r in rows:
            result[r["status"]] = r["n"]
        result["total"] = sum(result.values())
        result["uploads"] = {r["upload_status"]: r["n"] for r in uploads}
        return result

    def _update(self, task_id: str, **fields) -> dict | None:
        invalid = set(fields) - _VALID_TASK_COLS
        if invalid:
            raise ValueError(f"非法任务字段: {invalid}")
        fields["updated_at"] = time.time()
        cols = ", ".join(f"{k}=?" for k in fields)
        vals = list(fields.values()) + [task_id]
        with self._lock:
            if self._closed:
                return None
            cur = self._conn.execute(f"UPDATE tasks SET {cols} WHERE id=?", vals)
            self._conn.commit()
            if cur.rowcount == 0:
                return None
            row = self._conn.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
        if row is None:
            return None
        task = self._row_to_dict(row)
        self._publish({"type": "task", "task": task})
        return task

    # ---------- 任务生命周期 ----------
    def add(self, url: str) -> tuple[dict, bool]:
        """番号级去重。返回 (task, created)。

        created=False 表示复用已有任务，不重新下载。判定顺序：
          1. 同番号 pending/running 或正在上传 → 复用（避免重复排队/竞争）
          2. 同番号 success 且本地文件或网盘副本仍在 → 复用（已完成，跳过）
          3. 同番号 success 但两个副本都没了 → 允许重新下载
          4. failed/cancelled → 允许重试
        """
        key = video_key(url)
        with self._lock:
            if self._closed:
                raise RuntimeError("任务服务已关闭")
            rows = self._conn.execute(
                "SELECT * FROM tasks WHERE video_key=? OR url=? ORDER BY created_at DESC",
                (key or "\x00never", url),
            ).fetchall()

            reuse = None
            for row in rows:
                if row["status"] in ACTIVE_STATUSES or row["upload_status"] == "uploading":
                    return self._row_to_dict(row), False
                if row["status"] == "success" and self._still_has_copy(row):
                    return self._row_to_dict(row), False
                if reuse is None:
                    reuse = row  # 失败/取消/无副本的旧记录 → 原地重置复用

            now = time.time()
            if reuse is not None:
                task_id = reuse["id"]
                self._conn.execute(
                    "UPDATE tasks SET url=?, video_key=?, title=?, status='pending', stage='', progress=0, "
                    "message='', error=NULL, output_path=NULL, upload_status='disabled', upload_progress=0, "
                    "upload_error=NULL, upload_path=NULL, upload_retries=0, upload_started_at=NULL, "
                    "upload_finished_at=NULL, upload_bytes=NULL, upload_chunks=NULL, upload_verified=0, "
                    "local_deleted=0, local_deleted_at=NULL, started_at=NULL, finished_at=NULL, "
                    "created_at=?, updated_at=? WHERE id=?",
                    (url, key, key or url.rstrip("/").split("/")[-1] or task_id, now, now, task_id),
                )
                self._conn.execute("DELETE FROM upload_logs WHERE task_id=?", (task_id,))
            else:
                task_id = uuid.uuid4().hex[:12]
                name = key or url.rstrip("/").split("/")[-1] or task_id
                self._conn.execute(
                    "INSERT INTO tasks (id,url,video_key,title,status,created_at,updated_at) "
                    "VALUES (?,?,?,?,'pending',?,?)",
                    (task_id, url, key, name, now, now),
                )
            self._conn.commit()
            row = self._conn.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
            task = self._row_to_dict(row)

        self._publish({"type": "task", "task": task})
        self._submit_existing(task_id)
        return task, True

    def _still_has_copy(self, row: sqlite3.Row) -> bool:
        """成功任务是否仍有可用副本：本地 mp4 存在且非空，或网盘上传成功。"""
        if _local_mp4_path(row["output_path"]):
            return True
        return row["upload_status"] == "success"

    def _submit_existing(self, task_id: str) -> None:
        with self._lock:
            self._cancel_events[task_id] = threading.Event()
        future = self._executor.submit(self._run, task_id)
        self._futures[task_id] = future
        future.add_done_callback(lambda _f: self._futures.pop(task_id, None))

    def cancel(self, task_id: str) -> bool:
        """原子取消运行中或待开始的任务，防止与工作线程状态更新发生竞争。"""
        now = time.time()
        with self._lock:
            if self._closed:
                return False
            cur = self._conn.execute(
                "UPDATE tasks SET status='cancelled', stage='cancelled', "
                "message='用户取消', finished_at=?, updated_at=? "
                "WHERE id=? AND status IN ('pending', 'running')",
                (now, now, task_id),
            )
            self._conn.commit()
            if cur.rowcount == 0:
                return False
            event = self._cancel_events.get(task_id)
            if event:
                event.set()
            row = self._conn.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
        if row is not None:
            self._publish({"type": "task", "task": self._row_to_dict(row)})
        return True

    def remove(self, task_id: str) -> bool:
        """删除任务记录及其上传日志；若任务仍在运行则先发取消信号。"""
        with self._lock:
            if self._closed:
                return False
            event = self._cancel_events.get(task_id)
            if event:
                event.set()
            self._conn.execute("DELETE FROM upload_logs WHERE task_id=?", (task_id,))
            cur = self._conn.execute("DELETE FROM tasks WHERE id=?", (task_id,))
            self._conn.commit()
            removed = cur.rowcount > 0
        if removed:
            self._publish({"type": "removed", "id": task_id})
        return removed

    def _run(self, task_id: str) -> None:
        with self._lock:
            if self._closed:
                return
            cancel_event = self._cancel_events.get(task_id)
            if cancel_event is None or cancel_event.is_set():
                return
            now = time.time()
            cur = self._conn.execute(
                "UPDATE tasks SET status='running', started_at=?, stage='init', progress=2, "
                "message='初始化下载任务', updated_at=? WHERE id=? AND status='pending'",
                (now, now, task_id),
            )
            self._conn.commit()
            if cur.rowcount == 0:
                return
            row = self._conn.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
            task = self._row_to_dict(row) if row else None

        if not task:
            return
        self._publish({"type": "task", "task": task})

        def check_cancel() -> bool:
            return bool(self._stop.is_set() or (cancel_event and cancel_event.is_set()))

        def progress(stage: str, pct: int, detail: str = "") -> None:
            if check_cancel():
                raise DownloadCancelled()
            pct = max(0, min(100, int(pct)))
            now_ts = time.time()
            last = self._last_emit.get(task_id, (0.0, -1, ""))
            # 节流：进度变化 >=1%、阶段变化或间隔 >=0.5s 才落库 + 推送
            if pct != last[1] or stage != last[2] or now_ts - last[0] >= 0.5:
                self._last_emit[task_id] = (now_ts, pct, stage)
                self._update(task_id, stage=stage, progress=pct, message=detail or stage)

        from download import download

        try:
            output = download(
                task["url"],
                progress=progress,
                cancel=check_cancel,
                base_dir=self.download_dir,
            )
            self._last_emit.pop(task_id, None)
            if check_cancel():
                self._update(
                    task_id,
                    status="cancelled",
                    stage="cancelled",
                    message="用户取消",
                    finished_at=time.time(),
                )
            else:
                self._update(
                    task_id,
                    status="success",
                    stage="done",
                    progress=100,
                    message="下载完成",
                    output_path=output,
                    finished_at=time.time(),
                )
                self._upload_after_success(task_id, output, already_claimed=False)
        except DownloadCancelled:
            self._last_emit.pop(task_id, None)
            self._update(
                task_id,
                status="cancelled",
                stage="cancelled",
                message="服务停止" if self._stop.is_set() else "用户取消",
                finished_at=time.time(),
            )
        except Exception as exc:  # noqa: BLE001 - 任务失败必须落库，不能静默
            self._last_emit.pop(task_id, None)
            if check_cancel():
                self._update(
                    task_id,
                    status="cancelled",
                    stage="cancelled",
                    message="服务停止" if self._stop.is_set() else "用户取消",
                    finished_at=time.time(),
                )
            else:
                safe_msg = sanitize_error(f"{type(exc).__name__}: {exc}")
                self._update(
                    task_id,
                    status="failed",
                    stage="error",
                    error=safe_msg,
                    message="下载失败",
                    finished_at=time.time(),
                )
        finally:
            with self._lock:
                self._cancel_events.pop(task_id, None)

    # ---------- 上传日志 ----------
    def log_upload(self, task_id: str, phase: str, message: str, level: str = "info") -> None:
        safe_msg = sanitize_error(message)
        now = time.time()
        with self._lock:
            if self._closed:
                return
            self._conn.execute(
                "INSERT INTO upload_logs (task_id,ts,phase,level,message) VALUES (?,?,?,?,?)",
                (task_id, now, phase, level, safe_msg),
            )
            self._conn.commit()
        self._publish({
            "type": "upload_log",
            "task_id": task_id,
            "ts": now,
            "phase": phase,
            "level": level,
            "message": safe_msg,
        })

    def upload_logs(self, task_id: str, limit: int = 200) -> list[dict]:
        limit = max(1, min(500, int(limit)))
        with self._lock:
            if self._closed:
                return []
            rows = self._conn.execute(
                "SELECT * FROM upload_logs WHERE task_id=? ORDER BY ts, id LIMIT ?",
                (task_id, limit),
            ).fetchall()
        return [dict(r) for r in rows]

    # ---------- 百度网盘上传 ----------
    def _upload_after_success(self, task_id: str, folder: str, *, already_claimed: bool = False) -> None:
        """下载成功后上传该目录下的最终 mp4。上传失败只记录状态，不改任务成功状态。"""
        from baidu_netdisk import get_client

        client = get_client()
        if not client.enabled:
            self._update(task_id, upload_status="disabled", message="下载完成（网盘上传未配置）")
            return

        video = _local_mp4_path(folder)
        if not video:
            self._update(
                task_id,
                upload_status="failed",
                upload_error="未找到最终 mp4 文件，跳过上传",
                upload_finished_at=time.time(),
            )
            return

        size = os.path.getsize(video)
        if not already_claimed:
            # 原子占位，防止同一任务被手动/自动重试并发重复上传
            now = time.time()
            with self._lock:
                if self._closed:
                    return
                cur = self._conn.execute(
                    "UPDATE tasks SET upload_status='uploading', upload_progress=0, "
                    "upload_started_at=?, upload_bytes=?, upload_error=NULL, "
                    "message='正在上传至百度网盘', updated_at=? "
                    "WHERE id=? AND upload_status != 'uploading'",
                    (now, size, now, task_id),
                )
                self._conn.commit()
                if cur.rowcount == 0:
                    return
                row = self._conn.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
            if row is not None:
                self._publish({"type": "task", "task": self._row_to_dict(row)})
        else:
            self._update(
                task_id,
                upload_status="uploading",
                upload_progress=0,
                upload_started_at=time.time(),
                upload_bytes=size,
                upload_error=None,
                message="正在上传至百度网盘",
            )

        self.log_upload(task_id, "start", f"开始上传: {os.path.basename(video)} ({size} 字节)")

        def upload_progress(pct: int, detail: str) -> None:
            last = self._last_emit.get(task_id + ":upload", (0.0, -1, ""))
            now_ts = time.time()
            if pct != last[1] or now_ts - last[0] >= 0.5 or pct == 100:
                self._last_emit[task_id + ":upload"] = (now_ts, pct, "upload")
                self._update(task_id, upload_progress=pct, message=detail)
                if pct in (0, 5, 25, 50, 75, 95, 100):
                    self.log_upload(task_id, "progress", f"{pct}% {detail}")

        def upload_cancel() -> bool:
            return self._stop.is_set()

        try:
            result = client.upload(video, progress=upload_progress, cancel=upload_cancel)
            remote_path = result.get("path") or client._remote_path(video)
            chunks_count = result.get("chunks")
            self.log_upload(
                task_id,
                "uploaded",
                f"上传接口返回成功: {remote_path}（秒传={result.get('rapid', False)}）",
            )

            # 复核：百度 API 列出目标目录，确认文件存在且 size 一致
            verified = client.verify_upload(remote_path, size)
            if not verified:
                raise RuntimeError(f"网盘复核失败：{remote_path} 不存在或大小不一致，本地文件不删除")
            self.log_upload(task_id, "verified", f"复核通过: {remote_path} size={size}", level="ok")
            self._update(
                task_id,
                upload_verified=1,
                upload_path=remote_path,
                upload_chunks=chunks_count,
            )

            # 复核通过才删本地
            try:
                os.remove(video)
                self.log_upload(task_id, "local_deleted", f"已删除本地文件: {os.path.basename(video)}", level="ok")
                # 目录清空后一并删除（封面等残留文件保留，不误删）
                try:
                    norm_folder = os.path.normpath(folder)
                    if os.path.isdir(norm_folder) and not os.listdir(norm_folder):
                        os.rmdir(norm_folder)
                        self.log_upload(task_id, "local_dir_removed", f"已删除空目录: {norm_folder}", level="ok")
                except OSError:
                    pass
                self._update(
                    task_id,
                    local_deleted=1,
                    local_deleted_at=time.time(),
                    upload_status="success",
                    upload_progress=100,
                    upload_path=remote_path,
                    upload_chunks=chunks_count,
                    upload_error=None,
                    upload_finished_at=time.time(),
                    message="已上传网盘并清理本地文件",
                )
            except OSError as e:
                self.log_upload(task_id, "local_delete_failed", f"本地删除失败: {e}", level="error")
                self._update(
                    task_id,
                    upload_status="success",
                    upload_progress=100,
                    upload_path=remote_path,
                    upload_chunks=chunks_count,
                    upload_finished_at=time.time(),
                    message="已上传网盘，本地删除失败（文件保留）",
                    upload_error=f"本地删除失败: {e}",
                )
        except DownloadCancelled:
            self.log_upload(task_id, "cancelled", "服务停止导致上传中断，本地文件已保留", level="error")
            self._update(
                task_id,
                upload_status="failed",
                upload_error="服务停止导致上传中断，可手动重试",
                message="网盘上传已中断，本地文件已保留",
                upload_finished_at=time.time(),
            )
        except Exception as exc:  # noqa: BLE001 - 上传失败不能影响下载成功，本地文件必须保留
            safe_err = sanitize_error(f"{type(exc).__name__}: {exc}")
            self.log_upload(task_id, "failed", safe_err, level="error")
            self._update(
                task_id,
                upload_status="failed",
                upload_error=safe_err,
                message="网盘上传失败，本地文件已保留",
                upload_finished_at=time.time(),
            )
        finally:
            self._last_emit.pop(task_id + ":upload", None)

    def retry_upload_detail(self, task_id: str) -> tuple[bool, str]:
        """手动重试上传已完成的下载，原子防重入并返回清晰原因。"""
        from baidu_netdisk import get_client

        client = get_client()
        if not client.enabled:
            return False, "百度网盘未授权或已禁用上传"

        now = time.time()
        with self._lock:
            if self._closed:
                return False, "服务已关闭"
            row = self._conn.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
            if not row:
                return False, "任务不存在"
            if row["status"] != "success":
                return False, "任务尚未下载完成，无法上传"
            if row["upload_status"] == "uploading":
                return False, "该任务正在上传中，请勿重复操作"
            if row["local_deleted"]:
                return False, "本地视频文件已清理，无法重试上传"
            folder = row["output_path"]
            if not _local_mp4_path(folder):
                return False, "本地 mp4 文件不存在或为空，无法重试上传"

            cur = self._conn.execute(
                "UPDATE tasks SET upload_status='uploading', upload_progress=0, "
                "upload_retries=0, upload_error=NULL, message='等待上传至百度网盘', updated_at=? "
                "WHERE id=? AND upload_status != 'uploading'",
                (now, task_id),
            )
            self._conn.commit()
            if cur.rowcount == 0:
                return False, "该任务正在上传中，请勿重复操作"
            updated_row = self._conn.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()

        if updated_row is not None:
            self._publish({"type": "task", "task": self._row_to_dict(updated_row)})
        future = self._upload_executor.submit(
            self._upload_after_success, task_id, folder, already_claimed=True
        )
        self._futures[task_id + ":upload"] = future
        future.add_done_callback(lambda _f: self._futures.pop(task_id + ":upload", None))
        return True, "ok"

    def retry_upload(self, task_id: str) -> bool:
        """向后兼容的布尔返回值封装。"""
        ok, _ = self.retry_upload_detail(task_id)
        return ok

    # ---------- 后台巡检：自动重试 / 副本复核 / 记录清理 ----------
    def _janitor_loop(self) -> None:
        last_verify = 0.0
        while not self._stop.wait(60):
            try:
                self._retry_failed_uploads()
                if self.cleanup_days:
                    self._cleanup_old_records()
                if self.verify_interval and time.time() - last_verify >= self.verify_interval:
                    self._verify_remote_copies()
                    last_verify = time.time()
            except Exception:  # noqa: BLE001 - 守护线程不能因单次异常退出
                pass

    def _retry_failed_uploads(self) -> None:
        if not self.upload_retry_max:
            return
        from baidu_netdisk import get_client

        if not get_client().enabled:
            return

        claimed: list[tuple[str, str, int, dict]] = []
        now = time.time()
        with self._lock:
            if self._closed:
                return
            rows = self._conn.execute(
                "SELECT id, output_path, upload_retries FROM tasks "
                "WHERE status='success' AND upload_status='failed' "
                "AND upload_error IS NOT NULL AND local_deleted=0 "
                "AND upload_retries < ?",
                (self.upload_retry_max,),
            ).fetchall()
            for row in rows:
                tid = row["id"]
                folder = row["output_path"]
                if not _local_mp4_path(folder):
                    continue
                tries = row["upload_retries"] + 1
                # 先在锁内原子置为 uploading，防止下一次 60s 巡检重复提交
                cur = self._conn.execute(
                    "UPDATE tasks SET upload_status='uploading', upload_progress=0, "
                    "upload_retries=?, upload_error=NULL, message='等待自动重试上传', updated_at=? "
                    "WHERE id=? AND upload_status='failed'",
                    (tries, now, tid),
                )
                if cur.rowcount > 0:
                    updated = self._conn.execute("SELECT * FROM tasks WHERE id=?", (tid,)).fetchone()
                    if updated:
                        claimed.append((tid, folder, tries, self._row_to_dict(updated)))
            if claimed:
                self._conn.commit()

        for tid, folder, tries, task_dict in claimed:
            self._publish({"type": "task", "task": task_dict})
            self.log_upload(tid, "auto_retry", f"自动重试上传（第 {tries}/{self.upload_retry_max} 次）")
            self._upload_executor.submit(
                self._upload_after_success, tid, folder, already_claimed=True
            )

    def _cleanup_old_records(self) -> None:
        cutoff = time.time() - self.cleanup_days * 86400
        with self._lock:
            if self._closed:
                return
            ids = [
                r["id"] for r in self._conn.execute(
                    "SELECT id FROM tasks WHERE created_at < ? AND status IN ('success','failed','cancelled') "
                    "AND upload_status != 'uploading'",
                    (cutoff,),
                ).fetchall()
            ]
            for tid in ids:
                self._conn.execute("DELETE FROM upload_logs WHERE task_id=?", (tid,))
                self._conn.execute("DELETE FROM tasks WHERE id=?", (tid,))
            if ids:
                self._conn.commit()

    def _verify_remote_copies(self) -> None:
        """复核已标记上传成功的任务，网盘文件被删则改标记，避免去重误判。"""
        from baidu_netdisk import get_client

        client = get_client()
        if not client.enabled:
            return
        with self._lock:
            if self._closed:
                return
            rows = self._conn.execute(
                "SELECT id, upload_path, upload_bytes FROM tasks "
                "WHERE upload_status='success' AND upload_path IS NOT NULL"
            ).fetchall()
        for row in rows:
            if self._stop.is_set():
                return
            try:
                ok = client.verify_upload(row["upload_path"], int(row["upload_bytes"] or 0))
                if not ok:
                    tid = row["id"]
                    self.log_upload(tid, "remote_missing", f"网盘副本不存在: {row['upload_path']}", level="error")
                    self._update(
                        tid,
                        upload_status="failed",
                        upload_verified=0,
                        upload_error="网盘副本已不存在，本地文件如保留可重试上传",
                    )
            except Exception:  # noqa: BLE001
                pass

    def shutdown(self) -> None:
        self._stop.set()
        with self._lock:
            for ev in self._cancel_events.values():
                ev.set()
        self._janitor.join(timeout=2)
        self._executor.shutdown(wait=False, cancel_futures=True)
        self._upload_executor.shutdown(wait=False, cancel_futures=True)
        with self._lock:
            self._closed = True
            try:
                self._conn.close()
            except sqlite3.Error:
                pass
