"""JableTVDownload Web API + 管理界面入口。

启动：uvicorn api:app --host 127.0.0.1 --port 8000
（如需跨主机访问，请务必配置 API_KEY 后再绑定 0.0.0.0；仅支持单 worker 进程）
"""

import asyncio
import hmac
import json
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from baidu_netdisk import load_dotenv
from task_service import TaskService

# .env 在模块导入时就加载，让 API_KEY 等配置生效
load_dotenv()

DB_PATH = os.environ.get("TASK_DB", os.path.join(os.getcwd(), "data", "tasks.db"))
DOWNLOAD_DIR = os.environ.get("DOWNLOAD_DIR", os.path.join(os.getcwd(), "downloads"))
MAX_WORKERS = max(1, int(os.environ.get("MAX_WORKERS", "2")))
WEB_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "web")
API_KEY = os.environ.get("API_KEY", "").strip()
MAX_BATCH_SIZE = 100

service = TaskService(DB_PATH, DOWNLOAD_DIR, MAX_WORKERS)


@asynccontextmanager
async def lifespan(app: FastAPI):
    service.bind_loop(asyncio.get_running_loop())
    yield
    service.shutdown()


# OpenAPI / ReDoc 统一挂在 /api/ 前缀下，确保启用 API_KEY 时不会绕过鉴权
app = FastAPI(
    title="JableTVDownload API",
    docs_url="/api/docs",
    redoc_url="/api/redoc",
    openapi_url="/api/openapi.json",
    lifespan=lifespan,
)


def _extract_supplied_key(request: Request) -> str:
    header_key = (request.headers.get("X-API-Key") or "").strip()
    if header_key:
        return header_key
    auth = (request.headers.get("Authorization") or "").strip()
    if auth.lower().startswith("bearer "):
        return auth[7:].strip()
    return (request.query_params.get("api_key") or "").strip()


@app.middleware("http")
async def api_key_guard(request: Request, call_next):
    """API Key 鉴权。未设置 API_KEY 时放行（本机使用）；设置后 /api/* 必须带 key。

    支持 X-API-Key 请求头、Authorization: Bearer <key>、或 ?api_key=<key>（兼容旧直链）。
    """
    if not API_KEY or not request.url.path.startswith("/api/"):
        return await call_next(request)
    supplied = _extract_supplied_key(request)
    if not supplied or not hmac.compare_digest(supplied, API_KEY):
        return JSONResponse({"detail": "API Key 无效或缺失"}, status_code=401)
    return await call_next(request)


class TaskIn(BaseModel):
    url: str


class BatchIn(BaseModel):
    urls: list[str]


def _valid_url(url: str) -> str:
    from download import normalize_url, safe_dir_name, validate_public_url

    try:
        checked = validate_public_url(url)
        normalized = normalize_url(checked)
        safe_dir_name(normalized)
        return normalized
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from None


@app.get("/api/stats")
def get_stats():
    return service.stats()


@app.get("/api/config")
def get_config():
    from baidu_netdisk import get_client

    return {
        "max_workers": MAX_WORKERS,
        "download_dir": DOWNLOAD_DIR,
        "auth_required": bool(API_KEY),
        "baidu_netdisk": get_client().config_summary(),
    }


@app.get("/api/tasks")
def get_tasks(
    status: str | None = None,
    limit: int = Query(200, ge=1, le=500),
):
    if status is not None and status not in (
        "pending", "running", "success", "failed", "cancelled"
    ):
        raise HTTPException(422, "非法状态值")
    return {"tasks": service.list_tasks(status, limit), "stats": service.stats()}


@app.get("/api/tasks/{task_id}")
def get_task(task_id: str):
    task = service.get(task_id)
    if not task:
        raise HTTPException(404, "任务不存在")
    return task


@app.post("/api/tasks", status_code=201)
def create_task(body: TaskIn):
    task, created = service.add(_valid_url(body.url))
    if not created:
        if task["upload_status"] == "uploading":
            reason = "该影片正在上传至网盘，无需重复下载"
        elif task["status"] == "success":
            reason = "该影片已完成，无需重复下载"
        else:
            reason = "该影片已在队列中"
        return JSONResponse(
            content={"detail": reason, "task": task, "skipped": True}, status_code=200
        )
    return task


@app.post("/api/tasks/batch", status_code=201)
def create_batch(body: BatchIn):
    if not body.urls:
        raise HTTPException(422, "URL 列表不能为空")
    if len(body.urls) > MAX_BATCH_SIZE:
        raise HTTPException(422, f"单次批量提交不能超过 {MAX_BATCH_SIZE} 条")
    urls = [_valid_url(u) for u in body.urls]
    results = []
    for url in urls:
        task, created = service.add(url)
        reason = None
        if not created:
            if task["upload_status"] == "uploading":
                reason = "该影片正在上传至网盘，无需重复下载"
            elif task["status"] == "success":
                reason = "该影片已完成，无需重复下载"
            else:
                reason = "该影片已在队列中"
        results.append({
            "task": task,
            "created": created,
            "skipped": not created,
            "reason": reason,
        })
    return {"results": results}


@app.post("/api/tasks/{task_id}/cancel")
def cancel_task(task_id: str):
    if not service.cancel(task_id):
        raise HTTPException(409, "任务不存在或已结束，无法取消")
    return {"ok": True, "task": service.get(task_id)}


@app.delete("/api/tasks/{task_id}")
def delete_task(task_id: str):
    if not service.remove(task_id):
        raise HTTPException(404, "任务不存在")
    return {"ok": True}


@app.post("/api/tasks/{task_id}/retry-upload")
def retry_upload(task_id: str):
    ok, reason = service.retry_upload_detail(task_id)
    if not ok:
        raise HTTPException(409, reason)
    return {"ok": True}


@app.get("/api/tasks/{task_id}/upload-logs")
def get_upload_logs(
    task_id: str,
    limit: int = Query(200, ge=1, le=500),
):
    if not service.get(task_id):
        raise HTTPException(404, "任务不存在")
    return {"logs": service.upload_logs(task_id, limit)}


@app.post("/api/netdisk/auth/start")
def netdisk_auth_start():
    """发起设备码授权，返回 user_code 与授权网址给用户。"""
    from baidu_netdisk import BaiduUploadError, get_client

    try:
        return get_client().start_device_auth()
    except BaiduUploadError as e:
        raise HTTPException(400, str(e))


@app.post("/api/netdisk/auth/poll")
def netdisk_auth_poll():
    """轮询授权结果。前端每 5 秒调一次，直到 status=ok。"""
    from baidu_netdisk import BaiduUploadError, get_client

    try:
        return get_client().poll_device_auth()
    except BaiduUploadError as e:
        raise HTTPException(400, str(e))


@app.get("/api/events")
async def events():
    """SSE：推送任务变更与上传日志事件。断线后前端自动重连。"""
    try:
        queue = service.subscribe()
    except RuntimeError as e:
        raise HTTPException(503, str(e))

    async def generator():
        try:
            yield 'event: snapshot\ndata: {"stats": ' + _json(service.stats()) + "}\n\n"
            while True:
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=15)
                    yield f"event: {event['type']}\ndata: {_json(event)}\n\n"
                except asyncio.TimeoutError:
                    yield ": keep-alive\n\n"
        except asyncio.CancelledError:
            pass
        finally:
            service.unsubscribe(queue)

    return StreamingResponse(
        generator(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


def _json(obj) -> str:
    return json.dumps(obj, ensure_ascii=False, default=str)


@app.get("/favicon.ico")
def favicon():
    path = os.path.join(WEB_DIR, "favicon.ico")
    if os.path.exists(path):
        return FileResponse(path)
    raise HTTPException(404)


app.mount("/", StaticFiles(directory=WEB_DIR, html=True), name="web")
