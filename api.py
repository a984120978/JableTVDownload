"""JableTVDownload Web API + 管理界面入口。

启动：uvicorn api:app --host 0.0.0.0 --port 8000
"""

import asyncio
import hmac
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from task_service import TaskService

# .env 在模块导入时就加载，让 API_KEY 等配置生效
from baidu_netdisk import load_dotenv

load_dotenv()

DB_PATH = os.environ.get("TASK_DB", os.path.join(os.getcwd(), "data", "tasks.db"))
DOWNLOAD_DIR = os.environ.get("DOWNLOAD_DIR", os.path.join(os.getcwd(), "downloads"))
MAX_WORKERS = max(1, int(os.environ.get("MAX_WORKERS", "2")))
WEB_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "web")
API_KEY = os.environ.get("API_KEY", "").strip()

service = TaskService(DB_PATH, DOWNLOAD_DIR, MAX_WORKERS)


@asynccontextmanager
async def lifespan(app: FastAPI):
    service.bind_loop(asyncio.get_running_loop())
    yield
    service.shutdown()


app = FastAPI(title="JableTVDownload API", docs_url="/api/docs", lifespan=lifespan)


@app.middleware("http")
async def api_key_guard(request: Request, call_next):
    """API Key 鉴权。未设置 API_KEY 时放行（本机使用）；设置后 /api/* 必须带 key。

    支持 X-API-Key 请求头、Authorization: Bearer <key>、或 ?api_key=<key>（供浏览器直链）。
    """
    if not API_KEY or not request.url.path.startswith("/api/"):
        return await call_next(request)
    supplied = (
        request.headers.get("X-API-Key")
        or request.headers.get("Authorization", "").removeprefix("Bearer ").strip()
        or request.query_params.get("api_key", "")
    )
    if not supplied or not hmac.compare_digest(supplied, API_KEY):
        return JSONResponse({"detail": "Unauthorized"}, status_code=401)
    return await call_next(request)


class TaskIn(BaseModel):
    url: str


class BatchIn(BaseModel):
    urls: list[str]


def _valid_url(url: str) -> str:
    url = url.strip()
    if not url.startswith(("http://", "https://")):
        raise HTTPException(422, "URL 必须以 http:// 或 https:// 开头")
    from download import normalize_url
    return normalize_url(url)


@app.get("/api/stats")
def get_stats():
    return service.stats()


@app.get("/api/config")
def get_config():
    from baidu_netdisk import get_client

    return {
        "max_workers": MAX_WORKERS,
        "download_dir": DOWNLOAD_DIR,
        "baidu_netdisk": get_client().config_summary(),
    }


@app.get("/api/tasks")
def get_tasks(status: str | None = None, limit: int = 200):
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
        from fastapi.responses import JSONResponse
        reason = (
            "该影片已完成，无需重复下载"
            if task["status"] == "success"
            else "该影片已在队列中"
        )
        return JSONResponse(
            content={"detail": reason, "task": task, "skipped": True}, status_code=200
        )
    return task


@app.post("/api/tasks/batch", status_code=201)
def create_batch(body: BatchIn):
    urls = [_valid_url(u) for u in body.urls]
    results = []
    for url in urls:
        task, created = service.add(url)
        reason = None
        if not created:
            reason = ("该影片已完成，无需重复下载" if task["status"] == "success"
                      else "该影片已在队列中")
        results.append({"task": task, "created": created, "skipped": not created,
                        "reason": reason})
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
    if not service.retry_upload(task_id):
        raise HTTPException(409, "任务未完成或没有可上传的文件")
    return {"ok": True}


@app.get("/api/tasks/{task_id}/upload-logs")
def get_upload_logs(task_id: str, limit: int = 200):
    if not service.get(task_id):
        raise HTTPException(404, "任务不存在")
    return {"logs": service.upload_logs(task_id, limit)}


@app.post("/api/netdisk/auth/start")
def netdisk_auth_start():
    """发起设备码授权，返回 user_code 与授权网址给用户。"""
    from baidu_netdisk import get_client, BaiduUploadError

    try:
        return get_client().start_device_auth()
    except BaiduUploadError as e:
        raise HTTPException(400, str(e))


@app.post("/api/netdisk/auth/poll")
def netdisk_auth_poll():
    """轮询授权结果。前端每 5 秒调一次，直到 status=ok。"""
    from baidu_netdisk import get_client, BaiduUploadError

    try:
        return get_client().poll_device_auth()
    except BaiduUploadError as e:
        raise HTTPException(400, str(e))


@app.get("/api/events")
async def events():
    """SSE：推送任务变更事件。断线后前端自动重连。"""
    queue = service.subscribe()

    async def generator():
        try:
            yield 'event: snapshot\ndata: {"stats": ' + _json(service.stats()) + '}\n\n'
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
    import json
    return json.dumps(obj, ensure_ascii=False, default=str)


@app.get("/favicon.ico")
def favicon():
    path = os.path.join(WEB_DIR, "favicon.ico")
    if os.path.exists(path):
        return FileResponse(path)
    raise HTTPException(404)


app.mount("/", StaticFiles(directory=WEB_DIR, html=True), name="web")
