"""百度网盘开放平台上传（官方 REST API，无需第三方 SDK 包）。

上传流程：precreate（预上传/秒传判定）→ superfile2（分片上传）→ create（创建文件）。

凭据来源（全部放在代码目录之外，代码仓库里不存任何 token/密钥）：
    外部配置目录（默认：Linux ~/.config/jable-downloader，Windows %APPDATA%\\jable-downloader，
    可用 JABLE_CONFIG_DIR 覆盖）下的 .env 文件，或直接通过进程环境变量传入：
        BAIDU_APP_ID / BAIDU_APP_KEY / BAIDU_SECRET_KEY   应用凭据
        BAIDU_ACCESS_TOKEN / BAIDU_REFRESH_TOKEN          用户授权 token
        BAIDU_REMOTE_DIR      可选，默认 /apps/jable-downloader
                              2026-06-03 后新建应用仅限 /apps/{appname} 下
        BAIDU_UPLOAD_ENABLED  可选，设为 0 可显式关闭上传

    授权得到的 access_token / refresh_token 落盘到外部配置目录的 baidu_token.json（600 权限），
    断点续传的 uploadid 也放同一目录。

设备码授权（一次即可，token 自动刷新 + 落盘）：
    1. start_device_auth()  → 给用户 user_code 和 verification_url
    2. poll_device_auth()   → 用户授权后轮询拿到 access_token/refresh_token

未授权时 enabled=False，调用方跳过上传，不影响下载主流程。
"""

import hashlib
import json
import os
import threading
import time
from pathlib import Path

import requests

BASE = "https://pan.baidu.com/rest/2.0"
PCS_BASE = "https://d.pcs.baidu.com/rest/2.0/pcs"
OAUTH_TOKEN = "https://openapi.baidu.com/oauth/2.0/token"
DEVICE_CODE_URL = "https://openapi.baidu.com/oauth/2.0/device/code"
UA = {"User-Agent": "pan.baidu.com"}
MIN_CHUNK_SIZE = 4 * 1024 * 1024   # 官方最小分片 4MB（第一个分片不得小于 4MB）
MAX_CHUNKS = 1024                  # 官方分片数量上限
# 会员等级(vip_type) → (单分片上限, 单文件上限)
TIER_LIMITS = {
    0: (4 * 1024 * 1024, 4 * 1024 ** 3),      # 普通用户 4MB / 4GB
    1: (16 * 1024 * 1024, 10 * 1024 ** 3),    # 会员 16MB / 10GB
    2: (32 * 1024 * 1024, 20 * 1024 ** 3),    # 超级会员 32MB / 20GB
}
SLICE_MD5_SIZE = 256 * 1024  # 校验段：文件前 256KB
TIMEOUT = 60


def plan_chunk_size(size: int, vip_type: int = 0) -> tuple[int, int]:
    """按文件大小与会员等级计算分片大小。返回 (chunk_size, max_file_size)。

    规则：分片数 ≤ 1024；分片大小 4MB 对齐；不超过该等级单分片上限。
    超过单文件上限（普通 4GB / 会员 10GB / 超会 20GB）直接报错，不白传。
    """
    max_chunk, max_file = TIER_LIMITS.get(vip_type, TIER_LIMITS[0])
    if size > max_file:
        raise BaiduUploadError(
            -1,
            f"文件 {size / 1024 ** 3:.2f} GB 超过百度网盘单文件上限 "
            f"{max_file / 1024 ** 3:.0f} GB（普通用户 4GB / 会员 10GB / 超级会员 20GB）",
        )
    # 最小满足 1024 片的分片大小，向上对齐到 4MB 的倍数
    need = (size + MAX_CHUNKS - 1) // MAX_CHUNKS
    chunk = max(MIN_CHUNK_SIZE, ((need + MIN_CHUNK_SIZE - 1) // MIN_CHUNK_SIZE) * MIN_CHUNK_SIZE)
    if chunk > max_chunk:
        raise BaiduUploadError(
            -1,
            f"文件过大：按 {MAX_CHUNKS} 片计算需要 {chunk // 1024 // 1024} MB/片，"
            f"超过当前账号单分片上限 {max_chunk // 1024 // 1024} MB",
        )
    return chunk, max_file


def config_dir() -> Path:
    """外部配置目录：绝不放在代码目录内。可用 JABLE_CONFIG_DIR 覆盖。"""
    override = os.environ.get("JABLE_CONFIG_DIR", "").strip()
    if override:
        return Path(override)
    if os.name == "nt":
        base = os.environ.get("APPDATA") or str(Path.home() / "AppData" / "Roaming")
        return Path(base) / "jable-downloader"
    xdg = os.environ.get("XDG_CONFIG_HOME", "").strip()
    base = Path(xdg) if xdg else (Path.home() / ".config")
    return base / "jable-downloader"


def token_file() -> Path:
    return config_dir() / "baidu_token.json"


def load_dotenv() -> None:
    """从外部配置目录的 .env 加载未设置的环境变量（不读代码目录内的 .env）。

    可用 JABLE_ENV_FILE 显式指定外部 env 文件路径。
    """
    explicit = os.environ.get("JABLE_ENV_FILE", "").strip()
    env_file = Path(explicit) if explicit else (config_dir() / ".env")
    if not env_file.is_file():
        return
    with open(env_file, "r", encoding="utf-8") as f:
        for raw in f:
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            key = key.strip()
            value = value.strip().strip('"').strip("'")
            if key and key not in os.environ:
                os.environ[key] = value


def load_token_file() -> dict:
    path = token_file()
    if not path.is_file():
        return {}
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return {}


def save_token_file(data: dict) -> None:
    path = token_file()
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)
    try:
        os.chmod(path, 0o600)
    except OSError:
        pass


class BaiduUploadError(RuntimeError):
    """网盘 API 返回错误。"""

    def __init__(self, errno, message, raw=None):
        self.errno = errno
        self.raw = raw
        super().__init__(f"百度网盘 API 错误 {errno}: {message}")


class BaiduNetdisk:
    def __init__(self):
        load_dotenv()
        self.app_id = os.environ.get("BAIDU_APP_ID", "").strip()
        self.app_key = os.environ.get("BAIDU_APP_KEY", "").strip()
        self.secret_key = os.environ.get("BAIDU_SECRET_KEY", "").strip()
        self.remote_dir = os.environ.get("BAIDU_REMOTE_DIR", "/apps/jable-downloader").strip()

        # token 优先环境变量，其次落盘文件
        token_data = load_token_file()
        self.access_token = (
            os.environ.get("BAIDU_ACCESS_TOKEN", "").strip() or token_data.get("access_token", "")
        )
        self.refresh_token = (
            os.environ.get("BAIDU_REFRESH_TOKEN", "").strip() or token_data.get("refresh_token", "")
        )
        self.expires_at = token_data.get("expires_at", 0)
        self.enabled = (
            bool(self.access_token)
            and os.environ.get("BAIDU_UPLOAD_ENABLED", "1") != "0"
        )
        self._session = requests.Session()
        self._token_lock = threading.Lock()
        self._device: dict | None = None  # 当前设备码授权会话

    def config_summary(self) -> dict:
        """给前端展示的配置摘要，不含任何密钥明文。"""
        has_app = bool(self.app_key and self.secret_key)
        token_ok = bool(self.access_token) and (not self.expires_at or self.expires_at > time.time())
        return {
            "enabled": self.enabled and token_ok,
            "has_app_credentials": has_app,
            "app_id": self.app_id,
            "has_access_token": bool(self.access_token),
            "token_valid": token_ok,
            "can_refresh": bool(self.refresh_token and has_app),
            "remote_dir": self.remote_dir,
            "chunk_size_mb": MIN_CHUNK_SIZE // 1024 // 1024,
        }

    # ---------- 设备码授权 ----------
    def start_device_auth(self) -> dict:
        """发起设备码授权，返回给用户展示的 user_code / verification_url。"""
        if not (self.app_key and self.secret_key):
            raise BaiduUploadError(-1, "缺少 BAIDU_APP_KEY/BAIDU_SECRET_KEY，无法发起授权")
        resp = self._session.get(
            DEVICE_CODE_URL,
            params={
                "response_type": "device_code",
                "client_id": self.app_key,
                "scope": "basic,netdisk",
            },
            headers=UA,
            timeout=TIMEOUT,
        )
        data = resp.json()
        if "device_code" not in data:
            raise BaiduUploadError(-1, f"获取设备码失败: {data}")
        self._device = data
        save_auth_state(data)
        return {
            "user_code": data["user_code"],
            "verification_url": data.get("verification_url", "https://openapi.baidu.com/device"),
            "qrcode_url": data.get("qrcode_url"),
            "expires_in": data.get("expires_in", 300),
            "interval": data.get("interval", 5),
        }

    def poll_device_auth(self) -> dict:
        """用设备码换取 token。用户未授权时返回 pending，让调用方继续轮询。"""
        if not self._device:
            raise BaiduUploadError(-1, "尚未发起设备码授权，请先调用 start_device_auth")
        device_code = self._device["device_code"]
        resp = self._session.get(
            OAUTH_TOKEN,
            params={
                "grant_type": "device_token",
                "code": device_code,
                "client_id": self.app_key,
                "client_secret": self.secret_key,
            },
            headers=UA,
            timeout=TIMEOUT,
        )
        data = resp.json()
        if "access_token" not in data:
            err = data.get("error", "")
            # 用户还没点授权
            if "authorization_pending" in err or "pending" in err or "slow_down" in err:
                return {"status": "pending", "raw_error": err}
            raise BaiduUploadError(-1, f"换取 token 失败: {data}")
        with self._token_lock:
            self.access_token = data["access_token"]
            self.refresh_token = data.get("refresh_token", self.refresh_token)
            self.expires_at = time.time() + int(data.get("expires_in", 2592000))
            self.enabled = True
        save_token_file({
            "access_token": self.access_token,
            "refresh_token": self.refresh_token,
            "expires_at": self.expires_at,
        })
        self._device = None
        save_auth_state(None)
        return {"status": "ok", "expires_in": data.get("expires_in"), "scope": data.get("scope")}

    # ---------- token ----------
    def refresh_access_token(self) -> str:
        """用 refresh_token 换取新的 access_token（refresh_token 单次有效，必须保存新值）。"""
        if not (self.refresh_token and self.app_key and self.secret_key):
            raise BaiduUploadError(-1, "缺少 refresh_token 或应用凭据，无法刷新令牌")
        params = {
            "grant_type": "refresh_token",
            "refresh_token": self.refresh_token,
            "client_id": self.app_key,
            "client_secret": self.secret_key,
        }
        resp = self._session.get(OAUTH_TOKEN, params=params, headers=UA, timeout=TIMEOUT)
        data = resp.json()
        if "error" in data or "access_token" not in data:
            raise BaiduUploadError(-1, f"刷新令牌失败: {data}")
        with self._token_lock:
            self.access_token = data["access_token"]
            # 官方：refresh_token 用后即失效，必须替换为响应里的新值
            self.refresh_token = data.get("refresh_token", "")
            self.expires_at = time.time() + int(data.get("expires_in", 2592000))
        save_token_file({
            "access_token": self.access_token,
            "refresh_token": self.refresh_token,
            "expires_at": self.expires_at,
        })
        return self.access_token

    def _token(self) -> str:
        with self._token_lock:
            return self.access_token

    def _call(self, method: str, url: str, *, retry_auth: bool = True, **kwargs) -> dict:
        """带 access_token 调用 API；遇到令牌失效自动刷新后重试一次。"""
        params = dict(kwargs.pop("params", {}))
        params["access_token"] = self._token()
        resp = self._session.request(method, url, params=params, timeout=TIMEOUT, **kwargs)
        try:
            data = resp.json()
        except ValueError:
            raise BaiduUploadError(-1, f"非 JSON 响应: {resp.text[:200]}")
        errno = data.get("errno")
        if errno in (3, -6, 31034) and retry_auth and self.refresh_token:
            self.refresh_access_token()
            return self._call(method, url, retry_auth=False, **kwargs)
        if errno not in (0, None):
            raise BaiduUploadError(errno, data.get("errmsg") or data.get("error_msg") or str(data), data)
        return data

    # ---------- 文件校验 ----------
    @staticmethod
    def _md5_and_blocks(path: str, chunk_size: int = MIN_CHUNK_SIZE):
        """计算文件 MD5、前 256KB 校验段 MD5，以及按 chunk_size 切分的分片 MD5 列表。"""
        md5 = hashlib.md5()
        slice_md5 = hashlib.md5()
        block_list = []
        block = hashlib.md5()
        block_bytes = 0
        size = 0
        with open(path, "rb") as f:
            while True:
                chunk = f.read(1024 * 1024)
                if not chunk:
                    break
                already = size
                size += len(chunk)
                md5.update(chunk)
                if already < SLICE_MD5_SIZE:
                    slice_md5.update(chunk[: SLICE_MD5_SIZE - already])
                # 按 chunk_size 累积分片
                pos = 0
                while pos < len(chunk):
                    take = min(chunk_size - block_bytes, len(chunk) - pos)
                    block.update(chunk[pos : pos + take])
                    block_bytes += take
                    pos += take
                    if block_bytes == chunk_size:
                        block_list.append(block.hexdigest())
                        block = hashlib.md5()
                        block_bytes = 0
        if block_bytes:
            block_list.append(block.hexdigest())
        return md5.hexdigest(), slice_md5.hexdigest(), block_list, size

    def _vip_type(self) -> int:
        """查询账号会员等级：0 普通 / 1 会员 / 2 超级会员。查不到按普通处理。"""
        try:
            r = self._call("GET", f"{BASE}/xpan/nas", params={"method": "uinfo"})
            return int(r.get("vip_type", 0) or 0)
        except Exception:  # noqa: BLE001
            return 0

    def _remote_path(self, filename: str) -> str:
        return f"{self.remote_dir.rstrip('/')}/{Path(filename).name}"

    # ---------- 三步上传 ----------
    def upload(self, local_path: str, progress=None, cancel=None) -> dict:
        """上传单个文件。progress(pct: int, detail: str)，cancel() -> bool。"""
        if not self.enabled:
            raise BaiduUploadError(-1, "百度网盘上传未启用（缺少 BAIDU_ACCESS_TOKEN）")
        if not os.path.isfile(local_path):
            raise FileNotFoundError(local_path)

        def report(pct, detail):
            if progress:
                progress(pct, detail)
            if cancel and cancel():
                raise __import__("exceptions").DownloadCancelled()

        size = os.path.getsize(local_path)
        vip_type = self._vip_type()
        chunk_size, _ = plan_chunk_size(size, vip_type)  # 超上限在此直接报错
        report(0, f"计算文件校验值（{size / 1024 ** 3:.2f} GB，{chunk_size // 1024 // 1024} MB/片）")
        content_md5, slice_md5, block_list, size = self._md5_and_blocks(local_path, chunk_size)
        remote_path = self._remote_path(local_path)
        report(2, f"准备上传 {size / 1024 / 1024:.1f} MB / {len(block_list)} 分片")

        # 1) 预上传（官方参数名是 content-md5 / slice-md5，带连字符）
        pre_data = {
            "path": remote_path,
            "size": str(size),
            "isdir": "0",
            "block_list": json.dumps(block_list),
            "content-md5": content_md5,
            "slice-md5": slice_md5,
            "rtype": "3",  # 同名覆盖，与 create 保持一致
            "autoinit": "1",
        }
        # 断点续传：带上次的 uploadid，服务端返回还需上传的分片序号
        if self._uploadid_for(remote_path):
            pre_data["uploadid"] = self._uploadid_for(remote_path)
        pre = self._call("POST", f"{BASE}/xpan/file", params={"method": "precreate"}, data=pre_data)
        if pre.get("return_type") == 2:
            report(100, "秒传成功（服务端已有相同文件）")
            self._forget_uploadid(remote_path)
            return {"path": remote_path, "size": size, "rapid": True}

        uploadid = pre.get("uploadid")
        if not uploadid:
            raise BaiduUploadError(-1, f"预上传未返回 uploadid: {pre}")
        self._remember_uploadid(remote_path, uploadid)

        # 服务端返回需要上传的分片序号；空列表按官方文档等价于 [0]
        pending = pre.get("block_list")
        pending = [int(i) for i in pending] if pending else list(range(len(block_list)))
        total_pending = len(pending)
        report(5, f"需上传 {total_pending}/{len(block_list)} 个分片（其余云端已有）")

        # 2) 分片上传（并发 + 单片重试）
        from concurrent.futures import ThreadPoolExecutor, as_completed

        workers = max(1, min(8, int(os.environ.get("BAIDU_UPLOAD_WORKERS", "4"))))

        # 每线程各自按需 pread 分片，内存占用 = workers × chunk_size，绝不整文件缓存
        def _upload_one(fd: int, idx: int) -> None:
            chunk = os.pread(fd, chunk_size, idx * chunk_size)
            if not chunk:
                raise BaiduUploadError(-1, f"分片 {idx} 读取为空，文件可能在上传中被修改")
            self._upload_chunk(remote_path, uploadid, idx, chunk)

        done = 0
        with open(local_path, "rb") as f:
            fd = f.fileno()
            with ThreadPoolExecutor(max_workers=workers) as pool:
                futures = {pool.submit(_upload_one, fd, idx): idx for idx in pending}
                for fut in as_completed(futures):
                    fut.result()  # 单片失败抛异常，整体失败但 uploadid 已保存，下次可续传
                    done += 1
                    report(5 + int(90 * done / max(total_pending, 1)),
                           f"上传分片 {done}/{total_pending}（并发 {workers}）")

        # 3) 创建文件（合并分片）
        report(97, "合并分片")
        created = self._call(
            "POST",
            f"{BASE}/xpan/file",
            params={"method": "create"},
            data={
                "path": remote_path,
                "size": str(size),
                "isdir": "0",
                "block_list": __import__("json").dumps(block_list),
                "uploadid": uploadid,
                "rtype": "3",
            },
        )
        self._forget_uploadid(remote_path)
        report(100, f"上传完成: {created.get('path', remote_path)}")
        return {"path": created.get("path", remote_path), "size": size, "rapid": False}

    # ---------- 断点续传状态 ----------
    def _uploadid_path(self, remote_path: str) -> str:
        key = hashlib.md5(remote_path.encode("utf-8")).hexdigest()
        return str(config_dir() / f"uploadid_{key}.json")

    def _uploadid_for(self, remote_path: str) -> str | None:
        p = self._uploadid_path(remote_path)
        if not os.path.isfile(p):
            return None
        try:
            with open(p, "r", encoding="utf-8") as f:
                data = json.load(f)
            if data.get("remote_path") == remote_path:
                return data.get("uploadid")
        except (OSError, ValueError):
            pass
        return None

    def _remember_uploadid(self, remote_path: str, uploadid: str) -> None:
        p = self._uploadid_path(remote_path)
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "w", encoding="utf-8") as f:
            json.dump({"remote_path": remote_path, "uploadid": uploadid, "ts": time.time()}, f)

    def _forget_uploadid(self, remote_path: str) -> None:
        p = self._uploadid_path(remote_path)
        if os.path.isfile(p):
            try:
                os.remove(p)
            except OSError:
                pass

    def _upload_chunk(self, remote_path: str, uploadid: str, idx: int, chunk: bytes) -> None:
        """单片上传，带指数退避重试。"""
        import time as _time

        last = None
        for attempt in range(3):
            try:
                self._call(
                    "POST",
                    f"{PCS_BASE}/superfile2",
                    params={
                        "method": "upload",
                        "type": "tmpfile",
                        "path": remote_path,
                        "uploadid": uploadid,
                        "partseq": str(idx),
                    },
                    files={"file": (Path(remote_path).name, chunk)},
                )
                return
            except Exception as e:  # noqa: BLE001 - 单片失败重试
                last = e
                if attempt < 2:
                    _time.sleep(2 ** attempt)
        raise last

    def verify_upload(self, remote_path: str, expected_size: int) -> bool:
        """复核网盘文件存在且大小一致。删本地前必须通过这一关。

        只比 size 不比 md5 —— 百度返回的 md5 是其自有指纹算法（含非 hex 字符），
        不能与标准 MD5 直接比较。size 一致 + create 返回成功足以证明上传落盘。
        """
        import posixpath

        directory = posixpath.dirname(remote_path)
        filename = posixpath.basename(remote_path)
        page = 0
        while True:
            data = self._call(
                "GET",
                f"{BASE}/xpan/file",
                params={"method": "list", "dir": directory, "start": str(page), "limit": "1000"},
            )
            entries = data.get("list", [])
            for item in entries:
                if posixpath.basename(item.get("path", "")) == filename:
                    return int(item.get("size", -1)) == int(expected_size)
            if len(entries) < 1000:
                return False
            page += 1000


_auth_state: dict | None = None  # 跨请求的设备码授权会话


def get_client() -> BaiduNetdisk:
    """取上传实例；授权会话状态挂在模块级，保证跨 API 请求保持。"""
    client = BaiduNetdisk()
    global _auth_state
    if _auth_state is not None:
        client._device = _auth_state
    return client


def save_auth_state(state: dict | None) -> None:
    global _auth_state
    _auth_state = state
