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
import posixpath
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter

from exceptions import DownloadCancelled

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
UPLOADID_TTL = 20 * 3600     # 百度 uploadid 有效期约 24h，留安全余量

# 需要脱敏的敏感参数（兼容 URL query 与普通键值日志）
_SENSITIVE_PARAM_RE = re.compile(
    r"(\b(?:access_token|refresh_token|client_secret|api_key|code)\s*=\s*)[^&\s\"'<>]+",
    re.IGNORECASE,
)


def sanitize_error(text: str) -> str:
    """脱敏异常信息中的敏感令牌与密钥，避免落库或回显给前端。"""
    if not text:
        return ""
    cleaned = _SENSITIVE_PARAM_RE.sub(r"\1***", str(text))
    # 兜底替换当前内存/环境变量里的敏感值
    for env_key in ("BAIDU_SECRET_KEY", "BAIDU_ACCESS_TOKEN", "BAIDU_REFRESH_TOKEN", "API_KEY"):
        val = os.environ.get(env_key, "").strip()
        if len(val) >= 6 and val in cleaned:
            cleaned = cleaned.replace(val, "***")
    return cleaned


def plan_chunk_size(size: int, vip_type: int = 0) -> tuple[int, int]:
    """按文件大小与会员等级计算分片大小。返回 (chunk_size, max_file_size)。

    规则：分片数 ≤ 1024；分片大小 4MB 对齐；不超过该等级单分片上限。
    超过单文件上限（普通 4GB / 会员 10GB / 超会 20GB）直接报错，不白传。
    """
    if size <= 0:
        raise BaiduUploadError(-1, "文件大小为 0 字节，无法上传")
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
            value = value.strip()
            # 仅剥离成对的外层引号，避免误截断密钥内容
            if len(value) >= 2 and value[0] == value[-1] and value[0] in ('"', "'"):
                value = value[1:-1]
            if key and key not in os.environ:
                os.environ[key] = value


def load_token_file() -> dict:
    path = token_file()
    if not path.is_file():
        return {}
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
            return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def save_token_file(data: dict) -> None:
    """以 0600 权限原子写入 token 文件，消除权限竞争窗口与多写冲突。"""
    path = token_file()
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f".{path.name}.{os.getpid()}.{threading.get_ident()}.tmp"
    payload = json.dumps(data, ensure_ascii=False, indent=2)
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC
    try:
        fd = os.open(str(tmp), flags, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(payload)
        os.replace(tmp, path)
        try:
            os.chmod(path, 0o600)
        except OSError:
            pass
    except Exception:
        try:
            if tmp.exists():
                tmp.unlink()
        except OSError:
            pass
        raise


class BaiduUploadError(RuntimeError):
    """网盘 API 返回错误。"""

    def __init__(self, errno, message, raw=None):
        self.errno = errno
        self.raw = raw
        super().__init__(f"百度网盘 API 错误 {errno}: {sanitize_error(str(message))}")


# 进程级共享锁，确保多线程/多实例间不会并发消费同一单次 refresh_token
_GLOBAL_TOKEN_LOCK = threading.RLock()
_AUTH_STATE_LOCK = threading.Lock()
_auth_state: dict | None = None
_client_singleton: "BaiduNetdisk | None" = None
_client_init_lock = threading.Lock()


class BaiduNetdisk:
    def __init__(self):
        load_dotenv()
        self.app_id = os.environ.get("BAIDU_APP_ID", "").strip()
        self.app_key = os.environ.get("BAIDU_APP_KEY", "").strip()
        self.secret_key = os.environ.get("BAIDU_SECRET_KEY", "").strip()
        self.remote_dir = os.environ.get("BAIDU_REMOTE_DIR", "/apps/jable-downloader").strip() or "/apps/jable-downloader"
        self._upload_switch = os.environ.get("BAIDU_UPLOAD_ENABLED", "1").strip() != "0"

        # 优先使用已落盘的新鲜 token（刷新/授权后的新值），否则回退环境变量
        token_data = load_token_file()
        self.access_token = (
            token_data.get("access_token", "").strip()
            or os.environ.get("BAIDU_ACCESS_TOKEN", "").strip()
        )
        self.refresh_token = (
            token_data.get("refresh_token", "").strip()
            or os.environ.get("BAIDU_REFRESH_TOKEN", "").strip()
        )
        self.expires_at = float(token_data.get("expires_at", 0) or 0)
        self._token_lock = _GLOBAL_TOKEN_LOCK
        self._local = threading.local()
        self._device: dict | None = None  # 当前设备码授权会话

    @property
    def enabled(self) -> bool:
        with self._token_lock:
            has_token = bool(self.access_token)
            can_refresh = bool(self.refresh_token and self.app_key and self.secret_key)
            return self._upload_switch and (has_token or can_refresh)

    def _get_session(self) -> requests.Session:
        """每线程独立 Session，保证线程安全并统一携带百度网盘 UA。"""
        sess = getattr(self._local, "session", None)
        if sess is None:
            sess = requests.Session()
            sess.headers.update(UA)
            adapter = HTTPAdapter(pool_connections=16, pool_maxsize=16)
            sess.mount("https://", adapter)
            sess.mount("http://", adapter)
            self._local.session = sess
        return sess

    def _sync_from_disk_locked(self) -> None:
        """在持锁状态下同步磁盘上可能更新的 token（兼容多处修改）。"""
        token_data = load_token_file()
        disk_access = token_data.get("access_token", "").strip()
        disk_refresh = token_data.get("refresh_token", "").strip()
        disk_exp = float(token_data.get("expires_at", 0) or 0)
        if disk_access and (not self.access_token or disk_exp > self.expires_at):
            self.access_token = disk_access
            if disk_refresh:
                self.refresh_token = disk_refresh
            self.expires_at = disk_exp

    def config_summary(self) -> dict:
        """给前端展示的配置摘要，不含任何密钥明文。"""
        with self._token_lock:
            self._sync_from_disk_locked()
            has_app = bool(self.app_key and self.secret_key)
            token_ok = bool(self.access_token) and (not self.expires_at or self.expires_at > time.time())
            can_refresh = bool(self.refresh_token and has_app)
            effective_enabled = self._upload_switch and (token_ok or can_refresh)
            return {
                "enabled": effective_enabled,
                "upload_switch": self._upload_switch,
                "has_app_credentials": has_app,
                "app_id": self.app_id,
                "has_access_token": bool(self.access_token),
                "token_valid": token_ok,
                "can_refresh": can_refresh,
                "remote_dir": self.remote_dir,
                "chunk_size_mb": MIN_CHUNK_SIZE // 1024 // 1024,
            }

    def _safe_json(self, resp: requests.Response) -> dict:
        try:
            data = resp.json()
            if not isinstance(data, dict):
                raise BaiduUploadError(-1, f"非预期 JSON 响应: {str(data)[:200]}")
            return data
        except ValueError:
            raise BaiduUploadError(-1, f"非 JSON 响应 (HTTP {resp.status_code}): {resp.text[:200]}")

    def _request_json(self, method: str, url: str, **kwargs) -> dict:
        try:
            resp = self._get_session().request(method, url, timeout=TIMEOUT, **kwargs)
        except requests.RequestException as exc:
            raise BaiduUploadError(-1, f"网络请求失败: {type(exc).__name__}: {sanitize_error(str(exc))}") from None
        return self._safe_json(resp)

    # ---------- 设备码授权 ----------
    def start_device_auth(self) -> dict:
        """发起设备码授权，返回给用户展示的 user_code / verification_url。"""
        if not (self.app_key and self.secret_key):
            raise BaiduUploadError(-1, "缺少 BAIDU_APP_KEY/BAIDU_SECRET_KEY，无法发起授权")
        data = self._request_json(
            "GET",
            DEVICE_CODE_URL,
            params={
                "response_type": "device_code",
                "client_id": self.app_key,
                "scope": "basic,netdisk",
            },
        )
        if "device_code" not in data:
            raise BaiduUploadError(-1, f"获取设备码失败: {data.get('error_description') or data.get('error') or data}")
        with _AUTH_STATE_LOCK:
            self._device = data
            save_auth_state(data)
        return {
            "user_code": data["user_code"],
            "verification_url": data.get("verification_url", "https://openapi.baidu.com/device"),
            "qrcode_url": data.get("qrcode_url"),
            "expires_in": int(data.get("expires_in", 300)),
            "interval": int(data.get("interval", 5)),
        }

    def poll_device_auth(self) -> dict:
        """用设备码换取 token。用户未授权时返回 pending，让调用方继续轮询。"""
        with _AUTH_STATE_LOCK:
            device = self._device or _auth_state
        if not device or "device_code" not in device:
            raise BaiduUploadError(-1, "尚未发起设备码授权，请先点击「授权网盘」")
        device_code = device["device_code"]
        # 使用 POST 表单传递敏感 client_secret 与 device_code，避免进入 URL
        data = self._request_json(
            "POST",
            OAUTH_TOKEN,
            data={
                "grant_type": "device_token",
                "code": device_code,
                "client_id": self.app_key,
                "client_secret": self.secret_key,
            },
        )
        if "access_token" not in data:
            err = str(data.get("error", ""))
            # 用户还没点授权
            if "authorization_pending" in err or "pending" in err or "slow_down" in err:
                return {"status": "pending", "raw_error": err}
            if "expired" in err or "denied" in err:
                with _AUTH_STATE_LOCK:
                    self._device = None
                    save_auth_state(None)
            desc = data.get("error_description") or err or "授权失败"
            raise BaiduUploadError(-1, f"换取 token 失败: {desc}")
        with self._token_lock:
            self.access_token = data["access_token"]
            self.refresh_token = data.get("refresh_token", self.refresh_token)
            self.expires_at = time.time() + int(data.get("expires_in", 2592000))
            save_token_file({
                "access_token": self.access_token,
                "refresh_token": self.refresh_token,
                "expires_at": self.expires_at,
            })
        with _AUTH_STATE_LOCK:
            self._device = None
            save_auth_state(None)
        return {"status": "ok", "expires_in": data.get("expires_in"), "scope": data.get("scope")}

    # ---------- token ----------
    def refresh_access_token(self, failed_token: str | None = None) -> str:
        """用 refresh_token 换取新的 access_token（全程持锁，防止并发消耗单次 refresh_token）。"""
        with self._token_lock:
            self._sync_from_disk_locked()
            # 双重检查：若其他线程已刷新为新 token，直接复用
            if failed_token and self.access_token and self.access_token != failed_token:
                return self.access_token
            if not (self.refresh_token and self.app_key and self.secret_key):
                raise BaiduUploadError(-1, "缺少 refresh_token 或应用凭据，无法刷新令牌")
            data = self._request_json(
                "POST",
                OAUTH_TOKEN,
                data={
                    "grant_type": "refresh_token",
                    "refresh_token": self.refresh_token,
                    "client_id": self.app_key,
                    "client_secret": self.secret_key,
                },
            )
            if "error" in data or "access_token" not in data:
                desc = data.get("error_description") or data.get("error") or "未知错误"
                raise BaiduUploadError(-1, f"刷新令牌失败: {desc}")
            self.access_token = data["access_token"]
            # 官方：refresh_token 用后即失效，必须替换为响应里的新值
            if data.get("refresh_token"):
                self.refresh_token = data["refresh_token"]
            self.expires_at = time.time() + int(data.get("expires_in", 2592000))
            save_token_file({
                "access_token": self.access_token,
                "refresh_token": self.refresh_token,
                "expires_at": self.expires_at,
            })
            return self.access_token

    def _token(self) -> str:
        with self._token_lock:
            self._sync_from_disk_locked()
            # 提前 5 分钟主动刷新即将过期的 token
            if (
                self.refresh_token
                and self.app_key
                and self.secret_key
                and (not self.access_token or (self.expires_at and self.expires_at - time.time() < 300))
            ):
                return self.refresh_access_token(failed_token=self.access_token)
            return self.access_token

    def _call(self, method: str, url: str, *, retry_auth: bool = True, **kwargs) -> dict:
        """带 access_token 调用 API；遇到令牌失效自动刷新后保留原始参数重试一次。"""
        orig_params = dict(kwargs.pop("params", {}))
        used_token = self._token()
        req_params = dict(orig_params)
        req_params["access_token"] = used_token
        data = self._request_json(method, url, params=req_params, **kwargs)
        errno = data.get("errno")
        if errno in (3, -6, 31034) and retry_auth and self.refresh_token:
            self.refresh_access_token(failed_token=used_token)
            return self._call(method, url, retry_auth=False, params=orig_params, **kwargs)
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

    @staticmethod
    def _read_chunk(local_path: str, offset: int, length: int) -> bytes:
        """跨平台线程安全分片读取，避免 Windows 无 os.pread 与关闭句柄竞争。"""
        with open(local_path, "rb") as tf:
            tf.seek(offset)
            return tf.read(length)

    # ---------- 三步上传 ----------
    def upload(self, local_path: str, progress=None, cancel=None) -> dict:
        """上传单个文件。progress(pct: int, detail: str)，cancel() -> bool。"""
        if not self.enabled:
            raise BaiduUploadError(-1, "百度网盘上传未启用或未授权")
        if not os.path.isfile(local_path):
            raise FileNotFoundError(local_path)

        def check_cancel() -> None:
            if cancel and cancel():
                raise DownloadCancelled()

        def report(pct, detail):
            check_cancel()
            if progress:
                progress(pct, detail)

        size = os.path.getsize(local_path)
        vip_type = self._vip_type()
        chunk_size, _ = plan_chunk_size(size, vip_type)  # 超上限或 0 字节在此直接报错
        report(0, f"计算文件校验值（{size / 1024 ** 3:.2f} GB，{chunk_size // 1024 // 1024} MB/片）")
        content_md5, slice_md5, block_list, size = self._md5_and_blocks(local_path, chunk_size)
        if not block_list:
            raise BaiduUploadError(-1, "文件大小为 0 字节，无法上传")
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
        # 断点续传：仅当缓存的 uploadid 对应同一文件且未过期时复用
        cached_uid = self._uploadid_for(remote_path, size, content_md5)
        reused_uid = False
        if cached_uid:
            pre_data["uploadid"] = cached_uid
            reused_uid = True
        try:
            pre = self._call("POST", f"{BASE}/xpan/file", params={"method": "precreate"}, data=pre_data)
        except BaiduUploadError:
            # 若缓存 uploadid 失效导致 precreate 报错，清除旧 uploadid 重试一次全新预上传
            if reused_uid:
                self._forget_uploadid(remote_path)
                pre_data.pop("uploadid", None)
                reused_uid = False
                pre = self._call("POST", f"{BASE}/xpan/file", params={"method": "precreate"}, data=pre_data)
            else:
                raise

        if pre.get("return_type") == 2:
            report(100, "秒传成功（服务端已有相同文件）")
            self._forget_uploadid(remote_path)
            return {"path": remote_path, "size": size, "chunks": len(block_list), "rapid": True}

        uploadid = pre.get("uploadid")
        if not uploadid:
            raise BaiduUploadError(-1, f"预上传未返回 uploadid: {pre}")
        self._remember_uploadid(remote_path, uploadid, size, content_md5)

        # 服务端返回需要上传的分片序号
        raw_pending = pre.get("block_list")
        if isinstance(raw_pending, list):
            if raw_pending:
                pending = [int(i) for i in raw_pending]
            elif reused_uid:
                # 断点续传且所有分片云端均已就绪，直接进入合并
                pending = []
            else:
                pending = list(range(len(block_list)))
        else:
            pending = list(range(len(block_list)))

        total_pending = len(pending)
        report(5, f"需上传 {total_pending}/{len(block_list)} 个分片（其余云端已有）")

        # 2) 分片上传（并发 + 单片重试）
        workers = max(1, min(8, int(os.environ.get("BAIDU_UPLOAD_WORKERS", "4"))))
        stop_flag = threading.Event()

        def _upload_one(idx: int) -> None:
            if stop_flag.is_set() or (cancel and cancel()):
                raise DownloadCancelled()
            chunk = self._read_chunk(local_path, idx * chunk_size, chunk_size)
            if not chunk:
                raise BaiduUploadError(-1, f"分片 {idx} 读取为空，文件可能在上传中被修改")
            self._upload_chunk(remote_path, uploadid, idx, chunk, stop_flag=stop_flag, cancel=cancel)

        if pending:
            done = 0
            pool = ThreadPoolExecutor(max_workers=workers)
            try:
                futures = {pool.submit(_upload_one, idx): idx for idx in pending}
                for fut in as_completed(futures):
                    try:
                        fut.result()
                    except Exception:
                        stop_flag.set()
                        for other in futures:
                            other.cancel()
                        raise
                    done += 1
                    report(
                        5 + int(90 * done / max(total_pending, 1)),
                        f"上传分片 {done}/{total_pending}（并发 {workers}）",
                    )
            finally:
                pool.shutdown(wait=False, cancel_futures=True)

        check_cancel()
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
                "block_list": json.dumps(block_list),
                "uploadid": uploadid,
                "rtype": "3",
            },
        )
        self._forget_uploadid(remote_path)
        report(100, f"上传完成: {created.get('path', remote_path)}")
        return {
            "path": created.get("path", remote_path),
            "size": size,
            "chunks": len(block_list),
            "rapid": False,
        }

    # ---------- 断点续传状态 ----------
    def _uploadid_path(self, remote_path: str) -> Path:
        key = hashlib.md5(remote_path.encode("utf-8")).hexdigest()
        return config_dir() / f"uploadid_{key}.json"

    def _uploadid_for(self, remote_path: str, size: int | None = None, content_md5: str | None = None) -> str | None:
        p = self._uploadid_path(remote_path)
        if not p.is_file():
            return None
        try:
            with open(p, "r", encoding="utf-8") as f:
                data = json.load(f)
            if data.get("remote_path") != remote_path:
                return None
            ts = float(data.get("ts", 0) or 0)
            if ts and time.time() - ts > UPLOADID_TTL:
                self._forget_uploadid(remote_path)
                return None
            if size is not None and data.get("size") not in (None, size):
                return None
            if content_md5 is not None and data.get("content_md5") not in (None, content_md5):
                return None
            return data.get("uploadid")
        except (OSError, ValueError):
            return None

    def _remember_uploadid(
        self, remote_path: str, uploadid: str, size: int | None = None, content_md5: str | None = None
    ) -> None:
        p = self._uploadid_path(remote_path)
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.parent / f".{p.name}.{os.getpid()}.{threading.get_ident()}.tmp"
        payload = {
            "remote_path": remote_path,
            "uploadid": uploadid,
            "size": size,
            "content_md5": content_md5,
            "ts": time.time(),
        }
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(payload, f)
            os.replace(tmp, p)
        except OSError:
            try:
                if tmp.exists():
                    tmp.unlink()
            except OSError:
                pass

    def _forget_uploadid(self, remote_path: str) -> None:
        p = self._uploadid_path(remote_path)
        if p.is_file():
            try:
                p.unlink()
            except OSError:
                pass

    def _upload_chunk(
        self,
        remote_path: str,
        uploadid: str,
        idx: int,
        chunk: bytes,
        *,
        stop_flag: threading.Event | None = None,
        cancel=None,
    ) -> None:
        """单片上传，带指数退避重试与取消检查。"""
        last = None
        for attempt in range(3):
            if (stop_flag and stop_flag.is_set()) or (cancel and cancel()):
                raise DownloadCancelled()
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
            except DownloadCancelled:
                raise
            except Exception as e:  # noqa: BLE001 - 单片失败重试
                last = e
                if attempt < 2:
                    wait_sec = 2 ** attempt
                    if stop_flag:
                        if stop_flag.wait(wait_sec):
                            raise DownloadCancelled()
                    else:
                        time.sleep(wait_sec)
        raise last

    def verify_upload(self, remote_path: str, expected_size: int) -> bool:
        """复核网盘文件存在且大小一致。删本地前必须通过这一关。

        只比 size 不比 md5 —— 百度返回的 md5 是其自有指纹算法（含非 hex 字符），
        不能与标准 MD5 直接比较。size 一致 + create 返回成功足以证明上传落盘。
        """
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
                if item.get("isdir") == 1:
                    continue
                if posixpath.basename(item.get("path", "")) == filename:
                    return int(item.get("size", -1)) == int(expected_size)
            if len(entries) < 1000:
                return False
            page += 1000


def get_client() -> BaiduNetdisk:
    """获取进程级共享的网盘上传实例，确保锁与 token 状态跨线程/跨请求一致。"""
    global _client_singleton
    with _client_init_lock:
        if _client_singleton is None:
            _client_singleton = BaiduNetdisk()
        with _AUTH_STATE_LOCK:
            if _auth_state is not None:
                _client_singleton._device = _auth_state
        return _client_singleton


def reset_client() -> None:
    """重置单例（主要供测试使用）。"""
    global _client_singleton
    with _client_init_lock:
        _client_singleton = None


def save_auth_state(state: dict | None) -> None:
    global _auth_state
    _auth_state = state
