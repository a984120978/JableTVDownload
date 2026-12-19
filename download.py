import ipaddress
import os
import re
import shutil
import socket
import time
from urllib.parse import urljoin, urlparse, urlunparse

import m3u8
import requests

from config import headers
from cover import getCover
from crawler import initWebDriver, prepareCrawl
from delete import deleteM3u8, deleteMp4
from encode import ffmpegEncode
from exceptions import DownloadCancelled
from ffmpeg_util import require_ffmpeg
from merge import mergeMp4

MAX_M3U8_BYTES = 20 * 1024 * 1024  # 20 MB 上限，防止异常超大响应耗尽内存
_M3U8_URL_RE = re.compile(r'https?://[^\s"\'<>\\]+\.m3u8(?:\?[^\s"\'<>\\]*)?', re.IGNORECASE)


def _is_forbidden_ip(ip_obj) -> bool:
    return (
        ip_obj.is_private
        or ip_obj.is_loopback
        or ip_obj.is_link_local
        or ip_obj.is_multicast
        or ip_obj.is_reserved
        or ip_obj.is_unspecified
    )


def validate_public_url(url: str) -> str:
    """校验 URL 协议与目标地址，阻断内网/回环/元数据地址以防 SSRF。"""
    url = (url or "").strip()
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https"):
        raise ValueError("URL 必须以 http:// 或 https:// 开头")
    host = (parsed.hostname or "").strip().lower()
    if not host:
        raise ValueError("URL 缺少有效主机名")
    if host in ("localhost", "localhost.localdomain") or host.endswith(".local"):
        raise ValueError("禁止访问本地或内网地址")

    # 1) 直接字面量 IP 校验
    try:
        ip_obj = ipaddress.ip_address(host)
        if _is_forbidden_ip(ip_obj):
            raise ValueError("禁止访问内网、回环或保留 IP 地址")
        return url
    except ValueError as exc:
        if "禁止访问" in str(exc):
            raise

    # 2) DNS 解析结果校验（解析失败时放行给下游网络层报错，避免离线环境误拦截合法域名格式）
    try:
        infos = socket.getaddrinfo(host, parsed.port or (443 if parsed.scheme == "https" else 80), type=socket.SOCK_STREAM)
        for info in infos:
            addr = info[4][0]
            try:
                ip_obj = ipaddress.ip_address(addr)
            except ValueError:
                continue
            if _is_forbidden_ip(ip_obj):
                raise ValueError("目标域名解析到内网或保留地址，已拒绝访问")
    except socket.gaierror:
        pass
    return url


def normalize_url(url: str) -> str:
    """归一化影片 URL：路径确保以 / 结尾。

    jable.tv 的 /videos/xxx（无尾斜杠）会跳到 404.php，必须带 / 才能拿到 m3u8。
    """
    url = url.strip()
    parsed = urlparse(url)
    path = parsed.path
    if path and not path.endswith("/"):
        path += "/"
    return urlunparse(parsed._replace(path=path))


def safe_dir_name(url: str) -> str:
    """从 URL 提取安全、大小写一致的目录名，防止路径遍历。"""
    path = urlparse(url).path
    parts = [p for p in path.split("/") if p]
    if not parts:
        raise ValueError(f"无法从 URL 解析影片编号: {url}")
    raw = parts[-1]
    cleaned = re.sub(r"[^\w\-.]", "_", raw).strip(".").lower()
    if not cleaned or cleaned in (".", "..") or "/" in cleaned or "\\" in cleaned:
        raise ValueError(f"无法从 URL 解析安全的影片编号: {url}")
    return cleaned


def _parse_hls_iv(iv_str: str | None) -> bytes | None:
    """解析 RFC 8216 HLS 128-bit 十六进制 IV；缺省返回 None（按分片序号生成）。"""
    if not iv_str:
        return None
    s = iv_str.strip()
    if s.lower().startswith("0x"):
        s = s[2:]
    if not s:
        return None
    try:
        return bytes.fromhex(s.zfill(32))[-16:]
    except ValueError:
        # 兼容非标准 16 字节文本 IV
        raw = s.encode("utf-8")
        return raw[:16].ljust(16, b"\x00")


def _fetch_bytes_safe(url: str, *, timeout: int = 20, max_bytes: int = MAX_M3U8_BYTES) -> bytes:
    """带 SSRF 校验、超时与体积上限的安全 HTTP 下载。"""
    validate_public_url(url)
    with requests.get(url, headers=headers, timeout=timeout, stream=True, allow_redirects=True) as resp:
        # 检查最终重定向落点是否仍在公网
        if resp.url and resp.url != url:
            validate_public_url(resp.url)
        resp.raise_for_status()
        chunks = []
        total = 0
        for chunk in resp.iter_content(chunk_size=65536):
            if not chunk:
                continue
            total += len(chunk)
            if total > max_bytes:
                raise RuntimeError(f"响应体积超过安全上限 ({max_bytes} 字节)")
            chunks.append(chunk)
        return b"".join(chunks)


def download(url, progress=None, cancel=None, base_dir=None):
    """
    下载单个影片。

    progress(stage, pct, detail)  # stage: init/parse/download/merge/encode/cover/done
    cancel() -> bool              # 返回 True 时中断
    base_dir                      # 下载根目录，默认当前工作目录
    """
    def report(stage, pct, detail=""):
        if cancel and cancel():
            raise DownloadCancelled()
        if progress:
            progress(stage, pct, detail)
        else:
            print(f"[{stage}] {pct}% {detail}")

    def check_cancel():
        return bool(cancel and cancel())

    url = normalize_url(validate_public_url(url))

    require_ffmpeg()

    root = os.path.realpath(base_dir or os.getcwd())
    os.makedirs(root, exist_ok=True)

    # 磁盘空间保护：低于阈值拒绝下载，避免写到一半磁盘满
    min_free_mb = int(os.environ.get("MIN_FREE_DISK_MB", "2048"))
    try:
        free_mb = shutil.disk_usage(root).free // (1024 * 1024)
        if free_mb < min_free_mb:
            raise RuntimeError(f"磁盘空间不足：剩余 {free_mb} MB，低于阈值 {min_free_mb} MB")
    except RuntimeError:
        raise
    except OSError:
        pass

    report("init", 2, f"正在下载影片: {url}")
    dirName = safe_dir_name(url)

    folderPath = os.path.realpath(os.path.join(root, dirName))
    if os.path.commonpath([root, folderPath]) != root or folderPath == root:
        raise ValueError(f"非法的目标目录路径: {dirName}")

    finalVideo = os.path.join(folderPath, dirName + ".mp4")
    if os.path.isfile(finalVideo) and os.path.getsize(finalVideo) > 0:
        report("done", 100, "档案已存在，跳过下载")
        return folderPath
    os.makedirs(folderPath, exist_ok=True)

    dr = None
    m3u8url = None
    html = ""
    try:
        dr = initWebDriver()
        dr.get(url)
        # m3u8 地址由前端 JS 注入，首次 page_source 可能还没出现 → 轮询等待，最多 25 秒
        deadline = time.time() + 25
        while time.time() < deadline:
            if check_cancel():
                raise DownloadCancelled()
            html = dr.page_source or ""
            match = _M3U8_URL_RE.search(html)
            if match:
                m3u8url = match.group(0)
                break
            time.sleep(0.5)
    finally:
        if dr is not None:
            try:
                dr.quit()
            except Exception:
                pass
    if check_cancel():
        raise DownloadCancelled()

    if not m3u8url:
        raise RuntimeError("页面中未找到 m3u8 地址（可能的反爬或影片失效）")
    validate_public_url(m3u8url)
    report("parse", 6, "已取得 m3u8 位址")

    m3u8_content = _fetch_bytes_safe(m3u8url, timeout=20, max_bytes=MAX_M3U8_BYTES)
    m3u8file = os.path.join(folderPath, dirName + ".m3u8")
    tmp_m3u8 = m3u8file + ".tmp"
    with open(tmp_m3u8, "wb") as f:
        f.write(m3u8_content)
    os.replace(tmp_m3u8, m3u8file)

    m3u8obj = m3u8.load(m3u8file)
    media_sequence = int(m3u8obj.media_sequence or 0)

    # 支持绝对路径 / 根相对路径 / 相对路径片段 URI
    tsList = [urljoin(m3u8url, seg.uri) for seg in m3u8obj.segments if seg.uri]
    if not tsList:
        raise RuntimeError("m3u8 中没有片段")

    m3u8uri = ""
    m3u8iv = None
    for key in m3u8obj.keys:
        if key and getattr(key, "uri", None):
            method = (getattr(key, "method", None) or "AES-128").upper()
            if method != "NONE":
                m3u8uri = key.uri
                m3u8iv = getattr(key, "iv", None)

    if m3u8uri:
        keyurl = urljoin(m3u8url, m3u8uri)
        key_bytes = _fetch_bytes_safe(keyurl, timeout=15, max_bytes=1024)
        if len(key_bytes) not in (16, 24, 32):
            raise RuntimeError(f"获取到的 AES 密钥长度无效 ({len(key_bytes)} 字节)")
        ci_params = {
            "key": key_bytes,
            "iv": _parse_hls_iv(m3u8iv),
            "media_sequence": media_sequence,
        }
    else:
        ci_params = None
    report("parse", 8, f"解析完成，共 {len(tsList)} 个片段")

    deleteM3u8(folderPath)
    prepareCrawl(ci_params, folderPath, tsList, progress=progress, cancel=cancel)
    if check_cancel():
        raise DownloadCancelled()

    report("merge", 78, "正在准备合成清单")
    mergeMp4(folderPath, tsList)

    report("encode", 80, "正在合成与转档")
    ffmpegEncode(folderPath, dirName, 1, progress=progress, cancel=cancel)
    if check_cancel():
        raise DownloadCancelled()

    deleteMp4(folderPath)
    report("cover", 96, "正在取得封面")
    try:
        getCover(html_file=html, folder_path=folderPath, url_validator=validate_public_url)
    except Exception:
        pass

    report("done", 100, "下载完成")
    return folderPath
