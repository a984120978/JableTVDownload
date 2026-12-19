import requests
import os
import re
import time
import urllib.request
import m3u8
from config import headers
from crawler import prepareCrawl, initWebDriver
from merge import mergeMp4
from encode import ffmpegEncode
from delete import deleteM3u8, deleteMp4
from cover import getCover
from exceptions import DownloadCancelled
from ffmpeg_util import require_ffmpeg


def normalize_url(url: str) -> str:
    """归一化影片 URL：路径确保以 / 结尾。

    jable.tv 的 /videos/xxx（无尾斜杠）会跳到 404.php，必须带 / 才能拿到 m3u8。
    """
    from urllib.parse import urlparse, urlunparse

    url = url.strip()
    parsed = urlparse(url)
    path = parsed.path
    if path and not path.endswith("/"):
        path += "/"
    return urlunparse(parsed._replace(path=path))


def download(url, progress=None, cancel=None, base_dir=None):
    """
    下载单个影片。

    progress(stage, pct, detail)  # stage: init/parse/download/merge/encode/cover/done
    cancel() -> bool              # 返回 True 时中断
    base_dir                      # 下载根目录，默认当前工作目录
    """
    def report(stage, pct, detail=""):
        if progress:
            if cancel and cancel():
                raise DownloadCancelled()
            progress(stage, pct, detail)
        else:
            print(f'[{stage}] {pct}% {detail}')

    def check_cancel():
        return bool(cancel and cancel())

    url = normalize_url(url)

    require_ffmpeg()

    root = base_dir or os.getcwd()
    os.makedirs(root, exist_ok=True)

    # 磁盘空间保护：低于阈值拒绝下载，避免写到一半磁盘满
    min_free_mb = int(os.environ.get("MIN_FREE_DISK_MB", "2048"))
    try:
        import shutil as _shutil
        free_mb = _shutil.disk_usage(root).free // (1024 * 1024)
        if free_mb < min_free_mb:
            raise RuntimeError(f'磁盘空间不足：剩余 {free_mb} MB，低于阈值 {min_free_mb} MB')
    except RuntimeError:
        raise
    except OSError:
        pass

    report("init", 2, f'正在下載影片: {url}')
    from urllib.parse import urlparse
    path = urlparse(url).path
    parts = [p for p in path.split('/') if p]
    if not parts:
        raise ValueError(f'无法从 URL 解析影片编号: {url}')
    dirName = re.sub(r'[^\w\-.]', '_', parts[-1])
    if not dirName:
        raise ValueError(f'无法从 URL 解析影片编号: {url}')

    folderPath = os.path.join(root, dirName)
    finalVideo = os.path.join(folderPath, dirName + '.mp4')
    if os.path.exists(finalVideo):
        report("done", 100, '檔案已存在, 跳過')
        return folderPath
    os.makedirs(folderPath, exist_ok=True)

    dr = None
    m3u8url = None
    try:
        dr = initWebDriver()
        dr.get(url)
        # m3u8 地址由前端 JS 注入，首次 page_source 可能还没出现 → 轮询等待，最多 25 秒
        deadline = time.time() + 25
        html = ""
        while time.time() < deadline:
            html = dr.page_source
            result = re.search(r"https://.+m3u8", html)
            if result:
                m3u8url = result[0]
                break
            if check_cancel():
                raise DownloadCancelled()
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
        raise RuntimeError('页面中未找到 m3u8 地址（可能的反爬或影片失效）')
    report("parse", 6, '已取得 m3u8 位址')

    downloadurl = m3u8url.rsplit('/', 1)[0]
    m3u8file = os.path.join(folderPath, dirName + '.m3u8')
    urllib.request.urlretrieve(m3u8url, m3u8file)

    m3u8obj = m3u8.load(m3u8file)
    m3u8uri = ''
    m3u8iv = ''
    for key in m3u8obj.keys:
        if key:
            m3u8uri = key.uri
            m3u8iv = key.iv

    tsList = [downloadurl + '/' + seg.uri for seg in m3u8obj.segments]
    if not tsList:
        raise RuntimeError('m3u8 中没有片段')

    if m3u8uri:
        keyurl = downloadurl + '/' + m3u8uri
        response = requests.get(keyurl, headers=headers, timeout=10)
        ci_params = {
            'key': response.content,
            'iv': m3u8iv.replace("0x", "")[:16].encode(),
        }
    else:
        ci_params = None
    report("parse", 8, f'解析完成，共 {len(tsList)} 个片段')

    deleteM3u8(folderPath)
    prepareCrawl(ci_params, folderPath, tsList, progress=progress, cancel=cancel)
    if check_cancel():
        raise DownloadCancelled()

    report("merge", 78, '正在準備合成清單')
    mergeMp4(folderPath, tsList)

    report("encode", 80, '正在合成與轉檔')
    ffmpegEncode(folderPath, dirName, 1, progress=progress, cancel=cancel)
    if check_cancel():
        raise DownloadCancelled()

    deleteMp4(folderPath)
    report("cover", 96, '正在取得封面')
    try:
        getCover(html_file=html, folder_path=folderPath)
    except Exception:
        pass

    report("done", 100, '下载完成')
    return folderPath
