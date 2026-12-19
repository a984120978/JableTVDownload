import concurrent.futures
import os
import threading
import time

import requests
from Crypto.Cipher import AES
from Crypto.Util.Padding import unpad
from requests.adapters import HTTPAdapter
from selenium import webdriver
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.chrome.service import Service
from tqdm import tqdm

from config import headers
from exceptions import DownloadCancelled

MAX_RETRY_ROUNDS = 10
_thread_local = threading.local()


def segment_filename(idx: int) -> str:
    """使用确定性顺序文件名，避免远程文件名带来的路径遍历、query 参数报错和重名冲突。"""
    return f"seg_{idx:06d}.ts"


def _get_thread_session() -> requests.Session:
    """每线程独立 Session，避免 requests.Session 跨线程共享导致连接池竞争。"""
    sess = getattr(_thread_local, "session", None)
    if sess is None:
        sess = requests.Session()
        sess.headers.update(headers)
        adapter = HTTPAdapter(pool_connections=4, pool_maxsize=4)
        sess.mount("https://", adapter)
        sess.mount("http://", adapter)
        _thread_local.session = sess
    return sess


def initWebDriver():
    options = Options()
    options.add_argument("--no-sandbox")
    options.add_argument("--disable-dev-shm-usage")
    options.add_argument("--disable-extensions")
    options.add_argument("--disable-gpu")
    options.add_argument("--headless=new")
    options.add_argument("--window-size=1920,1080")
    options.add_argument(
        "user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    )
    chrome_bin = os.environ.get("CHROME_BIN")
    if chrome_bin and os.path.exists(chrome_bin):
        options.binary_location = chrome_bin
    driver_path = os.environ.get("CHROMEDRIVER_PATH")
    if driver_path and os.path.exists(driver_path):
        dr = webdriver.Chrome(service=Service(executable_path=driver_path), options=options)
    else:
        dr = webdriver.Chrome(options=options)
    return dr


def _decrypt_segment(ci_params: dict, idx: int, data: bytes) -> bytes:
    if not data or len(data) % 16 != 0:
        raise ValueError(f"加密片段 {idx} 长度不是 16 的倍数 ({len(data)})")
    iv = ci_params.get("iv")
    if iv is None:
        seq = int(ci_params.get("media_sequence", 0)) + idx
        iv = seq.to_bytes(16, "big")
    ci = AES.new(ci_params["key"], AES.MODE_CBC, iv)
    plain = ci.decrypt(data)
    try:
        return unpad(plain, 16)
    except ValueError:
        return plain


def scrape(ci_params, folderPath, idx, url, cancel=None):
    """下载单个 ts 片段并以临时文件原子落盘。返回是否成功。"""
    if cancel and cancel():
        raise DownloadCancelled()

    saveName = os.path.join(folderPath, segment_filename(idx))
    tmpName = f"{saveName}.{threading.get_ident()}.tmp"

    try:
        session = _get_thread_session()
        response = session.get(url, headers=headers, timeout=30)
        if cancel and cancel():
            raise DownloadCancelled()
        if response.status_code == 200 and response.content:
            content_ts = response.content
            if ci_params:
                content_ts = _decrypt_segment(ci_params, idx, content_ts)
            if not content_ts:
                return False
            with open(tmpName, "wb") as f:
                f.write(content_ts)
            os.replace(tmpName, saveName)
            return True
    except DownloadCancelled:
        raise
    except Exception:
        pass
    finally:
        if os.path.exists(tmpName):
            try:
                os.remove(tmpName)
            except OSError:
                pass
    return False


def measureSpeed(tsList, sample_count=3, cancel=None):
    """并行测速，减少启动延迟。"""
    sample = tsList[:sample_count]
    if not sample:
        return 2.0, 0

    def _fetch(url):
        if cancel and cancel():
            raise DownloadCancelled()
        t0 = time.time()
        try:
            with requests.Session() as s:
                response = s.get(url, headers=headers, timeout=15)
            size_kb = len(response.content) / 1024
            return time.time() - t0, size_kb
        except Exception:
            return 2.0, 0

    with concurrent.futures.ThreadPoolExecutor(max_workers=len(sample)) as ex:
        results = list(ex.map(_fetch, sample))
    times = [r[0] for r in results]
    sizes = [r[1] for r in results]
    avg_sec = sum(times) / len(times) if times else 2.0
    avg_speed_kb = sum(sizes) / sum(times) if sum(times) > 0 else 0
    return avg_sec, avg_speed_kb


def prepareCrawl(ci_params, folderPath, tsList, progress=None, cancel=None):
    """下载全部片段。progress(stage, pct, detail)，cancel() -> bool。"""
    indexed_list = list(enumerate(tsList))
    total = len(indexed_list)
    if total == 0:
        raise RuntimeError("没有可下载的视频片段")

    if cancel and cancel():
        raise DownloadCancelled()

    avg_sec_per_ts, avg_speed_kb = measureSpeed(tsList, cancel=cancel)
    workers = min(32, max(8, int(avg_speed_kb / 200)))

    if progress:
        progress("download", 10, f"开始下载 {total} 个片段（{workers} 线程）")
    else:
        print(f"开始下载 {total} 个片段（使用 {workers} 个线程）")

    estimated_sec = (total * avg_sec_per_ts) / workers
    est_m = int(estimated_sec // 60)
    est_s = int(estimated_sec % 60)
    if progress:
        progress("download", 10, f"预计 {est_m} 分 {est_s} 秒")
    else:
        print(f"预计等待时间: {est_m} 分 {est_s} 秒")

    startCrawl(ci_params, folderPath, indexed_list, total, workers, progress, cancel)

    if progress:
        progress("download", 75, "片段下载完成")
    else:
        print("\n爬取完成！")


def startCrawl(ci_params, folderPath, downloadList, total, workers, progress=None, cancel=None):
    lock = threading.Lock()
    _run_crawl(ci_params, folderPath, downloadList, total, workers, lock, progress, cancel)


def _run_crawl(ci_params, folderPath, downloadList, total, workers, lock,
               progress=None, cancel=None):
    round_num = 0
    use_pbar = progress is None
    pbar = None
    if use_pbar:
        pbar = tqdm(
            total=total,
            unit="片段",
            desc="⬇ 下載進度",
            bar_format="{desc}: {percentage:3.0f}%|{bar}| {n_fmt}/{total_fmt} "
                       "[{elapsed}<{remaining}, {rate_fmt}]",
            dynamic_ncols=True,
            colour="cyan",
        )

    try:
        remaining = []
        done = 0
        for idx, url in downloadList:
            seg_path = os.path.join(folderPath, segment_filename(idx))
            if os.path.isfile(seg_path) and os.path.getsize(seg_path) > 0:
                done += 1
            else:
                remaining.append((idx, url))

        if pbar and done:
            pbar.update(done)
        if progress and done:
            progress("download", 10 + int(65 * done / max(total, 1)), f"已存在 {done} 个片段，跳过")

        while remaining:
            if cancel and cancel():
                raise DownloadCancelled()
            round_num += 1
            if round_num > MAX_RETRY_ROUNDS:
                raise RuntimeError(
                    f"经过 {MAX_RETRY_ROUNDS} 轮重试仍有 {len(remaining)}/{total} 个片段下载失败"
                )

            next_remaining = []
            executor = concurrent.futures.ThreadPoolExecutor(max_workers=workers)
            try:
                future_map = {
                    executor.submit(scrape, ci_params, folderPath, idx, url, cancel): (idx, url)
                    for idx, url in remaining
                }
                for fut in concurrent.futures.as_completed(future_map):
                    if cancel and cancel():
                        for other in future_map:
                            other.cancel()
                        raise DownloadCancelled()
                    idx, url = future_map[fut]
                    try:
                        ok = fut.result()
                    except DownloadCancelled:
                        for other in future_map:
                            other.cancel()
                        raise
                    except Exception:
                        ok = False

                    if ok:
                        with lock:
                            done += 1
                            cur_done = done
                        if pbar is not None:
                            with lock:
                                pbar.update(1)
                        if progress:
                            progress(
                                "download",
                                10 + int(65 * cur_done / max(total, 1)),
                                f"已下载 {cur_done}/{total} 个片段",
                            )
                    else:
                        next_remaining.append((idx, url))
            finally:
                executor.shutdown(wait=False, cancel_futures=True)

            remaining = next_remaining
            if remaining:
                if round_num >= MAX_RETRY_ROUNDS:
                    raise RuntimeError(
                        f"经过 {MAX_RETRY_ROUNDS} 轮重试仍有 {len(remaining)}/{total} 个片段下载失败"
                    )
                backoff = min(5, round_num)
                if progress:
                    progress(
                        "download",
                        10 + int(65 * done / max(total, 1)),
                        f"第 {round_num}/{MAX_RETRY_ROUNDS} 轮完成，剩余 {len(remaining)} 个片段准备重试",
                    )
                else:
                    tqdm.write(
                        f"⚠ Round {round_num}/{MAX_RETRY_ROUNDS} 结束，还有 {len(remaining)} 个片段失败，{backoff}s 后重试..."
                    )
                # 分段 sleep 以便及时响应取消
                for _ in range(backoff * 5):
                    if cancel and cancel():
                        raise DownloadCancelled()
                    time.sleep(0.2)
    finally:
        if pbar:
            pbar.close()
