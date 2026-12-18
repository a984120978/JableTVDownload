import os
import requests
from config import headers
from functools import partial
import concurrent.futures
import time
import copy
import threading
from tqdm import tqdm
from Crypto.Cipher import AES
from selenium import webdriver
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.chrome.service import Service

from exceptions import DownloadCancelled


def initWebDriver():
    options = Options()
    options.add_argument('--no-sandbox')
    options.add_argument('--disable-dev-shm-usage')
    options.add_argument('--disable-extensions')
    options.add_argument('--disable-gpu')
    options.add_argument('--headless=new')
    options.add_argument('--window-size=1920,1080')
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


def scrape(ci_params, folderPath, pbar, lock, session, urls):
    """下载单个 ts 片段。返回是否成功。"""
    fileName = urls.split('/')[-1][0:-3]
    saveName = os.path.join(folderPath, fileName + ".mp4")

    try:
        response = session.get(urls, headers=headers, timeout=30)
        if response.status_code == 200:
            content_ts = response.content
            if ci_params:
                ci = AES.new(ci_params['key'], AES.MODE_CBC, ci_params['iv'])
                content_ts = ci.decrypt(content_ts)
            with open(saveName, 'ab') as f:
                f.write(content_ts)
            if pbar is not None:
                with lock:
                    pbar.update(1)
            return True
    except Exception:
        pass
    return False


def measureSpeed(tsList, sample_count=3):
    """并行测速，减少启动延迟。"""
    sample = tsList[:sample_count]
    times = []
    sizes = []

    def _fetch(url):
        t0 = time.time()
        try:
            with requests.Session() as s:
                response = s.get(url, headers=headers, timeout=15)
            size_kb = len(response.content) / 1024
            return time.time() - t0, size_kb
        except Exception:
            return 2.0, 0

    with concurrent.futures.ThreadPoolExecutor(max_workers=sample_count) as ex:
        results = list(ex.map(_fetch, sample))
    times = [r[0] for r in results]
    sizes = [r[1] for r in results]
    avg_sec = sum(times) / len(times) if times else 2.0
    avg_speed_kb = sum(sizes) / sum(times) if sum(times) > 0 else 0
    return avg_sec, avg_speed_kb


def prepareCrawl(ci_params, folderPath, tsList, progress=None, cancel=None):
    """下载全部片段。progress(stage, pct, detail)，cancel() -> bool。"""
    downloadList = copy.deepcopy(tsList)
    total = len(downloadList)

    avg_sec_per_ts, avg_speed_kb = measureSpeed(tsList)
    workers = min(32, max(8, int(avg_speed_kb / 200)))

    if progress:
        progress("download", 10, f"开始下载 {total} 个片段（{workers} 线程）")
    else:
        print(f'开始下載 {total} 個片段（使用 {workers} 個執行緒）')

    estimated_sec = (total * avg_sec_per_ts) / workers
    est_m = int(estimated_sec // 60)
    est_s = int(estimated_sec % 60)
    if progress:
        progress("download", 10, f"预计 {est_m} 分 {est_s} 秒")
    else:
        print(f'預計等待時間: {est_m} 分 {est_s} 秒')

    startCrawl(ci_params, folderPath, downloadList, total, workers, progress, cancel)

    if progress:
        progress("download", 75, "片段下载完成")
    else:
        print('\n爬取完成！')


def startCrawl(ci_params, folderPath, downloadList, total, workers, progress=None, cancel=None):
    lock = threading.Lock()
    with requests.Session() as session:
        _run_crawl(ci_params, folderPath, downloadList, total, workers, lock, session,
                   progress, cancel)


def _run_crawl(ci_params, folderPath, downloadList, total, workers, lock, session,
               progress=None, cancel=None):
    round_num = 0
    use_pbar = progress is None
    pbar = None
    if use_pbar:
        pbar = tqdm(total=total, unit='片段', desc='⬇ 下載進度',
                    bar_format='{desc}: {percentage:3.0f}%|{bar}| {n_fmt}/{total_fmt} '
                               '[{elapsed}<{remaining}, {rate_fmt}]',
                    dynamic_ncols=True, colour='cyan')

    try:
        existing_count = 0
        initial_list = list(downloadList)
        for url in initial_list:
            file_ts = url.split('/')[-1][0:-3] + '.mp4'
            if os.path.exists(os.path.join(folderPath, file_ts)):
                existing_count += 1
                downloadList.remove(url)
        if pbar:
            pbar.update(existing_count)
        if progress and existing_count:
            progress("download", 10 + int(65 * existing_count / max(total, 1)),
                     f"已存在 {existing_count} 个片段，跳过")

        while downloadList:
            if cancel and cancel():
                raise DownloadCancelled()
            round_num += 1
            batch = list(downloadList)

            with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as executor:
                list(executor.map(
                    partial(scrape, ci_params, folderPath, pbar, lock, session), batch
                ))

            new_download_list = []
            for url in downloadList:
                file_ts = url.split('/')[-1][0:-3] + '.mp4'
                if not os.path.exists(os.path.join(folderPath, file_ts)):
                    new_download_list.append(url)
            downloadList = new_download_list

            done = total - len(downloadList)
            if progress:
                progress("download", 10 + int(65 * done / max(total, 1)),
                         f"已下载 {done}/{total} 个片段")

            if downloadList:
                if progress:
                    progress("download", 10 + int(65 * done / max(total, 1)),
                             f"第 {round_num} 轮重试，剩余 {len(downloadList)} 个片段")
                else:
                    tqdm.write(f'⚠ Round {round_num} 結束，還有 {len(downloadList)} 個片段失敗，準備重試...')
                time.sleep(1)
    finally:
        if pbar:
            pbar.close()
