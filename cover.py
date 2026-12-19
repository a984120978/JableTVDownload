import os

import requests
from bs4 import BeautifulSoup

from config import headers

MAX_COVER_BYTES = 10 * 1024 * 1024  # 10 MB 封面体积上限


def getCover(html_file, folder_path, url_validator=None):
    """从页面 meta 标签安全下载预览封面（防 SSRF、带超时与原子写入）。"""
    if not html_file:
        return False
    soup = BeautifulSoup(html_file, "html.parser")
    norm_folder = os.path.normpath(folder_path)
    cover_name = f"{os.path.basename(norm_folder)}.jpg"
    cover_path = os.path.join(norm_folder, cover_name)
    tmp_path = cover_path + ".tmp"

    for meta in soup.find_all("meta"):
        meta_content = (meta.get("content") or "").strip()
        if not meta_content or "preview.jpg" not in meta_content:
            continue
        if not meta_content.startswith(("http://", "https://")):
            continue
        try:
            if url_validator:
                url_validator(meta_content)
            with requests.get(meta_content, headers=headers, timeout=15, stream=True) as r:
                if url_validator and r.url and r.url != meta_content:
                    url_validator(r.url)
                if r.status_code != 200:
                    continue
                total = 0
                with open(tmp_path, "wb") as cover_fh:
                    for chunk in r.iter_content(chunk_size=8192):
                        if not chunk:
                            continue
                        total += len(chunk)
                        if total > MAX_COVER_BYTES:
                            raise ValueError("封面图片体积超过上限")
                        cover_fh.write(chunk)
            if total > 0:
                os.replace(tmp_path, cover_path)
                print(f"cover downloaded as {cover_name}")
                return True
        except Exception as e:
            print(f"unable to download cover: {e}")
        finally:
            if os.path.exists(tmp_path):
                try:
                    os.remove(tmp_path)
                except OSError:
                    pass
    return False
