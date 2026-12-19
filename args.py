import argparse
import random
import re
from urllib.request import Request, urlopen

from bs4 import BeautifulSoup

from config import headers


def _str_to_bool(v) -> bool:
    if isinstance(v, bool):
        return v
    s = str(v).strip().lower()
    if s in ("1", "true", "yes", "y", "on"):
        return True
    if s in ("0", "false", "no", "n", "off"):
        return False
    raise argparse.ArgumentTypeError(f"无效的布尔值: {v}")


def get_parser():
    parser = argparse.ArgumentParser(description="Jable TV Downloader")
    parser.add_argument(
        "--random",
        nargs="?",
        const=True,
        default=False,
        type=_str_to_bool,
        help="下载随机推荐影片（可传 --random 或 --random True/False）",
    )
    parser.add_argument(
        "--url",
        type=str,
        default="",
        help="Jable TV URL to download",
    )
    parser.add_argument(
        "--all-urls",
        "--all_urls",
        dest="all_urls",
        type=str,
        default="",
        help="Jable URL contains multiple avs",
    )
    return parser


def av_recommand():
    url = "https://jable.tv/"
    request = Request(url, headers=headers)
    with urlopen(request, timeout=15) as resp:
        web_content = resp.read()
    soup = BeautifulSoup(web_content, "html.parser")
    h6_tags = soup.find_all("h6", class_="title")
    av_list = re.findall(r'https://[^\s"\'<>]+', str(h6_tags))
    if not av_list:
        raise RuntimeError("未能从首页解析到推荐影片链接")
    return random.choice(av_list)
