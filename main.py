# author: hcjohn463
#!/usr/bin/env python
# coding: utf-8
import os
import sys

from args import av_recommand, get_parser
from download import download
from movies import movieLinks


def main():
    parser = get_parser()
    args = parser.parse_args()
    base_dir = os.environ.get("DOWNLOAD_DIR") or None
    env_url = os.environ.get("URL", "").strip()

    if args.url:
        download(args.url, base_dir=base_dir)
    elif args.random:
        url = av_recommand()
        download(url, base_dir=base_dir)
    elif args.all_urls:
        urls = movieLinks(args.all_urls)
        failed = []
        for idx, url in enumerate(urls, 1):
            print(f"\n[{idx}/{len(urls)}] 开始下载: {url}")
            try:
                download(url, base_dir=base_dir)
            except Exception as exc:
                print(f"下载失败 ({url}): {type(exc).__name__}: {exc}", file=sys.stderr)
                failed.append((url, str(exc)))
        if failed:
            print(f"\n批量下载结束，共有 {len(failed)}/{len(urls)} 个失败。", file=sys.stderr)
            sys.exit(1)
    elif env_url:
        download(env_url, base_dir=base_dir)
    else:
        url = input("输入 jable 网址: ").strip()
        if not url:
            print("未输入网址，已退出。")
            return
        download(url, base_dir=base_dir)


if __name__ == "__main__":
    main()
