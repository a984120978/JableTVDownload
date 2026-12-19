import os
import re
import shutil
import sys
import zipfile

import requests
from bs4 import BeautifulSoup

VERSION_RE = re.compile(r"^\d+\.\d+\.\d+\.\d+$")


def get_chromedriver_version():
    url = "https://googlechromelabs.github.io/chrome-for-testing/"
    response = requests.get(url, timeout=30)
    response.raise_for_status()

    soup = BeautifulSoup(response.text, "html.parser")
    version_code = None
    for tr in soup.find_all("tr", class_="status-ok"):
        if tr.find("a", string="Stable"):
            code_tag = tr.find("code")
            if code_tag:
                version_code = code_tag.text.strip()
                break

    if not version_code or not VERSION_RE.match(version_code):
        raise RuntimeError(f"未能解析到有效的 Stable ChromeDriver 版本号: {version_code!r}")
    print(f"检测到 Stable 版本: {version_code}")
    return version_code


def download_chromedriver(download_link, zip_path="chromedriver.zip"):
    with requests.get(download_link, timeout=60, stream=True) as response:
        response.raise_for_status()
        with open(zip_path, "wb") as file:
            for chunk in response.iter_content(chunk_size=65536):
                if chunk:
                    file.write(chunk)
    print("下载成功!")


def unzip_chromedriver(zip_path="chromedriver.zip", target_dir="."):
    abs_target = os.path.realpath(target_dir)
    with zipfile.ZipFile(zip_path, "r") as zip_ref:
        # 校验压缩包路径，防止 Zip Slip 目录穿越
        for member in zip_ref.infolist():
            dest_path = os.path.realpath(os.path.join(abs_target, member.filename))
            if os.path.commonpath([abs_target, dest_path]) != abs_target:
                raise RuntimeError(f"压缩包包含非法路径: {member.filename}")
        zip_ref.extractall(abs_target)


def main():
    zip_path = "chromedriver.zip"
    extracted_dir = "chromedriver-win64"
    try:
        chromedriver_version = get_chromedriver_version()
        download_link = (
            f"https://storage.googleapis.com/chrome-for-testing-public/"
            f"{chromedriver_version}/win64/chromedriver-win64.zip"
        )
        download_chromedriver(download_link, zip_path)
        unzip_chromedriver(zip_path, ".")

        file_source = os.path.join(extracted_dir, "chromedriver.exe")
        if not os.path.isfile(file_source):
            raise RuntimeError(f"解压后未找到 {file_source}")
        os.replace(file_source, os.path.join(".", "chromedriver.exe"))
        print("chromedriver.exe 更新完成")
    finally:
        if os.path.isdir(extracted_dir):
            shutil.rmtree(extracted_dir, ignore_errors=True)
        if os.path.isfile(zip_path):
            try:
                os.remove(zip_path)
            except OSError:
                pass


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"获取 ChromeDriver 失败: {exc}", file=sys.stderr)
        sys.exit(1)
