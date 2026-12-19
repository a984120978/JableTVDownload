from bs4 import BeautifulSoup

from crawler import initWebDriver
from download import validate_public_url


def movieLinks(url):
    validate_public_url(url)
    links = []
    dr = None
    try:
        dr = initWebDriver()
        dr.get(url)
        bs = BeautifulSoup(dr.page_source or "", "html.parser")
        a_tags = bs.select("div.img-box>a")
        for a_tag in a_tags:
            href = (a_tag.get("href") or "").strip()
            if href and href.startswith(("http://", "https://")):
                links.append(href)
    finally:
        if dr is not None:
            try:
                dr.quit()
            except Exception:
                pass
    print(f"获取到 {len(links)} 个影片")
    return links
