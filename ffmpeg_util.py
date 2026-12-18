"""定位 ffmpeg 可执行文件。

查找顺序：显式环境变量 → PATH → winget / 常见安装目录。
无需把 ffmpeg 加入 PATH，也无需手动设置 FFMPEG_PATH。
"""

import glob
import os
import shutil

# winget 安装目录（含版本 hash 与版本号，用通配符匹配）
_PATTERNS = [
    r"%LOCALAPPDATA%\Microsoft\WinGet\Packages\Gyan.FFmpeg_*\ffmpeg-*\bin\ffmpeg.exe",
    r"%LOCALAPPDATA%\Microsoft\WinGet\Packages\Gyan.FFmpeg_*\bin\ffmpeg.exe",
    r"%LOCALAPPDATA%\Microsoft\WinGet\Packages\*FFmpeg*\bin\ffmpeg.exe",
    r"%PROGRAMFILES%\ffmpeg\bin\ffmpeg.exe",
    r"%PROGRAMFILES(X86)%\ffmpeg\bin\ffmpeg.exe",
    r"%USERPROFILE%\scoop\apps\ffmpeg\current\bin\ffmpeg.exe",
]

_cache: str | None = None


def find_ffmpeg() -> str | None:
    global _cache
    if _cache:
        return _cache

    explicit = os.environ.get("FFMPEG_PATH")
    if explicit and os.path.isfile(explicit):
        _cache = explicit
        return explicit

    in_path = shutil.which("ffmpeg")
    if in_path:
        _cache = in_path
        return in_path

    base = os.path.dirname(os.path.abspath(__file__))
    patterns = [os.path.join(base, "ffmpeg.exe"), os.path.join(base, "bin", "ffmpeg.exe")]
    patterns += [os.path.expandvars(p) for p in _PATTERNS]

    for pattern in patterns:
        for path in glob.glob(pattern):
            if os.path.isfile(path):
                _cache = path
                return path
    return None


def require_ffmpeg() -> str:
    path = find_ffmpeg()
    if not path:
        raise RuntimeError(
            "未找到 ffmpeg。请安装后重试（winget install Gyan.FFmpeg），"
            "或用 FFMPEG_PATH 显式指定 ffmpeg.exe 路径。"
        )
    return path
