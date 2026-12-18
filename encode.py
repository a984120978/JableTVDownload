import os
import subprocess
from tqdm import tqdm

from exceptions import DownloadCancelled
from ffmpeg_util import require_ffmpeg


def get_segment_count(folder_path):
    """取得 concat_list.txt 中的片段總數以顯示進度"""
    try:
        with open(os.path.join(folder_path, 'concat_list.txt'), 'r', encoding='utf-8') as f:
            return sum(1 for line in f if line.startswith('file'))
    except Exception:
        return None


def ffmpegEncode(folder_path, file_name, action=1, progress=None, cancel=None):
    """
    結合合成與快速無損轉檔
    - 使用 concat demuxer 避免兩次讀寫
    - 不重新壓縮畫面，畫質完全不變
    - 修正音訊封包格式（ADTS → ASC）
    - 加上 faststart
    - 全程使用絕對路徑，不改變行程 cwd（多任務並行必須）
    """
    if action == 0:
        return

    concat_list = os.path.join(folder_path, 'concat_list.txt')
    dst = os.path.join(folder_path, f'{file_name}.mp4')

    if not os.path.exists(concat_list):
        raise RuntimeError(f'找不到合成清單 {concat_list}')

    ffmpeg_bin = require_ffmpeg()

    total_segments = get_segment_count(folder_path) or 1

    cmd = [ffmpeg_bin, '-y',
           '-f', 'concat',
           '-safe', '0',
           '-i', concat_list,
           '-c', 'copy',
           '-bsf:a', 'aac_adtstoasc',
           '-movflags', '+faststart',
           '-progress', 'pipe:1',
           '-nostats',
           '-loglevel', 'info',
           dst]

    process = subprocess.Popen(cmd, stdout=subprocess.PIPE,
                               stderr=subprocess.STDOUT, text=True,
                               bufsize=1, encoding='utf-8', errors='replace',
                               cwd=folder_path)

    use_pbar = progress is None
    pbar = None
    if use_pbar:
        pbar = tqdm(total=total_segments, unit='片段', desc='🚀 快速合成與轉檔',
                    bar_format='{desc}: {percentage:3.0f}%|{bar}| {n_fmt}/{total_fmt} '
                               '[{elapsed}<{remaining}]',
                    dynamic_ncols=True, colour='yellow')

    processed_segments = 0
    try:
        for line in process.stdout:
            if cancel and cancel():
                process.kill()
                process.wait()
                raise DownloadCancelled()

            if 'Opening' in line and 'for reading' in line:
                processed_segments += 1
                if processed_segments <= total_segments:
                    if pbar:
                        pbar.update(1)
                    if progress:
                        progress("encode", 80 + int(15 * processed_segments / total_segments),
                                 f"合成 {processed_segments}/{total_segments} 片段")

            if line.startswith('progress=end'):
                if processed_segments < total_segments:
                    if pbar:
                        pbar.update(total_segments - processed_segments)
                    if progress:
                        progress("encode", 95, "合成结束")
    finally:
        if pbar:
            pbar.close()

    process.wait()

    if process.returncode != 0:
        raise RuntimeError('ffmpeg 合成失敗')

    if os.path.exists(concat_list):
        os.remove(concat_list)
