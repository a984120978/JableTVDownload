import collections
import os
import subprocess

from tqdm import tqdm

from exceptions import DownloadCancelled
from ffmpeg_util import require_ffmpeg


def get_segment_count(folder_path):
    """取得 concat_list.txt 中的片段总数以显示进度"""
    try:
        with open(os.path.join(folder_path, "concat_list.txt"), "r", encoding="utf-8") as f:
            return sum(1 for line in f if line.startswith("file"))
    except Exception:
        return None


def ffmpegEncode(folder_path, file_name, action=1, progress=None, cancel=None):
    """
    结合合成与快速无损转档：
    - 使用 concat demuxer 避免两次读写
    - 仅允许同目录安全文件名（不再使用 -safe 0）
    - 先写入临时文件，成功后再原子重命名为最终 mp4，防止残缺文件被误判为已完成
    - 任何异常/取消时在 finally 中终止 ffmpeg 子进程并清理临时文件
    """
    if action == 0:
        return

    concat_list = os.path.join(folder_path, "concat_list.txt")
    dst = os.path.join(folder_path, f"{file_name}.mp4")
    tmp_dst = os.path.join(folder_path, f"{file_name}.tmp.mp4")

    if not os.path.isfile(concat_list):
        raise RuntimeError(f"找不到合成清单 {concat_list}")

    if os.path.exists(tmp_dst):
        try:
            os.remove(tmp_dst)
        except OSError:
            pass

    ffmpeg_bin = require_ffmpeg()
    total_segments = get_segment_count(folder_path) or 1

    cmd = [
        ffmpeg_bin,
        "-y",
        "-f", "concat",
        "-i", concat_list,
        "-c", "copy",
        "-bsf:a", "aac_adtstoasc",
        "-movflags", "+faststart",
        "-progress", "pipe:1",
        "-nostats",
        "-loglevel", "info",
        tmp_dst,
    ]

    process = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
        encoding="utf-8",
        errors="replace",
        cwd=folder_path,
    )

    use_pbar = progress is None
    pbar = None
    if use_pbar:
        pbar = tqdm(
            total=total_segments,
            unit="片段",
            desc="🚀 快速合成與轉檔",
            bar_format="{desc}: {percentage:3.0f}%|{bar}| {n_fmt}/{total_fmt} "
                       "[{elapsed}<{remaining}]",
            dynamic_ncols=True,
            colour="yellow",
        )

    processed_segments = 0
    tail_lines: collections.deque[str] = collections.deque(maxlen=15)
    succeeded = False
    try:
        assert process.stdout is not None
        for line in process.stdout:
            stripped = line.strip()
            if stripped:
                tail_lines.append(stripped)

            if cancel and cancel():
                raise DownloadCancelled()

            if "Opening" in line and "for reading" in line:
                processed_segments += 1
                if processed_segments <= total_segments:
                    if pbar:
                        pbar.update(1)
                    if progress:
                        progress(
                            "encode",
                            80 + int(15 * processed_segments / total_segments),
                            f"合成 {processed_segments}/{total_segments} 片段",
                        )

            if line.startswith("progress=end"):
                if processed_segments < total_segments:
                    if pbar:
                        pbar.update(total_segments - processed_segments)
                    if progress:
                        progress("encode", 95, "合成结束")

        process.wait()
        if process.returncode != 0:
            detail = " | ".join(list(tail_lines)[-3:])
            raise RuntimeError(f"ffmpeg 合成失败 (exit={process.returncode}): {detail}")

        if not os.path.isfile(tmp_dst) or os.path.getsize(tmp_dst) == 0:
            raise RuntimeError("ffmpeg 未生成有效的输出文件")

        os.replace(tmp_dst, dst)
        succeeded = True
    finally:
        if pbar:
            pbar.close()
        if process.poll() is None:
            try:
                process.kill()
                process.wait(timeout=5)
            except Exception:
                pass
        if not succeeded and os.path.exists(tmp_dst):
            try:
                os.remove(tmp_dst)
            except OSError:
                pass

    if os.path.exists(concat_list):
        try:
            os.remove(concat_list)
        except OSError:
            pass
