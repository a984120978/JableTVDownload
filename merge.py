import os
import time

from crawler import segment_filename


def mergeMp4(folderPath, tsList):
    """产生 FFmpeg concat 用的清单档案，使用安全顺序文件名避免注入与路径问题。"""
    start_time = time.time()
    concat_list_path = os.path.join(folderPath, "concat_list.txt")

    print("正在准备合成清单..")
    total = len(tsList)
    written = 0
    missing = 0
    with open(concat_list_path, "w", encoding="utf-8") as f:
        for i in range(total):
            file = segment_filename(i)
            full_path = os.path.join(folderPath, file)
            if os.path.isfile(full_path) and os.path.getsize(full_path) > 0:
                f.write(f"file '{file}'\n")
                written += 1
            else:
                missing += 1
                print(f"警告: 缺少片段 {file}")

    if written == 0:
        raise RuntimeError("没有可用的视频片段可供合成")

    elapsed = time.time() - start_time
    print(f"花费 {elapsed:.2f} 秒 准备合成清单（有效 {written}/{total}，缺失 {missing}）")
