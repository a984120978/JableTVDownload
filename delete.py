import os


def deleteMp4(folderPath):
    """清理下载目录内的临时分片与清单，保留最终合并后的 <dirName>.mp4。"""
    norm_folder = os.path.normpath(folderPath)
    originFile = os.path.basename(norm_folder) + ".mp4"
    for file in os.listdir(norm_folder):
        if file == originFile:
            continue
        full_path = os.path.join(norm_folder, file)
        if not os.path.isfile(full_path):
            continue
        if (
            file.endswith((".ts", ".mp4", ".tmp"))
            or file == "concat_list.txt"
        ):
            try:
                os.remove(full_path)
            except OSError:
                pass


def deleteM3u8(folderPath):
    norm_folder = os.path.normpath(folderPath)
    for file in os.listdir(norm_folder):
        if file.endswith(".m3u8") or file.endswith(".m3u8.tmp"):
            full_path = os.path.join(norm_folder, file)
            if os.path.isfile(full_path):
                try:
                    os.remove(full_path)
                except OSError:
                    pass
