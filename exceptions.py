class DownloadCancelled(Exception):
    """任务被用户取消时抛出，用于中断下载流水线。"""
    pass
