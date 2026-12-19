"""一次性工具：发起设备码授权 → 等待用户授权 → 落盘 token → 上传指定视频。

用法：venv/Scripts/python auth_and_upload.py [视频路径]
默认上传 downloads/pppe-459/pppe-459.mp4
"""

import os
import sys
import time

import baidu_netdisk as bn

VIDEO = sys.argv[1] if len(sys.argv) > 1 else os.path.join(
    "downloads", "pppe-459", "pppe-459.mp4"
)


def main():
    bn.reset_client()
    client = bn.get_client()
    if client.enabled:
        print("已有有效 token，跳过授权，直接上传", flush=True)
    else:
        try:
            info = client.start_device_auth()
        except bn.BaiduUploadError as e:
            print(f"发起授权失败: {e}", flush=True)
            sys.exit(1)

        print("=" * 50, flush=True)
        print("请在浏览器打开:", info["verification_url"], flush=True)
        print("输入用户码:", info["user_code"], flush=True)
        if info.get("qrcode_url"):
            print("或扫描二维码:", info["qrcode_url"], flush=True)
        print(f"有效期 {info['expires_in']} 秒，每 {info['interval']} 秒轮询一次", flush=True)
        print("=" * 50, flush=True)

        interval = max(5, int(info.get("interval", 5)))
        deadline = time.time() + int(info.get("expires_in", 300))
        while time.time() < deadline:
            time.sleep(interval)
            try:
                result = client.poll_device_auth()
            except bn.BaiduUploadError as e:
                print(f"授权轮询失败: {e}", flush=True)
                sys.exit(1)
            if result.get("status") == "ok":
                print("授权成功，token 已落盘", flush=True)
                break
            if result.get("status") == "pending":
                print("等待授权…", flush=True)
                continue
        else:
            print("授权码已过期，请重新运行本脚本", flush=True)
            sys.exit(1)

    if not os.path.isfile(VIDEO):
        print(f"视频不存在: {VIDEO}", flush=True)
        sys.exit(1)

    print(f"开始上传: {VIDEO} ({os.path.getsize(VIDEO) / 1024 / 1024:.1f} MB)", flush=True)
    last = -1

    def progress(pct, detail):
        nonlocal last
        if pct != last or pct in (0, 100):
            last = pct
            print(f"  {pct:3d}%  {detail}", flush=True)

    try:
        result = client.upload(VIDEO, progress=progress)
        print("上传完成:", result, flush=True)
    except Exception as e:
        print("上传失败:", bn.sanitize_error(f"{type(e).__name__}: {e}"), flush=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
