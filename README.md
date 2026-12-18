# JableTVDownload

## 下載JableTV好幫手

每次看正要爽的時候就給我卡住轉圈圈  

直接下載到電腦看沒煩惱

---

## 🌐 Web 管理服務（推薦）

FastAPI + Vue 3 管理界面：多任務並行下載、即時進度、完成/失敗/待開始/取消記錄。

```bash
pip install -r requirements.txt
uvicorn api:app --host 0.0.0.0 --port 8000
# 瀏覽器打開 http://localhost:8000
```

本地 CLI 模式仍然可用：`python main.py --url <網址>`。

**API：**
```
POST /api/tasks          {"url": "https://jable.tv/videos/xxxx/"}
POST /api/tasks/batch    {"urls": ["https://...", "https://..."]}
GET  /api/tasks?status=running
GET  /api/tasks/{id}
POST /api/tasks/{id}/cancel
DELETE /api/tasks/{id}
GET  /api/events         # SSE 即時事件流
GET  /api/docs           # Swagger
```

**設定（環境變數）：**
| 變數 | 預設 | 說明 |
|:--|:--|:--|
| `DOWNLOAD_DIR` | `./downloads` | 影片存放目錄 |
| `TASK_DB` | `./data/tasks.db` | SQLite 任務 database |
| `MAX_WORKERS` | `2` | 並行下載任務數 |
| `API_KEY` | 空 | 設定後 `/api/*` 需帶 `X-API-Key` / Bearer / `?api_key=`；管理界面右上角輸入。留空僅限本機 |
| `UPLOAD_RETRY_MAX` | `3` | 上傳失敗自動重試次數 |
| `TASK_RETENTION_DAYS` | `30` | 任務與日誌保留天數（0=不清理） |
| `NETDISK_VERIFY_INTERVAL` | `3600` | 網盤副本複核間隔（秒，0=關閉） |
| `MIN_FREE_DISK_MB` | `2048` | 磁碟剩餘低於此值拒絕下載 |

### 百度網盤自動上傳（可選）

下載完成後自動上傳至網盤。使用官方開放平台 REST API（無需第三方 SDK）。
未設定 `BAIDU_ACCESS_TOKEN` 時自动跳過，不影響下載。

**憑證不進代碼目錄：** 所有 token / 密鑰放在**外部配置目錄**，代碼倉庫裡不存任何憑據文件。
- 預設位置：Linux `~/.config/jable-downloader/`，Windows `%APPDATA%\jable-downloader/`；可用 `JABLE_CONFIG_DIR` 覆蓋。
- 應用憑證（`BAIDU_APP_ID` / `BAIDU_APP_KEY` / `BAIDU_SECRET_KEY`）寫在該目錄的 `.env` 裡（或用 `JABLE_ENV_FILE` 指向外部 env 文件，或直接進程環境變量）。
- 授權得到的 `baidu_token.json`（access/refresh token）和斷點續傳的 `uploadid_*.json` 也在該目錄，權限 600。
- Docker 部署：`JABLE_CONFIG_DIR=/config` 掛載命名卷 `jable_config`，憑證用 `env_file`（預設 `/etc/jable-downloader/jable.env`，可用 `JABLE_ENV_FILE` 指定）注入，**不寫進 compose 也不打進鏡像**。

| 變數 | 說明 |
|:--|:--|
| `BAIDU_APP_ID` / `BAIDU_APP_KEY` / `BAIDU_SECRET_KEY` | 應用憑證（外部配置目錄 `.env` 或環境變量） |
| `BAIDU_REMOTE_DIR` | 可選，預設 `/apps/jable-downloader`（2026-06-03 後新建應用僅能存於 `/apps/{appname}` 下） |
| `BAIDU_UPLOAD_ENABLED` | 可選，設 `0` 可明確關閉 |
| `BAIDU_UPLOAD_WORKERS` | 可選，並行上傳分片數，預設 `4`（上限 8） |
| `JABLE_CONFIG_DIR` | 可選，外部配置目錄（存 `.env` / `baidu_token.json` / `uploadid_*.json`） |

上傳支援**斷點續傳**（uploadid 保存在外部配置目錄，中斷後只傳缺少的分片）、**分片並行上傳**、**單片失敗自動重試**。

> 部署目標 Debian 13：Docker 鏡像已改為 `python:3.13-slim-trixie`（Debian 13 + Python 3.13），`chromium`/`chromium-driver`/`ffmpeg` 由 apt 安裝。裸機部署需 `apt install ffmpeg chromium chromium-driver`。

**一次性授權（設備碼模式）：** 啟動服務後，管理界面點「授權網盤」→ 開啟 `https://openapi.baidu.com/device` 輸入顯示的用戶碼 → 前端每 5 秒自動輪詢，授權成功後 token 存入外部配置目錄的 `baidu_token.json`（自動刷新、單次 refresh_token 自動換新）。無需手動填寫 access_token。

**去重（Added 過的內容不重複下載）：** 以番号比對（忽略網址大小寫、query、尾斜線、`www`/http/https 差異）。佇列中或已完成且仍有副本（本機 mp4 或網盤）→ 直接回傳原任務、不重新下載；已完成但兩個副本都沒了、或失敗/取消的任務 → 允許重新下載/重試。重複提交回傳 HTTP 200 + `skipped:true` + 原因。

**自動化流程（下載 → 上傳 → 清理本機）：** 下載完成後自動上傳；上傳後呼叫百度 API 複核檔案存在且大小一致，**複核通過才刪除本機 mp4**。任何一步失敗都保留本機檔案。全程記錄：任務列顯示上傳狀態/進度/分片數/耗時/複核結果/本機清理狀態，管理界面點「上傳日誌」可看逐步記錄（start → progress → uploaded → verified → local_deleted）。

API：
```
POST /api/netdisk/auth/start    發起設備碼授權，回傳 user_code / verification_url / qrcode_url
POST /api/netdisk/auth/poll     輪詢授權結果，status=pending / ok
POST /api/tasks/{id}/retry-upload  手動重試上傳
GET  /api/tasks/{id}/upload-logs  上傳過程日誌
GET  /api/config                查看上傳配置狀態（不含密鑰明文）
```

> 先到 [百度網盤開放平台](https://pan.baidu.com/union/) 實名認證 → 建立應用 → OAuth 授權取得 token。
> 上傳為 4MB 分片三步式（precreate → superfile2 → create），支援秒傳。單檔上限：普通用戶 4GB / 會員 10GB / 超會 20GB。

---

## 🐳 Docker 部署

不需要手動安裝 ChromeDriver、FFmpeg、Python 環境，全部封裝在容器內。

```bash
# docker compose（推薦）：web 服務在 http://localhost:8000
docker compose up -d --build

# 或純 docker
docker build -t jable-downloader .
docker run -d -p 8000:8000 \
  -v D:\downloads:/downloads -v D:\jable-data:/app/data \
  -e MAX_WORKERS=2 jable-downloader
```

---

## 💻 傳統安裝（Windows）

1. 安裝 ffmpeg（推薦 `winget install Gyan.FFmpeg`）。**不需加入 PATH**，程式會自動搜尋 winget/常見安裝目錄。
2. 執行 INIT.bat 建置環境，完成後執行 RUN.bat。

### 1. 搭建並啟用虛擬環境

```
python -m venv jable
jable/Scripts/activate
```
![image](https://github.com/hcjohn463/JableDownload/blob/main/img/createVenv.PNG)

### 2. 下載所需套件

```
pip install -r requirements.txt
```

安裝 [FFmpeg] 用於轉檔

### 3. 執行程式

```
python main.py
```

### 4. 輸入影片網址
`https://jable.tv/videos/ipx-486/`  
![image](https://github.com/hcjohn463/JableDownload/blob/main/img/download2.PNG)

### 5. 等待下載與合成

下載和合成影片皆有即時進度條顯示：

```
⬇ 下載進度:  73%|██████████████░░░░░  | 1334/1827 [01:12<00:27, 18.2片段/s]
🎬 合成影片:  45%|█████████░░░░░░░░░░░ |  821/1827 [01:23<01:40]
```

### 6. 完成

![image](https://github.com/hcjohn463/JableDownload/blob/main/img/demo2.png)

### 如果覺得好用 再麻煩給個星星好評 謝謝!!

---

[FFmpeg]:<https://www.ffmpeg.org/>

---

## Argument Parser

```bash
python main.py -h
python main.py --random True       # 下載隨機熱門影片
python main.py --url <網址>         # 直接指定 URL
python main.py --all_urls <演員頁>  # 下載演員所有影片
```

---

## ☸️ Kubernetes 支援

`k8s/` 資料夾內含完整 Kubernetes 配置，可將下載任務部署為 K8s Job：

```bash
kubectl apply -f k8s/pvc.yaml        # 建立持久化儲存
kubectl apply -f k8s/configmap.yaml  # 套用設定
kubectl apply -f k8s/job.yaml        # 執行下載任務
kubectl get jobs                      # 查看任務狀態
```

---

## 📜 更新日誌 (Update Log)

| 版本 | 日期 | 內容 |
| :--- | :--- | :--- |
| **v2.0** | 2026/03/15 | 🐳 支援 Docker 容器化部署、☸️ K8s (Job/PVC/ConfigMap) 支援 |
| | | 📊 下載與合成加入 `tqdm` 即時進度條、🚀 優化合成與轉檔速度 |
| **v1.11**| 2023/04/19 | 🦕 新增 ffmpeg 自動轉檔 |
| **v1.10**| 2023/04/19 | 🏹 兼容 Ubuntu Server |
| **v1.9** | 2023/04/15 | 🦅 下載演員所有相關影片 |
| **v1.8** | 2022/01/25 | 🚗 下載結束後自動抓取封面 |
| **v1.7** | 2021/06/04 | 🐶 更改 m3u8 獲取方法 (正則表達式) |
| **v1.6** | 2021/05/28 | 🌏 支援 Unix 系統 (Mac, Linux 等) |
| **v1.5** | 2021/05/27 | 🍎 更新爬蟲網頁方法 |
| **v1.4** | 2021/05/20 | 🌳 修改編碼問題 |
| **v1.3** | 2021/05/06 | 🌈 增加下載進度提示、修改 Crypto 問題 |
| **v1.2** | 2021/05/05 | ⭐ 更新穩定版本 |
