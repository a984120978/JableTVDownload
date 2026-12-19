# ---- Base Image ----
# Debian 13 (trixie) + Python 3.13，与目标部署系统一致
FROM python:3.13-slim-trixie

# ---- 系統套件安裝 ----
# Chromium (headless browser) + ChromeDriver + FFmpeg
RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg \
    chromium \
    chromium-driver \
    && rm -rf /var/lib/apt/lists/*

# ---- 環境變數 ----
ENV CHROME_BIN=/usr/bin/chromium \
    CHROMEDRIVER_PATH=/usr/bin/chromedriver \
    DOWNLOAD_DIR=/downloads \
    TASK_DB=/app/data/tasks.db \
    JABLE_CONFIG_DIR=/config \
    PYTHONUNBUFFERED=1

WORKDIR /app

# ---- Python 依賴 ----
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# ---- 程式碼與非 root 用戶 ----
RUN useradd --create-home --shell /usr/sbin/nologin appuser
COPY . .
RUN mkdir -p /downloads /app/data /config \
    && chown -R appuser:appuser /app /downloads /config

USER appuser

VOLUME ["/downloads", "/app/data", "/config"]
EXPOSE 8000

# Web 管理界面 + API（单进程；跨主机部署请务必设置 API_KEY）
CMD ["uvicorn", "api:app", "--host", "0.0.0.0", "--port", "8000"]
