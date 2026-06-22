# ─────────────────────────────────────────────────────────────────────────
#  Render free-tier Dockerfile
#  - python 3.11 slim base
#  - installs system deps for tgcrypto + Playwright Chromium
#  - drops Playwright's bundled chromium to save ~300MB (we use system one)
#  - HEALTHCHECK keeps Render from killing the container mid-boot
# ─────────────────────────────────────────────────────────────────────────

FROM python:3.11-slim

# System deps
RUN apt-get update && apt-get install -y --no-install-recommends \
        gcc \
        libssl3 \
        # Playwright / Chromium runtime deps
        chromium \
        fonts-liberation \
        fonts-noto-color-emoji \
        libnss3 \
        libatk1.0-0 \
        libatk-bridge2.0-0 \
        libcups2 \
        libdrm2 \
        libxkbcommon0 \
        libxcomposite1 \
        libxdamage1 \
        libxfixes3 \
        libxrandr2 \
        libgbm1 \
        libpango-1.0-0 \
        libcairo2 \
        libasound2 \
        libatspi2.0-0 \
        ca-certificates \
        curl \
    && rm -rf /var/lib/apt/lists/*

ENV PLAYWRIGHT_SKIP_BROWSER_DOWNLOAD=1 \
    PLAYWRIGHT_CHROMIUM_EXECUTABLE=/usr/bin/chromium \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# Layer-cache friendly: install deps first
COPY requirements.txt .
RUN pip install --upgrade pip && \
    pip install -r requirements.txt

# App code
COPY bot.py scraper.py ./

# Render free tier wants port 10000 for healthchecks
ENV PORT=10000
EXPOSE 10000

# Tell Docker (and Render's healthcheck) the container is live when /health returns 200
HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
    CMD curl -fsS http://127.0.0.1:10000/health || exit 1

CMD ["python3", "-u", "bot.py"]
