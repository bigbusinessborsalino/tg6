# Telegram Video Downloader Bot — Render Free Tier

Interactive Telegram bot that scrapes `freepornvideos.xxx`, lets users pick videos and qualities from inline keyboards, downloads the file (up to 2 GB), and uploads via Pyrogram.

## Files in this package

| File | Purpose |
|------|---------|
| `bot.py` | Main bot — listing, pagination, quality picker, auto-poll, downloads |
| `scraper.py` | HTML → direct video URL extractor (BS4, no APIs) |
| `Dockerfile` | Render build — installs Python deps + Chromium for CF bypass |
| `requirements.txt` | Pinned Python packages |
| `render.yaml` | Render Blueprint — service + env vars |
| `.env.example` | Copy to `.env` for local runs |
| `.gitignore` / `.dockerignore` | Standard ignores |

## Deploy to Render (free tier)

### Option A — One-click Blueprint
1. Push this whole folder to a new GitHub repo.
2. On Render → **New +** → **Blueprint** → connect the repo.
3. Render reads `render.yaml` and provisions the service.
4. Set the `sync: false` env vars in the dashboard:
   - `API_ID` — from https://my.telegram.org
   - `API_HASH` — same
   - `BOT_TOKEN` — from @BotFather
   - `DB_CHANNEL` — channel ID where files are cached
   - `MONGODB_URL` — MongoDB Atlas URI (optional, recommended)
   - `ADMIN_IDS` — your Telegram user ID for admin commands
5. Click **Deploy**.

### Option B — Manual Web Service
1. New + → Web Service → connect repo.
2. **Runtime**: Docker
3. **Plan**: Free
4. **Health check path**: `/health`
5. Add the env vars above, then **Create Web Service**.

## Local run

```bash
cp .env.example .env   # fill in values
pip install -r requirements.txt
python3 bot.py
```

## Free-tier gotchas

- **Spins down after 15 min idle** — for a 24/7 bot, ping `/health` every 10 min from an external cron (e.g. UptimeRobot) to keep it warm.
- **512 MB RAM, 0.1 CPU** — Chromium for CF bypass is heavy. If OOM, set `PLAYWRIGHT_CHROMIUM_EXECUTABLE` to the system chromium and add `--single-process` to launch args in `bot.py`.
- **No persistent disk** — every restart wipes `downloads/`. Use the **DB Channel** for file caching (recommended) and **MongoDB** for state.
- **Outbound IPs are shared/datacenter-class** — Cloudflare may block them. The bot auto-flips to Playwright (real browser) when `cloudscraper` gets a 403, so this is handled.

## Commands

- `/start` — interactive video browser
- `/help` — usage
- `/refresh` — clear cache
- Inline buttons — paginate, pick video, pick quality, download

## Health check

`GET /health` returns `200 OK` once the bot is alive. Used by Render's health check.
