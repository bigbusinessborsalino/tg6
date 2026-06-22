"""
bot.py
======
Unified Telegram video downloader bot.

Interactive mode:
  /start  -> listing page of videos (inline grid)
  Pick a video -> choose quality -> download + upload (up to 2 GB)

Auto-broadcast mode (w8-style workflow):
  • Polls freepornvideos.xxx/latest-updates/ every POLL_INTERVAL minutes
  • Detects new videos, downloads best 1080p mp4 via aiohttp chunked downloader
  • Stores file in DB_CHANNEL for caching
  • Sends subscribers a notification: thumbnail (spoiler) + "📥 Download" button
  • MongoDB keeps subs + seen-video list alive across restarts

Required env vars:
  API_ID, API_HASH, BOT_TOKEN

Optional:
  DB_CHANNEL     — private channel ID where files are cached
  MONGODB_URL    — MongoDB Atlas URI for persistence
  POLL_INTERVAL  — minutes between polls (default 30)
  ADMIN_IDS      — comma-separated user IDs for /broadcast, /users
  SPLIT_SIZE     — max file size in MB before splitting (default 2000)
  AD_TEXT / AD_BUTTON_TEXT / AD_BUTTON_URL — optional ad after delivery
  PORT           — health-check HTTP port (default 8000)
"""

from __future__ import annotations

import asyncio
import json
import logging
import mimetypes
import os
import re
import tempfile
import time
from dataclasses import dataclass, field, asdict
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple
from urllib.parse import urljoin, urlparse

import aiohttp
from aiohttp import web
from bs4 import BeautifulSoup
from pyrogram import Client, filters, idle
from pyrogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
)

import cloudscraper

try:
    from playwright.async_api import async_playwright, BrowserContext, Page
    HAS_PLAYWRIGHT = True
except Exception:
    HAS_PLAYWRIGHT = False


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

API_ID    = int(os.environ.get("API_ID", "0") or "0")
API_HASH  = os.environ.get("API_HASH", "").strip()
BOT_TOKEN = (os.environ.get("BOT_TOKEN") or os.environ.get("TELEGRAM_BOT_TOKEN", "")).strip()

DOWNLOAD_DIR = Path(
    os.environ.get("DOWNLOAD_DIR", str(Path(tempfile.gettempdir()) / "tg_dl"))
)
DOWNLOAD_DIR.mkdir(parents=True, exist_ok=True)

VIDEOS_PER_PAGE     = 8
MAX_PARALLEL        = int(os.environ.get("MAX_PARALLEL", "2"))
DL_WORKERS          = 8
CHUNK_SIZE          = 256 * 1024
PROGRESS_UPDATE_SEC = 2.0
SITE_BASE           = "https://www.freepornvideos.xxx"

# w8-style config
PORT          = int(os.environ.get("PORT", "10000"))
ADMIN_IDS     = [int(x) for x in os.environ.get("ADMIN_IDS", "").split(",") if x.strip().lstrip("-").isdigit()]
DB_CHANNEL    = int(os.environ.get("DB_CHANNEL", "0") or "0")
MONGODB_URL   = os.environ.get("MONGODB_URL", "")
POLL_INTERVAL = int(os.environ.get("POLL_INTERVAL", "30"))
_sm = os.environ.get("SPLIT_SIZE", "2000")
SPLIT_SIZE    = int(_sm) * 1024 * 1024 if _sm.isdigit() else 2000 * 1024 * 1024
AD_TEXT        = os.environ.get("AD_TEXT", "")
AD_BUTTON_TEXT = os.environ.get("AD_BUTTON_TEXT", "")
AD_BUTTON_URL  = os.environ.get("AD_BUTTON_URL", "")

logging.basicConfig(
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    level=logging.INFO,
)
log = logging.getLogger("tgbot")
logging.getLogger("pyrogram").setLevel(logging.WARNING)
logging.getLogger("aiohttp").setLevel(logging.WARNING)


# ---------------------------------------------------------------------------
# Scraper primitives
# ---------------------------------------------------------------------------

USER_AGENTS: List[str] = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:125.0) Gecko/20100101 Firefox/125.0",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_4 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Mobile/15E148 Safari/604.1",
    "Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Mobile Safari/537.36",
]

QUALITY_RE   = re.compile(r"(\d{3,4}p|2160p|1440p|1080p|720p|480p|360p|240p|4k|2k|hd|sd)", re.I)
VIDEO_EXT_RE = re.compile(r"\.(?:mp4|m3u8|m3u|m4v|webm|mov|mpd)(?:\?|$)", re.I)
VIDEO_URL_RE = re.compile(
    r"""(?P<url>(?:https?:)?//[^\s'"]+?\.(?:mp4|m3u8|m3u|m4v|webm|mov|mpd)(?:\?[^\s'"]*)?)""",
    re.I,
)

QUALITY_RANK = {
    "4k": 2160, "2160p": 2160,
    "2k": 1440, "1440p": 1440,
    "1080p": 1080, "hd": 1080,
    "720p": 720,
    "480p": 480, "sd": 480,
    "360p": 360,
    "240p": 240,
}


@dataclass
class VideoEntry:
    title: str
    url: str
    quality: Optional[str] = None
    source: str = ""
    extra: dict = field(default_factory=dict)

    def to_dict(self) -> dict:
        return asdict(self)


def _abs(base: str, maybe: Optional[str]) -> Optional[str]:
    if not maybe:
        return None
    maybe = maybe.strip()
    if not maybe:
        return None
    return urljoin(base, maybe)


def _detect_quality(text: str) -> Optional[str]:
    if not text:
        return None
    m = QUALITY_RE.search(text)
    return m.group(1).lower() if m else None


def _clean_title(raw: Optional[str]) -> str:
    if not raw:
        return ""
    return re.sub(r"\s+", " ", raw).strip()


class VideoExtractor:
    def __init__(self, base_url: str) -> None:
        self.base_url = base_url

    def _extract_title(self, soup: BeautifulSoup) -> str:
        for getter in (
            lambda: soup.find("meta", property="og:title"),
            lambda: soup.find("meta", attrs={"name": "twitter:title"}),
            lambda: soup.find("title"),
            lambda: soup.find("h1"),
        ):
            try:
                el = getter()
                if not el:
                    continue
                if el.name == "meta":
                    v = el.get("content")
                    if v:
                        return _clean_title(v)
                else:
                    txt = el.get_text(" ", strip=True)
                    if txt:
                        return _clean_title(txt)
            except Exception:
                continue
        return ""

    def _from_og_video(self, soup: BeautifulSoup) -> List[VideoEntry]:
        out: List[VideoEntry] = []
        try:
            for meta in soup.find_all("meta"):
                prop = (meta.get("property") or "").lower()
                if prop in ("og:video", "og:video:url", "og:video:secure_url"):
                    url = _abs(self.base_url, meta.get("content"))
                    if not url:
                        continue
                    out.append(VideoEntry(title="", url=url,
                                         quality=_detect_quality(url) or "sd",
                                         source="og:video"))
        except Exception as e:
            log.warning("og:video extractor: %s", e)
        return out

    def _from_twitter_player(self, soup: BeautifulSoup) -> List[VideoEntry]:
        out: List[VideoEntry] = []
        try:
            for meta in soup.find_all("meta"):
                name = (meta.get("name") or "").lower()
                if name in ("twitter:player:stream", "twitter:player", "twitter:player:url"):
                    url = _abs(self.base_url, meta.get("content"))
                    if not url:
                        continue
                    out.append(VideoEntry(title="", url=url,
                                         quality=_detect_quality(url), source=name))
        except Exception as e:
            log.warning("twitter extractor: %s", e)
        return out

    def _from_video_src(self, soup: BeautifulSoup) -> List[VideoEntry]:
        out: List[VideoEntry] = []
        try:
            for tag in soup.find_all(["video", "source", "iframe", "embed"]):
                try:
                    src = tag.get("src") or tag.get("data-src") or tag.get("data-video-src")
                    if not src:
                        continue
                    url = _abs(self.base_url, src)
                    if not url:
                        continue
                    quality = (
                        _detect_quality(tag.get("title", ""))
                        or _detect_quality(tag.get("label", ""))
                        or _detect_quality(tag.get("res", ""))
                        or _detect_quality(url)
                    )
                    out.append(VideoEntry(title="", url=url, quality=quality, source=tag.name,
                                          extra={"type": tag.get("type"),
                                                 "label": tag.get("label"),
                                                 "res": tag.get("res")}))
                except Exception as inner:
                    log.warning("  video src skip: %s", inner)
        except Exception as e:
            log.warning("video src extractor: %s", e)
        return out

    def _from_inline_json(self, soup: BeautifulSoup) -> List[VideoEntry]:
        out: List[VideoEntry] = []
        try:
            for script in soup.find_all("script"):
                try:
                    text = script.get_text() or ""
                    if not text:
                        continue
                    for m in VIDEO_URL_RE.finditer(text):
                        url = m.group("url")
                        if url.startswith("//"):
                            url = "https:" + url
                        url = _abs(self.base_url, url)
                        if not url:
                            continue
                        out.append(VideoEntry(title="", url=url,
                                              quality=_detect_quality(url),
                                              source="inline-script"))
                except Exception as inner:
                    log.warning("  script scan skip: %s", inner)
        except Exception as e:
            log.warning("inline JSON extractor: %s", e)
        return out

    def _from_link_rel(self, soup: BeautifulSoup) -> List[VideoEntry]:
        out: List[VideoEntry] = []
        try:
            for link in soup.find_all("link", rel=True):
                rel = " ".join(link.get("rel") or []).lower()
                if "video" in rel or "player" in rel or "enclosure" in rel:
                    url = _abs(self.base_url, link.get("href"))
                    if url and VIDEO_EXT_RE.search(url):
                        out.append(VideoEntry(title="", url=url,
                                              quality=_detect_quality(url),
                                              source=f"link[{rel}]"))
        except Exception as e:
            log.warning("link extractor: %s", e)
        return out

    def extract(self, html: str) -> List[VideoEntry]:
        try:
            soup = BeautifulSoup(html, "html.parser")
        except Exception as e:
            log.error("parser fatal: %s", e)
            return []
        title = self._extract_title(soup)
        extracted: List[VideoEntry] = []
        extracted.extend(self._from_og_video(soup))
        extracted.extend(self._from_twitter_player(soup))
        extracted.extend(self._from_video_src(soup))
        extracted.extend(self._from_inline_json(soup))
        extracted.extend(self._from_link_rel(soup))
        seen = set()
        unique: List[VideoEntry] = []
        for entry in extracted:
            key = entry.url.split("?")[0].lower()
            if key in seen:
                continue
            seen.add(key)
            if not entry.title:
                entry.title = title
            unique.append(entry)
        return unique


# ---------------------------------------------------------------------------
# Pick / ranking
# ---------------------------------------------------------------------------

def _ext_from_url(u: str) -> str:
    p = urlparse(u).path.lower()
    if ".m3u8" in p:
        return "m3u8"
    if ".mpd" in p:
        return "mpd"
    if ".webm" in p:
        return "webm"
    if ".mp4" in p or ".m4v" in p or ".mov" in p:
        return "mp4"
    return "other"


@dataclass
class Pick:
    url: str
    quality: str
    score: int
    ext: str


def _score_url(url: str, quality: Optional[str], source: str) -> int:
    ext = _ext_from_url(url)
    q   = (quality or "").lower()
    s   = QUALITY_RANK.get(q, 0)
    if ext == "mp4":
        s += 100_000
    elif ext == "webm":
        s += 90_000
    elif ext in ("m3u8", "mpd"):
        s += 10_000
    if source in ("iframe", "embed"):
        s = -1
    u = url.lower()
    if "preview" in u or "screenshot" in u or "thumb" in u or "/previews/" in u:
        s -= 200_000
    if "library" in u and "bkcdn" in u:
        s += 50_000
    return s


def pick_best(entries: List[VideoEntry]) -> Optional[Pick]:
    if not entries:
        return None
    best: Optional[Pick] = None
    for e in entries:
        s = _score_url(e.url, e.quality, e.source)
        if best is None or s > best.score:
            best = Pick(url=e.url, quality=(e.quality or "unknown").lower(),
                        score=s, ext=_ext_from_url(e.url))
    return best if (best and best.score >= 0) else None


def rank_qualities(entries: List[VideoEntry]) -> List[VideoEntry]:
    return sorted(entries, key=lambda e: _score_url(e.url, e.quality, e.source), reverse=True)


# ---------------------------------------------------------------------------
# Downloader (aiohttp chunked — same as original tgbot)
# ---------------------------------------------------------------------------

class ProgressTracker:
    def __init__(self, message: Message, label: str = "Downloading") -> None:
        self.message  = message
        self.label    = label
        self.last_edit = 0.0
        self.start    = time.time()

    async def update(self, downloaded: int, total: Optional[int]) -> None:
        now = time.time()
        if now - self.last_edit < PROGRESS_UPDATE_SEC:
            return
        self.last_edit = now
        elapsed = max(now - self.start, 0.001)
        speed   = downloaded / elapsed
        if total and total > 0:
            pct  = downloaded / total * 100
            bar  = _bar(pct)
            text = (f"⏬ {self.label}\n{bar} {pct:.1f}%\n"
                    f"{_fmt(downloaded)} / {_fmt(total)}\nSpeed: {_fmt(speed)}/s")
        else:
            text = (f"⏬ {self.label}\n{_fmt(downloaded)} downloaded\nSpeed: {_fmt(speed)}/s")
        try:
            await self.message.edit_text(text)
        except Exception:
            pass


def _bar(pct: float, width: int = 20) -> str:
    fill = int(pct / 100 * width)
    return "█" * fill + "░" * (width - fill)


def _fmt(n: float) -> str:
    units = ["B", "KB", "MB", "GB", "TB"]
    i = 0
    while n >= 1024 and i < len(units) - 1:
        n /= 1024
        i += 1
    return f"{n:.1f} {units[i]}"


_DL_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Accept": "*/*",
    "Accept-Language": "en-US,en;q=0.9",
    "Origin": SITE_BASE,
    "Referer": SITE_BASE + "/",
    "Sec-Fetch-Dest": "video",
    "Sec-Fetch-Mode": "cors",
    "Sec-Fetch-Site": "cross-site",
}
_DL_TIMEOUT = aiohttp.ClientTimeout(total=None, sock_connect=30, sock_read=600)


async def _probe(session: aiohttp.ClientSession, url: str) -> Tuple[Optional[int], bool]:
    try:
        async with session.head(url, headers=_DL_HEADERS, timeout=_DL_TIMEOUT, allow_redirects=True) as r:
            cl     = r.headers.get("Content-Length")
            total  = int(cl) if cl and cl.isdigit() else None
            ranges = r.headers.get("Accept-Ranges", "").lower() == "bytes"
            return total, ranges
    except Exception:
        return None, False


async def _download_chunk(
    session: aiohttp.ClientSession,
    url: str,
    dest: Path,
    offset: int,
    length: int,
    counter: "list[int]",
) -> None:
    end  = offset + length - 1
    hdrs = {**_DL_HEADERS, "Range": f"bytes={offset}-{end}"}
    async with session.get(url, headers=hdrs, timeout=_DL_TIMEOUT, allow_redirects=True) as r:
        r.raise_for_status()
        with dest.open("r+b") as f:
            f.seek(offset)
            async for chunk in r.content.iter_chunked(CHUNK_SIZE):
                if chunk:
                    f.write(chunk)
                    counter[0] += len(chunk)


async def download_to_file(
    session: aiohttp.ClientSession,
    url: str,
    dest: Path,
    progress: Optional[ProgressTracker] = None,
) -> int:
    total, accepts_ranges = await _probe(session, url)

    if accepts_ranges and total and total > 2 * 1024 * 1024:
        workers  = min(DL_WORKERS, max(1, total // (2 * 1024 * 1024)))
        chunk_sz = total // workers
        with dest.open("wb") as f:
            f.seek(total - 1)
            f.write(b"\x00")

        counter: list[int] = [0]

        async def _tick() -> None:
            while True:
                await asyncio.sleep(PROGRESS_UPDATE_SEC)
                if progress:
                    await progress.update(counter[0], total)

        ticker = asyncio.create_task(_tick())
        try:
            tasks = []
            for i in range(workers):
                off = i * chunk_sz
                ln  = chunk_sz if i < workers - 1 else total - off
                tasks.append(_download_chunk(session, url, dest, off, ln, counter))
            await asyncio.gather(*tasks)
        finally:
            ticker.cancel()
        if progress:
            await progress.update(total, total)
        return total

    async with session.get(url, headers=_DL_HEADERS, timeout=_DL_TIMEOUT, allow_redirects=True) as r:
        r.raise_for_status()
        total_hdr  = r.headers.get("Content-Length")
        total      = int(total_hdr) if total_hdr and total_hdr.isdigit() else None
        downloaded = 0
        with dest.open("wb") as f:
            async for chunk in r.content.iter_chunked(CHUNK_SIZE):
                if not chunk:
                    continue
                f.write(chunk)
                downloaded += len(chunk)
                if progress:
                    await progress.update(downloaded, total)
        return downloaded


# ---------------------------------------------------------------------------
# Site catalog
# ---------------------------------------------------------------------------

VIDEO_PAGE_RE = re.compile(
    r"^https?://(?:www\.)?freepornvideos\.xxx/(?:[a-z]{2}/)?videos/(\d+)/([a-z0-9\-_]+)/?$",
    re.I,
)


def is_video_page_url(url: str) -> bool:
    return bool(VIDEO_PAGE_RE.match(url))


def video_id_from_url(url: str) -> Optional[str]:
    m = VIDEO_PAGE_RE.match(url)
    return m.group(1) if m else None


@dataclass
class VideoRecord:
    video_id: str
    title: str
    page_url: str
    thumbnail: Optional[str] = None
    duration: Optional[str] = None
    best_url: Optional[str] = None
    best_quality: Optional[str] = None
    direct_urls: List[dict] = field(default_factory=list)

    def to_dict(self) -> dict:
        return asdict(self)


class Catalog:
    def __init__(self, max_pages: int = 50, max_videos_total: int = 1500) -> None:
        self.max_pages       = max_pages
        self.max_videos_total = max_videos_total
        self.pages: Dict[int, List[VideoRecord]] = {}
        self.total_pages: int = 0
        self._lock = asyncio.Lock()

    async def get_page(self, n: int) -> Optional[List[VideoRecord]]:
        async with self._lock:
            return self.pages.get(n)

    async def store_page(self, n: int, recs: List[VideoRecord], is_last: bool) -> None:
        async with self._lock:
            self.pages[n] = recs
            if is_last or n > self.total_pages:
                self.total_pages = max(self.total_pages, n)


# ---------------------------------------------------------------------------
# cloudscraper fetcher (Cloudflare bypass — primary)
# ---------------------------------------------------------------------------

_scraper_lock = asyncio.Lock()
_scraper: Optional[cloudscraper.CloudScraper] = None
_use_browser_fallback = False  # flips to True after first 403


def _get_scraper() -> cloudscraper.CloudScraper:
    global _scraper
    if _scraper is None:
        _scraper = cloudscraper.create_scraper(
            browser={"browser": "chrome", "platform": "windows", "mobile": False}
        )
    return _scraper


def _fetch_html(url: str) -> str:
    """Sync cloudscraper fetch with realistic browser headers. Raises on 4xx/5xx."""
    global _use_browser_fallback
    if _use_browser_fallback:
        raise RuntimeError("cloudscraper disabled — using Playwright fallback")
    scraper = _get_scraper()
    scraper.headers.update({
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
        "Accept-Encoding": "gzip, deflate, br",
        "Sec-Fetch-Dest": "document",
        "Sec-Fetch-Mode": "navigate",
        "Sec-Fetch-Site": "none",
        "Sec-Fetch-User": "?1",
        "Upgrade-Insecure-Requests": "1",
        "Cache-Control": "max-age=0",
    })
    resp = scraper.get(url, timeout=30)
    if resp.status_code == 403:
        log.warning("cloudscraper got 403 on %s — flipping to Playwright fallback", url)
        _use_browser_fallback = True
        resp.raise_for_status()
    resp.raise_for_status()
    return resp.text


# ---------------------------------------------------------------------------
# Playwright fallback (when CF blocks cloudscraper from datacenter IPs)
# ---------------------------------------------------------------------------

_pw_lock = asyncio.Lock()
_pw = None
_pw_browser = None
_pw_context: Optional[BrowserContext] = None
_pw_page: Optional[Page] = None
_pw_warmed = False


async def _pw_ensure() -> Page:
    global _pw, _pw_browser, _pw_context, _pw_page
    if not HAS_PLAYWRIGHT:
        raise RuntimeError("playwright not installed")
    async with _pw_lock:
        if _pw_page and not _pw_page.is_closed():
            return _pw_page
        _pw = await async_playwright().start()
        # Prefer system chromium (set by Dockerfile), fall back to playwright's bundled one
        import os as _os
        exe = _os.environ.get("PLAYWRIGHT_CHROMIUM_EXECUTABLE", "/usr/bin/chromium")
        launch_kwargs = {
            "headless": True,
            "args": [
                "--no-sandbox", "--disable-dev-shm-usage", "--disable-blink-features=AutomationControlled",
            ],
        }
        if Path(exe).exists():
            launch_kwargs["executable_path"] = exe
        _pw_browser = await _pw.chromium.launch(**launch_kwargs)
        _pw_context = await _pw_browser.new_context(
            viewport={"width": 1366, "height": 900},
            user_agent=(
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/124.0.0.0 Safari/537.36"
            ),
            locale="en-US",
        )
        await _pw_context.add_init_script(
            "Object.defineProperty(navigator, 'webdriver', {get: () => undefined});"
        )
        _pw_page = await _pw_context.new_page()
        return _pw_page


async def _pw_warm(page: Page) -> None:
    global _pw_warmed
    if _pw_warmed:
        return
    log.info("Warming Playwright against Cloudflare…")
    for attempt in range(3):
        try:
            await page.goto(SITE_BASE + "/", wait_until="domcontentloaded", timeout=60_000)
        except Exception:
            pass
        for _ in range(30):
            try:
                title = (await page.title()) or ""
            except Exception:
                title = ""
            if "just a moment" not in title.lower() and title:
                _pw_warmed = True
                log.info("Playwright Cloudflare warm done (title=%r)", title)
                return
            try:
                blen = await page.evaluate(
                    "() => document.body && document.body.innerText ? document.body.innerText.length : 0"
                )
            except Exception:
                blen = 0
            if blen and blen > 500:
                _pw_warmed = True
                log.info("Playwright Cloudflare warm done (body=%d)", blen)
                return
            await page.wait_for_timeout(1500)
        try:
            await page.reload(wait_until="domcontentloaded", timeout=60_000)
        except Exception:
            pass
    _pw_warmed = True
    log.warning("Playwright warm may not have cleared CF — continuing")


async def _pw_fetch_html(url: str) -> str:
    page = await _pw_ensure()
    await _pw_warm(page)
    # Navigate, retry on CF challenge
    for cf_attempt in range(3):
        try:
            await page.goto(url, wait_until="domcontentloaded", timeout=60_000)
        except Exception:
            pass
        # Wait for CF to clear
        for _ in range(60):
            try:
                title = (await page.title()) or ""
                body_len = await page.evaluate(
                    "() => document.body ? document.body.innerText.length : 0"
                )
            except Exception:
                title, body_len = "", 0
            if "just a moment" not in title.lower() and body_len > 500:
                break
            await page.wait_for_timeout(1500)
        # Verify we didn't land on a CF challenge page
        try:
            final_title = (await page.title()) or ""
        except Exception:
            final_title = ""
        if "just a moment" in final_title.lower():
            log.warning("CF still up for %s (attempt %d), retrying…", url, cf_attempt + 1)
            await page.reload(wait_until="domcontentloaded", timeout=60_000)
            continue
        # Page is loaded — give JS time to inject video URLs into DOM
        # Sites like this use dynamic scripts; wait for body to settle
        for _ in range(10):
            try:
                body_len = await page.evaluate(
                    "() => document.body ? document.body.innerText.length : 0"
                )
            except Exception:
                body_len = 0
            if body_len > 2000:  # body has real content, not just the CF spinner
                break
            await page.wait_for_timeout(2000)
        try:
            await page.wait_for_load_state("networkidle", timeout=20_000)
        except Exception:
            pass
        await page.wait_for_timeout(3000)  # extra buffer for JS player init
        return await page.content()
    # Fallback — return whatever we got even if CF didn't fully clear
    return await page.content()


async def _fetch_html_async(url: str) -> str:
    """Async wrapper — picks Playwright if cloudscraper is disabled or 403s."""
    if _use_browser_fallback and HAS_PLAYWRIGHT:
        return await _pw_fetch_html(url)
    try:
        return await asyncio.to_thread(_fetch_html, url)
    except Exception as e:
        if HAS_PLAYWRIGHT:
            log.warning("cloudscraper failed (%s) — falling back to Playwright", e)
            return await _pw_fetch_html(url)
        raise


async def fetch_listing_page(page_num: int) -> Tuple[List[VideoRecord], bool]:
    url = f"{SITE_BASE}/latest-updates/" if page_num == 1 else f"{SITE_BASE}/latest-updates/{page_num}/"
    log.info("Listing fetch: %s", url)
    try:
        html = await _fetch_html_async(url)
    except Exception as e:
        log.warning("listing fetch %s: %s", url, e)
        return [], True

    soup  = BeautifulSoup(html, "html.parser")
    seen: Set[str] = set()
    records: List[VideoRecord] = []
    for a in soup.find_all("a", href=True):
        try:
            full = urljoin(SITE_BASE, a["href"]).split("#")[0].split("?")[0]
            if not is_video_page_url(full):
                continue
            vid = video_id_from_url(full)
            if not vid or vid in seen:
                continue
            seen.add(vid)
            text = _clean_title(a.get_text(" ", strip=True))
            records.append(VideoRecord(video_id=vid, title=text or f"Video {vid}", page_url=full))
        except Exception:
            continue

    return records, len(records) == 0


async def fetch_video_details(page_url: str) -> Tuple[str, List[VideoEntry], Optional[str]]:
    try:
        html = await _fetch_html_async(page_url)
    except Exception as e:
        log.warning("video page fetch %s: %s", page_url, e)
        return "", [], None

    soup  = BeautifulSoup(html, "html.parser")
    title = ""
    for sel, attr in (
        ('meta[property="og:title"]', "content"),
        ('meta[name="twitter:title"]', "content"),
        ("h1", None),
        ("title", None),
    ):
        try:
            el = soup.select_one(sel)
            if el:
                v = el.get(attr) if attr else el.get_text(" ", strip=True)
                if v:
                    title = _clean_title(str(v))
                    break
        except Exception:
            continue

    thumb = None
    for sel in ('meta[property="og:image"]', 'meta[name="twitter:image"]'):
        try:
            el = soup.select_one(sel)
            if el and el.get("content"):
                thumb = el.get("content")
                break
        except Exception:
            continue

    entries = VideoExtractor(base_url=page_url).extract(html)
    return title, entries, thumb


# ---------------------------------------------------------------------------
# Inline keyboards (interactive browse mode)
# ---------------------------------------------------------------------------

def _short(text: str, n: int = 36) -> str:
    if len(text) <= n:
        return text
    return text[: n - 1] + "…"


def listing_keyboard(page_num: int, total_pages: int, recs: List[VideoRecord]) -> InlineKeyboardMarkup:
    rows: List[List[InlineKeyboardButton]] = []
    for i, r in enumerate(recs):
        label = f"{i + 1}. {_short(r.title, 38)}"
        rows.append([InlineKeyboardButton(label, callback_data=f"VID|{r.video_id}")])

    nav: List[InlineKeyboardButton] = []
    if page_num > 1:
        nav.append(InlineKeyboardButton("⬅️ Prev", callback_data=f"PAGE|{page_num - 1}"))
    nav.append(InlineKeyboardButton(f"📄 {page_num}/{max(total_pages, page_num)}", callback_data="PAGE|NOOP"))
    if page_num < total_pages:
        nav.append(InlineKeyboardButton("Next ➡️", callback_data=f"PAGE|{page_num + 1}"))
    if nav:
        rows.append(nav)
    rows.append([InlineKeyboardButton("🔄 Refresh", callback_data=f"PAGE|{page_num}")])
    return InlineKeyboardMarkup(rows)


def quality_keyboard(video_id: str, entries: List[VideoEntry]) -> InlineKeyboardMarkup:
    rows: List[List[InlineKeyboardButton]] = []
    for i, e in enumerate(entries[:10]):
        ext = _ext_from_url(e.url)
        q   = (e.quality or "?").upper()
        if ext not in ("mp4", "webm"):
            continue
        label = f"⬇️ {q} · {ext.upper()}"
        rows.append([InlineKeyboardButton(label, callback_data=f"DL|{video_id}|{i}")])
    if not rows:
        rows.append([InlineKeyboardButton("❌ No direct file qualities", callback_data="DL|NONE")])
    rows.append([InlineKeyboardButton("⬅️ Back to listings", callback_data="BACK|1")])
    return InlineKeyboardMarkup(rows)


# ---------------------------------------------------------------------------
# Catalog state per chat
# ---------------------------------------------------------------------------

catalogs: Dict[int, Catalog]     = {}
video_index: Dict[str, VideoRecord] = {}


def get_catalog(chat_id: int) -> Catalog:
    if chat_id not in catalogs:
        catalogs[chat_id] = Catalog()
    return catalogs[chat_id]


# ---------------------------------------------------------------------------
# w8-style storage (in-memory + optional MongoDB)
# ---------------------------------------------------------------------------

_all_users:    set  = set()
_user_info:    dict = {}
_subscriptions: dict = {}       # user_id -> True (subscribed to all auto-posts)
_seen_videos:  set  = set()    # video_ids already processed by auto-poll
_video_cache:  dict = {}       # video_id -> [file_id, ...]
_video_meta:   dict = {}       # video_id -> {title, page_url, quality}
_db_client = None


async def _init_db() -> None:
    global _db_client, _all_users, _user_info, _subscriptions, _seen_videos, _video_cache, _video_meta
    if not MONGODB_URL:
        log.info("MONGODB_URL not set — all data is in-memory (lost on restart)")
        return
    try:
        from motor.motor_asyncio import AsyncIOMotorClient
        _db_client = AsyncIOMotorClient(MONGODB_URL, serverSelectionTimeoutMS=5000)
        db = _db_client["tgbot"]
        async for doc in db["users"].find():
            uid = doc["user_id"]
            _all_users.add(uid)
            _user_info[uid] = {
                "first_name": doc.get("first_name", ""),
                "username":   doc.get("username", ""),
                "joined_at":  doc.get("joined_at", ""),
            }
        async for doc in db["subscriptions"].find():
            _subscriptions[doc["user_id"]] = True
        async for doc in db["seen_videos"].find():
            _seen_videos.add(doc["video_id"])
        async for doc in db["video_cache"].find():
            _video_cache[doc["video_id"]] = doc["file_ids"]
        async for doc in db["video_meta"].find():
            _video_meta[doc["video_id"]] = doc["meta"]
        log.info(
            "MongoDB loaded: %d users, %d subs, %d seen, %d cached",
            len(_all_users), len(_subscriptions), len(_seen_videos), len(_video_cache),
        )
    except Exception as e:
        log.warning("MongoDB init failed (running in-memory): %s", e)


async def _add_user(user_id: int, first_name: str = "", username: str = "") -> None:
    from datetime import datetime, timezone
    is_new = user_id not in _all_users
    _all_users.add(user_id)
    _user_info[user_id] = {
        **_user_info.get(user_id, {}),
        "first_name": first_name,
        "username":   username,
    }
    if is_new:
        _user_info[user_id]["joined_at"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    if not _db_client:
        return
    db = _db_client["tgbot"]
    upd: dict = {"user_id": user_id, "first_name": first_name, "username": username}
    if is_new:
        upd["joined_at"] = _user_info[user_id]["joined_at"]
    await db["users"].update_one({"user_id": user_id}, {"$set": upd}, upsert=True)


async def _save_subscription(user_id: int, subscribed: bool) -> None:
    if subscribed:
        _subscriptions[user_id] = True
    else:
        _subscriptions.pop(user_id, None)
    if not _db_client:
        return
    db = _db_client["tgbot"]
    if subscribed:
        await db["subscriptions"].update_one(
            {"user_id": user_id}, {"$set": {"user_id": user_id}}, upsert=True
        )
    else:
        await db["subscriptions"].delete_one({"user_id": user_id})


async def _mark_seen(video_id: str) -> None:
    _seen_videos.add(video_id)
    if not _db_client:
        return
    db = _db_client["tgbot"]
    await db["seen_videos"].update_one(
        {"video_id": video_id}, {"$set": {"video_id": video_id}}, upsert=True
    )


async def _cache_video(video_id: str, file_ids: list, meta: dict) -> None:
    _video_cache[video_id] = file_ids
    _video_meta[video_id]  = meta
    if not _db_client:
        return
    db = _db_client["tgbot"]
    await db["video_cache"].update_one(
        {"video_id": video_id},
        {"$set": {"video_id": video_id, "file_ids": file_ids}},
        upsert=True,
    )
    await db["video_meta"].update_one(
        {"video_id": video_id},
        {"$set": {"video_id": video_id, "meta": meta}},
        upsert=True,
    )


# ---------------------------------------------------------------------------
# Ad helper
# ---------------------------------------------------------------------------

async def _send_ad(chat_id: int) -> None:
    if not AD_TEXT:
        return
    keyboard = None
    if AD_BUTTON_TEXT and AD_BUTTON_URL:
        keyboard = InlineKeyboardMarkup(
            [[InlineKeyboardButton(AD_BUTTON_TEXT, url=AD_BUTTON_URL)]]
        )
    try:
        await app.send_message(chat_id, AD_TEXT, reply_markup=keyboard)
    except Exception as e:
        log.warning("Ad send failed: %s", e)


# ---------------------------------------------------------------------------
# File splitter
# ---------------------------------------------------------------------------

async def split_file(file_path: str, split_size: int = SPLIT_SIZE) -> list:
    file_size = os.path.getsize(file_path)
    if file_size <= split_size:
        return [file_path]

    base, ext = os.path.splitext(file_path)

    def _split_sync():
        parts = []
        pnum  = 1
        with open(file_path, "rb") as src:
            while True:
                chunk = src.read(split_size)
                if not chunk:
                    break
                part_path = f"{base}.part{pnum:02d}{ext}"
                with open(part_path, "wb") as dst:
                    dst.write(chunk)
                parts.append(part_path)
                pnum += 1
        return parts

    parts = await asyncio.to_thread(_split_sync)
    log.info("Split %s into %d parts", os.path.basename(file_path), len(parts))
    return parts


# ---------------------------------------------------------------------------
# Pyrogram client
# ---------------------------------------------------------------------------

app = Client(
    name="tgbot",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN,
    in_memory=True,
    workers=MAX_PARALLEL * 2,
)

dl_sem = asyncio.Semaphore(MAX_PARALLEL)


def is_admin(user_id: int) -> bool:
    if not ADMIN_IDS:
        return True
    return user_id in ADMIN_IDS


# ---------------------------------------------------------------------------
# Interactive browse commands (original tgbot flow)
# ---------------------------------------------------------------------------

HELP_TEXT = (
    "🎬 **Video Downloader Bot**\n\n"
    "**Browse & download** (tap-driven):\n"
    "• `/start` — browse the latest videos\n"
    "• `/refresh` — reload the catalog\n\n"
    "**Auto-notifications** (w8-style):\n"
    "• `/subscribe` — get new 1080p videos auto-sent to you\n"
    "• `/unsubscribe` — stop auto-notifications\n"
    "• `/mysubscriptions` — check your status\n\n"
    "• `/help` — this message\n\n"
    "📥 When a new video drops, you get a spoiler poster + download button."
)


@app.on_message(filters.command("start") & filters.private)
async def cmd_start(_, message: Message):
    u = message.from_user
    await _add_user(u.id, first_name=u.first_name or "", username=u.username or "")
    await send_listing(message.chat.id, page_num=1, edit=None)


@app.on_message(filters.command("refresh") & filters.private)
async def cmd_refresh(_, message: Message):
    catalogs.pop(message.chat.id, None)
    await send_listing(message.chat.id, page_num=1, edit=None)


@app.on_message(filters.command("help") & filters.private)
async def cmd_help(_, message: Message):
    await message.reply_text(HELP_TEXT)


# ---------------------------------------------------------------------------
# Listing renderer
# ---------------------------------------------------------------------------

async def send_listing(chat_id: int, page_num: int, edit: Optional[Message]) -> Optional[Message]:
    cat    = get_catalog(chat_id)
    cached = await cat.get_page(page_num)
    if cached is None:
        loading = await (
            edit.edit_text(f"📜 Loading page {page_num}…")
            if edit
            else app.send_message(chat_id, f"📜 Loading page {page_num}…")
        )
        recs, is_last = await fetch_listing_page(page_num)
        await cat.store_page(page_num, recs, is_last)
        cached = recs
        if not recs:
            await loading.edit_text("❌ No videos found on that page.")
            return loading
        edit = loading

    if cat.total_pages < page_num:
        await cat.store_page(page_num, cached, is_last=False)
    if not cached:
        await edit.edit_text("❌ Empty page.")
        return edit

    for r in cached:
        video_index[r.video_id] = r

    text = (
        f"🎬 **Videos — page {page_num}**\n"
        f"_{len(cached)} videos on this page. Tap one to see qualities._"
    )
    kb = listing_keyboard(page_num, cat.total_pages, cached)
    try:
        await edit.edit_text(text, reply_markup=kb)
    except Exception:
        return await app.send_message(chat_id, text, reply_markup=kb)
    return edit


# ---------------------------------------------------------------------------
# Callback query router
# ---------------------------------------------------------------------------

@app.on_callback_query(filters.regex(r"^(PAGE|BACK|VID|DL)\|"))
async def on_browse_callback(_, query: CallbackQuery):
    await query.answer()
    data  = query.data or ""
    parts = data.split("|")
    kind  = parts[0]

    if kind == "PAGE":
        sub = parts[1] if len(parts) > 1 else "1"
        if sub == "NOOP":
            return
        try:
            n = int(sub)
        except ValueError:
            return
        await send_listing(query.message.chat.id, n, edit=query.message)

    elif kind == "BACK":
        try:
            n = int(parts[1])
        except (ValueError, IndexError):
            n = 1
        await send_listing(query.message.chat.id, n, edit=query.message)

    elif kind == "VID":
        vid = parts[1] if len(parts) > 1 else ""
        await show_qualities(query.message, vid)

    elif kind == "DL":
        if len(parts) < 3 or parts[1] == "NONE":
            return
        vid = parts[1]
        try:
            idx = int(parts[2])
        except ValueError:
            return
        await start_download(query.message, vid, idx)


async def show_qualities(message: Message, video_id: str) -> None:
    rec = video_index.get(video_id)
    if not rec:
        await message.edit_text("❌ Lost that video. Go back to listings.")
        return

    if not rec.direct_urls:
        status = await message.edit_text(f"🔎 Reading page for *{_short(rec.title, 50)}*…")
        title, entries, thumb = await fetch_video_details(rec.page_url)
        if title:
            rec.title = title
        rec.thumbnail  = thumb
        rec.direct_urls = [e.to_dict() for e in entries]
        if not entries:
            await status.edit_text("❌ No direct video URLs on that page.")
            return
        video_index[video_id] = rec
    else:
        status  = message
        entries = [VideoEntry(**d) for d in rec.direct_urls]
        try:
            await message.edit_text(f"🎬 *{_short(rec.title, 50)}*\n🔎 Loading qualities…")
        except Exception:
            pass

    direct = [e for e in entries if _ext_from_url(e.url) in ("mp4", "webm")]
    direct = rank_qualities(direct)

    if not direct:
        await status.edit_text("❌ No direct file qualities — only HLS/iframe.")
        return

    caption = (
        f"🎬 **{_short(rec.title, 60)}**\n"
        f"_{len(direct)} quality option(s). Tap one to download._"
    )
    kb = quality_keyboard(video_id, direct)

    if rec.thumbnail:
        try:
            await status.delete()
        except Exception:
            pass
        try:
            await app.send_photo(message.chat.id, photo=rec.thumbnail,
                                 caption=caption, reply_markup=kb)
            return
        except Exception:
            pass

    try:
        await status.edit_text(caption, reply_markup=kb)
    except Exception:
        await app.send_message(message.chat.id, caption, reply_markup=kb)


async def start_download(message: Message, video_id: str, entry_index: int) -> None:
    rec = video_index.get(video_id)
    if not rec or not rec.direct_urls:
        await message.edit_text("❌ Lost that video. Go back to listings.")
        return
    try:
        entry_dict = rec.direct_urls[entry_index]
    except (IndexError, KeyError):
        await message.edit_text("❌ Quality not available anymore.")
        return

    entry = VideoEntry(**entry_dict)
    url   = entry.url
    if _ext_from_url(url) not in ("mp4", "webm"):
        await message.edit_text("❌ That URL isn't a direct file.")
        return

    parsed = urlparse(url)
    fname  = os.path.basename(parsed.path) or "video.mp4"
    if "." not in fname:
        mime, _ = mimetypes.guess_type(url)
        ext     = ".mp4" if not mime else (mimetypes.guess_extension(mime) or ".mp4")
        fname  += ext
    dest = DOWNLOAD_DIR / f"{int(time.time())}_{video_id}_{fname}"

    status = await message.edit_text(
        f"⏬ Starting download…\n🎬 {rec.title}\n📄 {fname}"
    )

    async with dl_sem:
        async with aiohttp.ClientSession() as session:
            progress = ProgressTracker(status, label="Downloading")
            try:
                size = await download_to_file(session, url, dest, progress=progress)
            except aiohttp.ClientResponseError as e:
                await status.edit_text(f"❌ HTTP {e.status} during download.")
                return
            except Exception as e:
                await status.edit_text(f"❌ Download failed: `{e}`")
                return

        if size <= 0:
            await status.edit_text("❌ Empty file.")
            try:
                dest.unlink(missing_ok=True)
            except Exception:
                pass
            return

        size_mb = size / 1024 / 1024
        await status.edit_text(f"📤 Uploading **{size_mb:.1f} MB**…")
        caption = f"🎬 {rec.title}\n📄 {fname}\n🔗 {rec.page_url}"[:1024]

        try:
            upload_prog = UploadProgress(status, fname, size)
            await message.reply_document(
                document=str(dest),
                caption=caption,
                progress=upload_prog,
            )
        except Exception as e:
            log.exception("upload failed")
            await app.send_message(message.chat.id, f"❌ Upload failed: `{e}`")
        finally:
            try:
                dest.unlink(missing_ok=True)
            except Exception:
                pass

        try:
            await status.edit_text("✅ Done!")
        except Exception:
            pass


class UploadProgress:
    def __init__(self, message: Message, fname: str, total: int) -> None:
        self.message   = message
        self.fname     = fname
        self.total     = total
        self.start     = time.time()
        self.last_edit = 0.0

    async def __call__(self, current: int, total: int) -> None:
        now = time.time()
        if now - self.last_edit < PROGRESS_UPDATE_SEC:
            return
        self.last_edit = now
        elapsed = max(now - self.start, 0.001)
        speed   = current / elapsed
        if total and total > 0:
            pct  = current / total * 100
            bar  = _bar(pct)
            text = (f"📤 Uploading\n{bar} {pct:.1f}%\n"
                    f"{_fmt(current)} / {_fmt(total)}\nSpeed: {_fmt(speed)}/s")
        else:
            text = f"📤 Uploading\n{_fmt(current)} sent\nSpeed: {_fmt(speed)}/s"
        try:
            await self.message.edit_text(text)
        except Exception:
            pass


# ---------------------------------------------------------------------------
# w8-style: subscription commands
# ---------------------------------------------------------------------------

@app.on_message(filters.command("subscribe") & filters.private)
async def subscribe_cmd(_, message: Message):
    u       = message.from_user
    user_id = u.id
    await _add_user(user_id, first_name=u.first_name or "", username=u.username or "")
    await _save_subscription(user_id, True)
    await message.reply_text(
        "✅ **Subscribed!**\n\n"
        "Every time a new video drops on the site, I'll send you:\n"
        "• 🖼 A spoiler poster (tap to reveal)\n"
        "• 📥 A download button to get the 1080p file instantly.\n\n"
        "Use `/unsubscribe` to stop."
    )


@app.on_message(filters.command("unsubscribe") & filters.private)
async def unsubscribe_cmd(_, message: Message):
    user_id = message.from_user.id
    await _save_subscription(user_id, False)
    await message.reply_text(
        "✅ **Unsubscribed.**\n\nYou won't receive auto-notifications anymore.\n"
        "Send `/subscribe` anytime to re-subscribe."
    )


@app.on_message(filters.command("mysubscriptions") & filters.private)
async def my_subscriptions_cmd(_, message: Message):
    user_id = message.from_user.id
    if user_id in _subscriptions:
        await message.reply_text(
            "📋 **Your Subscriptions**\n\n"
            "🌐 All new videos (1080p auto-download)\n\n"
            "Use `/unsubscribe` to stop."
        )
    else:
        await message.reply_text(
            "You have no active subscriptions.\n\n"
            "Send `/subscribe` to get auto-notified when new videos drop."
        )


# ---------------------------------------------------------------------------
# w8-style: admin commands
# ---------------------------------------------------------------------------

@app.on_message(filters.command("users") & filters.private)
async def users_cmd(_, message: Message):
    if not is_admin(message.from_user.id):
        return
    total       = len(_all_users)
    total_subs  = len(_subscriptions)
    total_cache = len(_video_cache)
    recent = sorted(
        [(uid, info) for uid, info in _user_info.items() if info.get("joined_at")],
        key=lambda x: x[1]["joined_at"],
        reverse=True,
    )[:5]
    lines = [
        "👥 **Bot Stats**\n",
        f"• Total users: **{total}**",
        f"• Subscribers: **{total_subs}**",
        f"• Cached videos: **{total_cache}**\n",
        "🆕 **Recent Users:**",
    ]
    for uid, info in recent:
        name   = info.get("first_name", "Unknown")
        uname  = f"@{info['username']}" if info.get("username") else "no username"
        joined = info.get("joined_at", "?")
        lines.append(f"• {name} ({uname}) — `{uid}` — {joined}")
    if not recent:
        lines.append("• No data yet.")
    await message.reply_text("\n".join(lines))


# Stores the last /recent list per admin so /upload N can reference it
_recent_list: Dict[int, List[VideoRecord]] = {}


@app.on_message(filters.command("recent") & filters.private)
async def recent_cmd(_, message: Message):
    if not is_admin(message.from_user.id):
        return
    status_msg = await message.reply_text("📡 Fetching latest uploads from the site…")
    recs, _ = await fetch_listing_page(1)
    if not recs:
        await status_msg.edit_text("❌ Could not fetch recent uploads. Try again.")
        return

    # Save list keyed by admin's user ID so /upload can look it up
    uid = message.from_user.id
    _recent_list[uid] = recs[:15]

    lines = ["🎬 **Recent Uploads** — send `/upload <number>` to manually upload one:\n"]
    for i, r in enumerate(recs[:15], start=1):
        cached = "✅ cached" if r.video_id in _video_cache else ("👁 seen" if r.video_id in _seen_videos else "🆕 new")
        lines.append(f"`{i:02d}.` {_short(r.title, 50)} — {cached}")

    await status_msg.edit_text("\n".join(lines))


@app.on_message(filters.command("upload") & filters.private)
async def upload_cmd(_, message: Message):
    if not is_admin(message.from_user.id):
        return
    uid  = message.from_user.id
    args = message.text.split(maxsplit=1)
    if len(args) < 2 or not args[1].strip().isdigit():
        await message.reply_text("Usage: `/upload <number>`\nRun `/recent` first to get the numbered list.")
        return

    idx  = int(args[1].strip()) - 1
    recs = _recent_list.get(uid)
    if not recs:
        await message.reply_text("Run `/recent` first to load the list.")
        return
    if idx < 0 or idx >= len(recs):
        await message.reply_text(f"Number out of range — pick 1 to {len(recs)}.")
        return

    rec = recs[idx]

    # If already cached, just re-send the file to the admin
    if rec.video_id in _video_cache:
        file_ids  = _video_cache[rec.video_id]
        meta      = _video_meta.get(rec.video_id, {})
        num_parts = len(file_ids)
        await message.reply_text(f"✅ Already cached — resending **{_short(rec.title, 60)}**…")
        for i, fid in enumerate(file_ids, start=1):
            lbl = f" | Part {i}/{num_parts}" if num_parts > 1 else ""
            await app.send_document(uid, document=fid,
                                    caption=f"🎬 {_short(rec.title, 60)}{lbl} ✅")
        return

    status_msg = await message.reply_text(
        f"⏬ Downloading **{_short(rec.title, 60)}**…\n"
        f"🔗 {rec.page_url}"
    )
    success = await _process_new_video(rec)
    if success:
        await status_msg.edit_text(f"✅ Done! **{_short(rec.title, 60)}** uploaded and subscribers notified.")
    else:
        await status_msg.edit_text(
            f"❌ Could not download **{_short(rec.title, 60)}**.\n"
            f"The page may have no direct mp4/webm links."
        )


@app.on_message(filters.command("poll") & filters.private)
async def poll_cmd(_, message: Message):
    if not is_admin(message.from_user.id):
        return
    status_msg = await message.reply_text("🔍 Running manual poll now…")
    try:
        await _poll_and_distribute()
        await status_msg.edit_text("✅ Poll complete! Check logs for details.")
    except Exception as e:
        await status_msg.edit_text(f"❌ Poll failed: `{e}`")


@app.on_message(filters.command("broadcast") & filters.private)
async def broadcast_cmd(_, message: Message):
    if not is_admin(message.from_user.id):
        return
    text = message.text.split(" ", 1)
    if len(text) < 2:
        await message.reply_text("Usage: `/broadcast <message>`")
        return
    broadcast_text = text[1]
    total      = len(_all_users)
    status_msg = await message.reply_text(f"📢 Broadcasting to **{total}** users…")
    sent, failed = 0, 0
    for uid in list(_all_users):
        try:
            await app.send_message(uid, broadcast_text)
            sent += 1
        except Exception:
            failed += 1
    await status_msg.edit_text(
        f"📢 **Broadcast complete!**\n\n✅ Sent: **{sent}**\n❌ Failed: **{failed}**"
    )


# ---------------------------------------------------------------------------
# w8-style: callback — user taps "📥 Download" button from notification
# ---------------------------------------------------------------------------

@app.on_callback_query(filters.regex(r"^get_vid:"))
async def get_vid_callback(_, query: CallbackQuery):
    video_id = query.data[8:]
    file_ids = _video_cache.get(video_id)
    meta     = _video_meta.get(video_id, {})

    if not file_ids:
        await query.answer("⏳ Still processing — try again in a moment!", show_alert=True)
        return

    await query.answer("✅ Sending your file now…")
    await _send_ad(query.from_user.id)

    num_parts = len(file_ids)
    title     = meta.get("title", "Video")
    quality   = meta.get("quality", "1080p")

    for idx, fid in enumerate(file_ids, start=1):
        lbl     = f" | Part {idx}/{num_parts}" if num_parts > 1 else ""
        caption = f"🎬 **{_short(title, 60)}**\n📹 {quality}{lbl} ✅"
        try:
            await app.send_document(query.from_user.id, document=fid, caption=caption)
        except Exception as e:
            log.warning("File delivery failed for %d: %s", query.from_user.id, e)


# ---------------------------------------------------------------------------
# w8-style: auto-poll + download + notify engine
# ---------------------------------------------------------------------------

async def _notify_subscribers(rec: VideoRecord, video_id: str, file_ids: list) -> None:
    """Send spoiler poster + download button to all subscribers."""
    if not _subscriptions and not _all_users:
        return

    recipients = list(_subscriptions.keys()) if _subscriptions else list(_all_users)
    if not recipients:
        return

    button = InlineKeyboardMarkup([[
        InlineKeyboardButton("📥 Download", callback_data=f"get_vid:{video_id}")
    ]])
    notify_text = (
        f"🆕 **New Video Drop!**\n\n"
        f"🎬 **{_short(rec.title, 80)}**\n\n"
        f"🖼 Tap the image to reveal the poster.\n"
        f"📥 Hit **Download** to get the 1080p file instantly."
    )

    for uid in recipients:
        try:
            if rec.thumbnail:
                await app.send_photo(
                    uid,
                    photo=rec.thumbnail,
                    caption=notify_text,
                    reply_markup=button,
                    has_spoiler=True,
                )
            else:
                await app.send_message(uid, notify_text, reply_markup=button)
        except Exception as e:
            log.warning("Notify failed for %d: %s", uid, e)

    log.info("Notified %d users: %s", len(recipients), rec.title)


async def _process_new_video(rec: VideoRecord) -> bool:
    """
    Full pipeline for one new video:
      1. Fetch page to get direct URLs + thumbnail
      2. Pick best 1080p (or best available) mp4
      3. Download via aiohttp chunked downloader
      4. Split if > SPLIT_SIZE
      5. Upload parts to DB_CHANNEL
      6. Cache file_ids in MongoDB
      7. Notify subscribers (spoiler poster + download button)
      8. Clean up disk

    Returns True on success, False if download failed (retry next poll).
    """
    log.info("Processing new video: %s (%s)", rec.video_id, rec.title)

    title, entries, thumb = await fetch_video_details(rec.page_url)
    if title:
        rec.title = title
    if thumb:
        rec.thumbnail = thumb

    if not entries:
        log.warning("No entries found for %s — marking seen to skip", rec.video_id)
        await _mark_seen(rec.video_id)
        return False

    direct = [e for e in entries if _ext_from_url(e.url) in ("mp4", "webm")]
    if not direct:
        log.warning("No direct mp4/webm for %s — skipping", rec.video_id)
        await _mark_seen(rec.video_id)
        return False

    ranked = rank_qualities(direct)

    # Prefer 1080p but fall back to best available
    chosen: Optional[VideoEntry] = None
    for e in ranked:
        q = (e.quality or "").lower()
        if q in ("1080p", "1080", "hd") or "1080" in q:
            chosen = e
            break
    if not chosen:
        chosen = ranked[0]

    quality_label = (chosen.quality or "best").upper()
    log.info("Downloading %s @ %s: %s", rec.video_id, quality_label, chosen.url)

    parsed = urlparse(chosen.url)
    fname  = os.path.basename(parsed.path) or f"video_{rec.video_id}.mp4"
    if "." not in fname:
        fname += ".mp4"
    dest = DOWNLOAD_DIR / f"auto_{rec.video_id}_{fname}"

    try:
        async with aiohttp.ClientSession() as session:
            size = await download_to_file(session, chosen.url, dest)
    except Exception as e:
        log.warning("Auto-download failed for %s: %s — will retry", rec.video_id, e)
        try:
            dest.unlink(missing_ok=True)
        except Exception:
            pass
        return False

    if size <= 0 or not dest.exists():
        log.warning("Empty download for %s", rec.video_id)
        return False

    log.info("Downloaded %.1f MB for %s", size / 1_048_576, rec.video_id)

    # Split if needed
    parts    = await split_file(str(dest))
    num_parts = len(parts)
    if num_parts > 1 and dest.exists() and str(dest) not in parts:
        try:
            dest.unlink()
        except Exception:
            pass

    # Upload to DB_CHANNEL
    file_ids: list = []
    if DB_CHANNEL:
        for idx, part_path in enumerate(parts, start=1):
            lbl = f" | Part {idx}/{num_parts}" if num_parts > 1 else ""
            try:
                msg = await app.send_document(
                    DB_CHANNEL,
                    document=part_path,
                    caption=f"[AutoDL] {rec.title}{lbl}",
                    force_document=True,
                )
                if msg and msg.document:
                    file_ids.append(msg.document.file_id)
            except Exception as e:
                log.warning("DB upload failed part %d: %s", idx, e)
    else:
        log.warning("DB_CHANNEL not set — video will not be cached")

    # Cache
    meta = {"title": rec.title, "page_url": rec.page_url, "quality": quality_label}
    await _cache_video(rec.video_id, file_ids, meta)

    # Update video_index so interactive mode can also serve it
    rec.direct_urls = [chosen.to_dict()]
    video_index[rec.video_id] = rec

    # Notify subscribers
    await _notify_subscribers(rec, rec.video_id, file_ids)

    # Clean up disk
    for p in parts:
        try:
            if os.path.exists(p):
                os.remove(p)
        except OSError:
            pass

    await _mark_seen(rec.video_id)
    log.info("Done: %s (%d parts cached)", rec.video_id, num_parts)
    return True


async def _poll_and_distribute() -> None:
    """Fetch page 1 of latest-updates, process any video IDs we haven't seen."""
    log.info("Polling %s/latest-updates/ …", SITE_BASE)
    recs, _ = await fetch_listing_page(1)
    if not recs:
        log.warning("Poll returned no records")
        return

    new_count = 0
    for rec in recs:
        if rec.video_id in _seen_videos:
            continue
        success = await _process_new_video(rec)
        if success:
            new_count += 1

    log.info("Poll done — %d new video(s) processed", new_count)


async def _auto_poll_loop() -> None:
    await asyncio.sleep(60)   # let bot fully start first
    log.info("Auto-poll started — checking every %d min", POLL_INTERVAL)
    while True:
        try:
            # Run in a thread so heavy downloads don't starve the Telegram event loop
            await asyncio.to_thread(_poll_and_distribute_sync)
        except Exception as e:
            log.error("Poller error: %s", e)
        await asyncio.sleep(POLL_INTERVAL * 60)


def _poll_and_distribute_sync() -> None:
    """
    Synchronous shim — runs _poll_and_distribute in a fresh asyncio event loop
    on a background thread. This prevents heavy downloads (auto-poll) from
    blocking Pyrogram's event loop and starving Telegram callback handlers.
    """
    async def _runner() -> None:
        # Fresh session per poll run so they don't share browser state badly
        await _poll_and_distribute()

    asyncio.run(_runner())


# ---------------------------------------------------------------------------
# Web health-check server (keeps Koyeb/Render container alive)
# ---------------------------------------------------------------------------

async def web_server() -> None:
    server = web.Application()
    server.router.add_get("/", lambda r: web.Response(text="Bot is running!"))
    server.router.add_get("/health", lambda r: web.Response(text="OK"))
    runner = web.AppRunner(server)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", PORT).start()
    log.info("Health-check server started on port %d", PORT)


# ---------------------------------------------------------------------------
# Startup
# ---------------------------------------------------------------------------

async def main() -> None:
    if not (API_ID and API_HASH and BOT_TOKEN):
        raise SystemExit(
            "Set API_ID, API_HASH, and BOT_TOKEN env vars.\n"
            "Get them from https://my.telegram.org and @BotFather."
        )
    log.info("Bot starting. DOWNLOAD_DIR=%s", DOWNLOAD_DIR)
    # Start health-check FIRST so Render sees /health as live while Pyrogram boots
    await web_server()
    await app.start()
    await _init_db()
    asyncio.create_task(_auto_poll_loop())
    log.info("Bot is fully running…")
    try:
        await idle()
    finally:
        # Tear down Playwright so the container exits cleanly
        try:
            if _pw_browser:
                await _pw_browser.close()
            if _pw:
                await _pw.stop()
        except Exception:
            pass
        await app.stop()


if __name__ == "__main__":
    asyncio.run(main())
