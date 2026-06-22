"""
video_scraper.py
================
A modular, robust HTML video metadata + direct URL scraper.

Features:
  - requests + BeautifulSoup (no APIs, no third-party video libs)
  - rotating user agents
  - token-bucket rate limiting
  - URL pattern detection (mp4 / m3u8 / webm / og:video / source/src)
  - per-element error handling (never dies on one bad node)
  - clean {title, url, quality} output list
  - reusable as a library OR CLI
"""

from __future__ import annotations

import argparse
import json
import random
import re
import sys
import time
from dataclasses import dataclass, field, asdict
from typing import Iterable, List, Optional
from urllib.parse import urljoin, urlparse

import requests
from bs4 import BeautifulSoup, Tag


# ---------------------------------------------------------------------------
# User agent rotation
# ---------------------------------------------------------------------------

USER_AGENTS: List[str] = [
    # Chrome (Win/Mac/Linux) — modern versions
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    # Firefox
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:125.0) Gecko/20100101 Firefox/125.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 14.4; rv:125.0) Gecko/20100101 Firefox/125.0",
    # Safari
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Safari/605.1.15",
    # Edge
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36 Edg/124.0.0.0",
    # Mobile
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_4 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Mobile/15E148 Safari/604.1",
    "Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Mobile Safari/537.36",
]


def random_user_agent() -> str:
    return random.choice(USER_AGENTS)


# ---------------------------------------------------------------------------
# Rate limiter (token bucket, thread-safe enough for CLI use)
# ---------------------------------------------------------------------------

class RateLimiter:
    """
    Simple token-bucket rate limiter.
    Capacity = burst, refill_rate = sustained requests/sec.
    """

    def __init__(self, capacity: int = 5, refill_rate: float = 2.0) -> None:
        self.capacity = float(capacity)
        self.tokens = float(capacity)
        self.refill_rate = float(refill_rate)
        self._last = time.monotonic()
        self._lock = __import__("threading").Lock()

    def wait(self) -> None:
        with self._lock:
            now = time.monotonic()
            elapsed = now - self._last
            self._last = now
            self.tokens = min(self.capacity, self.tokens + elapsed * self.refill_rate)
            if self.tokens < 1.0:
                sleep_for = (1.0 - self.tokens) / self.refill_rate
                time.sleep(sleep_for)
                self.tokens = 0.0
            else:
                self.tokens -= 1.0


# ---------------------------------------------------------------------------
# Data model
# ---------------------------------------------------------------------------

QUALITY_RE = re.compile(r"(\d{3,4}p|2160p|1440p|1080p|720p|480p|360p|240p|4k|2k|hd|sd)", re.I)


@dataclass
class VideoEntry:
    title: str
    url: str
    quality: Optional[str] = None
    source: str = ""           # which extractor produced it (og:video, <source>, etc.)
    extra: dict = field(default_factory=dict)

    def to_dict(self) -> dict:
        return asdict(self)


# ---------------------------------------------------------------------------
# Fetcher
# ---------------------------------------------------------------------------

DEFAULT_HEADERS = {
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Cache-Control": "no-cache",
    "Pragma": "no-cache",
    "Sec-Fetch-Dest": "document",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Site": "none",
    "Sec-Fetch-User": "?1",
    "Upgrade-Insecure-Requests": "1",
}


class Fetcher:
    def __init__(
        self,
        rate_limiter: Optional[RateLimiter] = None,
        timeout: float = 20.0,
        rotate_ua: bool = True,
        proxies: Optional[dict] = None,
    ) -> None:
        self.session = requests.Session()
        self.session.headers.update(DEFAULT_HEADERS)
        if proxies:
            self.session.proxies.update(proxies)
        self.rate_limiter = rate_limiter or RateLimiter()
        self.timeout = timeout
        self.rotate_ua = rotate_ua

    def _headers(self) -> dict:
        if self.rotate_ua:
            self.session.headers["User-Agent"] = random_user_agent()
        return dict(self.session.headers)

    def get(self, url: str) -> str:
        self.rate_limiter.wait()
        resp = self.session.get(url, headers=self._headers(), timeout=self.timeout)
        resp.raise_for_status()
        # basic encoding sniff
        if not resp.encoding or resp.encoding.lower() == "iso-8859-1":
            resp.encoding = resp.apparent_encoding
        return resp.text

    def get_bytes(self, url: str) -> bytes:
        self.rate_limiter.wait()
        resp = self.session.get(url, headers=self._headers(), timeout=self.timeout)
        resp.raise_for_status()
        return resp.content


# ---------------------------------------------------------------------------
# HTML parsing / video extraction
# ---------------------------------------------------------------------------

VIDEO_EXT_RE = re.compile(r"\.(?:mp4|m3u8|m3u|m4v|webm|mov|mpd)(?:\?|$)", re.I)
VIDEO_URL_RE = re.compile(
    r"""(?P<url>(?:https?:)?//[^\s'"]+?\.(?:mp4|m3u8|m3u|m4v|webm|mov|mpd)(?:\?[^\s'"]*)?)""",
    re.I,
)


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
    # collapse whitespace, strip
    return re.sub(r"\s+", " ", raw).strip()


class VideoExtractor:
    """
    Pulls {title, url, quality} records out of an HTML document.

    Extractors are tried in order; each is fault-isolated.
    """

    def __init__(self, base_url: str) -> None:
        self.base_url = base_url

    # ---- title helpers -------------------------------------------------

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
                if isinstance(el, Tag):
                    if el.name == "meta":
                        val = el.get("content")
                        if val:
                            return _clean_title(val)
                    else:
                        txt = el.get_text(" ", strip=True)
                        if txt:
                            return _clean_title(txt)
            except Exception:
                continue
        return ""

    # ---- extractors ----------------------------------------------------

    def _from_og_video(self, soup: BeautifulSoup) -> List[VideoEntry]:
        out: List[VideoEntry] = []
        try:
            for meta in soup.find_all("meta"):
                prop = (meta.get("property") or "").lower()
                if prop in ("og:video", "og:video:url", "og:video:secure_url"):
                    url = _abs(self.base_url, meta.get("content"))
                    if not url:
                        continue
                    out.append(
                        VideoEntry(
                            title="",  # filled in later
                            url=url,
                            quality=_detect_quality(url) or "sd",
                            source="og:video",
                        )
                    )
        except Exception as e:
            print(f"[og:video extractor] {e}", file=sys.stderr)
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
                    out.append(
                        VideoEntry(
                            title="",
                            url=url,
                            quality=_detect_quality(url),
                            source=name,
                        )
                    )
        except Exception as e:
            print(f"[twitter player extractor] {e}", file=sys.stderr)
        return out

    def _from_video_src(self, soup: BeautifulSoup) -> List[VideoEntry]:
        """<video src=...>, <source src=...>, <iframe src=...>, <embed src=...>"""
        out: List[VideoEntry] = []
        try:
            for tag in soup.find_all(["video", "source", "iframe", "embed"]):
                try:
                    src = tag.get("src")
                    if not src and tag.name == "source":
                        src = tag.get("src")
                    if not src:
                        # some lazy-load patterns
                        src = tag.get("data-src") or tag.get("data-video-src")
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

                    out.append(
                        VideoEntry(
                            title="",
                            url=url,
                            quality=quality,
                            source=tag.name,
                            extra={
                                "type": tag.get("type"),
                                "label": tag.get("label"),
                                "res": tag.get("res"),
                            },
                        )
                    )
                except Exception as inner:
                    print(f"  [video src skip] {inner}", file=sys.stderr)
        except Exception as e:
            print(f"[video src extractor] {e}", file=sys.stderr)
        return out

    def _from_inline_json(self, soup: BeautifulSoup) -> List[VideoEntry]:
        """
        Scan <script> blobs for direct video URLs.
        Many players embed JSON-LD, flashvars, or setup() payloads.
        """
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
                        out.append(
                            VideoEntry(
                                title="",
                                url=url,
                                quality=_detect_quality(url),
                                source="inline-script",
                            )
                        )
                except Exception as inner:
                    print(f"  [script scan skip] {inner}", file=sys.stderr)
        except Exception as e:
            print(f"[inline JSON extractor] {e}", file=sys.stderr)
        return out

    def _from_link_rel(self, soup: BeautifulSoup) -> List[VideoEntry]:
        out: List[VideoEntry] = []
        try:
            for link in soup.find_all("link", rel=True):
                rel = " ".join(link.get("rel") or []).lower()
                if "video" in rel or "player" in rel or "enclosure" in rel:
                    url = _abs(self.base_url, link.get("href"))
                    if url and VIDEO_EXT_RE.search(url):
                        out.append(
                            VideoEntry(
                                title="",
                                url=url,
                                quality=_detect_quality(url),
                                source=f"link[{rel}]",
                            )
                        )
        except Exception as e:
            print(f"[link rel extractor] {e}", file=sys.stderr)
        return out

    # ---- public --------------------------------------------------------

    def extract(self, html: str) -> List[VideoEntry]:
        try:
            soup = BeautifulSoup(html, "html.parser")
        except Exception as e:
            print(f"[parser] fatal: {e}", file=sys.stderr)
            return []

        title = self._extract_title(soup)

        extracted: List[VideoEntry] = []
        extracted.extend(self._from_og_video(soup))
        extracted.extend(self._from_twitter_player(soup))
        extracted.extend(self._from_video_src(soup))
        extracted.extend(self._from_inline_json(soup))
        extracted.extend(self._from_link_rel(soup))

        # Deduplicate by URL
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

        # Drop entries that are clearly pages, not videos
        filtered: List[VideoEntry] = []
        for e in unique:
            try:
                path = urlparse(e.url).path.lower()
                if not VIDEO_EXT_RE.search(e.url) and not e.url.lower().endswith((".m3u8", ".mpd")):
                    # allow HLS/DASH manifests even without classic extension
                    if "manifest" not in path and "m3u8" not in e.url.lower() and "mpd" not in e.url.lower():
                        # might still be a valid player URL (iframe), keep it
                        if e.source in ("iframe", "embed"):
                            filtered.append(e)
                        # otherwise drop unknown
                        continue
                filtered.append(e)
            except Exception:
                filtered.append(e)

        return filtered


# ---------------------------------------------------------------------------
# Convenience function
# ---------------------------------------------------------------------------

def scrape(url: str, fetcher: Optional[Fetcher] = None) -> List[VideoEntry]:
    fetcher = fetcher or Fetcher()
    html = fetcher.get(url)
    extractor = VideoExtractor(base_url=url)
    return extractor.extract(html)


def scrape_many(urls: Iterable[str], fetcher: Optional[Fetcher] = None) -> List[VideoEntry]:
    fetcher = fetcher or Fetcher()
    all_entries: List[VideoEntry] = []
    for u in urls:
        try:
            all_entries.extend(scrape(u, fetcher=fetcher))
        except Exception as e:
            print(f"[scrape_many] {u} -> {e}", file=sys.stderr)
    return all_entries


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def _cli() -> int:
    p = argparse.ArgumentParser(description="HTML video metadata + direct URL scraper")
    p.add_argument("urls", nargs="+", help="One or more HTML page URLs to scrape")
    p.add_argument("--json", action="store_true", help="Emit JSON instead of text table")
    p.add_argument("--rate", type=float, default=2.0, help="Sustained requests/sec (default: 2.0)")
    p.add_argument("--burst", type=int, default=5, help="Burst capacity (default: 5)")
    p.add_argument("--no-rotate-ua", action="store_true", help="Disable user-agent rotation")
    args = p.parse_args()

    limiter = RateLimiter(capacity=args.burst, refill_rate=args.rate)
    fetcher = Fetcher(rate_limiter=limiter, rotate_ua=not args.no_rotate_ua)
    entries = scrape_many(args.urls, fetcher=fetcher)

    if args.json:
        print(json.dumps([e.to_dict() for e in entries], indent=2, ensure_ascii=False))
    else:
        if not entries:
            print("No video entries found.", file=sys.stderr)
            return 1
        for i, e in enumerate(entries, 1):
            print(f"[{i:02d}] {e.title}")
            print(f"     url     : {e.url}")
            print(f"     quality : {e.quality or '-'}")
            print(f"     source  : {e.source}")
    return 0


if __name__ == "__main__":
    sys.exit(_cli())
