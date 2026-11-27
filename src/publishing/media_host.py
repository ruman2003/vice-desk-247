"""
Unified Verified Media Hosting & Failover URL Resolution.

Ensures every video URL handed to Meta's Instagram Reels Graph API:
1. Resolves the live public Railway hostname from environment variables.
2. Verifies HTTP reachability & MP4 content headers (`verify_public_video_url`)
   BEFORE invoking `create_reel_container`, preventing Meta Error 2207076.
3. Fails over automatically across Railway `/api/media/upload`, `uguu.se`,
   `tmpfiles.org`, `catbox.moe`, and `0x0.st` (with curl CLI fallback on SSL issues).
"""

from __future__ import annotations

import logging
import os
import re
from pathlib import Path
from typing import Callable, List, Optional, Tuple

import requests

from src.core.safe_subprocess import resolve_binary, run_safe

logger = logging.getLogger(__name__)

DEFAULT_PUBLIC_URL = "https://vice-desk-247-production.up.railway.app"
MIN_VALID_VIDEO_BYTES = 10_000


def resolve_public_base_url() -> str:
    """Resolve the active public HTTPS base URL for this deployment."""
    candidates = [
        os.environ.get("PRODUCTION_URL", ""),
        os.environ.get("PUBLIC_HOST", ""),
        os.environ.get("PUBLIC_URL", ""),
        os.environ.get("RAILWAY_STATIC_URL", ""),
        os.environ.get("RAILWAY_PUBLIC_DOMAIN", ""),
    ]
    for raw in candidates:
        val = (raw or "").strip().rstrip("/")
        if not val:
            continue
        # Reject retired dead domain if still lingering in stale envs
        if "vice-desk-intelligence-production.up.railway.app" in val:
            continue
        if not val.startswith(("http://", "https://")):
            val = f"https://{val}"
        return val
    return DEFAULT_PUBLIC_URL


def build_local_media_url(filename: str, base_url: Optional[str] = None) -> str:
    """Build a canonical public `/media/<filename>` URL."""
    base = (base_url or resolve_public_base_url()).rstrip("/")
    clean_name = Path(str(filename)).name
    return f"{base}/media/{clean_name}"


def is_railway_host_healthy(base_url: Optional[str] = None, timeout_sec: float = 8.0) -> bool:
    """Return True if the Railway public `/api/health` endpoint responds HTTP 200."""
    target = (base_url or resolve_public_base_url()).rstrip("/")
    try:
        resp = requests.get(f"{target}/api/health", timeout=timeout_sec)
        if resp.status_code != 200:
            logger.warning("[MediaHost] Health check %s returned HTTP %s", target, resp.status_code)
            return False
        return True
    except Exception as exc:
        logger.warning("[MediaHost] Health check failed for %s: %s", target, exc)
        return False


def verify_public_video_url(
    url: str,
    timeout_sec: float = 12.0,
    min_bytes: int = MIN_VALID_VIDEO_BYTES,
) -> bool:
    """
    Verify that a public URL is actually reachable and serves non-HTML video bytes.
    Uses HEAD first, falling back to a small HTTP Range GET if HEAD is blocked/chunked.
    """
    if not url or not url.startswith(("http://", "https://")):
        return False

    headers = {"User-Agent": "ViceDeskMediaVerifier/2.0"}
    try:
        head_resp = requests.head(url, headers=headers, allow_redirects=True, timeout=timeout_sec)
        ctype = (head_resp.headers.get("Content-Type") or "").lower()
        clen_raw = head_resp.headers.get("Content-Length")
        if head_resp.status_code in (200, 206):
            if "text/html" in ctype or "application/json" in ctype or "text/plain" in ctype:
                logger.warning("[MediaHost] Rejecting %s: unexpected Content-Type=%s", url, ctype)
                return False
            if clen_raw and clen_raw.isdigit():
                clen = int(clen_raw)
                if clen < min_bytes:
                    logger.warning("[MediaHost] Rejecting %s: Content-Length=%s < %s", url, clen, min_bytes)
                    return False
                return True
    except Exception as exc:
        logger.debug("[MediaHost] HEAD check inconclusive for %s: %s", url, exc)

    # Range GET fallback verifies real payload + non-HTML magic bytes
    resp = None
    try:
        range_headers = {**headers, "Range": "bytes=0-2047"}
        resp = requests.get(url, headers=range_headers, allow_redirects=True, timeout=timeout_sec, stream=True)
        if resp.status_code not in (200, 206):
            logger.warning("[MediaHost] Rejecting %s: GET status=%s", url, resp.status_code)
            return False
        ctype = (resp.headers.get("Content-Type") or "").lower()
        if "text/html" in ctype:
            logger.warning("[MediaHost] Rejecting %s: GET returned HTML page", url)
            return False

        # Validate content-range total length if reported
        crange = resp.headers.get("Content-Range") or ""
        m = re.search(r"/(\d+)", crange)
        if m and int(m.group(1)) < min_bytes:
            logger.warning("[MediaHost] Rejecting %s: Content-Range total %s < %s", url, m.group(1), min_bytes)
            return False

        clen_raw = resp.headers.get("Content-Length")
        if resp.status_code == 200 and clen_raw and clen_raw.isdigit() and int(clen_raw) < min_bytes:
            logger.warning("[MediaHost] Rejecting %s: GET Content-Length=%s < %s", url, clen_raw, min_bytes)
            return False

        first_chunk = next(resp.iter_content(chunk_size=1024), b"")
        if not first_chunk:
            logger.warning("[MediaHost] Rejecting %s: empty response body", url)
            return False
        lower_prefix = first_chunk[:64].lstrip().lower()
        if lower_prefix.startswith((b"<!doctype", b"<html", b"{\"error\"")):
            logger.warning("[MediaHost] Rejecting %s: body looks like HTML/error payload", url)
            return False
        return True
    except Exception as exc:
        logger.warning("[MediaHost] URL verification failed for %s: %s", url, exc)
        return False
    finally:
        if resp is not None:
            try:
                resp.close()
            except Exception:
                pass


def _upload_to_railway(file_path: Path, base_url: Optional[str] = None) -> Optional[str]:
    import urllib.parse

    base = (base_url or resolve_public_base_url()).rstrip("/")
    if not is_railway_host_healthy(base):
        return None
    upload_url = f"{base}/api/media/upload?filename={urllib.parse.quote(file_path.name)}"
    try:
        with open(file_path, "rb") as fh:
            resp = requests.post(
                upload_url,
                data=fh,
                headers={"Content-Type": "video/mp4"},
                timeout=(10, 90),
            )
        if resp.status_code in (200, 201):
            data = resp.json()
            raw_url = str(data.get("full_url") or data.get("url") or "").strip()
            if raw_url.startswith("/"):
                raw_url = f"{base}{raw_url}"
            return raw_url or None
        logger.warning("[MediaHost] Railway upload HTTP %s: %s", resp.status_code, resp.text[:200])
    except Exception as exc:
        logger.warning("[MediaHost] Railway upload failed: %s", exc)
    return None


def _upload_to_uguu(file_path: Path) -> Optional[str]:
    try:
        with open(file_path, "rb") as fh:
            resp = requests.post(
                "https://uguu.se/upload",
                files={"files[]": (file_path.name, fh, "video/mp4")},
                timeout=(10, 90),
            )
        if resp.status_code == 200:
            data = resp.json()
            files_list = data.get("files") or []
            if data.get("success") and files_list:
                url = str(files_list[0].get("url") or "").strip()
                if url.startswith("http"):
                    return url
    except Exception as exc:
        logger.warning("[MediaHost] uguu.se requests upload failed: %s", exc)

    # Curl fallback handles restrictive TLS environments cleanly
    curl_bin = resolve_binary("curl")
    try:
        res = run_safe(
            [curl_bin, "-sS", "-m", "60", "-F", f"files[]=@{file_path}", "https://uguu.se/upload"],
            timeout_sec=70.0,
        )
        if res.returncode == 0 and res.stdout:
            import json

            data = json.loads(res.stdout)
            files_list = data.get("files") or []
            if data.get("success") and files_list:
                url = str(files_list[0].get("url") or "").strip()
                if url.startswith("http"):
                    return url
    except Exception as exc:
        logger.warning("[MediaHost] uguu.se curl upload failed: %s", exc)
    return None


def _upload_to_tmpfiles(file_path: Path) -> Optional[str]:
    try:
        with open(file_path, "rb") as fh:
            resp = requests.post(
                "https://tmpfiles.org/api/v1/upload",
                files={"file": (file_path.name, fh, "video/mp4")},
                timeout=(10, 90),
            )
        if resp.status_code == 200:
            data = resp.json()
            raw_url = str((data.get("data") or {}).get("url") or "").strip()
            if raw_url:
                return raw_url.replace("tmpfiles.org/", "tmpfiles.org/dl/", 1).replace("http://", "https://", 1)
    except Exception as exc:
        logger.warning("[MediaHost] tmpfiles.org upload failed: %s", exc)
    return None


def _upload_to_catbox(file_path: Path) -> Optional[str]:
    try:
        with open(file_path, "rb") as fh:
            resp = requests.post(
                "https://catbox.moe/user/api.php",
                data={"reqtype": "fileupload"},
                files={"fileToUpload": (file_path.name, fh, "video/mp4")},
                timeout=(10, 90),
            )
        text = resp.text.strip()
        if resp.status_code == 200 and text.startswith("https://"):
            return text
    except Exception as exc:
        logger.warning("[MediaHost] catbox.moe upload failed: %s", exc)
    return None


def _upload_to_0x0(file_path: Path) -> Optional[str]:
    try:
        with open(file_path, "rb") as fh:
            resp = requests.post(
                "https://0x0.st",
                headers={"User-Agent": "ViceDeskBot/2.0"},
                files={"file": (file_path.name, fh, "video/mp4")},
                timeout=(10, 90),
            )
        text = resp.text.strip()
        if resp.status_code == 200 and text.startswith("http"):
            return text
    except Exception as exc:
        logger.warning("[MediaHost] 0x0.st upload failed: %s", exc)
    return None


def upload_video_with_failover(
    video_path: str | Path,
    prefer_railway: bool = True,
    verify: bool = True,
    base_url: Optional[str] = None,
) -> Optional[str]:
    """
    Upload an MP4 to public ephemeral/origin storage and verify public reachability.
    Returns the first verified URL or None if every host failed.
    """
    p = Path(video_path)
    if not p.exists() or not p.is_file():
        logger.error("[MediaHost] Cannot upload missing file: %s", p)
        return None

    size_bytes = p.stat().st_size
    if size_bytes < MIN_VALID_VIDEO_BYTES:
        logger.error("[MediaHost] Rejecting tiny/corrupt MP4 (%d bytes): %s", size_bytes, p.name)
        return None

    providers: List[Tuple[str, Callable[[], Optional[str]]]] = []
    if prefer_railway:
        providers.append(("railway", lambda: _upload_to_railway(p, base_url=base_url)))
    providers.extend(
        [
            ("uguu.se", lambda: _upload_to_uguu(p)),
            ("tmpfiles.org", lambda: _upload_to_tmpfiles(p)),
            ("catbox.moe", lambda: _upload_to_catbox(p)),
            ("0x0.st", lambda: _upload_to_0x0(p)),
        ]
    )
    if not prefer_railway:
        providers.append(("railway", lambda: _upload_to_railway(p, base_url=base_url)))

    for name, fn in providers:
        candidate = fn()
        if not candidate:
            continue
        if not verify or verify_public_video_url(candidate):
            logger.info("[MediaHost] Hosted & verified via %s -> %s", name, candidate)
            return candidate
        logger.warning("[MediaHost] Host %s returned unreachable/invalid URL %s; trying next...", name, candidate)

    logger.error("[MediaHost] All media hosting providers failed for %s", p.name)
    return None
