"""
Strictly-In-Field Gaming / GTA 6 Competitor Intelligence Scout.

Collects live competitor intelligence STRICTLY inside the GTA 6 / Vice City /
Gaming Reels & Shorts niche using:
1. Meta Graph API `business_discovery` for public Gaming/GTA Instagram Business creators.
2. Quota-free `yt-dlp` scraping for viral GTA 6 YouTube Shorts & streamer highlights.
3. Strict whitelist + off-topic blacklist filtering so off-niche trends NEVER pollute
   creative strategy.

Maintains warm disk cache (`data/niche_competitor_intel.json`) so calls never block offline
or slow down unit tests while staying up-to-date in production.
"""

from __future__ import annotations

import json
import logging
import os
import re
import statistics
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from src.config import settings
from src.core.safe_subprocess import resolve_binary, run_safe

logger = logging.getLogger(__name__)

CACHE_FILE = Path("data/niche_competitor_intel.json")

_NICHE_ALLOW_KEYWORDS = (
    "gta", "grand theft auto", "vice city", "leonida", "lucia", "jason",
    "rockstar", "gaming", "gamer", "streamer", "ishowspeed", "carryislive",
    "carryminati", "mythpat", "techno gamerz", "live insaan", "rakazone",
    "8bit", "bgmi", "mortal", "scout", "gameplay", "ps5", "pc", "clips", "mods",
)
_NICHE_BLOCK_KEYWORDS = (
    "recipe", "cooking", "makeup", "skincare", "stock market", "crypto coin",
    "real estate", "weight loss", "meditation", "fashion haul", "unboxing phone",
)

# Public Instagram handles inside the GTA / Indian & Global Gaming Creators ecosystem
_IG_GAMING_HANDLES = [
    "rockstargames",
    "ishowspeed",
    "carryminati",
    "mythpat",
    "techno_gamerz",
    "liveinsaan",
    "mortal_ig",
]

DEFAULT_COMPETITOR_KNOWLEDGE: Dict[str, Any] = {
    "target_niche": "GTA 6 & High-Intensity Battle Royale Gaming",
    "creators_monitored": 8,
    "optimal_duration_sec": 28,
    "pacing_rules": {
        "hook_first_cut_max_sec": 1.6,
        "scene_change_interval_sec": 2.4,
        "loop_ending_bridge": True,
    },
    "top_converting_ctas": [
        "Follow @hritiksingh_8 before this clip gets buried — Rate this 1-10!",
        "Follow @hritiksingh_8 for daily GTA 6 madness & drop your console (PS5/PC) below!",
        "Wait till the last 2 seconds — Follow @hritiksingh_8 for Part 2!",
        "Save this glitch before Rockstar patches it — Follow @hritiksingh_8!",
    ],
    "optimal_hashtag_matrix": [
        "#GTA6", "#GTAVI", "#ViceCity", "#GTA6Leaks", "#GTA6Gameplay",
        "#IShowSpeed", "#TechnoGamerz", "#CarryisLive", "#GamingReels",
        "#ReelsGaming", "#PS5", "#RockstarGames",
    ],
    "winning_hook_templates_hi": [
        "{CREATOR} KA YE REACTION MISS MAT KARO! 😱🔥",
        "GTA 6 MEIN YE SECRET KISNE DEKHA?! 🤯",
        "5-STAR POLICE CHASE GONE WRONG! 🚨",
        "ROCKSTAR NE HAD PAAR KAR DI 💀🔥",
    ],
    "winning_hook_templates_en": [
        "{CREATOR} WAS NOT EXPECTING THIS IN GTA 6! 😱",
        "ROCKSTAR ACTUALLY PUT THIS IN VICE CITY?! 🤯",
        "5-STAR CHAOS ESCAPE AT 200 MPH 🚨🔥",
        "WAIT FOR THE ENDING FRAME 💀⚡",
    ],
    "live_samples_analyzed": 0,
    "live_sources": [],
    "source_mode": "curated_baseline",
}


class NicheCompetitorScout:
    """
    Replaces stale hardcoded competitor logic with strictly-in-field IG + YouTube scraping
    backed by safe caching and zero off-niche leakage.
    """

    def __init__(
        self,
        ig_token: Optional[str] = None,
        ig_account_id: Optional[str] = None,
        cache_path: Path = CACHE_FILE,
    ):
        self.ig_token = (
            ig_token
            or os.environ.get("INSTAGRAM_ACCESS_TOKEN")
            or getattr(settings, "instagram_access_token", "")
        )
        self.ig_account_id = (
            ig_account_id
            or os.environ.get("INSTAGRAM_ACCOUNT_ID")
            or getattr(settings, "instagram_account_id", "17841467596649798")
        )
        self.cache_path = cache_path

    @staticmethod
    def is_strictly_gaming_niche(text: str) -> bool:
        """Enforce strict GTA 6 / gaming niche boundary so off-topic trends are never ingested."""
        lower = (text or "").lower()
        if not lower.strip():
            return False
        if any(bad in lower for bad in _NICHE_BLOCK_KEYWORDS):
            return False
        return any(good in lower for good in _NICHE_ALLOW_KEYWORDS)

    def _scrape_ig_business_discovery(self) -> List[Dict[str, Any]]:
        """Query Meta `business_discovery` for public gaming/GTA creator Reels patterns."""
        if not self.ig_token or not self.ig_account_id:
            return []
        collected: List[Dict[str, Any]] = []
        base = f"https://graph.facebook.com/v19.0/{self.ig_account_id}"
        for handle in _IG_GAMING_HANDLES:
            fields = (
                f"business_discovery.username({handle})"
                "{username,followers_count,media_count,media.limit(5)"
                "{caption,like_count,comments_count,media_type,media_product_type,timestamp,permalink}}"
            )
            url = f"{base}?fields={urllib.parse.quote(fields)}&access_token={urllib.parse.quote(self.ig_token)}"
            req = urllib.request.Request(url, headers={"User-Agent": "ViceDeskScout/2.0"}, method="GET")
            try:
                with urllib.request.urlopen(req, timeout=8) as resp:
                    payload = json.loads(resp.read().decode("utf-8"))
                    bd = payload.get("business_discovery") or {}
                    followers = max(1, int(bd.get("followers_count") or 1))
                    for m in (bd.get("media") or {}).get("data") or []:
                        cap = m.get("caption") or ""
                        if not self.is_strictly_gaming_niche(f"{handle} {cap}"):
                            continue
                        likes = int(m.get("like_count") or 0)
                        comments = int(m.get("comments_count") or 0)
                        hashtags = re.findall(r"#\w+", cap)
                        collected.append({
                            "source": "ig_business_discovery",
                            "creator": handle,
                            "followers": followers,
                            "likes": likes,
                            "comments": comments,
                            "hook": (cap.splitlines()[0] if cap else "")[:85],
                            "hashtags": hashtags,
                            "permalink": m.get("permalink"),
                        })
            except Exception:
                continue
        return collected

    def _scrape_yt_niche_shorts(self) -> List[Dict[str, Any]]:
        """Scrape high-performing GTA 6 Shorts without burning YouTube Data API quota."""
        ytdlp = resolve_binary("yt-dlp")
        queries = [
            "ytsearch6:GTA 6 Shorts viral gameplay",
            "ytsearch6:GTA 6 Vice City Technogamerz CarryisLive Shorts",
        ]
        collected: List[Dict[str, Any]] = []
        for q in queries:
            cmd = [
                ytdlp,
                q,
                "--extractor-args", "youtube:player_client=android",
                "--dump-json",
                "--flat-playlist",
                "--no-warnings",
            ]
            try:
                res = run_safe(cmd, timeout_sec=18.0)
                if res.returncode != 0 or not res.stdout.strip():
                    continue
                for line in res.stdout.strip().splitlines():
                    if not line.strip():
                        continue
                    try:
                        d = json.loads(line)
                    except Exception:
                        continue
                    title = str(d.get("title") or "")
                    uploader = str(d.get("uploader") or "")
                    dur = int(d.get("duration") or 0)
                    views = int(d.get("view_count") or 0)
                    if not self.is_strictly_gaming_niche(f"{title} {uploader}"):
                        continue
                    if 12 <= dur <= 70:
                        collected.append({
                            "source": "youtube_shorts_ytdlp",
                            "creator": uploader,
                            "title": title,
                            "duration": dur,
                            "views": views,
                        })
            except Exception:
                continue
        return collected

    def _load_fresh_cache(self, max_age_hours: float = 6.0) -> Optional[Dict[str, Any]]:
        if not self.cache_path.exists():
            return None
        try:
            data = json.loads(self.cache_path.read_text(encoding="utf-8"))
            gen_raw = data.get("generated_at")
            if gen_raw:
                dt = datetime.fromisoformat(str(gen_raw).replace("Z", "+00:00"))
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                age_h = (datetime.now(timezone.utc) - dt).total_seconds() / 3600.0
                if age_h <= max_age_hours:
                    return data
        except Exception:
            pass
        return None

    def scout_niche_patterns(self, force_refresh: bool = False) -> Dict[str, Any]:
        """
        Return strictly in-field competitor benchmarks & winning viral formulas.
        Uses fresh disk cache by default so API routes/tests are instant, and runs
        live IG Business Discovery + YouTube Shorts scraping when `force_refresh=True`.
        """
        if not force_refresh:
            cached = self._load_fresh_cache(max_age_hours=6.0)
            if cached:
                return cached

        patterns = json.loads(json.dumps(DEFAULT_COMPETITOR_KNOWLEDGE))
        patterns["generated_at"] = datetime.now(timezone.utc).isoformat()

        if force_refresh:
            ig_samples = self._scrape_ig_business_discovery()
            yt_samples = self._scrape_yt_niche_shorts()

            total_samples = len(ig_samples) + len(yt_samples)
            patterns["live_samples_analyzed"] = total_samples
            patterns["live_sources"] = []
            if ig_samples:
                patterns["live_sources"].append("ig_business_discovery")
            if yt_samples:
                patterns["live_sources"].append("youtube_shorts_ytdlp")

            if yt_samples:
                sorted_yt = sorted(yt_samples, key=lambda x: x.get("views", 0), reverse=True)
                top_yt = sorted_yt[: max(3, len(sorted_yt) // 2)]
                durs = [int(x["duration"]) for x in top_yt if x.get("duration")]
                if durs:
                    median_dur = int(statistics.median(durs))
                    patterns["optimal_duration_sec"] = max(22, min(42, median_dur))
                patterns["top_competitor_shorts"] = [
                    {"title": s["title"][:90], "creator": s["creator"], "views": s["views"], "duration": s["duration"]}
                    for s in top_yt[:6]
                ]

            if ig_samples:
                patterns["creators_monitored"] = max(
                    patterns["creators_monitored"],
                    len({s["creator"] for s in ig_samples} | set(_IG_GAMING_HANDLES)),
                )
                hashtag_counts: Dict[str, int] = {}
                for s in ig_samples:
                    for h in s.get("hashtags") or []:
                        if self.is_strictly_gaming_niche(h):
                            hashtag_counts[h] = hashtag_counts.get(h, 0) + 1
                if hashtag_counts:
                    top_tags = [k for k, _ in sorted(hashtag_counts.items(), key=lambda kv: kv[1], reverse=True)[:6]]
                    merged = []
                    for tag in ["#GTA6", "#GTAVI", "#ViceCity"] + top_tags + patterns["optimal_hashtag_matrix"]:
                        if tag not in merged:
                            merged.append(tag)
                    patterns["optimal_hashtag_matrix"] = merged[:14]

            if total_samples > 0:
                patterns["source_mode"] = "live_scraped_in_field"

            try:
                self.cache_path.parent.mkdir(parents=True, exist_ok=True)
                self.cache_path.write_text(json.dumps(patterns, indent=2), encoding="utf-8")
            except Exception as exc:
                logger.debug("[SCOUT] Could not persist competitor cache: %s", exc)

        return patterns

    def generate_viral_formula(
        self,
        creator: str,
        hotspot_name: str,
        lang: str = "en",
        banned_phrases: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """
        Synthesize a strictly-in-field hook, storytelling caption, and follower-driver CTA
        customized for the streamer and hotspot while avoiding stagnant copy patterns.
        """
        patterns = self.scout_niche_patterns(force_refresh=False)
        upper_creator = (creator or "STREAMER").upper().strip()
        clean_hotspot = (hotspot_name or "Vice City Chaos").strip()
        banned = [b.lower() for b in (banned_phrases or [])]

        if (lang or "en").lower().startswith("hi"):
            templates = patterns.get("winning_hook_templates_hi") or DEFAULT_COMPETITOR_KNOWLEDGE["winning_hook_templates_hi"]
            story_line = f"{creator} ka '{clean_hotspot}' moment dekh ke dimaag hil gaya — Vice City alag hi level pe hai!"
        else:
            templates = patterns.get("winning_hook_templates_en") or DEFAULT_COMPETITOR_KNOWLEDGE["winning_hook_templates_en"]
            story_line = f"{creator} stumbled straight into '{clean_hotspot}' chaos — Rockstar pushed every physics limit here."

        selected_hook = f"{upper_creator} IN GTA 6: {clean_hotspot.upper()}! 🔥"
        for tpl in templates:
            cand = tpl.replace("{CREATOR}", upper_creator)
            if not any(b in cand.lower() for b in banned):
                selected_hook = cand
                break

        ctas = patterns.get("top_converting_ctas") or DEFAULT_COMPETITOR_KNOWLEDGE["top_converting_ctas"]
        cta = ctas[hash(f"{upper_creator}:{clean_hotspot}") % len(ctas)]
        hashtags = " ".join((patterns.get("optimal_hashtag_matrix") or ["#GTA6", "#ViceCity"])[:10])

        caption = (
            f"{selected_hook}\n\n"
            f"{story_line}\n"
            f"{cta}\n\n"
            f"{hashtags}"
        )
        return {
            "hook": selected_hook,
            "caption": caption,
            "cta": cta,
            "optimal_duration_sec": patterns.get("optimal_duration_sec", 28),
            "creator": creator,
            "hotspot": clean_hotspot,
            "lang": lang,
        }


niche_competitor_scout = NicheCompetitorScout()
