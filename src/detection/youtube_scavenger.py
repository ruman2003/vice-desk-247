"""
YouTube Real-Time Scavenger & Discovery Engine (A04_SCAVENGER).
Powered by 2 Dedicated Groq Scout Brains (EXTRA_GROQ_SCOUT_KEY_1 & 2).
Autonomously searches across YouTube 24/7 for:
1. Newly started GTA 6 live streams (IShowSpeed, CarryisLive, Typical Gamer, etc.)
2. High-curiosity explorations (Vice City Airport, secret underground bunkers, hidden islands)
3. Crazy physics & 5-star police chases (tank warfare, tire blowout sparks, alligator ambushes)
4. Longer narrative clips (60s to 85s) that maximize watch-time and trigger the YouTube & Instagram algorithm.
"""
import os
import json
import logging
import subprocess
import shutil
from pathlib import Path
from typing import List, Dict, Any, Optional
from datetime import datetime, timezone

from src.detection.stream_scout_agent import StreamScoutAgent
from src.detection.first_time_ledger import FirstTimeLedger

logger = logging.getLogger("youtube_scavenger")

SEARCH_TOPICS = [
    {"query": "GTA 6 ending emotional scene Lucia Jason", "category": "EMOTIONAL_STORY_ENDING", "priority": 25},
    {"query": "GTA 6 Jason death ending sacrifice", "category": "EMOTIONAL_STORY_ENDING", "priority": 24},
    {"query": "GTA 6 ending streamer crying reaction", "category": "EMOTIONAL_STREAMER_REACTION", "priority": 23},
    {"query": "GTA 6 beat the game in 50 hours ending", "category": "MARATHON_FINALE", "priority": 22},
    {"query": "GTA 6 what happens after final mission", "category": "POST_GAME_AFTERMATH", "priority": 21},
    {"query": "GTA 6 SAD ENDING In Hindi Lucia & Jason", "category": "EMOTIONAL_STORY_ENDING_HINDI", "priority": 20},
    {"query": "GTA 6 plane jump survive without parachute", "category": "SURVIVAL_GLITCH", "priority": 18},
    {"query": "GTA 6 secret creature Bigfoot in swamp", "category": "MYTHICAL_CREATURES", "priority": 16},
    {"query": "IShowSpeed GTA 6 final mission ending", "category": "SPEED_ENDING", "priority": 15},
    {"query": "CarryMinati GTA 6 Vice City ending", "category": "CARRY_VICE_CITY", "priority": 14},
    {"query": "GTA 6 airport exploration", "category": "AIRPORT_EXPLORATION", "priority": 10},
    {"query": "GTA 6 5 star wanted military police chase", "category": "5_STAR_POLICE", "priority": 10},
    {"query": "GTA 6 car tire blowout rim physics", "category": "VEHICLE_PHYSICS", "priority": 8},
    {"query": "GTA 6 funny moments glitches Florida man", "category": "FUNNY_GLITCHES", "priority": 8},
    {"query": "GTA 6 beach water physics alligator attack", "category": "BEACH_ALLIGATOR", "priority": 8},
]


class YouTubeScavenger:
    """
    Autonomous scavenger that mines YouTube for the most viral GTA 6 content,
    evaluates curiosity factor with Groq Scout Brain, and queues 60s-80s narrative arcs.
    """

    def __init__(self, ytdlp_bin: Optional[str] = None):
        self.ytdlp_bin = ytdlp_bin or shutil.which("yt-dlp") or "yt-dlp"
        self.scout_agent = StreamScoutAgent()
        self.ledger = FirstTimeLedger()
        self.last_scavenge_time: Optional[datetime] = None

    def search_topic(self, query: str, limit: int = 5) -> List[Dict[str, Any]]:
        """
        Executes flat playlist search via yt-dlp to find videos without consuming Google API quota.
        """
        auth_args = []
        cookies_cand = Path("/tmp/youtube_cookies.txt")
        if not cookies_cand.exists() and Path("data/youtube_cookies.txt").exists():
            cookies_cand = Path("data/youtube_cookies.txt")
        if cookies_cand.exists():
            auth_args.extend(["--cookies", str(cookies_cand)])

        from src.core.safe_subprocess import resolve_binary, run_safe
        ytdlp = resolve_binary(self.ytdlp_bin, "yt-dlp")
        cmd = [
            ytdlp,
            f"ytsearch{limit}:{query}",
            "--extractor-args", "youtubepot-bgutilhttp:base_url=http://127.0.0.1:4416",
            "--extractor-args", "youtube:player_client=android",
            "--dump-json",
            "--flat-playlist",
            "--no-warnings",
        ] + auth_args
        results = []
        try:
            res = run_safe(cmd, timeout_sec=35.0)
            if res.returncode == 0 and res.stdout.strip():
                for line in res.stdout.strip().splitlines():
                    if not line.strip():
                        continue
                    try:
                        data = json.loads(line)
                        video_id = data.get("id")
                        if video_id:
                            results.append({
                                "id": video_id,
                                "url": f"https://www.youtube.com/watch?v={video_id}",
                                "title": data.get("title", ""),
                                "uploader": data.get("uploader", "Unknown Streamer"),
                                "view_count": int(data.get("view_count") or 0),
                                "duration": int(data.get("duration") or 0),
                                "live_status": data.get("live_status"),
                            })
                    except Exception:
                        continue
        except Exception as e:
            logger.warning(f"[SCAVENGER] Search error for '{query}': {e}")
        return results

    def _probe_video_duration(self, video_url: str) -> int:
        """Fetch exact video duration when flat-playlist metadata omits duration."""
        from src.core.safe_subprocess import resolve_binary, run_safe
        ytdlp = resolve_binary(self.ytdlp_bin, "yt-dlp")
        auth_args = self._get_cookie_args() if hasattr(self, "_get_cookie_args") else []
        cmd = [
            ytdlp,
            "--extractor-args", "youtube:player_client=android",
            "--dump-json",
            "--skip-download",
            "--no-warnings",
        ] + auth_args + [video_url]
        try:
            res = run_safe(cmd, timeout_sec=20.0)
            if res.returncode == 0 and res.stdout.strip():
                data = json.loads(res.stdout.strip().splitlines()[0])
                return int(data.get("duration") or 0)
        except Exception:
            pass
        return 0

    def scavenge_and_queue_viral_moments(self, max_new_events: int = 5) -> List[Dict[str, Any]]:
        """
        Runs comprehensive search across curated gaming/GTA 6 topics, uses the active
        evolved target duration, clamps section offsets safely inside video duration,
        and registers moments into FirstTimeLedger.
        """
        logger.info("[SCAVENGER] Commencing YouTube viral scavenging run...")
        queued = []

        # Pull evolved target clip duration dynamically when available
        target_dur_sec = 32
        try:
            from src.analytics.evolutionary_brain import EvolutionaryBrain
            strat = EvolutionaryBrain().get_current_strategy()
            target_dur_sec = max(22, min(65, int(strat.get("target_duration_sec", 32))))
        except Exception:
            target_dur_sec = 32

        for topic in SEARCH_TOPICS:
            query = topic["query"]
            category = topic["category"]
            base_prio = topic["priority"]

            items = self.search_topic(query, limit=4)
            for item in items:
                video_url = item["url"]
                title = item["title"]
                uploader = item["uploader"]
                views = item["view_count"]
                duration = int(item.get("duration") or 0)

                if duration <= 0:
                    duration = self._probe_video_duration(video_url)

                # Reject unknown/too-short (< target+15s) or > 8h VODs to avoid broken section slices
                min_required_dur = max(45, target_dur_sec + 15)
                if duration < min_required_dur or duration > 28800:
                    continue

                # Use Groq Scout Brain to evaluate virality and pick narrative section
                plan = self.scout_agent.generate_viral_plan_for_stream(
                    creator=uploader,
                    title=title,
                    lang="hi" if any(k in (title + " " + uploader).lower() for k in ["hindi", "carry", "mythpat", "techno", "insaan", "bhai", "live", "rakazone"]) else "en"
                )

                raw_offset = int(plan.get("section_offset_sec", 90) or 90)
                max_safe_offset = max(5, duration - target_dur_sec - 5)
                offset_sec = min(max(10, raw_offset), max_safe_offset)

                start_m, start_s = divmod(offset_sec, 60)
                start_h, start_m = divmod(start_m, 60)
                end_total = min(duration - 1, offset_sec + target_dur_sec)
                end_m, end_s = divmod(end_total, 60)
                end_h, end_m = divmod(end_m, 60)

                section_range = f"*{start_h:02d}:{start_m:02d}:{start_s:02d}-{end_h:02d}:{end_m:02d}:{end_s:02d}"
                offset_str = f"{start_h:02d}:{start_m:02d}:{start_s:02d}"

                hook = plan.get("hook", f"{uploader.upper()} IN GTA 6 💀🔥")
                caption = plan.get("caption", f"Insane GTA 6 exploration with {uploader}!")

                # Register into FirstTimeLedger
                event_dict = {
                    "creator": uploader,
                    "event_category": category,
                    "headline": title[:100],
                    "stream_url": video_url,
                    "stream_timestamp_offset": offset_str,
                    "section_range": section_range,
                    "viral_hook": hook,
                    "priority": max(5, min(25, (base_prio // 2) + (3 if views > 100000 else 0))),
                    "metadata_json": {
                        "caption": caption,
                        "title": plan.get("title", f"{title} #Shorts #GTA6"),
                        "source_views": views,
                        "duration_sec": 65,
                    }
                }

                event_id = self.ledger.register_discovered_event(event_dict)
                if event_id:
                    logger.info(f"[SCAVENGER] ✅ Queued New Narrative Event: '{title}' ({section_range}) | Hook: {hook}")
                    queued.append(event_dict)
                    if len(queued) >= max_new_events:
                        break

            if len(queued) >= max_new_events:
                break

        self.last_scavenge_time = datetime.now(timezone.utc)
        logger.info(f"[SCAVENGER] Run complete. Queued {len(queued)} high-retention events into DB.")
        return queued
