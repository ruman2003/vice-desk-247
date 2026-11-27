"""
110% Live Unified Instagram & YouTube Insights Engine.

Combines:
- Owned Instagram Business Profile Insights (followers, follows, media_count,
  daily reach, profile_views, accounts_engaged, follows_and_unfollows)
- Per-Reel Meta Graph Insights (views/plays, reach, likes, comments, shares,
  saved, total_interactions, ig_reels_avg_watch_time, ig_reels_video_view_total_time)
  with graceful multi-version / per-metric fallback and public engagement Tier 2
- Owned YouTube Shorts/Channel Analytics via OAuth (and clean explicit status
  reporting on invalid_grant without hiding failures)
- Persistent SQLite/PostgreSQL synchronization (`MetricSnapshot` + `ContentGenomeRecord`)
  so the Evolutionary Brain learns from real creative-DNA attribution.
"""

from __future__ import annotations

import json
import logging
import os
import re
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from src.config import settings

logger = logging.getLogger(__name__)


def _has_emoji(text: str) -> bool:
    for ch in text or "":
        cp = ord(ch)
        if cp >= 0x1F300 or ch in ("🔥", "😱", "😂", "💀", "🚨", "⚡", "✨", "🤯", "🤣", "⚠"):
            return True
    return False


class UnifiedInsightsEngine:
    """
    Collects deep performance intelligence across Meta Graph API & YouTube Data API v3,
    normalizes engagement/retention telemetry, and closes the attribution loop in SQL.
    """

    def __init__(
        self,
        ig_token: Optional[str] = None,
        ig_account_id: Optional[str] = None,
        api_version: str = "v19.0",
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
        self.api_version = api_version
        self.base_url = f"https://graph.facebook.com/{self.api_version}"

    def _ig_get(self, path: str, params: Optional[Dict[str, Any]] = None, timeout: int = 12) -> Dict[str, Any]:
        if not self.ig_token:
            return {"error": {"message": "No Instagram token configured", "code": -1}}
        q = dict(params or {})
        q["access_token"] = self.ig_token
        url = f"{self.base_url}/{path.lstrip('/')}?{urllib.parse.urlencode(q)}"
        req = urllib.request.Request(url, headers={"User-Agent": "ViceDeskInsights/2.0"}, method="GET")
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", errors="replace")
            try:
                parsed = json.loads(body)
                return parsed if isinstance(parsed, dict) else {"error": {"message": body, "code": e.code}}
            except Exception:
                return {"error": {"message": body, "code": e.code}}
        except Exception as e:
            return {"error": {"message": str(e), "code": -2}}

    def get_account_overview(self) -> Dict[str, Any]:
        """Fetch live profile metrics + daily account insights (reach, profile_views, etc.)."""
        if not self.ig_token or not self.ig_account_id:
            return {
                "status": "NOT_CONFIGURED",
                "username": "hritiksingh_8",
                "followers_count": 0,
                "follows_count": 0,
                "media_count": 0,
                "insights_enabled": False,
            }

        profile = self._ig_get(
            f"{self.ig_account_id}",
            {"fields": "id,username,name,followers_count,follows_count,media_count,biography"},
        )
        if "error" in profile and not profile.get("id"):
            err = profile["error"]
            return {
                "status": "TOKEN_INVALID" if err.get("code") == 190 else "ERROR",
                "username": "hritiksingh_8",
                "followers_count": 0,
                "follows_count": 0,
                "media_count": 0,
                "insights_enabled": False,
                "error": err.get("message"),
            }

        overview: Dict[str, Any] = {
            "status": "SUCCESS",
            "id": profile.get("id"),
            "username": profile.get("username", "hritiksingh_8"),
            "name": profile.get("name"),
            "followers_count": int(profile.get("followers_count") or 0),
            "follows_count": int(profile.get("follows_count") or 0),
            "media_count": int(profile.get("media_count") or 0),
            "daily_reach": 0,
            "daily_profile_views": 0,
            "daily_accounts_engaged": 0,
            "daily_follows_and_unfollows": 0,
            "insights_enabled": False,
            "insights_error": None,
        }

        # Probe daily account insights (tries batch first, then safe individual metrics)
        account_metrics_attempts = [
            "reach,profile_views",
            "reach",
            "views",
        ]
        for m_set in account_metrics_attempts:
            ins = self._ig_get(
                f"{self.ig_account_id}/insights",
                {"metric": m_set, "period": "day"},
            )
            if "data" in ins and isinstance(ins["data"], list):
                overview["insights_enabled"] = True
                for item in ins["data"]:
                    name = item.get("name", "")
                    vals = item.get("values") or []
                    latest_val = vals[-1].get("value", 0) if vals else 0
                    if isinstance(latest_val, dict):
                        latest_val = sum(v for v in latest_val.values() if isinstance(v, (int, float)))
                    if name == "reach":
                        overview["daily_reach"] = int(latest_val or 0)
                    elif name == "profile_views":
                        overview["daily_profile_views"] = int(latest_val or 0)
                break
            elif "error" in ins:
                overview["insights_error"] = (ins["error"] or {}).get("message")

        # Extra total_value metrics introduced in newer Graph versions
        for metric_name, target_key in (
            ("accounts_engaged", "daily_accounts_engaged"),
            ("follows_and_unfollows", "daily_follows_and_unfollows"),
        ):
            extra = self._ig_get(
                f"{self.ig_account_id}/insights",
                {"metric": metric_name, "period": "day", "metric_type": "total_value"},
            )
            if "data" in extra and extra["data"]:
                overview["insights_enabled"] = True
                tv = extra["data"][0].get("total_value", {})
                if isinstance(tv, dict):
                    overview[target_key] = int(tv.get("value") or 0)

        return overview

    def _fetch_media_insights(self, media_id: str, media_product_type: str = "REELS") -> Dict[str, Any]:
        """Fetch Tier 1 per-reel Insights with v21+ `views` & legacy `plays` fallback."""
        metric_batches = [
            "views,reach,likes,comments,shares,saved,total_interactions,ig_reels_avg_watch_time,ig_reels_video_view_total_time",
            "plays,reach,likes,comments,shares,saved,total_interactions,ig_reels_avg_watch_time,ig_reels_video_view_total_time",
            "plays,reach,saved,shares,likes,comments",
            "reach,saved",
        ]
        for batch in metric_batches:
            res = self._ig_get(f"{media_id}/insights", {"metric": batch})
            if "data" in res and isinstance(res["data"], list):
                parsed: Dict[str, int] = {"_tier1": 1}
                for entry in res["data"]:
                    name = entry.get("name", "")
                    vals = entry.get("values") or []
                    raw_val = vals[0].get("value", 0) if vals else 0
                    parsed[name] = int(raw_val or 0)
                return parsed
            err = res.get("error") or {}
            code = err.get("code")
            # Code 10 / 190 means permission missing/token bad — no need to hammer fallback batches
            if code in (10, 190):
                return {"_tier1": 0, "_error": err.get("message")}
        return {"_tier1": 0}

    def fetch_all_owned_media_insights(self, limit: int = 40) -> List[Dict[str, Any]]:
        """
        Fetch recent Reels/media from @hritiksingh_8, enrich top items with Tier 1 Insights
        (views/plays, reach, shares, saves, avg watch time), and fall back cleanly to Tier 2
        public counters when Insights permission is absent.
        """
        if not self.ig_token or not self.ig_account_id:
            return []

        media_res = self._ig_get(
            f"{self.ig_account_id}/media",
            {
                "fields": "id,caption,media_type,media_product_type,permalink,timestamp,like_count,comments_count",
                "limit": limit,
            },
        )
        items = media_res.get("data") or []
        if not items:
            return []

        now = datetime.now(timezone.utc)
        enriched: List[Dict[str, Any]] = []
        tier1_blocked = False

        for idx, m in enumerate(items):
            media_id = str(m.get("id") or "")
            caption = m.get("caption") or ""
            likes = int(m.get("like_count") or 0)
            comments = int(m.get("comments_count") or 0)
            views = 0
            reach = 0
            shares = 0
            saves = 0
            avg_watch_time_ms = 0
            total_watch_time_ms = 0
            insights_source = "public_engagement"

            if not tier1_blocked and idx < 25:
                ins = self._fetch_media_insights(media_id, str(m.get("media_product_type") or "REELS"))
                if ins.get("_tier1"):
                    insights_source = "meta_insights_tier1"
                    views = int(ins.get("views") or ins.get("plays") or 0)
                    reach = int(ins.get("reach") or 0)
                    shares = int(ins.get("shares") or 0)
                    saves = int(ins.get("saved") or 0)
                    likes = max(likes, int(ins.get("likes") or 0))
                    comments = max(comments, int(ins.get("comments") or 0))
                    avg_watch_time_ms = int(ins.get("ig_reels_avg_watch_time") or 0)
                    total_watch_time_ms = int(ins.get("ig_reels_video_view_total_time") or 0)
                elif idx == 0 and ins.get("_error"):
                    tier1_blocked = True

            ts_raw = (m.get("timestamp") or "").replace("+0000", "+00:00").replace("Z", "+00:00")
            age_hours = 24.0
            if ts_raw:
                try:
                    dt = datetime.fromisoformat(ts_raw)
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone.utc)
                    age_hours = max(0.5, (now - dt).total_seconds() / 3600.0)
                except Exception:
                    pass

            first_line = next((ln.strip() for ln in caption.splitlines() if ln.strip()), "")
            hook = first_line[:90] if first_line else "Untitled GTA 6 Clip"
            hashtags = re.findall(r"#\w+", caption)

            # Composite fitness/engagement score weighting high-intent signals
            watch_bonus = min(30.0, avg_watch_time_ms / 1000.0) if avg_watch_time_ms else 0.0
            engagement_score = (
                (likes * 3.0)
                + (comments * 6.0)
                + (shares * 10.0)
                + (saves * 12.0)
                + (views * 0.05)
                + (reach * 0.03)
                + watch_bonus
            )
            velocity = engagement_score / age_hours

            enriched.append({
                "media_id": media_id,
                "permalink": m.get("permalink"),
                "media_type": m.get("media_type"),
                "media_product_type": m.get("media_product_type"),
                "timestamp": m.get("timestamp"),
                "caption": caption,
                "hook": hook,
                "views": views,
                "reach": reach,
                "likes": likes,
                "comments": comments,
                "shares": shares,
                "saves": saves,
                "avg_watch_time_ms": avg_watch_time_ms,
                "total_watch_time_ms": total_watch_time_ms,
                "engagement_score": round(engagement_score, 2),
                "engagement_velocity": round(velocity, 3),
                "age_hours": round(age_hours, 2),
                "has_emojis": _has_emoji(caption),
                "hashtag_count": len(hashtags),
                "insights_source": insights_source,
            })

        return enriched

    def fetch_youtube_channel_insights(self) -> Dict[str, Any]:
        """Fetch live owned YouTube channel & recent Shorts analytics via OAuth."""
        try:
            from src.publishing.publishers import YouTubePublisher
            yt = YouTubePublisher()
            cred = yt.verify_credentials()
            if not cred.get("valid"):
                return {
                    "connected": False,
                    "status": cred.get("status", "UNAVAILABLE"),
                    "error": cred.get("error"),
                    "recent_shorts": [],
                }
            token = yt.access_token
            ch_stats = cred.get("statistics") or {}
            # Fetch recent uploads
            search_url = "https://www.googleapis.com/youtube/v3/search?part=id&forMine=true&type=video&order=date&maxResults=10"
            req = urllib.request.Request(search_url, headers={"Authorization": f"Bearer {token}"}, method="GET")
            shorts_list: List[Dict[str, Any]] = []
            with urllib.request.urlopen(req, timeout=15) as resp:
                sdata = json.loads(resp.read().decode("utf-8"))
                vid_ids = [it["id"]["videoId"] for it in (sdata.get("items") or []) if it.get("id", {}).get("videoId")]
            if vid_ids:
                vurl = f"https://www.googleapis.com/youtube/v3/videos?part=snippet,statistics,contentDetails&id={','.join(vid_ids)}"
                vreq = urllib.request.Request(vurl, headers={"Authorization": f"Bearer {token}"}, method="GET")
                with urllib.request.urlopen(vreq, timeout=15) as vresp:
                    vdata = json.loads(vresp.read().decode("utf-8"))
                    for v in (vdata.get("items") or []):
                        st = v.get("statistics") or {}
                        sn = v.get("snippet") or {}
                        shorts_list.append({
                            "video_id": v.get("id"),
                            "title": sn.get("title"),
                            "published_at": sn.get("publishedAt"),
                            "views": int(st.get("viewCount") or 0),
                            "likes": int(st.get("likeCount") or 0),
                            "comments": int(st.get("commentCount") or 0),
                        })
            return {
                "connected": True,
                "status": "CONNECTED",
                "channel_title": cred.get("title"),
                "subscribers": int(ch_stats.get("subscriberCount") or 0),
                "total_views": int(ch_stats.get("viewCount") or 0),
                "video_count": int(ch_stats.get("videoCount") or 0),
                "recent_shorts": shorts_list,
                "error": None,
            }
        except Exception as exc:
            return {
                "connected": False,
                "status": "ERROR",
                "error": str(exc),
                "recent_shorts": [],
            }

    @staticmethod
    def _normalize_hook_key(text: str) -> str:
        cleaned = re.sub(r"[^a-z0-9 ]", " ", (text or "").lower())
        return " ".join(w for w in cleaned.split() if len(w) > 2)[:80]

    def _sync_to_db(self, reels: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Persist metric snapshots and update ContentGenomeRecord rows for creative attribution."""
        attribution_summary: Dict[str, Any] = {
            "genomes_matched": 0,
            "by_layout": {},
            "by_preset": {},
            "by_creator": {},
            "by_target_duration": {},
        }
        if not reels:
            return attribution_summary
        try:
            from src.db.database import get_db_session
            from src.db.models import ContentGenomeRecord, MetricSnapshot

            now = datetime.now(timezone.utc)
            by_media_id = {str(r["media_id"]): r for r in reels if r.get("media_id")}
            by_hook = {self._normalize_hook_key(r.get("hook", "")): r for r in reels if r.get("hook")}

            with get_db_session() as session:
                for r in reels[:25]:
                    if not r.get("media_id"):
                        continue
                    session.add(
                        MetricSnapshot(
                            publish_intent_id=f"ig-{r['media_id']}",
                            platform="instagram",
                            views=int(r.get("views") or 0),
                            likes=int(r.get("likes") or 0),
                            comments=int(r.get("comments") or 0),
                            shares=int(r.get("shares") or 0),
                            avg_watch_time_ms=int(r.get("avg_watch_time_ms") or 0),
                        )
                    )

                genomes = session.query(ContentGenomeRecord).order_by(ContentGenomeRecord.created_at_utc.desc()).limit(100).all()
                for g in genomes:
                    match = None
                    if g.ig_media_id and g.ig_media_id in by_media_id:
                        match = by_media_id[g.ig_media_id]
                    elif g.hook_text:
                        hk = self._normalize_hook_key(g.hook_text)
                        match = by_hook.get(hk)
                        if match and not g.ig_media_id:
                            g.ig_media_id = str(match["media_id"])
                            g.permalink = match.get("permalink")

                    if match:
                        attribution_summary["genomes_matched"] += 1
                        g.latest_views = int(match.get("views") or 0)
                        g.latest_reach = int(match.get("reach") or 0)
                        g.latest_likes = int(match.get("likes") or 0)
                        g.latest_comments = int(match.get("comments") or 0)
                        g.latest_shares = int(match.get("shares") or 0)
                        g.latest_saves = int(match.get("saves") or 0)
                        g.avg_watch_time_ms = int(match.get("avg_watch_time_ms") or 0)
                        g.fitness_score = float(match.get("engagement_score") or 0.0)
                        g.last_insights_sync_utc = now

                    # Aggregate performance stats across known synced genomes
                    fit = float(g.fitness_score or 0.0)
                    for bucket_key, val in (
                        ("by_layout", g.layout_mode or "unknown"),
                        ("by_preset", g.subtitle_preset or "viral_gold"),
                        ("by_creator", g.creator or "unknown"),
                        ("by_target_duration", str(g.target_duration_sec or 32)),
                    ):
                        slot = attribution_summary[bucket_key].setdefault(val, {"count": 0, "total_fitness": 0.0, "avg_fitness": 0.0})
                        slot["count"] += 1
                        slot["total_fitness"] += fit
                        slot["avg_fitness"] = round(slot["total_fitness"] / slot["count"], 2)
        except Exception as exc:
            logger.debug("[INSIGHTS] DB sync note: %s", exc)
        return attribution_summary

    def conduct_full_audit(self, include_youtube: bool = True) -> Dict[str, Any]:
        """Run end-to-end IG + YouTube insights audit, attribute performance, and persist audit report."""
        account = self.get_account_overview()
        reels = self.fetch_all_owned_media_insights(limit=40)
        yt_insights = self.fetch_youtube_channel_insights() if include_youtube else {"connected": False, "status": "SKIPPED"}

        if not reels:
            audit_empty = {
                "account": account,
                "reels_analyzed": 0,
                "benchmark": {
                    "avg_likes": 0.0,
                    "avg_comments": 0.0,
                    "avg_velocity": 0.0,
                    "avg_views": 0.0,
                    "avg_reach": 0.0,
                    "avg_shares": 0.0,
                    "avg_saves": 0.0,
                    "avg_watch_time_ms": 0.0,
                    "tier1_insights_count": 0,
                },
                "top_hooks": [],
                "low_hooks": [],
                "summary": "No published reels available for audit yet.",
                "recommendations": ["Publish initial batch of high-retention GTA 6 / gaming clips to seed learning."],
                "youtube": yt_insights,
                "attribution": {"genomes_matched": 0},
                "generated_at": datetime.now(timezone.utc).isoformat(),
            }
            return audit_empty

        attribution = self._sync_to_db(reels)

        sorted_by_perf = sorted(reels, key=lambda x: (x.get("engagement_velocity", 0), x.get("engagement_score", 0)), reverse=True)
        top_performers = sorted_by_perf[:5]
        low_performers = sorted_by_perf[-5:] if len(sorted_by_perf) >= 10 else [r for r in sorted_by_perf if r.get("engagement_score", 0) <= 2.0][-5:]

        n = len(reels)
        avg_likes = sum(r.get("likes", 0) for r in reels) / n
        avg_comments = sum(r.get("comments", 0) for r in reels) / n
        avg_velocity = sum(r.get("engagement_velocity", 0) for r in reels) / n
        avg_views = sum(r.get("views", 0) for r in reels) / n
        avg_reach = sum(r.get("reach", 0) for r in reels) / n
        avg_shares = sum(r.get("shares", 0) for r in reels) / n
        avg_saves = sum(r.get("saves", 0) for r in reels) / n
        watch_samples = [r.get("avg_watch_time_ms", 0) for r in reels if r.get("avg_watch_time_ms", 0) > 0]
        avg_watch_ms = sum(watch_samples) / len(watch_samples) if watch_samples else 0.0
        tier1_count = sum(1 for r in reels if r.get("insights_source") == "meta_insights_tier1")

        with_emoji = [r for r in reels if r.get("has_emojis")]
        without_emoji = [r for r in reels if not r.get("has_emojis")]
        emoji_perf = sum(r.get("engagement_score", 0) for r in with_emoji) / max(1, len(with_emoji))
        non_emoji_perf = sum(r.get("engagement_score", 0) for r in without_emoji) / max(1, len(without_emoji))

        top_hooks = [r["hook"] for r in top_performers]
        low_hooks = [r["hook"] for r in low_performers]

        recommendations: List[str] = []
        if emoji_perf >= non_emoji_perf:
            lift = ((emoji_perf - non_emoji_perf) / max(1.0, non_emoji_perf)) * 100
            recommendations.append(f"Prioritize visual emojis in hook banners (+{lift:.1f}% engagement observed)")
        else:
            recommendations.append("Keep text clean with minimal emoji clutter for higher conversion")

        if tier1_count > 0:
            recommendations.append(
                f"Tier-1 Insights active on {tier1_count}/{n} reels (avg views={avg_views:.0f}, avg watch={avg_watch_ms/1000.0:.1f}s)"
            )
        else:
            recommendations.append("Tier-1 Reel Insights pending token permission sync; driving optimization from engagement & retention")

        if avg_likes < 10.0:
            recommendations.append("Low likes/reach signal: tighten cuts to 24-28s, enforce pattern-interrupt hooks, ban repetitive copy")
        recommendations.append("Couple opening 2.0s hook directly with kinetic word-pop captions + follow-driver CTA")

        audit_result = {
            "account": account,
            "reels_analyzed": n,
            "benchmark": {
                "avg_likes": round(avg_likes, 1),
                "avg_comments": round(avg_comments, 1),
                "avg_velocity": round(avg_velocity, 2),
                "avg_views": round(avg_views, 1),
                "avg_reach": round(avg_reach, 1),
                "avg_shares": round(avg_shares, 2),
                "avg_saves": round(avg_saves, 2),
                "avg_watch_time_ms": round(avg_watch_ms, 1),
                "tier1_insights_count": tier1_count,
            },
            "top_hooks": top_hooks,
            "low_hooks": low_hooks,
            "recommendations": recommendations,
            "youtube": yt_insights,
            "attribution": attribution,
            "generated_at": datetime.now(timezone.utc).isoformat(),
        }

        try:
            cache_file = Path("data/owned_insights_audit.json")
            cache_file.parent.mkdir(parents=True, exist_ok=True)
            cache_file.write_text(json.dumps(audit_result, indent=2), encoding="utf-8")
        except Exception:
            pass

        return audit_result


unified_insights_engine = UnifiedInsightsEngine()
