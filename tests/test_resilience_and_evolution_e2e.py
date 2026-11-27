"""
Comprehensive Verification Tests for 100% Crash-Proof, Leak-Proof,
Self-Healing & Self-Learning Autonomous Pipeline Components.
"""

from __future__ import annotations

import io
import json
import sqlite3
import subprocess
import sys
import urllib.error
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from src.analytics.evolutionary_brain import EvolutionaryBrain
from src.analytics.niche_competitor_scout import NicheCompetitorScout
from src.analytics.unified_insights import UnifiedInsightsEngine
from src.core.safe_subprocess import ProcessMutex, resolve_binary, run_safe
from src.db.models import ContentGenomeRecord
from src.publishing.media_host import (
    DEFAULT_PUBLIC_URL,
    resolve_public_base_url,
    upload_video_with_failover,
    verify_public_video_url,
)
from src.publishing.publishers import (
    InstagramPublisher,
    PublishingError,
    TokenInvalidError,
    YouTubePublisher,
)
from src.supervisor.resilient_watchdog import ResilientWatchdog


def test_resolve_public_base_url_rejects_retired_domain(monkeypatch):
    monkeypatch.setenv("PRODUCTION_URL", "https://vice-desk-intelligence-production.up.railway.app")
    monkeypatch.delenv("PUBLIC_HOST", raising=False)
    monkeypatch.delenv("PUBLIC_URL", raising=False)
    monkeypatch.delenv("RAILWAY_STATIC_URL", raising=False)
    monkeypatch.delenv("RAILWAY_PUBLIC_DOMAIN", raising=False)
    assert resolve_public_base_url() == DEFAULT_PUBLIC_URL

    monkeypatch.setenv("PUBLIC_HOST", "vice-desk-247-production.up.railway.app")
    assert resolve_public_base_url() == "https://vice-desk-247-production.up.railway.app"


def test_verify_public_video_url_rejects_html_and_accepts_mp4(monkeypatch):
    class FakeResp:
        def __init__(self, status_code, headers, body=b""):
            self.status_code = status_code
            self.headers = headers
            self._body = body

        def iter_content(self, chunk_size=1024):
            yield self._body

        def close(self):
            pass

    monkeypatch.setattr(
        "src.publishing.media_host.requests.head",
        lambda *a, **kw: FakeResp(200, {"Content-Type": "text/html; charset=utf-8"}),
    )
    monkeypatch.setattr(
        "src.publishing.media_host.requests.get",
        lambda *a, **kw: FakeResp(200, {"Content-Type": "text/html"}, b"<!DOCTYPE html>404"),
    )
    assert verify_public_video_url("https://example.com/bad.mp4") is False

    monkeypatch.setattr(
        "src.publishing.media_host.requests.head",
        lambda *a, **kw: FakeResp(200, {"Content-Type": "video/mp4", "Content-Length": "4500000"}),
    )
    assert verify_public_video_url("https://example.com/good.mp4") is True


def test_upload_video_with_failover(tmp_path, monkeypatch):
    vid = tmp_path / "sample.mp4"
    vid.write_bytes(b"\x00\x00\x00\x18ftypmp42" + b"A" * 20000)

    monkeypatch.setattr("src.publishing.media_host._upload_to_railway", lambda *a, **kw: None)
    monkeypatch.setattr("src.publishing.media_host._upload_to_uguu", lambda *a, **kw: "https://a.uguu.se/dead.mp4")
    monkeypatch.setattr("src.publishing.media_host._upload_to_tmpfiles", lambda *a, **kw: "https://tmpfiles.org/dl/123/ok.mp4")
    monkeypatch.setattr("src.publishing.media_host.verify_public_video_url", lambda url: "tmpfiles" in url)

    res = upload_video_with_failover(vid, prefer_railway=True, verify=True)
    assert res == "https://tmpfiles.org/dl/123/ok.mp4"


def test_youtube_publisher_surfaces_invalid_grant(monkeypatch):
    monkeypatch.setenv("YOUTUBE_REFRESH_TOKEN", "bad_refresh")
    monkeypatch.setenv("GOOGLE_CLIENT_ID", "cid")
    monkeypatch.setenv("GOOGLE_CLIENT_SECRET", "csec")
    monkeypatch.setenv("YOUTUBE_ACCESS_TOKEN", "stale_tok")

    def fake_urlopen(req, timeout=15):
        raise urllib.error.HTTPError(
            req.full_url,
            400,
            "Bad Request",
            hdrs=None,
            fp=io.BytesIO(b'{"error": "invalid_grant", "error_description": "Token has been expired or revoked."}'),
        )

    monkeypatch.setattr("urllib.request.urlopen", fake_urlopen)
    yt = YouTubePublisher()
    tok = yt.refresh_access_token_if_needed()
    assert tok == ""
    assert yt.token_invalid is True
    assert "invalid_grant" in (yt.last_auth_error or "")

    with pytest.raises(TokenInvalidError):
        yt.upload_short("nonexistent.mp4", "Test", "Desc")


def test_instagram_publisher_transient_retry_and_url_gate(monkeypatch):
    ig = InstagramPublisher(access_token="tok_live", account_id="17841467596649798", dry_run=False)
    calls = {"n": 0}

    class OkResp:
        def __init__(self, payload):
            self._payload = payload

        def read(self):
            return json.dumps(self._payload).encode("utf-8")

        def __enter__(self):
            return self

        def __exit__(self, *a):
            pass

    def fake_urlopen(req, timeout=30):
        calls["n"] += 1
        if calls["n"] == 1:
            raise urllib.error.HTTPError(
                req.full_url,
                500,
                "Server Error",
                hdrs=None,
                fp=io.BytesIO(b'{"error": {"message": "Temp", "code": 2, "is_transient": true}}'),
            )
        return OkResp({"data": [{"quota_usage": 2, "config": {"quota_total": 50}}]})

    monkeypatch.setattr("urllib.request.urlopen", fake_urlopen)
    monkeypatch.setattr("time.sleep", lambda *_: None)
    quota = ig.check_publishing_limit()
    assert quota["headroom"] == 48
    assert calls["n"] == 2

    # Pre-handoff URL reachability guard prevents Error 2207076
    monkeypatch.setattr("src.publishing.media_host.verify_public_video_url", lambda url: False)
    with pytest.raises(PublishingError):
        ig.create_reel_container("https://dead.example.com/bad.mp4", "cap", "17841467596649798", verify_url=True)


def test_niche_competitor_scout_strict_filtering(tmp_path):
    assert NicheCompetitorScout.is_strictly_gaming_niche("GTA 6 Vice City Police Chase Techno Gamerz") is True
    assert NicheCompetitorScout.is_strictly_gaming_niche("Best skincare routine and makeup haul") is False
    assert NicheCompetitorScout.is_strictly_gaming_niche("Crypto coin recipe for breakfast") is False

    scout = NicheCompetitorScout(cache_path=tmp_path / "intel.json")
    formula = scout.generate_viral_formula(
        creator="CarryisLive",
        hotspot_name="Police Chase",
        lang="hi",
        banned_phrases=["miss mat karo"],
    )
    assert "hritiksingh_8" in formula["caption"]
    assert "CarryisLive" in formula["caption"]
    assert "MISS MAT KARO" not in formula["hook"]
    assert ("GTA 6" in formula["hook"] or "CARRYISLIVE" in formula["hook"] or "ROCKSTAR" in formula["hook"])


def test_unified_insights_tier1_and_genome_attribution(db_session, monkeypatch, tmp_path):
    rec = ContentGenomeRecord(
        ig_media_id="999001",
        creator="Techno Gamerz",
        category="GTA_GAMEPLAY",
        headline="Techno Gamerz Vice City Chase",
        hook_text="TECHNO GAMERZ VICE CITY CHASE!",
        hook_archetype="shock_action",
        layout_mode="split",
        subtitle_preset="yellow_pop",
        target_duration_sec=26,
        actual_duration_sec=26.2,
        words_count=45,
        caption_length=180,
        hashtag_count=8,
        has_question_cta=True,
        has_follow_cta=True,
        published_hour_utc=12,
        generation=2,
    )
    db_session.add(rec)
    db_session.commit()

    engine = UnifiedInsightsEngine(ig_token="sys_tok", ig_account_id="17841467596649798")

    def fake_ig_get(path, params=None, timeout=12):
        if path == "17841467596649798":
            return {"id": "17841467596649798", "username": "hritiksingh_8", "followers_count": 42, "media_count": 315}
        if path == "17841467596649798/insights":
            return {"data": [{"name": "reach", "values": [{"value": 1500}]}]}
        if path == "17841467596649798/media":
            return {
                "data": [
                    {
                        "id": "999001",
                        "caption": "TECHNO GAMERZ VICE CITY CHASE!\n\nFollow @hritiksingh_8 #GTA6",
                        "media_type": "VIDEO",
                        "media_product_type": "REELS",
                        "like_count": 30,
                        "comments_count": 5,
                        "timestamp": datetime.now(timezone.utc).isoformat(),
                        "permalink": "https://instagram.com/reel/abc/",
                    }
                ]
            }
        if path == "999001/insights":
            return {
                "data": [
                    {"name": "views", "values": [{"value": 2400}]},
                    {"name": "reach", "values": [{"value": 2100}]},
                    {"name": "shares", "values": [{"value": 8}]},
                    {"name": "saved", "values": [{"value": 12}]},
                    {"name": "ig_reels_avg_watch_time", "values": [{"value": 21000}]},
                ]
            }
        return {}

    monkeypatch.setattr(engine, "_ig_get", fake_ig_get)
    monkeypatch.chdir(tmp_path)
    audit = engine.conduct_full_audit(include_youtube=False)

    assert audit["account"]["insights_enabled"] is True
    assert audit["account"]["followers_count"] == 42
    assert audit["benchmark"]["tier1_insights_count"] == 1
    assert audit["benchmark"]["avg_views"] == 2400.0
    assert audit["benchmark"]["avg_shares"] == 8.0
    assert audit["benchmark"]["avg_saves"] == 12.0


def test_cross_repo_live_insaan_dedup():
    from scripts.autonomous_feeder import is_already_on_instagram

    class MockIG:
        def get_recent_reels(self, limit=60):
            return [
                {
                    "id": "45794300741",
                    "caption": "LIVE INSAAN GTA 6 FIRST REACTION \U0001f6d1\U0001f92f\n\nNischay bhai saw Vice City!\n#GTA6",
                }
            ]

    assert (
        is_already_on_instagram(
            MockIG(),
            hook="LIVE INSAAN GTA 6 FIRST REACTION 🛑🤯",
            headline="Live Insaan Shocked Seeing Next-Gen Vice City Graphics",
            creator="Live Insaan",
        )
        is True
    )
    assert (
        is_already_on_instagram(
            MockIG(),
            hook="IShowSpeed AIRPORT JET STUNT! 🚨",
            headline="IShowSpeed Hijacks Fighter Jet In Vice City Airport",
            creator="IShowSpeed",
        )
        is False
    )


def test_resilient_watchdog_recovers_first_time_events_and_jobs(tmp_path, monkeypatch):
    db_file = tmp_path / "platform.db"
    conn = sqlite3.connect(str(db_file))
    conn.execute("CREATE TABLE first_time_events (id TEXT PRIMARY KEY, status TEXT, updated_at_utc TEXT);")
    conn.execute(
        "INSERT INTO first_time_events (id, status, updated_at_utc) VALUES ('ev-1', 'PROCESSING', datetime('now', '-45 minutes'));"
    )
    conn.execute("CREATE TABLE jobs (id TEXT PRIMARY KEY, status TEXT, lease_owner TEXT, lease_expires_at TEXT);")
    conn.execute(
        "INSERT INTO jobs (id, status, lease_owner, lease_expires_at) VALUES ('j-1', 'RUNNING', 'w1', datetime('now', '-10 minutes'));"
    )
    conn.commit()
    conn.close()

    monkeypatch.setattr("src.supervisor.resilient_watchdog.DB_FILE", db_file)
    recovered = ResilientWatchdog().recover_expired_leases()
    assert recovered == 2

    conn2 = sqlite3.connect(str(db_file))
    assert conn2.execute("SELECT status FROM first_time_events WHERE id='ev-1'").fetchone()[0] == "SCHEDULED"
    assert conn2.execute("SELECT status FROM jobs WHERE id='j-1'").fetchone()[0] == "QUEUED"
    conn2.close()


def test_process_mutex_prevents_duplicate_instances(tmp_path):
    lock_file = tmp_path / "daemon.lock"
    m1 = ProcessMutex(lock_file)
    m2 = ProcessMutex(lock_file)
    assert m1.acquire() is True
    assert m2.acquire() is False
    m1.release()
    assert m2.acquire() is True
    m2.release()


def test_run_safe_timeout_kills_process():
    cmd = ["powershell", "-Command", "Start-Sleep -Seconds 10"] if sys.platform == "win32" else ["sleep", "10"]
    with pytest.raises((TimeoutError, subprocess.TimeoutExpired)):
        run_safe(cmd, timeout_sec=0.8, raise_on_timeout=True)
    assert resolve_binary("python") != ""
