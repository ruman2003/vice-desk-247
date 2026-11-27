"""
Comprehensive Verification Test Suite for 100% Self-Healing & Self-Learning Engine.
Tests:
1. Unified Instagram & YouTube Multi-Tier Insights Engine (Tier 1 vs Tier 2 Fallbacks)
2. Niche Competitor Intelligence Scout (Formulas, Pacing, Hooks, CTAs)
3. Evolutionary Brain Survival Cycle (Vitality Scoring, Critical Hunger Mutations)
4. Resilient Watchdog Hang Killer (Process Tree Termination)
5. Leak-Proof Storage Janitor (High-Water Mark FIFO Cleanup)
6. Database Lock Immunity & Lease Deadlock Recovery
7. Dynamic Public CDN URL Resolution
8. FastAPI Analytics & Watchdog REST Endpoints
"""
import os
import sys
import time
import json
import sqlite3
import pytest
from pathlib import Path
from fastapi.testclient import TestClient

from src.analytics.unified_insights import UnifiedInsightsEngine
from src.analytics.niche_competitor_scout import NicheCompetitorScout
from src.analytics.evolutionary_brain import EvolutionaryBrain
from src.supervisor.resilient_watchdog import ResilientWatchdog
from src.server.app import app


# ─────────────────────────────────────────────────────────────────────────────
# 1. Multi-Tier Insights Engine Tests
# ─────────────────────────────────────────────────────────────────────────────

def test_unified_insights_audit_dual_tier(monkeypatch, tmp_path):
    """Verifies that UnifiedInsightsEngine operates without crashing and falls back gracefully."""
    engine = UnifiedInsightsEngine(ig_token="dummy_token", ig_account_id="17841467596649798")

    # Mock media list response
    fake_media = [
        {
            "id": "18084586898356404",
            "caption": "GTA 6 POLICE ESCAPE WAS INSANE! 😱🔥\n\nFollow @hritiksingh_8 for daily clips!\n\n#GTA6",
            "media_type": "VIDEO",
            "like_count": 25,
            "comments_count": 4,
            "timestamp": "2026-11-25T10:00:00Z",
            "permalink": "https://instagram.com/reel/xyz123",
        },
        {
            "id": "18084586898356405",
            "caption": "Short test caption without emojis",
            "media_type": "VIDEO",
            "like_count": 2,
            "comments_count": 0,
            "timestamp": "2026-11-24T10:00:00Z",
            "permalink": "https://instagram.com/reel/xyz124",
        },
    ]

    monkeypatch.setattr(engine, "fetch_all_owned_media_insights", lambda limit=50: [
        {
            "media_id": m["id"],
            "permalink": m["permalink"],
            "media_type": m["media_type"],
            "caption": m["caption"],
            "hook": m["caption"].split("\n")[0],
            "likes": m["like_count"],
            "comments": m["comments_count"],
            "engagement_score": (m["like_count"] * 2) + (m["comments_count"] * 5),
            "engagement_velocity": 2.5,
            "age_hours": 24.0,
            "has_emojis": "😱" in m["caption"],
            "hashtag_count": 1,
            "insights_source": "public_engagement",
        }
        for m in fake_media
    ])
    monkeypatch.setattr(engine, "get_account_overview", lambda: {
        "status": "SUCCESS",
        "username": "hritiksingh_8",
        "followers_count": 100,
        "media_count": 315,
    })

    audit = engine.conduct_full_audit()

    assert audit["reels_analyzed"] == 2
    assert audit["account"]["username"] == "hritiksingh_8"
    assert audit["benchmark"]["avg_likes"] == 13.5
    assert len(audit["top_hooks"]) > 0
    assert "GTA 6 POLICE ESCAPE WAS INSANE! 😱🔥" in audit["top_hooks"][0]
    assert len(audit["recommendations"]) > 0


# ─────────────────────────────────────────────────────────────────────────────
# 2. Niche Competitor Scout Tests
# ─────────────────────────────────────────────────────────────────────────────

def test_niche_competitor_scout_rules():
    """Verifies that competitor intelligence enforces proven gaming niche parameters."""
    scout = NicheCompetitorScout()
    patterns = scout.scout_niche_patterns()

    assert patterns["target_niche"] == "GTA 6 & High-Intensity Battle Royale Gaming"
    assert patterns["creators_monitored"] >= 5
    assert 20 <= patterns["optimal_duration_sec"] <= 45
    assert patterns["pacing_rules"]["hook_first_cut_max_sec"] <= 2.0
    assert len(patterns["top_converting_ctas"]) >= 3
    assert "#GTA6" in patterns["optimal_hashtag_matrix"]

    formula_hi = scout.generate_viral_formula(creator="CarryisLive", hotspot_name="Strip Club Escape", lang="hi")
    assert "CARRYISLIVE" in formula_hi["hook"]
    assert "hritiksingh_8" in formula_hi["caption"]

    formula_en = scout.generate_viral_formula(creator="IShowSpeed", hotspot_name="Airport Jet Stunt", lang="en")
    assert "ISHOWSPEED" in formula_en["hook"]
    assert "hritiksingh_8" in formula_en["caption"]


# ─────────────────────────────────────────────────────────────────────────────
# 3. Evolutionary Brain Survival Cycle Tests
# ─────────────────────────────────────────────────────────────────────────────

def test_evolutionary_brain_survival_adaptation(monkeypatch, tmp_path):
    """Verifies that low vitality triggers survival mutations to gain followers."""
    brain = EvolutionaryBrain()

    # Case A: High Vitality -> STABLE or SURGING
    mock_high_audit = {
        "reels_analyzed": 20,
        "benchmark": {"avg_velocity": 6.5, "avg_likes": 80.0, "avg_comments": 15.0},
    }
    v_high = brain.compute_vitality_score(mock_high_audit)
    assert v_high >= 80.0

    # Case B: Low Vitality -> CRITICAL_HUNGER triggers aggressive mutations
    mock_low_audit = {
        "reels_analyzed": 5,
        "benchmark": {"avg_velocity": 0.1, "avg_likes": 0.0, "avg_comments": 0.0},
    }
    v_low = brain.compute_vitality_score(mock_low_audit)
    assert v_low < 50.0

    monkeypatch.setattr(brain.insights, "conduct_full_audit", lambda: mock_low_audit)
    result = brain.evaluate_and_evolve()

    assert result["status"] == "CRITICAL_HUNGER"
    assert result["active_strategy"]["target_duration_sec"] == 26
    assert result["active_strategy"]["subtitle_style"]["highlight_color"] == "&H0000FFFF"  # Yellow
    assert "Follow @hritiksingh_8" in result["active_strategy"]["primary_cta"]
    assert len(result["mutations_applied"]) >= 3


# ─────────────────────────────────────────────────────────────────────────────
# 4. Resilient Watchdog Hang Killer Tests
# ─────────────────────────────────────────────────────────────────────────────

def test_resilient_watchdog_hang_killer():
    """Verifies that hung subprocesses are cleanly killed without lingering."""
    watchdog = ResilientWatchdog()

    # Sleep command that takes 10s, but with timeout of 1s
    if sys.platform == "win32":
        cmd = ["powershell", "-Command", "Start-Sleep -Seconds 10"]
    else:
        cmd = ["sleep", "10"]

    start = time.time()
    with pytest.raises(TimeoutError) as exc_info:
        watchdog.run_command_with_killtree(cmd, timeout_sec=1.0)
    elapsed = time.time() - start

    assert elapsed < 4.0
    assert "timed out" in str(exc_info.value)


# ─────────────────────────────────────────────────────────────────────────────
# 5. Leak-Proof Storage Janitor Tests
# ─────────────────────────────────────────────────────────────────────────────

def test_resilient_watchdog_leak_proof_janitor(tmp_path, monkeypatch):
    """Verifies that orphaned and oversized files are pruned under high-watermark ceiling."""
    watchdog = ResilientWatchdog(max_storage_mb=0.005, file_max_age_sec=1.0)  # Ceiling = 5KB, age = 1s

    temp_dir = tmp_path / "temp"
    temp_dir.mkdir(parents=True)

    f1 = temp_dir / "old_slice.mp4"
    f1.write_bytes(b"A" * 3000)

    f2 = temp_dir / "recent_slice.mp4"
    f2.write_bytes(b"B" * 4000)

    # Artificially age f1
    old_time = time.time() - 100
    os.utime(str(f1), (old_time, old_time))

    # Mock target directories to use tmp_path
    monkeypatch.setattr(
        "src.supervisor.resilient_watchdog.DATA_DIR",
        tmp_path,
    )

    clean_res = watchdog.cleanup_leak_proof_storage()

    assert clean_res["deleted_files_count"] >= 1
    assert clean_res["reclaimed_mb"] > 0


# ─────────────────────────────────────────────────────────────────────────────
# 6. Database Lock Immunity & Lease Recovery Tests
# ─────────────────────────────────────────────────────────────────────────────

def test_resilient_watchdog_lease_recovery(tmp_path, monkeypatch):
    """Verifies that expired IN_PROGRESS leases are automatically recovered back to PENDING."""
    db_file = tmp_path / "platform.db"
    conn = sqlite3.connect(str(db_file))
    conn.execute(
        """
        CREATE TABLE event_revisions (
            id TEXT PRIMARY KEY,
            status TEXT
        );
        """
    )
    conn.execute("INSERT INTO event_revisions (id, status) VALUES ('rev-1', 'IN_PROGRESS');")
    conn.execute("INSERT INTO event_revisions (id, status) VALUES ('rev-2', 'COMPLETED');")
    conn.commit()
    conn.close()

    monkeypatch.setattr("src.supervisor.resilient_watchdog.DB_FILE", db_file)

    watchdog = ResilientWatchdog()
    recovered = watchdog.recover_expired_leases()

    assert recovered == 1

    # Verify status in database
    conn2 = sqlite3.connect(str(db_file))
    cursor = conn2.cursor()
    cursor.execute("SELECT status FROM event_revisions WHERE id='rev-1';")
    assert cursor.fetchone()[0] == "PENDING"
    cursor.execute("SELECT status FROM event_revisions WHERE id='rev-2';")
    assert cursor.fetchone()[0] == "COMPLETED"
    conn2.close()


# ─────────────────────────────────────────────────────────────────────────────
# 7. Dynamic Public CDN URL Resolution Tests
# ─────────────────────────────────────────────────────────────────────────────

def test_dynamic_public_video_url_resolution(tmp_path, monkeypatch):
    """Verifies that get_verified_public_video_url uses Cloudflare tunnel when available."""
    pub_file = tmp_path / "public_url.txt"
    pub_file.write_text("https://test-live-edge.trycloudflare.com\n", encoding="utf-8")

    monkeypatch.setattr("src.supervisor.resilient_watchdog.PUBLIC_URL_FILE", pub_file)

    url = ResilientWatchdog.get_verified_public_video_url("render-test123.mp4")
    assert url == "https://test-live-edge.trycloudflare.com/media/render-test123.mp4"


# ─────────────────────────────────────────────────────────────────────────────
# 8. REST Endpoints Tests
# ─────────────────────────────────────────────────────────────────────────────

def test_api_analytics_and_watchdog_endpoints():
    """Verifies all new FastAPI endpoints respond with valid JSON."""
    client = TestClient(app)

    # 1. Competitor patterns endpoint
    resp_comp = client.get("/api/analytics/competitors")
    assert resp_comp.status_code == 200
    assert resp_comp.json()["target_niche"] == "GTA 6 & High-Intensity Battle Royale Gaming"

    # 2. Evolutionary strategy endpoint
    resp_strat = client.get("/api/analytics/evolutionary_strategy")
    assert resp_strat.status_code == 200
    assert "vitality_score" in resp_strat.json()
    assert "target_duration_sec" in resp_strat.json()

    # 3. Trigger evolution cycle endpoint
    resp_evolve = client.post("/api/analytics/evolve")
    assert resp_evolve.status_code == 200
    assert "vitality_score" in resp_evolve.json()

    # 4. Trigger watchdog cleanup endpoint
    resp_clean = client.post("/api/watchdog/cleanup")
    assert resp_clean.status_code == 200
    assert resp_clean.json()["status"] == "SUCCESS"
