"""
End-to-End Self-Healing, Self-Learning, Insights & Competitor Audit CLI.

Verifies and executes:
1. Meta Graph API System User / Access Token permission probe (Basic, Content Publish, Insights, Expiration).
2. YouTube Data API v3 OAuth credential check (surfacing invalid_grant cleanly without failing offline).
3. Live Unified Owned Insights Audit (`@hritiksingh_8` account + per-reel Views, Reach, Likes, Comments, Shares, Saves, Watch Time).
4. Strictly-in-field Competitor Scout live refresh (`business_discovery` + quota-free `yt-dlp` GTA 6 Shorts).
5. Closed-loop Evolutionary Brain Survival Cycle (Hypothesis + Canary + Mutations + Report Generation).
6. Resilient Watchdog storage leak cleanup + SQLite/SQL lease recovery.

Outputs verification artifacts to `data/self_audit_report.json` and `data/self_audit_report.md`.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT_DIR))

# Load local .env without overriding explicitly injected cloud env vars
env_file = ROOT_DIR / ".env"
if env_file.exists():
    for line in env_file.read_text(encoding="utf-8").splitlines():
        if "=" in line and not line.startswith("#"):
            k, _, v = line.partition("=")
            key = k.strip()
            if key and key not in os.environ:
                os.environ[key] = v.strip().strip('"')

from src.analytics.evolutionary_brain import EvolutionaryBrain
from src.publishing.media_host import is_railway_host_healthy, resolve_public_base_url
from src.publishing.publishers import InstagramPublisher, YouTubePublisher
from src.supervisor.resilient_watchdog import resilient_watchdog


def run_self_learning_audit(refresh_competitors: bool = True) -> dict:
    ig_pub = InstagramPublisher()
    yt_pub = YouTubePublisher()

    token_probe = ig_pub.verify_token_permissions()
    yt_probe = yt_pub.verify_credentials()
    public_url = resolve_public_base_url()
    railway_healthy = is_railway_host_healthy(public_url)

    leak_cleanup = resilient_watchdog.cleanup_leak_proof_storage()
    leases_recovered = resilient_watchdog.recover_expired_leases()

    brain = EvolutionaryBrain()
    evo_result = brain.evaluate_and_evolve(force_competitor_refresh=refresh_competitors)

    full_summary = {
        "instagram_token_probe": token_probe,
        "youtube_oauth_probe": yt_probe,
        "railway_host": {"url": public_url, "healthy": railway_healthy},
        "self_healing": {
            "leak_cleanup": leak_cleanup,
            "leases_recovered": leases_recovered,
        },
        "self_learning": {
            "generation": evo_result.get("generation"),
            "status": evo_result.get("status"),
            "vitality_score": evo_result.get("vitality_score"),
            "mutations_applied": evo_result.get("mutations_applied"),
            "active_strategy": evo_result.get("active_strategy"),
            "owned_benchmark": (evo_result.get("owned_audit") or {}).get("benchmark"),
            "account_overview": (evo_result.get("owned_audit") or {}).get("account"),
            "top_hooks": (evo_result.get("owned_audit") or {}).get("top_hooks"),
            "competitor_mode": (evo_result.get("competitor_intel") or {}).get("source_mode"),
            "competitor_samples": (evo_result.get("competitor_intel") or {}).get("live_samples_analyzed", 0),
        },
    }

    report_path = ROOT_DIR / "data" / "full_verification_status.json"
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(full_summary, indent=2), encoding="utf-8")
    return full_summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="ViceDesk Self-Healing & Self-Learning Audit")
    parser.add_argument("--no-refresh-competitors", action="store_true", help="Skip live yt-dlp/business_discovery scraping")
    args = parser.parse_args()

    res = run_self_learning_audit(refresh_competitors=not args.no_refresh_competitors)
    print(json.dumps(res, indent=2))
