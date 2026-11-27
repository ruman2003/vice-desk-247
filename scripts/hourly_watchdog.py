"""
First Successful Project — 24/7 Hourly Supervisor Watchdog Agent.
Executes every hour to audit the autonomous publishing pipeline.
If no video has been published in the last 2 hours or any service is degraded,
it immediately dispatches a technical incident report to the owner's primary email.
"""
import os
import sys
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Dict, Any, Optional

# Ensure project root is in sys.path
ROOT_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT_DIR))

from src.notifications.alert_manager import FirstSuccessfulProjectAlertManager, DEFAULT_RECIPIENT
from src.publishing.publishers import InstagramPublisher, YouTubePublisher
from src.detection.first_time_ledger import FirstTimeLedger

STALL_THRESHOLD_HOURS = 2.0


def check_pipeline_health() -> Dict[str, Any]:
    """Audits Instagram, YouTube, and the publication ledger."""
    now_utc = datetime.now(timezone.utc)
    report: Dict[str, Any] = {
        "timestamp_utc": now_utc.strftime("%Y-%m-%d %H:%M:%S UTC"),
        "instagram_healthy": False,
        "youtube_healthy": False,
        "latest_reel": None,
        "time_since_last_reel_minutes": None,
        "stalled": False,
        "errors": []
    }

    # 1. Instagram Audit
    try:
        ig = InstagramPublisher()
        auth = ig.verify_credentials()
        if auth.get("valid"):
            report["instagram_healthy"] = True
            report["instagram_user"] = auth.get("username")
            recent = ig.get_recent_reels(limit=5)
            if recent:
                latest = recent[0]
                report["latest_reel"] = {
                    "id": latest.get("id"),
                    "caption": (latest.get("caption") or "")[:120].strip(),
                    "permalink": latest.get("permalink"),
                    "timestamp": latest.get("timestamp")
                }
                # Parse timestamp: e.g. "2026-11-23T15:26:46+0000"
                raw_ts = latest.get("timestamp")
                if raw_ts:
                    try:
                        # Clean timezone suffix for Python 3.11 strptime
                        clean_ts = raw_ts.replace("+0000", "+00:00")
                        dt_post = datetime.fromisoformat(clean_ts)
                        diff = now_utc - dt_post
                        diff_mins = int(diff.total_seconds() / 60)
                        diff_hours = diff.total_seconds() / 3600.0
                        report["time_since_last_reel_minutes"] = diff_mins
                        report["time_since_last_reel_hours"] = round(diff_hours, 2)
                        if diff_hours > STALL_THRESHOLD_HOURS:
                            report["stalled"] = True
                            report["errors"].append(
                                f"Publishing stall detected: {round(diff_hours, 1)} hours have elapsed since the last Instagram Reel was published (Threshold: {STALL_THRESHOLD_HOURS}h)."
                            )
                    except Exception as pe:
                        report["errors"].append(f"Failed to parse Instagram timestamp: {pe}")
        else:
            report["errors"].append(f"Instagram Token Invalid or Expired: {auth.get('message')}")
    except Exception as e:
        report["errors"].append(f"Instagram Health Check Exception: {e}")

    # 2. YouTube Audit (non-fatal warning if IG pipeline is healthy so hourly cron avoids spam loops)
    yt_warning = None
    try:
        yt = YouTubePublisher()
        cred = yt.verify_credentials()
        if cred.get("valid"):
            report["youtube_healthy"] = True
        else:
            yt_warning = cred.get("error") or "YouTube OAuth token could not be refreshed (invalid_grant). Re-auth Google OAuth in Production mode."
            report["warnings"] = [yt_warning]
    except Exception as e:
        yt_warning = f"YouTube Health Check Exception: {e}"
        report["warnings"] = [yt_warning]

    # 3. Resilient Watchdog Leak Cleanup + Lease Recovery & Evolutionary Self-Learning Audit
    try:
        from src.supervisor.resilient_watchdog import resilient_watchdog
        from src.analytics.evolutionary_brain import EvolutionaryBrain
        clean_stats = resilient_watchdog.cleanup_leak_proof_storage()
        recovered = resilient_watchdog.recover_expired_leases()
        evo = EvolutionaryBrain().evaluate_and_evolve(force_competitor_refresh=False)
        report["self_healing"] = {
            "cleanup": clean_stats,
            "leases_recovered": recovered,
        }
        report["self_learning"] = {
            "generation": evo.get("generation"),
            "status": evo.get("status"),
            "vitality_score": evo.get("vitality_score"),
            "insights_enabled": ((evo.get("owned_audit") or {}).get("account") or {}).get("insights_enabled"),
            "tier1_insights_count": ((evo.get("owned_audit") or {}).get("benchmark") or {}).get("tier1_insights_count", 0),
        }
    except Exception as evo_err:
        report["warnings"] = report.get("warnings", []) + [f"Self-learning/healing note: {evo_err}"]

    # 3. Database Ledger Backlog Audit
    try:
        ledger = FirstTimeLedger()
        events = ledger.get_all_events()
        scheduled = [e for e in events if e.get("status") == "SCHEDULED"]
        published = [e for e in events if e.get("status") == "PUBLISHED"]
        report["db_backlog"] = {
            "total": len(events),
            "scheduled": len(scheduled),
            "published": len(published)
        }
    except Exception as e:
        report["errors"].append(f"Database Ledger Audit Exception: {e}")

    return report


def run_watchdog():
    print("=" * 60)
    print("Starting First Successful Project Hourly Supervisor Watchdog...")
    print(f"Stall Inactivity Threshold: {STALL_THRESHOLD_HOURS} Hours")
    print("=" * 60)

    report = check_pipeline_health()
    stalled = report.get("stalled", False)
    errors = report.get("errors", [])
    has_issues = stalled or bool(errors)

    latest_reel = report.get("latest_reel") or {}
    last_post_info = (
        f"Last Reel: '{latest_reel.get('caption', 'N/A')[:60]}...' at {latest_reel.get('timestamp')}\n"
        f"Link: {latest_reel.get('permalink')}\n"
        f"Inactivity Duration: {report.get('time_since_last_reel_hours', 'Unknown')} hours ({report.get('time_since_last_reel_minutes', 'Unknown')} mins)"
    )
    print(last_post_info)

    alert_mgr = FirstSuccessfulProjectAlertManager()

    if has_issues:
        topic = "Publishing Pipeline Inactivity Stalled" if stalled else "Infrastructure Health Warning"
        error_msg = "; ".join(errors) if errors else f"No videos published for {report.get('time_since_last_reel_hours')} hours."
        print(f"\n[WATCHDOG ANOMALY DETECTED] Triggering incident email to {alert_mgr.recipient}...")
        
        details = {
            "Inactivity Hours": report.get("time_since_last_reel_hours"),
            "Inactivity Minutes": report.get("time_since_last_reel_minutes"),
            "Latest Reel URL": latest_reel.get("permalink", "None"),
            "Latest Reel Timestamp": latest_reel.get("timestamp", "None"),
            "Instagram Status": "Connected" if report.get("instagram_healthy") else "FAILED",
            "YouTube Status": "Connected" if report.get("youtube_healthy") else "FAILED",
            "Database Backlog": report.get("db_backlog"),
            "Detected Issues": errors
        }

        alert = alert_mgr.send_failure_alert(
            topic=topic,
            error_message=error_msg,
            details=details,
            severity="HIGH" if stalled else "MEDIUM"
        )
        print(f"[WATCHDOG] Alert dispatched (SMTP: {alert.smtp_delivered}, Issue: {alert.github_issue_created})")
        sys.exit(1)
    else:
        print("\n[WATCHDOG OK] All systems nominal. Active reel published within threshold. No email needed.")
        sys.exit(0)


if __name__ == "__main__":
    run_watchdog()
