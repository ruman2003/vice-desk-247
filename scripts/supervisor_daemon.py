"""
First Successful Project — 24/7 Self-Healing Supervisor Master Daemon.
Monitors the autonomous feeder pipeline continuously:
1. Keeps the autonomous feeder process alive 24/7 (auto-restarts on any crash/exit).
2. Audits Instagram every 15 minutes to guarantee reels are being published.
3. Automatically triggers high-priority email alerts to the owner if publishing stalls > 90 minutes.
4. Auto-replenishes the database ledger via YouTubeScavenger whenever the backlog falls below 10 events.
5. Performs automated disk and Supabase storage garbage collection to guarantee 10-15+ days stability.
"""
import sys
import os
import time
import json
import logging
import subprocess
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Dict, Any, Optional

ROOT_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT_DIR))

# Load .env
env_file = ROOT_DIR / ".env"
if env_file.exists():
    for line in env_file.read_text(encoding="utf-8").splitlines():
        if "=" in line and not line.startswith("#"):
            k, _, v = line.partition("=")
            key = k.strip()
            if key and key not in os.environ:
                os.environ[key] = v.strip().strip('"')

from src.config import settings
from src.core.safe_subprocess import ProcessMutex, kill_process_tree
from src.publishing.publishers import InstagramPublisher
from src.notifications.alert_manager import FirstSuccessfulProjectAlertManager
from src.detection.first_time_ledger import FirstTimeLedger
from src.detection.youtube_scavenger import YouTubeScavenger
from src.analytics.evolutionary_brain import EvolutionaryBrain
from scripts.autonomous_feeder import prune_local_disk_cache, prune_supabase_storage

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [SUPERVISOR] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("supervisor_master")

HEARTBEAT_FILE = ROOT_DIR / "data" / "supervisor_heartbeat.json"
FEEDER_SCRIPT = ROOT_DIR / "scripts" / "autonomous_feeder.py"
STALL_THRESHOLD_MINUTES = 90
CADENCE_INTERVAL_SEC = 600  # 10 minutes between reel releases (25-50 reels / day target)


class AutonomousSupervisorMaster:
    def __init__(self):
        self.ig = InstagramPublisher()
        self.alert_mgr = FirstSuccessfulProjectAlertManager()
        self.ledger = FirstTimeLedger()
        self.scavenger = YouTubeScavenger()
        self.feeder_process: Optional[subprocess.Popen] = None
        self.start_time = datetime.now(timezone.utc)
        self.last_alert_time: Optional[datetime] = None
        self.last_audit_time = 0.0
        self.last_gc_time = 0.0

    def start_feeder(self):
        """Spawns the continuous autonomous feeder as a managed subprocess."""
        cmd = [sys.executable, str(FEEDER_SCRIPT), "--interval", str(CADENCE_INTERVAL_SEC)]
        logger.info(f"Launching autonomous continuous feeder: {' '.join(cmd)}")
        self.feeder_process = subprocess.Popen(
            cmd,
            cwd=str(ROOT_DIR),
            stdout=sys.stdout,
            stderr=sys.stderr,
        )
        logger.info(f"Feeder subprocess active with PID: {self.feeder_process.pid}")

    def audit_instagram_health(self) -> Dict[str, Any]:
        """Audits recent Instagram publications to detect any pipeline stalls."""
        now_utc = datetime.now(timezone.utc)
        result = {
            "timestamp": now_utc.isoformat(),
            "healthy": True,
            "latest_permalink": None,
            "minutes_since_last_reel": 0,
            "stalled": False,
        }
        try:
            recent = self.ig.get_recent_reels(limit=5)
            if recent:
                latest = recent[0]
                result["latest_permalink"] = latest.get("permalink")
                raw_ts = latest.get("timestamp")
                if raw_ts:
                    clean_ts = raw_ts.replace("+0000", "+00:00")
                    dt_post = datetime.fromisoformat(clean_ts)
                    diff_mins = int((now_utc - dt_post).total_seconds() / 60)
                    result["minutes_since_last_reel"] = diff_mins
                    if diff_mins > STALL_THRESHOLD_MINUTES:
                        result["stalled"] = True
                        result["healthy"] = False
        except Exception as e:
            logger.warning(f"Instagram audit warning: {e}")
            result["healthy"] = False
            result["error"] = str(e)

        return result

    def check_and_replenish_backlog(self):
        """Ensures the database backlog always has at least 10 scheduled viral events."""
        try:
            from src.db.database import get_db_session
            from src.db.models import FirstTimeEvent
            with get_db_session() as s:
                sched_count = s.query(FirstTimeEvent).filter(FirstTimeEvent.status == "SCHEDULED").count()
            logger.info(f"Current scheduled events in DB backlog: {sched_count}")
            if sched_count < 10:
                logger.info(f"Backlog low ({sched_count} < 10). Scavenging fresh GTA 6 viral moments...")
                new_evs = self.scavenger.scavenge_and_queue_viral_moments(max_new_events=8)
                logger.info(f"Scavenger replenished {len(new_evs)} new high-retention moments into database!")
        except Exception as be:
            logger.warning(f"Backlog replenish note: {be}")

    def write_heartbeat(self, audit: Dict[str, Any]):
        """Persists supervisor heartbeat status to disk."""
        try:
            HEARTBEAT_FILE.parent.mkdir(parents=True, exist_ok=True)
            data = {
                "supervisor_online": True,
                "uptime_hours": round((datetime.now(timezone.utc) - self.start_time).total_seconds() / 3600, 2),
                "feeder_pid": self.feeder_process.pid if self.feeder_process else None,
                "feeder_alive": self.feeder_process.poll() is None if self.feeder_process else False,
                "audit": audit,
                "updated_at": datetime.now(timezone.utc).isoformat(),
            }
            HEARTBEAT_FILE.write_text(json.dumps(data, indent=2), encoding="utf-8")
        except Exception:
            pass

    def run_forever(self):
        """Main self-healing supervisor loop running 24/7."""
        logger.info("============================================================")
        logger.info("ViceDesk Autonomous Supervisor Master Daemon Online")
        logger.info("Target: 24/7 Non-Stop Publishing (@hritiksingh_8)")
        logger.info("============================================================")

        # 1. Start the autonomous feeder
        self.start_feeder()

        while True:
            try:
                now_time = time.time()
                now_utc = datetime.now(timezone.utc)

                # A. Check Feeder Subprocess Health (Self-Healing Auto-Restart)
                if self.feeder_process is None or self.feeder_process.poll() is not None:
                    exit_code = self.feeder_process.poll() if self.feeder_process else "None"
                    logger.warning(f"Feeder subprocess exited (code: {exit_code})! Self-healing restarting in 5s...")
                    time.sleep(5)
                    self.start_feeder()

                # B. Periodic Audit (Every 15 minutes)
                if (now_time - self.last_audit_time) > 900.0:
                    self.last_audit_time = now_time
                    audit = self.audit_instagram_health()
                    self.write_heartbeat(audit)

                    if audit.get("stalled"):
                        mins = audit.get("minutes_since_last_reel", STALL_THRESHOLD_MINUTES)
                        logger.error(f"STALL DETECTED! {mins} minutes since last published reel!")
                        # Throttle alerts to once per 2 hours to avoid spamming owner
                        if not self.last_alert_time or (now_utc - self.last_alert_time) > timedelta(hours=2):
                            self.last_alert_time = now_utc
                            self.alert_mgr.send_failure_alert(
                                topic="Publishing Inactivity Stall Detected",
                                error_message=f"The autonomous pipeline has not released an Instagram Reel for {mins} minutes (Threshold: {STALL_THRESHOLD_MINUTES}m).",
                                details={
                                    "minutes_elapsed": mins,
                                    "last_reel": audit.get("latest_permalink"),
                                    "feeder_pid": self.feeder_process.pid if self.feeder_process else None,
                                }
                            )
                    else:
                        logger.info(f"Audit OK: Latest reel active ({audit.get('minutes_since_last_reel')}m ago). Link: {audit.get('latest_permalink')}")

                    # Self-learning feedback cycle + backlog replenishment
                    try:
                        evo_res = EvolutionaryBrain().evaluate_and_evolve(force_competitor_refresh=(self.last_gc_time == 0.0))
                        logger.info(
                            "[EVOLUTION] Gen %s | Vitality=%.1f (%s) | TargetDur=%ss",
                            evo_res.get("generation"),
                            evo_res.get("vitality_score", 0.0),
                            evo_res.get("status"),
                            (evo_res.get("active_strategy") or {}).get("target_duration_sec"),
                        )
                    except Exception as ee:
                        logger.warning(f"Evolution cycle note: {ee}")

                    self.check_and_replenish_backlog()

                # C. Garbage Collection & Watchdog (Every 6 hours)
                if (now_time - self.last_gc_time) > 21600.0:
                    self.last_gc_time = now_time
                    logger.info("Running scheduled 6-hour disk and Supabase storage garbage collection...")
                    prune_local_disk_cache(max_age_hours=18)
                    prune_supabase_storage(self.ledger, max_days=30)

                time.sleep(30)

            except KeyboardInterrupt:
                logger.info("Supervisor stopped by user interrupt.")
                if self.feeder_process and self.feeder_process.pid:
                    kill_process_tree(self.feeder_process.pid)
                break
            except Exception as e:
                logger.error(f"Supervisor cycle exception: {e}", exc_info=True)
                time.sleep(30)


if __name__ == "__main__":
    lock = ProcessMutex(ROOT_DIR / "data" / "supervisor_daemon.lock")
    if not lock.acquire():
        logger.info("Supervisor master daemon already running under lock; exiting duplicate instance.")
        sys.exit(0)
    try:
        supervisor = AutonomousSupervisorMaster()
        supervisor.run_forever()
    finally:
        lock.release()
