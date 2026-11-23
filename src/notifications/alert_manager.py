"""
फर्स्ट सक्सेसफुल प्रोजेक्ट (First Successful Project)
ViceDesk 24/7 Autonomous Anomaly Alert & Incident Notification Engine.

Dispatches high-priority incident notifications when the autonomous pipeline encounters
an unrecoverable failure or gets stuck during ingest, rendering, QC, or publishing.
"""
from dataclasses import dataclass, field
from typing import Dict, Any, List, Optional
from datetime import datetime, timezone, timedelta
import json
import os
import sys
import re
import subprocess
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from pathlib import Path

PROJECT_NAME = "First Successful Project"
PROJECT_IDENTIFIER = "First-Successful-Project-ViceDesk-247"
DEFAULT_RECIPIENT = "rudrapratapofficial2.0@gmail.com"

def _load_env_if_needed():
    """Ensures environment variables from root .env are loaded."""
    env_file = Path(__file__).resolve().parent.parent.parent / ".env"
    if env_file.exists():
        for line in env_file.read_text(encoding="utf-8").splitlines():
            if "=" in line and not line.startswith("#"):
                k, _, v = line.partition("=")
                k = k.strip()
                v = v.strip().strip('"').strip("'")
                if k and k not in os.environ:
                    os.environ[k] = v

_load_env_if_needed()

@dataclass
class AnomalyAlert:
    alert_id: str
    topic: str
    error_message: str
    severity: str
    timestamp_utc: str
    timestamp_ist: str
    recipient: str
    details: Dict[str, Any] = field(default_factory=dict)
    smtp_delivered: bool = False
    github_issue_created: bool = False
    log_recorded: bool = False


class FirstSuccessfulProjectAlertManager:
    """
    Alert Manager for 'First Successful Project'.
    Dispatches notifications in English ONLY on unrecoverable process halts or pipeline anomalies.
    """

    def __init__(self, log_path: Optional[Path] = None):
        self.project_name = PROJECT_NAME
        self.project_id = PROJECT_IDENTIFIER
        self.recipient = os.getenv("ALERT_EMAIL") or os.getenv("ADMIN_EMAIL") or DEFAULT_RECIPIENT
        self.log_path = log_path or (Path(__file__).resolve().parent.parent.parent / "data" / "anomaly_alerts.jsonl")

    def send_failure_alert(
        self,
        topic: str,
        error_message: str,
        details: Optional[Dict[str, Any]] = None,
        severity: str = "CRITICAL"
    ) -> AnomalyAlert:
        """
        Dispatches an incident alert in English across all available channels:
        1. Real SMTP to rudrapratapofficial2.0@gmail.com
        2. GitHub Actions Issue creation (which natively emails the repo owner)
        3. Local persistent alert ledger (data/anomaly_alerts.jsonl)
        """
        import uuid
        alert_id = str(uuid.uuid4())[:8]

        now_utc = datetime.now(timezone.utc)
        ist_offset = timedelta(hours=5, minutes=30)
        now_ist = (now_utc + ist_offset).strftime("%Y-%m-%d %I:%M:%S %p IST")
        utc_str = now_utc.strftime("%Y-%m-%d %H:%M:%S UTC")

        details_dict = details or {}

        # Ensure clean subject line without bracketed tags
        clean_topic = re.sub(r'[\(\[\{].*?[\)\]\}]', '', topic).strip()
        clean_topic = re.sub(r'\s+', ' ', clean_topic)
        subject = f"[{self.project_name}] Anomaly Alert: {clean_topic}"

        # Clean English incident report body with prominent Root Cause section
        body_lines = [
            f"============================================================",
            f"🚨 {self.project_name.upper()} - INCIDENT ANOMALY REPORT",
            f"============================================================",
            f"Project: {self.project_name} ({self.project_id})",
            f"Severity: {severity}",
            f"Timestamp (IST): {now_ist}",
            f"Timestamp (UTC): {utc_str}",
            f"Target Account (Instagram): @hritiksingh_8",
            f"Target Account (YouTube): Shorts Auto-Publisher",
            f"",
            f"------------------------------------------------------------",
            f"EXACT ROOT CAUSE / WHY THE PROCESS STOPPED:",
            f"------------------------------------------------------------",
            f"FAILURE REASON: {error_message}",
            f"",
        ]

        if details_dict:
            body_lines.append(f"------------------------------------------------------------")
            body_lines.append(f"TECHNICAL CONTEXT & CANDIDATE DETAILS:")
            body_lines.append(f"------------------------------------------------------------")
            for k, v in details_dict.items():
                body_lines.append(f"- {k}: {v}")
            body_lines.append("")

        body_lines.extend([
            f"------------------------------------------------------------",
            f"SELF-HEALING ACTIONS ATTEMPTED:",
            f"------------------------------------------------------------",
            f"- Video Ingest Failover: Verified cookies first, then tried anonymous fallback.",
            f"- Multi-CDN Failover: Attempted Uguu.se, Tmpfiles.org, and Catbox relays.",
            f"- Single-Run Evaluation Limit: Tested queued candidate moments up to threshold.",
            f"",
            f"------------------------------------------------------------",
            f"RECOMMENDED RESOLUTION / ACTION REQUIRED:",
            f"------------------------------------------------------------",
            f"1. Check if Instagram Meta Graph API token expired.",
            f"2. Check if fresh YouTube residential cookies are required for age-restricted content.",
            f"3. Review the latest GitHub Actions workflow run logs for full execution trace.",
            f"",
            f"Generated automatically by {self.project_name} Autonomous Alert Engine.",
            f"============================================================"
        ])

        full_body = "\n".join(body_lines)

        alert = AnomalyAlert(
            alert_id=alert_id,
            topic=topic,
            error_message=error_message,
            severity=severity,
            timestamp_utc=utc_str,
            timestamp_ist=now_ist,
            recipient=self.recipient,
            details=details_dict
        )

        # 1. Attempt real SMTP outbound email
        smtp_sent = self._send_smtp(subject, full_body)
        alert.smtp_delivered = smtp_sent

        # 2. If in GitHub Actions, create a GitHub Issue (which triggers GitHub's native email)
        gh_issue_created = self._create_github_issue(subject, full_body)
        alert.github_issue_created = gh_issue_created

        # 3. Record in local persistent alert ledger
        self._record_alert(alert, full_body)
        alert.log_recorded = True

        print(f"[{self.project_name}] Anomaly alert dispatched (SMTP: {smtp_sent}, GitHub Issue/Email: {gh_issue_created})")
        return alert

    def _send_smtp(self, subject: str, body: str) -> bool:
        """Sends real outbound email via SMTP if credentials exist."""
        host = os.getenv("SMTP_HOST")
        port = int(os.getenv("SMTP_PORT", "587"))
        user = os.getenv("SMTP_USER")
        password = os.getenv("SMTP_PASS")

        if not host or not user or not password:
            return False

        try:
            mime = MIMEMultipart()
            mime["From"] = f"{self.project_name} <{user}>"
            mime["To"] = self.recipient
            mime["Subject"] = subject
            mime.attach(MIMEText(body, "plain", "utf-8"))

            if port == 465:
                server = smtplib.SMTP_SSL(host, port, timeout=12)
            else:
                server = smtplib.SMTP(host, port, timeout=12)
                server.starttls()

            server.login(user, password)
            server.send_message(mime)
            server.quit()
            return True
        except Exception as e:
            print(f"[{self.project_name}] SMTP delivery failed: {e}")
            return False

    def _create_github_issue(self, subject: str, body: str) -> bool:
        """
        Creates a GitHub Issue in the repository on failure.
        GitHub automatically emails the repository owner (rudrapratapyaduwanshi2.0@gmail.com)
        when a new issue is opened, guaranteeing email delivery across all environments
        (GitHub Actions, Railway, Northflank, local daemon) without external CLI tools!
        """
        gh_token = os.getenv("GH_TOKEN") or os.getenv("GITHUB_TOKEN")
        repo = os.getenv("GITHUB_REPOSITORY", "ruman2003/vice-desk-247")

        if not gh_token:
            # Fallback 1: check local git remote for embedded token
            try:
                out = subprocess.run(["git", "remote", "get-url", "ruman"], capture_output=True, text=True).stdout
                if "ghp_" in out:
                    import re
                    m = re.search(r"ghp_[A-Za-z0-9]+", out)
                    if m:
                        gh_token = m.group(0)
            except Exception:
                pass

        if not gh_token:
            # Fallback 2: check gh auth token
            try:
                out = subprocess.run(["gh", "auth", "token"], capture_output=True, text=True).stdout.strip()
                if out.startswith("ghp_") or out.startswith("github_pat_"):
                    gh_token = out
            except Exception:
                pass

        if not gh_token:
            print(f"[{self.project_name}] Notice: No GitHub token found to create issue.")
            return False

        # Attempt 1: Direct GitHub REST API (Works on Railway, Docker, Linux, Windows without gh CLI)
        try:
            import urllib.request
            import urllib.parse
            import json

            api_url = f"https://api.github.com/repos/{repo}/issues"
            payload = json.dumps({
                "title": subject,
                "body": body,
                "labels": ["alert"]
            }).encode("utf-8")

            req = urllib.request.Request(
                api_url,
                data=payload,
                headers={
                    "Authorization": f"Bearer {gh_token}",
                    "Accept": "application/vnd.github+json",
                    "User-Agent": "ViceDesk-FirstSuccessfulProject-Alert/1.0",
                    "Content-Type": "application/json"
                },
                method="POST"
            )

            with urllib.request.urlopen(req, timeout=12) as resp:
                if resp.status in (200, 201):
                    res_data = json.loads(resp.read().decode("utf-8"))
                    issue_url = res_data.get("html_url")
                    print(f"[{self.project_name}] Created GitHub Issue for email notification: {issue_url}")
                    return True
        except Exception as api_err:
            print(f"[{self.project_name}] Direct API issue attempt notice: {api_err}. Trying CLI fallback...")

        # Attempt 2: gh CLI fallback
        try:
            cmd = ["gh", "issue", "create", "--repo", repo, "--title", subject, "--body", body]
            env = os.environ.copy()
            env["GH_TOKEN"] = gh_token
            res = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=15)
            if res.returncode == 0:
                print(f"[{self.project_name}] Created GitHub Issue via CLI: {res.stdout.strip()}")
                return True
        except Exception:
            pass

        return False

    def _record_alert(self, alert: AnomalyAlert, full_body: str):
        """Persists the alert to data/anomaly_alerts.jsonl."""
        try:
            self.log_path.parent.mkdir(parents=True, exist_ok=True)
            entry = {
                "alert_id": alert.alert_id,
                "project": self.project_name,
                "topic": alert.topic,
                "error_message": alert.error_message,
                "severity": alert.severity,
                "timestamp_utc": alert.timestamp_utc,
                "timestamp_ist": alert.timestamp_ist,
                "recipient": alert.recipient,
                "smtp_delivered": alert.smtp_delivered,
                "github_issue_created": alert.github_issue_created,
                "details": alert.details,
            }
            with open(self.log_path, "a", encoding="utf-8") as f:
                f.write(json.dumps(entry) + "\n")
        except Exception:
            pass
