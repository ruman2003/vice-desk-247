"""
YouTube and Instagram API Publishers with real Meta Graph API v19.0 integration,
OAuth 190 token health checking, transient backoff retries, pre-handoff URL
verification, and automated container status polling.
Falls back safely to deterministic dry-run mode when credentials are not configured.
"""
import logging
import uuid
import time
import json
import os
from pathlib import Path
import urllib.request
import urllib.error
import urllib.parse
from typing import Dict, Any, Optional, List
from src.config import settings

logger = logging.getLogger(__name__)

_TRANSIENT_META_CODES = {1, 2, 4, 17, 341}
_TRANSIENT_HTTP_CODES = {408, 429, 500, 502, 503, 504}


class PublishingError(Exception):
    pass


class TokenInvalidError(PublishingError):
    """Raised when Meta OAuth error 190 or Google OAuth invalid_grant occurs."""
    pass


class QuotaExhaustedError(PublishingError):
    """Raised when account publishing limit headroom is less than 3."""
    pass


class YouTubePublisher:
    def __init__(self, access_token: Optional[str] = None):
        self.access_token = access_token or os.environ.get("YOUTUBE_ACCESS_TOKEN", "")
        self.quota_used: int = 0
        self.last_auth_error: Optional[str] = None
        self.token_invalid: bool = False

    def refresh_access_token_if_needed(self, raise_on_error: bool = False) -> str:
        """
        Uses refresh_token with client_id and client_secret to automatically fetch
        a fresh access token from Google OAuth 2.0 without human intervention.
        Clears stale access_token and records explicit auth errors on invalid_grant.
        """
        refresh_token = os.environ.get("YOUTUBE_REFRESH_TOKEN", "")
        client_id = os.environ.get("GOOGLE_CLIENT_ID", "")
        client_secret = os.environ.get("GOOGLE_CLIENT_SECRET", "")

        if not (refresh_token and client_id and client_secret):
            self.last_auth_error = "Missing YOUTUBE_REFRESH_TOKEN, GOOGLE_CLIENT_ID, or GOOGLE_CLIENT_SECRET"
            return self.access_token

        data = urllib.parse.urlencode({
            "client_id": client_id,
            "client_secret": client_secret,
            "refresh_token": refresh_token,
            "grant_type": "refresh_token",
        }).encode("utf-8")

        req = urllib.request.Request("https://oauth2.googleapis.com/token", data=data, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                res = json.loads(resp.read().decode("utf-8"))
                new_tok = res.get("access_token")
                if new_tok:
                    self.access_token = new_tok
                    os.environ["YOUTUBE_ACCESS_TOKEN"] = new_tok
                    self.last_auth_error = None
                    self.token_invalid = False
                    return new_tok
        except urllib.error.HTTPError as e:
            err_body = ""
            try:
                err_body = e.read().decode("utf-8", errors="replace")
                err_json = json.loads(err_body)
                err_code = err_json.get("error", f"HTTP_{e.code}")
                err_desc = err_json.get("error_description", err_body)
            except Exception:
                err_code = f"HTTP_{e.code}"
                err_desc = err_body or str(e)

            self.token_invalid = True
            self.access_token = ""
            os.environ.pop("YOUTUBE_ACCESS_TOKEN", None)
            self.last_auth_error = f"Google OAuth refresh rejected ({err_code}): {err_desc}"
            logger.warning("[YOUTUBE] %s", self.last_auth_error)
            if raise_on_error:
                raise TokenInvalidError(self.last_auth_error)
            return ""
        except Exception as e:
            self.last_auth_error = f"YouTube OAuth refresh network error: {e}"
            logger.warning("[YOUTUBE] %s", self.last_auth_error)
            if raise_on_error:
                raise PublishingError(self.last_auth_error)
        return self.access_token

    def verify_credentials(self) -> Dict[str, Any]:
        """Verify live YouTube OAuth + Data API channel access without throwing."""
        tok = self.refresh_access_token_if_needed(raise_on_error=False)
        if not tok:
            return {
                "valid": False,
                "status": "TOKEN_INVALID" if self.token_invalid else "NOT_CONFIGURED",
                "error": self.last_auth_error or "No YouTube access token available",
            }
        req = urllib.request.Request(
            "https://www.googleapis.com/youtube/v3/channels?part=id,snippet,statistics&mine=true",
            headers={"Authorization": f"Bearer {tok}"},
            method="GET",
        )
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                items = data.get("items") or []
                if not items:
                    return {"valid": True, "status": "CONNECTED_NO_CHANNEL", "error": None}
                ch = items[0]
                return {
                    "valid": True,
                    "status": "CONNECTED",
                    "channel_id": ch.get("id"),
                    "title": (ch.get("snippet") or {}).get("title"),
                    "statistics": ch.get("statistics") or {},
                    "error": None,
                }
        except Exception as exc:
            return {"valid": False, "status": "API_ERROR", "error": str(exc)}

    def upload_short(
        self,
        video_path: str,
        title: str,
        description: str,
        account_ref: str = "main_channel",
        privacy_status: str = "public",
        retry_on_401: bool = True,
    ) -> Dict[str, Any]:
        """
        Uploads vertical video directly to YouTube as a Shorts video via YouTube Data API v3 resumable upload.
        Automatically refreshes expired access tokens on 401 and fails clearly on revoked OAuth (invalid_grant).
        """
        if not self.access_token and not self.token_invalid:
            self.refresh_access_token_if_needed(raise_on_error=False)

        if self.token_invalid:
            raise TokenInvalidError(
                self.last_auth_error
                or "YouTube OAuth refresh token invalid_grant; re-authorize in Google Cloud Production mode."
            )

        if not self.access_token:
            # Deterministic dry run if no credentials configured
            remote_id = f"yt-short-{uuid.uuid4().hex[:12]}"
            return {
                "destination": "youtube",
                "remote_id": remote_id,
                "status": "CONFIRMED",
                "video_url": f"https://youtube.com/shorts/{remote_id}",
                "privacy_status": privacy_status,
                "account_ref": account_ref,
                "quota_units_consumed": 1600,
            }

        vpath = Path(video_path)
        if not vpath.exists():
            raise PublishingError(f"Video file not found for upload: {video_path}")

        file_size = vpath.stat().st_size
        clean_title = title if "#Shorts" in title else f"{title[:90]} #Shorts"

        metadata = {
            "snippet": {
                "title": clean_title,
                "description": description,
                "categoryId": "20",  # 20 = Gaming
            },
            "status": {
                "privacyStatus": privacy_status,
                "selfDeclaredMadeForKids": False,
            }
        }

        # Step 1: Initiate Resumable Upload
        init_url = "https://www.googleapis.com/upload/youtube/v3/videos?uploadType=resumable&part=snippet,status"
        headers = {
            "Authorization": f"Bearer {self.access_token}",
            "Content-Type": "application/json; charset=UTF-8",
            "X-Upload-Content-Type": "video/mp4",
            "X-Upload-Content-Length": str(file_size),
        }

        try:
            req = urllib.request.Request(init_url, data=json.dumps(metadata).encode("utf-8"), headers=headers, method="POST")
            with urllib.request.urlopen(req, timeout=30) as resp:
                upload_url = resp.headers.get("Location")
                if not upload_url:
                    raise PublishingError("Google API did not return an upload Location URL.")
        except urllib.error.HTTPError as e:
            if e.code == 401 and retry_on_401:
                self.refresh_access_token_if_needed(raise_on_error=True)
                return self.upload_short(
                    video_path=video_path,
                    title=title,
                    description=description,
                    account_ref=account_ref,
                    privacy_status=privacy_status,
                    retry_on_401=False,
                )
            err_body = e.read().decode("utf-8", errors="replace")
            raise PublishingError(f"YouTube Upload Initialization failed: {err_body}")

        # Step 2: Stream Video Content to Resumable URL with transient retry
        with open(vpath, "rb") as vf:
            video_bytes = vf.read()

        last_err = None
        for attempt in range(2):
            try:
                upload_req = urllib.request.Request(
                    upload_url,
                    data=video_bytes,
                    headers={
                        "Content-Type": "video/mp4",
                        "Content-Length": str(file_size),
                    },
                    method="PUT",
                )
                with urllib.request.urlopen(upload_req, timeout=120) as resp:
                    data = json.loads(resp.read().decode("utf-8"))
                    video_id = data.get("id")
                    if not video_id:
                        raise PublishingError(f"No video ID returned from YouTube: {data}")

                    self.quota_used += 1600
                    return {
                        "destination": "youtube",
                        "remote_id": video_id,
                        "video_url": f"https://youtube.com/shorts/{video_id}",
                        "status": "PUBLISHED",
                        "privacy_status": privacy_status,
                        "account_ref": account_ref,
                        "quota_units_consumed": 1600,
                    }
            except urllib.error.HTTPError as e:
                err_body = e.read().decode("utf-8", errors="replace")
                last_err = PublishingError(f"YouTube Video Upload failed (HTTP {e.code}): {err_body}")
                if e.code in _TRANSIENT_HTTP_CODES and attempt == 0:
                    time.sleep(3.0)
                    continue
                raise last_err
            except Exception as e:
                last_err = PublishingError(f"YouTube Video Upload failed: {e}")
                if attempt == 0:
                    time.sleep(3.0)
                    continue
                raise last_err
        raise last_err or PublishingError("YouTube Video Upload failed")


class InstagramPublisher:
    def __init__(
        self,
        access_token: Optional[str] = None,
        account_id: Optional[str] = None,
        dry_run: Optional[bool] = None,
    ):
        self.access_token = (
            access_token
            or os.environ.get("INSTAGRAM_ACCESS_TOKEN")
            or getattr(settings, "instagram_access_token", None)
        )
        self.account_id = (
            account_id
            or os.environ.get("INSTAGRAM_ACCOUNT_ID")
            or getattr(settings, "instagram_account_id", None)
            or "17841467596649798"
        )
        # If no credentials provided, default to dry_run
        if dry_run is not None:
            self.dry_run = dry_run
        else:
            self.dry_run = not bool(self.access_token and self.account_id)
        self.api_version = "v19.0"
        self.base_url = f"https://graph.facebook.com/{self.api_version}"

    def verify_credentials(self, token: Optional[str] = None) -> Dict[str, Any]:
        """
        Validates token directly against Meta Graph API.
        Discovers linked Instagram Professional / Business Accounts.
        """
        tok = token or self.access_token
        if not tok:
            return {
                "status": "NOT_CONFIGURED",
                "valid": False,
                "message": "No Instagram Meta access token configured."
            }

        headers = {"User-Agent": "Mozilla/5.0"}

        # 1. Direct Instagram Account Check (for tokens generated directly for Instagram accounts)
        candidate_ids = [self.account_id, getattr(settings, "instagram_account_id", None), "17841467596649798"]
        candidate_ids = [c for c in candidate_ids if c]
        for acc_id in candidate_ids:
            try:
                acc_url = f"{self.base_url}/{acc_id}?fields=id,username,name,profile_picture_url&access_token={tok}"
                req = urllib.request.Request(acc_url, headers=headers, method="GET")
                with urllib.request.urlopen(req, timeout=12) as resp:
                    acc_data = json.loads(resp.read().decode("utf-8"))
                    if acc_data.get("id"):
                        return {
                            "status": "CONNECTED",
                            "valid": True,
                            "user_name": acc_data.get("name") or acc_data.get("username"),
                            "instagram_account_id": acc_data.get("id"),
                            "username": acc_data.get("username", "verified_user"),
                            "display_name": acc_data.get("name", acc_data.get("username")),
                            "profile_picture_url": acc_data.get("profile_picture_url"),
                            "message": f"Connected to Instagram Account @{acc_data.get('username')}",
                        }
            except Exception:
                pass

        # 2. Verify User Identity via Facebook Graph API
        me_url = f"{self.base_url}/me?fields=id,name&access_token={tok}"
        try:
            req = urllib.request.Request(me_url, headers=headers, method="GET")
            with urllib.request.urlopen(req, timeout=12) as resp:
                me_data = json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            err_body = e.read().decode("utf-8")
            try:
                err_json = json.loads(err_body).get("error", {})
                msg = err_json.get("message", err_body)
                code = err_json.get("code", 0)
            except Exception:
                msg = err_body
                code = 0
            return {
                "status": "TOKEN_INVALID" if code == 190 else "AUTH_ERROR",
                "valid": False,
                "code": code,
                "error": msg,
                "message": f"Meta Authentication Rejected: {msg}",
            }
        except Exception as e:
            return {
                "status": "NETWORK_ERROR",
                "valid": False,
                "error": str(e),
                "message": f"Network error contacting Meta Graph API: {str(e)}"
            }

        user_name = me_data.get("name") if isinstance(me_data, dict) else "Meta User"

        # 3. Discover Linked Instagram Business Accounts via Facebook Pages
        pages_url = f"{self.base_url}/me/accounts?fields=id,name,instagram_business_account{{id,username,name,profile_picture_url}}&access_token={tok}"
        try:
            req = urllib.request.Request(pages_url, headers=headers, method="GET")
            with urllib.request.urlopen(req, timeout=12) as resp:
                pages_data = json.loads(resp.read().decode("utf-8"))
                pages = pages_data.get("data", []) if isinstance(pages_data, dict) else []
                
                for page in pages:
                    ig_acc = page.get("instagram_business_account")
                    if ig_acc and ig_acc.get("id"):
                        return {
                            "status": "CONNECTED",
                            "valid": True,
                            "user_name": user_name,
                            "page_id": page.get("id"),
                            "page_name": page.get("name"),
                            "instagram_account_id": ig_acc.get("id"),
                            "username": ig_acc.get("username", "verified_user"),
                            "display_name": ig_acc.get("name", ig_acc.get("username")),
                            "profile_picture_url": ig_acc.get("profile_picture_url"),
                            "message": f"Connected to @{ig_acc.get('username')} via {page.get('name')}",
                        }

                return {
                    "status": "NO_INSTAGRAM_LINKED",
                    "valid": True,
                    "user_name": user_name,
                    "page_count": len(pages),
                    "message": "Token is valid for Meta user, but no Instagram Professional account is linked to your Facebook Pages. Please link your Instagram account to a Facebook Page in Meta Business Suite.",
                }
        except Exception as e:
            return {
                "status": "CONNECTED_PARTIAL",
                "valid": True,
                "user_name": user_name,
                "error": str(e),
                "message": "Meta User authenticated, but unable to query linked Pages.",
            }

    def get_recent_reels(self, limit: int = 50) -> List[Dict[str, Any]]:
        """
        Fetches recently published reels/media from the Instagram account.
        Used for strict deduplication to prevent ever reposting the same event/moment.
        """
        if self.dry_run or not self.access_token:
            return []
        url = f"{self.base_url}/{self.account_id}/media?fields=id,caption,media_type,permalink,timestamp,like_count,comments_count&limit={limit}&access_token={self.access_token}"
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"}, method="GET")
            with urllib.request.urlopen(req, timeout=15) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                return data.get("data", [])
        except Exception as e:
            logger.warning(f"[INSTAGRAM] Failed to fetch recent reels for deduplication: {e}")
            return []

    def get_recent_performance(self, limit: int = 25) -> List[Dict[str, Any]]:
        """
        Fetches engagement metrics (likes, comments, timestamps, permalinks) for recently published reels.
        Consumed by PerformanceAnalystAgent and Strategy Supervisor.
        """
        reels = self.get_recent_reels(limit=limit)
        results = []
        for r in reels:
            likes = r.get("like_count", 0)
            comments = r.get("comments_count", 0)
            caption = r.get("caption", "")
            # Derive topic from caption first line
            topic = caption.split("\n")[0][:60] if caption else "GTA 6 Gameplay"
            results.append({
                "media_id": r.get("id"),
                "permalink": r.get("permalink"),
                "timestamp": r.get("timestamp"),
                "like_count": likes,
                "comments_count": comments,
                "engagement_score": (likes * 2) + (comments * 5),
                "topic": topic,
            })
        return results

    def _meta_request(
        self,
        url: str,
        data: Optional[bytes] = None,
        method: str = "GET",
        timeout: int = 30,
        max_retries: int = 3,
    ) -> Dict[str, Any]:
        """Execute Meta Graph API request with transient rate-limit and network retries."""
        headers = {"User-Agent": "ViceDeskPublisher/2.0"}
        last_exc: Optional[Exception] = None

        for attempt in range(max_retries + 1):
            try:
                req = urllib.request.Request(url, data=data, headers=headers, method=method)
                with urllib.request.urlopen(req, timeout=timeout) as resp:
                    return json.loads(resp.read().decode("utf-8"))
            except urllib.error.HTTPError as e:
                err_body = e.read().decode("utf-8", errors="replace")
                if '"code":190' in err_body or '"code": 190' in err_body or "Error validating access token" in err_body:
                    raise TokenInvalidError(f"Instagram access token expired or invalid (Error 190): {err_body}")

                is_transient = False
                try:
                    err_obj = json.loads(err_body).get("error", {})
                    code = int(err_obj.get("code") or 0)
                    is_transient = bool(err_obj.get("is_transient")) or (code in _TRANSIENT_META_CODES)
                except Exception:
                    pass

                if (is_transient or e.code in _TRANSIENT_HTTP_CODES) and attempt < max_retries:
                    delay = min(30.0, 2.0 * (2 ** attempt))
                    logger.warning("[INSTAGRAM] Transient HTTP %s / Meta backoff %.1fs (attempt %d): %s", e.code, delay, attempt + 1, err_body[:180])
                    time.sleep(delay)
                    last_exc = PublishingError(err_body)
                    continue
                raise PublishingError(f"Meta Graph API error (HTTP {e.code}): {err_body}")
            except (urllib.error.URLError, TimeoutError, ConnectionResetError, BrokenPipeError, OSError) as e:
                if attempt < max_retries:
                    delay = min(20.0, 1.5 * (2 ** attempt))
                    logger.warning("[INSTAGRAM] Network retry %.1fs (attempt %d): %s", delay, attempt + 1, e)
                    time.sleep(delay)
                    last_exc = e
                    continue
                raise PublishingError(f"Meta Graph API network error: {e}")
        raise PublishingError(f"Meta Graph API request exhausted retries: {last_exc}")

    def verify_token_permissions(self) -> Dict[str, Any]:
        """
        Inspect live Meta token permissions, Insights capability, publishing quota,
        and non-expiring status (System User check) without crashing on partial scopes.
        """
        cred = self.verify_credentials()
        report: Dict[str, Any] = {
            "connected": bool(cred.get("valid")),
            "username": cred.get("username"),
            "account_id": cred.get("instagram_account_id") or self.account_id,
            "insights_access": False,
            "publishing_quota_access": False,
            "never_expires": None,
            "token_type": None,
            "scopes": [],
            "errors": [],
        }
        if not self.access_token or self.dry_run:
            report["errors"].append("Instagram credentials missing or dry_run active")
            return report

        # 1. Check /debug_token if META_APP_ID & META_APP_SECRET belong to same app
        app_id = os.environ.get("META_APP_ID", "")
        app_secret = os.environ.get("META_APP_SECRET", "")
        if app_id and app_secret:
            try:
                dbg_url = (
                    f"{self.base_url}/debug_token"
                    f"?input_token={urllib.parse.quote(self.access_token)}"
                    f"&access_token={app_id}|{app_secret}"
                )
                dbg_data = self._meta_request(dbg_url, timeout=12, max_retries=1).get("data", {})
                if dbg_data:
                    expires_at = dbg_data.get("expires_at")
                    report["token_type"] = dbg_data.get("type")
                    report["scopes"] = dbg_data.get("scopes") or []
                    report["never_expires"] = (expires_at == 0)
            except Exception as exc:
                report["errors"].append(f"debug_token: {exc}")

        # 2. Direct probe of Account Insights endpoint
        try:
            ins_url = (
                f"{self.base_url}/{self.account_id}/insights"
                f"?metric=reach&period=day&access_token={self.access_token}"
            )
            ins_res = self._meta_request(ins_url, timeout=12, max_retries=1)
            report["insights_access"] = isinstance(ins_res.get("data"), list)
        except Exception as exc:
            report["errors"].append(f"insights_probe: {exc}")

        # 3. Direct probe of Content Publishing Limit endpoint
        try:
            quota = self.check_publishing_limit()
            report["publishing_quota_access"] = bool(quota.get("ok"))
            report["quota_headroom"] = quota.get("headroom")
        except Exception as exc:
            report["errors"].append(f"quota_probe: {exc}")

        return report

    def check_publishing_limit(self) -> Dict[str, Any]:
        """
        Checks 24-hour publishing limit against Meta content_publishing_limit API.
        Enforces safety headroom >= 3.
        """
        if self.dry_run:
            return {"quota_usage": 5, "quota_limit": 50, "headroom": 45, "ok": True}

        url = f"{self.base_url}/{self.account_id}/content_publishing_limit?fields=config,quota_usage&access_token={self.access_token}"
        data = self._meta_request(url, method="GET", timeout=15, max_retries=2)
        usage = data.get("data", [{}])[0].get("quota_usage", 0)
        config = data.get("data", [{}])[0].get("config", {})
        limit = config.get("quota_total", 50)
        headroom = limit - usage
        if headroom < 3:
            raise QuotaExhaustedError(f"Publishing headroom is {headroom}. The queue stops under 3.")
        return {"quota_usage": usage, "quota_limit": limit, "headroom": headroom, "ok": True}

    def create_reel_container(self, video_url: str, caption: str, account_ref: str, verify_url: bool = True) -> str:
        """
        Step 1: Creates Reels media container on Instagram Graph API.
        Verifies `video_url` is publicly reachable before invoking Meta Graph API.
        """
        if self.dry_run:
            return f"ig-container-{uuid.uuid4().hex[:12]}"

        if verify_url and str(video_url).startswith(("http://", "https://")):
            from src.publishing.media_host import verify_public_video_url
            if not verify_public_video_url(video_url):
                raise PublishingError(f"Video URL unreachable or invalid MP4 before Meta upload: {video_url}")

        # Verify quota first
        self.check_publishing_limit()

        target_acc = self.account_id or account_ref
        url = f"{self.base_url}/{target_acc}/media"
        payload = urllib.parse.urlencode({
            "media_type": "REELS",
            "video_url": video_url,
            "caption": caption,
            "share_to_feed": "true",
            "access_token": self.access_token,
        }).encode("utf-8")

        data = self._meta_request(url, data=payload, method="POST", timeout=30, max_retries=2)
        container_id = data.get("id")
        if not container_id:
            raise PublishingError(f"No container id in Meta response: {data}")
        return container_id

    def create_story_container(self, video_url: str, account_ref: str, verify_url: bool = True) -> str:
        """
        Creates an Instagram Story container for top viral gameplay edits.
        """
        if self.dry_run:
            return f"ig-story-container-{uuid.uuid4().hex[:12]}"

        if verify_url and str(video_url).startswith(("http://", "https://")):
            from src.publishing.media_host import verify_public_video_url
            if not verify_public_video_url(video_url):
                raise PublishingError(f"Story URL unreachable or invalid MP4 before Meta upload: {video_url}")

        target_acc = self.account_id or account_ref
        url = f"{self.base_url}/{target_acc}/media"
        payload = urllib.parse.urlencode({
            "media_type": "STORIES",
            "video_url": video_url,
            "access_token": self.access_token,
        }).encode("utf-8")

        data = self._meta_request(url, data=payload, method="POST", timeout=30, max_retries=2)
        container_id = data.get("id")
        if not container_id:
            raise PublishingError(f"No container id in Meta Story response: {data}")
        return container_id

    def poll_container_status(self, container_id: str, max_attempts: int = 30, delay_sec: float = 8.0) -> str:
        """
        Step 2: Polls container status until FINISHED or ERROR.
        Handles transient Meta rate limits and network blips gracefully with backoff.
        """
        if self.dry_run:
            return "FINISHED"

        url = f"{self.base_url}/{container_id}?fields=status_code,status&access_token={self.access_token}"

        for attempt in range(max_attempts):
            data = self._meta_request(url, method="GET", timeout=15, max_retries=3)
            status_code = data.get("status_code", "").upper()
            if status_code == "FINISHED":
                return "FINISHED"
            elif status_code == "ERROR":
                raise PublishingError(f"Meta container processing failed: {data}")
            elif status_code in ("IN_PROGRESS", ""):
                time.sleep(delay_sec)

        raise PublishingError(f"Timed out waiting for Reel container {container_id} to finish processing.")

    def publish_container(self, container_id: str, account_ref: str) -> Dict[str, Any]:
        """
        Step 3: Commits publication and returns public media id.
        """
        if self.dry_run:
            remote_id = f"ig-reel-{uuid.uuid4().hex[:12]}"
            return {
                "destination": "instagram",
                "remote_id": remote_id,
                "status": "CONFIRMED",
                "account_ref": account_ref,
            }

        target_acc = self.account_id or account_ref
        url = f"{self.base_url}/{target_acc}/media_publish"
        payload = urllib.parse.urlencode({
            "creation_id": container_id,
            "access_token": self.access_token,
        }).encode("utf-8")

        data = self._meta_request(url, data=payload, method="POST", timeout=30, max_retries=2)
        media_id = data.get("id")
        if not media_id:
            raise PublishingError(f"No media id in publish response: {data}")
        return {
            "destination": "instagram",
            "remote_id": media_id,
            "status": "CONFIRMED",
            "account_ref": target_acc,
        }
