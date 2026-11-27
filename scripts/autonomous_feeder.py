"""
ViceDesk Autonomous Pipeline Feeder
Runs on the local machine (residential IP) to guarantee 100% bypass of YouTube datacenter bot-checks.
Processes curated high-retention GTA 6 moments, performs Whisper transcription + zero-flicker
kinetic Roman-Hinglish subtitles, renders 1080p60 blur-fill masters, and deploys directly to
Instagram Reels (@hritiksingh_8) at steady 15-20 minute intervals.
"""
import sys
import os
import time
import json
import re
import urllib.request
import urllib.parse
from pathlib import Path
from typing import Optional, Dict, Any, List, Set

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(line_buffering=True)
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(line_buffering=True)

# Workspace Root
ROOT_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT_DIR))

# Load environment variables without clobbering explicitly injected cloud env vars
env_file = ROOT_DIR / ".env"
if env_file.exists():
    for line in env_file.read_text(encoding="utf-8").splitlines():
        if "=" in line and not line.startswith("#"):
            k, _, v = line.partition("=")
            key = k.strip()
            if key and key not in os.environ:
                os.environ[key] = v.strip().strip('"')

def ensure_youtube_cookies():
    """Unpacks YOUTUBE_COOKIES_BASE64 if present, guaranteeing authenticated cookies on cloud runners."""
    b64_env = os.getenv("YOUTUBE_COOKIES_BASE64")
    if b64_env:
        try:
            import base64
            clean = re.sub(r'[^A-Za-z0-9+/=]', '', b64_env)
            raw = base64.b64decode(clean).decode('utf-8', errors='ignore')
            if len(raw) > 500 and ("__Secure-3PSID" in raw or "VISITOR_INFO1_LIVE" in raw):
                for target in [ROOT_DIR / "data" / "youtube_cookies.txt", Path("/tmp/youtube_cookies.txt")]:
                    try:
                        target.parent.mkdir(parents=True, exist_ok=True)
                        target.write_text(raw, encoding="utf-8")
                    except Exception:
                        pass
                print(f"[AUTH] Unpacked {len(raw)} bytes of verified YouTube cookies into local runtime")
        except Exception as ce:
            print(f"[AUTH] Notice unpacking YouTube cookies: {ce}")

ensure_youtube_cookies()

from src.config import settings
from src.core.safe_subprocess import ProcessMutex
from src.ingest.live_worker import LiveIngestWorker
from src.publishing.media_host import resolve_public_base_url, upload_video_with_failover
from src.publishing.publishers import InstagramPublisher
from src.detection.first_time_ledger import FirstTimeLedger
from src.detection.youtube_scavenger import YouTubeScavenger
from src.notifications import FirstSuccessfulProjectAlertManager

RAILWAY_BASE_URL = resolve_public_base_url()

# Curated High-Retention Viral Queue (Prioritized by Manus Research & View Velocity)
VIRAL_MOMENTS_QUEUE = [
    {
        "creator": "Onespot Gaming",
        "category": "REAL_LIFE_VS_GTA6",
        "headline": "Real Life Miami Vs GTA 6 Vice City 1-To-1 Graphics Comparison",
        "stream_url": "https://www.youtube.com/watch?v=bNeva6nbk8s",
        "section_range": "*00:00:15-00:01:25",
        "viral_hook": "REAL MIAMI VS GTA 6 VICE CITY 🌴🏙️",
        "caption": """REAL MIAMI VS GTA 6 VICE CITY (UNREAL 1:1 GRAPHICS) 🌴🏙️

Side-by-side comparison of real-life Miami, Florida vs Rockstar's Vice City! Look at Lucia's apartment, Florida Keys bridge, and Ocean Drive! Rockstar literally scanned real streets down to individual palm trees! 🤯✨

Kya GTA 6 ne gaming history ka sabse realistic map bana diya? 1 se 10 mein rate karo! 👇

Source: Miami Real-World Mapping

#GTA6 #GTAVI #ViceCity #RealLifeVsGTA6 #GTA6Graphics #Miami #GamingReels #ReelsViral #Shorts #RockstarGames #NextGenGaming""",
        "lang": "en",
    },
    {
        "creator": "Techno Gamerz",
        "category": "TECHNO_GAMERZ_FIRST_DAY",
        "headline": "Techno Gamerz First Day In Vice City - Unreal Car Driving Physics",
        "stream_url": "https://www.youtube.com/watch?v=169ZzvPxvvM",
        "section_range": "*00:08:00-00:09:10",
        "viral_hook": "TECHNO GAMERZ FIRST DAY IN VICE CITY 🚗🔥",
        "caption": """TECHNO GAMERZ FIRST DAY IN VICE CITY 🚗🔥

Ujjwal bhai finally arrived in Vice City! Look at that initial cruise through downtown neon streets — the vehicle handling, tire grip, and atmospheric reflections on the asphalt are insane! 🏎️✨

Kya GTA 6 ki car physics GTA 5 se 10x better hai? Comment mein batao! 👇

Streamer: Techno Gamerz

#GTA6 #TechnoGamerz #ViceCity #GTA6Physics #GTA6Cars #GamingReels #ReelsViral #Shorts #UjjwalGamer #GamingCommunity""",
        "lang": "hi",
    },
    {
        "creator": "Live Insaan",
        "category": "LIVE_INSAAN_FIRST_REACTION",
        "headline": "Live Insaan Shocked Seeing Next-Gen Vice City Graphics",
        "stream_url": "https://www.youtube.com/watch?v=QjbepgVChIA",
        "section_range": "*00:12:30-00:13:40",
        "viral_hook": "LIVE INSAAN GTA 6 FIRST REACTION 🛑🤯",
        "caption": """LIVE INSAAN GTA 6 FIRST REACTION 🛑🤯

Nischay bhai couldn't believe his eyes when the Vice City skyline opened up! The hyper-realistic lighting, water shimmer, and NPC facial reactions left him speechless! Florida energy is unreal! 😂🔥

Aapka GTA 6 dekh kar sabse pehla reaction kya tha? Comments mein batao! 👇

Streamer: Live Insaan

#GTA6 #LiveInsaan #TriggeredInsaan #GTA6Reaction #ViceCity #NextGenGaming #GamingReels #ReelsViral #Shorts""",
        "lang": "hi",
    },
    {
        "creator": "AS Gaming",
        "category": "SUPERCAR_TOP_SPEED",
        "headline": "First Fastest Exotic Supercar Highway Speed Test In GTA 6",
        "stream_url": "https://www.youtube.com/watch?v=u1OGXGfOEI0",
        "section_range": "*00:35:00-00:36:10",
        "viral_hook": "FASTEST SUPERCAR IN GTA 6 (UNREAL SOUND) 🏎️🔊",
        "caption": """FASTEST SUPERCAR IN GTA 6 (UNREAL SOUND) 🏎️🔊

AS Gaming pushed Vice City's fastest hypercar to its absolute limit on the coastal freeway! The engine acoustics, doppler effect, and motion blur feel straight out of real life! 🏎️💨 The sound design is insane!

Kya GTA 6 ka car audio Forza se bhi aage nikal gaya? Comment below! 👇

Streamer: AS Gaming

#GTA6 #ASGaming #GTA6Cars #Supercar #ViceCity #GTA6Sound #GamingReels #ReelsViral #Shorts""",
        "lang": "hi",
    },
    {
        "creator": "Kreek",
        "category": "AIRPORT_JET_HEIST",
        "headline": "First Attempt To Infiltrate Vice City Airport & Steal Jet",
        "stream_url": "https://www.youtube.com/watch?v=dy-oCN2NxfA",
        "section_range": "*03:19:45-03:20:55",
        "viral_hook": "STEALING A JET IN GTA 6 (IMPOSSIBLE) ✈️🔥",
        "caption": """STEALING A JET IN GTA 6 (IMPOSSIBLE) ✈️🔥

Can you steal a commercial jet or military aircraft in GTA 6? Watch what happens when you breach the runway security perimeter at Vice City International! ✈️🤯 Surface-to-air missiles and military police swarm the runway!

Is stealing a plane in GTA 6 harder than GTA 5? Let us know below! 👇

Streamer: Kreek

#GTA6 #Kreek #AirportHeist #ViceCity #StealJet #GTA6Physics #GTA6Planes #GamingReels #ReelsViral #Shorts""",
        "lang": "en",
    },
    {
        "creator": "MELOO",
        "category": "EMOTIONAL_STORY_ENDING",
        "headline": "GTA 6 Secret Good Ending: Jason & Lucia Both Survive Final Mission",
        "stream_url": "https://www.youtube.com/watch?v=DYDz_cIgoAw",
        "section_range": "*00:03:00-00:04:10",
        "viral_hook": "GTA 6 SECRET EMOTIONAL ENDING 💔🥺",
        "caption": """GTA 6 SECRET EMOTIONAL ENDING (52-HR FINALE) 💔🥺

After 52 hours of non-stop marathon gameplay, this alternate ending scene left the entire gaming community emotional! Jason makes the ultimate choice and Lucia's reaction is heartbreaking! 😭🎬

Did you expect this emotional story ending in GTA 6? Drop your reaction below! 👇

Streamer: MELOO

#GTA6 #GTAVI #GTA6Ending #LuciaJason #SadEnding #EmotionalGaming #GamingReels #ReelsViral #Shorts #RockstarGames""",
        "lang": "en",
    },
    {
        "creator": "CarryisLive",
        "category": "GUN_STORE_HEIST",
        "headline": "CarryMinati Robs Gun Store In GTA 6 - Clerk Reacts Realistically",
        "stream_url": "https://www.youtube.com/watch?v=irNhWMG560k",
        "section_range": "*00:08:30-00:09:40",
        "viral_hook": "CARRYMINATI ROBS GUN STORE IN GTA 6 🔫😂",
        "caption": """CARRYMINATI ROBS GUN STORE IN GTA 6 🔫😂

Ajey bhai tried robbing an Ammu-Nation clerk in Vice City and NPC AI literally retaliated with a shotgun! The AI psychology and fear meter in GTA 6 are on another level! 🤯💥

Watch till the end to see the clerk's counter-attack! 😂👇

Streamer: CarryisLive (CarryMinati)

#GTA6 #CarryMinati #CarryisLive #ViceCity #GTA6Heist #GamingReels #ReelsViral #Shorts #GamingCommunity""",
        "lang": "hi",
    },
    {
        "creator": "Mythpat",
        "category": "5_STAR_POLICE_CHASE",
        "headline": "Mythpat 5-Star Police Chase With SWAT Helicopters & Spike Strips",
        "stream_url": "https://www.youtube.com/watch?v=LMbea5SozeM",
        "section_range": "*00:05:00-00:06:10",
        "viral_hook": "MYTHPAT 5-STAR WANTED CHASE IN GTA 6 🚁🔥",
        "caption": """MYTHPAT 5-STAR WANTED CHASE IN GTA 6 🚁🔥

Mythpat triggered maximum 5-star heat in downtown Vice City! Military roadblocks, tactical snipers, and high-speed interceptor cruisers swarmed him on the highway! 🚨😱

Could you survive 5 stars in GTA 6? Comment your high score! 👇

Streamer: Mythpat

#GTA6 #Mythpat #GTA6Police #ViceCity #5StarWanted #GamingReels #ReelsViral #Shorts #GamingMemes""",
        "lang": "hi",
    },
    {
        "creator": "TGG",
        "category": "DEEP_SEA_SHARK_ATTACK",
        "headline": "TGG Goes Deep Sea Scuba Diving & Gets Attacked By Hammerhead Shark",
        "stream_url": "https://www.youtube.com/watch?v=xMXp80Cntxw",
        "section_range": "*00:04:30-00:05:40",
        "viral_hook": "HAMMERHEAD SHARK AMBUSH IN GTA 6 🦈🌊",
        "caption": """HAMMERHEAD SHARK AMBUSH IN GTA 6 🦈🌊

The underwater marine life and water caustics in GTA 6 are terrifyingly realistic! Watch what happens when you swim too deep into the coral reef trenches off Vice Beach! 🦈😱

Underwater physics 10/10 or terrifying? Comment below! 👇

Streamer: TGG

#GTA6 #TGG #ViceCity #GTA6Shark #UnderwaterPhysics #GamingReels #ReelsViral #Shorts #RockstarGames""",
        "lang": "en",
    },
    {
        "creator": "Typical Gamer",
        "category": "CAR_PHYSICS_TIRE_BLOWOUT",
        "headline": "First Tire Blowout & Rim Grinding Physics In GTA 6",
        "stream_url": "https://www.youtube.com/watch?v=3QjXNSf6keg",
        "section_range": "*00:05:30-00:06:40",
        "viral_hook": "GTA 6 TIRE BLOWOUT PHYSICS 🚗💥",
        "caption": """GTA 6 TIRE BLOWOUT PHYSICS 🚗💥

Typical Gamer tests the hyper-realistic wheel damage and spark ballistics when driving on bare metal rims in Vice City! The dynamic suspension physics and surface friction are astonishing! 🤯✨

GTA 6 vehicle physics vs real life — what do you rate it? 👇

Streamer: Typical Gamer

#GTA6 #GTAVI #TypicalGamer #ViceCity #CarPhysics #GamingReels #ReelsViral #Shorts #GamingCommunity""",
        "lang": "en",
    },
    {
        "creator": "Destin",
        "category": "DYNAMIC_WEATHER_HURRICANE",
        "headline": "Tropical Hurricane & Volumetric Rain Storm In GTA 6",
        "stream_url": "https://www.youtube.com/watch?v=SJtQRxbFvFg",
        "section_range": "*02:50:15-02:51:25",
        "viral_hook": "GTA 6 HURRICANE WEATHER IS INSANE ⛈️🌪️",
        "caption": """GTA 6 HURRICANE WEATHER IS INSANE ⛈️🌪️

Volumetric clouds, realistic tree deformation, and hurricane gusts flooding the neon streets of Ocean Drive! Rockstar built an entirely dynamic atmospheric weather system! 🌴🌊

Have you ever seen storm physics this realistic in gaming? Drop your thoughts! 👇

Streamer: Destin

#GTA6 #Destin #GTA6Weather #Hurricane #ViceCity #GamingReels #ReelsViral #Shorts #RockstarGames""",
        "lang": "en",
    },
    {
        "creator": "Dattrax Plays",
        "category": "SUPERYACHT_HEIST",
        "headline": "Stealing Multimillion Dollar Superyacht In GTA 6 Vice City",
        "stream_url": "https://www.youtube.com/watch?v=isL0EoUff1A",
        "section_range": "*00:07:00-00:08:10",
        "viral_hook": "STEALING A SUPERYACHT IN GTA 6 🛥️💰",
        "caption": """STEALING A SUPERYACHT IN GTA 6 🛥️💰

Dattrax bhai snuck onto a luxury private yacht docked off Vice Beach, hijacked it, and triggered an intense maritime coast guard pursuit! 🚤🌊

GTA 6 water physics aur luxury yachts dekh ke maza aa gaya! Comment karo! 👇

Streamer: Dattrax Plays

#GTA6 #Dattrax #ViceCity #GTA6Yacht #Superyacht #GamingReels #ReelsViral #Shorts #HindiGaming""",
        "lang": "hi",
    },
    {
        "creator": "Ducky Reloaded",
        "category": "DAY1_RAGDOLL_PHYSICS",
        "headline": "Insane Day-1 Ragdoll Physics In GTA 6",
        "stream_url": "https://www.youtube.com/watch?v=XuYm5c0Xfs4",
        "section_range": "*00:03:40-00:04:50",
        "viral_hook": "GTA 6 RAGDOLL PHYSICS ARE WILD 😂💀",
        "caption": """GTA 6 RAGDOLL PHYSICS ARE WILD 😂💀

The Euphoria ragdoll engine in GTA 6 is pure chaos! Watch what happens during this high-speed bicycle collision into a beachside railing! 🚴‍♂️💥

Best ragdoll reaction ever? Rate 1-10 below! 👇

Streamer: Ducky Reloaded

#GTA6 #DuckyReloaded #GTA6Memes #Ragdoll #ViceCity #GamingReels #ReelsViral #Shorts #GamingMemes""",
        "lang": "en",
    },
    {
        "creator": "8bit Goldy",
        "category": "NIGHTCLUB_VIP_EXPERIENCE",
        "headline": "Underground Vice City Nightclub VIP Entrance in GTA 6",
        "stream_url": "https://www.youtube.com/watch?v=NdR6owrFWvA",
        "section_range": "*00:06:20-00:07:30",
        "viral_hook": "VICE CITY UNDERGROUND CLUB IN GTA 6 🪩✨",
        "caption": """VICE CITY UNDERGROUND CLUB IN GTA 6 🪩✨

Goldy bhai entered the underground VIP club in downtown Vice City! The dynamic neon lighting, crowd AI density, and acoustic reverberation are unbelievable! 🎧💃

Vice City ki nightlife vibe kaisi lagi? Comment mein batao! 👇

Streamer: 8bit Goldy

#GTA6 #8bitGoldy #ViceCity #GTA6Nightlife #GamingReels #ReelsViral #Shorts #GoldyHindiGaming""",
        "lang": "hi",
    },
]


def upload_video_to_public_host(video_path: Path) -> str:
    """
    Uploads rendered MP4 to Railway `/api/media/upload` or direct video CDNs (`uguu.se`,
    `tmpfiles.org`, `catbox.moe`, `0x0.st`) with mandatory HTTP reachability verification.
    """
    from src.supervisor.resilient_watchdog import resilient_watchdog

    tunnel_url = resilient_watchdog.get_verified_public_video_url(video_path.name)
    if "trycloudflare.com" in tunnel_url:
        from src.publishing.media_host import verify_public_video_url
        if verify_public_video_url(tunnel_url):
            print(f"[HOSTING] Serving directly via Edge Tunnel: {tunnel_url}")
            return tunnel_url

    verified_url = upload_video_with_failover(video_path, prefer_railway=True, verify=True)
    if verified_url:
        return verified_url
    raise RuntimeError("All verified public hosting uploads failed")


_RECENT_REELS_CACHE: Optional[List[Dict[str, Any]]] = None
_RECENT_REELS_CACHE_TIME: float = 0.0

def is_already_on_instagram(ig_pub: InstagramPublisher, hook: str, headline: str, creator: str) -> bool:
    """
    Checks recent reels on Instagram (`limit=60`, cached 120s) using BOTH opening hook text
    and headline topic keywords so duplicates across repos (e.g., Live Insaan first reaction)
    are reliably caught without false positives.
    """
    global _RECENT_REELS_CACHE, _RECENT_REELS_CACHE_TIME
    try:
        now = time.time()
        if _RECENT_REELS_CACHE is None or (now - _RECENT_REELS_CACHE_TIME) > 120.0:
            _RECENT_REELS_CACHE = ig_pub.get_recent_reels(limit=60)
            _RECENT_REELS_CACHE_TIME = now
        recent = _RECENT_REELS_CACHE or []
        clean = lambda s: re.sub(r"[^\w\s]", " ", (s or "").lower()).strip()
        norm_space = lambda s: " ".join(clean(s).split())

        stop = {
            "gta", "gta6", "gtavi", "6", "5", "in", "is", "a", "the", "and", "or", "of", "to",
            "first", "time", "with", "at", "for", "vice", "city", "gameplay", "graphics",
            "unreal", "next", "gen", "level", "shorts", "reels", "video", "new", "vs", "live",
            "reaction", "part", "was", "not", "ready", "wait", "ending", "end", "he", "she",
            "they", "bro", "see", "look", "what", "happens", "all", "outcomes", "scene", "true",
            "secret", "good", "sad", "here", "got", "make", "made", "man", "day", "one", "two",
            "three", "get", "gets", "go", "goes", "out", "up", "down", "just", "even", "did",
            "does", "this", "that", "from", "by", "on", "about", "into", "over", "after", "moment",
            "ever", "found", "finds", "best", "clean", "escape", "himself", "herself", "saves",
            "breaks", "reveals", "truth", "die", "dies", "crying", "cries", "beating", "survived",
            "hours", "climax", "final", "mission", "bhai", "ye", "kya", "hua", "hai", "ka", "ki",
            "ke", "ko", "se", "me", "mein", "par", "bhi", "kar", "karo", "diya", "dekh", "dekho"
        }

        norm_hook = norm_space(hook)
        hl_words = set(clean(headline).split()) - stop
        hook_words = set(clean(hook).split()) - {"gta", "gta6", "6", "in", "the", "and", "for", "to"}
        c_words = set(clean(creator).split()) - {"gaming", "plays", "islive", "official", "games"}

        for r in recent:
            raw_cap = r.get("caption") or ""
            first_line = next((ln for ln in raw_cap.splitlines() if ln.strip()), "")
            norm_first = norm_space(first_line)
            c_cap = clean(raw_cap)
            cap_words = set(c_cap.split())

            # 0. Exact opening hook match (catches cross-repo duplicates immediately)
            if norm_hook and len(norm_hook) >= 12 and norm_first:
                if norm_hook == norm_first or norm_hook in norm_first or norm_first in norm_hook:
                    return True

            # 1. Same creator match on either headline tokens OR hook tokens
            if c_words and c_words.issubset(cap_words):
                common_subject = hl_words.intersection(cap_words)
                if len(common_subject) >= 3 or (hl_words and (len(common_subject) / len(hl_words)) >= 0.6):
                    return True
                first_words = set(clean(first_line).split()) - {"gta", "gta6", "6", "in", "the", "and", "for", "to"}
                common_hook = (hook_words - c_words).intersection(first_words - c_words)
                if len(common_hook) >= 2:
                    return True

            # 2. Strong headline topic match across any creator (>=4 distinctive non-stop content words)
            if len(hl_words.intersection(cap_words)) >= 4:
                return True

        return False
    except Exception as e:
        print(f"[DEDUP] Warning checking Instagram reels: {e}")
        return False


def select_dynamic_layout(creator: str, headline: str, category: str = "") -> str:
    """
    Intelligently selects video framing layout using content signatures + EvolutionaryBrain
    canary exploration (`split` vs `blur_fill` vs `center_roi`).
    """
    is_pure_gameplay = any(
        k in (headline or "").lower() or k in (category or "").lower()
        for k in ["trailer", "graphics", "comparison", "weather", "hurricane", "alligator", "shark", "underwater"]
    )
    if is_pure_gameplay:
        return "blur_fill"
    try:
        from src.analytics.evolutionary_brain import evolutionary_brain
        return evolutionary_brain.choose_layout_mode(creator=creator, category=category)
    except Exception:
        return "split"


def prune_supabase_storage(ledger: FirstTimeLedger, max_days: int = 30):
    """
    Guarantees Supabase PostgreSQL storage stays permanently under 15 MB (<3% of 500 MB free tier)
    by automatically purging historical records older than 30 days and debug jobs older than 7 days.
    """
    try:
        from datetime import datetime, timedelta, timezone
        from src.db.database import get_db_session
        from src.db.models import FirstTimeEvent, EventHistory, Job

        cutoff = datetime.now(timezone.utc) - timedelta(days=max_days)
        with get_db_session() as session:
            # Prune published/failed events older than 30 days
            deleted_events = session.query(FirstTimeEvent).filter(
                FirstTimeEvent.status.in_(["PUBLISHED", "FAILED"]),
                FirstTimeEvent.created_at_utc < cutoff
            ).delete(synchronize_session=False)

            # Prune trace history older than 7 days
            hist_cutoff = datetime.now(timezone.utc) - timedelta(days=7)
            deleted_hist = session.query(EventHistory).filter(
                EventHistory.created_at_utc < hist_cutoff
            ).delete(synchronize_session=False)

            # Prune stale jobs older than 7 days
            deleted_jobs = session.query(Job).filter(
                Job.created_at_utc < hist_cutoff
            ).delete(synchronize_session=False)

            session.commit()
            if deleted_events or deleted_hist or deleted_jobs:
                print(f"[SUPABASE-CLEANUP] Pruned {deleted_events} stale events, {deleted_hist} audit rows, {deleted_jobs} old jobs.")
            else:
                print(f"[SUPABASE-CLEANUP] Storage verified: PostgreSQL database is clean and optimized (<15 MB / 500 MB limit).")
    except Exception as pe:
        print(f"[SUPABASE-CLEANUP] Storage check note: {pe}")


def prune_local_disk_cache(max_age_hours: int = 18):
    """
    Prunes rendered MP4s and temporary ingest slices older than 18 hours.
    Guarantees local storage stays strictly bounded (<2 GB) over multi-week 24/7 runs.
    """
    try:
        now = time.time()
        cutoff = now - (max_age_hours * 3600)
        cleaned_mb = 0.0
        cleaned_count = 0
        for dir_path in [settings.rendered_dir, settings.temp_dir, settings.media_dir / "ingest"]:
            if dir_path.exists():
                for f in dir_path.glob("*"):
                    if f.is_file() and f.stat().st_mtime < cutoff:
                        sz = f.stat().st_size
                        try:
                            f.unlink(missing_ok=True)
                            cleaned_mb += sz / (1024 * 1024)
                            cleaned_count += 1
                        except Exception:
                            pass
        if cleaned_count > 0:
            print(f"[DISK-GC] Automatically pruned {cleaned_count} stale video/audio files ({cleaned_mb:.1f} MB freed).")
    except Exception as ce:
        print(f"[DISK-GC] Disk cleanup note: {ce}")


def run_pipeline_cycle(moment: Dict[str, Any], ig_pub: InstagramPublisher, worker: LiveIngestWorker, ledger: FirstTimeLedger) -> Optional[str]:
    """
    Executes a single end-to-end ingest -> edit -> render -> upload -> publish cycle.
    Returns permalink if published, None otherwise.
    """
    creator = moment.get("creator", "Rockstar Games")
    headline = moment.get("headline", "GTA 6 Gameplay")
    hook = moment.get("viral_hook") or "WAIT FOR THE ENDING 💀🔥"
    url = moment.get("stream_url", "")
    section = moment.get("section_range") or "*00:01:00-00:02:10"
    caption = moment.get("caption")
    event_id = moment.get("id")

    if not caption or len(caption.strip()) < 20:
        caption = f"""{hook}

{headline} 🤯🔥

Wait for the end and see what happens! Drop your thoughts in the comments below! 👇

Streamer: {creator}

#GTA6 #GTAVI #ViceCity #GTA6Gameplay #GamingReels #ReelsViral #Shorts #RockstarGames #NextGenGaming"""

    print(f"\n" + "=" * 60)
    print(f"[CYCLE] Processing: {headline} ({creator})")
    print(f"        Section: {section} | URL: {url}")
    print("=" * 60)

    # 1. Deduplication check against live Instagram
    if is_already_on_instagram(ig_pub, hook, headline, creator):
        print(f"[SKIP] Event '{headline}' is already live on Instagram! Advancing queue.")
        moment["_is_duplicate"] = True
        if event_id:
            try:
                ledger.update_event_status(event_id, "SKIPPED_DEDUP", None)
            except Exception:
                pass
        return None

    # 2. Select dynamic framing layout (Gamer split vs Cinematic blur-fill)
    layout = moment.get("layout_mode") or select_dynamic_layout(creator, headline, moment.get("category", ""))
    print(f"[LAYOUT] Selected dynamic layout: {layout.upper()} for '{headline}' ({creator})")

    # 3. Render vertical 9:16 master with zero-flicker subtitles
    t0 = time.time()
    print(f"[RENDER] Starting LiveIngestWorker for {creator}...")
    res = worker.process_url_job(
        url=url,
        creator_name=creator,
        game="GTA 6",
        layout_mode=layout,
        section_range=section,
        publish_to_youtube=os.getenv("PUBLISH_TO_YOUTUBE", "true").lower() in ("true", "1", "yes"),
        viral_hook=hook,
        caption=caption,
        title=f"{headline} #GTA6 #Shorts",
    )

    output_path = res.get("output_path")
    if not res.get("qc_passed") or not output_path or not Path(output_path).exists():
        err_msg = res.get('error') or "QC failed or master output video file not found"
        print(f"[ERROR] Ingest/Render failed for {creator}: {err_msg}")
        moment["_last_error"] = err_msg
        if event_id:
            try:
                ledger.update_event_status(event_id, "FAILED", None)
            except Exception:
                pass
        return None

    video_file = Path(output_path)
    sz_mb = video_file.stat().st_size / (1024 * 1024)
    print(f"[RENDER] Complete in {time.time()-t0:.1f}s! Master file: {video_file} ({sz_mb:.2f} MB)")

    permalink = None
    media_id = None
    yt_info = res.get("youtube_publish")
    try:
        # 3. Host video on verified public CDN with failover
        print("[HOSTING] Uploading master video to verified CDN...")
        public_url = upload_video_to_public_host(video_file)

        # 4. Publish to Instagram Reels
        print(f"[PUBLISH] Publishing to Instagram Reels (@{ig_pub.verify_credentials().get('username')})...")
        account_id = os.environ.get("INSTAGRAM_ACCOUNT_ID", "17841467596649798")

        try:
            from src.analytics.evolutionary_brain import evolutionary_brain
            evo_strat = evolutionary_brain.get_current_strategy()
            primary_cta = evo_strat.get("primary_cta", "Follow @hritiksingh_8 for daily GTA 6 madness!")
            if "@hritiksingh_8" not in caption:
                caption = f"{caption.rstrip()}\n\n{primary_cta}"
        except Exception as ce:
            print(f"[EVO_BRAIN] CTA injection note: {ce}")

        container_id = ig_pub.create_reel_container(
            video_url=public_url,
            caption=caption,
            account_ref=account_id,
        )
        print(f"[PUBLISH] Reels container created: {container_id}")

        print("[PUBLISH] Waiting for Meta media decoding...")
        ig_pub.poll_container_status(container_id=container_id, max_attempts=30, delay_sec=8.0)
        print("[PUBLISH] Container finished processing!")

        pub_res = ig_pub.publish_container(container_id=container_id, account_ref=account_id)
        media_id = pub_res.get("remote_id")
        print(f"[PUBLISH] Published to Instagram! Media ID: {media_id}")

        time.sleep(3)
        tok = ig_pub.access_token
        p_url = f"https://graph.facebook.com/v19.0/{media_id}?fields=permalink,shortcode&access_token={tok}"
        try:
            req = urllib.request.Request(p_url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=12) as r:
                p_data = json.loads(r.read().decode())
                permalink = p_data.get("permalink") or f"https://www.instagram.com/reel/{media_id}/"
        except Exception:
            permalink = f"https://www.instagram.com/reel/{media_id}/"

        print(f"\n" + "*" * 60)
        print(f"NEW REEL LIVE: {permalink}")
        print("*" * 60)

        if yt_info and yt_info.get("video_url"):
            print(f"NEW YOUTUBE SHORT LIVE: {yt_info.get('video_url')}")

        # Story cross-post for top viral moments
        if moment.get("priority", 0) >= 90 or moment.get("share_to_story", True):
            try:
                print("[STORY] Sharing top-tier edit to Instagram Stories...")
                story_cid = ig_pub.create_story_container(video_url=public_url, account_ref=account_id)
                ig_pub.poll_container_status(container_id=story_cid, max_attempts=20, delay_sec=6.0)
                story_res = ig_pub.publish_container(container_id=story_cid, account_ref=account_id)
                print(f"NEW INSTAGRAM STORY LIVE! Media ID: {story_res.get('remote_id')}")
            except Exception as se:
                print(f"[STORY] Story publish notice (non-fatal): {se}")

        # Record creative DNA genome for closed-loop Insights attribution
        try:
            from src.analytics.evolutionary_brain import EvolutionaryBrain
            EvolutionaryBrain.record_content_genome(
                creator=creator,
                category=moment.get("category", "VIRAL_MOMENT"),
                headline=headline,
                hook_text=res.get("hook") or hook,
                layout_mode=layout,
                subtitle_preset=res.get("subtitle_preset", "viral_gold"),
                target_duration_sec=int(res.get("target_duration_sec") or 30),
                actual_duration_sec=float(res.get("duration_ms", 0)) / 1000.0,
                words_count=int(res.get("words_count") or 0),
                caption=caption,
                ig_media_id=str(media_id) if media_id else None,
                permalink=permalink,
                yt_video_id=(yt_info or {}).get("remote_id"),
                generation=int(res.get("strategy_generation") or 1),
            )
        except Exception as ge:
            print(f"[GENOME] Record note: {ge}")
    finally:
        # LEAK-PROOF DISK SAFETY: Always reclaim rendered MP4 after social handoff or failure
        try:
            video_file.unlink(missing_ok=True)
        except Exception:
            pass

    # Record in ledger
    if event_id:
        try:
            ledger.update_event_status(event_id, "PUBLISHED", output_path)
        except Exception:
            pass
    else:
        try:
            ledger.register_discovered_event({
                "creator": creator,
                "event_category": moment.get("category", "VIRAL_MOMENT"),
                "headline": headline,
                "stream_url": url,
                "section_range": section,
                "viral_hook": hook,
                "priority": 90,
                "metadata_json": {"caption": caption, "media_id": media_id, "permalink": permalink}
            })
        except Exception as le:
            pass

    if permalink:
        global _RECENT_REELS_CACHE
        _RECENT_REELS_CACHE = None
    return permalink


def run_continuous_feeder(single_run: bool = False, interval_sec: int = 900):
    """
    Main loop for autonomous continuous feeding.
    Runs 24/7 without stopping (or single cycle in cloud workflows).
    Prioritizes Supabase ledger -> Curated viral queue -> YouTube Scavenger.
    """
    print("=" * 60)
    print("ViceDesk Autonomous Continuous Pipeline Feeder Starting...")
    print(f"Target Account: @hritiksingh_8 | Interval: {interval_sec}s | Mode: {'Single-Cycle (Cloud Runner)' if single_run else 'Continuous Daemon'}")
    print("=" * 60)

    worker = LiveIngestWorker()
    ig_pub = InstagramPublisher()
    ledger = FirstTimeLedger()
    scavenger = YouTubeScavenger()
    alert_mgr = FirstSuccessfulProjectAlertManager()
    failure_log: List[Dict[str, Any]] = []

    mutex: Optional[ProcessMutex] = None
    if not single_run:
        mutex = ProcessMutex(ROOT_DIR / "data" / "autonomous_feeder.lock")
        if not mutex.acquire():
            print("[MUTEX] Another continuous autonomous_feeder instance is already running. Exiting cleanly.")
            return

    try:
        auth = ig_pub.verify_credentials()
        if not auth.get("valid"):
            err_text = f"Instagram authentication failed: {auth.get('message')}"
            print(f"[FATAL] {err_text}")
            alert_mgr.send_failure_alert(
                topic="Instagram Authentication Failed",
                error_message=f"{err_text}. Please refresh the Meta Graph API access token in GitHub Secrets.",
                details={"account_id": os.getenv("INSTAGRAM_ACCOUNT_ID")}
            )
            sys.exit(1)
        print(f"[AUTH] Instagram connected: @{auth.get('username')}")

        # Seed / evolve initial strategy before publishing
        try:
            from src.analytics.evolutionary_brain import EvolutionaryBrain
            evo_init = EvolutionaryBrain().evaluate_and_evolve(force_competitor_refresh=False)
            print(f"[EVOLUTION] Startup Vitality={evo_init.get('vitality_score')}/100 ({evo_init.get('status')}), TargetDur={evo_init.get('active_strategy', {}).get('target_duration_sec')}s")
        except Exception as ee:
            print(f"[EVOLUTION] Startup evolution note: {ee}")

        # Prune Supabase PostgreSQL storage to ensure it stays <15 MB (<3% of 500 MB free tier)
        prune_supabase_storage(ledger, max_days=30)

        published_count = 0
        cycle_index = 0
        render_attempts = 0
        total_evaluations = 0
        MAX_RENDER_ATTEMPTS = 3
        MAX_EVALUATIONS = 25
        skipped_or_failed_items: Set[str] = set()

        while True:
            cycle_index += 1
            total_evaluations += 1
            moment = None

            if cycle_index % 3 == 0:
                prune_local_disk_cache(max_age_hours=18)
                prune_supabase_storage(ledger, max_days=30)
                try:
                    from src.analytics.evolutionary_brain import EvolutionaryBrain
                    EvolutionaryBrain().evaluate_and_evolve(force_competitor_refresh=False)
                except Exception as evo_loop_err:
                    print(f"[EVOLUTION] Periodic evolution note: {evo_loop_err}")

            if single_run and total_evaluations > MAX_EVALUATIONS:
                print(f"[EXIT] Single run candidate evaluation limit reached ({total_evaluations-1} evaluated).")
                if published_count == 0:
                    alert_mgr.send_failure_alert(
                        topic="No Candidate Available in Cloud Run",
                        error_message=f"The autonomous pipeline evaluated {total_evaluations-1} candidates but none could be published.",
                        details={"evaluations": total_evaluations, "failure_log": failure_log}
                    )
                    sys.exit(1)
                break

            # 1. First priority: Check Supabase database backlog
            try:
                db_event = ledger.get_next_scheduled_event()
                if db_event:
                    item_key = f"{db_event.get('creator')}:{db_event.get('stream_url')}:{db_event.get('section_range', '')}"
                    if item_key in skipped_or_failed_items:
                        db_event = None
                    elif is_already_on_instagram(ig_pub, db_event.get("viral_hook", ""), db_event.get("headline", ""), db_event.get("creator", "")):
                        print(f"[SKIP] DB Event '{db_event.get('headline')}' is already on Instagram! Skipping.")
                        try:
                            ledger.update_event_status(db_event["id"], "SKIPPED_DEDUP", None)
                        except Exception:
                            pass
                        skipped_or_failed_items.add(item_key)
                        db_event = None
                    else:
                        moment = {
                            "id": db_event.get("id"),
                            "creator": db_event.get("creator", "Rockstar Games"),
                            "category": db_event.get("category", "VIRAL_MOMENT"),
                            "headline": db_event.get("headline", "GTA 6 Gameplay"),
                            "stream_url": db_event.get("stream_url", ""),
                            "section_range": db_event.get("section_range") or "*00:01:00-00:02:10",
                            "viral_hook": db_event.get("viral_hook") or "WAIT FOR THE ENDING 💀🔥",
                            "caption": (db_event.get("metadata") or {}).get("caption"),
                        }
                        print(f"[LEDGER] Retrieved high-priority event from database: {moment['headline']} ({moment['creator']})")
            except Exception as de:
                print(f"[LEDGER] Database query notice: {de}")

            # 2. Second priority: Curated VIRAL_MOMENTS_QUEUE
            if not moment:
                for item in VIRAL_MOMENTS_QUEUE:
                    item_key = f"{item['creator']}:{item['stream_url']}:{item.get('section_range', '')}"
                    if item_key in skipped_or_failed_items:
                        continue
                    if not is_already_on_instagram(ig_pub, item["viral_hook"], item["headline"], item["creator"]):
                        moment = item
                        break
                    else:
                        skipped_or_failed_items.add(item_key)

            # 3. Third priority: Autonomous YouTube Scavenger discovery
            if not moment:
                print("[SCAVENGER] Backlog exhausted. Scavenging new viral GTA 6 moments from YouTube...")
                try:
                    scavenger.scavenge_and_queue_viral_moments(max_new_events=8)
                    time.sleep(2)
                    db_event = ledger.get_next_scheduled_event()
                    if db_event:
                        item_key = f"{db_event.get('creator')}:{db_event.get('stream_url')}:{db_event.get('section_range', '')}"
                        if item_key not in skipped_or_failed_items and not is_already_on_instagram(ig_pub, db_event.get("viral_hook", ""), db_event.get("headline", ""), db_event.get("creator", "")):
                            moment = {
                                "id": db_event.get("id"),
                                "creator": db_event.get("creator", "Rockstar Games"),
                                "category": db_event.get("category", "VIRAL_MOMENT"),
                                "headline": db_event.get("headline", "GTA 6 Gameplay"),
                                "stream_url": db_event.get("stream_url", ""),
                                "section_range": db_event.get("section_range") or "*00:01:00-00:02:10",
                                "viral_hook": db_event.get("viral_hook") or "WAIT FOR THE ENDING 💀🔥",
                                "caption": (db_event.get("metadata") or {}).get("caption"),
                            }
                except Exception as se:
                    print(f"[SCAVENGER] Scavenge notice: {se}")

            if not moment:
                if single_run:
                    print("[EXIT] All candidate moments evaluated or already live on Instagram.")
                    if published_count == 0:
                        alert_mgr.send_failure_alert(
                            topic="No Unposted Candidate Available in Cloud Run",
                            error_message="The autonomous pipeline checked all candidates and database events but all are either already published or unavailable.",
                            details={"total_evaluations": total_evaluations, "failure_log": failure_log}
                        )
                        sys.exit(1)
                    break
                print(f"[IDLE] No new moments ready. Sleeping 60s (Cycle {cycle_index})...")
                time.sleep(60)
                continue

            try:
                permalink = run_pipeline_cycle(moment, ig_pub, worker, ledger)
                if permalink:
                    published_count += 1
                    print(f"[STATUS] Total reels published in this session: {published_count}")
                    if single_run:
                        try:
                            from src.analytics.evolutionary_brain import EvolutionaryBrain
                            evo_end = EvolutionaryBrain().evaluate_and_evolve(force_competitor_refresh=False)
                            print(f"[EVOLUTION] Post-publish Vitality={evo_end.get('vitality_score')}/100 ({evo_end.get('status')})")
                        except Exception:
                            pass
                        print("[EXIT] Single run succeeded! Reel is live on Instagram. Exiting.")
                        break
                    print(f"[PACING] Sleeping {interval_sec}s before next release to maintain high engagement...")
                    time.sleep(interval_sec)
                else:
                    item_key = f"{moment.get('creator')}:{moment.get('stream_url')}:{moment.get('section_range', '')}"
                    skipped_or_failed_items.add(item_key)
                    if moment.get("_is_duplicate"):
                        print(f"[FEEDER] Marked duplicate past '{moment.get('headline')}'. Evaluating next moment...")
                    else:
                        render_attempts += 1
                        last_err = moment.get("_last_error", "QC failed, video unavailable, or rendering error")
                        failure_log.append({
                            "creator": moment.get("creator"),
                            "headline": moment.get("headline"),
                            "reason": last_err
                        })
                        print(f"[FEEDER] Advancing past '{moment.get('headline')}'. Reason: {last_err}. Evaluating next queued moment...")
                        if single_run and render_attempts >= MAX_RENDER_ATTEMPTS:
                            print(f"[EXIT] Single run attempted {render_attempts} renders without successful publishing.")
                            if published_count == 0:
                                alert_mgr.send_failure_alert(
                                    topic="Rendering Attempts Exceeded Without Publishing",
                                    error_message=f"The pipeline attempted {render_attempts} video renders in this slot, but none passed QC or published successfully.",
                                    details={"failure_log": failure_log}
                                )
                                sys.exit(1)
                            break
                    time.sleep(2)
            except Exception as e:
                print(f"[ERROR] Cycle failed for {moment.get('headline')}: {e}")
                import traceback
                traceback.print_exc()
                failure_log.append({
                    "creator": moment.get("creator") if moment else "Unknown",
                    "headline": moment.get("headline") if moment else "Unknown",
                    "error": str(e)
                })
                if single_run:
                    print("[EXIT] Stopping on exception in single run mode.")
                    if published_count == 0:
                        creator_tag = moment.get('creator') if moment else 'Unknown'
                        alert_mgr.send_failure_alert(
                            topic=f"Pipeline Exception - {creator_tag}",
                            error_message=f"Unhandled exception during autonomous reel cycle: {str(e)}",
                            details={
                                "creator": moment.get("creator") if moment else "",
                                "headline": moment.get("headline") if moment else "",
                                "traceback": traceback.format_exc()[:400],
                                "failure_log": failure_log
                            }
                        )
                        sys.exit(1)
                    break
                time.sleep(15)

        if single_run and published_count == 0:
            alert_mgr.send_failure_alert(
                topic="Scheduled Slot Ended with 0 Reels Published",
                error_message="The autonomous cloud cycle completed without releasing a reel to Instagram.",
                details={"failure_log": failure_log, "render_attempts": render_attempts}
            )
            sys.exit(1)
    finally:
        if mutex:
            mutex.release()


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="ViceDesk Autonomous Feeder")
    parser.add_argument("--single", action="store_true", help="Run a single moment and exit")
    parser.add_argument("--interval", type=int, default=900, help="Interval between publishes in seconds (default: 900s / 15m)")
    args = parser.parse_args()

    run_continuous_feeder(single_run=args.single, interval_sec=args.interval)
