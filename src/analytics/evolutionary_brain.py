"""
Closed-Loop Survival & Evolution Brain for ViceDesk.

Treats channel survival (Followers, Reach, Views, Likes, Comments, Shares, Saves,
Avg Watch Time) as a hard evolutionary optimization objective:
1. Audits live owned Instagram + YouTube metrics via UnifiedInsightsEngine.
2. Collects strictly in-field competitor benchmarks via NicheCompetitorScout.
3. Evaluates real DB creative-DNA attribution (`ContentGenomeRecord` cohorts)
   via `HypothesisEngine` + `CanaryManager` with automatic rollback protection.
4. Mutates creative genome (target duration, hook style, CTA, subtitle preset,
   layout ratio, creator priorities) when channel vitality is below survival thresholds.
5. Emits structured JSON + Markdown self-learning audit reports.
"""

from __future__ import annotations

import json
import logging
import os
import random
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from src.analytics.canary import CanaryManager
from src.analytics.hypothesis import HypothesisEngine
from src.analytics.niche_competitor_scout import NicheCompetitorScout
from src.analytics.unified_insights import UnifiedInsightsEngine

logger = logging.getLogger(__name__)

STRATEGY_FILE = Path("data/evolutionary_strategy.json")
EVOLUTION_LOG_FILE = Path("data/evolution_history.json")
CANARY_STATE_FILE = Path("data/evolutionary_canary_state.json")
SELF_AUDIT_JSON = Path("data/self_audit_report.json")
SELF_AUDIT_MD = Path("data/self_audit_report.md")


class EvolutionaryBrain:
    """
    Adaptive Survival Engine driving @hritiksingh_8 & YouTube Shorts growth.
    """

    def __init__(
        self,
        insights_engine: Optional[UnifiedInsightsEngine] = None,
        competitor_scout: Optional[NicheCompetitorScout] = None,
        strategy_path: Path = STRATEGY_FILE,
    ):
        self.insights = insights_engine or UnifiedInsightsEngine()
        self.scout = competitor_scout or NicheCompetitorScout()
        self.strategy_path = strategy_path
        self.hypothesis = HypothesisEngine()
        self.canary = CanaryManager(canary_traffic_pct=0.20)
        self.current_strategy = self._load_strategy()

    def _load_strategy(self) -> Dict[str, Any]:
        if self.strategy_path.exists():
            try:
                return json.loads(self.strategy_path.read_text(encoding="utf-8"))
            except Exception:
                pass
        return {
            "generation": 1,
            "vitality_score": 50.0,
            "target_duration_sec": 30,
            "layout_preference": "split",
            "canary_layout": "blur_fill",
            "canary_traffic_pct": 0.20,
            "subtitle_style": {
                "preset": "viral_gold",
                "font_size": 80,
                "highlight_color": "&H0025B3E6",
                "words_per_group": 3,
            },
            "hook_style": "EXTREME SHOCK + QUESTION CURIOSITY GAP",
            "primary_cta": "Follow @hritiksingh_8 for daily GTA 6 madness & rate 1-10!",
            "banned_copy_patterns": [
                "completely lose control",
                "bro was not ready",
                "wait for the ending",
            ],
            "creator_weights": {},
            "ai_learnings": [],
            "last_evolved": datetime.now(timezone.utc).isoformat(),
        }

    def get_current_strategy(self) -> Dict[str, Any]:
        """Return currently active evolutionary genome (reloading from disk if refreshed)."""
        if self.strategy_path.exists():
            try:
                self.current_strategy = json.loads(self.strategy_path.read_text(encoding="utf-8"))
            except Exception:
                pass
        return self.current_strategy

    def choose_layout_mode(self, creator: str = "", category: str = "") -> str:
        """
        Choose rendering layout (`split` vs `blur_fill` vs `center_roi`) using evolved preference
        plus bounded 20% canary exploration so the system keeps discovering higher-retention layouts.
        """
        strat = self.get_current_strategy()
        cat_l = (category or "").lower()
        creator_l = (creator or "").lower()
        # Preserve cinematic full-frame look for trailers/cinematic highlights when not overridden
        if any(k in cat_l for k in ("trailer", "cinematic", "physics", "graphics", "landscape")) and "facecam" not in creator_l:
            return "blur_fill"

        primary = str(strat.get("layout_preference") or "split")
        canary = str(strat.get("canary_layout") or ("blur_fill" if primary == "split" else "split"))
        pct = float(strat.get("canary_traffic_pct") or 0.20)
        if canary and canary != primary and random.random() < pct:
            return canary
        return primary

    def compute_vitality_score(self, audit: Dict[str, Any]) -> float:
        """
        Computes Channel Survival Vitality Score (0.0 - 100.0) using velocity, likes,
        comments, reach/views, shares/saves, watch time, and account reach when available.
        """
        if not audit or audit.get("reels_analyzed", 0) == 0:
            return 25.0

        bench = audit.get("benchmark", {})
        avg_vel = float(bench.get("avg_velocity", 0.0) or 0.0)
        avg_likes = float(bench.get("avg_likes", 0.0) or 0.0)
        avg_comments = float(bench.get("avg_comments", 0.0) or 0.0)
        avg_shares = float(bench.get("avg_shares", 0.0) or 0.0)
        avg_saves = float(bench.get("avg_saves", 0.0) or 0.0)
        avg_views = float(bench.get("avg_views", 0.0) or 0.0)
        avg_watch_ms = float(bench.get("avg_watch_time_ms", 0.0) or 0.0)

        # Core weighted survival formula (calibrated so avg_vel=6.5, avg_likes=80 -> >= 80, flat -> < 50)
        vel_score = min(35.0, avg_vel * 5.0)
        like_score = min(40.0, (avg_likes / 80.0) * 40.0)
        comm_score = min(20.0, (avg_comments / 10.0) * 20.0)

        tier1_bonus = 0.0
        if avg_views > 0:
            tier1_bonus += min(5.0, (avg_views / 2000.0) * 5.0)
        if avg_shares > 0 or avg_saves > 0:
            tier1_bonus += min(5.0, (avg_shares + avg_saves) * 1.5)
        if avg_watch_ms > 0:
            tier1_bonus += min(5.0, (avg_watch_ms / 18000.0) * 5.0)

        total = vel_score + like_score + comm_score + tier1_bonus
        return round(max(5.0, min(100.0, total)), 1)

    def _evaluate_db_cohorts_and_canary(self, strategy: Dict[str, Any], attribution: Dict[str, Any]) -> Dict[str, Any]:
        """Run HypothesisEngine + CanaryManager on attributed SQL cohorts if available."""
        info: Dict[str, Any] = {"hypothesis": None, "canary_decision": None}
        try:
            from src.db.database import get_db_session
            from src.db.models import ContentGenomeRecord

            with get_db_session() as session:
                rows = (
                    session.query(ContentGenomeRecord)
                    .filter(ContentGenomeRecord.last_insights_sync_utc.isnot(None))
                    .order_by(ContentGenomeRecord.created_at_utc.desc())
                    .limit(60)
                    .all()
                )
            if rows:
                perf_data = [
                    {
                        "layout_mode": r.layout_mode or "split",
                        "average_percentage_viewed": float(r.fitness_score or 0.0),
                    }
                    for r in rows
                ]
                hyp = self.hypothesis.evaluate_layout_cohorts(perf_data)
                info["hypothesis"] = hyp

                avgs = hyp.get("cohort_averages") or {}
                counts = hyp.get("sample_counts") or {}
                primary = str(strategy.get("layout_preference") or "split")
                canary_lay = str(strategy.get("canary_layout") or "blur_fill")
                if counts.get(primary, 0) >= 3 and counts.get(canary_lay, 0) >= 3:
                    base_score = max(0.01, float(avgs.get(primary, 0.0)))
                    can_score = float(avgs.get(canary_lay, 0.0))
                    # Normalize relative performance ratio into pass_rate scale [0..1]
                    baseline_rate = 0.90
                    canary_rate = min(0.99, max(0.10, baseline_rate * (can_score / base_score)))
                    self.canary.active_policy = primary
                    self.canary.deploy_canary(canary_lay)
                    dec = self.canary.evaluate_and_decide(
                        baseline_pass_rate=baseline_rate,
                        canary_pass_rate=canary_rate,
                        min_allowed_pass_rate=0.82,
                    )
                    info["canary_decision"] = dec
                    if dec.get("decision") == "PROMOTE" and can_score > base_score:
                        strategy["layout_preference"] = canary_lay
                        strategy["canary_layout"] = primary
                    elif dec.get("decision") == "ROLLBACK":
                        strategy["canary_layout"] = "center_roi" if canary_lay != "center_roi" else "blur_fill"
        except Exception as exc:
            logger.debug("[EVOLUTION] DB cohort evaluation skipped: %s", exc)

        # Also update creator weight multipliers from attribution
        by_creator = (attribution or {}).get("by_creator") or {}
        if by_creator:
            weights: Dict[str, float] = {}
            all_avg = [float(v.get("avg_fitness") or 0.0) for v in by_creator.values()]
            mean_fit = (sum(all_avg) / len(all_avg)) if all_avg else 0.0
            for creator, stats in by_creator.items():
                fit = float(stats.get("avg_fitness") or 0.0)
                if mean_fit > 0:
                    weights[creator] = round(max(0.6, min(1.8, fit / mean_fit)), 2)
                else:
                    weights[creator] = 1.0
            strategy["creator_weights"] = weights
        return info

    def _synthesize_llm_insights(self, audit: Dict[str, Any], competitor_intel: Dict[str, Any]) -> List[str]:
        """Ask Groq A11_FEEDBACK_LEARNER to synthesize concise actionable rules (safe offline fallback)."""
        if os.environ.get("PYTEST_CURRENT_TEST"):
            return []
        try:
            from src.core.groq_pool import GroqPool
            pool = GroqPool()
            if not pool.keys:
                return []
            if hasattr(pool, "synthesize_evolution_rules"):
                return pool.synthesize_evolution_rules(audit, competitor_intel)
        except Exception:
            pass
        return []

    def evaluate_and_evolve(self, force_competitor_refresh: bool = False) -> Dict[str, Any]:
        """
        Execute one closed-loop survival evolution cycle:
        Owned Insights -> Competitor Intelligence -> Vitality Assessment ->
        Cohort/Canary Decision -> Mutation & Persist -> Audit Reports.
        """
        logger.info("[EVOLUTION] Running Closed-Loop Survival & Learning Cycle...")

        audit = self.insights.conduct_full_audit()
        competitor_intel = self.scout.scout_niche_patterns(force_refresh=force_competitor_refresh)
        vitality = self.compute_vitality_score(audit)

        strat = dict(self.current_strategy)
        strat["generation"] = int(strat.get("generation", 1)) + 1
        strat["vitality_score"] = vitality
        strat["last_evolved"] = datetime.now(timezone.utc).isoformat()

        mutations: List[str] = []

        # Preserve banned stagnant copy patterns + ingest flat-performing own hooks
        banned = set(strat.get("banned_copy_patterns") or [])
        banned.update({"completely lose control", "bro was not ready", "wait for the ending"})
        for lh in (audit.get("low_hooks") or [])[:5]:
            clean_lh = str(lh).strip().lower()
            if clean_lh and len(clean_lh) >= 10:
                banned.add(clean_lh[:60])
        strat["banned_copy_patterns"] = sorted(banned)[:25]

        # Evaluate DB Cohort Attribution + Canary safeguard
        cohort_info = self._evaluate_db_cohorts_and_canary(strat, audit.get("attribution") or {})
        if cohort_info.get("canary_decision"):
            mutations.append(
                f"Canary decision={cohort_info['canary_decision'].get('decision')} "
                f"-> layout={strat.get('layout_preference')}"
            )

        if vitality < 50.0:
            status = "CRITICAL_HUNGER"
            logger.warning("[EVOLUTION] SURVIVAL ALERT: Vitality=%.1f/100 (<50) -> Mutating genome!", vitality)

            # Mutation 1: Enforce crisp 26s loop retention pacing
            strat["target_duration_sec"] = 26
            mutations.append("Shortened target duration -> 26s for max replay/completion ratio")

            # Mutation 2: Switch subtitle pop styling to high-contrast yellow
            strat["subtitle_style"] = {
                "preset": "yellow_pop",
                "font_size": 84,
                "highlight_color": "&H0000FFFF",
                "words_per_group": 3,
            }
            mutations.append("Activated high-contrast Viral Yellow kinetic subtitle pop (&H0000FFFF)")

            # Mutation 3: Aggressive shock/curiosity hook & follower-driver CTA from niche scout
            strat["hook_style"] = "FIRST 1.5s VISUAL SHOCK + INCOMPLETE LOOP CURIOSITY"
            ctas = competitor_intel.get("top_converting_ctas") or []
            chosen_cta = next((c for c in ctas if "Follow @hritiksingh_8" in c), None)
            strat["primary_cta"] = chosen_cta or "Follow @hritiksingh_8 before this clip gets buried! Rate 1-10 👇"
            mutations.append("Injected pattern-interrupt hook mandate & @hritiksingh_8 follower CTA")

            # Mutation 4: Ban stagnant phrasing so every reel tests fresh angles
            mutations.append(f"Enforced cliché filter ({len(strat['banned_copy_patterns'])} banned weak patterns)")
        elif vitality < 80.0:
            status = "OPTIMIZING"
            comp_dur = int(competitor_intel.get("optimal_duration_sec", 28) or 28)
            strat["target_duration_sec"] = max(24, min(36, comp_dur))
            mutations.append(f"Tuned target duration to niche median {strat['target_duration_sec']}s")
        else:
            status = "SURGING"
            mutations.append("High engagement vitality sustained; holding winning creative genome + 20% canary")

        ai_rules = self._synthesize_llm_insights(audit, competitor_intel)
        if ai_rules:
            strat["ai_learnings"] = ai_rules
            mutations.append(f"Synthesized {len(ai_rules)} Groq A11 feedback learnings")

        self.current_strategy = strat
        try:
            self.strategy_path.parent.mkdir(parents=True, exist_ok=True)
            self.strategy_path.write_text(json.dumps(strat, indent=2), encoding="utf-8")
        except Exception as exc:
            logger.error("[EVOLUTION] Could not save strategy file: %s", exc)

        evolution_record = {
            "timestamp": strat["last_evolved"],
            "generation": strat["generation"],
            "vitality_score": vitality,
            "status": status,
            "mutations_applied": mutations,
            "top_performing_hooks": audit.get("top_hooks", [])[:3],
            "competitor_optimal_sec": competitor_intel.get("optimal_duration_sec", 28),
            "competitor_source_mode": competitor_intel.get("source_mode", "curated_baseline"),
            "cohort_decision": cohort_info.get("canary_decision"),
        }

        try:
            history: List[Dict[str, Any]] = []
            if EVOLUTION_LOG_FILE.exists():
                history = json.loads(EVOLUTION_LOG_FILE.read_text(encoding="utf-8"))
            history.append(evolution_record)
            EVOLUTION_LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
            EVOLUTION_LOG_FILE.write_text(json.dumps(history[-50:], indent=2), encoding="utf-8")
        except Exception:
            pass

        result = {
            "status": status,
            "vitality_score": vitality,
            "generation": strat["generation"],
            "active_strategy": strat,
            "mutations_applied": mutations,
            "owned_audit": audit,
            "competitor_intel": competitor_intel,
            "cohort_info": cohort_info,
        }
        self._write_audit_reports(result)
        return result

    @staticmethod
    def _write_audit_reports(evo_result: Dict[str, Any]) -> None:
        """Persist human + machine readable Self-Learning & Self-Healing Audit Reports."""
        try:
            SELF_AUDIT_JSON.parent.mkdir(parents=True, exist_ok=True)
            SELF_AUDIT_JSON.write_text(json.dumps(evo_result, indent=2), encoding="utf-8")

            audit = evo_result.get("owned_audit") or {}
            acc = audit.get("account") or {}
            bench = audit.get("benchmark") or {}
            yt = audit.get("youtube") or {}
            comp = evo_result.get("competitor_intel") or {}
            strat = evo_result.get("active_strategy") or {}

            lines = [
                f"# ViceDesk Self-Learning & Survival Report (Gen {evo_result.get('generation')})",
                f"- **Generated (UTC):** {strat.get('last_evolved')}",
                f"- **Survival Status:** `{evo_result.get('status')}` | **Vitality Score:** `{evo_result.get('vitality_score')}/100`",
                "",
                "## 1. Instagram Performance & Insights (`@" + str(acc.get("username", "hritiksingh_8")) + "`)",
                f"- **Account Status:** `{acc.get('status')}` | **Followers:** `{acc.get('followers_count', 0)}` | **Media:** `{acc.get('media_count', 0)}` | **Insights Enabled:** `{acc.get('insights_enabled', False)}`",
                f"- **Reels Analyzed:** `{audit.get('reels_analyzed', 0)}` (Tier-1 Insights: `{bench.get('tier1_insights_count', 0)}`)",
                f"- **Avg Views:** `{bench.get('avg_views', 0)}` | **Avg Reach:** `{bench.get('avg_reach', 0)}` | **Avg Likes:** `{bench.get('avg_likes', 0)}` | **Avg Comments:** `{bench.get('avg_comments', 0)}` | **Avg Shares:** `{bench.get('avg_shares', 0)}` | **Avg Saves:** `{bench.get('avg_saves', 0)}` | **Avg Watch (ms):** `{bench.get('avg_watch_time_ms', 0)}`",
                "",
                "## 2. YouTube Channel Status",
                f"- **Connected:** `{yt.get('connected', False)}` | **Status:** `{yt.get('status')}`" + (f" | **Error:** `{yt.get('error')}`" if yt.get("error") else ""),
                "",
                "## 3. Strictly-In-Field Competitor Intel (GTA 6 / Gaming)",
                f"- **Mode:** `{comp.get('source_mode')}` | **Samples Analyzed:** `{comp.get('live_samples_analyzed', 0)}` | **Optimal Duration:** `{comp.get('optimal_duration_sec')}s`",
                "",
                "## 4. Evolved Strategy & Applied Mutations",
                f"- **Target Duration:** `{strat.get('target_duration_sec')}s` | **Primary Layout:** `{strat.get('layout_preference')}` (Canary: `{strat.get('canary_layout')}`) | **Subtitle Preset:** `{(strat.get('subtitle_style') or {}).get('preset')}`",
                f"- **Primary CTA:** `{strat.get('primary_cta')}`",
                "",
                "### Mutations Applied This Cycle",
            ]
            for m in evo_result.get("mutations_applied") or []:
                lines.append(f"- {m}")
            if strat.get("ai_learnings"):
                lines.append("\n### Groq AI Feedback Rules")
                for rule in strat["ai_learnings"]:
                    lines.append(f"- {rule}")
            if audit.get("top_hooks"):
                lines.append("\n### Top Performing Owned Hooks")
                for h in audit["top_hooks"][:5]:
                    lines.append(f"- {h}")

            SELF_AUDIT_MD.write_text("\n".join(lines) + "\n", encoding="utf-8")
        except Exception as exc:
            logger.debug("[EVOLUTION] Could not write audit markdown: %s", exc)

    @staticmethod
    def record_content_genome(
        creator: str,
        category: str,
        headline: str,
        hook_text: str,
        layout_mode: str,
        subtitle_preset: str,
        target_duration_sec: int,
        actual_duration_sec: float,
        words_count: int,
        caption: str,
        ig_media_id: Optional[str] = None,
        permalink: Optional[str] = None,
        yt_video_id: Optional[str] = None,
        generation: int = 1,
    ) -> Optional[str]:
        """Persist full creative DNA of a published clip into `content_genomes` for closed-loop Insights attribution."""
        try:
            import re as _re
            from src.db.database import get_db_session
            from src.db.models import ContentGenomeRecord

            hashtags = _re.findall(r"#\w+", caption or "")
            hook_l = (hook_text or "").lower()
            if "?" in hook_l:
                archetype = "curiosity_question"
            elif any(w in hook_l for w in ("secret", "hidden", "leak", "before", "never")):
                archetype = "secret_curiosity"
            elif any(w in hook_l for w in ("5-star", "police", "chase", "chaos", "broke", "insane")):
                archetype = "shock_action"
            else:
                archetype = "reaction_moment"

            cap_l = (caption or "").lower()
            has_q_cta = ("?" in (caption or "")) or ("rate " in cap_l) or ("comment" in cap_l)
            has_follow_cta = ("follow @" in cap_l) or ("follow hritiksingh_8" in cap_l)

            with get_db_session() as session:
                rec = ContentGenomeRecord(
                    ig_media_id=ig_media_id,
                    permalink=permalink,
                    yt_video_id=yt_video_id,
                    creator=creator,
                    category=category,
                    headline=headline[:250],
                    hook_text=hook_text[:250],
                    hook_archetype=archetype,
                    layout_mode=layout_mode,
                    subtitle_preset=subtitle_preset,
                    target_duration_sec=int(target_duration_sec or 30),
                    actual_duration_sec=float(actual_duration_sec or 0.0),
                    words_count=int(words_count or 0),
                    caption_length=len(caption or ""),
                    hashtag_count=len(hashtags),
                    has_question_cta=has_q_cta,
                    has_follow_cta=has_follow_cta,
                    published_hour_utc=datetime.now(timezone.utc).hour,
                    generation=int(generation or 1),
                )
                session.add(rec)
                session.flush()
                return rec.id
        except Exception as exc:
            logger.debug("[GENOME] Record skipped: %s", exc)
            return None


evolutionary_brain = EvolutionaryBrain()
