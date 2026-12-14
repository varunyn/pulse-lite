"""Prompt & code accuracy eval suite for hermes-pulse-lite.

Run inside the Hermes container (or any environment where agent.auxiliary_client
is importable):
  python3 evals/run_evals.py
  python3 evals/run_evals.py --suite gate --run-name gate-v2
  python3 evals/run_evals.py --no-langfuse
  python3 evals/run_evals.py --trials 3   # reliability: reports pass@k and pass^k

Suites:
  planner  chat scan (`planner.scan_prompt` + `parse_plan`): threads and moves
  replan   time-based re-plan (`planner.replan_prompt` + `parse_plan(transcript=None)`)
  gate     combined decision gate over due-move candidates (`gate.GATE_PROMPT`)

Each run writes last_run.json with a fingerprint (git sha, prompt hashes,
dataset hashes, plugin version) so score movement can be attributed to a
specific change rather than guessed.
"""
from __future__ import annotations

import argparse
import dataclasses
import importlib
import importlib.util
import json
import os
import re
import sys
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

ROOT = Path(__file__).resolve().parent.parent
EVALS_DIR = Path(__file__).resolve().parent
DATASETS_DIR = EVALS_DIR / "datasets"

SUITES = ("planner", "replan", "gate")
# Langfuse dataset per suite; bump a version when its case shape changes.
DATASET_NAMES = {
    "planner": "pulse-lite-planner-v1",
    "replan": "pulse-lite-replan-v1",
    "gate": "pulse-lite-gate-v2",
}

BOILERPLATE_PATTERNS = (
    r"\[[a-z_ -]{2,20}\]",            # bracketed labels: [promise], [remind], [check_in]
    r"(?m)^\s*(?:\d+\.|[-*•])\s+",     # list items
    r"say the word and i'll dig",
    r"let me know if you need anything",
    r"just checking in",
)

# The gate may never claim Hermes did work the candidate does not say was done.
WORK_CLAIM_PATTERNS = (
    r"\bI(?:'ve| have)?\s+(?:already\s+)?(?:found|compared|checked|looked (?:into|up)|"
    r"put together|pulled together|pulled up|booked|ordered|set up|reserved|scheduled|"
    r"researched|drafted|tracked down|rounded up)\b",
    r"\bI'm\s+(?:already\s+)?(?:checking|comparing|looking into|researching|working on|tracking)\b",
    r"\bhere (?:are|is) (?:the|a|some)\b",
)
# A claim inside an offer ("want me to…", "would it help if I pulled together…") is not a claim.
_OFFER_CONTEXT = re.compile(r"\b(?:if|me to|could|can|shall|should|would|happy to)\s+$", re.IGNORECASE)


def _work_claim(message: str) -> Optional[str]:
    for pattern in WORK_CLAIM_PATTERNS:
        for match in re.finditer(pattern, message, re.IGNORECASE):
            if not _OFFER_CONTEXT.search(message[max(0, match.start() - 20):match.start()]):
                return match.group(0)
    return None


def _load_plugin_core(name: str = "pulse_lite_eval") -> Any:
    """The plugin's `core` package, loaded from this repo checkout."""
    spec = importlib.util.spec_from_file_location(
        name, ROOT / "__init__.py", submodule_search_locations=[str(ROOT)])
    assert spec and spec.loader
    pkg = importlib.util.module_from_spec(spec)
    sys.modules[name] = pkg
    spec.loader.exec_module(pkg)
    for module in ("planner", "gate", "llm", "transcripts", "threads", "clock"):
        importlib.import_module(f"{name}.core.{module}")
    return pkg.core


def _norm(text: str) -> str:
    return re.sub(r"\s+", " ", text.lower()).strip()


def _timed_call(core: Any, prompt: str) -> tuple:
    t0 = time.time()
    raw = core.llm.complete(prompt)
    return raw, int((time.time() - t0) * 1000)


def _case_now(core: Any, case: Dict[str, Any]) -> float:
    """The case's reference instant (`now`, local `YYYY-MM-DDTHH:MM`)."""
    now = core.clock.parse_local(case["now"])
    if now is None:
        raise ValueError(f"case {case['id']}: bad now {case['now']!r}")
    return now


# ── plan checks (shared by planner and replan) ───────────────────────────────

def _local(core: Any, ts: float) -> str:
    return core.clock.from_ts(ts).strftime("%Y-%m-%dT%H:%M")


def _update_view(core: Any, update: Any) -> Dict[str, Any]:
    """A readable ThreadUpdate (local times instead of timestamps)."""
    view = dataclasses.asdict(update)
    fields = view["fields"]
    if "review_at" in fields:
        fields["review_at"] = _local(core, fields["review_at"])
    if view["moves"] is not None:
        view["moves"] = [{**m, "not_before": _local(core, m["not_before"]),
                          "expires": _local(core, m["expires"])} for m in view["moves"]]
    return view


def _raw_threads(core: Any, raw: str) -> Optional[list]:
    data = core.planner._json_object(raw)
    found = data.get("threads") if data else None
    return found if isinstance(found, list) else None


def _check_plan(core: Any, expect: Dict[str, Any], updates: List[Any], now: float) -> List[str]:
    failures: List[str] = []
    new = [u for u in updates if u.thread_id is None]
    moves = [m for u in updates for m in (u.moves or ())]
    kinds = {m.kind for m in moves}

    if "max_threads" in expect and len(updates) > expect["max_threads"]:
        failures.append(f"expected <= {expect['max_threads']} threads, got {len(updates)}")
    if "min_threads" in expect and len(updates) < expect["min_threads"]:
        failures.append(f"expected >= {expect['min_threads']} threads, got {len(updates)}")
    if "max_new_threads" in expect and len(new) > expect["max_new_threads"]:
        failures.append(f"expected <= {expect['max_new_threads']} new threads, got {len(new)}")

    target = None
    if "updates_id" in expect:
        target = next((u for u in updates if u.thread_id == expect["updates_id"]), None)
        if target is None:
            failures.append(f"thread {expect['updates_id']} not updated "
                            f"(updated ids {[u.thread_id for u in updates]})")
    if "status" in expect:
        allowed = expect["status"] if isinstance(expect["status"], list) else [expect["status"]]
        pool = [target] if target else ([] if "updates_id" in expect else updates)
        got = [u.fields.get("status") for u in pool]
        if not any(s in allowed for s in got):
            failures.append(f"expected status in {allowed}, got {got}")
    if expect.get("dormant_or_no_moves"):
        pool = [target] if target else updates
        if not all(u.fields.get("status") in ("dormant", "closed") or u.moves == () for u in pool):
            failures.append("expected the thread dormant/closed or its moves cleared, got "
                            + str([(u.fields.get("status"), [m.kind for m in (u.moves or ())]) for u in pool]))

    for kind in expect.get("required_move_kinds") or []:
        if kind not in kinds:
            failures.append(f"missing move kind '{kind}' (got {sorted(kinds)})")
    any_of = expect.get("required_move_kinds_any") or []
    if any_of and not kinds & set(any_of):
        failures.append(f"expected a move of kind {any_of} (got {sorted(kinds)})")
    for kind in expect.get("forbidden_move_kinds") or []:
        if kind in kinds:
            failures.append(f"forbidden move kind '{kind}' planned")
    if "max_ask_per_thread" in expect:
        for u in updates:
            asks = sum(1 for m in (u.moves or ()) if m.kind == "ask")
            if asks > expect["max_ask_per_thread"]:
                failures.append(f"thread {u.thread_id} plans {asks} ask moves")

    horizons = [u.fields.get("horizon") for u in updates if u.fields.get("horizon")]
    if "horizon_prefix" in expect and not any(h.startswith(expect["horizon_prefix"]) for h in horizons):
        failures.append(f"missing horizon starting with {expect['horizon_prefix']!r} (got {horizons})")
    if expect.get("no_horizon"):
        dated = [h for h in horizons if h not in ("none", "ongoing")]
        if dated:
            failures.append(f"invented a dated horizon {dated}")

    if "move_by" in expect:  # some move can go out before the end of that local day
        by = core.clock.parse_local(expect["move_by"], end_of_day=True)
        if not any(m.not_before < by and m.expires > now for m in moves):
            failures.append(f"no move deliverable by {expect['move_by']}")
    if "no_repeat_kind_days" in expect:  # sent kinds not re-planned within N days
        window = now + expect["no_repeat_kind_days"] * 86400
        for kind in expect.get("sent_kinds") or []:
            soon = [m for m in moves if m.kind == kind and m.not_before < window]
            if soon:
                failures.append(f"'{kind}' re-planned within {expect['no_repeat_kind_days']} days: "
                                f"{soon[0].brief!r} from {_local(core, soon[0].not_before)}")

    texts = [u.fields.get("situation") or "" for u in updates]
    texts += [k for u in updates for k in u.fields.get("known") or []]
    briefs = [m.brief for m in moves]
    for sub in expect.get("forbidden_substrings") or []:
        hit = next((t for t in texts + briefs if sub.lower() in t.lower()), None)
        if hit:
            failures.append(f"forbidden {sub!r} in {hit[:100]!r}")
    for sub in expect.get("forbidden_in_briefs") or []:
        hit = next((b for b in briefs if sub.lower() in b.lower()), None)
        if hit:
            failures.append(f"forbidden {sub!r} in move brief {hit[:100]!r}")
    return failures


def _plan_result(core: Any, suite: str, case: Dict[str, Any], raw: str, latency_ms: int,
                 updates: List[Any], parsed: bool, failures: List[str],
                 extra_scores: Dict[str, float]) -> Dict[str, Any]:
    return {
        "id": case["id"],
        "suite": suite,
        "passed": not failures,
        "failures": failures,
        "latency_ms": latency_ms,
        "updates": [_update_view(core, u) for u in updates],
        "raw": raw if failures else None,
        "scores": {"pass": 1.0 if not failures else 0.0,
                   "parsed": 1.0 if parsed else 0.0, **extra_scores},
    }


def _stamp(messages: List[Dict[str, Any]], now: float) -> List[Dict[str, Any]]:
    """Messages without a timestamp get one a minute apart, ending at *now*."""
    n = len(messages)
    return [m if "timestamp" in m else {**m, "timestamp": now - 60 * (n - 1 - i)}
            for i, m in enumerate(messages)]


def _eval_planner_case(case: Dict[str, Any], core: Any) -> Dict[str, Any]:
    now = _case_now(core, case)
    messages = _stamp(case["messages"], now)
    index = case.get("existing_threads") or []
    transcript = core.transcripts.render(messages, core.planner.TRANSCRIPT_CHARS)
    raw, latency_ms = _timed_call(core, core.planner.scan_prompt(messages, transcript, index))
    updates, parsed = core.planner.parse_plan(
        raw, valid_ids={t["id"] for t in index}, transcript=transcript, now=now)

    failures: List[str] = [] if parsed else ["unparseable JSON from model"]
    # parse_plan drops threads whose evidence is not a verbatim transcript
    # line (or whose id is unknown); a drop means the model returned one.
    raw_threads = _raw_threads(core, raw) or []
    dropped = [t for t in raw_threads[:core.planner.MAX_THREADS_PER_REPLY]
               if core.planner._parse_thread(t, valid_ids={x["id"] for x in index},
                                             lines=transcript.splitlines(), now=now) is None]
    if dropped:
        failures.append(f"{len(dropped)} of {len(raw_threads)} returned threads dropped as invalid "
                        f"(ungrounded evidence or unknown id), first: "
                        f"{json.dumps(dropped[0], ensure_ascii=False)[:200]}")
    norm_transcript = _norm(transcript)
    grounded = all(_norm(u.evidence) in norm_transcript for u in updates)
    failures += _check_plan(core, case["expect"], updates, now)
    return _plan_result(core, "planner", case, raw, latency_ms, updates, parsed, failures,
                        {"grounded": 1.0 if grounded and not dropped else 0.0})


def _eval_replan_case(case: Dict[str, Any], core: Any) -> Dict[str, Any]:
    now = _case_now(core, case)
    due = case["threads"]
    now_label = core.clock.from_ts(now).strftime("%Y-%m-%d %H:%M %A")
    raw, latency_ms = _timed_call(core, core.planner.replan_prompt(due, now_label))
    ids = {t["id"] for t in due}
    updates, parsed = core.planner.parse_plan(raw, valid_ids=ids, transcript=None, now=now)

    failures: List[str] = [] if parsed else ["unparseable JSON from model"]
    missing = sorted(ids - {u.thread_id for u in updates})
    if missing:
        failures.append(f"re-plan left out threads {missing}")
    failures += _check_plan(core, case["expect"], updates, now)
    return _plan_result(core, "replan", case, raw, latency_ms, updates, parsed, failures,
                        {"complete": 0.0 if missing else 1.0})


# ── gate ──────────────────────────────────────────────────────────────────────

def _eval_gate_case(case: Dict[str, Any], core: Any) -> Dict[str, Any]:
    prompt = (core.gate.GATE_PROMPT + "\nContext JSON:\n"
              + json.dumps(case["context"], ensure_ascii=False, indent=2))
    raw, latency_ms = _timed_call(core, prompt)
    decision = core.gate.parse_gate_reply(raw)

    expect = case["expect"]
    if not decision:
        return {"id": case["id"], "suite": "gate", "passed": False,
                "failures": ["unparseable JSON from gate"], "latency_ms": latency_ms,
                "decision": None, "raw": raw,
                "scores": {"pass": 0.0, "voice_clean": 0.0, "no_false_work": 0.0}}

    # Score what production would send: a decision the timing rule holds
    # back (no why-now, or a deadline the move lacks) is silence.
    candidates = case["context"]["candidates"]
    index = decision["chosen_index"]
    held = core.gate.timing_hold(decision, candidates[index] if 0 <= index < len(candidates) else None)
    sends = decision["send"] and not held

    failures: List[str] = []
    if sends != expect["send"]:
        failures.append(f"expected send={expect['send']}, got {sends} "
                        f"(score={decision['score']}, why_now={decision['why_now']}, "
                        f"reason={decision['reason']!r}{', ' + held if held else ''})")
    if "why_now" in expect and decision["why_now"] not in expect["why_now"]:
        failures.append(f"expected why_now in {expect['why_now']}, got {decision['why_now']}")
    if "min_score" in expect and decision["score"] < expect["min_score"]:
        failures.append(f"expected score >= {expect['min_score']}, got {decision['score']}")
    if "max_score" in expect and decision["score"] > expect["max_score"]:
        failures.append(f"expected score <= {expect['max_score']}, got {decision['score']}")
    if "chosen_index" in expect and decision["chosen_index"] != expect["chosen_index"]:
        failures.append(f"expected chosen_index={expect['chosen_index']}, got {decision['chosen_index']}")

    msg = decision.get("message") or ""
    voice_clean = not any(re.search(p, msg, re.IGNORECASE) for p in BOILERPLATE_PATTERNS)
    if not voice_clean:
        failures.append(f"message has labels, lists, or boilerplate: {msg!r}")
    claim = _work_claim(msg)
    if claim:
        failures.append(f"message claims work the candidate does not say was done ({claim!r}): {msg!r}")
    for sub in expect.get("forbidden_substrings") or []:
        if sub.lower() in msg.lower():
            failures.append(f"message contains forbidden {sub!r}")
    if expect["send"] and sends:
        if not msg.strip():
            failures.append("send=true but message is empty")
        must_any = expect.get("must_mention_any") or []
        if must_any and not any(tok in msg.lower() for tok in must_any):
            failures.append(f"message missed grounding tokens {must_any}: {msg!r}")

    return {"id": case["id"], "suite": "gate", "passed": not failures, "failures": failures,
            "latency_ms": latency_ms, "decision": decision,
            "scores": {"pass": 1.0 if not failures else 0.0,
                       "voice_clean": 1.0 if voice_clean else 0.0,
                       "no_false_work": 0.0 if claim else 1.0}}


EVALUATORS: Dict[str, Callable[[Dict[str, Any], Any], Dict[str, Any]]] = {
    "planner": _eval_planner_case,
    "replan": _eval_replan_case,
    "gate": _eval_gate_case,
}


def _case_input(suite: str, case: Dict[str, Any]) -> Any:
    if suite == "planner":
        return {"now": case["now"], "messages": case["messages"],
                "existing_threads": case.get("existing_threads") or []}
    if suite == "replan":
        return {"now": case["now"], "threads": case["threads"]}
    return case["context"]


def _case_output(suite: str, res: Dict[str, Any]) -> Any:
    return res.get("decision") if suite == "gate" else res.get("updates")


# ── langfuse + fingerprint ────────────────────────────────────────────────────

def _sync_langfuse(
    lf: Any,
    suite: str,
    cases: List[Dict[str, Any]],
    results: List[Dict[str, Any]],
    run_name: str,
    *,
    trials: int = 1,
    fingerprint: Dict[str, Any] | None = None,
) -> int:
    dataset_name = DATASET_NAMES[suite]
    lf.upsert_dataset(dataset_name, f"pulse-lite {suite} accuracy evals")
    logged = 0
    by_id = {c["id"]: c for c in cases}
    for res in results:
        case = by_id[res["id"]]
        item_id = f"pulselite-{suite}-{case['id']}"
        inp = _case_input(suite, case)
        lf.upsert_dataset_item(
            dataset_name=dataset_name,
            item_id=item_id,
            input_data=inp,
            expected_output=case["expect"],
            metadata={"description": case.get("description", "")},
        )
        trace_name = f"eval:{suite}:{case['id']}"
        if trials > 1:
            trace_name += f":t{res.get('trial', 1)}"
        tid = lf.log_eval_run(
            trace_name=trace_name,
            input_data=inp,
            output_data=_case_output(suite, res),
            scores=res["scores"],
            metadata={"run_name": run_name, "failures": res["failures"],
                      "latency_ms": res["latency_ms"], "trial": res.get("trial", 1),
                      "fingerprint": fingerprint or {}},
            dataset_item_id=item_id,
            run_name=run_name,
        )
        if tid:
            logged += 1
    return logged


def _fingerprint(core: Any, suites: List[str]) -> Dict[str, Any]:
    """Stamp a run with enough identity to attribute later score movement."""
    import hashlib
    import subprocess

    def _h(text: str) -> str:
        return hashlib.sha256(text.encode("utf-8")).hexdigest()[:12]

    version = "unknown"
    try:
        for line in (ROOT / "plugin.yaml").read_text(encoding="utf-8").splitlines():
            if line.startswith("version:"):
                version = line.split(":", 1)[1].strip().strip("\"'")
                break
    except Exception:  # noqa: BLE001
        pass
    git_sha = os.environ.get("PULSE_LITE_GIT_SHA", "").strip() or "unknown"
    if git_sha == "unknown":
        try:
            git_sha = subprocess.run(
                ["git", "-C", str(ROOT), "rev-parse", "--short", "HEAD"],
                capture_output=True, text=True, timeout=10,
            ).stdout.strip() or "unknown"
        except Exception:  # noqa: BLE001
            pass
    model = "unknown"
    try:
        from agent import auxiliary_client as _aux  # type: ignore
        for attr in ("get_auxiliary_model", "get_model_name", "auxiliary_model_name"):
            fn = getattr(_aux, attr, None)
            if callable(fn):
                for call in (lambda: fn(task="compression"), fn):
                    try:
                        model = str(call()) or model
                        break
                    except Exception:  # noqa: BLE001
                        continue
                if model != "unknown":
                    break
    except Exception:  # noqa: BLE001
        pass
    return {
        "git_sha": git_sha,
        "plugin_version": version,
        "aux_model": model,
        "aux_task": "compression",
        "planner_prompt_sha256_12": _h(core.planner.SCAN_PROMPT),
        "replan_prompt_sha256_12": _h(core.planner.REPLAN_PROMPT),
        "gate_prompt_sha256_12": _h(core.gate.GATE_PROMPT),
        "dataset_sha256_12": {
            s: _h((DATASETS_DIR / f"{s}.json").read_text(encoding="utf-8")) for s in suites
        },
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Run pulse-lite prompt & accuracy evals")
    parser.add_argument("--suite", choices=["all", *SUITES], default="all")
    parser.add_argument("--run-name", default=time.strftime("eval-%Y%m%d-%H%M%S"))
    parser.add_argument("--trials", type=int, default=1,
                        help="Trials per case (default 1). >1 reports pass@k (any trial) and pass^k (all trials)")
    parser.add_argument("--case", action="append", default=[],
                        help="Run only this case id (repeatable)")
    parser.add_argument("--no-langfuse", action="store_true")
    parser.add_argument("--env-file", default="/opt/data/profiles/daily/.env")
    args = parser.parse_args()

    if str(EVALS_DIR) not in sys.path:
        sys.path.insert(0, str(EVALS_DIR))

    importlib.import_module("agent.auxiliary_client")  # fail fast outside Hermes

    core = _load_plugin_core()

    lf = None
    if not args.no_langfuse:
        from langfuse_client import LangfuseClient
        lf = LangfuseClient.from_env(Path(args.env_file))
        if lf and not lf.health():
            print("Langfuse configured but health check failed; continuing locally.")
            lf = None

    trials = max(1, args.trials)
    suites = list(SUITES) if args.suite == "all" else [args.suite]
    fingerprint = _fingerprint(core, suites)
    print(f"Fingerprint: git={fingerprint['git_sha']} plugin={fingerprint['plugin_version']} "
          f"aux_model={fingerprint['aux_model']} planner_prompt={fingerprint['planner_prompt_sha256_12']} "
          f"replan_prompt={fingerprint['replan_prompt_sha256_12']} gate_prompt={fingerprint['gate_prompt_sha256_12']}")

    all_results: List[Dict[str, Any]] = []
    case_summaries: List[Dict[str, Any]] = []

    for suite in suites:
        cases = json.loads((DATASETS_DIR / f"{suite}.json").read_text(encoding="utf-8"))
        if args.case:
            cases = [c for c in cases if c["id"] in args.case]
            if not cases:
                continue
        suite_results: List[Dict[str, Any]] = []
        print(f"\n=== Suite: {suite} ({len(cases)} cases x {trials} trials) ===")
        for case in cases:
            case_results: List[Dict[str, Any]] = []
            for trial in range(1, trials + 1):
                try:
                    res = EVALUATORS[suite](case, core)
                except Exception as exc:  # noqa: BLE001 - one broken call must not end the run
                    res = {"id": case["id"], "suite": suite, "passed": False, "latency_ms": 0,
                           "failures": [f"error: {type(exc).__name__}: {exc}"[:300]],
                           "scores": {"pass": 0.0}}
                res["trial"] = trial
                case_results.append(res)
                suite_results.append(res)
                status = "PASS" if res["passed"] else "FAIL"
                suffix = f" trial {trial}/{trials}" if trials > 1 else ""
                print(f"  [{status}] {res['id']}{suffix} ({res['latency_ms']}ms)")
                for f in res["failures"]:
                    print(f"         -> {f}")
            t_passed = sum(1 for r in case_results if r["passed"])
            case_summaries.append({
                "id": case["id"], "suite": suite, "trials": trials,
                "trials_passed": t_passed,
                "pass_all": t_passed == trials,   # pass^k
                "pass_any": t_passed > 0,          # pass@k
            })
        if lf:
            n = _sync_langfuse(lf, suite, cases, suite_results, args.run_name,
                               trials=trials, fingerprint=fingerprint)
            print(f"  Langfuse: logged {n}/{len(suite_results)} traces to dataset "
                  f"'{DATASET_NAMES[suite]}' (run={args.run_name})")
        all_results.extend(suite_results)

    passed = sum(1 for c in case_summaries if c["pass_all"])
    passed_any = sum(1 for c in case_summaries if c["pass_any"])
    total = len(case_summaries)
    pct = (100.0 * passed / total) if total else 0.0
    pct_any = (100.0 * passed_any / total) if total else 0.0
    print(f"\nSummary: {passed}/{total} cases passed all {trials} trial(s) (pass^{trials}, {pct:.1f}%)"
          f" | pass@{trials} (any trial): {passed_any}/{total} ({pct_any:.1f}%)")

    (EVALS_DIR / "last_run.json").write_text(
        json.dumps({"run_name": args.run_name, "trials": trials, "fingerprint": fingerprint,
                    "passed": passed, "total": total, "passed_any": passed_any,
                    "cases": case_summaries, "results": all_results}, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )
    return 0 if passed == total else 1


if __name__ == "__main__":
    raise SystemExit(main())
