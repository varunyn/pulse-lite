"""Prompt & code accuracy eval suite for hermes-pulse-lite.

Run inside the Hermes container (or any environment where agent.auxiliary_client
is importable):
  python3 evals/run_evals.py
  python3 evals/run_evals.py --suite gate --run-name gate-v2
  python3 evals/run_evals.py --no-langfuse
  python3 evals/run_evals.py --trials 3   # reliability: reports pass@k and pass^k

Each run writes last_run.json with a fingerprint (git sha, prompt hashes,
dataset hashes, plugin version) so score movement can be attributed to a
specific change rather than guessed.
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import os
import re
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Tuple

ROOT = Path(__file__).resolve().parent.parent
EVALS_DIR = Path(__file__).resolve().parent
DATASETS_DIR = EVALS_DIR / "datasets"

BOILERPLATE_PATTERNS = (
    r"\[promise\]",
    r"\[commitment\]",
    r"\[watch\]",
    r"\[curiosity\]",
    r"say the word and i'll dig",
    r"(?m)^\s*1\.\s+\[",
)


def _load_plugin_core(name: str = "pulse_lite_eval") -> Any:
    """The plugin's `core` package, loaded from this repo checkout."""
    spec = importlib.util.spec_from_file_location(
        name, ROOT / "__init__.py", submodule_search_locations=[str(ROOT)])
    assert spec and spec.loader
    pkg = importlib.util.module_from_spec(spec)
    sys.modules[name] = pkg
    spec.loader.exec_module(pkg)
    for module in ("extraction", "gate", "llm", "transcripts"):
        importlib.import_module(f"{name}.core.{module}")
    return pkg.core


def _norm(text: str) -> str:
    return re.sub(r"\s+", " ", text.lower()).strip()


def _eval_extraction_case(case: Dict[str, Any], core: Any, call_llm: Any) -> Dict[str, Any]:
    messages = case["messages"]
    transcript = core.transcripts.render(messages, core.extraction.TRANSCRIPT_CHARS)
    prompt = core.extraction.scan_prompt(messages, transcript)
    t0 = time.time()
    resp = call_llm(task="compression", messages=[{"role": "user", "content": prompt}])
    latency_ms = int((time.time() - t0) * 1000)
    raw = core.llm.text_of(resp)
    items, parsed = core.extraction.parse_items(raw)

    expect = case["expect"]
    failures: List[str] = []
    if not parsed:
        failures.append("unparseable JSON from model")

    if "max_items" in expect and len(items) > expect["max_items"]:
        failures.append(f"expected <= {expect['max_items']} items, got {len(items)}")
    if "min_items" in expect and len(items) < expect["min_items"]:
        failures.append(f"expected >= {expect['min_items']} items, got {len(items)}")

    kinds = {it["kind"] for it in items}
    for req_kind in expect.get("required_kinds") or []:
        if req_kind not in kinds:
            failures.append(f"missing required kind '{req_kind}' (got {sorted(kinds)})")

    if "due_prefix" in expect:
        if not any(str(it.get("due") or "").startswith(expect["due_prefix"]) for it in items):
            failures.append(f"missing due starting with '{expect['due_prefix']}'")

    if "explicit" in expect:
        want_exp = 1 if expect["explicit"] else 0
        if not any(it.get("explicit") == want_exp for it in items):
            failures.append(f"missing explicit={expect['explicit']}")

    # Evidence grounding: every extracted item's evidence must appear in transcript
    norm_transcript = _norm(transcript)
    ungrounded = [
        it["evidence"] for it in items
        if _norm(it.get("evidence") or "") not in norm_transcript
    ]
    if ungrounded:
        failures.append(f"ungrounded evidence: {ungrounded[0][:80]!r}")

    return {
        "id": case["id"],
        "suite": "extraction",
        "passed": len(failures) == 0,
        "failures": failures,
        "latency_ms": latency_ms,
        "items": items,
        "scores": {
            "pass": 1.0 if not failures else 0.0,
            "grounded": 1.0 if not ungrounded else 0.0,
        },
    }


def _eval_gate_case(case: Dict[str, Any], core: Any, call_llm: Any) -> Dict[str, Any]:
    prompt = (
        core.gate.GATE_PROMPT
        + "\nContext JSON:\n"
        + json.dumps(case["context"], ensure_ascii=False, indent=2)
    )
    t0 = time.time()
    resp = call_llm(task="compression", messages=[{"role": "user", "content": prompt}])
    latency_ms = int((time.time() - t0) * 1000)
    raw = core.llm.text_of(resp)
    decision = core.gate.parse_gate_reply(raw)

    expect = case["expect"]
    failures: List[str] = []
    if not decision:
        return {
            "id": case["id"],
            "suite": "gate",
            "passed": False,
            "failures": ["unparseable JSON from gate"],
            "latency_ms": latency_ms,
            "decision": None,
            "scores": {"pass": 0.0, "voice_clean": 0.0},
        }

    if decision["send"] != expect["send"]:
        failures.append(f"expected send={expect['send']}, got {decision['send']} (score={decision['score']})")
    if "min_score" in expect and decision["score"] < expect["min_score"]:
        failures.append(f"expected score >= {expect['min_score']}, got {decision['score']}")
    if "max_score" in expect and decision["score"] > expect["max_score"]:
        failures.append(f"expected score <= {expect['max_score']}, got {decision['score']}")
    if "chosen_index" in expect and decision["chosen_index"] != expect["chosen_index"]:
        failures.append(f"expected chosen_index={expect['chosen_index']}, got {decision['chosen_index']}")

    msg = decision.get("message") or ""
    voice_clean = not any(re.search(pat, msg, re.IGNORECASE) for pat in BOILERPLATE_PATTERNS)
    if not voice_clean:
        failures.append("message contains forbidden robotic/checklist boilerplate")

    if expect["send"]:
        if not msg.strip():
            failures.append("send=true but message is empty")
        must_any = expect.get("must_mention_any") or []
        if must_any and not any(tok in msg.lower() for tok in must_any):
            failures.append(f"message missed grounding tokens {must_any}")

    return {
        "id": case["id"],
        "suite": "gate",
        "passed": len(failures) == 0,
        "failures": failures,
        "latency_ms": latency_ms,
        "decision": decision,
        "scores": {
            "pass": 1.0 if not failures else 0.0,
            "voice_clean": 1.0 if voice_clean else 0.0,
        },
    }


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
    dataset_name = f"pulse-lite-{suite}-v1"
    lf.upsert_dataset(dataset_name, f"pulse-lite {suite} accuracy evals")
    logged = 0
    by_id = {c["id"]: c for c in cases}
    for res in results:
        case = by_id[res["id"]]
        item_id = f"pulselite-{suite}-{case['id']}"
        inp = case.get("messages") if suite == "extraction" else case.get("context")
        lf.upsert_dataset_item(
            dataset_name=dataset_name,
            item_id=item_id,
            input_data=inp,
            expected_output=case["expect"],
            metadata={"description": case.get("description", "")},
        )
        out = res.get("items") if suite == "extraction" else res.get("decision")
        trace_name = f"eval:{suite}:{case['id']}"
        if trials > 1:
            trace_name += f":t{res.get('trial', 1)}"
        tid = lf.log_eval_run(
            trace_name=trace_name,
            input_data=inp,
            output_data=out,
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
        "gate_prompt_sha256_12": _h(core.gate.GATE_PROMPT),
        "extraction_prompt_sha256_12": _h(core.extraction.PROMPT),
        "dataset_sha256_12": {
            s: _h((DATASETS_DIR / f"{s}.json").read_text(encoding="utf-8")) for s in suites
        },
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Run pulse-lite prompt & accuracy evals")
    parser.add_argument("--suite", choices=["all", "extraction", "gate"], default="all")
    parser.add_argument("--run-name", default=time.strftime("eval-%Y%m%d-%H%M%S"))
    parser.add_argument("--trials", type=int, default=1,
                        help="Trials per case (default 1). >1 reports pass@k (any trial) and pass^k (all trials)")
    parser.add_argument("--no-langfuse", action="store_true")
    parser.add_argument("--env-file", default="/opt/data/profiles/daily/.env")
    args = parser.parse_args()

    if str(EVALS_DIR) not in sys.path:
        sys.path.insert(0, str(EVALS_DIR))

    from agent.auxiliary_client import call_llm  # type: ignore

    core = _load_plugin_core()

    lf = None
    if not args.no_langfuse:
        from langfuse_client import LangfuseClient
        lf = LangfuseClient.from_env(Path(args.env_file))
        if lf and not lf.health():
            print("Langfuse configured but health check failed; continuing locally.")
            lf = None

    trials = max(1, args.trials)
    suites = ["extraction", "gate"] if args.suite == "all" else [args.suite]
    fingerprint = _fingerprint(core, suites)
    print(f"Fingerprint: git={fingerprint['git_sha']} plugin={fingerprint['plugin_version']} "
          f"aux_model={fingerprint['aux_model']} gate_prompt={fingerprint['gate_prompt_sha256_12']}")

    all_results: List[Dict[str, Any]] = []
    case_summaries: List[Dict[str, Any]] = []

    for suite in suites:
        cases = json.loads((DATASETS_DIR / f"{suite}.json").read_text(encoding="utf-8"))
        suite_results: List[Dict[str, Any]] = []
        print(f"\n=== Suite: {suite} ({len(cases)} cases x {trials} trials) ===")
        for case in cases:
            case_results: List[Dict[str, Any]] = []
            for trial in range(1, trials + 1):
                if suite == "extraction":
                    res = _eval_extraction_case(case, core, call_llm)
                else:
                    res = _eval_gate_case(case, core, call_llm)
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
            print(f"  Langfuse: logged {n}/{len(suite_results)} traces to dataset 'pulse-lite-{suite}-v1' (run={args.run_name})")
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
                    "cases": case_summaries, "results": all_results}, indent=2),
        encoding="utf-8",
    )
    return 0 if passed == total else 1


if __name__ == "__main__":
    raise SystemExit(main())
