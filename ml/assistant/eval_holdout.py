#!/usr/bin/env python3
"""Evaluation holdout : 15 questions nouvelles, chacune posee 3 fois.

Le SQL de reference est ecrit dans eval_holdout.json AVANT tout appel
assistant et execute directement pour calculer la reponse attendue.
Aucune consigne de l'assistant n'est modifiee pendant cette evaluation.
"""

import json
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.stdout.reconfigure(encoding="utf-8")

import assistant  # noqa: E402
from eval_assistant import _norm, nums_of, group_hit  # noqa: E402

REPS = 3


def check(res, expected_nums, expected_texts):
    ans_norm = _norm(res.get("answer") or "")
    hits = [g for g in expected_nums if group_hit(g, ans_norm)]
    num_ok = len(hits) == len(expected_nums)
    text_hits = [t for t in expected_texts
                 if _norm(t)[:40] in ans_norm]
    ok = num_ok and (not expected_texts or bool(text_hits))
    return ok


def main():
    questions = json.load(open(
        os.path.join(HERE, "eval_holdout.json"), encoding="utf-8"))
    out = {"n_questions": len(questions), "reps": REPS,
           "questions": []}
    rep_exact = [0] * REPS
    unverified = 0
    total_time = 0.0
    n_calls = 0

    for q in questions:
        cols, rows, err, _ = assistant.execute_sql(q["expected_sql"])
        expected_nums, expected_texts = [], []
        if not err and rows:
            expected_nums = nums_of(rows[0])
            expected_texts = [
                str(v) for v in rows[0]
                if isinstance(v, str)
                and not __import__("re").fullmatch(r"[\d.]+", v)
            ]
        entry = {"id": q["id"], "question": q["question"],
                 "expected_sql": q["expected_sql"],
                 "expected_first_row": [str(v) for v in rows[0]]
                 if rows else None,
                 "reps": []}
        for rep in range(REPS):
            t0 = time.time()
            try:
                res = assistant.ask(q["question"])
            except Exception as e:
                res = {"answer": f"ERREUR : {e}", "sql": None,
                       "verified": False, "elapsed_s": 0}
            elapsed = res.get("elapsed_s", round(time.time() - t0, 2))
            ok = check(res, expected_nums, expected_texts)
            rep_exact[rep] += int(ok)
            unverified += int(not res.get("verified"))
            total_time += elapsed
            n_calls += 1
            entry["reps"].append({
                "rep": rep + 1, "exact": ok,
                "verified": res.get("verified"),
                "elapsed_s": elapsed,
                "sql": res.get("sql"),
                "answer": res.get("answer"),
            })
            print(f"[{q['id']} r{rep+1}] exact={ok} "
                  f"verified={res.get('verified')} {elapsed}s",
                  flush=True)
        n_exact = sum(r["exact"] for r in entry["reps"])
        entry["exact_reps"] = n_exact
        entry["exact_3of3"] = n_exact == REPS
        out["questions"].append(entry)
        json.dump(out, open(os.path.join(HERE, "eval_holdout_results.json"),
                            "w", encoding="utf-8"),
                  indent=2, ensure_ascii=False, default=str)

    out["exact_per_rep"] = rep_exact
    out["mean_exact_accuracy"] = round(
        sum(rep_exact) / (len(questions) * REPS), 4)
    out["questions_exact_3of3"] = sum(
        1 for q in out["questions"] if q["exact_3of3"])
    out["unverified_answers"] = unverified
    out["total_llm_calls"] = n_calls
    out["mean_elapsed_s"] = round(total_time / max(n_calls, 1), 2)

    json.dump(out, open(os.path.join(HERE, "eval_holdout_results.json"),
                        "w", encoding="utf-8"),
              indent=2, ensure_ascii=False, default=str)
    print(json.dumps({k: v for k, v in out.items() if k != "questions"},
                     indent=2))


if __name__ == "__main__":
    main()
