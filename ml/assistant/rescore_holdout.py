#!/usr/bin/env python3
"""Re-score eval_holdout_results.json sans rappeler le LLM.

Re-execute les expected_sql (reference) et recalcule l'exactitude de
chaque reponse deja stockee, avec la logique de comparaison corrigee.
"""

import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.stdout.reconfigure(encoding="utf-8")

import assistant  # noqa: E402
from eval_assistant import _norm, nums_of, group_hit  # noqa: E402


def text_variants(t):
    """Variantes d'un texte attendu (dates a points -> tires)."""
    out = {_norm(t)[:40]}
    if re.fullmatch(r"\d{4}\.\d{2}\.\d{2}", t):
        out.add(_norm(t.replace(".", "-"))[:40])
    return {v for v in out if v}


def main():
    questions = {q["id"]: q for q in json.load(open(
        os.path.join(HERE, "eval_holdout.json"), encoding="utf-8"))}
    res = json.load(open(os.path.join(HERE, "eval_holdout_results.json"),
                         encoding="utf-8"))

    rep_exact = [0] * res["reps"]
    unverified = 0
    for q in res["questions"]:
        spec = questions[q["id"]]
        cols, rows, err, _ = assistant.execute_sql(spec["expected_sql"])
        expected_nums, expected_texts = [], []
        if not err and rows:
            expected_nums = nums_of(rows[0])
            # variantes tirets pour les dates a points (2005.06.14)
            for g in expected_nums:
                g |= {v.replace(".", "-") for v in list(g)
                      if re.fullmatch(r"\d{4}\.\d{2}\.\d{2}", v)}
            expected_texts = [
                str(v) for v in rows[0]
                if isinstance(v, str)
                and not re.fullmatch(r"[\d.]+", v)
            ]
        n_exact = 0
        for rep in q["reps"]:
            ans_norm = _norm(rep.get("answer") or "")
            hits = [g for g in expected_nums
                    if group_hit(g, ans_norm)]
            num_ok = len(hits) == len(expected_nums)
            text_ok = all(
                any(v in ans_norm for v in text_variants(t))
                for t in expected_texts
            ) if expected_texts else True
            ok = num_ok and text_ok and bool(
                expected_nums or expected_texts or rows)
            rep["exact_rescored"] = ok
            rep_exact[rep["rep"] - 1] += int(ok)
            unverified += int(not rep.get("verified"))
            n_exact += int(ok)
        q["exact_reps_rescored"] = n_exact
        q["exact_3of3_rescored"] = n_exact == res["reps"]
        print(f"[{q['id']}] {n_exact}/{res['reps']}", flush=True)

    n = res["n_questions"]
    out = {
        "n_questions": n,
        "reps": res["reps"],
        "exact_per_rep": rep_exact,
        "mean_exact_accuracy": round(
            sum(rep_exact) / (n * res["reps"]), 4),
        "questions_exact_3of3": sum(
            1 for q in res["questions"] if q["exact_3of3_rescored"]),
        "unverified_answers": unverified,
        "note": "re-score apres correction de la comparaison "
                "(dates a tires, ids entiers courts) ; reponses LLM "
                "strictement identiques, aucun rappel",
        "questions": res["questions"],
    }
    json.dump(out, open(os.path.join(HERE, "eval_holdout_results.json"),
                        "w", encoding="utf-8"),
              indent=2, ensure_ascii=False, default=str)
    print(json.dumps({k: v for k, v in out.items() if k != "questions"},
                     indent=2))


if __name__ == "__main__":
    main()
