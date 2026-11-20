#!/usr/bin/env python3
"""Evaluation de l'assistant sur eval_questions.json.

Pour chaque question :
  1. la reponse attendue est calculee directement en SQL (expected_sql) ;
  2. assistant.ask() produit reponse + SQL execute + flag 'verifiee' ;
  3. on verifie que chaque nombre de la reponse attendue apparait dans
     la reponse de l'assistant (normalisation espaces/virgules) ;
  4. agregats : exactitude, nb de reponses 'non verifiees', temps moyen.
"""

import json
import numbers
import os
import re
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.stdout.reconfigure(encoding="utf-8")

import assistant  # noqa: E402


def _norm(s):
    s = str(s).replace("\u202f", " ").replace(" ", "")
    for d in ("‑", "–", "—", "−"):
        s = s.replace(d, "-")
    s = re.sub(r",(?=\d)", ".", s)
    return s.replace(",", "")


def nums_of(row):
    """Retourne une liste de groupes de variantes : chaque groupe
    correspond a UNE valeur attendue et contient ses representations
    possibles (.4f, .6f, precision complete, entier)."""
    groups = []
    for v in row:
        variants = set()
        if isinstance(v, numbers.Number) and not isinstance(v, bool):
            f = float(v)
            variants.update([f"{f:.10g}", f"{f:.6f}", f"{f:.4f}"])
            if f == int(f):
                variants.add(str(int(f)))
        elif isinstance(v, str) and re.fullmatch(r"[\d.]+", v):
            variants.add(v)
        normed = {_norm(x) for x in variants if len(_norm(x)) >= 2}
        # les entiers courts (ex. family_id=4) sont gardes tels quels
        if isinstance(v, numbers.Number) and not isinstance(v, bool) \
                and float(v) == int(float(v)):
            normed.add(str(int(float(v))))
        if normed:
            groups.append(normed)
    return groups


def group_hit(group, ans_norm):
    flat = ans_norm.replace(".", "")
    for v in group:
        if v in ans_norm or v.replace(".", "") in flat:
            return True
    return False


def main():
    questions = json.load(open(
        os.path.join(HERE, "eval_questions.json"), encoding="utf-8"))
    results = []
    for q in questions:
        t0 = time.time()
        # attendu calcule en SQL
        cols, rows, err, _ = assistant.execute_sql(q["expected_sql"])
        expected_nums, expected_texts = [], []
        if not err and rows:
            expected_nums = nums_of(rows[0])
            expected_texts = [
                str(v) for v in rows[0]
                if isinstance(v, str) and not re.fullmatch(r"[\d.]+", v)
            ]
        # assistant
        try:
            res = assistant.ask(q["question"])
        except Exception as e:
            res = {"question": q["question"], "answer": f"ERREUR : {e}",
                   "sql": None, "verified": False, "elapsed_s": 0}
        ans_norm = _norm(res["answer"])
        hits = [g for g in expected_nums if group_hit(g, ans_norm)]
        num_ok = len(hits) == len(expected_nums)
        text_hits = [t for t in expected_texts
                     if _norm(t)[:40] in ans_norm]
        ok = num_ok and (not expected_texts or bool(text_hits))
        results.append({
            "id": q["id"],
            "question": q["question"],
            "expected_sql": q["expected_sql"],
            "expected_first_row": rows[0] if rows else None,
            "sql": res.get("sql"),
            "answer": res.get("answer"),
            "verified": res.get("verified"),
            "exact": ok,
            "num_hits": len(hits),
            "n_expected_nums": len(expected_nums),
            "expected_nums": [sorted(g) for g in expected_nums],
            "elapsed_s": res.get("elapsed_s", round(time.time() - t0, 2)),
        })
        print(f"[{q['id']}] exact={ok} verified={res.get('verified')} "
              f"{res.get('elapsed_s')}s", flush=True)
        if not ok:
            print(f"    expected: {rows[0] if rows else err}",
                  flush=True)
            print(f"    sql: {res.get('sql')}", flush=True)
            print(f"    answer: {(res.get('answer') or '')[:300]}",
                  flush=True)
        json.dump({"results": results},
                  open(os.path.join(HERE, "eval_results_partial.json"),
                       "w", encoding="utf-8"),
                  indent=2, ensure_ascii=False, default=str)

    n = len(results)
    exact = sum(1 for r in results if r["exact"])
    unverified = sum(1 for r in results if not r["verified"])
    mean_t = sum(r["elapsed_s"] for r in results) / n
    out = {
        "n_questions": n,
        "exact_count": exact,
        "exact_accuracy": round(exact / n, 4),
        "unverified_count": unverified,
        "mean_elapsed_s": round(mean_t, 2),
        "results": results,
    }
    def _ser(o):
        if isinstance(o, (list, tuple)):
            return [str(v) for v in o]
        return str(o)
    results_ser = []
    for r in results:
        r = dict(r)
        r["expected_first_row"] = (
            [_ser(v) for v in r["expected_first_row"]]
            if r["expected_first_row"] is not None else None)
        results_ser.append(r)
    out["results"] = results_ser
    path = os.path.join(HERE, "eval_results.json")
    json.dump(out, open(path, "w", encoding="utf-8"),
              indent=2, ensure_ascii=False)
    print(json.dumps({k: v for k, v in out.items() if k != "results"},
                     indent=2))


if __name__ == "__main__":
    main()
