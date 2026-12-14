"""
search.py - fuzzy search over table and column names.

A name is scored 0-100 against the query:
    100  exactly the query              90  starts with the query         ~78  contains the query
     72  every word of the query starts a word of the name (so "event type" finds event_type_name)
  <=70  looks similar (tolerates typos: "custmer" finds "customer")
Results below min_score are dropped. Everything runs in Python over the catalog (a few hundred names at
most), so it needs no database extension.
"""

import difflib
import re


def words(text):
    return re.findall(r"[a-z0-9]+", text.lower())


def score_name(query, name):
    q, n = query.lower().strip(), name.lower()
    if not q:
        return 0.0
    if n == q:
        return 100.0
    if n.startswith(q):
        return 90.0
    if q in n:
        return 80.0 - min(10, n.index(q)) * 0.4          # earlier in the name is better
    q_words, n_words = words(q), words(n)
    if q_words and all(any(nw.startswith(qw) for nw in n_words) for qw in q_words):
        return 72.0
    best = max(difflib.SequenceMatcher(None, q, candidate).ratio() for candidate in [n, *n_words])
    return best * 70 if best >= 0.8 else 0.0


def search(tables, columns, query, limit=50, min_score=50.0, kind=None, in_descriptions=False):
    """tables: dicts with schema/name/(description, comment); columns: dicts with schema/table/name/(description, comment).
    Returns matches best first. Each is {kind, schema, table, column, name, score, matched}."""
    query = query.strip()
    if not query:
        return []
    results = []

    def consider(item, field_name, texts, extra):
        score = max((score_name(query, t) for t in texts), default=0.0)
        matched = "name"
        if in_descriptions and score < min_score:
            hay = " ".join(filter(None, [item.get("description"), item.get("comment")])).lower()
            if query.lower() in hay:
                score, matched = 40.0, "description"
        if score >= min_score or (matched == "description" and score > 0):
            results.append({**extra, "score": round(score, 1), "matched": matched})

    if kind in (None, "table"):
        for t in tables:
            consider(t, "name", [t["name"], f"{t['schema']}.{t['name']}"],
                     {"kind": "table", "schema": t["schema"], "table": t["name"], "column": None, "name": t["name"]})
    if kind in (None, "column"):
        for c in columns:
            consider(c, "name", [c["name"]],
                     {"kind": "column", "schema": c["schema"], "table": c["table"], "column": c["name"], "name": c["name"]})
    results.sort(key=lambda r: (-r["score"], r["kind"] != "table", r["schema"], r["table"], r["column"] or ""))
    return results[:limit]
