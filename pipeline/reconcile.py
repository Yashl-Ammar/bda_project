"""
Reconciliation (pipeline step 11): merge near-duplicate templates with MinHash/LSH.

When partitions parse with separate (or late-synced) caches, the same event
can end up with slightly different templates in different partitions, e.g.
`Connection from <*> port 22` and `Connection from 10.0.0.1 port <*>`. This
step runs once on the driver over the distinct predicted templates (a few
thousand at most), after parsing, with no LLM:

1. Candidates: MinHash over each template's *constant* tokens (variables
   dropped), MinHashLSH at `reconcile_jaccard_threshold`; only templates with
   the same number of tokens are compared.
2. Verification: two templates are *compatible* if no position holds two
   different constants (a variable agrees with anything) and the shared
   constants are at least `threshold` of the positions where either has a
   constant. `Connection from <*> port 22` and `Connection from 10.0.0.1 port
   <*>` are compatible; `Failed password for <*>` and `Accepted password for
   <*>` are not (different constants in one position).
3. Merge: components are joined only if every member of one is compatible
   with every member of the other, so a chain A~B~C cannot merge A and C when
   they conflict. The merged template keeps the constants all members agree
   on and has a variable elsewhere.

Output: {old regex: new regex}. Templates not merged map to themselves.
"""

from __future__ import annotations

import re

VAR = "<*>"


def _template(rx: str) -> str:
    from pipeline.scoring import regex_to_template
    return regex_to_template(rx)


def _to_regex(template: str) -> str:
    """<*> template -> LibreLog-style regex (variables as (.*?)), anchored."""
    parts = template.split(VAR)
    return "^" + "(.*?)".join(re.escape(p) for p in parts) + "$"


def _is_var(tok: str) -> bool:
    return VAR in tok


def compatibility(a: list, b: list) -> float:
    """0 if a and b conflict (different length, or two different constants in one
    position); else shared constants / positions where either has a constant."""
    if len(a) != len(b) or not a:
        return 0.0
    shared = either = 0
    for x, y in zip(a, b):
        vx, vy = _is_var(x), _is_var(y)
        if not vx and not vy:
            if x != y:
                return 0.0
            shared += 1
            either += 1
        elif not (vx and vy):
            either += 1
    return shared / either if either else 0.0


def reconcile(regexes, threshold: float = 0.5, num_perm: int = 64) -> tuple[dict, dict]:
    from datasketch import MinHash, MinHashLSH
    regexes = sorted({r for r in regexes if isinstance(r, str) and r})
    toks = {}
    for rx in regexes:
        try:
            toks[rx] = _template(rx).split()
        except ValueError:            # unusual regex: leave it alone
            continue
    keys = [rx for rx in regexes if rx in toks and toks[rx]]
    parent = {rx: rx for rx in keys}
    members = {rx: [rx] for rx in keys}

    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def union_if_compatible(x, y) -> bool:
        a, b = find(x), find(y)
        if a == b:
            return False
        if any(compatibility(toks[p], toks[q]) < threshold for p in members[a] for q in members[b]):
            return False
        a, b = min(a, b), max(a, b)
        parent[b] = a
        members[a] += members.pop(b)
        return True

    by_len = {}
    for rx in keys:
        by_len.setdefault(len(toks[rx]), []).append(rx)
    candidates = verified = 0
    for _, group in by_len.items():
        if len(group) < 2:
            continue
        lsh = MinHashLSH(threshold=threshold, num_perm=num_perm)
        for i, rx in enumerate(group):
            m = MinHash(num_perm=num_perm, seed=1)
            const = [t for t in toks[rx] if not _is_var(t)] or ["<all-variable>"]
            m.update_batch([t.encode() for t in const])
            for other in lsh.query(m):
                candidates += 1
                if compatibility(toks[rx], toks[other]) >= threshold:
                    verified += 1
                    union_if_compatible(rx, other)
            lsh.insert(rx, m)

    mapping = {rx: rx for rx in regexes}
    merged_components = 0
    for root in {find(rx) for rx in keys}:
        group = members[root]
        if len(group) == 1:
            continue
        merged_components += 1
        cols = zip(*(toks[m] for m in group))
        tmpl = " ".join(c[0] if all(x == c[0] for x in c) and not _is_var(c[0]) else VAR for c in cols)
        new = _to_regex(tmpl)
        for m in group:
            mapping[m] = new
    info = {"templates_before": len(regexes),
            "templates_after": len(set(mapping.values())),
            "merged_components": merged_components,
            "lsh_candidates": candidates, "verified_pairs": verified,
            "threshold": threshold, "num_perm": num_perm}
    return mapping, info
