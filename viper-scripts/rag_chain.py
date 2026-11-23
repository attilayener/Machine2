r"""rag_chain.py — an actual retrieval chain, and the log the GUI has been waiting on.

THE PANEL WAS NEVER BROKEN. THERE WAS NOTHING TO SHOW.

MoeGUI reads `SELECT ts, query, total_s, stages FROM rag_chain_log` out of
telemetry.db. That table has 0 rows and has always had 0 rows, because nothing
in the codebase writes it -- db_guardian.py mentions it only to cap its size.
Searching for a retrieval implementation turns up none either.

What does exist is agent_squiggly's `rag_probes` in squiggly/catalog.db: 14,800
rows of path + tokens + summary + `embedding_stub`. The stub is a 24-character
hex digest, not a vector, so it cannot be compared to anything. The index was
scaffolding that never got its second half.

So this file is that second half:

  embed    real 768-dim vectors from nomic-embed-text (already pulled locally)
  store    vectors in their own database, NOT catalog.db -- agent_squiggly holds
           that file open and writes to it continuously; a long indexing run
           would fight it for the write lock
  query    cosine over the stored vectors, top-k
  log      every query to rag_chain_log with per-stage timings, which is what
           finally puts rows in front of the GUI

Vectors are float32 bytes, 3 KB a row, ~45 MB for the full index. A row is
re-embedded only when the summary it came from changes, so re-running `index`
is cheap and interruptible -- it picks up where it stopped.

  python rag_chain.py index --limit 200   embed the next 200 unindexed rows
  python rag_chain.py index               embed everything outstanding
  python rag_chain.py query "exec gate"   retrieve, and write a rag_chain_log row
  python rag_chain.py status              how much of the corpus is indexed
"""
import array
import hashlib
import json
import os
import sqlite3
import sys
import time
import urllib.request

CATALOG = r"C:\Viper\databases\squiggly\catalog.db"
VECTORS = r"C:\Viper\databases\rag\vectors.db"
TELEMETRY = r"C:\Viper\databases\telemetry\telemetry.db"

EMBED_MODEL = "nomic-embed-text"   # an embedder, not a chat model -- 768 dims
EMBED_URL = "http://127.0.0.1:11434/api/embeddings"
DIM = 768


def _connect(path, ro=False):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    if ro:
        return sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=10)
    con = sqlite3.connect(path, timeout=30)
    # WAL so a reader (the GUI, or agent_squiggly) is never blocked by indexing.
    con.execute("PRAGMA journal_mode=WAL")
    return con


# The embedder runs on CPU, deliberately, and it is 35x FASTER that way.
#
# Measured on this box (Quadro 4000, 3 GB) with nomic-embed-text, 3 trials each:
#
#            chars     GPU (default)          CPU (num_gpu=0)
#              400     13.3s 10.0s 10.0s       5.8s 0.3s 0.3s
#              800     20.9s  500  19.3s       0.5s 0.4s 0.4s
#             1200      500  20.4s  500        0.6s 0.6s 0.6s
#             2000      500  31.4s  500        1.0s 1.0s 1.0s
#
# Two faults, one cause. Anything past ~300 chars spilled the 3 GB card, so it
# ran partly offloaded -- slower than plain CPU -- and past ~600 chars it ran
# out of VRAM outright and Ollama returned HTTP 500. The 500s alternated, which
# is what made them look content-dependent: the SAME chunk succeeded in one
# document and failed in another, so the obvious reading was "bad text", and
# the obvious fix would have been to sanitise input that was never the problem.
#
# This is scoped to the embedder on purpose. It is NOT a claim about models in
# general -- tinyllama:1.1b is fine on this card and qwen genuinely wants some
# GPU. It is a claim about a 768-dim embedder batching more than 3 GB holds.
EMBED_OPTIONS = {"num_gpu": 0, "num_thread": 4}


def embed(text):
    body = json.dumps({"model": EMBED_MODEL, "prompt": text[:8000],
                       "options": EMBED_OPTIONS}).encode()
    r = urllib.request.Request(EMBED_URL, data=body,
                               headers={"Content-Type": "application/json"})
    import model_lock                          # cellular mic, Chris 2026-09-29
    with model_lock.mic(EMBED_MODEL, tier=3, reason="rag_chain"), \
            urllib.request.urlopen(r, timeout=120) as resp:
        v = json.loads(resp.read().decode())["embedding"]
    if len(v) != DIM:
        raise ValueError(f"expected {DIM} dims, got {len(v)}")
    return v


def _pack(vec):
    return array.array("f", vec).tobytes()


def _unpack(blob):
    a = array.array("f")
    a.frombytes(blob)
    return a


def _sig(text):
    """Re-embed only when the source text actually changed."""
    return hashlib.sha256((text or "").encode("utf-8", "replace")).hexdigest()[:16]


def _ensure_vectors(con):
    con.execute("""CREATE TABLE IF NOT EXISTS rag_vectors (
        path TEXT PRIMARY KEY, ts TEXT, sig TEXT, dim INTEGER, vec BLOB)""")
    con.commit()


def _ensure_log(con):
    # Exactly the columns MoeGUI selects, plus hits for context.
    con.execute("""CREATE TABLE IF NOT EXISTS rag_chain_log (
        id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT, query TEXT,
        total_s REAL, stages TEXT, hits INTEGER DEFAULT 0)""")
    con.commit()


def _corpus():
    """(path, text) from squiggly's index. Read-only -- that file has a live writer."""
    con = _connect(CATALOG, ro=True)
    rows = con.execute(
        "SELECT path, COALESCE(summary,'') FROM rag_probes "
        "WHERE summary IS NOT NULL AND length(summary) > 20").fetchall()
    con.close()
    # rag_probes holds duplicates -- the same file indexed under several roots.
    # Keep one row per path so the vector store does not pay for them twice.
    seen, out = set(), []
    for p, s in rows:
        if p not in seen:
            seen.add(p)
            out.append((p, s))
    return out


def index(limit=None):
    corpus = _corpus()
    vcon = _connect(VECTORS)
    _ensure_vectors(vcon)
    have = {p: s for p, s in vcon.execute("SELECT path, sig FROM rag_vectors")}

    todo = [(p, t) for p, t in corpus if have.get(p) != _sig(t)]
    print(f"corpus {len(corpus)} unique paths | already current {len(corpus) - len(todo)} "
          f"| to embed {len(todo)}")
    if limit:
        todo = todo[:limit]
        print(f"limited to {len(todo)} this run")
    if not todo:
        vcon.close()
        return 0

    t0, done, failed = time.time(), 0, 0
    for i, (path, text) in enumerate(todo, 1):
        try:
            v = embed(text)
        except Exception as e:
            failed += 1
            if failed <= 3:
                print(f"  embed failed for {os.path.basename(path)}: "
                      f"{type(e).__name__}: {str(e)[:70]}")
            continue
        vcon.execute(
            "INSERT INTO rag_vectors(path,ts,sig,dim,vec) VALUES(?,?,?,?,?) "
            "ON CONFLICT(path) DO UPDATE SET ts=excluded.ts, sig=excluded.sig, "
            "dim=excluded.dim, vec=excluded.vec",
            (path, time.strftime("%Y-%m-%dT%H:%M:%S"), _sig(text), DIM, _pack(v)))
        done += 1
        if i % 50 == 0:
            vcon.commit()
            rate = i / max(time.time() - t0, 0.01)
            left = (len(todo) - i) / max(rate, 0.001)
            print(f"  {i}/{len(todo)}  {rate:.1f}/s  ~{left/60:.0f} min left")
    vcon.commit()
    vcon.close()
    print(f"\nembedded {done}, failed {failed}, {time.time()-t0:.0f}s")
    return 0 if not failed else 1


def _cosine_topk(qv, rows, k):
    try:
        import numpy as np
    except ImportError:
        # no numpy wheel on this interpreter -- retrieval must still work
        return _cosine_topk_pure(qv, rows, k)
    if not rows:
        return []
    q = np.asarray(qv, dtype=np.float32)
    q /= (np.linalg.norm(q) or 1.0)
    M = np.frombuffer(b"".join(r[1] for r in rows), dtype=np.float32).reshape(len(rows), DIM)
    norms = np.linalg.norm(M, axis=1)
    norms[norms == 0] = 1.0
    scores = (M @ q) / norms
    top = np.argsort(-scores)[:k]
    return [(rows[i][0], float(scores[i])) for i in top]


def _cosine_topk_pure(qv, rows, k):
    """numpy-free twin of _cosine_topk: q normalised, zero-norm rows guarded."""
    if not rows:
        return []
    q = [float(x) for x in qv]
    qn = sum(x * x for x in q) ** 0.5 or 1.0
    q = [x / qn for x in q]
    scored = []
    for path, blob in rows:
        v = array.array("f")
        v.frombytes(blob)
        vn = sum(x * x for x in v) ** 0.5 or 1.0
        scored.append((sum(a * x for a, x in zip(q, v)) / vn, path))
    top = sorted(range(len(scored)), key=lambda i: -scored[i][0])[:k]
    return [(scored[i][1], float(scored[i][0])) for i in top]


_CANON_CACHE = {}


def _canonical(paths):
    """Which copy of a duplicated document is THE copy.

    This used to rank by PATH -- prefer C:\\Viper, then the shallowest -- which
    answers the question by ignoring it. Path preference says where files live;
    the question is which copy is CURRENT.

    So it defers to merge_strategy: ports > vars > size. Two files can share a
    vector without sharing content, because the legacy squiggly rows were
    embedded from a one-line SUMMARY rather than the file, and two drifted
    copies easily summarise the same. Those are exactly the cases where picking
    the wrong one hands back a stale port.

    Cached on the group, because the same duplicate sets recur on every query
    and the decision needs to read the files off disk. Falls back to the old
    path ordering if merge_strategy cannot be imported -- retrieval must not
    fail because a helper is missing.
    """
    if len(paths) == 1:
        return paths[0]
    key = tuple(sorted(paths))
    if key in _CANON_CACHE:
        return _CANON_CACHE[key]
    try:
        import merge_strategy
        pick = merge_strategy.canonical(list(key)) or key[0]
    except Exception:
        pick = sorted(key, key=lambda p: (0 if p.upper().startswith(r"C:\VIPER") else 1,
                                          p.count("\\"), len(p)))[0]
    _CANON_CACHE[key] = pick
    return pick


def _merge_duplicates(rows):
    """Collapse rows whose VECTOR is byte-identical. Returns (rows, n_removed).

    The store is keyed by path, correctly -- but the same document lives at
    several paths, so the same document occupies several rows. A top-8 then
    spends four slots restating one answer and drops four different ones. The
    duplicates are invisible in the scores precisely BECAUSE they are perfect:
    hive_daemon.py returned 0.702 twice and MASTERPLAN.md 0.496 twice, and an
    identical score repeated is the signature of one document counted twice,
    not of two documents agreeing.

    Identity is the vector bytes, not the path or the text, because that is
    what makes the two rows interchangeable to every downstream consumer. This
    merges for the ANSWER only; nothing is removed from the store, so both
    paths remain indexed and either can still be looked up directly.
    """
    best, order = {}, []
    for path, vec in rows:
        h = hashlib.sha256(vec).digest()
        if h in best:
            best[h].append(path)
        else:
            best[h] = [path]
            order.append((h, vec))
    out = [(_canonical(best[h]), vec) for h, vec in order]
    return out, len(rows) - len(out)


def retrieve(text, k=8):
    """(hits, stages) -- the search with no printing and no logging.

    Split out of query() so other modules can actually USE retrieval. query()
    printed its hits and returned 0, so the only way to consume a result was to
    parse stdout; every caller that wanted grounding re-implemented cosine
    search instead, against its own copy of the vectors.
    """
    stages, t0 = {}, time.time()

    t = time.time()
    qv = embed(text)
    stages["embed_s"] = round(time.time() - t, 3)

    t = time.time()
    vcon = _connect(VECTORS, ro=True)
    rows = vcon.execute("SELECT path, vec FROM rag_vectors").fetchall()
    vcon.close()
    stages["load_s"] = round(time.time() - t, 3)
    stages["raw"] = len(rows)
    rows, dup = _merge_duplicates(rows)
    stages["merged_away"] = dup
    stages["corpus"] = len(rows)

    t = time.time()
    hits = _cosine_topk(qv, rows, k)
    stages["search_s"] = round(time.time() - t, 3)
    # The best similarity this query could find. Recorded here rather than left
    # to callers: it was already being computed and thrown away, and the one
    # caller that wanted it (aegis_chat) re-derived it from hits[0][1], so rows
    # written by every OTHER caller had no score at all. A retrieval log with
    # no score in it cannot answer the only question worth asking of it --
    # which queries the corpus could not serve. That is what gap_finder reads.
    stages["top_score"] = round(hits[0][1], 4) if hits else 0.0
    stages["total_s"] = round(time.time() - t0, 3)
    return hits, stages


def query(text, k=8, log=True):
    hits, stages = retrieve(text, k)
    total = stages["total_s"]
    for p, s in hits:
        print(f"  {s:.3f}  {p}")
    print(f"\n{len(hits)} hits over {stages['corpus']} vectors in {total}s  {stages}")

    if log:
        # The write the GUI panel has been waiting on since it was built.
        try:
            tcon = _connect(TELEMETRY)
            _ensure_log(tcon)
            tcon.execute(
                "INSERT INTO rag_chain_log(ts,query,total_s,stages,hits) VALUES(?,?,?,?,?)",
                (time.strftime("%Y-%m-%dT%H:%M:%S"), text[:400], total,
                 json.dumps(stages), len(hits)))
            tcon.commit()
            tcon.close()
        except Exception as e:
            print(f"  (rag_chain_log write failed: {type(e).__name__}: {e})")
    return 0


def status():
    corpus = _corpus()
    vcon = _connect(VECTORS)
    _ensure_vectors(vcon)
    n = vcon.execute("SELECT COUNT(*) FROM rag_vectors").fetchone()[0]
    vcon.close()
    pct = (100.0 * n / len(corpus)) if corpus else 0.0
    print(f"corpus (unique paths in rag_probes): {len(corpus)}")
    print(f"vectors stored                     : {n}  ({pct:.1f}%)")
    print(f"vector store                       : {VECTORS}")
    try:
        tcon = _connect(TELEMETRY, ro=True)
        m = tcon.execute("SELECT COUNT(*) FROM rag_chain_log").fetchone()[0]
        last = tcon.execute("SELECT ts, query, total_s FROM rag_chain_log "
                            "ORDER BY id DESC LIMIT 1").fetchone()
        tcon.close()
        print(f"rag_chain_log rows                 : {m}")
        if last:
            print(f"  last: {last[0]}  {last[2]}s  {str(last[1])[:50]}")
    except Exception as e:
        print(f"rag_chain_log                      : unreadable ({e})")
    return 0


def main(argv):
    cmd = argv[1] if len(argv) > 1 else "status"
    if cmd == "index":
        lim = None
        if "--limit" in argv:
            lim = int(argv[argv.index("--limit") + 1])
        return index(lim)
    if cmd == "query":
        q = " ".join(a for a in argv[2:] if not a.startswith("--"))
        if not q:
            print("usage: rag_chain.py query \"your question\"")
            return 1
        return query(q)
    if cmd == "status":
        return status()
    print(__doc__)
    return 1


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--selftest":
        import rag_chain as _self_mod
        _r = _self_mod._selftest()
        print(json.dumps({"module": "rag_chain", "ok": bool(_r["ok"]),
                          "count": _r["count"], "failed": _r["failed"]}))
        sys.exit(0 if _r["ok"] else 1)
    sys.exit(main(sys.argv))


def _selftest():
    """Contract `--selftest`: total, offline, mutation-named checks.

    Every pin()'d check names the mutation it kills; a broken target returns
    False instead of raising. Offline: the embed() checks stub
    urllib.request.urlopen and model_lock.mic (no ollama, no network) and all
    chain checks run on a deterministic fake embedder. Isolated: CATALOG /
    VECTORS / TELEMETRY / _CANON_CACHE globals are redirected into
    tempfile.mkdtemp() and saved-and-restored in finally -- the live stores
    under C:\\Viper\\databases are never touched.
    """
    import contextlib
    import io
    import re
    import shutil
    import tempfile
    import types

    MISSING = object()
    checks, fails = {}, []
    tmp = tempfile.mkdtemp(prefix="rag_chain_selftest_")
    saved = {n: globals().get(n, MISSING) for n in
             ("CATALOG", "VECTORS", "TELEMETRY", "_CANON_CACHE",
              "embed", "index", "query", "status")}
    saved_urlopen = urllib.request.urlopen
    saved_model_lock = sys.modules.get("model_lock", MISSING)
    tmp_paths = [os.path.join(tmp, f)
                 for f in ("catalog.db", "vectors.db", "telemetry.db")]
    scenario = {"n": 0}

    def pin(name, fn):
        try:
            ok = bool(fn())
        except Exception:
            ok = False
        checks[name] = ok
        if not ok:
            fails.append(name)

    def fresh_dbs(catalog_rows, telemetry_rows=()):
        """Redirect globals into a virgin per-scenario tmp dir (no deletes)."""
        scenario["n"] += 1
        d = os.path.join(tmp, "s" + str(scenario["n"]))
        os.makedirs(d, exist_ok=True)
        tmp_paths[:] = [os.path.join(d, f)
                        for f in ("catalog.db", "vectors.db", "telemetry.db")]
        cat, vec, tel = tmp_paths
        globals().update(CATALOG=cat, VECTORS=vec, TELEMETRY=tel,
                         _CANON_CACHE={})
        con = sqlite3.connect(cat)
        con.execute("CREATE TABLE IF NOT EXISTS rag_probes "
                    "(path TEXT, summary TEXT)")
        con.executemany("INSERT INTO rag_probes VALUES(?,?)", catalog_rows)
        con.commit()
        con.close()
        tcon = sqlite3.connect(tel)
        _ensure_log(tcon)
        tcon.executemany(
            "INSERT INTO rag_chain_log(ts,query,total_s,stages,hits)"
            " VALUES(?,?,?,?,?)", telemetry_rows)
        tcon.commit()
        tcon.close()

    embed_calls = {"n": 0}

    def fake_embed(text):
        embed_calls["n"] += 1
        x = int.from_bytes(hashlib.sha256(
            (text or "").encode("utf-8", "replace")).digest()[:8], "big")
        out = array.array("f")
        for _ in range(DIM):
            x = (x * 6364136223846793005 + 1442695040888963407) & 0xFFFFFFFFFFFFFFFF
            out.append(((x >> 33) / float(1 << 31)) - 1.0)
        return list(out)

    def stored():
        con = sqlite3.connect(tmp_paths[1])
        rows = con.execute("SELECT path, sig, vec FROM rag_vectors").fetchall()
        con.close()
        return rows

    def log_rows():
        con = sqlite3.connect(tmp_paths[2])
        rows = con.execute("SELECT ts, query, total_s, stages, hits"
                           " FROM rag_chain_log").fetchall()
        con.close()
        return rows

    def quiet(fn, *a, **kw):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            return fn(*a, **kw)

    try:
        # ---- embed(): the REAL function, network stubbed -------------------
        class FakeResp:
            def __init__(self, payload):
                self._payload = payload

            def read(self):
                return json.dumps(self._payload).encode()

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

        def stub_offline(payload):
            cap = {}
            ml = types.ModuleType("model_lock")
            ml.mic = lambda *a, **k: contextlib.nullcontext()
            sys.modules["model_lock"] = ml

            def fake_urlopen(req, timeout=None):
                cap["body"] = json.loads(req.data.decode())
                return FakeResp(payload)

            urllib.request.urlopen = fake_urlopen
            return cap

        def c_embed_dim_guard_deleted():
            # MUTATION caught: `if len(v) != DIM: raise` deleted -> a wrong-dim
            # vector from the embedder is returned silently
            stub_offline({"embedding": [0.5] * (DIM + 7)})
            try:
                embed("dim guard probe text")
            except ValueError:
                return True
            return False
        pin("embed_dim_guard_deleted", c_embed_dim_guard_deleted)

        def c_embed_dim_guard_inverted():
            # MUTATION caught: guard comparison inverted (!= -> ==) -> a
            # correct 768-dim payload is rejected
            stub_offline({"embedding": [0.25] * DIM})
            try:
                v = embed("exact dim probe text")
            except ValueError:
                return False
            return len(v) == DIM
        pin("embed_dim_guard_inverted", c_embed_dim_guard_inverted)

        def c_embed_payload_fields_missing():
            # MUTATION caught: request body drops model / options / prompt
            cap3 = stub_offline({"embedding": [0.25] * DIM})
            text = "payload probe text for the embed body"
            v = embed(text)
            body = cap3["body"]
            return (len(v) == DIM and body.get("model") == EMBED_MODEL
                    and body.get("prompt") == text
                    and body.get("options") == EMBED_OPTIONS)
        pin("embed_payload_fields_missing", c_embed_payload_fields_missing)

        # ---- end-to-end chain on the fake embedder, tmp stores -------------
        globals()["embed"] = fake_embed

        A_SUM = "alpha summary text used for cosine ordering probe"
        B_SUM = "zeta summary text unrelated to the alpha query"

        def c_index_rows_dropped():
            # MUTATION caught: rag_vectors upsert deleted -> store stays empty,
            # every query degrades to "no corpus"
            fresh_dbs([("pA.py", A_SUM), ("pB.py", B_SUM)])
            embed_calls["n"] = 0
            rc = quiet(index)
            rows = stored()
            return (rc == 0 and len(rows) == 2 and embed_calls["n"] == 2
                    and all(len(r[2]) == DIM * 4 for r in rows))
        pin("index_rows_dropped", c_index_rows_dropped)

        def c_index_skip_guard_deleted():
            # MUTATION caught: `have.get(p) != _sig(t)` skip guard deleted ->
            # every unchanged row is re-embedded on every run
            fresh_dbs([("pA.py", A_SUM), ("pB.py", B_SUM)])
            embed_calls["n"] = 0
            quiet(index)
            n_first = embed_calls["n"]
            embed_calls["n"] = 0
            rc = quiet(index)
            return rc == 0 and n_first == 2 and embed_calls["n"] == 0
        pin("index_skip_guard_deleted", c_index_skip_guard_deleted)

        def c_index_limit_slice_dropped():
            # MUTATION caught: todo[:limit] slice removed -> --limit ignored
            fresh_dbs([("l1.py", "limit probe summary one with enough length"),
                       ("l2.py", "limit probe summary two with enough length"),
                       ("l3.py", "limit probe summary three with enough length")])
            embed_calls["n"] = 0
            rc = quiet(index, 1)
            return rc == 0 and embed_calls["n"] == 1 and len(stored()) == 1
        pin("index_limit_slice_dropped", c_index_limit_slice_dropped)

        def c_index_failures_swallowed():
            # MUTATION caught: embed-failure bookkeeping removed / return 0
            # regardless -> a failed run looks clean while the store is short
            fresh_dbs([("fA.py", A_SUM),
                       ("fB.py", "beta poisoned summary text for failure probe"),
                       ("fC.py", B_SUM)])

            def flaky(text):
                if "poisoned" in text:
                    raise RuntimeError("boom: embedder down")
                return fake_embed(text)

            globals()["embed"] = flaky
            try:
                rc = quiet(index)
            finally:
                globals()["embed"] = fake_embed
            paths = sorted(r[0] for r in stored())
            return rc == 1 and paths == ["fA.py", "fC.py"]
        pin("index_failures_swallowed", c_index_failures_swallowed)

        def c_topk_order_inverted():
            # MUTATION caught: argsort(-scores) -> argsort(scores) (worst match
            # first) -> every answer degrades into the least relevant row
            fresh_dbs([("pA.py", A_SUM), ("pB.py", B_SUM)])
            quiet(index)
            hits, _st = retrieve(A_SUM, k=8)
            return (len(hits) == 2 and hits[0][0] == "pA.py"
                    and hits[0][1] > 0.97 and hits[0][1] > hits[1][1])
        pin("topk_order_inverted", c_topk_order_inverted)

        def c_duplicate_merge_dropped():
            # MUTATION caught: _merge_duplicates passthrough -> one answer
            # occupies two slots; corpus/merged_away counts rot silently
            same = "identical summary text duplicated across two paths"
            fresh_dbs([("copyA.py", same), ("copyB.py", same)])
            quiet(index)
            hits, st = retrieve(same, k=8)
            return st["corpus"] == 1 and st["merged_away"] == 1 \
                and len(hits) == 1
        pin("duplicate_merge_dropped", c_duplicate_merge_dropped)

        def c_top_score_zeroed():
            # MUTATION caught: stages["top_score"] hardwired 0.0 -> the log
            # loses the only signal of "the corpus could actually serve this"
            fresh_dbs([("sA.py", A_SUM)])
            quiet(index)
            hits, st = retrieve(A_SUM, k=4)
            return bool(hits) and st["top_score"] == round(hits[0][1], 4) \
                and st["top_score"] > 0.97
        pin("top_score_zeroed", c_top_score_zeroed)

        def c_k_slice_dropped():
            # MUTATION caught: top-k slice `[:k]` removed -> k is ignored,
            # callers asking for 1 hit get the whole corpus back
            fresh_dbs([("k1.py", "k slice probe summary one long enough"),
                       ("k2.py", "k slice probe summary two long enough"),
                       ("k3.py", "k slice probe summary three long enough")])
            quiet(index)
            hits, _st = retrieve("k slice probe summary one long enough", k=1)
            return len(hits) == 1 and hits[0][0] == "k1.py"
        pin("k_slice_dropped", c_k_slice_dropped)

        def c_log_write_dropped():
            # MUTATION caught: the rag_chain_log INSERT deleted -> the GUI
            # panel MoeGUI reads stays at 0 rows forever
            fresh_dbs([("qa.py", A_SUM)])
            quiet(index)
            rc = quiet(query, "the query the log must keep", 2, True)
            rows = log_rows()
            if not (rc == 0 and len(rows) == 1):
                return False
            _ts, q, _total, stages_json, hits_col = rows[0]
            st = json.loads(stages_json)
            return (q == "the query the log must keep" and hits_col == 1
                    and st["corpus"] == 1 and "top_score" in st
                    and "embed_s" in st)
        pin("log_write_dropped", c_log_write_dropped)

        def c_log_flag_inverted():
            # MUTATION caught: `if log:` deleted -> log=False still inserts a
            # row, so read-only callers corrupt the log they never asked to touch
            seed = ("2030-01-01T00:00:00", "seeded row", 0.5, "{}", 1)
            fresh_dbs([("qb.py", B_SUM)], telemetry_rows=[seed])
            quiet(index)
            rc = quiet(query, "unlogged query must leave no row", 1, False)
            rows = log_rows()
            return rc == 0 and len(rows) == 1 and rows[0][1] == "seeded row"
        pin("log_flag_inverted", c_log_flag_inverted)

        def c_status_counts_corrupted():
            # MUTATION caught: COUNT(*) hardwired 0 / pct denominator dropped
            # in status() -> the panel misreports how indexed the corpus is
            fresh_dbs([("c1.py", A_SUM), ("c2.py", B_SUM),
                       ("c3.py", "third distinct summary for the status probe")],
                      telemetry_rows=[("2030-01-01T00:00:00", "seeded",
                                       0.5, "{}", 1)])
            quiet(index, 2)                       # 2 of 3 indexed
            n_db = len(stored())
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                status()
            text = out.getvalue()
            mv = re.search(r"vectors stored\s*:\s*(\d+)\s+\(([0-9.]+)%\)", text)
            mc = re.search(r"corpus \(unique paths in rag_probes\):\s*(\d+)", text)
            ml = re.search(r"rag_chain_log rows\s*:\s*(\d+)", text)
            pct = round(100.0 * n_db / 3, 1)
            return bool(mv and mc and ml
                        and int(mc.group(1)) == 3
                        and int(mv.group(1)) == n_db
                        and float(mv.group(2)) == pct
                        and int(ml.group(1)) == 1
                        and tmp_paths[1] in text)
        pin("status_counts_corrupted", c_status_counts_corrupted)

        # ---- main(): CLI routing must stay honest --------------------------
        def c_main_query_join_dropped():
            # MUTATION caught: query text join dropped (argv[2] alone) or the
            # query route removed -> the CLI hands the chain a broken query
            calls = []

            def fake_query(text, k=8, log=True):
                calls.append((text, k, log))
                return 7

            globals()["query"] = fake_query
            try:
                rc = main(["rag_chain.py", "query", "exec", "gate"])
            finally:
                globals()["query"] = saved["query"]
            return rc == 7 and calls == [("exec gate", 8, True)]
        pin("main_query_join_dropped", c_main_query_join_dropped)

        def c_main_limit_misread():
            # MUTATION caught: --limit parsed off by one (or dropped) ->
            # index gets the flag string instead of the number
            calls = []

            def fake_index(lim):
                calls.append(lim)
                return 0

            globals()["index"] = fake_index
            try:
                r1 = main(["rag_chain.py", "index", "--limit", "7"])
                r2 = main(["rag_chain.py", "index"])
            finally:
                globals()["index"] = saved["index"]
            return calls == [7, None] and r1 == 0 and r2 == 0
        pin("main_limit_misread", c_main_limit_misread)

        def c_main_default_route_dropped():
            # MUTATION caught: the `cmd or "status"` default removed -> bare
            # invocation falls through to the usage docstring and exit 1
            calls = []

            def fake_status():
                calls.append(1)
                return 5

            globals()["status"] = fake_status
            try:
                rc = main([])
            finally:
                globals()["status"] = saved["status"]
            return rc == 5 and len(calls) == 1
        pin("main_default_route_dropped", c_main_default_route_dropped)

        def c_main_unknown_exit_flipped():
            # MUTATION caught: unknown-command `return 1` flipped to 0 -> a
            # caller cannot tell the command never ran
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = main(["rag_chain.py", "bogus-command"])
            return rc == 1
        pin("main_unknown_exit_flipped", c_main_unknown_exit_flipped)

    finally:
        for n, v in saved.items():
            if v is MISSING:
                globals().pop(n, None)
            else:
                globals()[n] = v
        urllib.request.urlopen = saved_urlopen
        if saved_model_lock is MISSING:
            sys.modules.pop("model_lock", None)
        else:
            sys.modules["model_lock"] = saved_model_lock
        shutil.rmtree(tmp, ignore_errors=True)

        def c_real_globals_restored():
            # MUTATION caught: the finally restore loop deleted -> prod
            # CATALOG/VECTORS/TELEMETRY globals stay pointed at the deleted
            # tmpdir and any later in-process call writes there
            for n, v in saved.items():
                if v is MISSING:
                    if n in globals():
                        return False
                elif globals().get(n) is not v:
                    return False
            return (urllib.request.urlopen is saved_urlopen
                    and sys.modules.get("model_lock") is (
                        None if saved_model_lock is MISSING
                        else saved_model_lock))
        pin("real_globals_restored", c_real_globals_restored)

    failed = sorted(k for k, v in checks.items() if not v)
    return {"module": "rag_chain", "ok": not failed, "count": len(checks),
            "failed": failed}


# ── VIPER AXIOMS ─────────────────────────────────────────────────────────────
#   never make code twice
#   never make mistakes twice
#   only add never delete
#   nothing runs forever nothing lives for free
# ─────────────────────────────────────────────────────────────────────────────

# LOCATIONS - this file lives in more than one place
#
#   live:  C:\Viper\projects\viper-scripts
#          -> C:\Users\viper\gan-otg-db\viper-scripts
#   mirror: J:\ViperVault\code\projects\viper-scripts
#   mirror: C:\Users\viper\gan-otg-db\viper-scripts
#   mirror: C:\Viper\scripts
#          -> C:\Users\viper\gan-otg-db\viper-scripts
#
#   live detail (freshness, git coverage): docs\LOCATIONS.md
#   regenerate: python location_stamp.py apply
# end LOCATIONS
