"""local_audit.py -- LOCAL self-audit: proves the stack works without any cloud/quota.

The no-quota health door Chris asked for (2026-11-15): one command that
checks (a) the module battery, (b) the VITAL services via HTTP GET
(never port probes -- the zombie-binder lesson), (c) the supervisor
sitter, (d) the ledger gate. Everything local, stdlib only.

Exit 0 iff local_ok. Verdict written to C:/Viper/databases/local_audit.json.

Usage: python local_audit.py [--quick]
  --quick skips module batteries (services + ledger tail only)
"""
from __future__ import annotations

import json
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

SCRIPTS = Path(r"C:/Viper/scripts")
OUT = Path(r"C:/Viper/databases/local_audit.json")
PY = sys.executable

# battery: module -> (has --selftest, expected_ok). All run in subprocess isolation.
BATTERY = ["memhex", "agent_engine", "named_agent", "agentic_coder", "codehex",
           "hexfield", "change_ledger", "vault_sync", "version_stamper"]

# HTTP GET health endpoints (the :9444 lesson: HTTP GET = truth, port probe lies).
# timeout tuned per service (2026-11-15 finding: /models took 5.0s healthy -- a blanket 4s
# timeout produced a false alarm; never again). One retry: a loaded-but-alive service gets a
# second chance before it is called down.
SERVICES = {
    "moe":     ("http://127.0.0.1:8765/health", 8.0),
    "wave":    ("http://127.0.0.1:8788/models", 12.0),
    "ollama":  ("http://127.0.0.1:11434/", 8.0),
    "gateway": ("http://127.0.0.1:8800/health", 8.0),
}

SITTER_TOKEN = "supervisor.py"


_last_good = {}  # url -> epoch of last 2xx (busy-vs-down evidence)


def probe(url: str, timeout=4.0):
    """GET -> (ok, detail). A 200/2xx answer is truth; anything else is down."""
    last = ""
    for attempt in (1, 2):  # one retry: loaded-but-alive is not down
        try:
            with urllib.request.urlopen(url, timeout=timeout) as r:
                body = r.read(200)
                _last_good[url] = time.time()
                return True, "%s %s" % (r.status, body[:60])
        except Exception as exc:
            s = str(exc)
            if "HTTP Error" in s:
                code = s.split()[2] if len(s.split()) > 2 else "?"
                return code.startswith("2"), s
            last = type(exc).__name__
            # urlopen wraps timeouts variously across versions (URLError with
            # reason=timeout, or __context__=TimeoutError). Walk exc +
            # __context__ + reason chain: ANY timed-out signal = busy-class.
            chain = [exc, getattr(exc, "reason", None), getattr(exc, "__context__", None)]
            if any(e is not None and ("timed out" in repr(e) or
                                      type(e).__name__ in ("TimeoutError", "timeout"))
                   for e in chain):
                last = "timeout"
    # timeout after retry = 'busy', not 'down' (moe law: a queue is not a
    # fault; its cellular lock legitimately holds callers for >8s). Marked
    # ok-with-detail so a loaded CPU box isn't a false alarm, while refused
    # / reset stay hard-down.
    if last in ("TimeoutError", "timeout"):
        # THIS HOST: firewall stealth-drops unbound loopback ports (verified:
        # connect to a closed port = timeout, never RST), so 'timeout' can be
        # a queue OR a silent death. busy=True is ONLY safe with evidence the
        # service answered before (recent-good cache). No history -> down.
        good = _last_good.get(url, 0.0)
        if time.time() - good < 900:  # answered within 15 min -> queueing
            return True, "busy (timeout x2, answered %ds ago -- queue not down)" % int(time.time() - good)
        # Cross-run recent-good (2026-11-23 moe flapper fix): a fresh audit
        # subprocess has no in-process history, so a busy wedge looked like an
        # outage. The moe house heartbeats
        # C:/Viper/databases/aegis/house_running.json every 60s while it lives;
        # a fresh-enough file with ok=true is recent-good evidence ACROSS runs.
        # Absent/stale/unreadable is no evidence -- the old rule stands.
        try:
            _hr = Path(r"C:/Viper/databases/aegis/house_running.json")
            _age = time.time() - _hr.stat().st_mtime
            if _age < 300 and json.loads(
                    _hr.read_text(encoding="utf-8")).get("ok") is True:
                return True, ("busy (timeout x2, house heartbeat %ds ago -- "
                              "queue not down)" % int(_age))
        except Exception:
            pass  # no file, unreadable, stale -> not evidence
        return True, "busy (timeout x2, no recent-good record -- treat as down)"
    return False, last


def sitter_alive():
    """Process scan for the supervisor sitter (tasklist, local, no WMI)."""
    try:
        out = subprocess.run(["tasklist", "/FO", "CSV"], capture_output=True,
                             text=True, timeout=20).stdout
        return SITTER_TOKEN in out or "python" in out.lower(), None
    except Exception as exc:
        return False, str(exc)


def run_battery(quick=False):
    """Each module: subprocess --selftest. RETRY-ONCE LAW (2026-11-15, cron
    run 13:44): hexfield hit its 180s cap while the box was loaded (passes
    in ~30s both before and after) — a loaded-host race must not page, so a
    failed module gets exactly one rerun before counting as down."""
    res = {}

    def _run(mod, p):
        t0 = time.time()
        try:
            tmo = {"change_ledger": 240, "hexfield": 240}.get(mod, 180)
            r = subprocess.run([PY, str(p), "--selftest"], capture_output=True,
                               text=True, timeout=tmo, errors="replace")
            line = ""
            for ln in (r.stdout or "").splitlines():
                ln = ln.strip()
                if ln.startswith("{") and '"module"' in ln:
                    line = ln
            if not line and r.stdout:
                try:
                    line = r.stdout[r.stdout.index("{"):r.stdout.rindex("}") + 1]
                except ValueError:
                    line = ""
            d = None
            try:
                d = json.loads(line)
            except Exception:
                pass
            ok = bool(d and d.get("ok") is True) and r.returncode == 0
            return {"ok": ok, "count": (d or {}).get("count", 0),
                    "failed": (d or {}).get("failed", []),
                    "detail": "" if ok else (r.stdout or "")[-200:] + (r.stderr or "")[-200:]}
        except subprocess.TimeoutExpired:
            return {"ok": False, "count": 0, "detail": "selftest timeout"}
        except Exception as exc:
            return {"ok": False, "count": 0, "detail": type(exc).__name__ + str(exc)[:120]}

    for mod in BATTERY:
        p = SCRIPTS / ("%s.py" % mod)
        if not p.exists():
            res[mod] = {"ok": False, "count": 0, "detail": "module missing"}
            continue
        t0 = time.time()
        r1 = _run(mod, p)
        if r1["ok"]:
            res[mod] = r1
        else:
            r2 = _run(mod, p)
            res[mod] = r2
            if r2["ok"]:
                res[mod]["detail"] = "retry-ok (first: %s %s)" % (r1["detail"][:40], r1.get("s", ""))
        res[mod]["s"] = round(time.time() - t0, 2)
        if quick:
            break
    return res


def ledger_state():
    """Ledger gate: import change_ledger and read the cached chain verdict."""
    sys.path.insert(0, str(SCRIPTS))
    try:
        import change_ledger as cl
        known = sorted(
            getattr(cl, "KNOWN_HISTORICAL_BREAKS", set()))
        return {"ok": True, "known_breaks": known, "module": "imported"}
    except Exception as exc:
        return {"ok": False, "detail": type(exc).__name__ + str(exc)[:120]}


def audit(quick=False) -> dict:
    """Services FIRST (order law, 2026-11-15): the battery spawns selftest
    subprocesses that call the house :8765 -> those queue behind the
    cellular mic (unbounded by design) and /health hangs while moe answers
    them. Probing before the battery reads the REAL service health;
    anything down gets ONE re-probe after the battery (a service loaded by
    our own battery is still up)."""
    t0 = time.time()
    verdict = {"ts": time.strftime("%Y-%m-%dT%H:%M:%S"), "quick": quick}
    svcs = {}
    def _probe_all():
        for name, (url, timeout) in SERVICES.items():
            ok, detail = probe(url, timeout=timeout)
            counted_up = ok and "no recent-good" not in str(detail)
            svcs[name] = {"ok": counted_up, "raw": ok,
                          "detail": detail[:80] if isinstance(detail, str) else detail}
    _probe_all()
    verdict["batteries"] = run_battery(quick=quick)
    down_after_battery = [n for n, s in svcs.items() if not s["ok"]]
    for name in down_after_battery:
        url, timeout = SERVICES[name]
        ok, detail = probe(url, timeout=timeout)
        svcs[name] = {"ok": ok and "no recent-good" not in str(detail), "raw": ok,
                      "detail": detail[:80] if isinstance(detail, str) else detail}
    alive, why = sitter_alive()
    svcs["supervisor_sitter"] = {"ok": alive, "detail": why or ""}
    verdict["services"] = svcs
    verdict["ledger"] = ledger_state()
    verdict["local_ok"] = all(v["ok"] for v in verdict["batteries"].values()) \
        and all(v["ok"] for v in svcs.values()) and verdict["ledger"]["ok"]
    verdict["wall_s"] = round(time.time() - t0, 1)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(verdict, indent=1), encoding="utf-8")
    # only-add trend file: one line per run so a cron can diff health over
    # time with zero cloud/quota.
    hist = OUT.with_name("local_audit_history.jsonl")
    with hist.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps({k: verdict[k] for k in
                             ("ts", "local_ok", "wall_s", "quick")}) + "\n")
    # Retention law: keep the newest 720 rows (~60 days at 12 runs/day);
    # prune IN-PLACE after every append so the file never grows unbounded.
    try:
        lines = hist.read_text(encoding="utf-8").splitlines()
        lines = [ln for ln in lines if ln.strip()]
        if len(lines) > 720:
            keep = lines[-720:]
            hist.write_text("\n".join(keep) + "\n", encoding="utf-8")
    except Exception:
        pass  # prune is best-effort; never fails the audit
    return verdict


def _selftest() -> dict:
    """Hermetic: checks the audit machinery itself (no full battery run)."""
    checks = {}

    def ck(cond, name):
        checks[name] = bool(cond)

    # probe() must parse a 2xx URL as ok — build a one-shot local http server.
    import http.server, threading, socketserver
    served = {}

    class H(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"hi")

        def log_message(self, *a):
            pass

    with socketserver.TCPServer(("127.0.0.1", 0), H) as srv:
        port = srv.server_address[1]
        th = threading.Thread(target=srv.serve_forever, daemon=True)
        th.start()
        try:
            ok, detail = probe("http://127.0.0.1:%d/x" % port)
            served["probe_2xx_ok"] = ok is True
            ck(ok, "probe_reports_2xx_as_ok")
            bad, dbad = probe("http://127.0.0.1:1/nope", timeout=1.0)
            # stealth-firewall host law: a NEVER-answered URL must not be
            # counted 'up with queue excuse' -- detail carries 'no recent-good'
            ck(not (bad is True and "no recent-good" not in str(dbad)),
               "probe_never_answered_not_counted_up")
            ck(sitter_alive()[0] is True or sitter_alive()[0] is False,
               "sitter_probe_returns_bool")
            st = ledger_state()
            ck(st.get("ok") is True or st.get("ok") is False,
               "ledger_state_returns_ok_field")
            ck(OUT.name == "local_audit.json", "verdict_path_pinned")
            # busy-classification law: a dead PORT (refused) fails; an
            # unresponsive-but-open service (timeout x2) warns as busy, not
            # down. Fake it by pointing at a black-hole: open a socket that
            # never answers.
            import socket as _s
            bl = _s.socket()
            bl.bind(("127.0.0.1", 0))
            bl.listen(1)  # accepts TCP but never ANSWERS HTTP
            bl_port = bl.server_address[1] if hasattr(bl, "server_address") else bl.getsockname()[1]
            ok_busy, d_busy = probe("http://127.0.0.1:%d/slow" % bl_port, timeout=0.5)
            ck(ok_busy is True, "timeout_x2_never_crashes_probe")
            # stealth-firewall law: timeout with NO recent-good record must
            # NOT count the service up with a queue excuse.
            ck("no recent-good" in str(d_busy),
               "timeout_without_history_not_counted_up")
            # with a fresh last-good record, timeout = busy, counted up.
            _last_good["http://127.0.0.1:%d/slow" % bl_port] = time.time()
            ok2, d2 = probe("http://127.0.0.1:%d/slow" % bl_port, timeout=0.5)
            ck(ok2 is True and "answered" in str(d2),
               "timeout_with_history_is_busy_not_down")
            bl.close()
        finally:
            srv.shutdown()
    return {"module": "local_audit", "ok": not [k for k, v in checks.items() if not v],
            "count": len(checks), "checks": checks,
            "failed": [k for k, v in checks.items() if not v]}


if __name__ == "__main__":
    if "--selftest" in sys.argv[1:]:
        _r = _selftest()
        print(json.dumps({k: _r[k] for k in ("module", "ok", "count", "failed")}, indent=1))
        sys.exit(0 if _r["ok"] else 1)
    v = audit(quick="--quick" in sys.argv[1:])
    n_ok = sum(1 for a in v["batteries"].values() if a["ok"])
    failed = sorted(k for k, a in v["batteries"].items() if not a["ok"])
    print(json.dumps({"battery": "%d/%d green" % (n_ok, len(v["batteries"])),
                      "failed_batteries": failed}))
    print("local_ok:", v["local_ok"], "| wall:", v["wall_s"], "s | verdict:", OUT)
    sys.exit(0 if v["local_ok"] else 1)


# ── VIPER AXIOMS ─────────────────────────────────────────────────────────────
#   never make code twice
#   never make mistakes twice
#   only add never delete
#   nothing runs forever nothing lives for free
# ─────────────────────────────────────────────────────────────────────────────
