"""
moe_heartbeat_poller.py -- transitional cross-run recent-good writer for the moe house.

Law: viper_moe_server._house_heartbeat (commits e1bf483 outer / 4d57658a inner) writes
aegis/house_running.json every 60s from INSIDE the house -- but only after moe's next
restart. Until then every fresh local_audit cron run has no recent-good evidence and
reads a busy wedge behind the cellular mic as an outage (3rd false down
2026-11-22T20:52:28, and /health was timed out live at 21:50 the same session).

This poller reproduces the same channel from OUTSIDE, without touching moe:
GET /health (25s timeout) every 60s; a 2xx writes house_running.json with
ok/pid/ts/model/elapsed (same schema as viper_moe_server._write_house_running).

A dead house stops answering => no new writes => the file goes stale => the audit's
cross-run check sees no recent-good evidence => calls moe down (correct). A wedged
house gets caught during any window that opens (measured: /health answered 200 in
1.0s ~25min after the 04:14:32 timeout-window fail), keeping evidence fresh mid-wedge.

Mutually harmless with the house thread after a future restart: same file, same
schema, atomic os.replace last-write-wins.
"""
import json
import os
import subprocess
import time
import urllib.request

HR = r"C:/Viper/databases/aegis/house_running.json"
URL = "http://127.0.0.1:8765/health"
CYCLE_S = 60.0
PROBE_TIMEOUT = 25.0


def house_pid():
    try:
        out = subprocess.run(["netstat", "-ano", "-p", "TCP"],
                             capture_output=True, text=True, timeout=15).stdout
        for ln in out.splitlines():
            if "127.0.0.1:8765" in ln and "LISTENING" in ln:
                return int(ln.split()[-1])
    except Exception:
        pass
    return None


def beat():
    t0 = time.time()
    try:
        with urllib.request.urlopen(URL, timeout=PROBE_TIMEOUT) as r:
            status = r.status
            body = r.read(200).decode(errors="replace")
    except Exception as exc:
        return "probe_fail", type(exc).__name__, None
    el = time.time() - t0
    if 200 <= status < 300:
        try:
            model = json.loads(body).get("model", "unknown")
        except Exception:
            model = "unknown"
        payload = {"pid": house_pid(), "ts": time.strftime("%Y-%m-%dT%H:%M:%S"),
                   "model_served": model, "elapsed_s": round(el, 2), "ok": True,
                   "written_by": "moe_heartbeat_poller (transitional; house thread e1bf483)"}
        try:
            open(HR + ".tmp", "w").write(json.dumps(payload))
            os.replace(HR + ".tmp", HR)  # atomic: a reader never sees a half file
        except Exception as exc:
            return "write_fail", type(exc).__name__, round(el, 2)
        return "ok", status, round(el, 2)
    return "http_error", status, round(el, 2)


if __name__ == "__main__":
    print("[moe_heartbeat_poller] %.0fs cycle -> %s" % (CYCLE_S, HR), flush=True)
    while True:
        print("[%s] %s %s elapsed=%s" % ((time.strftime("%Y-%m-%dT%H:%M:%S"),) + beat()),
              flush=True)
        time.sleep(CYCLE_S)

# ── VIPER AXIOMS ─────────────────────────────────────────────────────────────
#   never make code twice
#   never make mistakes twice
#   only add never delete
#   nothing runs forever nothing lives for free
# ─────────────────────────────────────────────────────────────────────────────
