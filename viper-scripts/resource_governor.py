r"""
resource_governor.py — telemetry-driven SLIDING SCALE for model load. Balance, never max out.

Chris's rule: it's fine to run a bigger model when the box is idle (mmap it to disk, pull in
more context); when CPU is high, drop to a smaller model / less context / defer. Always pin to
ONE core. Cascade continuously on live telemetry — a sliding scale, not on/off.

Tiers (idle gets the big one, busy gets the small one, critical defers):
  IDLE     cpu < 25%  -> big    (mmap to disk, large context)
  NORMAL   25-55%     -> medium (in RAM)
  BUSY     55-80%     -> small  (in RAM)
  CRITICAL > 80%      -> DEFER  (don't start new inference; wait for capacity)

  from resource_governor import pick, one_core_env, wait_for_capacity, snapshot
  tier = pick()                  # -> dict with model/ctx/mmap, or None to defer
  env  = one_core_env()          # single-core thread caps for the model process
  wait_for_capacity()            # throttle: space calls so they never stack
"""
import os, sys, time, sqlite3
from datetime import datetime

VIPER   = r"C:\Viper"
TELE_DB = os.path.join(VIPER, "databases", "telemetry", "telemetry.db")

# big -> small. max_cpu = run this tier only when cpu is at or below it.
TIERS = [
    {"name": "big",    "model": "qwen2.5-coder:1.5b", "ctx": 4096, "mmap": True,  "max_cpu": 25, "max_ram": 70},
    {"name": "medium", "model": "qwen2.5-coder:0.5b", "ctx": 2048, "mmap": False, "max_cpu": 55, "max_ram": 80},
    # smollm2:360m WAS HERE AND IS NOT AN APPROVED MODEL ON THIS BOX.
    #
    # ollama_guard.approved("smollm2:360m") is False -- Chris's list is qwen +
    # deepseek + tinyllama, with gemma only as aegis-gemma2-abliterated:2b-q8;
    # smollm and phi were never approved. And this is the tier that gets
    # picked: max_cpu 80 is the only reachable rung on a box measured at
    # 99.4-100% CPU, so every call this governor sized would have gone to a
    # banned model, all of the time.
    #
    # The scale is now by CONTEXT and mmap rather than by reaching for a
    # smaller unapproved model: same three rungs, same purpose, and
    # qwen2.5-coder:0.5b is the one measured best at repair anyway (3/3 at
    # 2.4s, where deepseek-coder:1.3b went 0/3 unparseable).
    {"name": "small",  "model": "qwen2.5-coder:0.5b", "ctx": 1024, "mmap": False, "max_cpu": 80, "max_ram": 90},
]
CRITICAL_CPU = 82
CRITICAL_RAM = 92


def _cpu_ram():
    try:
        import psutil
        return psutil.cpu_percent(interval=0.3), psutil.virtual_memory().percent
    except Exception:
        # fallback: assume moderate load so we stay conservative
        return 50.0, 60.0


_ema = {"cpu": None}

def _smoothed_cpu(alpha=0.4):
    """EMA-smoothed CPU so timers don't flap on momentary spikes. alpha = new-sample weight."""
    cpu, ram = _cpu_ram()
    prev = _ema["cpu"]
    s = cpu if prev is None else alpha * cpu + (1 - alpha) * prev
    _ema["cpu"] = s
    return s, ram


def delay(base=2.0, target=0.85, max_delay=120.0):
    """Algebraically sound inter-call delay from telemetry — queueing-theory expected wait.

    Treat the host as an M/M/1 queue with utilization rho = max(cpu,ram)/100. The mean wait in
    such a queue is proportional to rho/(1-rho): near-zero when idle, and -> infinity as rho -> 1.
    So we space calls more as load rises and NEVER stack work near saturation (the thrash/heap
    cause). EMA-smoothed; rho capped just below `target` to stay finite; clamped to [base/4, max].
    """
    cpu, ram = _smoothed_cpu()
    rho = max(cpu, ram) / 100.0
    rho = min(rho, target * 0.999)                 # target = practical ceiling
    wait = base * (rho / (1.0 - rho))              # expected-wait form
    return float(min(max_delay, max(base * 0.25, wait)))


def settle(base=1.5):
    """Pause to let heap/GC recover after a heavy op — prevents the thrash you saw."""
    time.sleep(delay(base=base))


# ── HARD THROTTLE: models respond at most once every few minutes (system-wide) ──────────
_CONFIG_JSON = os.path.join(VIPER, "logs", ".governor_config.json")
def get_min_interval_s() -> int:
    """Get min interval s (function)."""
    try:
        import json
        if os.path.exists(_CONFIG_JSON):
            with open(_CONFIG_JSON, "r") as f:
                cfg = json.load(f)
                if "min_interval_s" in cfg:
                    return int(cfg["min_interval_s"])
    except Exception:
        pass
    return int(os.environ.get("VIPER_MODEL_MIN_INTERVAL", "180"))

_THROTTLE = os.path.join(VIPER, "logs", ".model_throttle")

def throttle(min_interval_s: int = None) -> dict:
    """Persistent, cross-process gate: a model call is allowed only if at least min_interval_s
    has passed since the LAST one (recorded in a file so all processes share it). This is the
    'respond every few minutes' rule — it stops back-to-back calls that thrash the box.
    Scales interval dynamically based on real-time CPU utilization spikes.
    """
    iv = get_min_interval_s() if min_interval_s is None else min_interval_s
    
    # Telemetry-based sliding scaling: space calls more if CPU load rises
    cpu, _ = _cpu_ram()
    if cpu > 40:
        load_modifier = 1.0 + (cpu / 100.0)
        iv = int(iv * load_modifier)

    now = time.time()
    try:
        last = float(open(_THROTTLE).read().strip())
    except Exception:
        last = 0.0
    gap = now - last
    if gap < iv:
        return {"ok": False, "wait_s": round(iv - gap, 1)}
    try:
        os.makedirs(os.path.dirname(_THROTTLE), exist_ok=True)
        _tmp_th = _THROTTLE + ".tmp"                         # atomic write (2026-08-02, race_risk fix)
        open(_tmp_th, "w").write(str(now))
        os.replace(_tmp_th, _THROTTLE)
    except Exception:
        pass
    return {"ok": True, "wait_s": 0}


THRESHOLD = 80   # simple line: over this CPU% => overloaded boolean trips

def overloaded(threshold=THRESHOLD) -> bool:
    """Simple linear load check — the boolean everything keys off."""
    cpu, ram = _cpu_ram()
    return cpu > threshold or ram > 92


def balance() -> dict:
    """SIMPLE linear load balancing. Heartbeat ping -> if over 80% downscale model/cores/memory;
    if nice and idle, upscale. One boolean drives it. Attach this to any model-running script."""
    cpu, ram = _cpu_ram()
    hot = cpu > THRESHOLD or ram > 92
    if hot:
        # smollm2:360m is NOT approved (ollama_guard.approved -> False; Chris,
        # 2026-08-24: "no smoll") - found 2026-11-22 by the mutation-hardened
        # selftest; the hot rung downsizes on context+mmap of the approved
        # small model now, like TIERS already does.
        cfg = {"model": "qwen2.5-coder:0.5b",  "cores": 1, "ctx": 2048, "mmap": True}   # ctx floor 2048, Chris 11-09
    elif cpu < 40:
        cfg = {"model": "qwen2.5-coder:1.5b",  "cores": 1, "ctx": 4096, "mmap": True}
    else:
        cfg = {"model": "qwen2.5-coder:0.5b",  "cores": 1, "ctx": 2048, "mmap": False}
    cfg.update({"overloaded": hot, "cpu": round(cpu, 1), "ram": round(ram, 1)})
    log(cpu, ram, "balance:" + ("downscale" if hot else "upscale" if cpu < 40 else "steady"))
    return cfg


def snapshot() -> dict:
    """Snapshot (function)."""
    cpu, ram = _cpu_ram()
    state = "critical" if (cpu >= CRITICAL_CPU or ram >= CRITICAL_RAM) else \
            "idle" if cpu < 25 else "normal" if cpu < 55 else "busy"
    return {"cpu": round(cpu, 1), "ram": round(ram, 1), "state": state,
            "ts": datetime.now().isoformat(timespec="seconds")}


def pick(min_free_ram=False) -> dict | None:
    """Sliding scale: the biggest tier the load allows. Bottoms out, rarely defers.

    IT USED TO DEFER ALWAYS. The condition was `cpu >= CRITICAL_CPU (82) or
    ram >= CRITICAL_RAM (92)`, and CPU on this box is 99.4-100% sustained by
    design -- NO GPU, ALL CPU. So pick() returned None on every call, and a
    governor that abstains whenever it is asked leaves every caller sizing its
    own model, which is precisely what it exists to prevent. Caught by the
    selftest written 2026-09-09, which asserts pick() returns a tier.

    RAM still defers, because RAM genuinely varies here (66-72% observed) and
    running out is a real failure rather than the intended operating point.
    CPU is reported and no longer vetoes. VIPER_RG_CPU_VETO=1 restores the old
    behaviour for a box where CPU headroom means something.
    """
    cpu, ram = _cpu_ram()
    cpu_vetoes = os.environ.get("VIPER_RG_CPU_VETO", "") == "1"
    if ram >= CRITICAL_RAM or (cpu_vetoes and cpu >= CRITICAL_CPU):
        log(cpu, ram, "defer")
        return None
    for tier in TIERS:                     # big first; take the biggest that fits
        if cpu <= tier["max_cpu"] and ram <= tier["max_ram"]:
            log(cpu, ram, tier["name"])
            return dict(tier)
    log(cpu, ram, "small-forced")
    return dict(TIERS[-1])                  # never fully refuse unless critical


def one_core_env() -> dict:
    """Env that pins model math to a SINGLE core (and Ollama to 1 model / no parallelism)."""
    e = dict(os.environ)
    e.update({
        "OMP_NUM_THREADS": "1", "OPENBLAS_NUM_THREADS": "1", "MKL_NUM_THREADS": "1",
        "NUMEXPR_NUM_THREADS": "1", "TORCH_NUM_THREADS": "1",
        "OLLAMA_NUM_PARALLEL": "1", "OLLAMA_MAX_LOADED_MODELS": "1",
        "OLLAMA_NUM_THREAD": "1", "OLLAMA_KEEP_ALIVE": "10m",   # keep mmap warm but single
        "OLLAMA_MAX_QUEUE": "4",
    })
    return e


def wait_for_capacity(timeout=60, target_cpu=70) -> bool:
    """Throttle/space calls: block until CPU drops below target (or timeout). Never stack inference."""
    start = time.time()
    while time.time() - start < timeout:
        cpu, ram = _cpu_ram()
        if cpu < target_cpu and ram < CRITICAL_RAM:
            return True
        time.sleep(1.5)                    # auto-spacing
    return False


def log(cpu, ram, decision):
    """This Python function logs CPU and RAM usage along with a decision to a SQLite database.

    Args: cpu, ram, decision.
    """
    try:
        c = sqlite3.connect(TELE_DB, timeout=5, check_same_thread=False)
        c.execute("CREATE TABLE IF NOT EXISTS resource_governor(ts TEXT, cpu REAL, ram REAL, decision TEXT)")
        c.execute("INSERT INTO resource_governor VALUES(?,?,?,?)",
                  (datetime.now().isoformat(timespec="seconds"), cpu, ram, decision))
        c.commit(); c.close()
    except Exception:
        pass


if __name__ == "__main__" and "--selftest" not in sys.argv:
    import json
    s = snapshot()
    t = pick()
    print(json.dumps({"now": s, "chosen_tier": t, "one_core": {
        k: one_core_env()[k] for k in ("OMP_NUM_THREADS", "OLLAMA_NUM_PARALLEL", "OLLAMA_MAX_LOADED_MODELS")}}, indent=2))
    # --selftest dispatch lives at the bottom of the file, after all defs.



def _rg_check(fn, *args, **kwargs):
    """Run one selftest check: a broken target (ImportError, TypeError,
    AttributeError, sqlite failure, ...) turns into False, never an abort."""
    try:
        r = fn(*args, **kwargs)
    except Exception:
        r = False
    return bool(r)


def _selftest():
    """Real selftest contract: one guarded check per public decision function.

    Structure (contract 2026-11-09):
      - state isolated in tempfile.mkdtemp(): _CONFIG_JSON, _THROTTLE,
        TELE_DB are rebound to temp paths and restored in `finally`;
      - telemetry isolated: the real _cpu_ram is monkeypatched to scripted
        values so every branch is exercised deterministically and the run
        takes seconds (no 1.5s sleeps, no 0.3s cpu_percent stalls);
      - every check wrapped in _rg_check: a broken target scores False, the
        suite keeps running;
      - module globals (TIERS, THRESHOLD, CRITICAL_*) saved and restored in
        the same finally, so a mutated module never leaks state.

    2026-11-22 mutation-hardening pass (hermes): added max_delay-cap, rho
    target-clamp and EMA-history checks for delay(); load-scaled interval for
    throttle(); inclusive tier boundary for pick(); delay-shaped (not
    constant) sleep for settle(); exact "1" thread caps for one_core_env(); and
    an approved-model gate over every balance() rung. That gate exposed
    smollm2:360m still hardcoded in balance()'s hot branch -- the one place
    the 2026-09-09 banned-model fix missed -- and it now hands out the
    approved small model instead.

    Prints {"module","ok","count","failed"} and exits 0 on pass (the CLI
    dispatch in __main__); the function itself RETURNS that report so the
    orchestrator's in-process probe runner can score it.
    """
    import json
    import tempfile
    import shutil

    checks = {}
    saved = {k: globals()[k] for k in ("TIERS", "THRESHOLD", "CRITICAL_CPU",
                                       "CRITICAL_RAM", "_CONFIG_JSON",
                                       "_THROTTLE", "TELE_DB", "_cpu_ram", "_ema")}
    tmp = tempfile.mkdtemp(prefix="rg_selftest_")
    try:
        # -- isolate state ------------------------------------------------
        globals()["_CONFIG_JSON"] = os.path.join(tmp, "cfg.json")
        globals()["_THROTTLE"]   = os.path.join(tmp, "throttle")
        globals()["TELE_DB"]     = os.path.join(tmp, "tele.db")
        globals()["_ema"]        = {"cpu": None}

        # deterministic telemetry: a load queue the checks drive
        load = {"cpu": 10.0, "ram": 40.0}
        globals()["_cpu_ram"] = lambda: (load["cpu"], load["ram"])

        # -- delay() : M/M/1 expected-wait curve --------------------------
        def _ck_delay_low():
            load.update(cpu=10.0, ram=40.0)
            globals()["_ema"]["cpu"] = None
            d = delay(base=2.0, target=0.85, max_delay=120.0)
            globals()["_ema"]["cpu"] = None      # fresh EMA: idle rho=0.4 -> wait=base*2/3
            low_ok = delay(base=2.0) < 2.0 and 0 < d <= 120.0
            return low_ok

        def _ck_delay_floor_binds():
            # The clamp shape is `min(max_delay, max(base*0.25, wait))`. A mutant that returns
            # the raw unclamped/unscaled wait drops BELOW the floor when the floor binds:
            # base*0.25=1.5 > wait at idle for base=6 (rho=0.40 -> wait=1.5*|2/3-1|.. see M02).
            load.update(cpu=10.0, ram=40.0)
            globals()["_ema"]["cpu"] = None
            d = delay(base=6.0, target=0.85, max_delay=120.0)
            # floor = 1.5; raw wait = 6*(0.4/0.6)=4.0 -- floor does NOT bind here. Use load that
            # makes wait tiny: base=0.4 -> floor=0.1, wait=0.27 (floor still loose). The floor
            # binds when base*0.25 > base*(rho/(1-rho)) i.e. rho < 0.2: cpu=5,ram=10 -> rho=.1
            load.update(cpu=5.0, ram=10.0)
            globals()["_ema"]["cpu"] = None
            d2 = delay(base=2.0, target=0.85, max_delay=120.0)
            # rho=0.10 -> raw wait = 2*0.111=0.222 < floor 0.5, so correct code returns 0.5
            return d2 >= 0.49 and abs(d2 - 0.5) < 0.01
        checks["delay_finite_and_clamped_low_load"] = _rg_check(_ck_delay_low)
        checks["delay_floor_binds_when_wait_below_it"] = _rg_check(_ck_delay_floor_binds)

        def _ck_delay_rises():
            load.update(cpu=70.0, ram=40.0)
            globals()["_ema"]["cpu"] = None
            d_hot = delay(base=2.0)
            load.update(cpu=10.0, ram=40.0)
            globals()["_ema"]["cpu"] = None
            d_idle = delay(base=2.0)
            return d_hot > d_idle * 3
        checks["delay_rises_with_load"] = _rg_check(_ck_delay_rises)

        def _ck_delay_target_clamp():
            # rho must clamp to target*0.999 BEFORE the wait formula: with
            # target 0.60 the result stays ~2.99s even though raw rho is 0.99
            # (an uncapped rho would blow to ~198s before the max_delay cap).
            load.update(cpu=99.0, ram=50.0)
            globals()["_ema"]["cpu"] = None
            d = delay(base=2.0, target=0.60, max_delay=60.0)
            return 2.90 <= d <= 3.05
        def _ck_delay_cap():
            # max_delay is a real ceiling: cap 0.99 -> raw wait ~180s, result 100.
            load.update(cpu=99.0, ram=50.0)
            globals()["_ema"]["cpu"] = None
            d = delay(base=2.0, target=0.99, max_delay=100.0)
            return d <= 100.0 and d > 99.99
        def _ck_delay_ema():
            # EMA must blend history 0.6 with the new sample 0.4:
            # prev 80 + sample 20 -> 56 -> wait 2.55 (fresh-only -> 0.5 floor;
            # history-only -> 8.0; alpha inverted -> 1.57: all caught here).
            load.update(cpu=20.0, ram=40.0)
            globals()["_ema"]["cpu"] = 80.0
            d = delay(base=2.0)
            return 2.40 <= d <= 2.70
        checks["delay_clamps_rho_to_target"] = _rg_check(_ck_delay_target_clamp)
        checks["delay_respects_max_delay_cap"] = _rg_check(_ck_delay_cap)
        checks["delay_uses_ema_history"] = _rg_check(_ck_delay_ema)

        # -- settle() : sleeps a delay-shaped amount ----------------------
        def _ck_settle():
            load.update(cpu=5.0, ram=40.0)          # rho=0.4 -> raw wait = 0.2*2/3
            globals()["_ema"]["cpu"] = None
            expected = delay(base=0.2)              # the exact shape settle must sleep
            globals()["_ema"]["cpu"] = None
            t0 = time.time()
            settle(base=0.2)
            dt = time.time() - t0
            return 0.8 * expected <= dt <= 3.5 * expected   # delay-shaped, not constant
        checks["settle_sleeps_briefly_under_idle"] = _rg_check(_ck_settle)

        # -- get_min_interval_s() : config file > env > 180 default -------
        def _ck_interval_default():
            os.environ.pop("VIPER_MODEL_MIN_INTERVAL", None)
            if os.path.exists(globals()["_CONFIG_JSON"]):
                os.remove(globals()["_CONFIG_JSON"])
            return get_min_interval_s() == 180
        checks["min_interval_default_180"] = _rg_check(_ck_interval_default)

        def _ck_interval_env():
            os.environ["VIPER_MODEL_MIN_INTERVAL"] = "42"
            try:
                return get_min_interval_s() == 42
            finally:
                os.environ.pop("VIPER_MODEL_MIN_INTERVAL", None)
        checks["min_interval_env_override"] = _rg_check(_ck_interval_env)

        def _ck_interval_config():
            import json as _json
            with open(globals()["_CONFIG_JSON"], "w") as f:
                _json.dump({"min_interval_s": 7}, f)
            return get_min_interval_s() == 7
        checks["min_interval_config_wins"] = _rg_check(_ck_interval_config)

        # -- throttle() : gate closes inside the window, opens after ------
        def _ck_throttle_blocks_then_allows():
            os.remove(globals()["_THROTTLE"]) if os.path.exists(globals()["_THROTTLE"]) else None
            load.update(cpu=10.0, ram=40.0)          # below 40 -> no load scaling
            a = throttle(2)
            if not (a.get("ok") is True and a.get("wait_s") == 0):
                return False
            b = throttle(2)                           # immediate second call
            return b.get("ok") is False and 0 < b.get("wait_s", 0) <= 2.0
        checks["throttle_blocks_within_interval"] = _rg_check(_ck_throttle_blocks_then_allows)

        def _ck_throttle_reopens():
            # backdate the ledger past the interval: next call must be allowed
            with open(globals()["_THROTTLE"], "w") as f:
                f.write(str(time.time() - 10.0))
            c = throttle(2)
            return c.get("ok") is True
        checks["throttle_reopens_after_interval"] = _rg_check(_ck_throttle_reopens)

        def _ck_throttle_scales():
            # cpu>40 scales the interval: at cpu 60, iv 2 -> int(2*1.6)=3, so a
            # call 2.5s after the last must still be BLOCKED (unscaled iv 2
            # would pass it). A dropped load_modifier is caught here.
            if os.path.exists(globals()["_THROTTLE"]):
                os.remove(globals()["_THROTTLE"])
            load.update(cpu=60.0, ram=40.0)
            a = throttle(2)
            if a.get("ok") is not True:
                return False
            with open(globals()["_THROTTLE"], "w") as f:
                f.write(str(time.time() - 2.5))
            b = throttle(2)
            return b.get("ok") is False and 0 < b.get("wait_s", 0) <= 1.5
        checks["throttle_scales_interval_under_load"] = _rg_check(_ck_throttle_scales)

        # -- overloaded() : bool + linear threshold ----------------------
        def _ck_overloaded_false_idle():
            load.update(cpu=10.0, ram=40.0)
            return overloaded(80) is False
        checks["overloaded_false_when_idle"] = _rg_check(_ck_overloaded_false_idle)

        def _ck_overloaded_true_cpu():
            load.update(cpu=85.0, ram=40.0)
            return overloaded(80) is True
        checks["overloaded_true_over_cpu_threshold"] = _rg_check(_ck_overloaded_true_cpu)

        def _ck_overloaded_ram_line():
            load.update(cpu=10.0, ram=93.0)
            return overloaded(80) is True            # ram > 92 trips regardless of threshold arg
        checks["overloaded_trips_on_ram_92"] = _rg_check(_ck_overloaded_ram_line)

        # -- balance() : three configs off one boolean --------------------
        def _ck_balance_idle():
            load.update(cpu=10.0, ram=40.0)
            b = balance()
            return (b.get("model") == "qwen2.5-coder:1.5b" and b.get("cores") == 1
                    and b.get("ctx") == 4096 and b.get("overloaded") is False)
        checks["balance_idle_upscale_big"] = _rg_check(_ck_balance_idle)

        def _ck_balance_mid():
            load.update(cpu=50.0, ram=50.0)
            b = balance()
            return (b.get("model") == "qwen2.5-coder:0.5b" and b.get("cores") == 1
                    and b.get("overloaded") is False)
        checks["balance_mid_steady_small"] = _rg_check(_ck_balance_mid)

        def _ck_balance_hot():
            load.update(cpu=85.0, ram=50.0)
            b = balance()
            return (b.get("model") == "qwen2.5-coder:0.5b" and b.get("overloaded") is True
                    and b.get("ctx") == 2048 and b.get("mmap") is True)
        checks["balance_hot_downscale"] = _rg_check(_ck_balance_hot)

        def _ck_balance_models_approved():
            # every rung balance() can hand out must pass ollama_guard.approved --
            # this check exposed smollm2:360m still live in the hot branch.
            import ollama_guard as _og
            ok = True
            for _cpu, _ram in ((10.0, 40.0), (50.0, 50.0), (85.0, 50.0)):
                load.update(cpu=_cpu, ram=_ram)
                m = balance().get("model")
                ok = ok and bool(m) and _og.approved(m)
            return ok
        checks["balance_cfg_models_approved"] = _rg_check(_ck_balance_models_approved)

        # -- snapshot() : state ladder ------------------------------------
        def _ck_snapshot_shape():
            load.update(cpu=10.0, ram=40.0)
            s = snapshot()
            return (all(k in s for k in ("cpu", "ram", "state", "ts"))
                    and s["state"] == "idle")
        checks["snapshot_shape_idle"] = _rg_check(_ck_snapshot_shape)

        def _ck_snapshot_ladder():
            ok = True
            load.update(cpu=24.0, ram=40.0); ok = ok and snapshot()["state"] == "idle"
            load.update(cpu=25.0, ram=40.0); ok = ok and snapshot()["state"] == "normal"   # 25 boundary: idle is cpu<25 only
            load.update(cpu=30.0, ram=40.0); ok = ok and snapshot()["state"] == "normal"
            load.update(cpu=50.0, ram=40.0); ok = ok and snapshot()["state"] == "normal"   # normal band upper half: kills a 45-shrunk ladder
            load.update(cpu=55.0, ram=40.0); ok = ok and snapshot()["state"] == "busy"     # 55 boundary: busy starts at cpu>=55
            load.update(cpu=60.0, ram=40.0); ok = ok and snapshot()["state"] == "busy"
            load.update(cpu=83.0, ram=40.0); ok = ok and snapshot()["state"] == "critical"
            return ok
        checks["snapshot_state_ladder"] = _rg_check(_ck_snapshot_ladder)

        # -- pick(min_free_ram) : sliding scale, never abstains -----------
        tiers_mod = {t["name"]: t for t in TIERS}

        def _ck_pick_idle_big():
            load.update(cpu=10.0, ram=40.0)
            p = pick()
            return isinstance(p, dict) and p.get("name") == "big" \
                and p.get("model") == tiers_mod["big"]["model"]
        checks["pick_idle_returns_big"] = _rg_check(_ck_pick_idle_big)

        def _ck_pick_monotone():
            # heavier load must never pick a bigger tier than lighter load
            load.update(cpu=10.0, ram=40.0); p1 = pick()
            load.update(cpu=60.0, ram=60.0); p2 = pick()
            order = {t["name"]: i for i, t in enumerate(TIERS)}
            return p1 and p2 and order[p2["name"]] >= order[p1["name"]]
        checks["pick_never_upscales_under_load"] = _rg_check(_ck_pick_monotone)

        def _ck_pick_small_forced():
            load.update(cpu=75.0, ram=70.0)          # above every max_cpu except small(80)
            p = pick()
            return p is not None and p.get("name") == "small"
        checks["pick_bottoms_out_small_not_none"] = _rg_check(_ck_pick_small_forced)

        def _ck_pick_boundary():
            load.update(cpu=55.0, ram=80.0)          # exactly medium.max_cpu / max_ram
            p = pick()
            return p is not None and p.get("name") == "medium"
        checks["pick_max_cpu_boundary_inclusive"] = _rg_check(_ck_pick_boundary)

        def _ck_pick_ram_defer():
            load.update(cpu=10.0, ram=95.0)          # ram >= CRITICAL_RAM is the real veto
            return pick() is None
        checks["pick_ram_critical_defers"] = _rg_check(_ck_pick_ram_defer)

        # -- one_core_env() ----------------------------------------------
        def _ck_one_core():
            e = one_core_env()
            ones = ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS",
                    "NUMEXPR_NUM_THREADS", "TORCH_NUM_THREADS", "OLLAMA_NUM_PARALLEL",
                    "OLLAMA_MAX_LOADED_MODELS", "OLLAMA_NUM_THREAD")
            return all(e.get(k) == "1" for k in ones) and bool(e.get("OLLAMA_KEEP_ALIVE")) \
                and bool(e.get("OLLAMA_MAX_QUEUE"))
        checks["one_core_env_pins_threads"] = _rg_check(_ck_one_core)

        # -- wait_for_capacity(timeout, target_cpu) ----------------------
        def _ck_wait_capacity_idle():
            load.update(cpu=10.0, ram=40.0)
            return wait_for_capacity(timeout=0.5, target_cpu=70) is True

        def _ck_wait_capacity_timeout():
            # saturated load never drops below target: the timeout guard must
            # break the loop and return False (a mutant that ignores `timeout`
            # spins forever here and the _rg_check wrapper scores it False)
            load.update(cpu=95.0, ram=40.0)
            return wait_for_capacity(timeout=2.0, target_cpu=70) is False
        checks["wait_capacity_true_when_below_target"] = _rg_check(_ck_wait_capacity_idle)
        checks["wait_capacity_false_after_timeout"] = _rg_check(_ck_wait_capacity_timeout)

        # -- log(cpu, ram, decision) : sqlite round-trip ------------------
        def _ck_log_roundtrip():
            import sqlite3 as _sq
            log(11.1, 22.2, "selftest-row")
            c = _sq.connect(globals()["TELE_DB"])
            row = c.execute("SELECT cpu, ram, decision FROM resource_governor "
                            "ORDER BY rowid DESC LIMIT 1").fetchone()
            c.close()
            return bool(row) and abs(row[0] - 11.1) < 0.01 and abs(row[1] - 22.2) < 0.01 \
                and row[2] == "selftest-row"
        checks["log_writes_sqlite_row"] = _rg_check(_ck_log_roundtrip)

        # -- model policy still holds (approved models only) --------------
        def _ck_models_approved():
            import ollama_guard as _og
            return not [t["model"] for t in TIERS if not _og.approved(t["model"])]
        checks["all_tier_models_approved"] = _rg_check(_ck_models_approved)
    finally:
        for k, v in saved.items():
            globals()[k] = v
        shutil.rmtree(tmp, ignore_errors=True)

    # post-restore integrity: the sandboxed run must leave production state
    # exactly as found — a leak here scores the whole run failed.
    checks["production_state_restored"] = _rg_check(
        lambda: all(globals()[k] == v for k, v in saved.items()))

    failed = sorted(k for k, v in checks.items() if v is False)
    # plain return: orchestrator's probe runner calls _selftest() IN-PROCESS and
    # scores the returned dict; a sys.exit inside the function surfaces to the
    # runner as SystemExit and scores FAILING. The CLI emit/exit lives in the
    # __main__ block at the bottom.
    return {"module": "resource_governor", "ok": not failed,
            "count": len(checks), "failed": failed}


def _selftest_scaffold_retired():
    """Scaffold inserted by batch_layers on 2026-08-25.

    Returns ok=False ON PURPOSE. A stub that returned True would convert an
    unverified module into one that CLAIMS to work, and a claim is worse than a
    blank. Replace the checks below with real ones and delete `scaffold`.
    """
    checks = {}
    checks["module_imports"] = True          # reaching this line proves it
    checks["has_real_checks"] = False        # <- the only thing to fix here
    failed = sorted(k for k, v in checks.items() if not v)
    return {"ok": not failed, "failed": failed, "checks": checks,
            "scaffold": True, "count": len(checks)}


# ── VIPER AXIOMS ─────────────────────────────────────────────────────────────
#   never make code twice
#   never make mistakes twice
#   only add never delete
#   nothing runs forever nothing lives for free
# ─────────────────────────────────────────────────────────────────────────────



if __name__ == "__main__" and "--selftest" in sys.argv:
    _r = _selftest()       # returns {"module","ok","count","failed"}
    import json
    print(json.dumps(_r, indent=2))
    sys.exit(0 if _r.get("ok") else 1)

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
