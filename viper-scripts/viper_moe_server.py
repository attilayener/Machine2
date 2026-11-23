"""
viper_moe_server.py — lightweight OpenAI-compatible bridge at :8765
Forwards to Ollama at :11434. Model: see MODEL below (fits Quadro 4000 3GB VRAM).
Rule-based T4 fallback if Ollama is down — never hangs the GUI.
"""
import time
import os, re, sys, json, urllib.request, urllib.error, logging, threading
from flask import Flask, request, jsonify, Response, stream_with_context

logging.basicConfig(level=logging.WARNING)
app = Flask(__name__)

# ── THE FAIR MIC ────────────────────────────────────────────────────────────
# Cellular mic: one Ollama call at a time -- queues rather than 500s on
# concurrent requests. That part was always right and is unchanged.
#
# WHAT WAS WRONG: it was a plain lock, so it was FIRST-COME. This box runs
# coding_engine's soak as a VITAL 24/7 service, mining a challenge every tick.
# A background competitor that never sleeps will win a first-come lock
# essentially always, so an interactive request queued behind it and burned its
# whole timeout waiting. Measured 2026-09-07: three `viper bot build` attempts
# "failed" at 181s, 951s and 951s. None was a council fault -- `mic_held` was
# True the entire time. A queue is not a fault, but reported as TimeoutError it
# sent me chasing three phantom diagnoses.
#
# THE FIX IS YIELD, NOT PREEMPTION. An ollama call in flight cannot be
# interrupted -- the weights are loaded and the tokens are coming. So the rule
# is about STARTING, not stopping:
#
#     a BACKGROUND caller will not START a new call while an INTERACTIVE one
#     is waiting.
#
# That bounds an interactive wait to at most ONE background call in progress
# (~43s warm on this box) instead of forever. Nothing is killed, nothing is
# starved: background work resumes the moment the foreground queue is empty,
# which is the same shape as priority_arbiter's rule for CPU -- "when Aegis is
# active everything below the threshold yields; when Aegis is quiet the swarm
# runs at gentle background."
#
# Callers identify themselves with X-Caller-ID. Anything not on the background
# list counts as interactive, because an UNKNOWN caller is far more likely to
# be a person waiting than a daemon: the failure we can afford is a background
# job being slightly too polite.
_ollama_lock = threading.Lock()
_mic_waiting = threading.Semaphore(0)      # not used for counting; see _fg_waiting
_fg_waiting = 0                            # interactive callers currently queued
_fg_lock = threading.Lock()
BACKGROUND_CALLERS = {c.strip().lower() for c in os.environ.get(
    "VIPER_MOE_BACKGROUND_CALLERS",
    "soak,coding-soak,coding_engine,miner,miner_daemon,mining_pair,agent_turn,"
    "foundry,skeptic,quality_report,fix_block").split(",") if c.strip()}
    # fix_block added 2026-09-23: never sent a caller id, so _caller_of's
    # "unknown = interactive" default (see its own docstring) let its repair
    # retries fight FIFO with real interactive callers instead of yielding.
    # Reproduced live: a house chat request stalled behind it with no
    # completion. fix_block.py now also self-identifies -- this entry is
    # belt and braces for the same reason ollama_cpu.pin() is: a caller that
    # forgets is not a caller that fails loudly, it just quietly wins the race
    # it should have lost.
BG_YIELD_TIMEOUT_S = float(os.environ.get("VIPER_MOE_BG_YIELD_S", "120"))


def _is_background(caller):
    return str(caller or "").strip().lower() in BACKGROUND_CALLERS


class _Mic:
    """Acquire the mic, yielding to interactive callers.

    Used as `with _mic(caller):`. Interactive callers register their wait so a
    background caller can see them; background callers wait for the foreground
    queue to drain before taking the lock at all.
    """

    def __init__(self, caller=None, model=None):
        self.bg = _is_background(caller)
        self.caller = caller
        self.model = model
        self.box_mic = None         # the BOX-WIDE cellular mic token (model_lock)
        self.counted = False        # did THIS instance raise the waiting count?

    def __enter__(self):
        # In-process order first (interactive ahead of background), then the BOX-WIDE
        # cellular mic (Chris 2026-09-29: one model at a time across every process,
        # tier order, AEGIS resident). A person waiting = tier 1, background = tier 3.
        self._take_lock()
        try:
            import model_lock
            self.box_mic = model_lock.mic_acquire(
                self.model, tier=3 if self.bg else 1,
                reason="house/%s" % (self.caller or "interactive"))
        except Exception as e:
            _ollama_lock.release()
            if self.counted:
                global _fg_waiting
                with _fg_lock:
                    _fg_waiting = max(0, _fg_waiting - 1)
                self.counted = False
            raise
        return self

    def _take_lock(self):
        global _fg_waiting
        if not self.bg:
            # Register the wait BEFORE blocking, so any background caller
            # polling right now can see it and stand down.
            with _fg_lock:
                _fg_waiting += 1
            self.counted = True
            try:
                _ollama_lock.acquire()
            except BaseException:
                # THE INCREMENT MUST NEVER OUTLIVE THE WAIT. Observed
                # 2026-09-08: telemetry reported mic_waiting_interactive=1
                # steady for sixty seconds. The increment sat outside any try,
                # so a request thread killed between here and __exit__ -- a
                # client disconnect is enough -- left the counter raised
                # forever, and a permanently "waiting" phantom makes every
                # background caller yield to nobody.
                #
                # BG_YIELD_TIMEOUT_S bounds the damage (background stops
                # yielding after 120s), which is why this degraded quietly
                # instead of starving the soak outright. A safety net catching
                # a leak is not a reason to keep the leak.
                with _fg_lock:
                    _fg_waiting = max(0, _fg_waiting - 1)
                self.counted = False
                raise
            return self

        # BACKGROUND NEVER HOLDS A PLACE IN THE QUEUE.
        #
        # First attempt only blocked NEW background arrivals, and measured
        # 2026-09-07 that was not enough: three soak calls had already queued on
        # the lock, so an interactive request arriving afterwards still went to
        # the BACK of a FIFO and waited 299.3s behind all three. A lock queue
        # cannot be reordered once you are standing in it.
        #
        # So a background caller never stands in it. It polls with a short
        # timeout and, between attempts, re-checks whether anyone interactive is
        # waiting. If someone is, it drops out of contention entirely and tries
        # again later. The mic is therefore free the instant the in-flight call
        # finishes, and the interactive caller -- which IS blocking on the lock
        # -- takes it next.
        #
        # Bounded on both sides: an interactive caller waits at most one
        # in-flight call, and a background caller gives up yielding after
        # BG_YIELD_TIMEOUT_S so a stuck foreground can never starve it forever.
        deadline = time.time() + BG_YIELD_TIMEOUT_S
        while True:
            with _fg_lock:
                someone_waiting = _fg_waiting > 0
            if someone_waiting and time.time() < deadline:
                time.sleep(0.2)
                continue
            if _ollama_lock.acquire(timeout=0.25):
                return self
            if time.time() > deadline + BG_YIELD_TIMEOUT_S:
                _ollama_lock.acquire()          # last resort, never deadlock
                return self

    def __exit__(self, *exc):
        global _fg_waiting
        try:
            try:
                import model_lock
                model_lock.mic_release(self.box_mic, self.model)
            except Exception as e:
                log.warning("box mic release failed: %s: %s", type(e).__name__, e)
            _ollama_lock.release()
        finally:
            # Decrement ONLY if this instance incremented. Keying off `self.bg`
            # alone would over-decrement whenever the acquire path had already
            # rolled its own count back, and a counter that can go negative is
            # a counter that stops meaning anything.
            if self.counted:
                with _fg_lock:
                    _fg_waiting = max(0, _fg_waiting - 1)
                self.counted = False
        return False


def _mic(caller=None, model=None):
    return _Mic(caller, model)

OLLAMA_URL = "http://127.0.0.1:11434/api/chat"
# Module logger. 2026-09-19: _ollama_sync's except called log.warning but `log`
# did not exist, so every ollama hiccup became a NameError -> HTTP 500, and the
# traceback buried the real exception (3,651 occurrences and counting). The
# error path itself must never be the error.
log = logging.getLogger("viper_moe_server")
sys.path.insert(0, r"C:\Viper\scripts")
import ollama_cpu                       # the one place that knows num_gpu=0

# chat_kernels.py OWNS the chat model (20 kernels, `kernel <name>` in the window).
# It does not live in scripts/, so it is imported by path rather than copied here:
# a second copy of the kernel table would drift from the one the GUI writes to,
# and the stale one would win because it is the one the server reads.
for _p in (r"C:\Viper\projects", r"C:\Users\viper\gan-otg-db"):
    if _p not in sys.path:
        sys.path.append(_p)
try:
    import chat_kernels
except Exception as _e:                 # never silent -- see never_twice 2026-08-22
    chat_kernels = None
    logging.getLogger("viper_moe_server").warning(
        "chat_kernels unavailable (%s: %s) -- falling back to MODEL", type(_e).__name__, _e)

# Fallback only. The live answer is _model(), below.
MODEL      = "tinyllama:1.1b"   # 637 MB, CPU only -- this box has no usable GPU.
# 120s was too short for a code-sized prompt on four cores: fix_block timed
# out at exactly 120.0s on 2026-08-29 with the miner paused, i.e. with the
# whole box to itself. A repair that never returns is not a slow repair, it
# is a missing one. Overridable so a GUI can stay snappy while a batch job
# waits properly.
# THE 2.5x RULE, and it has to match the CALLER or the chain lies.
# Chris, 2026-09-07: "2.5 times process is the time allotted for every process".
#
# Measured cold load for qwen2.5-coder:3b through here: 379.6s. 2.5x = 950s.
# This was 600s while code_miner now allows 950s -- so the house would have
# given up 350s BEFORE its caller did, and the caller would have reported a
# clean upstream failure for a request that was still perfectly alive. Two
# numbers, each defensible alone, impossible together: the same shape as
# self_update's 600s suite inside a 300s cap.
#
# A timeout only means anything when every layer of the call agrees on it.
SYNC_TIMEOUT_S = float(os.environ.get("VIPER_MOE_SYNC_TIMEOUT_S", "950"))

# Measured 2026-08-28 on this box: with keep_alive=0 a tinyllama call cost a 38s
# model LOAD every single time (and >300s once a second request queued behind it,
# because OLLAMA_NUM_PARALLEL was 1). Pinned, the same call is 0.5s. That is 76x,
# and none of it was thinking — it was reloading 657 MB off disk per keystroke.
# One-shot mmap (keep_alive=0) is the right call for a SIDECAR that fires once an
# hour and should not hold VRAM. It is the wrong call for the chat box a human is
# typing into. Sidecars pass keep_alive="0" explicitly; the chat path stays pinned.
KEEP_ALIVE = os.environ.get("VIPER_MOE_KEEP_ALIVE", "30m")
SYSTEM     = ("You are Moe — Chris's local AI on the Viper workstation. "
              "Be direct, concrete, and helpful. Answer in 2-4 sentences unless asked for more.")

# Rule-based T4 keywords (zero ML, instant)
_RULES = {
    ("hello", "hi", "hey"):      "Moe online. Ready.",
    # Interpolated from MODEL, never spelled out. This line said "gemma2:2b" long
    # after MODEL became tinyllama, so asking Moe for status reported a model the
    # server had not called in months. A hardcoded name is a label that drifts.
    ("status", "health", "ping"): f"Viper system nominal. Ollama running {MODEL} on CPU (no usable GPU on this box).",
    ("model", "models"):          f"Active model: {MODEL}, CPU only.",
    ("help",):                    "Ask me anything. I'm connected to your local Ollama stack.",
}

# A rule may only answer a SHORT prompt. "status" inside 400 characters of
# Python is not someone asking how the box is; it is a code block that happens
# to contain the word. Six words is a greeting or a status check -- anything
# longer is real work and belongs to the model.
_MAX_RULE_WORDS = 6
_WORD = re.compile(r"[a-z0-9_]+")


def _text_of(content):
    """A message's text, whether `content` is a string or a list of parts.

    THE OPENAI SCHEMA ALLOWS BOTH and this server only ever handled one:

        "content": "hello"                                    <- str
        "content": [{"type": "text", "text": "hello"}, ...]   <- list of parts

    The list form is what any modern OpenAI-compatible client sends, and it
    made the house crash outright:

        viper_moe_server.py:391 augmented = SYSTEM + "\\n\\n" + m.get("content")
        TypeError: can only concatenate str (not "list") to str
        POST /v1/chat/completions 500

    Still happening on 2026-09-09 -- three pairs of 500s in llm-*.log at 00:31,
    02:55 and 05:37. Paired because the caller retries once and the retry is
    shaped exactly like the request that just failed, so it fails identically.
    Every model call on this box is required to go through :8765, so a request
    shape the house cannot parse is not a chat cosmetic: it takes the whole
    inference path down for whoever sends it.

    Unknown part types are skipped rather than stringified -- an image part
    rendered as "{'type': 'image_url', ...}" would be fed to the model as if it
    were something the user typed.
    """
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        out = []
        for part in content:
            if isinstance(part, str):
                out.append(part)
            elif isinstance(part, dict):
                t = part.get("text")
                if isinstance(t, str):
                    out.append(t)
        return "\n".join(out)
    if content is None:
        return ""
    return str(content)


def _rule_match(text):
    """Canned replies, on WHOLE WORDS, and only for a short prompt.

    This was `any(k in low for k in keys)` -- a substring test over the entire
    prompt. "hi" is a substring of this, which, machine, architecture and
    history, so five of six ordinary English prompts were answered with
    "Moe online. Ready." and never reached a model at all. Measured 2026-08-29:

        "Fix this function so it does not raise."  -> Moe online. Ready.
        "Which worker should take the job?"        -> Moe online. Ready.
        "The machine has four cores."              -> Moe online. Ready.
        a code block containing the word status    -> Viper system nominal...

    code_miner's standing law is that ALL model calls go through the house on
    :8765, so this was not a chat cosmetic -- it fed canned status strings into
    the code pipeline as if they were model output. fix_block caught one on
    2026-08-29 only because the string does not parse as Python. Anything
    downstream that accepted prose would have swallowed it silently.

    Two guards, because either alone still leaks: whole-word matching stops
    "hi" inside "this", and the length cap stops a code block that genuinely
    contains the word "status".
    """
    low = (text or "").lower()
    words = _WORD.findall(low)
    if len(words) > _MAX_RULE_WORDS:
        return None
    bag = set(words)
    for keys, reply in _RULES.items():
        if any(k in bag for k in keys):
            return reply
    return None

def _caller_of(body):
    """Who is asking. Body first, then the header, then unknown.

    UNKNOWN COUNTS AS INTERACTIVE. A caller that did not identify itself is far
    more likely to be a person at a prompt than a daemon -- daemons on this box
    all set X-Caller-ID. The failure we can afford is a background job being
    slightly too polite; the one we cannot is a person waiting behind a miner.
    """
    c = (body or {}).get("caller") if isinstance(body, dict) else None
    if not c:
        try:
            c = request.headers.get("X-Caller-ID")
        except Exception:
            c = None
    return c


def _model(requested=None):
    """Which model this request should use.

    Order: what the caller asked for > what chat_kernels says the chat kernel is
    > MODEL. The hardcoded constant used to be the ONLY answer, so switching the
    kernel in the window changed nothing here and the chat kept answering on
    whatever tinyllama was when the file was last edited.
    """
    if requested:
        try:                                   # LOG-ONLY (09-30 banned sweep): measure who asks for a banned model
            import model_router
            model_router.note_banned_request(requested, "house")
        except Exception:
            pass
        return model_choice(requested)
    if chat_kernels is not None:
        try:
            k = chat_kernels.current()
            if k:
                return model_choice(None, k, MODEL)
        except Exception as e:
            log.warning("chat_kernels.current() failed: %s: %s", type(e).__name__, e)
    return model_choice(None, None, MODEL)


def _ollama_sync(messages, model=None, caller=None):
    """Non-streaming call -- returns (text, error).

    HONOURS THE CALLER'S MODEL. This sent {"model": MODEL} unconditionally, so
    every client got tinyllama whichever model it asked for. fix_block asks for
    qwen2.5-coder:0.5b because it is surgical rather than generative, and got a
    1.1b general chat model instead -- then its repairs were judged as though
    the routing had been honoured.

    RETURNS AN ERROR INSTEAD OF PROSE. The except returned the string "Model
    busy or unavailable -- try again in a moment." with a 200. For a GUI that is
    kind; for code_miner and fix_block, whose standing law routes ALL model
    calls through this house, it is a canned sentence entering a code pipeline
    as if the model had written it. The caller now gets the error and decides
    how to render it.

    keep_alive=KEEP_ALIVE pins the model so the next reply is 0.5s, not 38s.
    _ollama_lock is the cellular mic: one Ollama call at a time.
    """
    use = _model(model)
    with _mic(caller, use):
        # options=pin() -- CPU only. Without it ollama autodetects, and on this
        # box that meant Vulkan and 1.6 GB of weights on a 3 GB Kepler card
        # (measured 2026-08-30). The server is fenced too; this is belt and braces.
        payload = json.dumps({"model": use, "messages": messages, "stream": False,
                              "keep_alive": KEEP_ALIVE,
                              "options": ollama_cpu.pin({"num_thread": 4})}).encode()
        req = urllib.request.Request(OLLAMA_URL, data=payload,
                                     headers={"Content-Type": "application/json"}, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=SYNC_TIMEOUT_S) as resp:
                obj = json.loads(resp.read().decode())
                return obj.get("message", {}).get("content", ""), None
        except Exception as e:
            log.warning("ollama sync failed on %s: %s: %s", use, type(e).__name__, e)
            return None, "%s: %s" % (type(e).__name__, str(e)[:160])

def _ollama_stream(messages, model=None, caller=None):
    """Streaming call — yields token/done dicts. keep_alive=KEEP_ALIVE — pinned, see the constant.
    Lock held for the full stream duration — cellular mic, no concurrent calls.

    HONOURS THE CALLER'S MODEL, and is CPU-pinned. Both fixes had already been
    made in _ollama_sync and written up in its docstring; this path never got
    them, so the streaming chat (which is the one the GUI actually uses) still
    sent a hardcoded MODEL with no options.
    """
    use = _model(model)
    with _mic(caller, use):
        payload = json.dumps({"model": use, "messages": messages, "stream": True,
                              "keep_alive": KEEP_ALIVE,
                              "options": ollama_cpu.pin({"num_thread": 4})}).encode()
        req = urllib.request.Request(OLLAMA_URL, data=payload,
                                     headers={"Content-Type": "application/json"}, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=120) as resp:
                for line in resp:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        obj   = json.loads(line)
                        token = obj.get("message", {}).get("content", "")
                        done  = obj.get("done", False)
                        if token:
                            yield {"token": token}
                        if done:
                            yield {"done": True, "answer": ""}
                    except Exception as e:
                        # Not silent. A swallowed except here is how a stream that
                        # is emitting malformed frames looks identical to a quiet
                        # one (never_twice, 2026-08-22).
                        log.warning("stream frame unparsed: %s: %s", type(e).__name__, str(e)[:120])
        except Exception as e:
            # An ERROR, not prose. The canned sentence went to the client with the
            # same shape as a real answer, so a caller could not tell a failure
            # from the model actually saying it -- the bug already fixed in
            # _ollama_sync and left standing here.
            log.warning("ollama stream failed on %s: %s: %s", use, type(e).__name__, e)
            yield {"done": True, "answer": "", "error": "%s: %s" % (type(e).__name__, str(e)[:160])}

# ── HOUSE HEARTBEAT: LIVE-STATE FILE ────────────────────────────────────────
# Write C:\Viper\databases\aegis\house_running.json after every successful
# request, like hive_daemon._write_running. Enables master_heartbeat_scan to
# see that Moe is alive and responsive (not just that the process exists).

HOUSE_RUNNING_FILE = r"C:\Viper\databases\aegis\house_running.json"

def _write_house_running(model_served, elapsed_s, ok=True):
    """Write house_running.json with current Moe status (pid, ts, model, ok)."""
    try:
        payload = {
            "pid": os.getpid(),
            "ts": __import__('time').strftime("%Y-%m-%dT%H:%M:%S"),
            "model_served": model_served,
            "elapsed_s": round(elapsed_s, 2),
            "ok": ok
        }
        os.makedirs(os.path.dirname(HOUSE_RUNNING_FILE), exist_ok=True)
        tmp = HOUSE_RUNNING_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(payload, f)
        os.replace(tmp, HOUSE_RUNNING_FILE)  # atomic write
    except Exception:
        pass  # watchdog must never be the thing that dies


# ── CROSS-RUN RECENT-GOOD HEARTBEAT (2026-11-23, moe flapper fix) ───────────
# The audit's 2026-11-22T08:44 / 20:52 false "moe down" verdicts had one shared
# root: local_audit's busy evidence (_last_good) lives only inside its own
# process, so every fresh cron subprocess read a busy wedge (queue behind the
# cellular mic, 2026-09-07 law) as an outage. This thread writes
# house_running.json every 60s while the HOUSE process lives -- the same shape
# as hive_daemon._write_running's RUNNING file -- so recent-good evidence
# survives across audit runs. A daemon thread on purpose: it must never block
# serving, and request threads wedged behind the mic prove the process is ALIVE
# (busy, not down) precisely by this thread still ticking.
HOUSE_HEARTBEAT_S = 60.0

def _house_heartbeat():
    def _tick():
        while True:
            try:
                _write_house_running(_model(), 0.0)
            except Exception:
                pass  # a watchdog must never be the thing that dies
            time.sleep(HOUSE_HEARTBEAT_S)
    threading.Thread(target=_tick, name="house_heartbeat", daemon=True).start()

@app.get("/health")
def health():
    # _model(), not MODEL. The constant is the FALLBACK; reporting it as the
    # live model told every health check tinyllama when the window had been
    # switched to another kernel hours earlier.
    return jsonify({"status": "ok", "model": _model()})

@app.get("/v1/models")
def models():
    return jsonify({"data": [{"id": _model()}]})

@app.post("/v1/chat/completions")
def chat():
    start_time = time.time()
    body    = request.get_json(force=True)
    msgs    = body.get("messages", [])
    stream  = body.get("stream", False)

    # Build Ollama message list.
    # tinyllama crashes on Windows if a "system" role message is sent — fold the
    # system prompt into the first user message instead (works with any model).
    user_msgs = [m for m in msgs if m.get("role") != "system"]
    if user_msgs:
        augmented = SYSTEM + "\n\n" + _text_of(user_msgs[0].get("content", ""))
        # The tail is normalised too. Fixing only the first message would move
        # the same TypeError one message down the list.
        ollama_msgs = [{"role": "user", "content": augmented}] + [
            {"role": m["role"], "content": _text_of(m.get("content", ""))}
            for m in user_msgs[1:]
        ]
    else:
        ollama_msgs = [{"role": "user", "content": SYSTEM}]

    # Quick rule check on last user message — skip for structured system prompts
    no_rules = body.get("no_rules", False)
    # _text_of here too. Normalising only where the FIRST crash happened just
    # moves it: this line is what produced the 500s on 2026-09-09 07:57, after
    # the two message-building sites above were already fixed --
    #     AttributeError: 'list' object has no attribute 'startswith'
    # Every place a message's content is consumed goes through _text_of, or the
    # next caller with a list-shaped message finds the one that was missed.
    last_user = _text_of(next((m.get("content", "") for m in reversed(msgs)
                               if m.get("role") == "user"), ""))
    rule = None if no_rules or last_user.startswith("[VIPER") else _rule_match(last_user)
    if rule:
        answer = rule
        if stream:
            def gen_rule():
                yield json.dumps({"token": answer}) + "\n"
                yield json.dumps({"done": True, "answer": answer}) + "\n"
            return Response(stream_with_context(gen_rule()), mimetype="application/x-ndjson")
        return jsonify({"choices": [{"message": {"role": "assistant", "content": answer}}]})

    # ── hexfield memory (two-wave) ─────────────────────────────────────────
    # Chris's hexagonal RAG field: center/rings/directions as agent context.
    # Default = fast wave only (lexical, no GPU, no mic) — adds ~10 ms.
    # Deep wave (vector, embeds via direct Ollama, mic-polite, keep_alive)
    # only on body.hexfield='deep'. NEVER raises into the chat path: the
    # field is additive context, a hexfield fault must not break chat.
    _hf_field = None
    _hf_time = None
    if not (body or {}).get("no_hexfield", False):
        try:
            import hexfield as _hf
            _hf_t0 = time.time()
            _hf_field = _hf.build_field(last_user, fast_only=not (body or {}).get("hexfield", "") == "deep")
            _hf_time = round(time.time() - _hf_t0, 3)
        except Exception:
            _hf_field = None
    if _hf_field:
        try:
            _hf_ctx = _hf.context_block(_hf_field)
            if _hf_ctx:
                for m in ollama_msgs:
                    if m.get("role") == "user":
                        m["content"] = m["content"] + "\n\n[MEMORY FIELD]\n" + _hf_ctx[:2400] + "\n[END MEMORY FIELD]"
                        break
        except Exception:
            pass

    if stream:
        def gen():
            full = []
            for chunk in _ollama_stream(ollama_msgs, model=(body or {}).get("model"),
                                        caller=_caller_of(body)):
                full.append(chunk.get("token", ""))
                yield json.dumps(chunk) + "\n"
            yield json.dumps({"done": True, "answer": "".join(full)}) + "\n"
        return Response(stream_with_context(gen()), mimetype="application/x-ndjson")

    # The caller may name a model; the house honours it and falls back to MODEL.
    # An upstream failure is a 503 with the reason, not a 200 carrying an
    # apology in the assistant's voice -- a client cannot tell prose-that-is-an-
    # error from prose-that-is-an-answer, and fix_block proved that by trying to
    # execute one as Python.
    answer, err = _ollama_sync(ollama_msgs, model=(body or {}).get("model"),
                               caller=_caller_of(body))
    if err:
        return jsonify({"error": {"message": err, "type": "upstream_unavailable"}}), 503
    return jsonify({"choices": [{"message": {"role": "assistant", "content": answer}}]})

# ---------------------------------------------------------------------------
# THE MERGED HOUSE ROUTES  (2026-09-06)
#
# viper_llm_server.py and this file were TWO VERSIONS OF THE SAME HOUSE, and on
# 2026-09-06 both were found LISTENING ON 127.0.0.1:8765 at the same time
# (pids 11576 and 13412). Windows permits that when neither socket sets
# SO_EXCLUSIVEADDRUSE, so which server answered a given request was decided by
# the kernel, not by anyone. docs/INVENTORY.md had already recorded two pids on
# 8765 and it was read as a duplicate PROCESS rather than as two DIFFERENT
# programs. Both sides reported healthy the whole time -- the signature of a
# seam fault, not a module fault.
#
# THIS file wins :8765 and is the house, because it is the version that:
#   - routes through chat_kernels + model_router instead of a frozen constant,
#   - pins CPU through ollama_cpu (the NO-GPU fence; the other version loads
#     llama-cpp and transformers weights in-process and never learned the fence),
#   - answers in ollama-warm time (~3.4s) rather than the 170s-per-64-tokens
#     that made "the house" the measured bottleneck of the whole estate,
#   - is the VITAL service the sitter already sweeps.
#
# viper_llm_server keeps its 5-tier ALWAYS-RESPONDS guarantee and moves to its
# own port as the declared BACKUP -- which is the role Chris named it by. A
# backup sitting on the primary's port is not a backup, it is a coin toss.
#
# The four routes below existed ONLY on that version, and three had LIVE
# callers that were therefore working or failing at random depending on which
# server won the port that second:
#     /v1/chat/stream   test_moe_chats.py
#     /v1/compose       aegis_moa.respond_stream_moa (DEEP mode), moe_mcp house_compose
#     /telemetry        moe_mcp_server.t_house_telemetry
#     /kernels          MASTER_BIBLE documents it as part of the house contract
# They are merged here rather than dropped: the smallest surface is never the
# contract, and a caller losing a route silently is exactly the failure this
# whole exercise is about.
# ---------------------------------------------------------------------------

@app.post("/v1/chat/stream")
def chat_stream():
    """ndjson token stream. The same path /v1/chat/completions takes with
    stream=true -- one implementation, two names, because the name is what the
    existing callers already send."""
    body = request.get_json(force=True) or {}
    msgs = body.get("messages", [])
    user_msgs = [m for m in msgs if m.get("role") != "system"]
    if user_msgs:
        augmented = SYSTEM + "\n\n" + _text_of(user_msgs[0].get("content", ""))
        ollama_msgs = [{"role": "user", "content": augmented}] + [
            {"role": m["role"], "content": _text_of(m.get("content", ""))}
            for m in user_msgs[1:]]
    else:
        ollama_msgs = [{"role": "user", "content": SYSTEM}]

    def gen():
        full = []
        for chunk in _ollama_stream(ollama_msgs, model=body.get("model")):
            full.append(chunk.get("token", ""))
            yield json.dumps(chunk) + "\n"
        yield json.dumps({"done": True, "answer": "".join(full)}) + "\n"
    return Response(stream_with_context(gen()), mimetype="application/x-ndjson")


@app.post("/v1/compose")
def compose():
    """draft -> self-critique -> synthesis, returned in the OpenAI shape.

    THREE PASSES THROUGH ONE MODEL, not three models. On a 4C/4T box with
    OLLAMA_MAX_LOADED_MODELS=1 a second model is a 16-22s load, and the load is
    the whole cost -- a three-model compose would spend a minute loading to save
    nothing. The mic (_ollama_lock) serialises them anyway.

    EVERY PASS CAN FAIL SEPARATELY AND THE ANSWER STILL SHIPS. If critique or
    synthesis fails, the draft is returned: a worse answer is a real answer, and
    aegis_moa's DEEP mode falls all the way back to solo voice on an exception,
    so raising here would cost the caller the whole reply rather than one pass
    of it.
    """
    body  = request.get_json(force=True) or {}
    msgs  = body.get("messages", [])
    model = body.get("model")
    sys_p, user = chat_parts(msgs, SYSTEM)

    draft, err = _ollama_sync([{"role": "user", "content": sys_p + "\n\n" + user}], model=model)
    if err:
        return jsonify({"error": {"message": err, "type": "upstream_unavailable"}}), 503

    critique, cerr = _ollama_sync([{"role": "user", "content":
        "Critique this answer. List only its concrete faults, briefly. "
        "If it is sound, reply exactly: SOUND.\n\nQUESTION:\n" + user +
        "\n\nANSWER:\n" + draft}], model=model)

    if cerr or not critique or critique.strip().upper().startswith("SOUND"):
        final  = draft
        passes = ["draft"] + ([] if cerr else ["critique:sound"])
    else:
        synth, serr = _ollama_sync([{"role": "user", "content":
            sys_p + "\n\nRewrite the answer, fixing the faults. Give the answer only.\n\n"
            "QUESTION:\n" + user + "\n\nDRAFT:\n" + draft +
            "\n\nFAULTS:\n" + critique}], model=model)
        final  = draft if (serr or not synth) else synth
        passes = ["draft", "critique"] + ([] if (serr or not synth) else ["synthesis"])

    return jsonify({"choices": [{"message": {"role": "assistant", "content": final}}],
                    "viper": {"passes": passes, "model": _model(model),
                              "caller": body.get("caller") or request.headers.get("X-Caller-ID")}})


@app.get("/kernels")
def kernels():
    """The chat kernel table. chat_kernels OWNS this -- the house reports it,
    it does not keep a second copy. A second copy is how the stale one wins."""
    if chat_kernels is None:
        return jsonify({"current": MODEL, "kernels": [], "source": "fallback constant",
                        "error": "chat_kernels unavailable"})
    # KERNELS is the module-level table -- chat_kernels exposes no kernels()
    # function, and a getattr sweep for one returned an empty list that looked
    # exactly like "this box has no kernels". Read the table it actually has.
    out = {"current": _model(), "source": "chat_kernels"}
    try:
        out["kernels"] = sorted(getattr(chat_kernels, "KERNELS", {}))
        out["groups"]  = list(getattr(chat_kernels, "GROUPS", []))
        out["default"] = getattr(chat_kernels, "DEFAULT", None)
        ck = getattr(chat_kernels, "current_key", None)
        if callable(ck):
            out["current_key"] = ck()
    except Exception as e:
        out["kernels"] = []
        out["error"] = "%s: %s" % (type(e).__name__, str(e)[:160])
        log.warning("chat_kernels table read failed: %s: %s", type(e).__name__, e)
    return jsonify(out)


@app.get("/telemetry")
def telemetry():
    """Live house telemetry for moe_mcp_server.house_telemetry.

    psutil is OPTIONAL here on purpose. The tool seam asking the house how it is
    must not be the thing that takes the house down, so a missing or throwing
    psutil degrades the answer rather than 500-ing it.
    """
    out = {"server": "viper_moe_server", "port": 8765, "role": "house",
           "model": _model(), "fallback_model": MODEL,
           "upstream": OLLAMA_URL, "keep_alive": KEEP_ALIVE,
           "mic_held": _ollama_lock.locked(),
           "mic_waiting_interactive": _fg_waiting,
           "background_callers": sorted(BACKGROUND_CALLERS),
           "backup": "viper_llm_server :%s" % os.environ.get("VIPER_LLM_BACKUP_PORT", "8767")}
    try:
        import psutil
        vm = psutil.virtual_memory()
        out["cpu_pct"]      = psutil.cpu_percent(interval=0.1)
        out["ram_free_pct"] = round(100.0 - vm.percent, 1)
        out["ram_free_mb"]  = round(vm.available / 1048576)
    except Exception as e:
        out["host"] = "psutil unavailable: %s" % type(e).__name__
    try:
        with urllib.request.urlopen("http://127.0.0.1:11434/api/ps", timeout=25) as r:
            loaded = json.loads(r.read().decode()).get("models", [])
        out["resident"] = [{"name": m.get("name"), "size_vram": m.get("size_vram", 0)} for m in loaded]
        # size_vram is the ONLY proof of the NO-GPU fence. Card utilisation is not.
        out["gpu_clean"] = all(not m.get("size_vram") for m in loaded)
    except Exception as e:
        out["resident"] = []
        out["gpu_clean"] = None
        out["ollama"] = "unreachable: %s" % type(e).__name__
    return jsonify(out)


# ── PURE CORE (public, no clock / no socket / no flask context) ──────────────
# char_bot cannot pin behaviour that only exists inside a request handler, so the
# decision halves of the house are published here as plain data-in/data-out
# functions. The handlers call these; the selftest calls the same names, which is
# the whole point -- a test of a private copy proves nothing about the route.
def is_background(caller):
    """Pure: is this caller name a background worker (tier 3, yields the mic)?"""
    return _is_background(caller)


def text_of(content):
    """Pure: a message's text, whether `content` is a string or a parts list."""
    return _text_of(content)


def rule_match(text):
    """Pure: the canned reply for a short whole-word prompt, else None."""
    return _rule_match(text)


def model_choice(requested=None, current=None, default=None):
    """Pure routing order: what the caller asked for > the live chat kernel > MODEL.

    Empty strings and None are skipped, so a caller that explicitly asked for
    nothing falls through instead of sending {model: ""} upstream.
    """
    for cand in (requested, current, default):
        if cand:
            return cand
    return default


def chat_parts(messages, system=SYSTEM):
    """Pure: split an OpenAI message list into (system_text, last_user_text).

    FIRST system message wins -- that is what the route already did with
    `next(...)` over the list as sent -- and the LAST user message wins, because
    a retry appends a corrected turn and the earlier one is stale guidance.
    Unknown roles and non-dict entries are skipped rather than raising: a
    malformed message must not take the inference path down for every caller.
    Content may be a string or a parts list (see text_of).
    """
    msgs = messages if isinstance(messages, list) else []
    sys_msg = next((m for m in msgs
                    if isinstance(m, dict) and m.get("role") == "system"), None)
    user_msg = next((m for m in reversed(msgs)
                     if isinstance(m, dict) and m.get("role") == "user"), None)
    sys_text = system if sys_msg is None else text_of(sys_msg.get("content", ""))
    user_text = "" if user_msg is None else text_of(user_msg.get("content", ""))
    return sys_text, user_text


def _selftest():
    """Real checks over the PURE CORE -- no socket, no flask context, no clock.

    Every check calls the same public function the routes call. A check whose
    target is deliberately broken must report False, never raise, so each one
    runs through ck(): an exception is a FAILED CHECK, not a crashed selftest.
    """
    checks = {}

    def ck(name, fn):
        try:
            checks[name] = bool(fn())
        except Exception:
            checks[name] = False

    # THE SUBSTRING FAULT MUST STAY DEAD. _rule_match once used
    # `any(k in low for k in keys)` over the whole prompt, so "hi" matched
    # inside this/which/machine and FIVE OF SIX ordinary prompts were answered
    # "Moe online. Ready." without ever reaching a model -- and code_miner's law
    # routes ALL model calls through here, so canned prose entered the code
    # pipeline as if a model wrote it. Two guards fixed it; both are tested.
    checks["hi_does_not_match_inside_this"] = _rule_match("is this the machine") is None
    checks["greeting_still_matches"] = _rule_match("hello") is not None
    checks["status_still_matches"] = _rule_match("status") is not None

    # The LENGTH cap is the second guard: a code block that happens to contain
    # the word "status" is real work, not a status check.
    long_code = "def f(x):\n    # status of the queue\n    return x " + ("y " * 40)
    checks["long_prompt_never_hits_a_rule"] = _rule_match(long_code) is None
    checks["cap_is_enforced_by_words"] = _MAX_RULE_WORDS > 0

    # _model HONOURS THE CALLER. Sending MODEL unconditionally is what gave
    # fix_block a 1.1b chat model when it asked for the 0.5b coder, then judged
    # its repairs as though the routing had been honoured.
    checks["explicit_model_wins"] = _model("qwen2.5-coder:0.5b") == "qwen2.5-coder:0.5b"
    checks["falls_back_to_a_model"] = bool(_model(None))

    # The rule table must not name a model literally -- that line said
    # "gemma2:2b" long after MODEL became tinyllama, so status reported a model
    # the server had not called in months.
    checks["rules_interpolate_the_model"] = any(
        MODEL in str(v) for v in _RULES.values())

    # ── PUBLIC CORE ─────────────────────────────────────────────────────────
    # char_bot can only pin what is public. These names ARE the decision logic
    # the routes use; if one is renamed away the seam contract breaks, so the
    # surface itself is asserted rather than assumed.
    ck("public_surface_present",
       lambda: all(callable(globals().get(n)) for n in
                   ("is_background", "text_of", "rule_match",
                    "model_choice", "chat_parts")))

    ck("text_of_passes_strings", lambda: text_of("hello") == "hello")
    ck("text_of_joins_parts_with_newline",
       lambda: text_of([{"type": "text", "text": "a"},
                        {"type": "text", "text": "b"}]) == "a\nb")
    ck("text_of_skips_non_text_parts",
       lambda: text_of([{"type": "text", "text": "keep"},
                        {"type": "image_url", "image_url": {"url": "x"}}]) == "keep")
    ck("text_of_never_stringifies_none", lambda: text_of(None) == "")

    # WHOLE WORDS, through the public name: the substring fault is a property of
    # rule_match, so it must be pinned there and not only on the private alias.
    ck("public_rule_match_keeps_whole_word_guard",
       lambda: rule_match("is this the machine") is None)
    ck("public_rule_match_answers_a_greeting",
       lambda: rule_match("hello") is not None)
    ck("public_rule_match_ignores_long_prompts",
       lambda: rule_match("status " * 20) is None)

    ck("is_background_true_for_a_worker",
       lambda: is_background(sorted(BACKGROUND_CALLERS)[0] if BACKGROUND_CALLERS else "code_miner"))
    ck("is_background_false_for_a_person", lambda: is_background("chris") is False)
    ck("is_background_handles_none", lambda: is_background(None) is False)

    ck("model_choice_prefers_the_request",
       lambda: model_choice("qwen2.5-coder:0.5b", "chat", MODEL) == "qwen2.5-coder:0.5b")
    ck("model_choice_uses_the_live_kernel",
       lambda: model_choice(None, "kernel-x", MODEL) == "kernel-x")
    ck("model_choice_skips_blank_requests",
       lambda: model_choice("", "kernel-x", MODEL) == "kernel-x")
    ck("model_choice_falls_back_to_MODEL",
       lambda: model_choice(None, None, MODEL) == MODEL)

    msgs = [{"role": "system", "content": "sys-1"},
            {"role": "system", "content": "sys-2"},
            {"role": "user", "content": "old"},
            {"role": "assistant", "content": "a"},
            {"role": "user", "content": [{"type": "text", "text": "new"}]}]
    ck("chat_parts_takes_the_first_system_message",
       lambda: chat_parts(msgs)[0] == "sys-1")
    ck("chat_parts_takes_the_last_user_message",
       lambda: chat_parts(msgs)[1] == "new")
    ck("chat_parts_defaults_the_system_prompt",
       lambda: chat_parts([{"role": "user", "content": "hi"}], "SYS") == ("SYS", "hi"))
    ck("chat_parts_tolerates_junk_messages",
       lambda: chat_parts(["nonsense", {"role": "user", "content": "u"}, None], "S")
       == ("S", "u"))
    ck("chat_parts_never_raises_on_none", lambda: chat_parts(None, "S") == ("S", ""))

    failed = sorted(k for k, v in checks.items() if not v)
    return {"ok": not failed, "failed": failed, "checks": checks,
            "count": len(checks)}


# ── VIPER AXIOMS ─────────────────────────────────────────────────────────────
#   never make code twice
#   never make mistakes twice
#   only add never delete
#   nothing runs forever nothing lives for free
# ─────────────────────────────────────────────────────────────────────────────



if __name__ == "__main__":
    import argparse
    p = argparse.ArgumentParser()
    p.add_argument("--port", type=int, default=8765)
    # PROOF path: pure-core checks only, prints JSON, never binds a port, so it
    # is safe to run on the box that is already serving :8765.
    p.add_argument("--selftest", action="store_true")
    args = p.parse_args()
    if args.selftest:
        import sys as _sys
        res = _selftest()
        print(json.dumps({"module": "viper_moe_server", "ok": res["ok"],
                          "count": res["count"], "failed": res["failed"]}))
        _sys.exit(0 if res["ok"] else 1)
    # _model(), not MODEL: the banner used to print the fallback constant, so the log
    # said tinyllama no matter which kernel was actually selected.
    print(f"[viper_moe_server] listening on :{args.port}  model={_model()}  cpu_only=True",
          flush=True)
    # House heartbeat: cross-run recent-good evidence for local_audit (see
    # _write_house_running / _house_heartbeat above). Daemon thread; serving
    # must never depend on it and it must never block -- which is why it starts
    # here, after the bind, and never in a request path.
    _house_heartbeat()
    app.run(host="127.0.0.1", port=args.port, threaded=True)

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
