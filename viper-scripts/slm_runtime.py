r"""
slm_runtime.py — the REAL Router->SLM connection. Closes the cohesion loop end-to-end.

The runtime sits at the SLM agent: it receives a Sealed Execution Envelope (see.py), decrypts
it with the per-dispatch key (the MODEL never touches the key), builds a surgical prompt from ONLY
the scoped fields, calls the local model (Ollama, throttled to 1 thread), and seals the response
back. The Meaning Integrator verifies the HMAC. No system state ever reaches the model.

    dispatch_to_slm("llm", packet)     # Router -> SEE -> qwen -> verified result   (full e2e)
    python slm_runtime.py              # live end-to-end demo against qwen2.5-coder:0.5b
"""
import urllib.request, json, time
import see
import resource_governor

# Primary Ollama endpoint. This said "defaults to local Ollama server" while
# pointing at 8765, which is viper_llm_server (Moe) -- a different service that
# does not speak /v1/chat/completions. It is listening, so the port probe passed,
# and it answers every request with the string "Moe online. Ready." So the gate
# in model_test.py scored a canned greeting as a model's attempt at a code fix,
# twice, for every model, and called the result 0/2.
#
# An open port is not a working service. The connector can tell you something is
# LISTENING; only a real request tells you it is the thing you meant.
OLLAMA = "http://127.0.0.1:11434/v1/chat/completions"
# Fallback: viper_llm_server, which IS usually up. Nothing has ever listened on
# the old 8000 fallback -- endpoint_connector check lists it as declared with
# consumers and no listener.
CPP_SERVER = "http://127.0.0.1:8765/v1/chat/completions"
DEFAULT_MODEL = "smollm2-360m-int8"
def _is_port_open(url: str) -> bool:
    """Is anything LISTENING at this URL's host:port? A TCP connect, not a GET.

    This used to urlopen(url) and call any exception "closed". The URL is
    /v1/chat/completions, which only accepts POST, so a healthy server answers
    the probe's GET with 405 -- urllib raises HTTPError -- and the probe
    concluded the server was down. It then fell through to CPP_SERVER on port
    8000, where nothing has ever listened.

    The visible symptom was model_test.py reporting 0/2 for every model in 2.0
    seconds: no model was ever called. A live server on 8765 was being declared
    dead by a probe that asked the wrong question, and the answer to the wrong
    question was recorded as a verdict about the models.

    A socket connect asks exactly what is being asked and nothing more. An HTTP
    status -- any HTTP status, including 405 -- already proves something is
    listening, so it must not be read as absence.
    """
    import socket
    from urllib.parse import urlparse
    u = urlparse(url)
    host = u.hostname or "127.0.0.1"
    port = u.port or (443 if u.scheme == "https" else 80)
    try:
        with socket.create_connection((host, port), timeout=2):
            return True
    except OSError:
        return False


def _call_model(prompt: str, model: str, num_predict: int = 120, timeout: int = 90) -> dict:
    """Attempt Ollama first; if unreachable, fall back to the local C++ server.
    Returns a dict with 'text' and 'secs'.
    """
    body = json.dumps({
        "model": model,
        "messages": [{"role": "user", "content": prompt}],
        "max_tokens": num_predict,
        "temperature": 0.0
    }).encode()
    # Choose endpoint based on availability
    endpoint = OLLAMA if _is_port_open(OLLAMA) else CPP_SERVER
    req = urllib.request.Request(endpoint, body, {"Content-Type": "application/json",
                                                  "X-Caller-ID": "slm_runtime"})
    t0 = time.time()
    import contextlib, model_lock              # cellular mic, Chris 2026-09-29
    try:
        with (model_lock.mic(model, tier=3, reason="slm_runtime")
              if endpoint == OLLAMA else contextlib.nullcontext()):
            resp = json.load(urllib.request.urlopen(req, timeout=timeout))
        choices = resp.get("choices", [])
        text = choices[0].get("message", {}).get("content", "").strip() if choices else ""
    except Exception as e:
        text = f"Error querying LLM server ({endpoint}): {e}"
    return {"text": text, "secs": round(time.time() - t0, 1)}



def _build_prompt(scoped: dict) -> str:
    """Surgical prompt from ONLY the scoped fields — never generate whole pages."""
    intent = scoped.get("intent", "")
    query  = scoped.get("payload.query", "")
    code   = scoped.get("payload.code", "")
    error  = scoped.get("payload.error", "")
    if intent == "apply_fix" and code:
        return (f"Fix this code. Return ONLY the corrected code, no prose.\n"
                f"Error: {error}\nCode:\n{code}")
    return query or json.dumps(scoped)


def run(envelope: dict, key: bytes, model: str = DEFAULT_MODEL) -> dict:
    """SLM-side: decrypt -> prompt from scoped fields -> model -> sealed return envelope."""
    scoped = see.open_envelope(envelope, key)          # model runtime sees only scoped plaintext
    prompt = _build_prompt(scoped)
    res = _call_model(prompt, model)
    return see.seal_response({"output": res["text"], "secs": res["secs"], "model": model}, key)


def dispatch_to_slm(agent: str, packet: dict, model: str = DEFAULT_MODEL) -> dict:
    """Full seam: Router seals -> SLM runtime runs the model -> Meaning Integrator verifies HMAC."""
    env, key = see.dispatch(agent, packet)  # Router: scope + encrypt for this agent
    # Seal any secret payload using encrypted_wrapper
    try:
        from encrypted_wrapper import seal_encrypted, open_encrypted
        if isinstance(env.get("payload", {}), dict):
            env = seal_encrypted(env, key)
    except Exception:
        pass
    resp_env = run(env, key, model)  # SLM runtime
    verified = see.verify_response(resp_env, key)
    # Decrypt verified payload if needed
    try:
        verified = open_encrypted(verified, key)
    except Exception:
        pass
    return {"agent": agent, "scoped_fields": env["scoped_fields"], "verified": verified}


if __name__ == "__main__":
    import sys
    if "--selftest" not in sys.argv[1:]:                # live demo; --selftest is answered at EOF
        # full end-to-end: a cohesion packet with secrets the SLM must never see
        packet = {
            "mission_id": "m-e2e", "intent": "apply_fix", "sop_id": "SOP-EXEC-001",
            "trace_chain": ["aegis", "nyx", "router"], "flags": {"SAFE_MODE": False},
            "peer_outputs": {"tester": "divide by zero on line 1"},
            "payload": {"query": "fix the bug", "code": "def div(a,b): return a/b",
                        "error": "ZeroDivisionError when b==0", "secret_key": "DO-NOT-LEAK"},
        }
        print("dispatching apply_fix to SLM 'llm' (only scoped fields reach the model)...")
        r = dispatch_to_slm("llm", packet)
        print("scoped_fields seen by model:", r["scoped_fields"])
        print("verified model output:\n", r["verified"]["output"][:300])
        print(f"({r['verified']['secs']}s on {r['verified']['model']})")


def _selftest():
    """Real checks for the Router->SLM seam (replaces the 2026-08-25 scaffold).

    The two public decisions (run, dispatch_to_slm) are pinned end-to-end with
    the model call faked in-process: no HTTP POST, no port probe, no subprocess,
    so the check NEVER touches 127.0.0.1:11434 / 8765 (mock law). Each check
    can fail -- the mutation it kills is named in its comment. A check that
    raises is recorded False, never aborts; module globals are restored in the
    outer `finally`.
    """
    import shutil
    import tempfile
    box = None
    saved = {}
    checks = {}
    FAKE_TEXT = "if b == 0: return 0\nreturn a / b"
    seen = []                                            # every fake model call records {prompt, model}

    def fake_model(prompt, model, num_predict=120, timeout=90):
        seen.append({"prompt": prompt, "model": model})
        return {"text": FAKE_TEXT, "secs": 0.0}

    def check(name, fn):
        """A check that raises is a failure, never an abort."""
        try:
            checks[name] = bool(fn())
        except Exception:
            checks[name] = False

    try:
        saved["_call_model"] = globals().get("_call_model")
        globals()["_call_model"] = fake_model
        box = tempfile.mkdtemp(prefix="slm_runtime_selftest_")
        packet = {
            "mission_id": "m-e2e", "intent": "apply_fix", "sop_id": "SOP-EXEC-001",
            "trace_chain": ["aegis", "nyx", "router"], "flags": {"SAFE_MODE": False},
            "peer_outputs": {"tester": "divide by zero on line 1"},
            "payload": {"query": "fix the bug", "code": "def div(a,b): return a/b",
                        "error": "ZeroDivisionError when b==0", "secret_key": "DO-NOT-LEAK"},
        }
        APPLY_PROMPT = ("Fix this code. Return ONLY the corrected code, no prose.\n"
                        "Error: ZeroDivisionError when b==0\nCode:\ndef div(a,b): return a/b")
        SECRETS = ("DO-NOT-LEAK", "trace_chain", "peer_outputs", "SAFE_MODE", "mission_id")

        # -- c1: run() seals the MODEL's answer, verifiable with the same key.
        # Kills: run() embedding the PROMPT instead of the model text ("return
        # the input"), or skipping seal_response (raw dict -> verify raises). --
        def c1():
            env, key = see.dispatch("llm", packet)
            out = run(env, key, "selftest-model")
            got = see.verify_response(out, key)
            return got.get("output") == FAKE_TEXT and got.get("model") == "selftest-model"
        check("c1_run_seals_model_text", c1)

        # -- c2: the sealed payload is EXACTLY {output, secs, model}.
        # Kills: run() returning the model dict or the response envelope
        # verbatim, or mutating any of the three fields. --
        def c2():
            env, key = see.dispatch("llm", packet)
            got = see.verify_response(run(env, key, "selftest-model"), key)
            return set(got) == {"output", "secs", "model"} and isinstance(got["secs"], float)
        check("c2_run_output_exact", c2)

        # -- c3: the model prompt is EXACTLY the scoped apply_fix prompt, and
        # no packet secret reaches it. Kills: the guard deleted or inverted in
        # _build_prompt, a code/error line dropped, or a packet leak. --
        def c3():
            if not seen or seen[0]["prompt"] != APPLY_PROMPT:
                return False
            blob = json.dumps(seen)
            return not any(tok in blob for tok in SECRETS)
        check("c3_model_sees_only_scoped", c3)

        # -- c4: _build_prompt honoured both ways (dotted scoped keys). Kills:
        # inverted `intent == "apply_fix"` (apply_fix with code falls to the
        # query), deleted `and code` guard (apply_fix without code builds a
        # prompt), and `query or json.dumps(scoped)` collapsed in either
        # direction. --
        def c4():
            if _build_prompt({"intent": "apply_fix", "payload.code": "C",
                              "payload.error": "E", "payload.query": "q"}) != \
                    "Fix this code. Return ONLY the corrected code, no prose.\nError: E\nCode:\nC":
                return False
            if _build_prompt({"intent": "apply_fix", "payload.code": "",
                              "payload.error": "E", "payload.query": "q"}) != "q":
                return False
            if _build_prompt({"intent": "answer", "payload.query": "direct"}) != "direct":
                return False
            try:
                return json.loads(_build_prompt({"intent": "answer"})) == {"intent": "answer"}
            except Exception:
                return False
        check("c4_build_prompt_contract", c4)

        # -- c5: dispatch_to_slm returns the VERIFIED output for the named
        # agent. Kills: dropping verify_response, returning the envelope under
        # 'verified', renaming agent/scoped_fields/verified. --
        def c5():
            r = dispatch_to_slm("llm", packet, "selftest-model")
            return (r["agent"] == "llm"
                    and r["scoped_fields"] == see.SCOPE_CONTRACTS["llm"]
                    and r["verified"] == {"output": FAKE_TEXT, "secs": 0.0, "model": "selftest-model"})
        check("c5_dispatch_verified_e2e", c5)

        # -- c6: no model arg pins DEFAULT_MODEL, and a non-llm agent gets its
        # own scope contract. Kills: a changed signature default, and a scoping
        # contract bypass (binary agent's prompt carrying another field). --
        def c6():
            r = dispatch_to_slm("binary", {"intent": "answer", "payload": {"query": "Q2", "code": "KEEP"}})
            got = seen[-1]
            return (got["model"] == DEFAULT_MODEL and got["prompt"] == "Q2"
                    and r["scoped_fields"] == see.SCOPE_CONTRACTS["binary"]
                    and r["verified"]["output"] == FAKE_TEXT)
        check("c6_default_model_and_scope", c6)

        # -- c7: no packet secret may appear anywhere in the returned
        # structure. Kills: dispatch_to_slm returning the packet ("return the
        # input") instead of {agent, scoped_fields, verified}. --
        def c7():
            blob = json.dumps(dispatch_to_slm("llm", packet, "selftest-model"), default=str)
            return not any(tok in blob for tok in ("DO-NOT-LEAK", "trace_chain", "peer_outputs", "SAFE_MODE"))
        check("c7_no_secret_in_result", c7)

        # -- c8: a torn envelope must NEVER reach the model. Kills: run()
        # swallowing open_envelope's integrity failure and prompting the model
        # anyway. The raise must propagate AND no fake model call must land. --
        def c8():
            env, key = see.dispatch("llm", packet)
            torn = dict(env)
            last = env["ciphertext"][-1]
            torn["ciphertext"] = env["ciphertext"][:-1] + ("0" if last != "0" else "1")
            before = len(seen)
            try:
                run(torn, key, "selftest-model")
                return False                             # model called on a tampered envelope
            except Exception:
                return len(seen) == before               # integrity failure raised, zero model calls
        check("c8_run_rejects_torn_envelope", c8)

    finally:
        for g, v in saved.items():
            globals()[g] = v
        if box:
            shutil.rmtree(box, ignore_errors=True)

    failed = sorted(k for k, v in checks.items() if not v)
    return {"module": "slm_runtime", "ok": not failed, "count": len(checks),
            "failed": failed, "checks": checks}


if __name__ == "__main__":
    if "--selftest" in sys.argv[1:]:                    # PROOF: {module,ok,count,failed}; exit 0 iff ok
        r = _selftest()
        print(json.dumps({"module": "slm_runtime", "ok": r["ok"], "count": r["count"],
                          "failed": r["failed"]}))
        raise SystemExit(0 if r["ok"] else 1)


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
