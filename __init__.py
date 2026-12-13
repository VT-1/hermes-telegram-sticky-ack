"""Sticky 👀 ack for the bundled Telegram adapter.

Bundled behaviour (plugins/platforms/telegram/adapter.py, identical in the
2026-11-30 image and upstream main as of 2026-12-11):

- ``on_processing_start``  → 👀 on the inbound message;
- ``on_processing_complete`` → atomic swap to 👍 (SUCCESS) / 👎 (FAILURE);
- CANCELLED (``/stop``)    → 👀 cleared.

This plugin keeps the 👀 on SUCCESS — the ack stays as a "picked up" marker
on the user's message — while preserving 👎 on FAILURE and the clear-on-cancel
behaviour (those paths still delegate to the original method).

Mechanism
---------
The bundled ``telegram-platform`` plugin lives in ``bundled/platforms`` and
user plugins load after it (discovery order: bundled top-level →
bundled/platforms → user → opt-in), so its module is normally already in
``sys.modules`` when this ``register()`` runs. We locate the module(s) by
duck type (``TelegramAdapter`` with ``on_processing_complete`` +
``_set_reaction``) instead of hardcoding the ``hermes_plugins.<slug>`` name,
patch the class methods (instance lookups resolve through the class at call
time), and write a marker file so the applied state is verifiable after a
restart.

v1.1.0 (2026-12-12) — boot-survival fix, two parts:

1. At gateway BOOT, ``register()`` runs on a plugin worker thread BEFORE the
   event loop starts and before the telegram adapter module is imported: the
   duck-type search found nothing and ``ctx.spawn_task()`` raised "no running
   event loop" (spawn_task needs a running loop), so the deferred retry never
   ran and the 👍 swap came back after every host reboot. ``register()`` now
   falls back to a daemon-thread retry that needs no event loop.
2. The search now covers EVERY candidate class copy (real package
   ``plugins.*`` and namespaced ``hermes_plugins.*``, deduped by identity —
   same lesson as telegram-always-rich v4): whichever copy the live adapter
   instance is built from gets patched.

If no module is loaded yet (ordering surprise, or the telegram platform is
disabled), a spawned task retries for up to ~120 s; without a loop, the thread
retry does the same — otherwise the patch lands on the next hot reload
(``hermes plugins enable``) or gateway restart anyway.

v1.2.0 (2026-12-12) — reconcile-survival fix. ``reconcile-platforms`` rebuilds
the adapter from a freshly imported platform module: a NEW ``TelegramAdapter``
class object (no patch flag) replaces the boot-time one, the register-time
patch dies with the old class and the 👍 swap came back (observed 2026-12-12,
right after the allow_cjk reconcile at 19:16). ``telegram-always-rich``
survived the same reconcile because its v4 lazy consumer net re-patches
``type(self.adapter)`` on every send; this plugin now does the same:
``register()`` wraps ``GatewayStreamConsumer._send_or_edit`` with an
idempotent ensure-patch, so the live adapter class self-heals on the first
send after any rebuild. The register-time multi-copy patch stays as the
eager path; the consumer net is the backstop.

v1.2.1 (2026-12-13) — retry-contract fix. v1.2.0's ``_apply_all()`` returned
True as soon as the ADAPTER patch landed; if ``gateway.stream_consumer`` was
not imported yet at that moment, the retry thread exited early and the lazy
consumer backstop was never installed. The 2026-12-12 21:29 gateway booted
into exactly that race (neither the adapter patch nor the consumer wrap was
ever logged — 👍 came back silently, and the marker file was misleading: it
had been rewritten by a separate CLI/cron process). ``_apply_all()`` now
returns True only when BOTH parts have landed, the retry loop logs an INFO
line on success, and the marker carries ``pid=`` so a CLI-written marker is
distinguishable from a gateway one.

v1.2.2 (2026-12-13) — diagnostics build. The 👍 persisted even with the
marker saying "applied" (gateway-written, pid-matched): the marker only
proves ``_patch`` returned True for the classes FOUND IN sys.modules — it
says nothing about the class the LIVE adapter instance was built from. A
reload/reconcile can re-import the adapter module, leaving the live instance
on an older class object that the duck-type search never sees. Flags bumped
to ``_v2`` so the next reload re-applies with instrumentation, and three
diagnostic lines go to ``tg-sticky-ack-diag.txt``: SEARCH (what the duck-type
search finds, with ids and flag state), LAZY (the live adapter class on every
send, via the consumer net) and HOOK (the class the patched hook actually
fires on). Compare SEARCH ids against LAZY/HOOK ids to see whether the patch
lands on the live class.

Config knobs (plugin settings, via ``hermes plugins config``): none.
"""

from __future__ import annotations

import asyncio
import logging
import os
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Optional, Tuple

from gateway.platforms.event import ProcessingOutcome

logger = logging.getLogger(__name__)

# Verification marker: written by the gateway process when the patch lands.
_MARKER = Path("/opt/data/cache/scratch/tg-sticky-ack-loaded.txt")

_RETRY_INTERVAL_S = 2.0
# 120s was too short: gateway.stream_consumer is imported lazily on the first
# turn, so the budget has to outlive that first turn (observed ~240s after boot).
_RETRY_BUDGET_S = 600.0
# After the fast budget the retry does NOT give up -- it slows to this and
# keeps polling, because an idle gateway can stay consumer-less for hours
# (gateway.stream_consumer is only imported on the first streamed turn).
_RETRY_SLOW_INTERVAL_S = 60.0

_PATCH_FLAG = "***"

_DIAG = Path("/opt/data/cache/scratch/tg-sticky-ack-diag.txt")


def _diag(line: str) -> None:
    try:
        _DIAG.write_text(line + "\n", encoding="utf-8")
    except OSError:
        pass

_ADAPTER_PREFIXES = ("plugins.", "hermes_plugins.", "gateway.")
_ADAPTER_NAMES = ("TelegramAdapter", "RelayAdapter", "PlatformAdapter")
_ADAPTER_ATTRS = ("on_processing_complete",)

_CONSUMER_FLAG = "***"
_BASE_FLAG = "***"
_WRAPPER_VER = 7
_CONSUMER_PREFIXES = ("gateway.", "hermes_plugins.")
_CONSUMER_NAMES = ("GatewayStreamConsumer",)
_CONSUMER_ATTRS = ("_send_or_edit",)

_LOG = "[telegram-sticky-ack]"


def _find_adapter_cls_all() -> List[Tuple[type, object]]:
    """Duck-type search for EVERY bundled telegram adapter class in sys.modules,
    deduped by identity (the namespaced copy and the real package are distinct
    class objects; the live instance may be built from either)."""
    found: List[Tuple[type, object]] = []
    seen_ids = set()
    for mod in list(sys.modules.values()):
        if mod is None:
            continue
        name = getattr(mod, "__name__", "") or ""
        if not any(name.startswith(p) for p in _ADAPTER_PREFIXES):
            continue
        for cname in _ADAPTER_NAMES:
            cls = getattr(mod, cname, None)
            if (
                isinstance(cls, type)
                and id(cls) not in seen_ids
                and all(hasattr(cls, attr) for attr in _ADAPTER_ATTRS)
            ):
                seen_ids.add(id(cls))
                found.append((cls, mod))
    return found


def _patch(cls: type) -> bool:
    """Patch ``on_processing_complete`` on the adapter class. Idempotent.

    Idempotency is checked against the class's OWN ``__dict__`` (the hook
    marker), NOT the MRO: an ``_PATCH_FLAG`` inherited from a patched ancestor
    must not short-circuit this class, or its own ``on_processing_complete`` —
    the 👍 source defined right on ``TelegramAdapter`` — stays unpatched
    (observed 2026-12-13: the flag read True via inheritance while the hook
    never landed on the live class)."""
    existing = cls.__dict__.get("on_processing_complete")
    if getattr(existing, "_tg_sa_hook", False):
        return True
    original = cls.on_processing_complete

    async def on_processing_complete(self, event, outcome):  # noqa: D102
        logger.info(
            "%s HOOK fired on %s.%s outcome=%s (SUCCESS keeps 👀)",
            _LOG, getattr(type(self), "__module__", "?"),
            getattr(type(self), "__qualname__", "?"), outcome)
        _diag("HOOK type(self)=%s.%s id=%s flag=%s outcome=%s" % (
            getattr(type(self), "__module__", "?"), getattr(type(self), "__qualname__", "?"),
            id(type(self)), getattr(type(self), _PATCH_FLAG, None), outcome))
        if outcome is ProcessingOutcome.SUCCESS:
            # Keep the 👀 ack: the delivered reply is the completion signal.
            return None
        return await original(self, event, outcome)

    on_processing_complete.__doc__ = (
        "telegram-sticky-ack: SUCCESS keeps the 👀 ack (no 👍 swap); "
        "FAILURE → 👎 and CANCELLED → clear delegate to the bundled method."
    )
    on_processing_complete._tg_sa_hook = True
    cls.on_processing_complete = on_processing_complete
    setattr(cls, _PATCH_FLAG, True)
    logger.info(
        "%s patched %s.on_processing_complete: SUCCESS keeps 👀 (no 👍 swap); "
        "FAILURE/cancel unchanged",
        _LOG,
        getattr(cls, "__module__", "?"),
    )
    return True


def _install_base_detector() -> bool:
    """Wrap ``BasePlatformAdapter._run_processing_hook`` to log WHICH adapter
    class the lifecycle hooks actually resolve on.

    The turn-end ``on_processing_complete`` may run on a different adapter
    instance (and class copy) than the consumer's live one — e.g. after a
    reconcile rebuild. ``_run_processing_hook`` lives on the base class and is
    never overridden by subclasses, so one wrap here observes every instance.
    Idempotent per class via ``_BASE_FLAG``."""
    try:
        found: List[type] = []
        seen = set()
        for mod in list(sys.modules.values()):
            if mod is None:
                continue
            name = getattr(mod, "__name__", "") or ""
            if not name.startswith("gateway."):
                continue
            cls = getattr(mod, "BasePlatformAdapter", None)
            if (
                isinstance(cls, type)
                and id(cls) not in seen
                and hasattr(cls, "_run_processing_hook")
            ):
                seen.add(id(cls))
                found.append(cls)
        if not found:
            return False
        for cls in found:
            if getattr(cls, _BASE_FLAG, False):
                continue
            original = cls._run_processing_hook

            async def _run_processing_hook(self, hook_name, *args, _orig=original, **kwargs):  # noqa: D102
                resolved = getattr(self, hook_name, None)
                logger.info(
                    "%s DETECT hook=%s on %s.%s id=%s patched=%s resolved_is_hook=%s "
                    "in_instance_dict=%s cls_attr=%s",
                    _LOG, hook_name,
                    getattr(type(self), "__module__", "?"),
                    getattr(type(self), "__qualname__", "?"),
                    id(type(self)), getattr(type(self), _PATCH_FLAG, None),
                    getattr(resolved, "_tg_sa_hook", False),
                    hook_name in (getattr(self, "__dict__", None) or {}),
                    getattr(getattr(type(self), "on_processing_complete", None),
                            "_tg_sa_hook", "n/a"),
                )
                return await _orig(self, hook_name, *args, **kwargs)

            cls._run_processing_hook = _run_processing_hook
            setattr(cls, _BASE_FLAG, True)
            logger.info(
                "%s installed _run_processing_hook detector on %s.%s",
                _LOG, getattr(cls, "__module__", "?"), getattr(cls, "__qualname__", "?"),
            )
        return True
    except Exception:
        return False


def _patch_all() -> bool:
    """Patch every candidate class. Idempotent per class (flag).

    Returns True when at least one candidate class was found and carries the
    patch (fresh or already-patched); False when no candidate exists yet."""
    _install_base_detector()
    found = _find_adapter_cls_all()
    _diag("SEARCH adapters=%s" % ("; ".join(
        "%s.%s id=%s flag=%s" % (
            getattr(m, "__name__", "?"), getattr(c, "__qualname__", "?"), id(c),
            getattr(c, _PATCH_FLAG, None))
        for c, m in found) or "(none)"))
    patched = [(cls, mod) for cls, mod in found if _patch(cls)]
    if patched:
        _write_marker(patched)
    return bool(patched)


def _write_marker(patched: List[Tuple[type, object]]) -> None:
    try:
        _MARKER.parent.mkdir(parents=True, exist_ok=True)
        _MARKER.write_text(
            "patched_at=%s\npid=%d\nadapter_classes=%s\n"
            % (
                datetime.now(timezone.utc).isoformat(timespec="seconds"),
                os.getpid(),
                "; ".join(
                    "%s.%s" % (getattr(m, "__name__", "?"), getattr(c, "__qualname__", "?"))
                    for c, m in patched
                ),
            ),
            encoding="utf-8",
        )
    except OSError as e:  # marker is a convenience, not a failure mode
        logger.debug("%s marker write failed: %s", _LOG, e)


def _find_consumer_cls_all() -> List[Tuple[type, object]]:
    """Duck-type search for EVERY GatewayStreamConsumer class in sys.modules
    (gateway.* real package + namespaced copies), deduped by identity."""
    found: List[Tuple[type, object]] = []
    seen_ids = set()
    for mod in list(sys.modules.values()):
        if mod is None:
            continue
        name = getattr(mod, "__name__", "") or ""
        if not any(name.startswith(p) for p in _CONSUMER_PREFIXES):
            continue
        for cname in _CONSUMER_NAMES:
            cls = getattr(mod, cname, None)
            if (
                isinstance(cls, type)
                and id(cls) not in seen_ids
                and all(hasattr(cls, attr) for attr in _CONSUMER_ATTRS)
            ):
                seen_ids.add(id(cls))
                found.append((cls, mod))
    return found


def _ensure_adapter_patched(consumer) -> None:
    """Lazy safety net: patch the LIVE adapter class the consumer actually uses.

    A ``reconcile-platforms`` rebuild can hand the runner a freshly imported
    adapter module — a NEW ``TelegramAdapter`` class object with no patch flag;
    the register-time patch died with the old class (observed 2026-12-12: the
    👍 swap came back right after a reconcile). The first send of the next turn
    re-patches whatever class the live adapter uses. Flag check + GIL-atomic
    attribute assignment make it a cheap no-op once applied."""
    try:
        adapter = getattr(consumer, "adapter", None)
        if adapter is None:
            return
        cls = type(adapter)
        # Patch every CURRENT sys.modules copy first: a reconcile-platforms
        # rebuild can hand the runner a freshly imported adapter module — a NEW
        # TelegramAdapter class object — while the consumer still holds the old
        # instance. The turn-end hook then fires on the fresh copy, so it must
        # be patched too, not just the live one below.
        _patch_all()
        # Then the live class the consumer actually uses (may be an older copy
        # no longer reachable through sys.modules).
        existing = cls.__dict__.get("on_processing_complete")
        if not getattr(existing, "_tg_sa_hook", False):
            _patch(cls)
            logger.info(
                "%s lazily patched live adapter class %s.%s (post-reconcile re-import)",
                _LOG, getattr(cls, "__module__", "?"), getattr(cls, "__qualname__", "?"),
            )
        _diag("LAZY live-adapter=%s.%s id=%s flag=%s" % (
            getattr(cls, "__module__", "?"), getattr(cls, "__qualname__", "?"),
            id(cls), getattr(cls, _PATCH_FLAG, None)))
    except Exception:
        pass


def _wrap_consumer(cls: type) -> bool:
    """Wrap ``_send_or_edit`` so every send re-checks the live adapter class.
    Idempotent per class via the ``_tg_sa_ver`` marker on the CURRENT method.

    Guarding on that marker (not a separate class flag) is the point: telegram-
    always-rich re-wraps ``_send_or_edit`` too, so a class flag left True by an
    earlier sticky-ack wrap would short-circuit this and silently DROP the
    wrapper whenever always-rich replaced the method afterwards — the lazy net
    reports 'installed' yet never fires (observed 2026-12-13: 'consumer lazy
    net installed' logged, no LAZY diag ever). Wraps whatever is there now,
    outermost, composing with always-rich (each keeps its own ver guard)."""
    current = cls._send_or_edit
    # Walk the composition chain (telegram-always-rich wraps this same method
    # too): our marker may sit beneath its wrapper. Guarding only the top method
    # made us re-wrap on every reload, stacking layers. Each wrapper records its
    # delegate as _tg_chain_orig; follow the chain looking for _tg_sa_ver.
    fn = current
    _seen = set()
    while fn is not None and id(fn) not in _seen:
        _seen.add(id(fn))
        if getattr(fn, "_tg_sa_ver", 0) >= _WRAPPER_VER:
            return True
        fn = getattr(fn, "_tg_chain_orig", None)
    original = current

    async def _send_or_edit(self, *args, **kwargs):  # noqa: D102
        _ensure_adapter_patched(self)
        return await original(self, *args, **kwargs)

    _send_or_edit._tg_sa_ver = _WRAPPER_VER
    _send_or_edit._tg_chain_orig = original
    cls._send_or_edit = _send_or_edit
    setattr(cls, _CONSUMER_FLAG, True)
    logger.info(
        "%s wrapped consumer %s._send_or_edit: lazy re-patch of the live adapter class",
        _LOG, getattr(cls, "__module__", "?"),
    )
    return True


def _apply_all() -> bool:
    """Patch adapter classes AND install the consumer safety net.

    Returns True only when BOTH parts have landed (fresh or already in
    place): every adapter candidate patched AND at least one consumer class
    found and wrapped. v1.2.0 returned True as soon as the adapter patch
    landed — if the consumer module was not imported yet, the retry thread
    exited early and the lazy backstop never got installed (the 2026-12-12
    21:29 gateway booted with neither part logged: 👍 came back silently).
    The retry loop therefore keeps polling until both land or the budget
    expires."""
    landed = _patch_all()
    wrapped = False
    consumers = _find_consumer_cls_all()
    for cls, _mod in consumers:
        if _wrap_consumer(cls):
            wrapped = True
    return bool(landed and consumers)


def _retry_patch_sync() -> None:
    """Retry loop for a plain thread — no event loop needed.

    Used when ``register()`` runs during gateway boot (worker thread, loop not
    started yet, ``ctx.spawn_task`` refuses). Patching a class attribute is
    GIL-atomic, so the thread patch is as safe as the loop-side one.

    Does NOT give up: gateway.stream_consumer is imported lazily on the first
    streamed turn, which on an idle gateway can be arbitrarily far after boot.
    Polls fast for _RETRY_BUDGET_S, then slows to _RETRY_SLOW_INTERVAL_S and
    keeps trying until the modules land."""
    start = time.monotonic()
    slowed = False
    while True:
        if _apply_all():
            logger.info(
                "%s applied: adapter patched + consumer lazy net installed", _LOG)
            return
        if time.monotonic() - start < _RETRY_BUDGET_S:
            time.sleep(_RETRY_INTERVAL_S)
            continue
        if not slowed:
            slowed = True
            logger.info(
                "%s telegram consumer/adapter modules still absent after %.0fs; "
                "slowing to %.0fs polling and keeping trying (idle gateway)",
                _LOG, _RETRY_BUDGET_S, _RETRY_SLOW_INTERVAL_S,
            )
        time.sleep(_RETRY_SLOW_INTERVAL_S)


def _start_thread_retry() -> None:
    t = threading.Thread(target=_retry_patch_sync, name="tg-sticky-ack-retry", daemon=True)
    t.start()


async def _retry_patch(ctx) -> None:
    loop = asyncio.get_running_loop()
    start = loop.time()
    slowed = False
    while True:
        if _apply_all():
            logger.info(
                "%s applied: adapter patched + consumer lazy net installed", _LOG)
            return
        if loop.time() - start < _RETRY_BUDGET_S:
            await asyncio.sleep(_RETRY_INTERVAL_S)
            continue
        if not slowed:
            slowed = True
            logger.info(
                "%s telegram consumer/adapter modules still absent after %.0fs; "
                "slowing to %.0fs polling and keeping trying (idle gateway)",
                _LOG, _RETRY_BUDGET_S, _RETRY_SLOW_INTERVAL_S,
            )
        await asyncio.sleep(_RETRY_SLOW_INTERVAL_S)


def register(ctx) -> None:
    if _apply_all():
        return
    # Ordering surprise (gateway boot: telegram module not imported yet and no
    # event loop running) — retry in the background, loop-side first.
    try:
        ctx.spawn_task(_retry_patch(ctx), name="tg-sticky-ack-retry")
    except Exception as e:  # spawn_task needs a running loop; boot has none
        logger.warning("%s spawn_task failed (%s); using thread retry", _LOG, e)
        _start_thread_retry()
