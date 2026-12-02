#!/usr/bin/env python3
"""Native read-only dashboard for the full-history Galexie import."""

from __future__ import annotations

import argparse
import concurrent.futures
import datetime as dt
import fcntl
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from collections import deque
from functools import lru_cache
from pathlib import Path
from typing import Any


APP_ID = "io.github.jfwooten4.GalexieHistoryProgress"
APP_NAME = "Galexie History Progress"
REFRESH_SECONDS = 5
SLOW_REFRESH_SECONDS = 60
START_LEDGER = 2
FALLBACK_TARGET = 63_942_911


class Settings:
    container = os.getenv("GALEXIE_PROGRESS_CONTAINER", "stellar-galexie-hubble-backfill")
    output = Path(os.getenv("GALEXIE_PROGRESS_OUTPUT", "/mnt/hubble/stellar-etl/raw-galexie"))
    archive_disk = Path(os.getenv("GALEXIE_PROGRESS_ARCHIVE_DISK", "/mnt/hubble"))
    scratch_disk = Path(os.getenv("GALEXIE_PROGRESS_SCRATCH_DISK", "/mnt/core"))
    validator_config = Path(os.getenv(
        "GALEXIE_PROGRESS_VALIDATOR_CONFIG",
        "/mnt/core/stellar/galexie-hubble-captive/captive-core/stellar-core.conf",
    ))
    runtime_state = Path(os.getenv(
        "GALEXIE_PROGRESS_RUNTIME_STATE",
        str(Path(os.getenv("XDG_STATE_HOME", Path.home() / ".local/state"))
            / "galexie-progress" / "runtime.json"),
    ))


def human_bytes(value: float) -> str:
    amount = float(value)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB", "PiB"):
        if amount < 1024 or unit == "PiB":
            return f"{amount:.0f} {unit}" if unit == "B" else f"{amount:.1f} {unit}"
        amount /= 1024
    return f"{amount:.1f} PiB"


def human_duration(seconds: float) -> str:
    if not seconds or seconds < 0:
        return "calculating"
    days, rem = divmod(int(seconds), 86400)
    hours, rem = divmod(rem, 3600)
    minutes, _ = divmod(rem, 60)
    if days:
        return f"{days}d {hours}h"
    if hours:
        return f"{hours}h {minutes}m"
    return f"{minutes}m"


def elapsed_counter(seconds: float) -> str:
    """Format a runtime as a clock that remains useful for long imports."""
    total = max(int(seconds), 0)
    days, rem = divmod(total, 86400)
    hours, rem = divmod(rem, 3600)
    minutes, seconds = divmod(rem, 60)
    clock = f"{hours:02d}:{minutes:02d}:{seconds:02d}"
    return f"{days}d {clock}" if days else clock


def docker_timestamp(value: Any) -> float | None:
    text = str(value or "")
    if not text or text.startswith("0001-"):
        return None
    try:
        return dt.datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def container_runtime(state: dict[str, Any], now: float) -> float:
    """Return the current container run's elapsed seconds from Docker timestamps."""
    started = docker_timestamp(state.get("started"))
    if started is None:
        return 0.0
    finished = docker_timestamp(state.get("finished"))
    endpoint = now if state.get("running") or finished is None else finished
    return max(endpoint - started, 0.0)


class RuntimeStore:
    """Persist cumulative container sessions safely across GUI and import crashes."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.lock_path = path.with_suffix(path.suffix + ".lock")

    def update(self, state: dict[str, Any], now: float) -> float:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.lock_path.open("a+", encoding="utf-8") as lock:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
            data = self._read()
            sessions = data.setdefault("sessions", {})
            changed = not self.path.exists()
            started = docker_timestamp(state.get("started"))
            if started is not None:
                key = str(state["started"])
                finished = docker_timestamp(state.get("finished"))
                if state.get("running"):
                    endpoint = now
                elif finished is not None:
                    endpoint = finished
                else:
                    endpoint = started
                previous = sessions.get(key, {})
                end = max(float(previous.get("end", started)), endpoint, started)
                record = {"started": started, "end": end}
                if previous != record:
                    sessions[key] = record
                    changed = True
            total = sum(
                max(float(session.get("end", 0)) - float(session.get("started", 0)), 0)
                for session in sessions.values() if isinstance(session, dict)
            )
            if changed:
                data["version"] = 1
                data["updated_at"] = now
                self._write(data)
            return total

    def _read(self) -> dict[str, Any]:
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            if not isinstance(data, dict) or not isinstance(data.get("sessions", {}), dict):
                return {"sessions": {}}
            valid = {}
            for key, session in data.get("sessions", {}).items():
                if not isinstance(session, dict):
                    continue
                try:
                    valid[str(key)] = {"started": float(session["started"]), "end": float(session["end"])}
                except (KeyError, TypeError, ValueError):
                    continue
            data["sessions"] = valid
            return data
        except (OSError, ValueError):
            return {"sessions": {}}

    def _write(self, data: dict[str, Any]) -> None:
        temp_name = ""
        try:
            with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=self.path.parent,
                                             prefix="runtime-", suffix=".tmp", delete=False) as temp:
                json.dump(data, temp, indent=2, sort_keys=True)
                temp.write("\n")
                temp.flush()
                os.fsync(temp.fileno())
                temp_name = temp.name
            os.replace(temp_name, self.path)
        finally:
            if temp_name:
                try:
                    os.unlink(temp_name)
                except FileNotFoundError:
                    pass


def parse_size(text: str) -> float:
    match = re.match(r"\s*([\d.]+)\s*([KMGTPE]?i?B)", text, re.I)
    if not match:
        return 0.0
    units = {"B": 0, "KB": 1, "KIB": 1, "MB": 2, "MIB": 2, "GB": 3, "GIB": 3,
             "TB": 4, "TIB": 4, "PB": 5, "PIB": 5, "EB": 6, "EIB": 6}
    return float(match.group(1)) * (1024 ** units[match.group(2).upper()])


def run(command: list[str], timeout: float = 4.0) -> str:
    result = subprocess.run(command, capture_output=True, text=True, timeout=timeout, check=False)
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or result.stdout.strip() or "command failed")
    return result.stdout


def docker_json(container: str, endpoint: str) -> dict[str, Any]:
    text = run(["docker", "exec", container, "curl", "-sf", f"http://127.0.0.1:11626/{endpoint}"])
    return json.loads(text)


@lru_cache(maxsize=128)
def reverse_dns(address: str) -> str:
    """Return a peer's PTR hostname without repeating DNS work every refresh."""
    if address.startswith("["):
        ip = address[1:].split("]", 1)[0]
    else:
        ip = address.rsplit(":", 1)[0]
    try:
        fields = run(["getent", "hosts", ip], timeout=1.5).split()
        return fields[1].rstrip(".") if len(fields) > 1 else "No reverse DNS"
    except Exception:
        return "No reverse DNS"


def validator_identities(path: Path) -> dict[str, dict[str, str]]:
    """Read the names and home domains Core uses to build its SCP quorum set."""
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return {}
    identities: dict[str, dict[str, str]] = {}
    for block in re.split(r"(?m)^\s*\[\[VALIDATORS\]\]\s*$", text)[1:]:
        values: dict[str, str] = {}
        for key in ("PUBLIC_KEY", "NAME", "HOME_DOMAIN", "ADDRESS"):
            match = re.search(rf'(?m)^\s*{key}\s*=\s*"([^"]*)"', block)
            if match:
                values[key] = match.group(1)
        public_key = values.get("PUBLIC_KEY", "")
        if public_key:
            identities[public_key] = {
                "name": values.get("NAME", "Published validator"),
                "home_domain": values.get("HOME_DOMAIN", "Unknown"),
                "validator_address": values.get("ADDRESS", ""),
            }
    return identities


def container_state(container: str) -> dict[str, Any]:
    try:
        raw = run(["docker", "inspect", "--format", "{{json .State}}|{{.RestartCount}}", container])
        state_text, restarts = raw.strip().rsplit("|", 1)
        state = json.loads(state_text)
        return {"running": bool(state.get("Running")), "status": state.get("Status", "unknown"),
                "started": state.get("StartedAt", ""), "finished": state.get("FinishedAt", ""),
                "restarts": int(restarts), "error": state.get("Error") or None}
    except Exception as exc:
        return {"running": False, "status": "unavailable", "started": "", "finished": "",
                "restarts": 0, "error": str(exc)}


def core_state(container: str) -> dict[str, Any]:
    try:
        payload = docker_json(container, "info").get("info", {})
        ledger = payload.get("ledger") or {}
        peers = payload.get("peers") or {}
        status = payload.get("status") or []
        detail = " · ".join(map(str, status)) if isinstance(status, list) else str(status)
        target = int((re.search(r"Catching up to ledger (\d+)", detail) or [None, FALLBACK_TARGET])[1])
        left_match = re.search(r"num checkpoints left to apply:(\d+)", detail)
        return {
            "online": True, "ledger": int(ledger.get("num") or 0), "protocol": int(ledger.get("version") or 0),
            "state": str(payload.get("state") or "Unknown"), "detail": detail, "target": target,
            "checkpoints_left": int(left_match.group(1)) if left_match else 0,
            "peers": int(peers.get("authenticated_count") or 0), "build": str(payload.get("build") or "Unknown"),
            "network": str(payload.get("network") or "Unknown"), "error": None,
        }
    except Exception as exc:
        return {"online": False, "ledger": 0, "protocol": 0, "state": "Unavailable", "detail": "",
                "target": FALLBACK_TARGET, "checkpoints_left": 0, "peers": 0, "build": "Unknown",
                "network": "Unknown", "error": str(exc)}


def peer_state(container: str, identities: dict[str, dict[str, str]] | None = None) -> list[dict[str, Any]]:
    identities = identities or {}
    try:
        payload = docker_json(container, "peers?fullkeys=true")
        result = []
        authenticated = payload.get("authenticated_peers") or {}
        for direction in ("outbound", "inbound"):
            for peer in authenticated.get(direction) or []:
                public_key = str(peer.get("id") or "Unknown")
                identity = identities.get(public_key)
                result.append({"id": public_key, "short_id": public_key[:8],
                               "identity": identity["name"] if identity else "Unpublished peer",
                               "home_domain": identity["home_domain"] if identity else "Not published",
                               "role": "SCP validator" if identity else "Overlay connection",
                               "address": str(peer.get("address") or "Unknown"),
                               "direction": direction, "latency": int(peer.get("latency") or 0),
                               "domain": reverse_dns(str(peer.get("address") or "Unknown")),
                               "version": str(peer.get("ver") or "Unknown").removeprefix("stellar-core ").split(" ", 1)[0]})
        return result
    except Exception:
        return []


def resource_state(container: str) -> dict[str, Any]:
    try:
        stats = json.loads(run(["docker", "stats", "--no-stream", "--format", "{{json .}}", container]))
        net_in, net_out = [part.strip() for part in stats.get("NetIO", "0B / 0B").split("/", 1)]
        return {"cpu": float(stats.get("CPUPerc", "0").rstrip("%")), "memory": stats.get("MemUsage", "—"),
                "memory_percent": float(stats.get("MemPerc", "0").rstrip("%")), "net_in": parse_size(net_in),
                "net_out": parse_size(net_out), "block": stats.get("BlockIO", "—"), "pids": int(stats.get("PIDs", 0))}
    except Exception:
        return {"cpu": 0.0, "memory": "unavailable", "memory_percent": 0.0, "net_in": 0.0,
                "net_out": 0.0, "block": "unavailable", "pids": 0}


def system_memory() -> dict[str, float]:
    values: dict[str, float] = {}
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            key, value = line.split(":", 1)
            values[key] = float(value.strip().split()[0]) * 1024
    except OSError:
        pass
    total, available = values.get("MemTotal", 0), values.get("MemAvailable", 0)
    swap_total, swap_free = values.get("SwapTotal", 0), values.get("SwapFree", 0)
    return {"used": max(total - available, 0), "total": total,
            "swap_used": max(swap_total - swap_free, 0), "swap_total": swap_total}


def disk_state(path: Path) -> dict[str, float]:
    try:
        usage = shutil.disk_usage(path)
        return {"used": usage.used, "total": usage.total, "free": usage.free,
                "percent": 100 * usage.used / usage.total if usage.total else 0}
    except OSError:
        return {"used": 0, "total": 0, "free": 0, "percent": 0}


def output_state(path: Path) -> dict[str, Any]:
    count, size, newest = 0, 0, 0.0
    try:
        for root, _, files in os.walk(path):
            for name in files:
                if not name.endswith(".xdr.zst"):
                    continue
                count += 1
                try:
                    stat = os.stat(os.path.join(root, name), follow_symlinks=False)
                    size += stat.st_size
                    newest = max(newest, stat.st_mtime)
                except OSError:
                    pass
        return {"count": count, "bytes": size, "newest": newest}
    except OSError:
        return {"count": 0, "bytes": 0, "newest": 0}


def recent_activity(container: str) -> dict[str, Any]:
    try:
        result = subprocess.run(["docker", "logs", "--tail", "350", container], capture_output=True,
                                text=True, timeout=5, check=False)
        if result.returncode:
            raise RuntimeError(result.stderr.strip() or "unable to read container log")
        # Docker writes container logs to stderr even when the command succeeds.
        lines = (result.stdout + result.stderr).splitlines()
    except Exception:
        lines = []
    archives: list[str] = []
    events: list[dict[str, str]] = []
    for line in lines:
        archive = re.search(r"Selected archive (.+?) to download", line)
        if archive:
            name = archive.group(1)
            if name not in archives:
                archives.append(name)
        message = re.search(r'msg="([^"]+)', line)
        stamp = re.search(r'time="([^"]+)', line)
        if not message:
            continue
        msg = message.group(1)
        if "Uploaded " in msg and " successfully" in msg:
            events.append({"kind": "write", "text": msg.replace("Uploaded ", "Wrote ").replace(" successfully", ""),
                           "time": stamp.group(1) if stamp else ""})
        elif "Selected archive " in msg:
            events.append({"kind": "archive", "text": msg, "time": stamp.group(1) if stamp else ""})
        elif "warning" in line.lower() or "error" in line.lower():
            events.append({"kind": "warning", "text": msg, "time": stamp.group(1) if stamp else ""})
    return {"archives": archives[-6:], "events": events[-8:][::-1]}


class Collector:
    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or Settings()
        self.samples: deque[tuple[float, int, float]] = deque(maxlen=36)
        self.slow: dict[str, Any] | None = None
        self.slow_at = 0.0
        self.runtime = RuntimeStore(self.settings.runtime_state)

    def collect(self) -> dict[str, Any]:
        now = time.time()
        container = container_state(self.settings.container)
        core = core_state(self.settings.container) if container["running"] else core_state("__not_running__")
        resources = resource_state(self.settings.container) if container["running"] else resource_state("__not_running__")
        self.samples.append((now, core["ledger"], resources["net_in"]))
        ledger_rate = network_rate = 0.0
        valid = [sample for sample in self.samples if sample[1] > 0]
        if len(valid) > 1 and valid[-1][0] > valid[0][0]:
            elapsed = valid[-1][0] - valid[0][0]
            ledger_rate = max((valid[-1][1] - valid[0][1]) / elapsed, 0)
            network_rate = max((valid[-1][2] - valid[0][2]) / elapsed, 0)
        if self.slow is None or now - self.slow_at >= SLOW_REFRESH_SECONDS:
            self.slow = {"output": output_state(self.settings.output), "archive_disk": disk_state(self.settings.archive_disk),
                         "scratch_disk": disk_state(self.settings.scratch_disk), "activity": recent_activity(self.settings.container)}
            self.slow_at = now
        target = max(core["target"], 1)
        progress = min(max((core["ledger"] - START_LEDGER) / (target - START_LEDGER), 0), 1)
        eta = (target - core["ledger"]) / ledger_rate if ledger_rate > 0 else 0
        identities = validator_identities(self.settings.validator_config)
        return {"timestamp": now, "elapsed": self.runtime.update(container, now),
                "session_elapsed": container_runtime(container, now),
                "container": container, "core": core, "resources": resources,
                "memory": system_memory(),
                "peers": peer_state(self.settings.container, identities) if container["running"] else [],
                "configured_validators": len(identities),
                "validator_roster": [dict(public_key=key, **value) for key, value in identities.items()],
                "ledger_rate": ledger_rate, "network_rate": network_rate, "progress": progress, "eta": eta, **(self.slow or {})}


CSS = b"""
window { background: #070b17; color: #edf4ff; }
.shell { padding: 24px; }
.eyebrow { color: #55d6be; font-size: 11px; font-weight: 800; letter-spacing: 1.8px; }
.title { font-size: 28px; font-weight: 900; letter-spacing: -0.8px; }
.muted { color: #8290aa; }
.dim { color: #64718a; font-size: 11px; }
.card { background: #0f1728; border: 1px solid #202d47; border-radius: 16px; padding: 18px; }
.hero { background: #101a2e; border: 1px solid #29456a; border-radius: 20px; padding: 22px; }
.metric { font-size: 25px; font-weight: 850; }
.mega { font-size: 44px; font-weight: 950; letter-spacing: -1.5px; }
.label { color: #8290aa; font-size: 11px; font-weight: 750; letter-spacing: 0.8px; }
.section { font-size: 15px; font-weight: 800; }
.cyan { color: #5ce1c7; }
.blue { color: #73a8ff; }
.amber { color: #ffc36a; }
.good { color: #5ce1a1; }
.bad { color: #ff6f85; }
.pill { border-radius: 999px; padding: 6px 12px; font-size: 11px; font-weight: 850; }
.pill-good { background: #12372f; color: #5ce1a1; }
.pill-warn { background: #3a2d1b; color: #ffc36a; }
.stage { background: #0b1323; border: 1px solid #1d2b45; border-radius: 13px; padding: 14px; }
progressbar trough { background: #202b42; border-radius: 999px; min-height: 13px; }
progressbar progress { background: #55d6be; border-radius: 999px; min-height: 13px; }
.mono { font-family: monospace; }
"""


class Dashboard:
    def __init__(self) -> None:
        import gi
        gi.require_version("Gtk", "4.0")
        from gi.repository import Gio, GLib, Gtk
        self.Gtk, self.GLib = Gtk, GLib
        self.app = Gtk.Application(application_id=APP_ID, flags=Gio.ApplicationFlags.DEFAULT_FLAGS)
        self.app.connect("activate", self.activate)
        self.pool = concurrent.futures.ThreadPoolExecutor(max_workers=1, thread_name_prefix="galexie-progress")
        self.collector = Collector()
        self.polling = False
        self.app.connect("shutdown", lambda *_: self.pool.shutdown(wait=False, cancel_futures=True))

    def label(self, text: str = "", *classes: str, xalign: float = 0) -> Any:
        item = self.Gtk.Label(label=text, xalign=xalign)
        item.set_wrap(True)
        for name in classes:
            item.add_css_class(name)
        return item

    def box(self, vertical: bool = True, spacing: int = 10, **kwargs: Any) -> Any:
        return self.Gtk.Box(orientation=self.Gtk.Orientation.VERTICAL if vertical else self.Gtk.Orientation.HORIZONTAL,
                            spacing=spacing, **kwargs)

    def activate(self, app: Any) -> None:
        Gtk = self.Gtk
        provider = Gtk.CssProvider(); provider.load_from_data(CSS)
        Gtk.StyleContext.add_provider_for_display(Gtk.Widget.get_display(Gtk.Window()), provider, Gtk.STYLE_PROVIDER_PRIORITY_APPLICATION)
        self.window = Gtk.ApplicationWindow(application=app, title=APP_NAME)
        self.window.set_default_size(1180, 820); self.window.set_size_request(860, 640)
        scroll = Gtk.ScrolledWindow(hscrollbar_policy=Gtk.PolicyType.NEVER)
        shell = self.box(spacing=16); shell.add_css_class("shell"); scroll.set_child(shell); self.window.set_child(scroll)
        shell.append(self.header()); shell.append(self.hero()); shell.append(self.metrics()); shell.append(self.pipeline())
        lower = self.box(False, 14, homogeneous=True); lower.append(self.resources()); lower.append(self.activity()); shell.append(lower)
        shell.append(self.peers()); shell.append(self.validators())
        self.window.present(); self.poll(); self.GLib.timeout_add_seconds(REFRESH_SECONDS, self.poll)

    def header(self) -> Any:
        row = self.box(False, 12)
        titles = self.box(spacing=3, hexpand=True); titles.append(self.label("STELLAR FULL-HISTORY EXPEDITION", "eyebrow")); titles.append(self.label("Galexie Import Observatory", "title"))
        self.updated = self.label("Connecting to Captive Core…", "muted"); titles.append(self.updated); row.append(titles)
        self.badge = self.label("CHECKING", "pill", "pill-warn", xalign=.5); self.badge.set_valign(self.Gtk.Align.CENTER); row.append(self.badge)
        return row

    def hero(self) -> Any:
        card = self.box(spacing=12); card.add_css_class("hero")
        top = self.box(False, 12); left = self.box(spacing=2, hexpand=True); left.append(self.label("JOURNEY THROUGH STELLAR HISTORY", "label")); self.current = self.label("—", "mega"); left.append(self.current); self.range = self.label("Ledger 2 → target", "muted"); left.append(self.range); top.append(left)
        right = self.box(spacing=2); self.percent = self.label("—", "mega", "cyan", xalign=1); right.append(self.percent); self.eta = self.label("ETA calculating", "muted", xalign=1); right.append(self.eta); self.elapsed = self.label("Total elapsed · 00:00:00", "blue", "mono", xalign=1); right.append(self.elapsed); top.append(right); card.append(top)
        self.bar = self.Gtk.ProgressBar(show_text=False); card.append(self.bar); self.detail = self.label("Waiting for Core status", "blue"); card.append(self.detail)
        return card

    def metric_card(self, title: str) -> tuple[Any, Any, Any]:
        card = self.box(spacing=5); card.add_css_class("card"); card.append(self.label(title.upper(), "label")); value = self.label("—", "metric"); note = self.label("Waiting for data", "muted"); card.append(value); card.append(note); return card, value, note

    def metrics(self) -> Any:
        row = self.box(False, 12, homogeneous=True); self.metric = {}
        for key, title in (("rate", "Replay velocity"), ("checkpoints", "Checkpoints left"), ("batches", "64-ledger files"), ("network", "Archive receive")):
            card, value, note = self.metric_card(title); self.metric[key] = (value, note); row.append(card)
        return row

    def pipeline(self) -> Any:
        section = self.box(spacing=9); section.append(self.label("Import flight path", "section")); row = self.box(False, 9, homogeneous=True); self.stages = {}
        for key, title, subtitle in (("archive", "01  HISTORY ARCHIVES", "Checkpoint data selected from public archives"), ("apply", "02  CAPTIVE CORE", "Verify and replay ledgers in order"), ("write", "03  GALEXIE WRITER", "Compress one file per 64-ledger checkpoint"), ("store", "04  HUBBLE STORAGE", "Keep the complete raw XDR collection")):
            card = self.box(spacing=7); card.add_css_class("stage"); card.append(self.label(title, "label")); state = self.label("WAITING", "section"); card.append(state); card.append(self.label(subtitle, "dim")); self.stages[key] = state; row.append(card)
        section.append(row); return section

    def resources(self) -> Any:
        card = self.box(spacing=10); card.add_css_class("card"); card.append(self.label("Machine load", "section")); self.resource_labels = {}
        for key, title in (("cpu", "Container CPU"), ("memory", "Galexie RAM"), ("system", "System RAM"), ("swap", "Swap"), ("archive", "Hubble disk"), ("scratch", "SSD scratch"), ("io", "Container block I/O")):
            row = self.box(False, 8); row.append(self.label(title, "muted")); value = self.label("—", xalign=1); value.set_hexpand(True); row.append(value); card.append(row); self.resource_labels[key] = value
        return card

    def activity(self) -> Any:
        card = self.box(spacing=10); card.add_css_class("card"); card.append(self.label("Recent signals", "section")); self.archives = self.label("Archives: waiting…", "cyan"); card.append(self.archives); self.event_box = self.box(spacing=8); card.append(self.event_box); return card

    def peers(self) -> Any:
        card = self.box(spacing=10); card.add_css_class("card"); card.append(self.label("Network connections & SCP identity", "section")); self.peer_summary = self.label("Waiting for peer data", "muted"); card.append(self.peer_summary); self.peer_explanation = self.label("Overlay peers transport data. Only a key listed in Core's quorum configuration is an identified SCP validator.", "dim"); card.append(self.peer_explanation); self.peer_grid = self.Gtk.Grid(column_spacing=20, row_spacing=8); card.append(self.peer_grid); return card

    def validators(self) -> Any:
        card = self.box(spacing=10); card.add_css_class("card")
        card.append(self.label("Configured SCP validator roster", "section"))
        card.append(self.label("These are the named validators Captive Core trusts for consensus; they are separate from whichever overlay peers currently carry network traffic.", "dim"))
        self.validator_grid = self.Gtk.Grid(column_spacing=24, row_spacing=8); card.append(self.validator_grid)
        return card

    def set_badge(self, text: str, good: bool) -> None:
        self.badge.set_text(text.upper()); self.badge.remove_css_class("pill-good"); self.badge.remove_css_class("pill-warn"); self.badge.add_css_class("pill-good" if good else "pill-warn")

    def poll(self) -> bool:
        if self.polling: return True
        self.polling = True; future = self.pool.submit(self.collector.collect); future.add_done_callback(lambda item: self.GLib.idle_add(self.receive, item)); return True

    def receive(self, future: concurrent.futures.Future[dict[str, Any]]) -> bool:
        self.polling = False
        try: self.render(future.result())
        except Exception as exc: self.updated.set_text(f"Update failed: {exc}"); self.set_badge("Telemetry error", False)
        return False

    def render(self, data: dict[str, Any]) -> None:
        core, container, output = data["core"], data["container"], data["output"]
        stamp = dt.datetime.fromtimestamp(data["timestamp"]).strftime("%I:%M:%S %p").lstrip("0")
        self.updated.set_text(f"Live read-only telemetry · updated {stamp} · every {REFRESH_SECONDS}s")
        self.set_badge("Import running" if container["running"] else "Import stopped", container["running"])
        self.current.set_text(f"{core['ledger']:,}"); self.range.set_text(f"LEDGER {START_LEDGER:,}  →  {core['target']:,}")
        self.percent.set_text(f"{data['progress'] * 100:.2f}%"); self.bar.set_fraction(data["progress"])
        self.eta.set_text(f"Estimated remaining · {human_duration(data['eta'])}" if data["ledger_rate"] else "ETA · measuring live speed")
        elapsed_label = "Total elapsed" if container["running"] else "Accumulated runtime"
        self.elapsed.set_text(
            f"{elapsed_label} · {elapsed_counter(data['elapsed'])}  ·  "
            f"current run {elapsed_counter(data['session_elapsed'])}"
        )
        self.detail.set_text(core["detail"] or core["error"] or core["state"])
        self.metric["rate"][0].set_text(f"{data['ledger_rate']:,.0f}/s" if data["ledger_rate"] else "measuring")
        self.metric["rate"][1].set_text("rolling rate since dashboard opened")
        self.metric["checkpoints"][0].set_text(f"{core['checkpoints_left']:,}"); self.metric["checkpoints"][1].set_text("64 ledgers per checkpoint")
        self.metric["batches"][0].set_text(f"{output['count']:,}"); self.metric["batches"][1].set_text(f"{human_bytes(output['bytes'])} written")
        self.metric["network"][0].set_text(f"{human_bytes(data['network_rate'])}/s" if data["network_rate"] else "measuring")
        self.metric["network"][1].set_text(f"{human_bytes(data['resources']['net_in'])} total received")
        for key, value in (("archive", "ACTIVE" if container["running"] else "PAUSED"), ("apply", core["state"].upper()), ("write", "WRITING" if output["newest"] and time.time() - output["newest"] < 180 else "WAITING"), ("store", f"{output['count']:,} FILES")):
            self.stages[key].set_text(value)
        resources, memory = data["resources"], data["memory"]
        self.resource_labels["cpu"].set_text(f"{resources['cpu']:.1f}%")
        self.resource_labels["memory"].set_text(resources["memory"])
        self.resource_labels["system"].set_text(f"{human_bytes(memory['used'])} / {human_bytes(memory['total'])}")
        self.resource_labels["swap"].set_text(f"{human_bytes(memory['swap_used'])} / {human_bytes(memory['swap_total'])}")
        for key, disk_key in (("archive", "archive_disk"), ("scratch", "scratch_disk")):
            disk = data[disk_key]; self.resource_labels[key].set_text(f"{disk['percent']:.0f}% used · {human_bytes(disk['free'])} free")
        self.resource_labels["io"].set_text(resources["block"])
        activity = data["activity"]; self.archives.set_text("Recent archives · " + (" · ".join(activity["archives"]) if activity["archives"] else "none observed"))
        child = self.event_box.get_first_child()
        while child:
            following = child.get_next_sibling(); self.event_box.remove(child); child = following
        for event in activity["events"][:6]:
            when = event["time"][11:19] if len(event["time"]) >= 19 else ""
            text = event["text"][:105] + ("…" if len(event["text"]) > 105 else "")
            self.event_box.append(self.label(f"{when}  {text}", "dim", "mono"))
        child = self.peer_grid.get_first_child()
        while child:
            following = child.get_next_sibling(); self.peer_grid.remove(child); child = following
        validator_peers = sum(peer["role"] == "SCP validator" for peer in data["peers"])
        self.peer_summary.set_text(
            f"{len(data['peers'])} authenticated overlay connections · {validator_peers} match configured SCP validators · "
            f"{data['configured_validators']} named validators in the quorum configuration"
        )
        for col, title in enumerate(("IDENTITY", "ROLE", "HOME DOMAIN", "IP ADDRESS", "HOST (PTR)", "VERSION")): self.peer_grid.attach(self.label(title, "label"), col, 0, 1, 1)
        for row, peer in enumerate(data["peers"][:12], 1):
            values = (peer["identity"], peer["role"], peer["home_domain"], peer["address"], peer["domain"], peer["version"])
            for col, text in enumerate(values):
                label = self.label(str(text), "mono" if col == 3 else "muted")
                label.set_tooltip_text(f"Node key: {peer['id']}\nLatency: {peer['latency']} ms\nDirection: {peer['direction']}")
                self.peer_grid.attach(label, col, row, 1, 1)
        child = self.validator_grid.get_first_child()
        while child:
            following = child.get_next_sibling(); self.validator_grid.remove(child); child = following
        for col, title in enumerate(("VALIDATOR", "HOME DOMAIN / ORGANIZATION", "VALIDATOR ENDPOINT", "NODE KEY")):
            self.validator_grid.attach(self.label(title, "label"), col, 0, 1, 1)
        roster = sorted(data["validator_roster"], key=lambda item: (item["home_domain"], item["name"]))
        for row, validator in enumerate(roster, 1):
            values = (validator["name"], validator["home_domain"], validator["validator_address"], validator["public_key"][:12] + "…")
            for col, text in enumerate(values):
                label = self.label(str(text), "mono" if col in (2, 3) else "muted")
                label.set_tooltip_text(f"Full node key: {validator['public_key']}")
                self.validator_grid.attach(label, col, row, 1, 1)

    def run(self, argv: list[str]) -> int:
        return self.app.run(argv)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__); parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    if args.once:
        print(json.dumps(Collector().collect(), indent=2)); return 0
    try: return Dashboard().run(sys.argv)
    except (ImportError, ValueError) as exc:
        print(f"Unable to start GTK dashboard: {exc}", file=sys.stderr); return 1


if __name__ == "__main__":
    raise SystemExit(main())
