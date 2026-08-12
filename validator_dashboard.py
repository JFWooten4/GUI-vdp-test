#!/usr/bin/env python3
"""Lightweight GTK dashboard for a local Stellar validator workflow."""

from __future__ import annotations

import argparse
import concurrent.futures
import dataclasses
import datetime as dt
import fnmatch
import json
import os
import re
import shutil
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any


APP_ID = "io.github.jfwooten4.ValidatorDashboard"
APP_NAME = "Validator Dashboard"
REFRESH_SECONDS = 5
SLOW_REFRESH_SECONDS = 30


@dataclasses.dataclass(frozen=True)
class Settings:
    core_url: str = os.getenv("VALIDATOR_CORE_URL", "http://127.0.0.1:11626/info")
    galexie_container: str = os.getenv("VALIDATOR_GALEXIE_CONTAINER", "stellar-galexie")
    staging_dir: Path = Path(os.getenv("VALIDATOR_STAGING_DIR", "/mnt/core/stellar/galexie-staging/galexie"))
    rpc_dir: Path = Path(os.getenv("VALIDATOR_RPC_DIR", "/mnt/rpc/stellar-processing/galexie"))
    exporter_dir: Path = Path(os.getenv("VALIDATOR_EXPORTER_DIR", "/mnt/rpc/stellar-processing/galexie-main-core"))
    core_disk: Path = Path(os.getenv("VALIDATOR_CORE_DISK", "/mnt/core"))
    rpc_disk: Path = Path(os.getenv("VALIDATOR_RPC_DISK", "/mnt/rpc"))
    exporter_process: str = os.getenv("VALIDATOR_EXPORTER_PROCESS", "stellar-core-metadata-exporter")
    core_log: Path = Path(os.getenv("VALIDATOR_CORE_LOG", "/mnt/core/stellar/logs/stellar-core.log"))
    core_config: Path = Path(os.getenv("VALIDATOR_CORE_CONFIG", "/mnt/core/stellar/config/stellar-core.cfg"))


def _human_bytes(value: int) -> str:
    amount = float(value)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB", "PiB"):
        if amount < 1024 or unit == "PiB":
            return f"{amount:.0f} {unit}" if unit == "B" else f"{amount:.1f} {unit}"
        amount /= 1024
    return f"{amount:.1f} PiB"


def _human_duration(seconds: int) -> str:
    days, remainder = divmod(max(seconds, 0), 86400)
    hours, remainder = divmod(remainder, 3600)
    minutes, _ = divmod(remainder, 60)
    if days:
        return f"{days}d {hours}h"
    if hours:
        return f"{hours}h {minutes}m"
    return f"{minutes}m"


def _walk_batches(root: Path) -> dict[str, Any]:
    count = 0
    total_bytes = 0
    newest = 0.0
    try:
        for current, _, files in os.walk(root):
            for name in files:
                if not fnmatch.fnmatch(name, "*.xdr.zst"):
                    continue
                count += 1
                try:
                    stat = os.stat(os.path.join(current, name), follow_symlinks=False)
                    total_bytes += stat.st_size
                    newest = max(newest, stat.st_mtime)
                except OSError:
                    pass
        return {"count": count, "bytes": total_bytes, "newest": newest, "error": None}
    except OSError as exc:
        return {"count": 0, "bytes": 0, "newest": 0.0, "error": str(exc)}


def _core_status(url: str) -> dict[str, Any]:
    try:
        with urllib.request.urlopen(url, timeout=2.5) as response:
            payload = json.load(response)
        info = payload.get("info", payload)
        ledger = info.get("ledger") or {}
        peers = info.get("peers") or {}
        quorum = info.get("quorum") or {}
        qset = quorum.get("qset") or {}
        transitive = quorum.get("transitive") or {}
        state = str(info.get("state") or "Unknown")
        raw_status = info.get("status")
        if isinstance(raw_status, list):
            status_detail = " · ".join(str(item) for item in raw_status)
        elif isinstance(raw_status, dict):
            status_detail = json.dumps(raw_status, separators=(",", ":"))
        else:
            status_detail = str(raw_status or "")
        return {
            "online": True,
            "state": state,
            "status_detail": status_detail,
            "synced": state.lower().startswith("synced"),
            "ledger": int(ledger.get("num") or 0),
            "ledger_age": int(ledger.get("age") or 0),
            "ledger_hash": str(ledger.get("hash") or ""),
            "peers": int(peers.get("authenticated_count") or 0),
            "build": str(info.get("build") or "Unknown"),
            "protocol": int(info.get("protocol_version") or 0),
            "network": str(info.get("network") or "Unknown network"),
            "started_on": str(info.get("startedOn") or ""),
            "node_id": str(quorum.get("node") or "Unknown"),
            "quorum_phase": str(qset.get("phase") or "Unknown"),
            "quorum_lag_ms": int(qset.get("lag_ms") or 0),
            "transitive_nodes": int(transitive.get("node_count") or 0),
            "quorum_intersection": bool(transitive.get("intersection", False)),
            "error": None,
        }
    except Exception as exc:
        return {
            "online": False, "state": "Unavailable", "status_detail": "", "synced": False,
            "ledger": 0, "ledger_age": 0, "ledger_hash": "", "peers": 0,
            "build": "Unknown", "protocol": 0, "network": "Unknown network",
            "started_on": "", "node_id": "Unknown", "quorum_phase": "Unknown",
            "quorum_lag_ms": 0, "transitive_nodes": 0,
            "quorum_intersection": False, "error": str(exc),
        }


def _core_endpoint(core_url: str, command: str) -> str:
    parsed = urllib.parse.urlsplit(core_url)
    return urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, f"/{command.lstrip('/')}", "", ""))


def _peer_status(core_url: str) -> dict[str, Any]:
    try:
        with urllib.request.urlopen(_core_endpoint(core_url, "peers"), timeout=2.5) as response:
            payload = json.load(response)
        authenticated = payload.get("authenticated_peers") or {}
        normalized = []
        for direction in ("inbound", "outbound"):
            for peer in authenticated.get(direction) or []:
                flow = peer.get("flow_control") or {}
                normalized.append({
                    "id": str(peer.get("id") or "Unknown"),
                    "address": str(peer.get("address") or "Unknown"),
                    "direction": direction,
                    "latency_ms": int(peer.get("latency") or 0),
                    "connected_seconds": int(peer.get("elapsed") or 0),
                    "version": str(peer.get("ver") or "Unknown"),
                    "capacity": int(flow.get("peer_capacity") or 0),
                })
        pending = payload.get("pending_peers") or {}
        pending_count = sum(len(pending.get(direction) or []) for direction in ("inbound", "outbound"))
        return {"online": True, "authenticated": normalized, "pending": pending_count, "error": None}
    except Exception as exc:
        return {"online": False, "authenticated": [], "pending": 0, "error": str(exc)}


def _transaction_status(core_url: str) -> dict[str, Any]:
    try:
        with urllib.request.urlopen(_core_endpoint(core_url, "metrics"), timeout=2.5) as response:
            payload = json.load(response)
        metrics = payload.get("metrics") or {}

        def metric(name: str) -> dict[str, Any]:
            return metrics.get(name) or {}

        pending = sum(
            int(metric(f"herder.pending-{prefix}txs.age{age}").get("count") or 0)
            for prefix in ("", "soroban-") for age in range(4)
        )
        applied = metric("ledger.transaction.apply")
        ledger_transactions = metric("ledger.transaction.count")
        relevant = metric("overlay.flood.relevant-txs")
        received = metric("overlay.recv-transaction.count")
        catchup = metric("ledger.catchup.duration")
        return {
            "online": True,
            "rate_1m": float(relevant.get("1_min_rate") or applied.get("1_min_rate") or 0),
            "rate_5m": float(relevant.get("5_min_rate") or applied.get("5_min_rate") or 0),
            "average_per_ledger": float(ledger_transactions.get("mean") or 0),
            "last_ledger": int(ledger_transactions.get("100%") or 0),
            "pending": pending,
            "applied_total": int(applied.get("count") or 0),
            "received_total": int(received.get("count") or 0),
            "apply_p95_ms": float(applied.get("95%") or 0),
            "ledger_age": int(metric("ledger.age.current-seconds").get("count") or 0),
            "catchup_runs": int(catchup.get("count") or 0),
            "catchup_mean_ms": float(catchup.get("mean") or 0),
            "history_checks": int(metric("history.check.success").get("count") or 0),
            "history_failures": int(metric("history.check.failure").get("count") or 0),
            "bucketlist_bytes": int(metric("bucketlist.size.bytes").get("count") or 0),
            "archive_bytes": int(metric("bucketlist-archive.size.bytes").get("count") or 0),
            "error": None,
        }
    except Exception as exc:
        return {
            "online": False, "rate_1m": 0.0, "rate_5m": 0.0,
            "average_per_ledger": 0.0, "last_ledger": 0, "pending": 0,
            "applied_total": 0, "received_total": 0, "apply_p95_ms": 0.0,
            "ledger_age": 0, "catchup_runs": 0, "catchup_mean_ms": 0.0,
            "history_checks": 0, "history_failures": 0,
            "bucketlist_bytes": 0, "archive_bytes": 0,
            "error": str(exc),
        }


def _container_status(name: str) -> dict[str, Any]:
    try:
        result = subprocess.run(
            ["docker", "inspect", name, "--format", "{{json .State}}|{{.RestartCount}}"],
            capture_output=True,
            text=True,
            timeout=2.5,
            check=False,
        )
        if result.returncode:
            raise RuntimeError(result.stderr.strip() or "container not found")
        state_json, restart_text = result.stdout.strip().rsplit("|", 1)
        state = json.loads(state_json)
        return {
            "found": True,
            "running": bool(state.get("Running")),
            "status": str(state.get("Status") or "unknown"),
            "restarts": int(restart_text or 0),
            "error": state.get("Error") or None,
        }
    except Exception as exc:
        return {"found": False, "running": False, "status": "unavailable", "restarts": 0, "error": str(exc)}


def _find_process(needle: str) -> dict[str, Any]:
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            command = (entry / "cmdline").read_bytes().replace(b"\0", b" ").decode(errors="replace")
            if needle in command and int(entry.name) != os.getpid():
                return {"running": True, "pid": int(entry.name), "command": command.strip(), "error": None}
        except (OSError, ValueError):
            continue
    return {"running": False, "pid": None, "command": "", "error": None}


def _checkpoint(root: Path) -> dict[str, Any]:
    path = root / ".metadata-exporter-state.json"
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        value = payload.get("last_exported_ledger", payload.get("last_exported", 0))
        return {"last_ledger": int(value or 0), "path": str(path), "error": None}
    except FileNotFoundError:
        return {"last_ledger": 0, "path": str(path), "error": "checkpoint not found"}
    except Exception as exc:
        return {"last_ledger": 0, "path": str(path), "error": str(exc)}


def _disk_status(path: Path) -> dict[str, Any]:
    try:
        usage = shutil.disk_usage(path)
        percent = (usage.used / usage.total * 100) if usage.total else 0
        return {
            "path": str(path), "total": usage.total, "used": usage.used,
            "free": usage.free, "percent": percent, "error": None,
        }
    except OSError as exc:
        return {"path": str(path), "total": 0, "used": 0, "free": 0, "percent": 0.0, "error": str(exc)}


def collect_snapshot(settings: Settings | None = None) -> dict[str, Any]:
    settings = settings or Settings()
    started = time.monotonic()
    core = _core_status(settings.core_url)
    peers = _peer_status(settings.core_url)
    transactions = _transaction_status(settings.core_url)
    recovery = CoreLogObserver(settings).collect(core, transactions)
    exporter = _find_process(settings.exporter_process)
    legacy = _container_status(settings.galexie_container)
    staging = _walk_batches(settings.staging_dir)
    rpc = _walk_batches(settings.rpc_dir)
    output = _walk_batches(settings.exporter_dir)
    checkpoint = _checkpoint(settings.exporter_dir)
    core_disk = _disk_status(settings.core_disk)
    rpc_disk = _disk_status(settings.rpc_disk)
    healthy = core["synced"] and exporter["running"] and not core_disk["error"] and not rpc_disk["error"]
    return {
        "timestamp": time.time(),
        "elapsed_ms": round((time.monotonic() - started) * 1000),
        "healthy": healthy,
        "core": core,
        "peers": peers,
        "transactions": transactions,
        "recovery": recovery,
        "exporter": exporter,
        "legacy_galexie": legacy,
        "batches": {"staging": staging, "rpc": rpc, "exporter": output},
        "checkpoint": checkpoint,
        "disks": {"core": core_disk, "rpc": rpc_disk},
    }


class CoreLogObserver:
    """Incrementally summarize Core recovery phases from its read-only log."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._inode: int | None = None
        self._position = 0
        self._events: list[dict[str, str]] = []
        self._stage = "Waiting for Core"
        self._detail = ""
        self._progress: int | None = None
        self._target_ledger = 0
        self._catchup_runs = 0
        self._archive_failures = 0
        self._archive_successes = 0
        self._last_finished = ""

    @staticmethod
    def _config_value(text: str, name: str, default: str) -> str:
        match = re.search(rf"^\s*{re.escape(name)}\s*=\s*([^#\r\n]+)", text, re.MULTILINE)
        return match.group(1).strip().strip('"') if match else default

    def _configuration(self) -> dict[str, Any]:
        try:
            text = self.settings.core_config.read_text(encoding="utf-8", errors="replace")
            validator = self._config_value(text, "NODE_IS_VALIDATOR", "false").lower() == "true"
            complete = self._config_value(text, "CATCHUP_COMPLETE", "false").lower() == "true"
            recent = int(self._config_value(text, "CATCHUP_RECENT", "0") or 0)
            return {
                "mode": "Validator" if validator else "Observation",
                "is_validator": validator,
                "catchup_complete": complete,
                "catchup_recent": recent,
                "catchup_policy": "Complete history" if complete else f"Recent {recent:,} ledgers",
                "error": None,
            }
        except Exception as exc:
            return {
                "mode": "Unknown", "is_validator": False, "catchup_complete": False,
                "catchup_recent": 0, "catchup_policy": "Unknown", "error": str(exc),
            }

    def _add_event(self, timestamp: str, kind: str, title: str, detail: str) -> None:
        event = {"timestamp": timestamp, "kind": kind, "title": title, "detail": detail}
        if self._events and self._events[-1]["title"] == title and self._events[-1]["detail"] == detail:
            self._events[-1] = event
        else:
            self._events.append(event)
            self._events = self._events[-12:]

    def _parse_line(self, line: str) -> None:
        if len(line) < 24:
            return
        timestamp = line[:23]
        message = line.split("] ", 1)[-1].strip()

        state_change = re.search(r"Changing state (\S+) -> (\S+)", message)
        if state_change:
            destination = state_change.group(2).removeprefix("LM_").removesuffix("_STATE").replace("_", " ").title()
            self._add_event(timestamp, "state", "Core state changed", destination)

        start = re.search(r"Starting catchup", message, re.IGNORECASE)
        if start:
            self._catchup_runs += 1
            self._stage = "Catchup starting"
            self._progress = 0
            self._add_event(timestamp, "catchup", "Catchup started", "Waiting for checkpoint confirmation")

        catchup = re.search(r"Catching up to ledger (\d+):\s*(.+)", message, re.IGNORECASE)
        if catchup:
            self._target_ledger = int(catchup.group(1))
            detail = catchup.group(2)
            lowered = detail.lower()
            if "downloading state file" in lowered:
                stage = "History state download"
            elif "downloading ledger files" in lowered:
                stage = "Ledger download"
            elif "downloading and verifying buckets" in lowered:
                stage = "Bucket verification"
            elif "applying buckets" in lowered:
                stage = "State reconstruction"
            elif "applying buffered ledgers" in lowered:
                stage = "Buffered ledger replay"
            elif "applying" in lowered:
                stage = "Ledger replay"
            elif "verifying" in lowered:
                stage = "History verification"
            else:
                stage = "Catchup"
            percent_match = re.search(r"(\d+)%", detail)
            progress = int(percent_match.group(1)) if percent_match else None
            stage_changed = stage != self._stage
            milestone = progress in {0, 25, 50, 75, 100} and progress != self._progress
            self._stage, self._detail, self._progress = stage, detail, progress
            if stage_changed or milestone:
                note = f"Ledger {self._target_ledger:,}"
                if progress is not None:
                    note += f"  ·  {progress}%"
                self._add_event(timestamp, "catchup", stage, note)

        if "Catchup finished" in message:
            self._stage = "Catchup complete"
            self._detail = "Buffered ledgers applied; following the network"
            self._progress = 100
            self._last_finished = timestamp
            self._add_event(timestamp, "success", "Catchup finished", f"Target ledger {self._target_ledger:,}")

        if "Failed to download" in message and "archive" in message.lower():
            self._archive_failures += 1
            archive = re.search(r"from archive ([^:]+)", message)
            name = archive.group(1) if archive else "history archive"
            self._add_event(timestamp, "warning", "Archive fallback", f"{name} failed; Core tried another source")

        if re.search(r"Local ledger header \d+ matches archive", message):
            self._archive_successes += 1

    def _read_updates(self) -> str | None:
        try:
            stat = self.settings.core_log.stat()
            if self._inode != stat.st_ino or stat.st_size < self._position:
                self._inode = stat.st_ino
                self._position = 0
            with self.settings.core_log.open("r", encoding="utf-8", errors="replace") as stream:
                stream.seek(self._position)
                line = stream.readline()
                while line:
                    self._parse_line(line)
                    line = stream.readline()
                self._position = stream.tell()
            return None
        except Exception as exc:
            return str(exc)

    def collect(self, core: dict[str, Any], metrics: dict[str, Any]) -> dict[str, Any]:
        log_error = self._read_updates()
        config = self._configuration()
        state = core["state"]
        lowered = f"{state} {core.get('status_detail', '')}".lower()
        if "catch" in lowered:
            phase = self._stage
            active = True
        elif "backfill" in lowered:
            phase = "History backfill"
            active = True
        elif "reconstruct" in lowered or "appl" in lowered and "bucket" in lowered:
            phase = "State reconstruction"
            active = True
        elif core["synced"]:
            phase = "Following network"
            active = False
        else:
            phase = state.rstrip("!")
            active = False
        progress = self._progress if active else (100 if core["synced"] else None)
        return {
            **config,
            "phase": phase,
            "active": active,
            "detail": core.get("status_detail") or (self._detail if active else "Ledger stream is current"),
            "progress": progress,
            "target_ledger": self._target_ledger,
            "catchup_runs": self._catchup_runs,
            "last_finished": self._last_finished,
            "archive_failures": self._archive_failures,
            "archive_successes": self._archive_successes,
            "history_checks": metrics.get("history_checks", 0),
            "history_failures": metrics.get("history_failures", 0),
            "bucketlist_bytes": metrics.get("bucketlist_bytes", 0),
            "archive_bytes": metrics.get("archive_bytes", 0),
            "events": list(reversed(self._events)),
            "log_error": log_error,
        }


class SnapshotCollector:
    """Keep live network data fresh without rescanning storage every poll."""

    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or Settings()
        self._slow_data: dict[str, Any] | None = None
        self._slow_at = 0.0
        self._log_observer = CoreLogObserver(self.settings)

    def collect(self) -> dict[str, Any]:
        started = time.monotonic()
        core = _core_status(self.settings.core_url)
        peers = _peer_status(self.settings.core_url)
        transactions = _transaction_status(self.settings.core_url)
        recovery = self._log_observer.collect(core, transactions)
        exporter = _find_process(self.settings.exporter_process)
        checkpoint = _checkpoint(self.settings.exporter_dir)
        now = time.monotonic()
        if self._slow_data is None or now - self._slow_at >= SLOW_REFRESH_SECONDS:
            self._slow_data = {
                "legacy_galexie": _container_status(self.settings.galexie_container),
                "batches": {
                    "staging": _walk_batches(self.settings.staging_dir),
                    "rpc": _walk_batches(self.settings.rpc_dir),
                    "exporter": _walk_batches(self.settings.exporter_dir),
                },
                "disks": {
                    "core": _disk_status(self.settings.core_disk),
                    "rpc": _disk_status(self.settings.rpc_disk),
                },
            }
            self._slow_at = now
        slow = self._slow_data
        assert slow is not None
        disks = slow["disks"]
        healthy = core["synced"] and exporter["running"] and not disks["core"]["error"] and not disks["rpc"]["error"]
        return {
            "timestamp": time.time(),
            "elapsed_ms": round((time.monotonic() - started) * 1000),
            "healthy": healthy,
            "core": core,
            "peers": peers,
            "transactions": transactions,
            "recovery": recovery,
            "exporter": exporter,
            "checkpoint": checkpoint,
            **slow,
        }


CSS = b"""
window { background: #0b1020; color: #e8ecf6; }
.app-shell { padding: 24px; }
.title { font-size: 25px; font-weight: 800; letter-spacing: -0.5px; }
.eyebrow { color: #7f8ca8; font-size: 11px; font-weight: 700; letter-spacing: 1.4px; }
.muted { color: #8d98b1; }
.card { background: #121a2e; border: 1px solid #22304e; border-radius: 14px; padding: 17px; }
.metric-value { font-size: 26px; font-weight: 800; }
.metric-label { color: #8d98b1; font-size: 12px; font-weight: 600; }
.section-title { font-size: 15px; font-weight: 750; }
.pipeline-card { background: #11192b; border: 1px solid #243354; border-radius: 12px; padding: 15px; }
.pipeline-name { font-size: 14px; font-weight: 750; }
.good { color: #43e2a0; }
.warn { color: #ffbd5b; }
.bad { color: #ff6b7d; }
.accent { color: #7ca8ff; }
.badge { border-radius: 999px; padding: 5px 10px; font-size: 11px; font-weight: 800; }
.badge-good { background: #14392f; color: #53e6aa; }
.badge-warn { background: #3b2d19; color: #ffc769; }
.badge-bad { background: #3b1d2a; color: #ff8090; }
progressbar trough { background: #202a42; border-radius: 999px; min-height: 8px; }
progressbar progress { background: #5586ff; border-radius: 999px; min-height: 8px; }
.divider { background: #25314d; min-height: 1px; }
.table-head { color: #6f7f9f; font-size: 11px; font-weight: 800; letter-spacing: 0.7px; }
.peer-id { color: #8cb2ff; font-weight: 750; }
.mono { font-family: monospace; }
.timeline-time { color: #647391; font-size: 11px; font-family: monospace; }
.timeline-title { font-weight: 750; }
.timeline-dot { color: #7ca8ff; font-size: 18px; }
"""


class DashboardApp:
    def __init__(self) -> None:
        import gi
        gi.require_version("Gtk", "4.0")
        from gi.repository import Gio, GLib, Gtk

        self.GLib, self.Gtk = GLib, Gtk
        self.settings = Settings()
        self.collector = SnapshotCollector(self.settings)
        self.pool = concurrent.futures.ThreadPoolExecutor(max_workers=1, thread_name_prefix="validator-poll")
        self.polling = False
        self.ledger_history: list[int] = []
        self.app = Gtk.Application(application_id=APP_ID, flags=Gio.ApplicationFlags.DEFAULT_FLAGS)
        self.app.connect("activate", self._activate)
        self.app.connect("shutdown", lambda *_: self.pool.shutdown(wait=False, cancel_futures=True))

    def run(self, argv: list[str]) -> int:
        return self.app.run(argv)

    def _label(self, text: str = "", *classes: str, xalign: float = 0) -> Any:
        label = self.Gtk.Label(label=text, xalign=xalign)
        label.set_wrap(True)
        for name in classes:
            label.add_css_class(name)
        return label

    def _activate(self, app: Any) -> None:
        Gtk = self.Gtk
        provider = Gtk.CssProvider()
        provider.load_from_data(CSS)
        Gtk.StyleContext.add_provider_for_display(
            Gtk.Widget.get_display(Gtk.Window()), provider, Gtk.STYLE_PROVIDER_PRIORITY_APPLICATION
        )

        self.window = Gtk.ApplicationWindow(application=app, title=APP_NAME)
        self.window.set_default_size(1120, 760)
        self.window.set_size_request(820, 620)

        scroll = Gtk.ScrolledWindow(hscrollbar_policy=Gtk.PolicyType.NEVER)
        shell = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=18)
        shell.add_css_class("app-shell")
        scroll.set_child(shell)
        self.window.set_child(scroll)

        shell.append(self._header())
        shell.append(self._metrics())
        shell.append(self._pipeline())

        lower = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=14, homogeneous=True)
        lower.append(self._storage())
        lower.append(self._details())
        shell.append(lower)
        shell.append(self._recovery())
        shell.append(self._network())

        self.window.present()
        self._poll()
        self.GLib.timeout_add_seconds(REFRESH_SECONDS, self._poll)

    def _header(self) -> Any:
        Gtk = self.Gtk
        row = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=14)
        titles = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=3, hexpand=True)
        titles.append(self._label("STELLAR OPERATIONS", "eyebrow"))
        titles.append(self._label("Validator Dashboard", "title"))
        self.updated = self._label("Connecting…", "muted")
        titles.append(self.updated)
        row.append(titles)
        self.health_badge = self._label("CHECKING", "badge", "badge-warn", xalign=0.5)
        self.health_badge.set_valign(Gtk.Align.CENTER)
        row.append(self.health_badge)
        return row

    def _metric_card(self, label: str) -> tuple[Any, Any, Any]:
        Gtk = self.Gtk
        card = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=6)
        card.add_css_class("card")
        title = self._label(label.upper(), "metric-label")
        value = self._label("—", "metric-value")
        note = self._label("Waiting for data", "muted")
        card.append(title); card.append(value); card.append(note)
        return card, value, note

    def _metrics(self) -> Any:
        Gtk = self.Gtk
        row = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=14, homogeneous=True)
        self.metric_widgets = {}
        for key, title in (("ledger", "Current ledger"), ("peers", "Authenticated peers"), ("export", "Export checkpoint"), ("batches", "Output batches")):
            card, value, note = self._metric_card(title)
            self.metric_widgets[key] = (value, note)
            row.append(card)
        return row

    def _pipeline_item(self, title: str, subtitle: str) -> tuple[Any, Any, Any]:
        Gtk = self.Gtk
        card = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=8, hexpand=True)
        card.add_css_class("pipeline-card")
        top = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=8)
        top.append(self._label(title, "pipeline-name"))
        badge = self._label("WAITING", "badge", "badge-warn", xalign=0.5)
        badge.set_halign(Gtk.Align.END); badge.set_hexpand(True)
        top.append(badge)
        card.append(top)
        card.append(self._label(subtitle, "muted"))
        detail = self._label("Collecting metrics…", "accent")
        card.append(detail)
        return card, badge, detail

    def _pipeline(self) -> Any:
        Gtk = self.Gtk
        section = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=10)
        section.append(self._label("Processing pipeline", "section-title"))
        row = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=10, homogeneous=True)
        self.pipeline_widgets = {}
        items = (
            ("core", "Stellar Core", "Consensus and ledger close"),
            ("exporter", "Metadata Exporter", "Native 64-ledger batch writer"),
            ("output", "RPC Dataset", "Compressed XDR batch storage"),
        )
        for key, title, subtitle in items:
            card, badge, detail = self._pipeline_item(title, subtitle)
            self.pipeline_widgets[key] = (badge, detail)
            row.append(card)
        section.append(row)
        return section

    def _disk_row(self, title: str) -> tuple[Any, Any, Any]:
        Gtk = self.Gtk
        box = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=6)
        top = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=8)
        top.append(self._label(title, "pipeline-name"))
        value = self._label("—", "muted", xalign=1)
        value.set_hexpand(True)
        top.append(value)
        bar = Gtk.ProgressBar(show_text=False)
        box.append(top); box.append(bar)
        return box, value, bar

    def _storage(self) -> Any:
        Gtk = self.Gtk
        card = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=14)
        card.add_css_class("card")
        card.append(self._label("Storage", "section-title"))
        self.disk_widgets = {}
        for key, title in (("core", "Core SSD  ·  /mnt/core"), ("rpc", "RPC disk  ·  /mnt/rpc")):
            row, value, bar = self._disk_row(title)
            self.disk_widgets[key] = (value, bar)
            card.append(row)
        self.storage_note = self._label("", "muted")
        card.append(self.storage_note)
        return card

    def _details(self) -> Any:
        Gtk = self.Gtk
        card = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=10)
        card.add_css_class("card")
        card.append(self._label("Workflow details", "section-title"))
        self.detail_labels = {}
        for key, title in (("staging", "SSD staging"), ("rpc", "Legacy RPC batches"), ("native", "Native exporter batches"), ("legacy", "Legacy Galexie container"), ("poll", "Collection cost")):
            row = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=8)
            row.append(self._label(title, "muted"))
            value = self._label("—", xalign=1)
            value.set_hexpand(True)
            row.append(value)
            card.append(row)
            self.detail_labels[key] = value
        return card

    def _network(self) -> Any:
        Gtk = self.Gtk
        card = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=14)
        card.add_css_class("card")

        heading = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=8)
        heading.append(self._label("Network & node", "section-title"))
        self.peer_badge = self._label("WAITING", "badge", "badge-warn", xalign=0.5)
        self.peer_badge.set_halign(Gtk.Align.END)
        self.peer_badge.set_hexpand(True)
        heading.append(self.peer_badge)
        card.append(heading)

        summary = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=10, homogeneous=True)
        self.network_metrics = {}
        for key, title in (
            ("node", "Node identity"),
            ("rate", "Transactions / sec"),
            ("ledger_txs", "Average tx / ledger"),
            ("pending", "Pending pool"),
        ):
            item, value, note = self._metric_card(title)
            item.remove_css_class("card")
            item.add_css_class("pipeline-card")
            self.network_metrics[key] = (value, note)
            summary.append(item)
        card.append(summary)

        self.node_summary = self._label("Collecting node details…", "muted")
        card.append(self.node_summary)
        card.append(Gtk.Separator(orientation=Gtk.Orientation.HORIZONTAL))

        self.peer_grid = Gtk.Grid(column_spacing=18, row_spacing=10)
        self.peer_grid.set_hexpand(True)
        card.append(self.peer_grid)
        self._render_peer_grid([])
        return card

    def _recovery(self) -> Any:
        Gtk = self.Gtk
        card = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=14)
        card.add_css_class("card")

        heading = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=8)
        heading.append(self._label("Core state & recovery", "section-title"))
        self.recovery_badge = self._label("WAITING", "badge", "badge-warn", xalign=0.5)
        self.recovery_badge.set_halign(Gtk.Align.END)
        self.recovery_badge.set_hexpand(True)
        heading.append(self.recovery_badge)
        card.append(heading)

        summary = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=10, homogeneous=True)
        self.recovery_metrics = {}
        for key, title in (
            ("phase", "Current phase"),
            ("mode", "Node mode"),
            ("policy", "Catchup policy"),
            ("freshness", "Ledger freshness"),
        ):
            item, value, note = self._metric_card(title)
            item.remove_css_class("card")
            item.add_css_class("pipeline-card")
            self.recovery_metrics[key] = (value, note)
            summary.append(item)
        card.append(summary)

        self.recovery_progress = Gtk.ProgressBar(show_text=True)
        self.recovery_progress.set_text("Waiting for state")
        card.append(self.recovery_progress)
        self.recovery_detail = self._label("Collecting Core status…", "muted")
        card.append(self.recovery_detail)
        self.recovery_counts = self._label("", "muted")
        card.append(self.recovery_counts)
        card.append(Gtk.Separator(orientation=Gtk.Orientation.HORIZONTAL))
        card.append(self._label("Recent recovery activity", "metric-label"))
        self.recovery_events = Gtk.Box(orientation=Gtk.Orientation.VERTICAL, spacing=9)
        card.append(self.recovery_events)
        return card

    def _render_recovery_events(self, events: list[dict[str, str]]) -> None:
        Gtk = self.Gtk
        child = self.recovery_events.get_first_child()
        while child is not None:
            following = child.get_next_sibling()
            self.recovery_events.remove(child)
            child = following
        if not events:
            self.recovery_events.append(self._label("No recovery transitions found in the Core log", "muted"))
            return
        for event in events[:8]:
            row = Gtk.Box(orientation=Gtk.Orientation.HORIZONTAL, spacing=10)
            dot = self._label("●", "timeline-dot")
            if event["kind"] == "warning":
                dot.remove_css_class("timeline-dot")
                dot.add_css_class("warn")
            elif event["kind"] == "success":
                dot.remove_css_class("timeline-dot")
                dot.add_css_class("good")
            row.append(dot)
            when = event["timestamp"].replace("T", " ")[5:19]
            row.append(self._grid_label(when, "timeline-time", width=15))
            title = self._grid_label(event["title"], "timeline-title", width=22)
            row.append(title)
            detail = self._label(event["detail"], "muted")
            detail.set_hexpand(True)
            row.append(detail)
            self.recovery_events.append(row)

    def _grid_label(self, text: str, *classes: str, width: int = 0) -> Any:
        label = self._label(text, *classes)
        if width:
            label.set_width_chars(width)
            label.set_max_width_chars(width)
        return label

    def _render_peer_grid(self, peers: list[dict[str, Any]]) -> None:
        child = self.peer_grid.get_first_child()
        while child is not None:
            following = child.get_next_sibling()
            self.peer_grid.remove(child)
            child = following

        headers = (
            ("PEER", 8), ("ADDRESS", 24), ("LINK", 9), ("LATENCY", 9),
            ("UPTIME", 10), ("CORE VERSION", 14), ("CAPACITY", 9),
        )
        for column, (title, width) in enumerate(headers):
            self.peer_grid.attach(self._grid_label(title, "table-head", width=width), column, 0, 1, 1)

        if not peers:
            empty = self._label("No authenticated peers reported", "muted")
            self.peer_grid.attach(empty, 0, 1, len(headers), 1)
            return

        for row, peer in enumerate(peers[:24], start=1):
            version = peer["version"].removeprefix("stellar-core ").split(" ", 1)[0]
            values = (
                (peer["id"], ("peer-id", "mono"), 8),
                (peer["address"], ("mono",), 24),
                (peer["direction"], ("muted",), 9),
                (f"{peer['latency_ms']} ms", (), 9),
                (_human_duration(peer["connected_seconds"]), (), 10),
                (version, ("muted",), 14),
                (str(peer["capacity"]), (), 9),
            )
            for column, (text, classes, width) in enumerate(values):
                label = self._grid_label(str(text), *classes, width=width)
                label.set_tooltip_text(str(text))
                self.peer_grid.attach(label, column, row, 1, 1)

    def _set_badge(self, label: Any, text: str, level: str) -> None:
        for name in ("badge-good", "badge-warn", "badge-bad"):
            label.remove_css_class(name)
        label.add_css_class(f"badge-{level}")
        label.set_text(text.upper())

    def _poll(self) -> bool:
        if self.polling:
            return True
        self.polling = True
        self.updated.set_text("Streaming live metrics…")
        future = self.pool.submit(self.collector.collect)
        future.add_done_callback(lambda item: self.GLib.idle_add(self._receive, item))
        return True

    def _receive(self, future: concurrent.futures.Future[dict[str, Any]]) -> bool:
        self.polling = False
        try:
            snapshot = future.result()
            self._render(snapshot)
        except Exception as exc:
            self.updated.set_text(f"Stream update failed: {exc}")
            self._set_badge(self.health_badge, "Error", "bad")
        return False

    def _render(self, data: dict[str, Any]) -> None:
        core = data["core"]
        exporter = data["exporter"]
        batches = data["batches"]
        checkpoint = data["checkpoint"]
        stamp = dt.datetime.fromtimestamp(data["timestamp"]).strftime("%I:%M:%S %p").lstrip("0")
        self.updated.set_text(f"Live node telemetry  ·  Updated {stamp}  ·  Every {REFRESH_SECONDS}s")
        self._set_badge(self.health_badge, "Healthy" if data["healthy"] else "Attention", "good" if data["healthy"] else "warn")

        ledger = core["ledger"]
        if ledger:
            self.ledger_history.append(ledger)
            self.ledger_history = self.ledger_history[-12:]
        movement = (self.ledger_history[-1] - self.ledger_history[0]) if len(self.ledger_history) > 1 else 0
        self.metric_widgets["ledger"][0].set_text(f"{ledger:,}" if ledger else "—")
        self.metric_widgets["ledger"][1].set_text(f"+{movement:,} during this session" if movement else core["state"])
        self.metric_widgets["peers"][0].set_text(str(core["peers"]))
        self.metric_widgets["peers"][1].set_text("Connected to the network" if core["peers"] else "No authenticated peers")
        last = checkpoint["last_ledger"]
        self.metric_widgets["export"][0].set_text(f"{last:,}" if last else "—")
        lag = max(ledger - last, 0) if ledger and last else 0
        self.metric_widgets["export"][1].set_text(f"{lag:,} ledgers behind Core" if last else checkpoint["error"] or "No checkpoint")
        self.metric_widgets["batches"][0].set_text(f"{batches['exporter']['count']:,}")
        self.metric_widgets["batches"][1].set_text(_human_bytes(batches["exporter"]["bytes"]))

        core_badge, core_detail = self.pipeline_widgets["core"]
        self._set_badge(core_badge, "Synced" if core["synced"] else core["state"], "good" if core["synced"] else "bad")
        core_detail.set_text(f"Ledger {ledger:,}  ·  {core['peers']} peers" if core["online"] else core["error"] or "Unavailable")
        exp_badge, exp_detail = self.pipeline_widgets["exporter"]
        self._set_badge(exp_badge, "Running" if exporter["running"] else "Stopped", "good" if exporter["running"] else "bad")
        exp_detail.set_text(f"PID {exporter['pid']}  ·  checkpoint {last:,}" if exporter["running"] else "Process not detected")
        out_badge, out_detail = self.pipeline_widgets["output"]
        output_ok = batches["exporter"]["count"] > 0 and not batches["exporter"]["error"]
        self._set_badge(out_badge, "Writing" if output_ok and exporter["running"] else "Idle", "good" if output_ok else "warn")
        out_detail.set_text(f"{batches['exporter']['count']:,} batches  ·  {_human_bytes(batches['exporter']['bytes'])}")

        for key, disk in data["disks"].items():
            value, bar = self.disk_widgets[key]
            value.set_text(f"{disk['percent']:.0f}% used  ·  {_human_bytes(disk['free'])} free" if not disk["error"] else "Unavailable")
            bar.set_fraction(min(max(disk["percent"] / 100, 0), 1))
            if disk["percent"] >= 85: bar.add_css_class("error")
            else: bar.remove_css_class("error")
        self.storage_note.set_text(f"Combined free space: {_human_bytes(data['disks']['core']['free'] + data['disks']['rpc']['free'])}")

        self.detail_labels["staging"].set_text(f"{batches['staging']['count']:,}  ·  {_human_bytes(batches['staging']['bytes'])}")
        self.detail_labels["rpc"].set_text(f"{batches['rpc']['count']:,}  ·  {_human_bytes(batches['rpc']['bytes'])}")
        self.detail_labels["native"].set_text(f"{batches['exporter']['count']:,}  ·  {_human_bytes(batches['exporter']['bytes'])}")
        legacy = data["legacy_galexie"]
        legacy_text = f"{legacy['status']}  ·  {legacy['restarts']} restarts" if legacy["found"] else "Not available"
        self.detail_labels["legacy"].set_text(legacy_text)
        self.detail_labels["poll"].set_text(f"{data['elapsed_ms']} ms / {REFRESH_SECONDS}s")

        recovery = data["recovery"]
        recovery_level = "warn" if recovery["active"] else ("good" if core["synced"] else "bad")
        self._set_badge(self.recovery_badge, recovery["phase"], recovery_level)
        self.recovery_metrics["phase"][0].set_text(recovery["phase"])
        self.recovery_metrics["phase"][1].set_text(core["state"])
        self.recovery_metrics["mode"][0].set_text(recovery["mode"])
        self.recovery_metrics["mode"][1].set_text("Does not vote" if not recovery["is_validator"] else "Participates in SCP")
        self.recovery_metrics["policy"][0].set_text(recovery["catchup_policy"])
        policy_note = "Backfill disabled" if not recovery["catchup_complete"] else "Full history retained"
        self.recovery_metrics["policy"][1].set_text(policy_note)
        ledger_age = transactions.get("ledger_age", core["ledger_age"])
        self.recovery_metrics["freshness"][0].set_text(f"{ledger_age}s")
        self.recovery_metrics["freshness"][1].set_text("Current" if ledger_age < 15 else "Lagging")
        progress = recovery["progress"]
        if progress is None:
            self.recovery_progress.set_fraction(0)
            self.recovery_progress.set_text("Waiting for progress data")
        else:
            self.recovery_progress.set_fraction(min(max(progress / 100, 0), 1))
            self.recovery_progress.set_text(f"{recovery['phase']}  ·  {progress}%")
        self.recovery_detail.set_text(recovery["detail"])
        last_finished = recovery["last_finished"].replace("T", " ")[:19] if recovery["last_finished"] else "not found in current log"
        self.recovery_counts.set_text(
            f"Catchup runs observed: {recovery['catchup_runs']}  ·  Last completion: {last_finished}  ·  "
            f"Archive matches: {recovery['archive_successes']}  ·  Fallbacks: {recovery['archive_failures']}  ·  "
            f"Bucket state: {_human_bytes(recovery['bucketlist_bytes'])} + {_human_bytes(recovery['archive_bytes'])} archive"
        )
        self._render_recovery_events(recovery["events"])

        peers = data["peers"]
        transactions = data["transactions"]
        peer_count = len(peers["authenticated"])
        self._set_badge(
            self.peer_badge,
            f"{peer_count} connected" if peers["online"] else "Unavailable",
            "good" if peer_count else "bad",
        )
        self.network_metrics["node"][0].set_text(core["node_id"])
        self.network_metrics["node"][1].set_text(f"Protocol {core['protocol']}  ·  {core['quorum_phase']}")
        self.network_metrics["rate"][0].set_text(f"{transactions['rate_1m']:.1f}")
        self.network_metrics["rate"][1].set_text(f"{transactions['rate_5m']:.1f} over 5 min")
        self.network_metrics["ledger_txs"][0].set_text(f"{transactions['average_per_ledger']:.0f}")
        self.network_metrics["ledger_txs"][1].set_text(f"{transactions['last_ledger']:,} recent maximum")
        self.network_metrics["pending"][0].set_text(f"{transactions['pending']:,}")
        self.network_metrics["pending"][1].set_text(f"{transactions['applied_total']:,} applied total")
        intersection = "quorum intersection" if core["quorum_intersection"] else "intersection unchecked"
        self.node_summary.set_text(
            f"{core['build']}  ·  {core['transitive_nodes']} transitive nodes  ·  "
            f"{core['quorum_lag_ms']} ms quorum lag  ·  {intersection}  ·  "
            f"{peers['pending']} pending links"
        )
        self._render_peer_grid(peers["authenticated"])


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true", help="print one JSON snapshot instead of opening the GUI")
    args = parser.parse_args()
    if args.once:
        print(json.dumps(collect_snapshot(), indent=2))
        return 0
    try:
        return DashboardApp().run(sys.argv)
    except (ImportError, ValueError) as exc:
        print(f"Unable to start GTK dashboard: {exc}", file=sys.stderr)
        print("Install the Ubuntu package python3-gi and GTK 4 bindings.", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
