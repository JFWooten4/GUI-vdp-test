# Validator Dashboard

A low-overhead native desktop dashboard for a local Stellar validator and its
LedgerCloseMeta processing workflow. It replaces the five-second `watch` command
with a readable view of Core sync, peer connections, transaction activity,
node/quorum status, exporter progress, batch storage, container state, and disk
capacity.

The recovery observer makes Core's lifecycle visible: boot/join/catchup/synced
state, checkpoint and bucket download stages, state reconstruction progress,
buffered-ledger replay, history-archive fallback, and recent catchup completion.
It also reads the local configuration to distinguish observation from validator
mode and recent catchup from complete-history backfill.

The companion **Galexie Import Observatory** focuses on the running full-history
job. It shows exact ledger progress, live replay velocity and ETA, checkpoint and
64-ledger file counts, archive traffic, Captive Core peers, RAM/swap, container
CPU and I/O, and both archive-disk and SSD-scratch capacity. It is read-only and
does not start, stop, or reconfigure the import.

![GTK 4](https://img.shields.io/badge/GTK-4-4a86cf)
![Python](https://img.shields.io/badge/Python-3.10%2B-3776ab)

## Why it stays lightweight

- Native GTK 4 widgets; no Electron, browser, or web server.
- Python standard library plus Ubuntu's existing GTK bindings.
- One background polling thread, sleeping between five-second refreshes.
- Disk and batch-tree scans are cached for 30 seconds; live Core state stays fresh.
- No database, telemetry, animation loop, or resident helper service.
- Streaming starts automatically; there are no manual refresh controls.

## Run

On Ubuntu, GTK 4 and PyGObject are normally already present:

```bash
./run.sh
./run-galexie-progress.sh
```

For a terminal-friendly diagnostic snapshot:

```bash
./run.sh --once
./run-galexie-progress.sh --once
```

To add the dashboard to the desktop application menu:

```bash
./install.sh
```

If the GTK binding is missing, install it with:

```bash
sudo apt install python3-gi gir1.2-gtk-4.0
```

## Default data sources

| Metric | Source |
| --- | --- |
| Core state, ledger, peers | `http://127.0.0.1:11626/info` |
| Peer address, latency, uptime, version | `http://127.0.0.1:11626/peers` |
| Transaction rate, queue, totals | `http://127.0.0.1:11626/metrics` |
| Catchup, reconstruction, fallback timeline | `/mnt/core/stellar/logs/stellar-core.log` |
| Observation and backfill policy | `/mnt/core/stellar/config/stellar-core.cfg` |
| Native exporter | `/proc` match for `stellar-core-metadata-exporter` |
| Native batches/checkpoint | `/mnt/rpc/stellar-processing/galexie-main-core` |
| Legacy RPC batches | `/mnt/rpc/stellar-processing/galexie` |
| SSD staging batches | `/mnt/core/stellar/galexie-staging/galexie` |
| Legacy Galexie state | Docker container `stellar-galexie` |
| Disk capacity | `/mnt/core` and `/mnt/rpc` |

Every setting can be overridden without editing the source:

```bash
VALIDATOR_CORE_URL=http://127.0.0.1:11626/info \
VALIDATOR_EXPORTER_DIR=/mnt/rpc/stellar-processing/galexie-main-core \
./run.sh
```

Available variables are `VALIDATOR_CORE_URL`, `VALIDATOR_GALEXIE_CONTAINER`,
`VALIDATOR_STAGING_DIR`, `VALIDATOR_RPC_DIR`, `VALIDATOR_EXPORTER_DIR`,
`VALIDATOR_CORE_DISK`, `VALIDATOR_RPC_DISK`, and
`VALIDATOR_EXPORTER_PROCESS`, `VALIDATOR_CORE_LOG`, and
`VALIDATOR_CORE_CONFIG`.

## Tests

```bash
python3 -m unittest -v
python3 -m py_compile validator_dashboard.py
```
