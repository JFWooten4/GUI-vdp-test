#!/usr/bin/env bash
set -euo pipefail

app_dir="${XDG_DATA_HOME:-$HOME/.local/share}/validator-dashboard"
desktop_dir="${XDG_DATA_HOME:-$HOME/.local/share}/applications"

install -d "$app_dir" "$desktop_dir"
install -m 755 validator_dashboard.py run.sh "$app_dir/"
install -m 755 galexie_progress_dashboard.py run-galexie-progress.sh "$app_dir/"
sed "s|@APP_DIR@|$app_dir|g" validator-dashboard.desktop.in > "$desktop_dir/validator-dashboard.desktop"
sed "s|@APP_DIR@|$app_dir|g" galexie-progress.desktop.in > "$desktop_dir/galexie-progress.desktop"
chmod 644 "$desktop_dir/validator-dashboard.desktop"
chmod 644 "$desktop_dir/galexie-progress.desktop"

echo "Installed Validator Dashboard and Galexie Import Observatory. Open either from the application menu."
