#!/usr/bin/env bash
set -euo pipefail

app_dir="${XDG_DATA_HOME:-$HOME/.local/share}/validator-dashboard"
desktop_dir="${XDG_DATA_HOME:-$HOME/.local/share}/applications"

install -d "$app_dir" "$desktop_dir"
install -m 755 validator_dashboard.py run.sh "$app_dir/"
sed "s|@APP_DIR@|$app_dir|g" validator-dashboard.desktop.in > "$desktop_dir/validator-dashboard.desktop"
chmod 644 "$desktop_dir/validator-dashboard.desktop"

echo "Installed Validator Dashboard. Open it from the application menu."
