#!/usr/bin/env bash
set -Eeuo pipefail

PROJECT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
COMPOSE_FILE="$PROJECT_DIR/airflow/docker-compose.yaml"
RUNTIME_DIR="${XDG_RUNTIME_DIR:-${TMPDIR:-/tmp}}/dataforge-${UID}"
APP_URL="http://127.0.0.1:8501"
APP_PROFILE="$RUNTIME_DIR/browser-profile"
APP_PID_FILE="$RUNTIME_DIR/streamlit.pid"
SERVICE_STATE="$RUNTIME_DIR/started-services"
LOCK_FILE="$RUNTIME_DIR/launcher.lock"

notify_user() {
    if command -v zenity >/dev/null 2>&1; then
        zenity --error --title="DataForge shutdown" --text="$1" 2>/dev/null || true
    elif command -v notify-send >/dev/null 2>&1; then
        notify-send --urgency=critical "DataForge shutdown" "$1" 2>/dev/null || true
    fi
}

mkdir -p "$RUNTIME_DIR" || {
    notify_user "Cannot create the DataForge runtime directory at $RUNTIME_DIR."
    exit 1
}

# Serialize shutdown with startup so a pending `compose up` cannot race with
# this stop action and bring services back after they were stopped.
exec 9>"$LOCK_FILE"
flock 9

if [[ -f "$APP_PID_FILE" ]]; then
    read -r app_pid < "$APP_PID_FILE" || app_pid=""
    if [[ "$app_pid" =~ ^[0-9]+$ ]] && kill -0 "$app_pid" 2>/dev/null; then
        # Check the command before signalling a potentially stale PID.
        if [[ "$(ps -p "$app_pid" -o args= 2>/dev/null || true)" == *"streamlit_app/app.py"* ]]; then
            kill "$app_pid" 2>/dev/null || true
        fi
    fi
    rm -f "$APP_PID_FILE"
fi

# Close only the Chromium main process using DataForge's private app profile.
# Child renderer and utility processes exit with it; the user's browser profile
# and any regular browser windows remain untouched.
if [[ -d "$APP_PROFILE" ]] && command -v pgrep >/dev/null 2>&1; then
    while read -r pid; do
        [[ -r "/proc/$pid/cmdline" ]] || continue
        browser_exe="$(readlink -f "/proc/$pid/exe" 2>/dev/null || true)"
        [[ "$browser_exe" == */brave || "$browser_exe" == */chromium || "$browser_exe" == */chrome || "$browser_exe" == */msedge ]] || continue
        browser_args="$(tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null || true)"
        if [[ "$browser_args" == *"--user-data-dir=$APP_PROFILE"* &&
              "$browser_args" == *"--app=$APP_URL"* && "$browser_args" != *"--type="* ]]; then
            kill "$pid" 2>/dev/null || true
        fi
    done < <(pgrep -f -- "$APP_PROFILE" 2>/dev/null || true)
fi

if [[ -s "$SERVICE_STATE" ]]; then
    if ! docker info >/dev/null 2>&1; then
        notify_user "Docker is unavailable. The DataForge dashboard was stopped, but its Compose services could not be stopped."
        exit 1
    fi
    mapfile -t started_services < "$SERVICE_STATE"
    if ! docker compose --project-directory "$PROJECT_DIR/airflow" \
        -f "$COMPOSE_FILE" \
        -f "$PROJECT_DIR/docs/airflow-compose.override.example.yml" \
        stop "${started_services[@]}" > "$RUNTIME_DIR/compose-stop.log" 2>&1; then
        detail="$(tail -n 14 "$RUNTIME_DIR/compose-stop.log" 2>/dev/null || true)"
        notify_user "$(printf 'Some DataForge services could not be stopped. Check %s/compose-stop.log.\n\n%s' "$RUNTIME_DIR" "$detail")"
        exit 1
    fi
    rm -f "$SERVICE_STATE"
fi

if command -v notify-send >/dev/null 2>&1; then
    notify-send "DataForge stopped" "The dashboard and services started by DataForge have stopped. Persistent data was kept." 2>/dev/null || true
fi
