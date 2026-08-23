#!/usr/bin/env bash
# ─── Freebuff Gateway Session Guardian ────────────────────────────
# Protects the main gateway session from:
#   - Outside activity taking over the session
#   - Process crashes (auto-restart)
#   - Multiple instances (PID lock)
#
# Usage:
#   ./scripts/guardian.sh start    — Start guardian (default)
#   ./scripts/guardian.sh stop     — Stop gateway gracefully
#   ./scripts/guardian.sh status   — Show PID and health status
#   ./scripts/guardian.sh restart  — Restart gateway
#   ./scripts/guardian.sh sandbox  — Start in sandbox mode (isolated)
#
# The guardian ensures only ONE session runs at a time. If a new
# instance tries to start, it will be rejected unless the current
# session is stopped first.
# ──────────────────────────────────────────────────────────────────

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
LOCK_FILE="${FREEBUFF_LOCK_PATH:-/tmp/freebuff-gateway.lock}"
LOG_DIR="${FREEBUFF_LOG_DIR:-$PROJECT_DIR/logs}"
GATEWAY_BIN="${FREEBUFF_BINARY:-$PROJECT_DIR/bin/freebuff-gateway}"
HEALTH_URL="${FREEBUFF_HEALTH_URL:-http://localhost:30080/healthz}"
GUARDIAN_PID_FILE="$LOG_DIR/guardian.pid"
MAX_RESTARTS=50
RESTART_DELAY=3
HEALTH_TIMEOUT=10

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
CYAN='\033[0;36m'
NC='\033[0m'

log() { echo -e "${CYAN}[$(date '+%H:%M:%S')]${NC} $*"; }
warn() { echo -e "${YELLOW}[$(date '+%H:%M:%S')] ⚠ $*${NC}"; }
err() { echo -e "${RED}[$(date '+%H:%M:%S')] ✖ $*${NC}"; }
ok() { echo -e "${GREEN}[$(date '+%H:%M:%S')] ✔ $*${NC}"; }

mkdir -p "$LOG_DIR"

# ─── PID Lock (prevents multiple instances) ────────────────────────
acquire_lock() {
    if [ -f "$LOCK_FILE" ]; then
        local old_pid
        old_pid=$(cat "$LOCK_FILE" 2>/dev/null || echo "")
        if [ -n "$old_pid" ] && kill -0 "$old_pid" 2>/dev/null; then
            err "Gateway already running (PID $old_pid)"
            err "Use '$0 stop' first, or check: ps -p $old_pid"
            exit 1
        else
            warn "Removing stale lock file (old PID $old_pid is dead)"
            rm -f "$LOCK_FILE"
        fi
    fi
    echo $$ > "$LOCK_FILE"
    log "Session lock acquired (PID $$)"
}

release_lock() {
    rm -f "$LOCK_FILE"
    log "Session lock released"
}

# ─── Health Check ──────────────────────────────────────────────────
check_health() {
    local http_code
    http_code=$(curl -s -o /dev/null -w "%{http_code}" --max-time "$HEALTH_TIMEOUT" "$HEALTH_URL" 2>/dev/null || echo "000")
    [ "$http_code" = "200" ]
}

wait_for_healthy() {
    local max_wait=30
    local waited=0
    log "Waiting for gateway to become healthy..."
    while [ $waited -lt $max_wait ]; do
        if check_health; then
            ok "Gateway is healthy"
            return 0
        fi
        sleep 1
        waited=$((waited + 1))
    done
    err "Gateway failed to become healthy within ${max_wait}s"
    return 1
}

# ─── Start ─────────────────────────────────────────────────────────
do_start() {
    # Guardian does NOT acquire the lock — the gateway binary handles that
    # via sessionshield internally. Guardian only monitors and restarts.
    echo $$ > "$GUARDIAN_PID_FILE"

    log "╔══════════════════════════════════════════════════╗"
    log "║  Freebuff Gateway Session Guardian               ║"
    log "║  Auto-restart + health monitoring                ║"
    log "╚══════════════════════════════════════════════════╝"

    local restart_count=0
    trap 'log "Guardian shutting down..."; rm -f "$GUARDIAN_PID_FILE"; exit 0' SIGTERM SIGINT

    while [ $restart_count -lt $MAX_RESTARTS ]; do
        log "Starting gateway (attempt $((restart_count + 1))/$MAX_RESTARTS)..."

        # Start gateway in background
        "$GATEWAY_BIN" &
        local gw_pid=$!

        # Monitor gateway
        local running=true
        while $running; do
            if ! kill -0 "$gw_pid" 2>/dev/null; then
                warn "Gateway process $gw_pid died"
                running=false
                break
            fi

            # Periodic health check
            if ! check_health; then
                warn "Health check failed, gateway may be unhealthy"
                # Give it 5 more seconds before declaring dead
                sleep 5
                if ! kill -0 "$gw_pid" 2>/dev/null; then
                    running=false
                    break
                fi
            fi

            sleep 5
        done

        restart_count=$((restart_count + 1))
        if [ $restart_count -lt $MAX_RESTARTS ]; then
            warn "Gateway crashed, restarting in ${RESTART_DELAY}s... (restart $restart_count/$MAX_RESTARTS)"
            sleep $RESTART_DELAY
        fi
    done

    err "Exceeded max restarts ($MAX_RESTARTS)"
    rm -f "$GUARDIAN_PID_FILE"
    exit 1
}

# ─── Stop ──────────────────────────────────────────────────────────
do_stop() {
    if [ ! -f "$LOCK_FILE" ]; then
        warn "No lock file found — gateway may not be running"
        return 0
    fi

    local pid
    pid=$(cat "$LOCK_FILE")
    if kill -0 "$pid" 2>/dev/null; then
        log "Stopping gateway (PID $pid)..."
        kill -TERM "$pid"
        
        # Wait up to 15s for graceful shutdown
        local waited=0
        while [ $waited -lt 15 ] && kill -0 "$pid" 2>/dev/null; do
            sleep 1
            waited=$((waited + 1))
        done

        if kill -0 "$pid" 2>/dev/null; then
            warn "Force killing gateway..."
            kill -9 "$pid" 2>/dev/null || true
        fi

        ok "Gateway stopped"
    else
        warn "PID $pid not running"
    fi

    # Also stop guardian
    if [ -f "$GUARDIAN_PID_FILE" ]; then
        local gpid
        gpid=$(cat "$GUARDIAN_PID_FILE")
        if kill -0 "$gpid" 2>/dev/null; then
            kill -TERM "$gpid" 2>/dev/null || true
        fi
        rm -f "$GUARDIAN_PID_FILE"
    fi

    # Don't release lock — gateway's own sessionshield handles that
    rm -f "$LOCK_FILE"
}

# ─── Status ────────────────────────────────────────────────────────
do_status() {
    echo "═══════════════════════════════════════════════════"
    echo "  Freebuff Gateway Session Status"
    echo "═══════════════════════════════════════════════════"

    if [ -f "$LOCK_FILE" ]; then
        local pid
        pid=$(cat "$LOCK_FILE")
        if kill -0 "$pid" 2>/dev/null; then
            ok "Session LOCKED (PID $pid) — protected from takeover"
            echo "  Lock file: $LOCK_FILE"
            
            # Show process info
            ps -p "$pid" -o pid,ppid,pcpu,pmem,rss,etime,comm --no-headers 2>/dev/null | while read -r line; do
                echo "  Process: $line"
            done
        else
            warn "Lock file exists but PID $pid is dead (stale lock)"
        fi
    else
        warn "No session lock — gateway not running or unprotected"
    fi

    echo ""
    if check_health; then
        ok "Health: healthy ($HEALTH_URL)"
    else
        warn "Health: unhealthy or unreachable"
    fi

    # Guardian status
    if [ -f "$GUARDIAN_PID_FILE" ]; then
        local gpid
        gpid=$(cat "$GUARDIAN_PID_FILE")
        if kill -0 "$gpid" 2>/dev/null; then
            ok "Guardian: running (PID $gpid)"
        else
            warn "Guardian PID file exists but process dead"
        fi
    fi

    echo "═══════════════════════════════════════════════════"
}

# ─── Sandbox mode ──────────────────────────────────────────────────
do_sandbox() {
    log "Starting in SANDBOX mode (isolated session)"
    log "This instance will NOT affect the main gateway"
    
    # Use a unique lock path for sandbox
    FREEBUFF_LOCK_PATH="/tmp/freebuff-gateway-sandbox-$(date +%s).lock"
    export FREEBUFF_LOCK_PATH
    
    do_start
}

# ─── Main ──────────────────────────────────────────────────────────
case "${1:-start}" in
    start)   do_start ;;
    stop)    do_stop ;;
    status)  do_status ;;
    restart) do_stop; sleep 2; do_start ;;
    sandbox) do_sandbox ;;
    *)
        echo "Usage: $0 {start|stop|status|restart|sandbox}"
        echo ""
        echo "Commands:"
        echo "  start    Start guardian (default) — protects main session"
        echo "  stop     Stop gateway gracefully"
        echo "  status   Show PID, health, and lock status"
        echo "  restart  Restart gateway"
        echo "  sandbox  Start isolated sandbox session"
        exit 1
        ;;
esac
