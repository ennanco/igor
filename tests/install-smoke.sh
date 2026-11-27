#!/usr/bin/env bash
set -euo pipefail

# Exercise an installed binary without touching the user's Igor state or services.
binary=$(command -v "${1:-igor}")
scratch=$(mktemp -d "${TMPDIR:-/tmp}/igor-install-smoke.XXXXXX")
worker_pid=
supervisor_pid=

cleanup() {
    local status=$?
    trap - EXIT
    for pid in "$supervisor_pid" "$worker_pid"; do
        if [[ -n "$pid" ]]; then
            kill "$pid" 2>/dev/null || true
            wait "$pid" 2>/dev/null || true
        fi
    done
    if [[ "$status" == 0 ]]; then
        rm -rf -- "$scratch"
    else
        printf 'Installation smoke test failed; evidence preserved in %s\n' "$scratch" >&2
    fi
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

export HOME="$scratch/home"
export XDG_CONFIG_HOME="$scratch/config"
export XDG_STATE_HOME="$scratch/state"
export XDG_DATA_HOME="$scratch/data"
export XDG_CACHE_HOME="$scratch/cache"
export XDG_RUNTIME_DIR="$scratch/run"
export GIT_CONFIG_NOSYSTEM=1
export GIT_CONFIG_GLOBAL=/dev/null
unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_OBJECT_DIRECTORY \
    GIT_ALTERNATE_OBJECT_DIRECTORIES GIT_CONFIG_COUNT GIT_CONFIG_PARAMETERS
unset IGOR_CONFIG IGOR_PROJECT IGOR_STATE_DIR IGOR_RUNTIME_DIR IGOR_DATABASE \
    IGOR_LOG_DIR IGOR_WORKTREE_DIR IGOR_REPORT_DIR
mkdir -p "$HOME" "$XDG_RUNTIME_DIR" "$scratch/project"
chmod 700 "$XDG_RUNTIME_DIR"

igor() {
    timeout 45s "$binary" --project "$scratch/project" "$@"
}

"$binary" --version
git init -q --template= "$scratch/project"
igor init "$scratch/project"
printf '%s\n' 'schema_version = 1' '[resources]' 'mode = "shared"' \
    'cpu_threads = 1' 'memory = 67108864' 'timeout = 30' 'gpu_count = 0' \
    > "$scratch/project/.igor/project.toml"
git -C "$scratch/project" add .igor
git -C "$scratch/project" -c user.name='Igor installation smoke' \
    -c user.email='igor-smoke@example.invalid' -c commit.gpgSign=false \
    commit -qm 'Configure disposable CPU-only project'
igor config check

"$binary" --project "$scratch/project" worker > "$scratch/worker.log" 2>&1 &
worker_pid=$!
ready=false
for ((attempt = 0; attempt < 100; attempt++)); do
    if igor project list --json > "$scratch/projects.json" 2> "$scratch/worker-readiness.err"; then
        ready=true
        break
    fi
    kill -0 "$worker_pid"
    sleep 0.1
done
[[ "$ready" == true ]]
igor project add "$scratch/project"
submission=$(igor submit --name installation-smoke -- /bin/sh -c 'printf "igor-install-ok\n"')
read -r label job_id _ <<< "$submission"
[[ "$label" == submitted && -n "$job_id" ]]
igor wait "$job_id"
logs=$(igor logs "$job_id")
[[ "$logs" == *igor-install-ok* ]]
igor events "$job_id" > "$scratch/events.txt"

"$binary" --project "$scratch/project" supervisor > "$scratch/supervisor.log" 2>&1 &
supervisor_pid=$!
ready=false
for ((attempt = 0; attempt < 100; attempt++)); do
    if igor daemon health > "$scratch/health.txt" 2> "$scratch/supervisor-readiness.err"; then
        ready=true
        break
    fi
    kill -0 "$supervisor_pid"
    sleep 0.1
done
[[ "$ready" == true ]]
igor db check
printf 'Installed binary smoke test passed (worker-only job, logs, supervisor health, database).\n'
