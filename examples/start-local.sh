#!/usr/bin/env bash
# Run two three-voter cells on loopback. Ctrl+C stops all six processes.
set -eu
umask 077

if [[ $# -gt 1 || ${1:-} == --help ]]; then
    echo "Usage: $0 [new-or-previously-generated-state-directory]"
    exit "$(( $# > 1 ))"
fi
root=$(cd "$(dirname "$0")/.." && pwd)
state=${1:-"$root/tmp/guardian-local"}
binary=${GUARDIAN_BIN:-"$root/target/debug/guardian"}
children=()

die() { echo "$*" >&2; exit 1; }

cell() {
    if (( $1 < 3 )); then echo west; else echo east; fi
}

bootstrap() {
    openssl rand -hex 32 > "$state/admin.token"
    openssl rand -hex 32 > "$state/discovery.token"
    local admin discovery i j
    admin=$(<"$state/admin.token")
    discovery=$(<"$state/discovery.token")
    for i in 0 1 2 3 4 5; do
        {
            printf "id = 'g%s'\ncell = '%s'\n" "$i" "$(cell "$i")"
            printf "listen = '127.0.0.1:%s'\n" "$((17300 + i))"
            printf "resp_listen = '127.0.0.1:%s'\n" "$((26379 + i))"
            printf "coordinator = 'g0'\ncluster_token = '%s'\ndiscovery_token = '%s'\n" \
                "$admin" "$discovery"
            for j in 0 1 2 3 4 5; do
                printf "\n[peers.g%s]\ncell = '%s'\naddr = '127.0.0.1:%s'\n" \
                    "$j" "$(cell "$j")" "$((17300 + j))"
            done
            printf "\n[shared.settings]\nquorum = 2\ncapacity = 100\ndown_after_ms = 5000\n"
        } > "$state/g$i.toml"
    done
    echo "guardian-local-v1" > "$state/.complete"
}

stop_children() {
    trap - EXIT
    trap '' INT TERM HUP
    set +u  # Bash 3 treats an empty array as unset.
    local pid round alive
    for pid in "${children[@]}"; do kill -INT "$pid" 2>/dev/null || true; done
    for round in 1 2 3 4 5; do
        alive=0
        for pid in "${children[@]}"; do
            if kill -0 "$pid" 2>/dev/null; then alive=1; fi
        done
        if (( !alive )); then break; fi
        sleep 0.2
    done
    for pid in "${children[@]}"; do
        kill -TERM "$pid" 2>/dev/null || true
        wait "$pid" 2>/dev/null || true
    done
}

mkdir -p "$(dirname "$state")"
if mkdir "$state" 2>/dev/null; then
    bootstrap
elif [[ ! -f "$state/.complete" || $(<"$state/.complete") != guardian-local-v1 ]]; then
    die "Refusing to initialize existing directory $state. Choose a new state directory."
fi
for filename in admin.token discovery.token g{0..5}.toml; do
    [[ -s "$state/$filename" ]] || die "Incomplete deployment: missing $state/$filename"
done
if [[ -z ${GUARDIAN_BIN:-} ]]; then
    cargo build --locked --manifest-path "$root/Cargo.toml" --target-dir "$root/target"
fi
[[ -x "$binary" ]] || die "Guardian binary is not executable: $binary"

trap stop_children EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP
for i in 0 1 2 3 4 5; do
    "$binary" --config "$state/g$i.toml" >> "$state/g$i.log" 2>&1 &
    children+=("$!")
done
echo "Starting Guardians on HTTP ports 17300–17305 and RESP2 ports 26379–26384."
echo "Config, credentials and logs are in $state. Press Ctrl+C to stop."
while true; do
    for i in 0 1 2 3 4 5; do
        kill -0 "${children[$i]}" 2>/dev/null || die "Guardian g$i stopped; see $state/g$i.log"
    done
    sleep 1
done
