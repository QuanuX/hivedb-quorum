#!/bin/sh
# Copyright (c) 2026 QuanuX
# SPDX-License-Identifier: AGPL-3.0-only
# Three disposable voting processes. Clients and peers listen on loopback only.
set -eu
umask 077
test "$#" -eq 1 && test -x "$1" || {
    echo 'usage: sh cluster.sh TEST_BINARY' >&2
    exit 2
}
driver=$1
case "$driver" in /*) ;; *) driver=$PWD/$driver ;; esac
command -v openssl >/dev/null
etcd=$(command -v "${ETCD_BIN:-etcd}") || { echo 'Set ETCD_BIN or install etcd' >&2; exit 2; }
command -v curl >/dev/null
root=$(mktemp -d /tmp/hivedb-quorum.XXXXXXXX)
members=
test_pid=
stop_children() {
    # The test may already have killed two members. Never signal a recycled PID.
    for pid in $test_pid $members; do
        if test "$(ps -p "$pid" -o ppid= 2>/dev/null | tr -d ' ')" = "$$"; then
            kill -KILL "$pid" 2>/dev/null || :
        fi
        wait "$pid" 2>/dev/null || :
    done
    members=
}
cleanup() {
    rc=$?
    trap - EXIT
    trap '' HUP INT TERM
    stop_children
    if test "$rc" -ne 0; then
        for log in "$root"/*.log; do
            if test -f "$log"; then tail -n 3 "$log" >&2; fi
        done
    fi
    rm -rf -- "$root"
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM
mkdir "$root/work"
# A fresh CA and short-lived credentials per cluster. The driver only sees
# the client key, and cannot select its working directory via an argument.
(
    cd "$root"
    cat > ca.cnf <<'EOF'
[req]
distinguished_name = dn
[dn]
[ca]
basicConstraints = critical,CA:TRUE
keyUsage = critical,keyCertSign,cRLSign
[node]
basicConstraints = critical,CA:FALSE
keyUsage = critical,digitalSignature,keyEncipherment
extendedKeyUsage = serverAuth,clientAuth
subjectAltName = IP:127.0.0.1
[client]
basicConstraints = critical,CA:FALSE
keyUsage = critical,digitalSignature
extendedKeyUsage = clientAuth
EOF
    openssl req -new -x509 -newkey rsa:2048 -nodes -sha256 -days 1 \
        -config ca.cnf -extensions ca -subj /CN=QuorumFixtureCA \
        -keyout ca.key -out ca.crt
    for identity in node client; do
        openssl req -new -newkey rsa:2048 -nodes -sha256 -subj "/CN=$identity" \
            -keyout "$identity.key" -out "$identity.csr"
        openssl x509 -req -in "$identity.csr" -CA ca.crt -CAkey ca.key \
            -CAcreateserial -days 1 -sha256 -extfile ca.cnf \
            -extensions "$identity" -out "$identity.crt"
    done
    cp ca.crt client.crt client.key work/
) >"$root/certs.log" 2>&1
start_member() {
    # Discard inherited ETCD_* settings, proxy variables and credentials.
    env -i PATH="$PATH" HOME="$root" "$etcd" --name "$1" \
        --data-dir "$root/$attempt-$1" --initial-cluster "$cluster" \
        --initial-cluster-token "${root##*/}-$attempt" --initial-cluster-state new \
        --listen-client-urls "$2" --advertise-client-urls "$2" \
        --listen-peer-urls "$3" --initial-advertise-peer-urls "$3" \
        --cert-file "$root/node.crt" --key-file "$root/node.key" \
        --client-cert-auth --trusted-ca-file "$root/ca.crt" \
        --peer-cert-file "$root/node.crt" --peer-key-file "$root/node.key" \
        --peer-client-cert-auth --peer-trusted-ca-file "$root/ca.crt" \
        --log-level warn >"$root/$1.log" 2>&1 &
    last_pid=$!
    members="$members $last_pid"
}
healthy() {
    curl -q --noproxy '*' --max-time 1 --proto '=https' --cacert "$root/ca.crt" \
        --cert "$root/client.crt" --key "$root/client.key" -fs "$1/health" |
        grep -Eq '"health"[[:space:]]*:[[:space:]]*"true"'
}
ready() {
    n=0
    while test "$n" -lt 60; do
        for pid in $members; do kill -0 "$pid" 2>/dev/null || return 1; done
        if test -f "$root/$attempt-one/member/snap/db" &&
           test -f "$root/$attempt-two/member/snap/db" &&
           test -f "$root/$attempt-three/member/snap/db" &&
           healthy "$c1" && healthy "$c2" && healthy "$c3"; then
            return 0
        fi
        n=$((n + 1))
        sleep 0.1
    done
    return 1
}
for attempt in 1 2 3; do
    # Choose six adjacent ports below the usual ephemeral range. Retry bind
    # collisions with fresh directories and a new cluster identity.
    random=$(od -An -N2 -tu2 /dev/urandom)
    base=$((20000 + (random % 2000) * 6))
    addr=https://127.0.0.1
    c1=$addr:$base c2=$addr:$((base + 1)) c3=$addr:$((base + 2))
    p1=$addr:$((base + 3)) p2=$addr:$((base + 4)) p3=$addr:$((base + 5))
    cluster="one=$p1,two=$p2,three=$p3"
    start_member one "$c1" "$p1"
    pid1=$last_pid
    start_member two "$c2" "$p2"
    pid2=$last_pid
    start_member three "$c3" "$p3"
    pid3=$last_pid
    if ready; then
        (
            cd "$root/work"
            export HIVEDB_QUORUM_LAB="$(pwd -P):$pid1:$pid2:$pid3"
            exec "$driver" "$c1" "$c2" "$c3" "$pid1" "$pid2" "$pid3"
        ) &
        test_pid=$!
        rc=0
        wait "$test_pid" || rc=$?
        test_pid=
        exit "$rc"
    fi
    stop_children
    grep -qi 'address already in use' "$root"/*.log || break
done
echo 'Three-member etcd cluster failed readiness' >&2
exit 1
