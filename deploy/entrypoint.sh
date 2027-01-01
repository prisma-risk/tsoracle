#!/usr/bin/env sh
# Compute this pod's `tsoracle serve <driver>` invocation from the StatefulSet
# ordinal (HA drivers) and chart-provided env. Pod hostnames are
# "<statefulset>-<ordinal>"; node ids are 1-based (id = ordinal + 1). Peer FQDNs
# come from the headless service. POSIX sh (`/bin/sh` is dash on debian-slim — no
# `pipefail`).
set -eu

: "${DRIVER:?DRIVER must be set (file|openraft)}"
: "${TSO_PORT:=50551}"
: "${PEER_PORT:=51001}"
: "${ADMIN_PORT:=51002}"
: "${DATA_DIR:=/data}"

# Optional TLS material (chart mounts a Secret at $TLS_DIR with tls.crt/tls.key/ca.crt).
client_tls=""
peer_tls=""
if [ -n "${TLS_DIR:-}" ] && [ -f "${TLS_DIR}/tls.crt" ]; then
    client_tls="--tls-cert ${TLS_DIR}/tls.crt --tls-key ${TLS_DIR}/tls.key"
    if [ "${CLIENT_MTLS:-false}" = "true" ]; then
        client_tls="${client_tls} --tls-client-ca ${TLS_DIR}/ca.crt"
    fi
    peer_tls="--peer-tls-cert ${TLS_DIR}/tls.crt --peer-tls-key ${TLS_DIR}/tls.key --peer-tls-ca ${TLS_DIR}/ca.crt"
fi

allow_insecure_peer=""
if [ -z "${TLS_DIR:-}" ] && [ "${ALLOW_INSECURE_PEER:-false}" = "true" ]; then
    allow_insecure_peer="--allow-insecure-peer"
fi

# Server knobs common to every serve subcommand (the bin reads --log as its
# tracing filter; RUST_LOG is not consulted).
: "${WINDOW_AHEAD:=3s}"
: "${FAILOVER_ADVANCE:=1s}"
: "${LOG_LEVEL:=info}"
timestamp_lead_limit=""
if [ -n "${TIMESTAMP_LEAD_LIMIT:-}" ]; then
    timestamp_lead_limit="--timestamp-lead-limit ${TIMESTAMP_LEAD_LIMIT}"
fi
metrics=""
if [ "${NO_METRICS:-false}" = "true" ]; then
    metrics="--no-metrics"
elif [ -n "${METRICS_LISTEN:-}" ]; then
    metrics="--metrics-listen ${METRICS_LISTEN}"
fi
common="--window-ahead ${WINDOW_AHEAD} --failover-advance ${FAILOVER_ADVANCE} ${timestamp_lead_limit} --log ${LOG_LEVEL} ${metrics}"

# Refuse a paxos cluster. $1 says how the script knows that it is one.
refuse_paxos() {
    echo "$1: the paxos driver is removed. Do not change this cluster to another driver: the new timestamps can be equal to or lower than the timestamps that the paxos cluster issued. See https://github.com/prisma-risk/tsoracle/blob/main/docs/deployment.md#the-paxos-driver-is-removed" >&2
    exit 1
}

# The paxos driver kept its RocksDB directly in DATA_DIR, and CURRENT is a file of each RocksDB. The
# openraft driver uses DATA_DIR/raft and the file driver does not use RocksDB. This check finds a
# paxos release that gets another driver from a changed driver value or from the chart default.
if [ -e "${DATA_DIR}/CURRENT" ]; then
    refuse_paxos "${DATA_DIR} has the data of a paxos cluster"
fi

case "$DRIVER" in
file)
    # shellcheck disable=SC2086
    exec tsoracle serve file \
        --listen "0.0.0.0:${TSO_PORT}" \
        --state-dir "${DATA_DIR}" \
        $client_tls $common
    ;;
openraft)
    : "${REPLICAS:?REPLICAS must be set}"
    : "${STATEFULSET_NAME:?STATEFULSET_NAME must be set}"
    : "${PEER_SERVICE:?PEER_SERVICE must be set}"
    : "${POD_NAMESPACE:?POD_NAMESPACE must be set}"
    ordinal="$(hostname | sed 's/.*-//')"
    node_id=$((ordinal + 1))

    members=""
    i=0
    while [ "$i" -lt "$REPLICAS" ]; do
        id=$((i + 1))
        fqdn="${STATEFULSET_NAME}-${i}.${PEER_SERVICE}.${POD_NAMESPACE}.svc.cluster.local"
        members="${members}${members:+,}${id}=${fqdn}:${PEER_PORT}/${fqdn}:${TSO_PORT}/${fqdn}:${ADMIN_PORT}"
        i=$((i + 1))
    done

    bootstrap=""
    if [ "$node_id" -eq 1 ]; then
        bootstrap="--bootstrap --members $members"
    fi
    # shellcheck disable=SC2086
    # Loopback-only admin bind: routable bind would trip the secure-by-default
    # AdminInsecureRoutable guard (drivers/openraft/mod.rs). The kube-e2e
    # shell reaches admin via `kubectl exec POD -- ... --endpoint http://127.0.0.1:...`.
    # Operators who want a routable admin port should add admin TLS material
    # to this entrypoint and bind 0.0.0.0:${ADMIN_PORT} with mTLS.
    exec tsoracle serve openraft \
        --id "$node_id" \
        --raft-addr "0.0.0.0:${PEER_PORT}" \
        --listen "0.0.0.0:${TSO_PORT}" \
        --admin-listen "127.0.0.1:${ADMIN_PORT}" \
        --raft-dir "${DATA_DIR}/raft" \
        $peer_tls $client_tls $common $bootstrap $allow_insecure_peer
    ;;
paxos)
    refuse_paxos "DRIVER=paxos"
    ;;
*)
    echo "unknown DRIVER: $DRIVER (want file|openraft)" >&2
    exit 1
    ;;
esac
