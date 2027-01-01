#!/usr/bin/env sh
# Render-assertion smoke for the tsoracle chart: verifies each driver produces
# the right workload shapes and that invariants fire. Run by CI (PR job).
set -eu
chart="$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)"

# openraft => StatefulSet + headless svc + PDB + NetworkPolicy
out=$(helm template t "$chart" --set driver=openraft,tls.allowInsecurePeer=true)
echo "$out" | grep -q "kind: StatefulSet" || { echo "openraft: missing StatefulSet"; exit 1; }
echo "$out" | grep -q "kind: PodDisruptionBudget" || { echo "openraft: missing PDB"; exit 1; }
echo "$out" | grep -q "clusterIP: None" || { echo "openraft: missing headless Service"; exit 1; }
echo "$out" | grep -q "kind: NetworkPolicy" || { echo "openraft: missing NetworkPolicy"; exit 1; }

# file => Deployment + PVC, no StatefulSet, no headless svc, no NetworkPolicy (replicas=1 to pass the guard)
out=$(helm template t "$chart" --set driver=file,replicas=1)
echo "$out" | grep -q "kind: Deployment" || { echo "file: missing Deployment"; exit 1; }
echo "$out" | grep -q "kind: PersistentVolumeClaim" || { echo "file: missing PVC"; exit 1; }
if echo "$out" | grep -q "kind: StatefulSet"; then echo "file: must NOT have StatefulSet"; exit 1; fi
if echo "$out" | grep -q "kind: NetworkPolicy"; then echo "file: must NOT have NetworkPolicy"; exit 1; fi

# tls on => secret volume mount path present, and no allowInsecurePeer needed
helm template t "$chart" --set driver=openraft,tls.enabled=true,tls.secretName=certs | grep -q "/etc/tsoracle/tls" \
    || { echo "tls: missing mount"; exit 1; }

# invariant: file + replicas>1 must FAIL
if helm template t "$chart" --set driver=file,replicas=3 >/dev/null 2>&1; then
    echo "file+replicas guard missing"; exit 1
fi

# invariant: a driver that does not exist must FAIL and name the drivers that do
if err=$(helm template t "$chart" --set driver=etcd,tls.allowInsecurePeer=true 2>&1); then
    echo "unknown-driver guard missing"; exit 1
fi
echo "$err" | grep -q "driver must be file or openraft" || { echo "unknown driver: message must name the drivers, got: $err"; exit 1; }

# The paxos driver is removed, and another driver on the same cluster can give timestamps that are
# not above the old ones. Each refusal of paxos must say so, link the note, and not offer a driver.
assert_paxos_refusal() {
    for part in \
        "the paxos driver is removed" \
        "to another driver: the new timestamps can be equal to or lower than the timestamps that the paxos cluster issued" \
        "https://github.com/prisma-risk/tsoracle/blob/main/docs/deployment.md#the-paxos-driver-is-removed"; do
        echo "$2" | grep -qF "$part" || { echo "$1: message must have '$part', got: $2"; exit 1; }
    done
    if echo "$2" | grep -q "must be file or openraft\|want file|openraft"; then
        echo "$1: message must not offer a driver, got: $2"; exit 1
    fi
}

# invariant: the chart refuses driver=paxos with the paxos text
if err=$(helm template t "$chart" --set driver=paxos,tls.allowInsecurePeer=true 2>&1); then
    echo "paxos guard missing"; exit 1
fi
assert_paxos_refusal "chart" "$err"

# The entrypoint cases run the script with a stub `tsoracle` that prints its arguments.
entrypoint="$chart/../../entrypoint.sh"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir "$work/bin" "$work/data"
printf '#!/bin/sh\necho "started: $*"\n' >"$work/bin/tsoracle"
printf '#!/bin/sh\necho t-0\n' >"$work/bin/hostname"
chmod +x "$work/bin/tsoracle" "$work/bin/hostname"
run_entrypoint() {
    PATH="$work/bin:$PATH" DRIVER="$1" DATA_DIR="$work/data" REPLICAS=3 STATEFULSET_NAME=t \
        PEER_SERVICE=t-peer POD_NAMESPACE=default sh "$entrypoint" 2>&1
}

# control: with an empty volume the entrypoint starts openraft
out=$(run_entrypoint openraft) || { echo "entrypoint: openraft must start, got: $out"; exit 1; }
echo "$out" | grep -q "^started: serve openraft --id 1 " || { echo "entrypoint: openraft must start, got: $out"; exit 1; }

# invariant: the entrypoint refuses a driver that does not exist and names the drivers that do
if err=$(run_entrypoint etcd); then
    echo "entrypoint: unknown-driver guard missing"; exit 1
fi
echo "$err" | grep -qF "unknown DRIVER: etcd (want file|openraft)" || { echo "entrypoint: message must name the drivers, got: $err"; exit 1; }

# invariant: the entrypoint refuses DRIVER=paxos with the paxos text
if err=$(run_entrypoint paxos); then
    echo "entrypoint: paxos guard missing"; exit 1
fi
assert_paxos_refusal "entrypoint" "$err"
[ -z "$(ls -A "$work/data")" ] || { echo "entrypoint: a refused driver must not write to DATA_DIR"; exit 1; }

# invariant: the entrypoint refuses each driver on a volume that has the RocksDB of a paxos node. The
# chart cannot see this case when a values file has no driver line, because openraft is the default.
: >"$work/data/CURRENT"
for driver in openraft file; do
    if err=$(run_entrypoint "$driver"); then
        echo "entrypoint: paxos data guard missing for $driver"; exit 1
    fi
    assert_paxos_refusal "entrypoint with paxos data and driver $driver" "$err"
done
[ "$(ls -A "$work/data")" = CURRENT ] || { echo "entrypoint: a refused volume must stay as it is"; exit 1; }

# invariant: tls.enabled without secretName must FAIL
if helm template t "$chart" --set driver=openraft,tls.enabled=true >/dev/null 2>&1; then
    echo "tls-without-secret guard missing"; exit 1
fi

# invariant: HA driver with TLS off and no opt-out must FAIL (no unauthenticated peer port by default)
if helm template t "$chart" --set driver=openraft >/dev/null 2>&1; then
    echo "insecure-peer guard missing (openraft)"; exit 1
fi

# opt-out: allowInsecurePeer renders but still ships a NetworkPolicy by default
helm template t "$chart" --set driver=openraft,tls.allowInsecurePeer=true | grep -q "kind: NetworkPolicy" \
    || { echo "allowInsecurePeer: NetworkPolicy not emitted"; exit 1; }

# opt-out: allowInsecurePeer also injects ALLOW_INSECURE_PEER env (Task 6: chart -> binary pass-through)
helm template t "$chart" --set driver=openraft,tls.allowInsecurePeer=true | grep -q "ALLOW_INSECURE_PEER" \
    || { echo "allowInsecurePeer: ALLOW_INSECURE_PEER env not injected (openraft)"; exit 1; }

# TLS enabled MUST suppress ALLOW_INSECURE_PEER injection (TLS path wins; opt-out would be a no-op or mask a bad Secret)
if helm template t "$chart" --set driver=openraft,tls.enabled=true,tls.secretName=certs,tls.allowInsecurePeer=true | grep -q "ALLOW_INSECURE_PEER"; then
    echo "tls.enabled=true must suppress ALLOW_INSECURE_PEER env"; exit 1
fi

# file driver has no peer surface; ALLOW_INSECURE_PEER must never be injected
if helm template t "$chart" --set driver=file,replicas=1,tls.allowInsecurePeer=true | grep -q "ALLOW_INSECURE_PEER"; then
    echo "file driver must not inject ALLOW_INSECURE_PEER"; exit 1
fi

# networkPolicy.enabled=false suppresses the policy
if helm template t "$chart" --set driver=openraft,tls.allowInsecurePeer=true,networkPolicy.enabled=false | grep -q "kind: NetworkPolicy"; then
    echo "networkPolicy.enabled=false still emitted a NetworkPolicy"; exit 1
fi

# storageClassName must NOT be emitted as empty string (would bind the "" class)
if helm template t "$chart" --set driver=openraft,tls.allowInsecurePeer=true | grep -q 'storageClassName: ""'; then
    echo "empty storageClassName emitted"; exit 1
fi

# the timestamp lead limit reaches the binary only when it is set
for shape in "driver=openraft,tls.allowInsecurePeer=true" "driver=file,replicas=1"; do
    if helm template t "$chart" --set "$shape" | grep -q "TIMESTAMP_LEAD_LIMIT"; then
        echo "TIMESTAMP_LEAD_LIMIT env injected without a limit ($shape)"; exit 1
    fi
    helm template t "$chart" --set "$shape,server.timestampLeadLimit=5s" \
        | grep -A1 "name: TIMESTAMP_LEAD_LIMIT" | grep -q 'value: "5s"' \
        || { echo "TIMESTAMP_LEAD_LIMIT env missing ($shape)"; exit 1; }
done

echo "chart render assertions passed"
