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

# invariant: a driver that does not exist must FAIL and name the drivers that do. paxos was a
# driver, so old values files can still ask for it.
if err=$(helm template t "$chart" --set driver=paxos,tls.allowInsecurePeer=true 2>&1); then
    echo "unknown-driver guard missing"; exit 1
fi
echo "$err" | grep -q "driver must be file or openraft" || { echo "unknown driver: message must name the drivers, got: $err"; exit 1; }

# invariant: the image entrypoint refuses the same driver in the same way
if err=$(DRIVER=paxos sh "$chart/../../entrypoint.sh" 2>&1); then
    echo "entrypoint: unknown-driver guard missing"; exit 1
fi
echo "$err" | grep -q "unknown DRIVER: paxos (want file|openraft)" || { echo "entrypoint: message must name the drivers, got: $err"; exit 1; }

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

echo "chart render assertions passed"
