#!/usr/bin/env bash
# Installs the example with bootstrap.sh in a new k3s cluster in Docker and tests it there.
# Slack, Claude and the git server are fakes. Your own clusters are never touched.
#   smoke/run.sh [--keep]   --keep leaves the cluster running, and the next run reuses it
set -euo pipefail
cd "$(dirname "$0")"
root=$(cd ../../.. && pwd) k3s=slack-agent-smoke
work=$(mktemp -d); export KUBECONFIG="$work/kubeconfig"
finish() {
  code=$?
  [ $code = 0 ] || { kubectl get pods -A; kubectl -n slack-agent logs -l app=worker --tail=30 --prefix; kubectl -n slack-agent logs -l app=gateway --tail=10; } 2>&1 || true
  rm -rf "$work"
  [ "${1:-}" = --keep ] || docker rm -fv "$k3s" >/dev/null
  exit $code
}
trap 'finish "${1:-}"' EXIT

docker inspect "$k3s" >/dev/null 2>&1 || docker run -d --name "$k3s" --privileged --tmpfs /run --tmpfs /var/run \
  -p 127.0.0.1::6443 rancher/k3s:v1.31.5-k3s1 server --disable traefik,metrics-server,servicelb \
  --kubelet-arg=image-gc-high-threshold=100 --kubelet-arg=image-gc-low-threshold=99 \
  '--kubelet-arg=eviction-hard=nodefs.available<1%,imagefs.available<1%' --tls-san 127.0.0.1 >/dev/null
docker build -q -t slack-coding-agent:smoke -f "$root/examples/slack-coding-agent/Dockerfile" "$root" >/dev/null & app=$!
docker build -q -t slack-agent-smoke-sandbox:dev --target sandbox -f Dockerfile "$root" >/dev/null
docker build -q -t slack-agent-smoke-fakes:dev --target fakes -f Dockerfile "$root" >/dev/null
wait $app
for image in postgres:17-alpine busybox:1.37; do
  docker image inspect "$image" >/dev/null 2>&1 || docker pull -q "$image" >/dev/null
done
commit=$(docker run --rm slack-agent-smoke-sandbox:dev git rev-parse HEAD)

port=$(docker port "$k3s" 6443/tcp | head -1 | sed 's/.*://')
for _ in $(seq 90); do
  docker exec "$k3s" cat /etc/rancher/k3s/k3s.yaml 2>/dev/null \
    | sed "s#https://127.0.0.1:6443#https://127.0.0.1:$port#" > "$KUBECONFIG" || true
  [ -s "$KUBECONFIG" ] && kubectl get serviceaccount default >/dev/null 2>&1 && break
  sleep 1
done
docker save slack-coding-agent:smoke slack-agent-smoke-sandbox:dev slack-agent-smoke-fakes:dev \
  postgres:17-alpine busybox:1.37 | docker exec -i "$k3s" ctr -n k8s.io images import - >/dev/null

# A cluster that is used again starts from nothing.
kubectl delete pods --all -n slack-agent --force --grace-period=0 >/dev/null 2>&1 || true
kubectl delete namespace slack-agent slack-agent-sandboxes --ignore-not-found >/dev/null

git_url=git://fakes.slack-agent.svc
cat > k8s/repositories.json <<J
[
  { "name": "api", "description": "Adds numbers. Test with: sh test.sh", "url": "$git_url/api.git",
    "image": "slack-agent-smoke-sandbox:dev", "commit": "$commit" },
  { "name": "client", "description": "Calls the api", "url": "$git_url/client.git",
    "image": "slack-agent-smoke-sandbox:dev", "mirror": "/shared/client.git" }
]
J
printf '%s\n' SLACK_APP_TOKEN=xapp-smoke SLACK_BOT_TOKEN=xoxb-smoke ANTHROPIC_API_KEY=smoke GITHUB_TOKEN= > "$work/env"
../bootstrap.sh --yes --context default --image slack-coding-agent:smoke --overlay smoke/k8s --env-file "$work/env"
K3S_CONTAINER="$k3s" bun run.ts
