#!/usr/bin/env bash
# Installs or updates the agent in the cluster of a kubectl context.
#
#   ./bootstrap.sh --image IMAGE --env-file FILE [--overlay DIR] [--context NAME] [--yes]
#
# FILE has KEY=value lines: SLACK_APP_TOKEN, SLACK_BOT_TOKEN, the secrets that agent.json
# names (ANTHROPIC_API_KEY by default), GITHUB_TOKEN for pull requests, and DATABASE_URL
# unless the overlay brings its own Postgres.
set -euo pipefail
cd "$(dirname "$0")"
image='' env_file='' overlay=k8s/example context='' yes=''
while [ $# -gt 0 ]; do
  case "$1" in
    --image) image=$2; shift 2 ;;
    --env-file) env_file=$2; shift 2 ;;
    --overlay) overlay=$2; shift 2 ;;
    --context) context=$2; shift 2 ;;
    --yes) yes=1; shift ;;
    *) sed -n '2,8p' "$0"; exit 2 ;;
  esac
done
[ -n "$image" ] && [ -f "$env_file" ] || { sed -n '2,8p' "$0"; exit 2; }
[ -z "$yes" ] || [ -n "$context" ] || { echo "--yes needs --context, so that the cluster is no accident."; exit 2; }
context=${context:-$(kubectl config current-context)}
kube() { kubectl --context "$context" "$@"; }

work=$(mktemp -d); trap 'rm -rf "$work"' EXIT
umask 077
kubectl kustomize "$overlay" | sed -E "s#image: slack-agent\$#image: $image#" > "$work/all.yaml"

echo "Cluster:  $context ($(kube config view --minify -o jsonpath='{.clusters[0].cluster.server}'))"
echo "Image:    $image"
echo "Installs: $overlay into the namespaces slack-agent and slack-agent-sandboxes"
if [ -z "$yes" ]; then
  read -r -p "Continue? [y/N] " answer
  [ "$answer" = y ] || { echo "Nothing was changed."; exit 1; }
fi

# Values go through files, so that they show up in no process list.
secrets="$work/secrets" keys="$work/keys"; mkdir "$secrets" "$keys"
value() { sed -n "s/^$1=//p" "$env_file" | tail -1 | tr -d '\r\n'; }
for key in SLACK_APP_TOKEN SLACK_BOT_TOKEN GITHUB_TOKEN DATABASE_URL; do
  value "$key" > "$secrets/$key"
done
for key in $(sed -nE 's/^([A-Z][A-Z0-9_]*)=.*/\1/p' "$env_file" | sort -u); do
  [ -e "$secrets/$key" ] || value "$key" > "$keys/$key"
done
if grep -q '^kind: StatefulSet' "$work/all.yaml"; then
  kube get secret slack-agent-secrets -n slack-agent --ignore-not-found \
    -o jsonpath='{.data.POSTGRES_PASSWORD}' 2>/dev/null | base64 -d > "$secrets/POSTGRES_PASSWORD"
  [ -s "$secrets/POSTGRES_PASSWORD" ] ||
    head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n' > "$secrets/POSTGRES_PASSWORD"
  printf 'postgres://agent:%s@postgres.slack-agent.svc:5432/agent' "$(cat "$secrets/POSTGRES_PASSWORD")" > "$secrets/DATABASE_URL"
fi
for key in SLACK_APP_TOKEN SLACK_BOT_TOKEN DATABASE_URL; do
  [ -s "$secrets/$key" ] || { echo "$key is missing in $env_file"; exit 1; }
done
[ -n "$(ls "$keys")" ] || { echo "The key of the model is missing in $env_file"; exit 1; }

kube apply -f k8s/base/namespaces.yaml
put_secret() { # server-side, because a client-side apply repeats the values in an annotation
  kubectl create secret generic "$1" -n "$2" "${@:3}" --dry-run=client -o yaml |
    kube apply --server-side --force-conflicts -f -
}
put_secret slack-agent-secrets slack-agent --from-file="$secrets"
put_secret slack-agent-keys slack-agent --from-file="$keys"
if grep -q '^kind: CronJob' "$work/all.yaml"; then
  put_secret slack-agent-mirror slack-agent-sandboxes \
    --from-file="$secrets/DATABASE_URL" --from-file="$secrets/GITHUB_TOKEN"
fi
# It stays the same when no value changed.
version=$(kube get secret slack-agent-secrets slack-agent-keys -n slack-agent \
  -o jsonpath='{range .items[*]}{.metadata.resourceVersion}-{end}')
sed "s/secrets-version: unset\$/secrets-version: v$version/" "$work/all.yaml" > "$work/install.yaml"
kube apply -f "$work/install.yaml"
kube -n slack-agent rollout status deployment/gateway deployment/worker --timeout=5m
echo "Running. Mention the agent in a Slack channel it is a member of."
