# Coding agent in Slack, on Kubernetes

Mention it in a thread with a question or a bug. It finds the cause, fixes it with a test in a sandbox, and opens a pull request. Slack shows each tool while it runs, with a Stop button.

```mermaid
flowchart LR
  slack([Slack]) <-->|Socket Mode| gateway[gateway x2]
  gateway --> db[(Postgres)]
  db --> worker[worker xN]
  worker -->|messages, progress| slack
  worker --> model([Claude])
  worker -->|exec| sandboxes[sandbox pods<br/>one per thread and repository<br/>no network, no secrets]
  worker -->|branch, pull request| github([GitHub])
```

- **Nothing is lost.** An event is in Postgres before Slack gets its receipt. A turn survives losing its worker, its sandbox, or both, and continues where it was.
- **Any worker takes any thread.** A lease decides who has it, and an old owner is refused everywhere. For more threads at once, add replicas.
- **Several repositories in one thread.** Each has a sandbox and a pull request of its own.
- **The sandbox holds nothing to steal.** The worker has the tokens. It applies the sandbox's patch to a fresh clone, and refuses changes to CI and CODEOWNERS.
- **It learns, when you agree.** A lesson is saved for all threads after somebody clicks Approve.

## Install

You need a cluster, a registry it can pull from, and `kubectl`.

1. Create a Slack app from [`slack-app.json`](slack-app.json) and install it. Create an app-level token with `connections:write`.
2. Build and push the agent, from the repository root:

   ```bash
   docker build -t registry.example.com/slack-coding-agent:1 -f examples/slack-coding-agent/Dockerfile .
   docker push registry.example.com/slack-coding-agent:1
   ```

3. Build and push a sandbox image for each repository (below).
4. Copy `k8s/example` to, say, `k8s/mine`. List your repositories in `repositories.json`.
5. Put the secrets in a file outside git and install:

   ```bash
   # secrets.env: SLACK_APP_TOKEN=, SLACK_BOT_TOKEN=, ANTHROPIC_API_KEY=, GITHUB_TOKEN=
   ./bootstrap.sh --image registry.example.com/slack-coding-agent:1 \
     --overlay k8s/mine --env-file secrets.env
   ```

It shows the cluster and asks before it changes anything. Run it again to update. The GitHub token needs write access to contents and pull requests of the listed repositories, and nothing else.

The included Postgres has no backups. For real work remove the `postgres` component and put `DATABASE_URL` in the secrets file.

## A sandbox image

The repository with its packages and tools, owned by user 1000. It needs `sh`, `git`, `flock`, `timeout` and `setsid`:

```dockerfile
FROM oven/bun:1.4.4
RUN apt-get update && apt-get install -y git && mkdir /workspace && chown 1000 /workspace
USER 1000
WORKDIR /workspace/repo
COPY --chown=1000 . .
RUN bun install --frozen-lockfile
```

Build it in the repository's CI from a clean clone, tag it with the commit, and put both in `repositories.json`. The clone must have no token in `.git/config`.

### Without an image per commit

The `shared-repositories` component keeps mirrors on a shared volume and refreshes them every two minutes, so a new thread starts from the newest commit and only new tools need a new image:

1. Enable the component and the two generators below it in `kustomization.yaml`.
2. Set `SHARED_VOLUME_CLAIM=repositories` in `settings.env`.
3. In the catalog, replace `commit` with `"mirror": "/shared/api.git"`, and add `"install"` if packages must be installed without a network.

The volume must be readable from every node: EFS, Filestore, Azure Files or NFS.

## Repositories you do not trust

A pod shares its node's kernel. Set `SANDBOX_RUNTIME_CLASS` to a gVisor or Kata class if you have one. Sandboxes switch their network off themselves, which needs `NET_ADMIN` in an init container; where that is forbidden, set `SANDBOX_NETWORK=policy` and make sure your cluster enforces NetworkPolicies.

Everybody who can mention the agent can use what it can use. Invite it only to channels whose members may read the listed repositories.

## Test it

```bash
smoke/run.sh
```

This installs everything with `bootstrap.sh` in a new local k3s, with fakes for Slack, Claude and GitHub. It kills a worker and a sandbox in the middle of a turn, and checks that the fix is still pushed and answered once. It needs Docker, `kubectl` and Bun, and takes about a minute and a half.
