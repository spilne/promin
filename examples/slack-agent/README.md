# A general agent in Slack, on Kubernetes

One agent that does what you configure: answer questions, work with data and documents, fix code and open pull requests, cut videos, use your company's tools. What it is lives in one file, `agent.json`. The code only puts the parts together.

```mermaid
flowchart LR
  slack([Slack]) <-->|Socket Mode| gateway[gateway x2]
  gateway --> db[(Postgres)]
  db --> worker[worker xN]
  worker -->|messages, files, progress| slack
  worker --> model([main model])
  worker -->|exec| sandboxes[sandbox pods<br/>no network, no secrets]
  worker --> models([other models])
  worker --> tools([MCP servers])
  worker -->|branch, pull request| github([GitHub])
```

- **The main model drives.** It writes its own commands in the sandboxes, and finds other models by what they do.
- **Nothing is lost.** An event is in Postgres before Slack gets its receipt. Turns and background jobs survive losing their worker or sandbox.
- **Any worker takes any thread.** A lease decides who has it. For more work at once, add replicas.
- **Long work does not block the thread.** It runs in the background and the agent comes back with the result.
- **Code enforces the limits.** Access rules, approvals and budgets are checked outside the model.
- **The sandbox holds nothing to steal.** Only the worker has the tokens.

## Configure it

| In `agent.json` | What it gives the agent                                                                      |
| --------------- | -------------------------------------------------------------------------------------------- |
| `instructions`  | Who it is and how it should work                                                             |
| `model`         | The main model: Anthropic, OpenAI, or a server with one of their APIs (`baseUrl`)            |
| `sandboxes`     | Computers to work on, each from an image. With a `repository` it can also open pull requests |
| `models`        | Paid models behind an HTTP API: how to call one, its input, and the most a run may cost      |
| `mcpServers`    | Your services. Every call asks first, unless a rule says otherwise                           |
| `web`           | Reading web pages                                                                            |
| `rules`         | Who may use which tool in which channel: `run`, `ask` or `deny`. The first match decides     |
| `approvers`     | Who may approve. Default: everybody in the thread                                            |
| `limits`        | Steps, minutes, and dollars for `models` per thread                                          |

Every `.md` file next to it is a skill: instructions the agent reads when a task needs them.

Start from [`k8s/example`](k8s/example/agent.json) (general and data), [`presets/developer.json`](presets/developer.json) or [`presets/media.json`](presets/media.json), or combine them. The model endpoints in the media preset are placeholders. The full schema is in [`src/config.ts`](src/config.ts).

## Install

You need a cluster, a registry it can pull from, and `kubectl`.

1. Create a Slack app from [`slack-app.json`](slack-app.json) and install it. Create an app-level token with `connections:write`.
2. Build and push the agent, from the repository root, and the sandbox images you use:

   ```bash
   docker build -t registry.example.com/slack-agent:1 -f examples/slack-agent/Dockerfile .
   docker build -t registry.example.com/sandboxes/data:1 - < examples/slack-agent/sandboxes/data.Dockerfile
   docker push registry.example.com/slack-agent:1
   docker push registry.example.com/sandboxes/data:1
   ```

3. Copy `k8s/example` to, say, `k8s/mine` and edit its `agent.json`. List skills in `kustomization.yaml`, next to `agent.json`.
4. Put the secrets in a file outside git and install:

   ```bash
   # secrets.env: SLACK_APP_TOKEN=, SLACK_BOT_TOKEN=, ANTHROPIC_API_KEY=, and each
   # secret that agent.json names. GITHUB_TOKEN= for pull requests.
   ./bootstrap.sh --image registry.example.com/slack-agent:1 \
     --overlay k8s/mine --env-file secrets.env
   ```

It shows the cluster and asks before it changes anything. Run it again to update. The GitHub token needs write access to contents and pull requests of the listed repositories, and nothing else.

The included Postgres has no backups, and it holds the files of the conversations. For real work remove the `postgres` component and put `DATABASE_URL` in the secrets file.

## Sandbox images

Any image with a user 1000 who owns `/workspace`, and `sh`, `git`, `flock`, `timeout` and `setsid`. [`sandboxes/`](sandboxes) has one for data and one for media. There is no network inside, so put the tools in the image.

For a repository, build the image in its CI from a clean clone, with the packages installed:

```dockerfile
FROM oven/bun:1.4.4
RUN apt-get update && apt-get install -y git && mkdir /workspace && chown 1000 /workspace
USER 1000
WORKDIR /workspace/repo
COPY --chown=1000 . .
RUN bun install --frozen-lockfile
```

Tag it with the commit, and put both in `agent.json`. The clone must have no token in `.git/config`. The worker applies the sandbox's changes to a fresh clone, and refuses changes to CI and CODEOWNERS.

### Without an image per commit

The `shared-repositories` component keeps mirrors on a shared volume and refreshes them every two minutes, so a new thread starts from the newest commit and only new tools need a new image:

1. Enable the component and the two generators below it in `kustomization.yaml`.
2. Set `SHARED_VOLUME_CLAIM=repositories` in `settings.env`.
3. In the `repository`, replace `commit` with `"mirror": "/shared/api.git"`, and add `"install"` if packages must be installed without a network.

The volume must be readable from every node: EFS, Filestore, Azure Files or NFS.

## Code and people you do not trust

A pod shares its node's kernel. Set `SANDBOX_RUNTIME_CLASS` to a gVisor or Kata class if you have one. Sandboxes switch their network off themselves, which needs `NET_ADMIN` in an init container; where that is forbidden, set `SANDBOX_NETWORK=policy` and make sure your cluster enforces NetworkPolicies.

Everybody who can mention the agent can use what it can use, except where a rule says otherwise. Invite it only to channels whose members may see what it can read.

## Test it

```bash
smoke/run.sh
```

This installs everything with `bootstrap.sh` in a new local k3s, with fakes for Slack, the models and GitHub. It fixes a bug across two repositories, cuts a video into shorts in the background and runs a paid model, while workers and sandboxes are killed. It needs Docker, `kubectl` and Bun.
