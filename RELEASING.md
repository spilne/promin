# Releasing Promin

All public `@promin/*` packages share one version. Nx Release prepares a
reviewable commit containing package versions, internal dependency ranges,
the Bun lockfile and `CHANGELOG.md`, then tags that commit. Publication runs
only after a `vX.Y.Z` tag is pushed.

## Setup

Use Bun 1.4.4 and Node 22.23.5, then run `bun install --frozen-lockfile`.
Docker must be available for Postgres/Redis integration tests. Select GitHub
Actions as the GitHub Pages source.

Packages publish through npm trusted publishing: the release job's GitHub
OIDC token (`permissions: id-token: write`) is exchanged by the npm CLI for a
short-lived publish token, and every version gets a provenance attestation
linking it to the tag and workflow run that built it. No npm token is stored
in the repository. Bun packs the tarballs (it resolves `workspace:` and
`catalog:` ranges); `npm publish --provenance` uploads them, because Bun's
publisher supports neither OIDC nor provenance. The workflow installs npm
11.5.1 or newer, the first release with trusted publishing.

### One-time trusted publisher setup per package

Every public package in `packages/` needs a trusted publisher on npmjs.com.
npm only accepts the configuration for a package that already exists, so a
name that has never been published (check with `npm view @promin/<name>`)
is reserved first by a maintainer with publish rights to the `@promin` scope:
publish a `0.0.0` placeholder (a `package.json` with the name, version
`0.0.0`, `"license": "MIT"` and the `repository` field, plus a README pointing
at this repository) with `npm publish --access public`. The next tagged
release publishes the real version and moves `latest`.

Then, for each package, on npmjs.com open **Settings → Trusted publishing**
and add a GitHub Actions publisher:

| Field             | Value                       |
| ----------------- | --------------------------- |
| Organization/user | `spilne`                    |
| Repository        | `promin`                    |
| Workflow filename | `release.yml`               |
| Environment       | (empty)                     |
| Allowed actions   | `npm publish`               |

The same configuration from the CLI (npm 11.15.0 or newer, account 2FA):

```sh
npm trust github @promin/<name> --file release.yml --repo spilne/promin --allow-publish
```

A new trusted publisher expires unless it publishes within two days, so
configure packages shortly before pushing the release tag. After the first
release with provenance succeeds, set each package's **Settings → Publishing
access** to "Require two-factor authentication and disallow tokens" and revoke
any automation tokens that were used for publishing.

Provenance requires each manifest's `repository.url` to be
`https://github.com/spilne/promin.git`; the publisher checks this before
uploading anything.

## Prepare a release

Start from a clean, up-to-date `main` checkout:

```sh
git pull --ff-only
bun run release:dry                    # preview a patch bump
VERSION=minor bun run release:dry      # preview a minor bump
VERSION=0.2.0 bun run release          # prepare an explicit stable release
```

`bun run release` defaults to a patch bump; `VERSION` accepts `patch`,
`minor`, `major` or an explicit stable version. Prereleases are unsupported.
The bump starts after the newest shared package version or stable Git tag,
so old manifests cannot accidentally reuse an existing release number.
Between releases the manifests hold the last released version (the release
commit writes it, and the tag points at that commit).

A real preparation runs CI, builds and checks package artifacts, and builds
the docs before changing versions. It then commits and tags the versioned
files without pushing or publishing. A dry run previews the Nx changes
without changing files, commits or tags and skips validation builds.

Review the resulting commit and changelog. The command prints the exact
atomic push to publish the release, for example:

```sh
git push --atomic origin main v0.2.0
```

Nx Release prepends a section for the new version to the root
`CHANGELOG.md`, built from the conventional commits since the previous `v*`
tag and grouped by type and scope: `feat:` under Features, `fix:` under Fixes,
`perf:` under Performance; other types are left out. Use descriptive
commits with a package scope (`feat(postgres): ...`) so the changelog is
useful, and edit the section in the release commit before tagging if it
needs trimming. If branch protection requires a PR for the release commit, merge
that exact commit without squashing or rebasing before pushing its tag.

## After the tag is pushed

The release workflow verifies the tag matches HEAD and all public package
versions and internal dependency ranges. It runs CI and end-to-end tests,
builds packages and dashboard assets, checks every packed manifest and
entrypoint, checks Node consumer types, and migrates a real Postgres database
using the SQL in the extracted package. It builds the documentation before
publishing any packages.

Packages publish in dependency order from the validated tarballs with
`npm publish --provenance`. Bun resolves `workspace:` and `catalog:` ranges
when packing; the artifact check rejects any unresolved protocol in
dependencies, development dependencies, peer dependencies or optional
dependencies, and verifies that each storage package's root entrypoint loads
without its optional `@promin/agent` / `@promin/evals` peers installed.
Private workspaces never publish. The publisher refuses to run outside
GitHub Actions, without an OIDC token or with an npm older than 11.5.1.

The workflow then creates a GitHub Release and deploys that release's docs.
Already-published versions and an existing GitHub Release are preserved when
a failed workflow is retried. Registry authentication/server failures stop
publication rather than being treated as missing packages. Retry the same
tag with GitHub Actions' **Re-run failed jobs**; never move a published tag.

To inspect artifacts locally without publishing or credentials:

```sh
bun run release:check
bun run test:packages    # requires Docker; uses the builds above
```

## Documentation

VitePress renders the checked-in Markdown pages as a static site in
`documentation/.vitepress/dist`, served under `/promin`. Source READMEs and executable examples
are embedded by `documentation/build.ts`; see
[documentation/README.md](documentation/README.md) for authoring commands.

The Documentation workflow checks generated content and builds the site for
relevant PR and main changes. Normal deployment happens after publication,
so the live docs describe the released packages. A manual Documentation
workflow dispatch is the explicit escape hatch for a docs-only correction.
Both deployment paths share the `pages` concurrency group.
