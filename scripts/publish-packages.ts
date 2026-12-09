import { packPackages } from "./pack-packages.ts";
import { ROOT, run, type Manifest } from "./workspace.ts";

/** First npm CLI release that exchanges a GitHub Actions OIDC token for a publish token. */
export const MIN_NPM_VERSION = "11.5.1";

export async function isPublished(params: {
  name: string;
  version: string;
  registry: string;
}): Promise<boolean> {
  const { name, version, registry } = params;
  const response = await fetch(
    `${registry.replace(/\/$/, "")}/${encodeURIComponent(name)}/${encodeURIComponent(version)}`,
  );
  if (response.ok) return true;
  if (response.status === 404) return false;
  throw new Error(`Registry lookup for ${name}@${version} failed: HTTP ${response.status}`);
}

/**
 * Publishing authenticates only through npm trusted publishing: the job's
 * GitHub OIDC token (`id-token: write`) is exchanged by npm for a short-lived
 * publish token, and npm attaches a provenance attestation. Fail before the
 * first package if that cannot work.
 */
export function assertTrustedPublishing(params: {
  env: Record<string, string | undefined>;
  npmVersion: string;
}): void {
  const { env, npmVersion } = params;
  if (!Bun.semver.satisfies(npmVersion, `>=${MIN_NPM_VERSION}`)) {
    throw new Error(`Trusted publishing needs npm >= ${MIN_NPM_VERSION}, found ${npmVersion}`);
  }
  if (env.GITHUB_ACTIONS !== "true") {
    throw new Error("Publish from the GitHub Actions release workflow");
  }
  if (!env.ACTIONS_ID_TOKEN_REQUEST_URL || !env.ACTIONS_ID_TOKEN_REQUEST_TOKEN) {
    throw new Error("No GitHub OIDC token: the release job needs `permissions: id-token: write`");
  }
}

/** npm rejects a provenance statement whose source repository differs from `repository.url`. */
export function assertProvenanceRepository(params: {
  manifest: Manifest;
  repository: string;
}): void {
  const { manifest, repository } = params;
  const url = manifest.repository?.url
    .replace(/^git\+/, "")
    .replace(/\.git$/, "")
    .toLowerCase();
  if (url !== `https://github.com/${repository}`.toLowerCase()) {
    throw new Error(
      `${manifest.name}: repository.url must be https://github.com/${repository}.git, got ${manifest.repository?.url}`,
    );
  }
}

function npmVersion(): string {
  const result = Bun.spawnSync(["npm", "--version"], { cwd: ROOT });
  if (result.exitCode !== 0) throw new Error("npm is not installed");
  return result.stdout.toString().trim();
}

async function main(): Promise<void> {
  const args = process.argv.slice(2);
  if (args.some((a) => a !== "--dry-run")) throw new Error("Only --dry-run is supported");
  const dry = args.includes("--dry-run");
  if (!dry) {
    assertTrustedPublishing({ env: process.env, npmVersion: npmVersion() });
    await run(["bun", "scripts/release.ts", "--verify-tag"]);
  }
  const packed = await packPackages();
  try {
    // Validate every package before publishing the first one. Retrying the
    // same immutable tag skips versions a previous attempt already published.
    for (const entry of packed.packages) {
      assertProvenanceRepository({
        manifest: entry.manifest,
        repository: process.env.GITHUB_REPOSITORY ?? "spilne/promin",
      });
    }
    for (const entry of packed.packages) {
      const { name, version } = entry.manifest;
      if (dry) {
        console.log(`checked ${name}@${version}`);
      } else if (
        await isPublished({
          name,
          version,
          registry: process.env.NPM_CONFIG_REGISTRY ?? "https://registry.npmjs.org",
        })
      ) {
        console.log(`skip ${name}@${version}: already published`);
      } else {
        // Bun packed the tarball (resolving workspace: and catalog: ranges);
        // npm publishes it because only npm does OIDC and provenance.
        await run(
          [
            "npm",
            "publish",
            entry.tarball,
            "--access",
            "public",
            "--provenance",
            "--tag",
            process.env.PROMIN_NPM_TAG ?? "latest",
            "--ignore-scripts",
          ],
          ROOT,
        );
      }
    }
  } finally {
    await packed.close();
  }
}

if (import.meta.main) await main();
