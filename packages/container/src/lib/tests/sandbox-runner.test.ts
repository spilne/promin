import { describe, expect, it } from "bun:test";
import type { ContainerResult, ContainerRuntime } from "../container-runtime.ts";
import { buildDockerRunArgs } from "../docker-runtime.ts";
import { buildSandboxJob, buildSandboxNetworkPolicy } from "../k8s-runtime.ts";
import {
  SandboxRunner,
  createSandboxRunnerFetchHandler,
  type SandboxRequest,
} from "../sandbox-runner.ts";

const digest = `registry.example/sandbox@sha256:${"a".repeat(64)}`;
const request = (overrides?: Partial<SandboxRequest>): SandboxRequest => ({
  namespace: "tenant-a",
  sessionId: "session-1",
  image: digest,
  command: ["sh", "-c", "true"],
  input: "{}",
  memoryLimit: "256Mi",
  cpuLimit: "500m",
  ephemeralStorageLimit: "1Gi",
  ttlMs: 1_000,
  ...overrides,
});

class FakeRuntime implements ContainerRuntime {
  readonly isolation = "sandbox" as const;
  calls = 0;
  release: (() => void) | undefined;
  async run(params: Parameters<ContainerRuntime["run"]>[0]): Promise<ContainerResult> {
    this.calls++;
    if (this.release === undefined)
      await new Promise<void>((resolve) => {
        this.release = resolve;
        params.signal?.addEventListener("abort", () => resolve(), { once: true });
      });
    return { exitCode: params.signal?.aborted ? -1 : 0, stdout: "", stderr: "", durationMs: 1 };
  }
}

describe("sandbox security manifests", () => {
  it("Docker defaults deny network and remove container privileges", () => {
    const args = buildDockerRunArgs({
      spec: { image: "x", command: ["true"] },
      dir: "/tmp/io",
      name: "x",
      stepName: "s",
      workflowId: "w",
    });
    expect(args).toContain("none");
    expect(args).toContain("--read-only");
    expect(args).toContain("no-new-privileges");
    expect(args).toContain("ALL");
    expect(args).toContain("--pids-limit");
    expect(args.join(" ")).not.toContain("--privileged");
  });

  it("Kubernetes pod uses a VM runtime and has no service account, host, or privilege escape", () => {
    const job = buildSandboxJob({
      name: "sandbox",
      configMapName: "input",
      sessionId: "one",
      runtimeClassName: "gvisor",
      ttlAfterFinished: 30,
      spec: {
        image: digest,
        command: ["true"],
        memoryLimit: "256Mi",
        cpuLimit: "500m",
        ephemeralStorageLimit: "1Gi",
        timeoutMs: 10_000,
      },
    });
    const pod = job.spec!.template.spec!;
    const container = pod.containers[0]!;
    expect(pod.runtimeClassName).toBe("gvisor");
    expect(pod.automountServiceAccountToken).toBe(false);
    expect(pod.hostNetwork).toBe(false);
    expect(pod.hostPID).toBe(false);
    expect(pod.dnsPolicy).toBe("None");
    expect(container.securityContext).toMatchObject({
      allowPrivilegeEscalation: false,
      privileged: false,
      readOnlyRootFilesystem: true,
    });
    expect(container.securityContext?.capabilities?.drop).toEqual(["ALL"]);
    expect(container.resources?.limits).toMatchObject({
      memory: "256Mi",
      cpu: "500m",
      "ephemeral-storage": "1Gi",
    });
    expect(job.spec?.activeDeadlineSeconds).toBe(10);
  });

  it("network policy denies lateral movement and all egress except the session endpoint", () => {
    const denied = buildSandboxNetworkPolicy({ name: "network", sessionId: "one" });
    expect(denied.spec?.ingress).toEqual([]);
    expect(denied.spec?.egress).toEqual([]);
    const scoped = buildSandboxNetworkPolicy({
      name: "network",
      sessionId: "one",
      sessionEndpoint: {
        namespaceLabels: { name: "runner" },
        podLabels: { app: "callback" },
        port: 8443,
      },
    });
    expect(scoped.spec?.egress).toHaveLength(1);
    expect(scoped.spec?.egress?.[0]?.ports).toEqual([{ protocol: "TCP", port: 8443 }]);
  });
});

describe("SandboxRunner", () => {
  it("refuses mutable images and runtimes without a sandbox boundary", async () => {
    const weak = {
      isolation: "container" as const,
      run: async () => ({ exitCode: 0, stdout: "", stderr: "", durationMs: 0 }),
    };
    expect(() => new SandboxRunner({ runtime: weak })).toThrow("VM-grade");
    const runner = new SandboxRunner({ runtime: new FakeRuntime() });
    await expect(runner.run(request({ image: "latest" }))).rejects.toThrow("pinned");
  });

  it("enforces per-namespace quota and one-time session IDs", async () => {
    const runtime = new FakeRuntime();
    const runner = new SandboxRunner({ runtime, maxConcurrentPerNamespace: 1 });
    const first = runner.run(request());
    await Bun.sleep(5);
    await expect(runner.run(request({ sessionId: "session-2" }))).rejects.toThrow("quota");
    runtime.release?.();
    await first;
    await expect(runner.run(request())).rejects.toThrow("replayed");
  });

  it("expires a sandbox, with credentials excluded from lifecycle audit", async () => {
    const runtime = new FakeRuntime();
    const events: unknown[] = [];
    const runner = new SandboxRunner({
      runtime,
      maxTtlMs: 100,
      issueCredential: async () => ({ endpoint: "https://callback", token: "do-not-audit" }),
      audit: (event) => {
        events.push(event);
      },
    });
    const result = await runner.run(request({ ttlMs: 10 }));
    expect(result.exitCode).toBe(-1);
    expect(events).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ event: "expired" }),
        expect.objectContaining({ event: "destroyed" }),
      ]),
    );
    expect(JSON.stringify(events)).not.toContain("do-not-audit");
  });

  it("HTTP boundary authenticates before requesting a sandbox", async () => {
    const runtime = new FakeRuntime();
    runtime.release = () => {};
    const handler = createSandboxRunnerFetchHandler({
      runner: new SandboxRunner({ runtime }),
      authenticate: (req) => req.headers.get("authorization") === "Bearer internal",
    });
    const denied = await handler(
      new Request("https://runner/v1/sandboxes/run", {
        method: "POST",
        body: JSON.stringify(request()),
      }),
    );
    expect(denied.status).toBe(401);
    const allowed = await handler(
      new Request("https://runner/v1/sandboxes/run", {
        method: "POST",
        headers: { authorization: "Bearer internal" },
        body: JSON.stringify(request({ sessionId: "http" })),
      }),
    );
    expect(allowed.status).toBe(200);
  });
});
