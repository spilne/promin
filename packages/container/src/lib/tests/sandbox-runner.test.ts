import { describe, expect, it } from "bun:test";
import type { ContainerResult, ContainerRuntime } from "../container-runtime.ts";
import { buildDockerRunArgs } from "../docker-runtime.ts";
import {
  buildSandboxJob,
  buildSandboxNetworkPolicy,
  sandboxLabels,
  sandboxResourceNames,
  withKubernetesRequestDeadline,
} from "../k8s-runtime.ts";
import {
  SandboxRunner,
  createSandboxRunnerFetchHandler,
  type SandboxRequest,
} from "../sandbox-runner.ts";
import { InMemorySandboxCoordinator, type SandboxCoordinator } from "../sandbox-coordinator.ts";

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
        params.signal?.addEventListener("abort", () => resolve(), {
          once: true,
        });
      });
    return {
      exitCode: params.signal?.aborted ? -1 : 0,
      stdout: "",
      stderr: "",
      durationMs: 1,
    };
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
    const denied = buildSandboxNetworkPolicy({
      name: "network",
      sessionId: "one",
    });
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

  it("keeps long resource names unique and within Kubernetes limits", () => {
    const session = "tenant/" + "a".repeat(200);
    const one = sandboxResourceNames(session, "11111111-1111-1111-1111-111111111111");
    const two = sandboxResourceNames(session, "22222222-2222-2222-2222-222222222222");
    expect(one).not.toEqual(two);
    expect(Object.values(one).every((name) => name.length <= 63)).toBe(true);
    expect(sandboxLabels(session)["promin.dev/session"]!.length).toBeLessThanOrEqual(63);
  });

  it("aborts Kubernetes control-plane calls on cancellation and deadline", async () => {
    const hangingCall = (seen: AbortSignal[]) =>
      withKubernetesRequestDeadline(
        async (options) => {
          let signal: AbortSignal | undefined;
          const context = {
            setSignal(value: AbortSignal) {
              signal = value;
            },
          };
          await options.middleware![0]!.pre(context as never).toPromise();
          seen.push(signal!);
          if (signal!.aborted) throw signal!.reason;
          await new Promise<void>((_resolve, reject) => {
            signal!.addEventListener("abort", () => reject(signal!.reason), {
              once: true,
            });
          });
        },
        seen.length === 0 ? AbortSignal.abort(new Error("cancelled")) : undefined,
        5,
      );

    const cancelled: AbortSignal[] = [];
    await expect(hangingCall(cancelled)).rejects.toThrow("cancelled");
    expect(cancelled[0]?.aborted).toBe(true);

    const timedOut: AbortSignal[] = [new AbortController().signal];
    await expect(hangingCall(timedOut)).rejects.toThrow("timed out");
    expect(timedOut[1]?.aborted).toBe(true);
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

  it("enforces per-namespace quota and rejects duplicate IDs inside the replay window", async () => {
    const runtime = new FakeRuntime();
    const runner = new SandboxRunner({ runtime, maxConcurrentPerNamespace: 1 });
    const first = runner.run(request());
    await Bun.sleep(5);
    await expect(runner.run(request({ sessionId: "session-2" }))).rejects.toThrow("quota");
    runtime.release?.();
    await first;
    await expect(runner.run(request())).rejects.toThrow("replay window");
  });

  it("shares duplicate suppression and namespace quota across runner replicas", async () => {
    const coordinator = new InMemorySandboxCoordinator();
    const firstRuntime = new FakeRuntime();
    const secondRuntime = new FakeRuntime();
    const firstRunner = new SandboxRunner({
      runtime: firstRuntime,
      coordinator,
      maxConcurrentPerNamespace: 1,
    });
    const secondRunner = new SandboxRunner({
      runtime: secondRuntime,
      coordinator,
      maxConcurrentPerNamespace: 1,
    });

    const running = firstRunner.run(request({ env: { B: "two", A: "one" } }));
    await Bun.sleep(5);
    await expect(secondRunner.run(request({ env: { A: "one", B: "two" } }))).rejects.toThrow(
      "replay window",
    );
    await expect(secondRunner.run(request({ sessionId: "session-2" }))).rejects.toThrow("quota");
    expect(firstRuntime.calls).toBe(1);
    expect(secondRuntime.calls).toBe(0);

    firstRuntime.release?.();
    await running;
    secondRuntime.release = () => {};
    await expect(secondRunner.run(request({ sessionId: "session-2" }))).resolves.toMatchObject({
      exitCode: 0,
    });
    await expect(firstRunner.run(request({ input: '{"changed":true}' }))).rejects.toThrow(
      "different request",
    );
  });

  it("snapshots a direct-call request before asynchronous admission", async () => {
    let releaseAdmission!: () => void;
    const admission = new Promise<void>((resolve) => {
      releaseAdmission = resolve;
    });
    let admissionStarted!: () => void;
    const started = new Promise<void>((resolve) => {
      admissionStarted = resolve;
    });
    const settled: Array<{ namespace: string; sessionId: string }> = [];
    const coordinator: SandboxCoordinator = {
      reserve: async () => {
        admissionStarted();
        await admission;
        return { outcome: "acquired" };
      },
      settle: async ({ namespace, sessionId }) => {
        settled.push({ namespace, sessionId });
        return true;
      },
    };
    let runtimeCall: Parameters<ContainerRuntime["run"]>[0] | undefined;
    const runtime: ContainerRuntime = {
      isolation: "sandbox",
      run: async (params) => {
        runtimeCall = params;
        return { exitCode: 0, stdout: "", stderr: "", durationMs: 1 };
      },
    };
    const credentials: Array<{ namespace: string; sessionId: string }> = [];
    const events: Array<{ namespace: string; sessionId: string; image: string }> = [];
    const runner = new SandboxRunner({
      runtime,
      coordinator,
      issueCredential: async (identity) => {
        credentials.push(identity);
        return { endpoint: "https://session.example", token: "secret" };
      },
      audit: (event) => {
        events.push(event);
      },
    });
    const original = request({
      command: ["echo", "original"],
      input: "original input",
      env: { ORIGINAL: "yes" },
      pidsLimit: 64,
      ttlMs: 10_000,
    });

    const running = runner.run(original);
    await started;
    original.namespace = "mutated-tenant";
    original.sessionId = "mutated-session";
    original.image = `registry.example/mutated@sha256:${"b".repeat(64)}`;
    original.command[1] = "mutated";
    original.input = "mutated input";
    original.env!.ORIGINAL = "no";
    original.env!.MUTATED = "yes";
    original.memoryLimit = "512Mi";
    original.cpuLimit = "750m";
    original.ephemeralStorageLimit = "2Gi";
    original.pidsLimit = 32;
    original.ttlMs = 9_000;
    releaseAdmission();

    await running;
    expect(credentials).toEqual([{ namespace: "tenant-a", sessionId: "session-1" }]);
    expect(runtimeCall).toMatchObject({
      spec: {
        image: digest,
        command: ["echo", "original"],
        env: {
          ORIGINAL: "yes",
          PROMIN_SESSION_ENDPOINT: "https://session.example",
          PROMIN_SESSION_TOKEN: "secret",
        },
        memoryLimit: "256Mi",
        cpuLimit: "500m",
        ephemeralStorageLimit: "1Gi",
        pidsLimit: 64,
        timeoutMs: 10_000,
      },
      input: "original input",
      stepName: "session-1",
      workflowId: "tenant-a",
    });
    expect(events.every((event) => event.namespace === "tenant-a")).toBe(true);
    expect(events.every((event) => event.sessionId === "session-1")).toBe(true);
    expect(events.every((event) => event.image === digest)).toBe(true);
    expect(settled).toEqual([{ namespace: "tenant-a", sessionId: "session-1" }]);
  });

  it("uses code-point environment ordering for the canonical request hash", async () => {
    let requestHash: string | undefined;
    const coordinator: SandboxCoordinator = {
      reserve: async (params) => {
        requestHash = params.requestHash;
        return { outcome: "acquired" };
      },
      settle: async () => true,
    };
    const runtime = new FakeRuntime();
    runtime.release = () => {};
    const runner = new SandboxRunner({ runtime, coordinator });

    await runner.run(
      request({
        sessionId: "hash-order",
        env: {
          z: "lower-z",
          A: "upper-a",
          _A: "underscore",
          a: "lower-a",
          Z: "upper-z",
        },
      }),
    );

    expect(requestHash).toBe("ed2809564ec6bf0db86c14f465d6208d84720efd7786e7a6f9e6c2e4659925d1");
  });

  it("rejects invalid quota and retention configuration at construction", () => {
    const invalidPositive = [0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY];
    for (const value of invalidPositive) {
      expect(
        () => new SandboxRunner({ runtime: new FakeRuntime(), maxConcurrentPerNamespace: value }),
      ).toThrow("maximum concurrent sandboxes");
      expect(() => new SandboxRunner({ runtime: new FakeRuntime(), maxTtlMs: value })).toThrow(
        "maximum TTL",
      );
      expect(() => new SandboxRunner({ runtime: new FakeRuntime(), replayTtlMs: value })).toThrow(
        "replay TTL",
      );
    }
    const invalidNonNegative = [-1, 1.5, Number.NaN, Number.POSITIVE_INFINITY];
    for (const value of invalidNonNegative) {
      expect(
        () => new SandboxRunner({ runtime: new FakeRuntime(), maxReplayEntries: value }),
      ).toThrow("maximum replay entries");
      expect(
        () => new SandboxRunner({ runtime: new FakeRuntime(), leaseCleanupMarginMs: value }),
      ).toThrow("lease cleanup margin");
      expect(() => new InMemorySandboxCoordinator({ maxEntries: value })).toThrow(
        "maximum replay entries",
      );
    }
    expect(
      () =>
        new SandboxRunner({
          runtime: new FakeRuntime(),
          maxTtlMs: Number.MAX_SAFE_INTEGER,
          leaseCleanupMarginMs: 1,
        }),
    ).toThrow("active lease TTL");
    expect(
      () =>
        new SandboxRunner({
          runtime: new FakeRuntime(),
          maxReplayEntries: 0,
          leaseCleanupMarginMs: 0,
        }),
    ).not.toThrow();
    expect(() => new InMemorySandboxCoordinator({ maxEntries: 0 })).not.toThrow();
  });

  it("rejects invalid direct coordinator quota and duration values", async () => {
    const coordinator = new InMemorySandboxCoordinator();
    const valid = {
      namespace: "tenant-a",
      sessionId: "session-1",
      requestHash: "hash-1",
      leaseToken: "lease-1",
      maxConcurrent: 1,
      activeTtlMs: 1_000,
      replayTtlMs: 10_000,
    };
    for (const overrides of [
      { maxConcurrent: 0 },
      { maxConcurrent: Number.NaN },
      { activeTtlMs: -1 },
      { activeTtlMs: Number.POSITIVE_INFINITY },
      { replayTtlMs: 1.5 },
      { replayTtlMs: 0 },
    ]) {
      await expect(coordinator.reserve({ ...valid, ...overrides })).rejects.toThrow(
        "Invalid sandbox reservation",
      );
    }
    await expect(coordinator.reserve(valid)).resolves.toEqual({ outcome: "acquired" });
  });

  it("fences settlement to the acquired lease while retaining completed session IDs", async () => {
    const coordinator = new InMemorySandboxCoordinator();
    const acquired = await coordinator.reserve({
      namespace: "tenant-a",
      sessionId: "session-1",
      requestHash: "hash-1",
      leaseToken: "lease-1",
      maxConcurrent: 1,
      activeTtlMs: 1_000,
      replayTtlMs: 86_400_000,
    });
    expect(acquired).toEqual({ outcome: "acquired" });
    expect(
      await coordinator.settle({
        namespace: "tenant-a",
        sessionId: "session-1",
        leaseToken: "wrong-lease",
      }),
    ).toBe(false);
    expect(
      await coordinator.reserve({
        namespace: "tenant-a",
        sessionId: "session-2",
        requestHash: "hash-2",
        leaseToken: "lease-2",
        maxConcurrent: 1,
        activeTtlMs: 1_000,
        replayTtlMs: 86_400_000,
      }),
    ).toEqual({ outcome: "quota" });
    expect(
      await coordinator.settle({
        namespace: "tenant-a",
        sessionId: "session-1",
        leaseToken: "lease-1",
      }),
    ).toBe(true);
    expect(
      await coordinator.reserve({
        namespace: "tenant-a",
        sessionId: "session-2",
        requestHash: "hash-2",
        leaseToken: "lease-2",
        maxConcurrent: 1,
        activeTtlMs: 1_000,
        replayTtlMs: 86_400_000,
      }),
    ).toEqual({ outcome: "acquired" });
    expect(
      await coordinator.reserve({
        namespace: "tenant-a",
        sessionId: "session-1",
        requestHash: "hash-1",
        leaseToken: "lease-3",
        maxConcurrent: 2,
        activeTtlMs: 1_000,
        replayTtlMs: 86_400_000,
      }),
    ).toEqual({ outcome: "duplicate", state: "terminal" });
  });

  it("rejects malformed or excessive caller-supplied resource limits", async () => {
    const runner = new SandboxRunner({ runtime: new FakeRuntime() });
    await expect(runner.run(request({ memoryLimit: "unlimited" }))).rejects.toThrow("memory");
    await expect(
      runner.run(request({ sessionId: "large-memory", memoryLimit: "3Gi" })),
    ).rejects.toThrow("memory");
    await expect(
      runner.run(request({ sessionId: "large-cpu", cpuLimit: "2500m" })),
    ).rejects.toThrow("CPU");
    await expect(
      runner.run(request({ sessionId: "large-pids", pidsLimit: 10_000 })),
    ).rejects.toThrow("process");
  });

  it("bounds the replay ledger without evicting live session IDs", async () => {
    let now = 0;
    const runtime = new FakeRuntime();
    runtime.release = () => {};
    const runner = new SandboxRunner({
      runtime,
      maxReplayEntries: 1,
      replayTtlMs: 100,
      now: () => now,
    });
    await runner.run(request());
    await expect(runner.run(request({ sessionId: "session-2" }))).rejects.toThrow("ledger");
    now = 101;
    await expect(runner.run(request())).resolves.toMatchObject({ exitCode: 0 });
  });

  it("expires a sandbox, with credentials excluded from lifecycle audit", async () => {
    const runtime = new FakeRuntime();
    const events: unknown[] = [];
    const runner = new SandboxRunner({
      runtime,
      maxTtlMs: 100,
      issueCredential: async () => ({
        endpoint: "https://callback",
        token: "do-not-audit",
      }),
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

  it("never returns success when a runtime ignores cancellation", async () => {
    const runtime: ContainerRuntime = {
      isolation: "sandbox",
      run: async ({ signal }) => {
        await new Promise<void>((resolve) =>
          signal?.addEventListener("abort", () => resolve(), { once: true }),
        );
        return { exitCode: 0, stdout: "late", stderr: "", durationMs: 1 };
      },
    };
    const runner = new SandboxRunner({ runtime, maxTtlMs: 100 });
    await expect(runner.run(request({ sessionId: "ignored-abort", ttlMs: 5 }))).resolves.toEqual({
      exitCode: -1,
      stdout: "late",
      stderr: "Sandbox TTL expired",
      durationMs: 1,
    });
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

  it("HTTP boundary maps admission conflicts without exposing coordinator failures", async () => {
    const runtime = new FakeRuntime();
    runtime.release = () => {};
    const duplicateHandler = createSandboxRunnerFetchHandler({
      runner: new SandboxRunner({ runtime }),
      authenticate: () => true,
    });
    const send = (sessionId: string) =>
      duplicateHandler(
        new Request("https://runner/v1/sandboxes/run", {
          method: "POST",
          body: JSON.stringify(request({ sessionId })),
        }),
      );
    expect((await send("duplicate-http")).status).toBe(200);
    const duplicate = await send("duplicate-http");
    expect(duplicate.status).toBe(409);
    expect(await duplicate.json()).toEqual({ error: "sandbox_session_reused" });

    const unavailable: SandboxCoordinator = {
      reserve: async () => {
        throw new Error("password authentication failed for db.internal");
      },
      settle: async () => false,
    };
    const unavailableRuntime = new FakeRuntime();
    const unavailableHandler = createSandboxRunnerFetchHandler({
      runner: new SandboxRunner({ runtime: unavailableRuntime, coordinator: unavailable }),
      authenticate: () => true,
      reportUnexpectedError: () => {},
    });
    const response = await unavailableHandler(
      new Request("https://runner/v1/sandboxes/run", {
        method: "POST",
        body: JSON.stringify(request({ sessionId: "unavailable" })),
      }),
    );
    expect(response.status).toBe(503);
    const body = await response.text();
    expect(body).toContain("sandbox_unavailable");
    expect(body).not.toContain("password");
    expect(body).not.toContain("db.internal");
    expect(unavailableRuntime.calls).toBe(0);
  });
});
