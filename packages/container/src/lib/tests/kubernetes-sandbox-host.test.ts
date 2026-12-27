import { describe, expect, it } from "bun:test";
import {
  buildSandboxPod,
  parseSandboxReply,
  readExecStatus,
  sandboxPodName,
} from "../kubernetes-sandbox-host.ts";

const bytes = (text: string) => new TextEncoder().encode(text);

describe("sandboxPodName", () => {
  it("is a valid, stable and distinct name for any id", () => {
    const names = ["C1:1717.55", "C1-1717-55", "", "ÄÖ".repeat(80), "a".repeat(300)].map(
      sandboxPodName,
    );
    for (const name of names) expect(name).toMatch(/^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$/);
    expect(new Set(names).size).toBe(names.length);
    expect(sandboxPodName("C1:1717.55")).toBe(names[0]!);
  });
});

describe("buildSandboxPod", () => {
  const build = (config = {}) =>
    buildSandboxPod({ id: "w", image: "repo:1", config: { namespace: "s", ...config } }).spec!;

  it("gives the sandbox no root, no capabilities, no token and no network", () => {
    const spec = build();
    expect(spec.automountServiceAccountToken).toBe(false);
    expect(spec.containers[0]!.securityContext).toMatchObject({
      runAsNonRoot: true,
      allowPrivilegeEscalation: false,
      capabilities: { drop: ["ALL"] },
    });
    expect(spec.initContainers![0]!.command).toEqual(["ip", "link", "set", "eth0", "down"]);
    expect(spec.activeDeadlineSeconds).toBe(4 * 60 * 60);
  });

  it("mounts shared data read-only, whatever the caller says", () => {
    const source = { persistentVolumeClaim: { claimName: "repos" } };
    const spec = build({
      sharedVolumes: [{ mountPath: "/shared", source }],
      scratchPath: "/workspace",
    });
    expect(spec.volumes).toContainEqual({ name: "shared-0", ...source });
    const mounts = spec.containers[0]!.volumeMounts!;
    expect(mounts).toContainEqual({ name: "shared-0", mountPath: "/shared", readOnly: true });
    expect(mounts).toContainEqual({ name: "scratch", mountPath: "/workspace" });
  });

  it("leaves the network to the cluster's policy when asked", () => {
    const spec = build({ networkIsolation: "policy", runtimeClassName: "gvisor" });
    expect(spec.initContainers).toBeUndefined();
    expect(spec.runtimeClassName).toBe("gvisor");
  });
});

describe("replies", () => {
  it("accepts only complete output", () => {
    expect(parseSandboxReply(bytes("3 5\nhello"))).toEqual({ code: 3, stdout: bytes("hello") });
    expect(parseSandboxReply(bytes("0 0\n"))).toEqual({ code: 0, stdout: bytes("") });
    for (const cut of ["", "0", "0 5", "0 5\nhell", "x\nhello"]) {
      expect(parseSandboxReply(bytes(cut))).toBeUndefined();
    }
  });

  it("tells an exit code from a command that never ran", () => {
    expect(readExecStatus({ status: "Success" })).toEqual({ code: 0 });
    const causes = [{ reason: "ExitCode", message: "97" }];
    expect(readExecStatus({ status: "Failure", details: { causes } }).code).toBe(97);
    const failed = readExecStatus({ status: "Failure", message: "container not found" });
    expect(failed).toEqual({ code: undefined, problem: "container not found" });
  });
});
