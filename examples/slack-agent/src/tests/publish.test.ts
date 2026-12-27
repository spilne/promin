import { afterEach, beforeEach, expect, it, setDefaultTimeout } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Publisher } from "../publish.ts";

// Every step starts git processes, which takes long on a busy machine.
setDefaultTimeout(60_000);

let root: string;
let baseCommit: string;

const sh = (script: string) => {
  const env = { ...process.env, GIT_CONFIG_GLOBAL: "/dev/null", GIT_CONFIG_SYSTEM: "/dev/null" };
  const { stdout, stderr, exitCode } = Bun.spawnSync(["sh", "-ec", script], { cwd: root, env });
  if (exitCode !== 0) throw new Error(stderr.toString());
  return stdout.toString().trim();
};
const as = (name: string) => `git -c user.name=${name} -c user.email=${name}@example.invalid`;

beforeEach(async () => {
  root = await mkdtemp(join(tmpdir(), "promin-publish-"));
  baseCommit = sh(`git init -q -b main work; cd work; echo one > a.txt; git add -A
    ${as("ann")} commit -qm base; git clone -q --bare . ../remote.git; git rev-parse HEAD`);
});
afterEach(() => rm(root, { recursive: true, force: true }));

function publish(content: string) {
  const patch = sh(`cd work; echo ${content} > a.txt; git diff --binary; git checkout -q a.txt`);
  const publisher = new Publisher({ githubApiUrl: "", githubToken: async () => "" });
  const repository = { url: join(root, "remote.git"), branch: "main", directory: "/r" };
  return publisher.publish({
    name: "api",
    repository,
    baseCommit,
    branch: "agent/1",
    patch: Buffer.from(`${patch}\n`),
    title: `Say ${content}`,
    body: "",
  });
}
const published = () => sh("git -C remote.git show agent/1:a.txt");

it("replaces its own branch", async () => {
  expect(await publish("two")).toBe("Pushed branch agent/1 of api.");
  await publish("three");
  expect(published()).toBe("three");
});

it("keeps commits that people pushed to its branch", async () => {
  await publish("two");
  sh(`git clone -q -b agent/1 remote.git review; cd review; echo fixed > a.txt
    ${as("bob")} commit -qam "Fix it"; git push -q`);
  const answer = await publish("three");
  expect(answer).toContain("Not published");
  expect(answer).toContain("agent/1");
  expect(published()).toBe("fixed");
});
