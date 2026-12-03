import { afterEach, beforeEach, expect, test } from "bun:test";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

let dir: string;
beforeEach(async () => {
  dir = await mkdtemp(join(tmpdir(), "forklift-cli-"));
});
afterEach(() => rm(dir, { recursive: true, force: true }));

const logsUntilForking = async (args: string[]) => {
  const cli = Bun.spawn(
    [process.execPath, join(import.meta.dir, "cli.ts"), ...args],
    {
      env: { ...process.env, LOG_JSON: "1", LOG_LEVEL: "info" },
      stdout: "pipe",
    }
  );
  const logs: { level: number; msg: string }[] = [];
  let output = "";
  const decoder = new TextDecoder();
  try {
    for await (const chunk of cli.stdout) {
      output += decoder.decode(chunk, { stream: true });
      const lines = output.split("\n");
      output = lines.pop()!;
      logs.push(...lines.map((line) => JSON.parse(line)));
      if (logs.some(({ msg }) => msg.startsWith("Forking"))) return logs;
    }
    return logs;
  } finally {
    cli.kill();
  }
};

test("warns that --cache is ignored when a config file is given", async () => {
  const config = join(dir, "forklift.yml");
  await writeFile(config, "endpoint: ws://127.0.0.1:9\nblock: 1\n");

  const logs = await logsUntilForking([
    "--config",
    config,
    "--cache",
    join(dir, "cache"),
  ]);

  const warnings = logs.filter(({ level }) => level === 40);
  expect(warnings.map(({ msg }) => msg)).toEqual([
    "--cache is ignored with --config: set `cache:` in the config file",
  ]);
}, 10_000);

test("warns that --prefetch is ignored when a config file is given", async () => {
  const config = join(dir, "forklift.yml");
  await writeFile(config, "endpoint: ws://127.0.0.1:9\nblock: 1\n");

  const logs = await logsUntilForking([
    "--config",
    config,
    "--prefetch",
    join(dir, "reads.ndjson"),
  ]);

  const warnings = logs.filter(({ level }) => level === 40);
  expect(warnings.map(({ msg }) => msg)).toEqual([
    "--prefetch is ignored with --config: set `prefetch:` in the config file",
  ]);
}, 10_000);
