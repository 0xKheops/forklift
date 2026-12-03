import { expect, test } from "bun:test";
import { isBuiltin } from "node:module";

test("the package entry bundles for browsers without Node built-ins", async () => {
  const build = await Bun.build({
    entrypoints: [new URL("./index.ts", import.meta.url).pathname],
    target: "browser",
    packages: "external",
    metafile: true,
  });

  const builtins = Object.values(build.metafile!.inputs)
    .flatMap((input) => input.imports)
    .map((imported) => imported.path)
    .filter(isBuiltin);
  expect(builtins).toEqual([]);
});
