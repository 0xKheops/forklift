import { program } from "commander";
import { createWsServer } from "../server/node";
import { forklift, wsSource } from "../src";
import { cachedSource } from "../src/cached-source";
import { loadConfig } from "./config.ts";
import { log, logger } from "./log.ts";
import { runFromConfig } from "./runFromConfig.ts";

program
  .name("forklift")
  .argument("[url]", "WebSocket URL of the node to fork")
  .option("-c --config <file>", "use YAML config file")
  .option("-b, --block <block>", "block number or hash to fork from")
  .option("-p, --port <port>", "port to listen on", "3000")
  .option("--cache <dir>", "keep remote reads in <dir> across restarts")
  .option(
    "-l, --log-level <level>",
    "log level (trace|debug|info|warn|error|fatal)",
    process?.env?.LOG_LEVEL ?? "info"
  )
  .action(
    async (
      url: string | undefined,
      opts: {
        block?: string;
        config?: string;
        port: string;
        cache?: string;
        logLevel: string;
      }
    ) => {
      logger.level = opts.logLevel;

      if (opts.config && opts.cache)
        log.warn(
          "--cache is ignored with --config: set `cache:` in the config file"
        );

      const config = opts.config ? await loadConfig(opts.config) : null;
      if (config) {
        return runFromConfig(config);
      }

      if (!url) {
        program.error("error: either <url> or --config <file> is required");
      }

      const atBlock = opts.block
        ? /^\d+$/.test(opts.block)
          ? parseInt(opts.block, 10)
          : opts.block
        : undefined;

      const port = parseInt(opts.port, 10);

      const remote = wsSource(url, { atBlock, logger });
      const source = opts.cache
        ? cachedSource(remote, { dir: opts.cache, logger })
        : remote;
      const f = forklift(source, { logger });
      const server = await createWsServer(f, { port });

      log.info(
        `Forking ${url}${atBlock !== undefined ? ` at block ${atBlock}` : ""}`
      );
      log.info(`Listening on ws://localhost:${server.port}`);
    }
  );

program.parse();
