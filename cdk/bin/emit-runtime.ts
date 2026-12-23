import { realpathSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { basename, dirname, join, sep } from "node:path";
import { fileURLToPath } from "node:url";
import process from "node:process";
import { loadEnvironmentConfig } from "../lib/config/config.ts";

const [source, output, ...extra] = process.argv.slice(2);
if (!source || !output || extra.length > 0) {
  process.stderr.write(
    "Usage: npm run config:emit -- <environment.yaml> <runtime.json>\n",
  );
  process.exitCode = 2;
} else {
  try {
    const root = realpathSync(
      process.env.CONFIG_ROOT ||
        fileURLToPath(new URL("../../", import.meta.url)),
    );
    const input = realpathSync(source);
    if (!input.startsWith(root + sep) || !/\.ya?ml$/i.test(input)) {
      throw new Error("Expected a YAML file inside CONFIG_ROOT");
    }
    const target = join(realpathSync(dirname(output)), basename(output));
    const temporary = realpathSync(tmpdir());
    const destination = target.startsWith(temporary + sep) ? temporary : root;
    if (!target.startsWith(destination + sep) || !target.endsWith(".json")) {
      throw new Error(
        "Expected a new JSON file inside CONFIG_ROOT or the temporary directory",
      );
    }
    const { json, sha256 } = loadEnvironmentConfig(input);
    writeFileSync(target, json, { flag: "wx", mode: 0o600 });
    process.stdout.write(sha256 + "\n");
  } catch (error) {
    process.stderr.write(
      (error instanceof Error ? error.message : String(error)) + "\n",
    );
    process.exitCode = 1;
  }
}
