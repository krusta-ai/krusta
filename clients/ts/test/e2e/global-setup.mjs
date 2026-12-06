// Global setup of the end-to-end suite (`npm run test:e2e`).
//
// With KRUSTA_E2E_URL set, the tests run against that server (it must be the dev server:
// `cargo run -p krusta-server --example dev_server`). Otherwise this starts the dev server
// with `cargo run`, waits for its `listening on <url>` line and stops it afterwards.
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";

const repoRoot = fileURLToPath(new URL("../../../../", import.meta.url));
const DEV_TOKEN = "dev-token";
// The first run compiles the workspace.
const START_TIMEOUT_MS = 15 * 60 * 1000;

/** @param {import("vitest/node").TestProject} project */
export default async function setup(project) {
  const external = process.env.KRUSTA_E2E_URL;
  if (external) {
    project.provide("e2eUrl", external);
    project.provide("e2eToken", process.env.KRUSTA_E2E_TOKEN ?? DEV_TOKEN);
    return undefined;
  }

  const child = spawn("cargo", ["run", "-q", "-p", "krusta-server", "--example", "dev_server"], {
    cwd: repoRoot,
    env: { ...process.env, KRUSTA_ADDR: "127.0.0.1:0", KRUSTA_API_KEY: DEV_TOKEN },
    stdio: ["ignore", "pipe", "inherit"],
  });

  const listening = new Promise((resolve, reject) => {
    let buffered = "";
    const timer = setTimeout(() => reject(new Error("dev_server did not start in time")), START_TIMEOUT_MS);
    const fail = (error) => {
      clearTimeout(timer);
      reject(error);
    };
    child.on("error", fail);
    child.on("exit", (code, signal) => fail(new Error(`dev_server exited early (code ${code}, signal ${signal})`)));
    child.stdout.setEncoding("utf8");
    child.stdout.on("data", (chunk) => {
      buffered += chunk;
      const match = /^listening on (http:\/\/\S+)$/m.exec(buffered);
      if (match) {
        clearTimeout(timer);
        resolve(match[1]);
      }
    });
  });
  let url;
  try {
    url = await listening;
  } catch (error) {
    child.kill("SIGTERM");
    throw error;
  }
  child.removeAllListeners("exit");
  // Keep draining stdout so the server never blocks on a full pipe.
  child.stdout.resume();

  project.provide("e2eUrl", url);
  project.provide("e2eToken", DEV_TOKEN);

  return async () => {
    if (child.exitCode !== null || child.signalCode !== null) return;
    const exited = new Promise((resolve) => child.once("exit", resolve));
    child.kill("SIGTERM");
    await exited;
  };
}
