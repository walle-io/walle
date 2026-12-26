import type { ChildProcess } from "node:child_process";
import { execFile, spawn } from "node:child_process";
import {
  appendFileSync,
  closeSync,
  mkdirSync,
  mkdtempSync,
  openSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

/**
 * The stack one e2e mode runs against: Postgres 17 in Docker (the system DB and a source DB with a
 * table `public.orders`), for `oidc` also Dex, and a real `target/debug/walle`. Nothing here is
 * mocked; the debug binary serves `ui/dist` from disk, so `bun run build` comes first.
 */
export type Mode = "none" | "tokens" | "oidc";

export interface DexUserLogin {
  email: string;
  password: string;
}

export interface Stack {
  /** The API and UI origin, `http://127.0.0.1:<port>`. */
  baseURL: string;
  /** Dex's issuer, `oidc` only. */
  dex?: { alice: DexUserLogin; bob: DexUserLogin; issuer: string };
  mode: Mode;
  /** Runs a query in walle's system database; its rows, a line each, the columns separated by `|`. */
  querySystem: (q: string) => Promise<string[]>;
  /** Runs SQL in the source database (`app`) as the superuser. */
  sql: (q: string) => Promise<void>;
  stop: () => Promise<void>;
  /** The API tokens of `tokens` and `oidc` (`operator` reads row data, `viewer` does not). */
  tokens: { operator?: string; viewer?: string };
}

/** Dex, by digest: the same one as `walle_testkit::dex::IMAGE` (`just ui-e2e` checks they match). */
export const DEX_IMAGE =
  "ghcr.io/dexidp/dex:v2.46.1@sha256:65b72ca0f4b0bf6d4ada84ec21da8851782563404ac7b8f926923d27ceced9ab";
const POSTGRES_IMAGE = "postgres:17";
const LABEL = "walle.e2e";
const OIDC_SECRET = "walle-e2e-secret";
const DB_PASSWORD = "postgres";

const UI_DIR = resolve(import.meta.dir, "..");
const WALLE_BIN = resolve(UI_DIR, "../target/debug/walle");
export const RESULTS_DIR = resolve(UI_DIR, "test-results");
const PIDS_FILE = join(RESULTS_DIR, "stack-pids.txt");

const ALICE = {
  email: "alice@example.com",
  password: "alice-test-password",
  hash: "$2a$10$Z4Me9Py9aWC8ZRuy1U6qZekW26.OEdffleyayFDcGVKSkYMhW6CfC",
};
const BOB = {
  email: "bob@example.com",
  password: "bob-test-password",
  hash: "$2a$10$1v744i7cMKcy0jBzXZl.SeNySRO.B9oWR2GmxEuRRY3Zp16txyZoe",
};

function run(
  file: string,
  args: string[],
  options: { cwd?: string; input?: string } = {}
): Promise<string> {
  return new Promise((done, fail) => {
    const child = execFile(
      file,
      args,
      { cwd: options.cwd, maxBuffer: 16 * 1024 * 1024 },
      (error, stdout, stderr) => {
        if (error) {
          fail(
            new Error(
              `${file} ${args.join(" ")} failed: ${error.message}\n${stderr}`
            )
          );
          return;
        }
        done(stdout);
      }
    );
    if (options.input !== undefined) {
      child.stdin?.end(options.input);
    }
  });
}

function sleep(ms: number): Promise<void> {
  return new Promise((done) => setTimeout(done, ms));
}

/** Polls `check` until it returns without throwing, for at most `timeoutMs`. */
async function until(
  what: string,
  timeoutMs: number,
  check: () => Promise<void>
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  let last: unknown;
  while (Date.now() < deadline) {
    try {
      await check();
      return;
    } catch (error) {
      last = error;
      await sleep(250);
    }
  }
  throw new Error(`timed out waiting for ${what}: ${String(last)}`);
}

/** The element `ui/index.html` mounts the app into; the placeholder page has none. */
const APP_ROOT = '<div id="root">';

/**
 * Fails loudly when walle serves the placeholder page instead of the app: a binary built before
 * `ui/dist` existed embeds the placeholder's path, and every spec would then fail obscurely.
 */
async function assertRealUi(baseURL: string): Promise<void> {
  const response = await fetch(`${baseURL}/`, {
    headers: { Accept: "text/html" },
  });
  const html = await response.text();
  if (!html.includes(APP_ROOT)) {
    throw new Error(
      `walle at ${baseURL} serves the placeholder page, not the web UI (no ${APP_ROOT} in GET /): ` +
        "build ui/dist (bun run build) before `cargo build -p walle`"
    );
  }
}

function freePort(): Promise<number> {
  return new Promise((done, fail) => {
    const server = createServer();
    server.once("error", fail);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      const port = typeof address === "object" && address ? address.port : 0;
      server.close(() => done(port));
    });
  });
}

function runLabel(): string {
  return process.env.WALLE_E2E_RUN ?? "local";
}

async function startPostgres(): Promise<{
  id: string;
  sql: (database: string, q: string) => Promise<string>;
}> {
  const id = (
    await run("docker", [
      "run",
      "-d",
      "--rm",
      "--label",
      `${LABEL}=${runLabel()}`,
      "-p",
      "127.0.0.1::5432",
      "-e",
      `POSTGRES_PASSWORD=${DB_PASSWORD}`,
      POSTGRES_IMAGE,
      "-c",
      "wal_level=logical",
      "-c",
      "max_wal_senders=16",
      "-c",
      "max_replication_slots=16",
      "-c",
      "fsync=off",
    ])
  ).trim();
  const sql = (database: string, q: string) =>
    run(
      "docker",
      [
        "exec",
        "-i",
        id,
        "psql",
        "-h",
        "127.0.0.1",
        "-U",
        "postgres",
        "-d",
        database,
        "-v",
        "ON_ERROR_STOP=1",
        "-qAt",
        "-f",
        "-",
      ],
      { input: q }
    );
  // The image's init server listens on the socket only, so a TCP answer is the final server.
  await until("postgres", 60_000, async () => {
    await sql("postgres", "select 1;");
  });
  return { id, sql };
}

async function containerHostPort(
  id: string,
  containerPort: number
): Promise<number> {
  const out = await run("docker", ["port", id, `${containerPort}/tcp`]);
  const line = out.split("\n").find((l) => l.startsWith("127.0.0.1:"));
  const port = Number(line?.split(":").at(-1));
  if (!Number.isInteger(port)) {
    throw new Error(`no host port for ${id}: ${out}`);
  }
  return port;
}

async function startDex(
  port: number,
  apiOrigin: string
): Promise<{ id: string; issuer: string }> {
  const issuer = `http://127.0.0.1:${port}/dex`;
  const config = `issuer: ${issuer}
storage:
  type: memory
web:
  http: 0.0.0.0:5556
oauth2:
  skipApprovalScreen: true
  responseTypes: [code]
enablePasswordDB: true
staticClients:
  - id: walle
    name: walle
    secret: ${OIDC_SECRET}
    redirectURIs: ['${apiOrigin}/auth/callback']
    postLogoutRedirectURIs: ['${apiOrigin}/signed-out']
staticPasswords:
  - email: '${ALICE.email}'
    hash: '${ALICE.hash}'
    username: 'alice'
    userID: 'alice-id'
    groups: ['walle-operators']
  - email: '${BOB.email}'
    hash: '${BOB.hash}'
    username: 'bob'
    userID: 'bob-id'
    groups: []
`;
  const dir = mkdtempSync(join(tmpdir(), "walle-e2e-dex-"));
  const file = join(dir, "walle.yaml");
  writeFileSync(file, config);
  const id = (
    await run("docker", [
      "create",
      "--label",
      `${LABEL}=${runLabel()}`,
      "-p",
      `127.0.0.1:${port}:5556`,
      "-e",
      "DEX_SESSIONS_ENABLED=true",
      DEX_IMAGE,
      "dex",
      "serve",
      "/etc/dex/walle.yaml",
    ])
  ).trim();
  await run("docker", ["cp", file, `${id}:/etc/dex/walle.yaml`]);
  rmSync(dir, { recursive: true, force: true });
  await run("docker", ["start", id]);
  await until("dex discovery", 60_000, async () => {
    const response = await fetch(`${issuer}/.well-known/openid-configuration`);
    if (!response.ok) {
      throw new Error(`status ${response.status}`);
    }
  });
  return { id, issuer };
}

async function makeToken(
  id: string,
  role: "viewer" | "operator",
  dataRead: boolean
): Promise<{ hash: string; token: string }> {
  const out = await run(WALLE_BIN, [
    "token",
    "create",
    "--id",
    id,
    "--role",
    role,
    ...(dataRead ? ["--data-read"] : []),
  ]);
  const token = /^token: (\S+)/mu.exec(out)?.[1];
  const hash = /hash: "([^"]+)"/u.exec(out)?.[1];
  if (!(token && hash)) {
    throw new Error("walle token create printed no token or hash");
  }
  return { hash, token };
}

async function makeSessionKey(): Promise<string> {
  // The bare key on stdout (the hint goes to stderr).
  const key = (await run(WALLE_BIN, ["session-key"])).trim();
  if (key === "" || /\s/u.test(key)) {
    throw new Error("walle session-key printed no key");
  }
  return key;
}

function remember(pid: number | undefined): void {
  if (pid !== undefined) {
    mkdirSync(RESULTS_DIR, { recursive: true });
    appendFileSync(PIDS_FILE, `${pid}\n`);
  }
}

/** Kills every walle this suite started that is still running, and removes every container it labelled. */
export async function cleanUpAll(): Promise<void> {
  try {
    for (const line of readFileSync(PIDS_FILE, "utf8").split("\n")) {
      const pid = Number(line);
      if (Number.isInteger(pid) && pid > 0) {
        try {
          process.kill(pid, "SIGKILL");
        } catch {
          // already gone
        }
      }
    }
    rmSync(PIDS_FILE, { force: true });
  } catch {
    // no pids file: nothing was started
  }
  const ids = (
    await run("docker", ["ps", "-aq", "--filter", `label=${LABEL}`]).catch(
      () => ""
    )
  )
    .split("\n")
    .filter(Boolean);
  if (ids.length > 0) {
    await run("docker", ["rm", "-f", ...ids]).catch(() => undefined);
  }
}

function exited(child: ChildProcess): Promise<void> {
  return new Promise((done) => {
    if (child.exitCode !== null || child.signalCode !== null) {
      done();
      return;
    }
    child.once("exit", () => done());
  });
}

/**
 * Starts the stack of `mode` and waits until walle answers `/readyz` on its admin listener. walle
 * runs `e2e/configs/<config>.yaml` (default: the mode's own), which may use the mode's variables.
 * `stop()` ends walle (SIGTERM, then SIGKILL after 30 s) and removes the containers.
 */
export async function startStack(
  mode: Mode,
  config: string = mode
): Promise<Stack> {
  mkdirSync(RESULTS_DIR, { recursive: true });
  const [apiPort, adminPort, dexPort] = await Promise.all([
    freePort(),
    freePort(),
    freePort(),
  ]);
  const baseURL = `http://127.0.0.1:${apiPort}`;
  const containers: string[] = [];
  let walle: ChildProcess | undefined;
  const stop = async () => {
    if (walle && walle.exitCode === null) {
      walle.kill("SIGTERM");
      await Promise.race([exited(walle), sleep(30_000)]);
      walle.kill("SIGKILL");
    }
    if (containers.length > 0) {
      await run("docker", ["rm", "-f", ...containers]).catch(() => undefined);
    }
  };

  try {
    const pg = await startPostgres();
    containers.push(pg.id);
    await pg.sql("postgres", "create database walle; create database app;");
    await pg.sql(
      "app",
      `create table public.orders (
         id bigserial primary key,
         customer text not null,
         total numeric(10, 2) not null
       );
       create publication walle_pub for table public.orders;
       insert into public.orders (customer, total)
         select 'seed-' || n, n from generate_series(1, 2000) as n;`
    );
    const pgPort = await containerHostPort(pg.id, 5432);
    const url = (db: string) =>
      `postgres://postgres:${DB_PASSWORD}@127.0.0.1:${pgPort}/${db}`;

    const env: Record<string, string> = {
      ...(process.env as Record<string, string>),
      WALLE_E2E_ADMIN_PORT: String(adminPort),
      WALLE_E2E_API_PORT: String(apiPort),
      WALLE_E2E_SOURCE_DB: url("app"),
      WALLE_E2E_SYSTEM_DB: url("walle"),
      WALLE_LOG: "info",
    };
    const tokens: Stack["tokens"] = {};
    let dex: Stack["dex"];
    if (mode !== "none") {
      env.WALLE_E2E_SESSION_KEY = await makeSessionKey();
      const operator = await makeToken("operator", "operator", true);
      env.WALLE_E2E_TOKEN_OPERATOR_HASH = operator.hash;
      tokens.operator = operator.token;
    }
    if (mode === "tokens") {
      const viewer = await makeToken("viewer", "viewer", false);
      env.WALLE_E2E_TOKEN_VIEWER_HASH = viewer.hash;
      tokens.viewer = viewer.token;
    }
    if (mode === "oidc") {
      const started = await startDex(dexPort, baseURL);
      containers.push(started.id);
      env.WALLE_E2E_OIDC_ISSUER = started.issuer;
      env.WALLE_E2E_OIDC_SECRET = OIDC_SECRET;
      dex = { alice: ALICE, bob: BOB, issuer: started.issuer };
    }

    const logPath = join(RESULTS_DIR, `walle-${config}.log`);
    const log = openSync(logPath, "w");
    walle = spawn(
      WALLE_BIN,
      ["--config", join(UI_DIR, "e2e/configs", `${config}.yaml`)],
      { cwd: UI_DIR, env, stdio: ["ignore", log, log] }
    );
    closeSync(log);
    remember(walle.pid);
    const failed = new Promise<never>((_, fail) => {
      walle?.once("exit", (code) =>
        fail(new Error(`walle exited with ${code}; see ${logPath}`))
      );
    });
    failed.catch(() => undefined);
    await Promise.race([
      failed,
      until("walle /readyz", 120_000, async () => {
        const response = await fetch(`http://127.0.0.1:${adminPort}/readyz`);
        if (!response.ok) {
          throw new Error(`status ${response.status}`);
        }
      }),
    ]);
    await assertRealUi(baseURL);

    return {
      baseURL,
      dex,
      mode,
      querySystem: async (q) =>
        (await pg.sql("walle", q)).split("\n").filter(Boolean),
      sql: async (q) => {
        await pg.sql("app", q);
      },
      stop,
      tokens,
    };
  } catch (error) {
    await stop();
    throw error;
  }
}
