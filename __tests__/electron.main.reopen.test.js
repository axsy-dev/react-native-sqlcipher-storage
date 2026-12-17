// Runs main.js against a real SQLite file. Plain sqlite3 stands in for
// @journeyapps/sqlcipher: same node-sqlite3 API and locking, and its prebuilt
// binary loads without OpenSSL 1.1. PRAGMA key is a no-op on it.
jest.mock("@journeyapps/sqlcipher", () => ({
  __esModule: true,
  default: jest.requireActual("sqlite3"),
}));

jest.mock("electron", () => {
  const fs = jest.requireActual("fs");
  const os = jest.requireActual("os");
  const path = jest.requireActual("path");
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "sqlcipher-reopen-"));
  return {
    ipcMain: {handle: jest.fn()},
    app: {getPath: jest.fn(() => dir)},
  };
});

import {app, ipcMain} from "electron";
import {rmSync} from "fs";
import {db} from "../electron/main.js";

jest.setTimeout(30000);

db.main.init();
const handlers = Object.fromEntries(ipcMain.handle.mock.calls);

const open = (name) => handlers["sqlite:open"]({}, {name, key: "secret"});
const exec = async (name, ...sqls) => {
  const results = await handlers["sqlite:backgroundExecuteSqlBatch"](
    {},
    {
      dbargs: {dbname: name},
      executes: sqls.map((sql, i) => ({qid: String(i), sql, params: []})),
    },
  );
  return results.map((r) => (r.type === "success" ? r.result : r.message));
};
const count = async (name) =>
  (await exec(name, "SELECT count(*) AS n FROM t"))[0].rows[0].n;

let n = 0;
let name;
beforeEach(async () => {
  name = `reopen-${++n}.db`;
  await open(name);
  await exec(name, "CREATE TABLE t (x INTEGER)", "INSERT INTO t VALUES (1)");
});

afterEach(() => db.main.closeAll());

afterAll(() => rmSync(app.getPath("userData"), {recursive: true, force: true}));

// The renderer sends BEGIN, its statements and COMMIT as separate batches, so a
// reload can land between any two of them.
describe("reopening a database the renderer never closed", () => {
  it("writes after a reopen with no transaction open", async () => {
    await open(name);
    expect(await exec(name, "INSERT INTO t VALUES (2)")).toEqual([
      expect.objectContaining({rowsAffected: 1}),
    ]);
    expect(await count(name)).toBe(2);
  });

  it("writes after a reopen mid-transaction, and drops the abandoned transaction", async () => {
    await exec(name, "BEGIN", "INSERT INTO t VALUES (2)");
    await open(name);
    expect(await exec(name, "INSERT INTO t VALUES (3)")).toEqual([
      expect.objectContaining({rowsAffected: 1}),
    ]);
    expect(await count(name)).toBe(2);
  });

  it("writes after a reopen mid-transaction that has not written yet", async () => {
    await exec(name, "BEGIN IMMEDIATE");
    await open(name);
    expect(await exec(name, "INSERT INTO t VALUES (2)")).toEqual([
      expect.objectContaining({rowsAffected: 1}),
    ]);
  });

  it("can begin and commit a new transaction after the reopen", async () => {
    await exec(name, "BEGIN", "INSERT INTO t VALUES (2)");
    await open(name);
    const results = await exec(
      name,
      "BEGIN",
      "INSERT INTO t VALUES (3)",
      "COMMIT",
    );
    expect(results.every((r) => typeof r === "object")).toBe(true);
    expect(await count(name)).toBe(2);
  });

  it("reopening one database leaves the others' connections alone", async () => {
    const other = `${name}.other.db`;
    await open(other);
    await exec(
      other,
      "CREATE TABLE t (x INTEGER)",
      "BEGIN",
      "INSERT INTO t VALUES (1)",
    );
    await exec(name, "BEGIN", "INSERT INTO t VALUES (2)");
    await open(name);
    expect(await exec(name, "INSERT INTO t VALUES (3)")).toEqual([
      expect.objectContaining({rowsAffected: 1}),
    ]);
    expect(await exec(other, "COMMIT")).toEqual([expect.any(Object)]);
    expect(await count(other)).toBe(1);
  });
});

describe("closeAll", () => {
  it("closes every database mid-transaction so a reopen can write", async () => {
    const other = `${name}.other.db`;
    await open(other);
    await exec(other, "CREATE TABLE t (x INTEGER)");
    await exec(name, "BEGIN", "INSERT INTO t VALUES (2)");
    await exec(other, "BEGIN", "INSERT INTO t VALUES (1)");

    await db.main.closeAll();
    await expect(exec(name, "SELECT 1")).rejects.toThrow(
      "Database does not exist",
    );

    await open(name);
    await open(other);
    expect(await exec(name, "INSERT INTO t VALUES (3)")).toEqual([
      expect.objectContaining({rowsAffected: 1}),
    ]);
    expect(await exec(other, "INSERT INTO t VALUES (2)")).toEqual([
      expect.objectContaining({rowsAffected: 1}),
    ]);
    expect(await count(name)).toBe(2);
    expect(await count(other)).toBe(1);
  });
});

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
// About 1 s on a laptop: long enough to be running when the close comes.
const SLOW =
  "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 5000000) SELECT count(*) AS n FROM c";
const ENDLESS =
  "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT count(*) AS n FROM c";

// node-sqlite3 refuses to close a connection while a statement is
// unfinalized, which it is for as long as a batch runs. The renderer is
// usually mid-batch when it reloads.
describe("closing while a batch is running", () => {
  it("closeAll waits for the batch, so a reopen can write", async () => {
    await exec(name, "BEGIN", "INSERT INTO t VALUES (2)");
    const running = exec(name, SLOW);
    await sleep(50);
    await db.main.closeAll();
    await running;
    await open(name);
    expect(await exec(name, "INSERT INTO t VALUES (3)")).toEqual([
      expect.objectContaining({rowsAffected: 1}),
    ]);
    expect(await count(name)).toBe(2);
  });

  it("a reopen waits for the batch, so it can write", async () => {
    await exec(name, "BEGIN", "INSERT INTO t VALUES (2)");
    const running = exec(name, SLOW);
    await sleep(50);
    await open(name);
    expect(await exec(name, "INSERT INTO t VALUES (3)")).toEqual([
      expect.objectContaining({rowsAffected: 1}),
    ]);
    await running;
    expect(await count(name)).toBe(2);
  });

  it("the rest of a running batch is dropped, not run on the closed connection", async () => {
    const running = exec(name, SLOW, "INSERT INTO t VALUES (9)");
    await sleep(50);
    await db.main.closeAll();
    const [slow, insert] = await running;
    expect(slow).toEqual(expect.objectContaining({rows: [{n: 5000000}]}));
    expect(insert).toBe("Database was closed");
    await open(name);
    expect(await count(name)).toBe(1);
  });

  it("a statement still running at the deadline is interrupted, then the close completes", async () => {
    const warn = jest.spyOn(console, "warn").mockImplementation(() => {});
    await exec(name, "BEGIN", "INSERT INTO t VALUES (2)");
    const running = exec(name, ENDLESS);
    await sleep(50);
    const started = Date.now();
    await db.main.closeAll();
    expect(Date.now() - started).toBeGreaterThanOrEqual(4500);
    expect(Date.now() - started).toBeLessThan(9000);
    expect((await running)[0]).toMatch(/interrupt/i);
    await open(name);
    expect(await exec(name, "INSERT INTO t VALUES (3)")).toEqual([
      expect.objectContaining({rowsAffected: 1}),
    ]);
    expect(await count(name)).toBe(2);
    warn.mockRestore();
  });
});
