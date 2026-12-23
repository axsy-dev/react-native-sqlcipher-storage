// Closing, deleting and reopening while an open is still running. Runs main.js
// against real SQLite files, as electron.main.reopen.test.js does, with each
// native step of an open able to be held or failed.
jest.mock("@journeyapps/sqlcipher", () => {
  const sqlite3 = jest.requireActual("sqlite3");
  const control = {connections: [], overlaps: [], onStep: null, closeErrors: 0};
  const step = async (connection, name) => control.onStep?.(connection, name);

  class Database extends sqlite3.Database {
    constructor(file, callback) {
      super(file, (err) =>
        err
          ? callback(err)
          : step(this, "open").then(() => callback(null), callback),
      );
      this.file = file;
      if (control.connections.some((c) => c.open && c.file === file)) {
        control.overlaps.push(file);
      }
      control.connections.push(this);
    }

    run(sql, callback) {
      const name = /^PRAGMA (key|cipher_migrate)/.exec(sql)?.[1];
      const held = () => step(this, name);
      return super.run(sql, function (err) {
        const pass = (e) => callback.call(this, e ?? null);
        if (err || !name) {
          pass(err);
        } else {
          held().then(() => pass(), pass);
        }
      });
    }

    close(callback) {
      if (control.closeErrors > 0) {
        control.closeErrors--;
        setImmediate(() => callback(new Error("SQLITE_BUSY: close refused")));
      } else {
        super.close(callback);
      }
    }
  }
  return {__esModule: true, default: {Database}, control};
});

jest.mock("electron", () => {
  const fs = jest.requireActual("fs");
  const os = jest.requireActual("os");
  const path = jest.requireActual("path");
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "sqlcipher-opening-"));
  return {
    ipcMain: {handle: jest.fn()},
    app: {getPath: jest.fn(() => dir)},
  };
});

import {app, ipcMain} from "electron";
import {existsSync, mkdirSync, rmSync} from "fs";
import path from "path";
import {control} from "@journeyapps/sqlcipher";
import {db} from "../electron/main.js";

jest.setTimeout(10000);

db.main.init();
const handlers = Object.fromEntries(ipcMain.handle.mock.calls);

const opens = [];
const open = (name) => {
  const opening = handlers["sqlite:open"]({}, {name, key: "secret"});
  opens.push(opening);
  return opening;
};
const close = (name) => handlers["sqlite:close"]({}, {path: name});
const remove = (name) => handlers["sqlite:delete"]({}, {path: name});
const closeAll = () => db.main.closeAll();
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

const fileOf = (name) => path.join(app.getPath("userData"), name);
const openHandles = (name) =>
  control.connections.filter(
    (c) => c.open && (!name || c.file === fileOf(name)),
  ).length;
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const isPending = async (promise) => {
  const pending = Symbol("pending");
  return (
    (await Promise.race([promise, sleep(50).then(() => pending)])) === pending
  );
};

// Holds the first open of `name` once `step` has run natively and before
// main.js hears of it: to main.js, the step is still running.
const holds = [];
const hold = (name, step) => {
  const held = {};
  const released = new Promise((resolve) => (held.release = resolve));
  held.reached = new Promise((resolve) => {
    held.onStep = (connection, at) => {
      if (at === step && connection.file === fileOf(name) && !held.used) {
        held.used = true;
        resolve();
        return released;
      }
    };
  });
  holds.push(held);
  return held;
};

let n = 0;
let name;
beforeEach(() => {
  name = `opening-${++n}.db`;
  control.overlaps.length = 0;
  control.onStep = async (connection, at) => {
    await Promise.all(holds.map((held) => held.onStep(connection, at)));
  };
});

afterEach(async () => {
  holds.forEach((held) => held.release());
  holds.length = 0;
  control.closeErrors = 0;
  // Settled and closed here so that a leak fails its own test and not the
  // ones after it.
  await Promise.allSettled(opens.splice(0));
  await closeAll();
  const leaked = control.connections.filter((c) => c.open);
  control.connections.length = 0;
  await Promise.all(leaked.map((c) => new Promise((done) => c.close(done))));
  expect(leaked.length).toBe(0);
});

afterAll(() => rmSync(app.getPath("userData"), {recursive: true, force: true}));

const STEPS = ["open", "key", "cipher_migrate"];

describe.each(STEPS)("while an open is at its %s step", (step) => {
  it.each([
    ["closeAll", closeAll],
    ["close", () => close(name)],
    ["delete", () => remove(name)],
  ])("%s waits for it and closes what it opened", async (_, act) => {
    const held = hold(name, step);
    const opening = open(name);
    await held.reached;

    const closing = act();
    expect(await isPending(closing)).toBe(true);
    held.release();
    await closing;

    expect(openHandles()).toBe(0);
    await expect(opening).resolves.toBeUndefined();
    await expect(exec(name, "SELECT 1")).rejects.toThrow(
      "Database does not exist",
    );
  });

  it("a second open waits for it, and leaves one connection", async () => {
    const held = hold(name, step);
    const first = open(name);
    await held.reached;
    const second = open(name);
    expect(await isPending(second)).toBe(true);
    held.release();
    await Promise.all([first, second]);

    expect(control.overlaps).toEqual([]);
    expect(openHandles(name)).toBe(1);
    expect(await exec(name, "CREATE TABLE t (x)")).toEqual([
      expect.any(Object),
    ]);
  });
});

describe("closeAll with opens in progress", () => {
  it("waits for every one of them, and closes open databases too", async () => {
    const names = STEPS.map((step) => `${step}-${name}`);
    const held = STEPS.map((step, i) => hold(names[i], step));
    await open(name);
    const opening = names.map(open);
    await Promise.all(held.map((h) => h.reached));

    const closing = closeAll();
    for (const h of held) {
      expect(await isPending(closing)).toBe(true);
      h.release();
    }
    await closing;
    expect(openHandles()).toBe(0);
    await Promise.all(opening);
  });

  it("waits for an open that is still closing the previous connection", async () => {
    await open(name);
    const running = exec(
      name,
      "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 3000000) SELECT count(*) FROM c",
    );
    await sleep(20);
    const reopening = open(name);
    await closeAll();
    expect(openHandles()).toBe(0);
    await Promise.all([running, reopening]);
    expect(openHandles()).toBe(0);
    expect(control.overlaps).toEqual([]);
  });

  it("neither waits for nor closes another database opened later", async () => {
    const later = `later-${name}`;
    const first = hold(name, "key");
    const second = hold(later, "key");
    const opening = open(name);
    await first.reached;
    const closing = closeAll();
    const openingLater = open(later);
    await second.reached;

    first.release();
    await closing;
    await opening;
    expect(openHandles(name)).toBe(0);
    expect(openHandles(later)).toBe(1);

    second.release();
    await openingLater;
    expect(await exec(later, "CREATE TABLE t (x)")).toEqual([
      expect.any(Object),
    ]);
  });

  it("neither waits for nor closes the same database opened again later", async () => {
    const first = hold(name, "key");
    const opening = open(name);
    await first.reached;
    const closing = closeAll();
    const second = hold(name, "cipher_migrate");
    // Let the first open past the second hold.
    second.used = true;
    const reopening = open(name);
    first.release();
    await opening;
    second.used = false;
    await second.reached;

    await closing;
    expect(openHandles(name)).toBe(1);
    second.release();
    await reopening;
    expect(control.overlaps).toEqual([]);
    expect(await exec(name, "CREATE TABLE t (x)")).toEqual([
      expect.any(Object),
    ]);
  });
});

// The queue must still know the second open once the first, which it was
// queued behind, has finished.
it.each([
  ["closeAll", closeAll],
  ["close", () => close(name)],
  ["delete", () => remove(name)],
])("%s waits for an open that was queued behind another", async (_, act) => {
  const first = hold(name, "key");
  const opening = open(name);
  await first.reached;
  const second = hold(name, "cipher_migrate");
  // Let the first open past the second hold.
  second.used = true;
  const reopening = open(name);
  first.release();
  await opening;
  second.used = false;
  await second.reached;

  const closing = act();
  expect(await isPending(closing)).toBe(true);
  second.release();
  await closing;
  expect(openHandles()).toBe(0);
  await reopening;
});

describe("an open that fails", () => {
  const failAt = (step) => {
    const {onStep} = control;
    control.onStep = async (connection, at) => {
      await onStep(connection, at);
      if (at === step && connection.file === fileOf(name)) {
        throw new Error(`${step} failed`);
      }
    };
  };

  it.each(["key", "cipher_migrate"])(
    "at %s keeps its error, and closeAll waits for its connection to close",
    async (step) => {
      const held = hold(name, step);
      failAt(step);
      const opening = open(name);
      opening.catch(() => {});
      await held.reached;
      const closing = closeAll();
      expect(await isPending(closing)).toBe(true);
      held.release();
      await expect(closing).resolves.toBeUndefined();
      expect(openHandles()).toBe(0);
      await expect(opening).rejects.toThrow(`${step} failed`);
    },
  );

  it("in SQLite's own open keeps its error, and closeAll resolves", async () => {
    mkdirSync(fileOf(name));
    const opening = open(name);
    opening.catch(() => {});
    await expect(closeAll()).resolves.toBeUndefined();
    await expect(opening).rejects.toThrow("SQLITE_CANTOPEN");
  });

  it("closes its connection even if the first close is refused", async () => {
    failAt("key");
    control.closeErrors = 1;
    await expect(open(name)).rejects.toThrow("key failed");
    expect(openHandles()).toBe(0);
  });

  it("does not stop the opens, closes and deletes behind it", async () => {
    const held = hold(name, "key");
    failAt("key");
    const failing = open(name);
    failing.catch(() => {});
    await held.reached;
    const behind = [close(name), remove(name)];
    control.onStep = null;
    const reopening = open(name);
    held.release();
    await expect(failing).rejects.toThrow("key failed");
    await Promise.all([...behind, reopening]);
    expect(openHandles(name)).toBe(1);
  });
});

it("a database opened while it is being deleted keeps its new file", async () => {
  await open(name);
  await exec(name, "CREATE TABLE t (x)");
  const deleting = remove(name);
  const reopening = open(name);
  await Promise.all([deleting, reopening]);
  expect(existsSync(fileOf(name))).toBe(true);
  expect(await exec(name, "SELECT name FROM sqlite_master")).toEqual([
    expect.objectContaining({rows: []}),
  ]);
});

// Every operation is issued without waiting for the one before it, with
// closeAll at each position. The first native open is held, or not.
const SEQUENCES = [
  ["open", "close", "open"],
  ["open", "open", "close"],
  ["open", "delete", "open"],
  ["open", "close", "open", "open"],
];
const CASES = SEQUENCES.flatMap((sequence) =>
  Array.from({length: sequence.length + 1}, (_, i) => [
    ...sequence.slice(0, i),
    "closeAll",
    ...sequence.slice(i),
  ]),
).flatMap((sequence) => [
  [sequence.join(", "), "held", sequence],
  [sequence.join(", "), "not held", sequence],
]);

it.each(CASES)(
  "%s (first open %s) settles in call order",
  async (_, mode, sequence) => {
    const actions = {open, close, delete: remove, closeAll};
    const held = mode === "held" ? hold(name, "key") : null;
    const issued = sequence.map((action) => actions[action](name));
    if (held) {
      await held.reached;
      held.release();
    }
    await Promise.all(issued);
    expect(control.overlaps).toEqual([]);
    expect(openHandles(name)).toBe(
      sequence[sequence.length - 1] === "open" ? 1 : 0,
    );
  },
);
