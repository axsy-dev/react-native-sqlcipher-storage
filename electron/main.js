import {ipcMain, app} from "electron";
import sqlite3 from "@journeyapps/sqlcipher";
import path from "path";
import {existsSync, unlinkSync} from "fs";
import {createHash} from "crypto";

/**
 * @import {Database, Statement, RunResult} from "@journeyapps/sqlcipher"
 *
 * @typedef {object} RunResultWithRows
 * @prop {number} lastID
 * @prop {number} changes
 * @prop {Array<any>} rows
 */

// node-sqlite3 defaults to 1 s. Gives a write more room when another connection
// to the same file (one still closing, or another process) holds the lock.
const BUSY_TIMEOUT_MS = 5000;
// How long a close waits for in-flight batches, retrying, before it interrupts.
const CLOSE_TIMEOUT_MS = 5000;

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const keyHash = (key) =>
  key ? createHash("sha256").update(key).digest("hex") : "";

class SQLite {
  /**
   * @type {Map<string, AsyncDatabase>}
   * @private
   */
  #databases = new Map();

  /**
   * The last open, close or delete queued for each name, until it settles.
   * @type {Map<string, {done: Promise<any>, isClose: boolean}>}
   * @private
   */
  #queues = new Map();

  /**
   * @type {string}
   * @private
   */
  #dbLocation = app.getPath("userData");

  /**
   * @param {object} options
   * @returns {string}
   */
  #dbKey(options) {
    return options.name ?? options.path ?? options.dbargs?.dbname;
  }

  /**
   * @param {string} name
   * @returns {string}
   */
  #safePath(name) {
    const resolved = path.resolve(path.join(this.#dbLocation, name));
    if (!resolved.startsWith(this.#dbLocation + path.sep) && resolved !== this.#dbLocation) {
      throw new Error("Invalid database name: path traversal detected");
    }
    return resolved;
  }

  /**
   * @param {Event} event
   * @param {{name: string, key: string}} options
   * @returns {Promise<void>}
   */
  open = async (event, options) => {
    const openPath = this.#safePath(options.name);
    const name = this.#dbKey(options);
    await this.#enqueue(name, () => this.#open(name, openPath, options));
  };

  /**
   * Runs `work` once every earlier open, close and delete of `name` has
   * settled, or at once if there are none. An open takes several native calls,
   * and its connection is in `#databases` only after the last one: anything
   * that looked there in between would miss it. In call order, a close sees
   * what every earlier open left, and never what a later one opens.
   * `work` must not enqueue on the same name: it would wait for itself.
   * @template T
   * @param {string} name
   * @param {() => Promise<T>} work
   * @param {boolean} [isClose]
   * @returns {Promise<T>}
   */
  #enqueue(name, work, isClose = false) {
    const previous = this.#queues.get(name)?.done;
    const done = previous ? previous.then(work, work) : work();
    const entry = {done, isClose};
    this.#queues.set(name, entry);
    const settled = () => {
      if (this.#queues.get(name) === entry) {
        this.#queues.delete(name);
      }
    };
    done.then(settled, settled);
    return done;
  }

  /**
   * Closes back to back share one attempt.
   * @param {string} name
   * @returns {Promise<{closed: boolean, error?: unknown}>}
   */
  #enqueueClose(name) {
    const last = this.#queues.get(name);
    return last?.isClose
      ? last.done
      : this.#enqueue(name, () => this.#close(name), true);
  }

  /**
   * @param {string} name
   * @param {string} openPath
   * @param {{key?: string, migrate?: boolean}} options
   * @returns {Promise<void>}
   */
  async #open(name, openPath, options) {
    // A renderer reload reopens its databases without closing them. Left open,
    // the old connection keeps any transaction it was in, and its write lock
    // makes every write on a second connection fail with SQLITE_BUSY.
    const previous = this.#databases.get(name);
    if (previous && !(await this.#close(name)).closed) {
      await this.#reuse(name, previous, options);
      return;
    }
    const db = await AsyncDatabase.newDatabase(openPath);
    try {
      db.configure("busyTimeout", BUSY_TIMEOUT_MS);
      if (options.key) {
        const escapedKey = options.key.replace(/'/g, "''");
        await db.run(`PRAGMA key = '${escapedKey}'`);
        if (options.migrate !== false) {
          await db.run("PRAGMA cipher_migrate");
        }
      }
      db.keyHash = keyHash(options.key);
      this.#databases.set(name, db);
    } catch (err) {
      // Tracked, so that if it will not close now a later close tries again.
      this.#databases.set(name, db);
      await this.#close(name);
      throw err;
    }
  }

  /**
   * The previous connection would not close. A second connection to the file
   * is the bug this guards against, so hand the caller the old one instead,
   * as the iOS and Android plugins do, with its abandoned transaction rolled
   * back.
   * @param {string} name
   * @param {AsyncDatabase} db
   * @param {{key?: string}} options
   * @returns {Promise<void>}
   */
  async #reuse(name, db, options) {
    if (db.keyHash !== keyHash(options.key)) {
      throw new Error(
        `Cannot reopen ${name} with a different key: its previous connection could not be closed`,
      );
    }
    console.error(
      `[sqlcipher] reusing the connection to ${name}, which could not be closed`,
    );
    db.closing = false;
    try {
      await db.run("ROLLBACK");
    } catch (err) {
      // "no transaction is active" is the usual answer.
    }
  }

  /**
   * @param {Event} event
   * @param {{path: string}} options
   * @returns {Promise<void>}
   */
  close = async (event, options) => {
    const {closed, error} = await this.#enqueueClose(this.#dbKey(options));
    if (!closed) {
      throw error;
    }
  };

  /**
   * Closes every open database, rolling back any transaction left open, and
   * waits for the opens in progress to close those too. Opens that start later
   * are neither waited for nor closed. Call it before reloading the renderer
   * that opened them, and before quitting: Electron aborts if Node goes away
   * while a native call is running. Never rejects: a database that will not
   * close is logged and stays tracked, and the next `open` of it reuses that
   * connection.
   * @returns {Promise<void>}
   */
  closeAll = async () => {
    const names = new Set([...this.#databases.keys(), ...this.#queues.keys()]);
    await Promise.all([...names].map((name) => this.#enqueueClose(name)));
  };

  /**
   * Closes `key`'s connection and forgets it, or keeps tracking it if it will
   * not close. Call it from queued work only.
   * @param {string} key
   * @returns {Promise<{closed: boolean, error?: unknown}>}
   */
  async #close(key) {
    const db = this.#databases.get(key);
    return db ? this.#closeConnection(key, db) : {closed: true};
  }

  /**
   * node-sqlite3 refuses to close while a statement is unfinalized, which is
   * the case whenever a batch is running, and it queues a close behind a
   * running statement. So: stop batches at their next statement, wait for the
   * running one, interrupt it at the deadline, and only then close, retrying
   * with a short backoff.
   * @param {string} key
   * @param {AsyncDatabase} db
   * @returns {Promise<{closed: boolean, error?: unknown}>}
   */
  async #closeConnection(key, db) {
    db.closing = true;
    db.generation++;
    const deadline = Date.now() + CLOSE_TIMEOUT_MS;
    let error;
    if (!(await db.drain(deadline))) {
      console.warn(
        `[sqlcipher] closing ${key}: interrupting its running statement`,
      );
      try {
        db.interrupt();
      } catch (err) {
        error = err;
      }
      if (!(await db.drain(Date.now() + 1000))) {
        error ??= new Error("a statement is still running after an interrupt");
        return this.#closeFailed(key, error);
      }
    }
    const closeDeadline = Math.max(deadline, Date.now() + 1000);
    for (let backoff = 25; ; backoff = Math.min(backoff * 2, 400)) {
      try {
        await db.close();
        if (this.#databases.get(key) === db) {
          this.#databases.delete(key);
        }
        return {closed: true};
      } catch (err) {
        error = err;
      }
      if (Date.now() + backoff >= closeDeadline) {
        return this.#closeFailed(key, error);
      }
      await sleep(backoff);
    }
  }

  /**
   * @param {string} key
   * @param {unknown} error
   * @returns {{closed: false, error: unknown}}
   */
  #closeFailed(key, error) {
    console.error(
      `[sqlcipher] could not close ${key}; keeping the connection. A reopen will reuse it.`,
      error,
    );
    return {closed: false, error};
  }

  /**
   * @param {Event} event
   * @param {{path: string}} options
   */
  delete = async (event, options) => {
    const key = this.#dbKey(options);
    await this.#enqueue(key, async () => {
      const {closed, error} = await this.#close(key);
      if (!closed) {
        throw error;
      }
      this.#deleteDatabase(key);
    });
  };

  /**
   * @param {Event} event
   * @param {{dbargs: {dbname: string}, executes: Array<{qid: string, sql: string, params: any[]}>}} options
   * @returns {Promise<{
   *  qid: string,
   *  type: "success" | "error",
   *  result: string | {
   *    rowsAffected: number,
   *    rows: any[]
   *  }
   * }[]>}
   */
  backgroundExecuteSqlBatch = async (event, options) => {
    const db = this.#databases.get(this.#dbKey(options));
    if (!db || db.closing) {
      throw new Error("Database does not exist");
    }
    return db.track(this.#executeBatch(db, options.executes));
  };

  /**
   * @param {AsyncDatabase} db
   * @param {Array<{qid: string, sql: string, params: any[]}>} executes
   */
  async #executeBatch(db, executes) {
    const results = [];
    const generation = db.generation;

    for (const e of executes) {
      const execute = e;
      const qid = execute.qid;
      const sql = execute.sql;
      const params = execute.params;

      let resultInfo = {qid};

      if (db.generation !== generation) {
        // Closed (or reopened) under this batch: run nothing more of it.
        const message = "Database was closed";
        results.push({...resultInfo, type: "error", message, result: message});
        continue;
      }

      try {
        const {rows, rowsAffected, insertId} = await this.#all(db, sql, params);

        const hasInsertId = rowsAffected > 0 && insertId !== 0;

        resultInfo = {
          ...resultInfo,
          type: "success",
          result: {
            rowsAffected,
            rows,
          },
        };
        if (hasInsertId) {
          resultInfo.result.insertId = insertId;
        }
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        resultInfo = {
          ...resultInfo,
          type: "error",
          message,
          result: message,
        };
      }

      results.push(resultInfo);
    }

    return results;
  }

  /**
   * @param {AsyncDatabase} db
   * @param {string} sql
   * @param {any[]} params
   * @returns {Promise<{rows: any[], rowsAffected: number, insertId: number}>}
   */
  async #all(db, sql, params) {
    const statement = await db.prepare(sql);
    try {
      let result;

      const trimmed = sql.trimStart().toLowerCase();
      const cteDmlPattern = /^with\s+.+\)\s*(insert|update|delete)\s/is;
      const returnsRows =
        trimmed.startsWith("select") ||
        trimmed.startsWith("pragma") ||
        trimmed.startsWith("explain") ||
        (trimmed.startsWith("with") && !cteDmlPattern.test(trimmed));

      if (returnsRows) {
        const all = await statement.all(params);
        result = {
          rowsAffected: all.changes,
          insertId: all.lastID,
          rows: all.rows,
        };
      } else {
        const all = await statement.run(params);
        result = {
          rowsAffected: all.changes,
          insertId: all.lastID,
          rows: [],
        };
      }

      return result;
    } finally {
      await statement.finalize();
    }
  }

  /**
   * @param {string} dbname
   */
  #deleteDatabase(dbname) {
    const dbPath = this.#safePath(dbname);
    if (existsSync(dbPath)) {
      unlinkSync(dbPath);
    }
  }
}

class AsyncDatabase {
  /**
   * @type {Database}
   */
  #db;

  /**
   * Batches running on this connection.
   * @type {Set<Promise<unknown>>}
   */
  #inflight = new Set();

  /** Set while a close is in progress, and after one fails until a reopen. */
  closing = false;

  /** Bumped by each close, so a running batch stops at its next statement. */
  generation = 0;

  /** @type {string} */
  keyHash = "";

  /**
   * @param {Database} db
   */
  constructor(db) {
    /**
     * @type {Database}
     */
    this.#db = db;
  }

  /**
   * @param {string} openPath
   * @returns {Promise<AsyncDatabase>}
   */
  static newDatabase(openPath) {
    return new Promise((resolve, reject) => {
      const db = new sqlite3.Database(openPath, (err) => {
        if (err) {
          reject(err);
        } else {
          resolve(new AsyncDatabase(db));
        }
      });
    });
  }

  /**
   * @param {string} sql
   * @returns {{Promise<RunResult>}}
   */
  run(sql) {
    return new Promise((resolve, reject) => {
      this.#db.run(sql, function (err) {
        if (err) {
          reject(err);
        } else {
          resolve(this);
        }
      });
    });
  }

  /**
   * @template T
   * @param {Promise<T>} work
   * @returns {Promise<T>}
   */
  track(work) {
    this.#inflight.add(work);
    const done = () => this.#inflight.delete(work);
    work.then(done, done);
    return work;
  }

  /**
   * Waits until no tracked batch is running, or until `deadline`.
   * @param {number} deadline
   * @returns {Promise<boolean>} whether it drained
   */
  async drain(deadline) {
    while (this.#inflight.size > 0) {
      const remaining = deadline - Date.now();
      if (remaining <= 0) {
        return false;
      }
      await Promise.race([
        Promise.allSettled([...this.#inflight]),
        sleep(remaining),
      ]);
    }
    return true;
  }

  interrupt() {
    this.#db.interrupt();
  }

  /**
   * @param {"busyTimeout"} option
   * @param {number} value
   */
  configure(option, value) {
    this.#db.configure(option, value);
  }

  /**
   * @returns {Promise<void>}
   */
  close() {
    return new Promise((resolve, reject) => {
      this.#db.close((err) => {
        if (err) {
          reject(err);
        } else {
          resolve();
        }
      });
    });
  }

  /**
   * @param {string} sql
   * @returns {AsyncStatement}
   */
  prepare(sql) {
    return new Promise((resolve, reject) => {
      this.#db.prepare(sql, function (err) {
        if (err) {
          reject(err);
        } else {
          resolve(new AsyncStatement(this));
        }
      });
    });
  }
}

class AsyncStatement {
  /**
   * @type {Statement}
   */
  #statement;

  /**
   * @param {Statement} statement
   */
  constructor(statement) {
    this.#statement = statement;
  }

  /**
   * @param {any[]} params
   * @returns {Promise<RunResultWithRows>}
   */
  all(params) {
    return new Promise((resolve, reject) => {
      this.#statement.all(params, function (err, rows) {
        if (err) {
          reject(err);
        } else {
          resolve({lastID: this.lastID, changes: this.changes, rows});
        }
      });
    });
  }

  /**
   * @param {any[]} params
   * @returns {Promise<RunResult>}
   */
  run(params) {
    return new Promise((resolve, reject) => {
      this.#statement.run(params, function (err) {
        if (err) {
          reject(err);
        } else {
          resolve(this);
        }
      });
    });
  }

  /**
   * @returns {Promise<void>}
   */
  finalize() {
    return new Promise((resolve, reject) => {
      this.#statement.finalize((err) => {
        if (err) {
          reject(err);
        } else {
          resolve();
        }
      });
    });
  }
}

const sqlite = new SQLite();

export const db = {
  main: {
    init() {
      ipcMain.handle("sqlite:open", sqlite.open);
      ipcMain.handle("sqlite:close", sqlite.close);
      ipcMain.handle("sqlite:delete", sqlite.delete);
      ipcMain.handle(
        "sqlite:backgroundExecuteSqlBatch",
        sqlite.backgroundExecuteSqlBatch,
      );
    },
    closeAll: sqlite.closeAll,
  },
};
