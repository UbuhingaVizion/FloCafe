import * as fs from 'node:fs';
import * as path from 'node:path';
import Database from 'better-sqlite3';
import { getDatabase, getDbPath } from '../../db';

const BITWI_DB_FILENAME = 'bitwi-sync.db';

let bitwiDb: Database.Database | null = null;
let bitwiDbPath: string | null = null;

export function getBitwiDbPath(): string {
  return path.join(path.dirname(getDbPath()), BITWI_DB_FILENAME);
}

function createV1Schema(target: Database.Database): void {
  target.exec(`
    CREATE TABLE IF NOT EXISTS bitwi_sync_state (
      stream TEXT PRIMARY KEY,
      watermark TEXT,
      updated_at TEXT,
      last_success_at TEXT,
      last_error TEXT
    );
    CREATE TABLE IF NOT EXISTS bitwi_sync_uuids (
      kind TEXT NOT NULL,
      local_id TEXT NOT NULL,
      uuid TEXT NOT NULL,
      created_at TEXT NOT NULL,
      PRIMARY KEY (kind, local_id)
    );
    CREATE TABLE IF NOT EXISTS bitwi_sync_log (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      created_at TEXT NOT NULL,
      stream TEXT NOT NULL,
      status TEXT NOT NULL,
      message TEXT,
      payload_json TEXT
    );
  `);
}

function importLegacyTablesFromMainDb(target: Database.Database): void {
  let mainDb: Database.Database;
  try {
    mainDb = getDatabase();
  } catch {
    return;
  }
  const hasTable = (name: string) =>
    Boolean(
      mainDb.prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?").get(name),
    );

  target.transaction(() => {
    if (hasTable('bitwi_sync_state')) {
      const rows = mainDb
        .prepare(
          'SELECT stream, watermark, updated_at, last_success_at, last_error FROM bitwi_sync_state',
        )
        .all() as {
        stream: string;
        watermark: string | null;
        updated_at: string | null;
        last_success_at: string | null;
        last_error: string | null;
      }[];
      const insert = target.prepare(
        `INSERT OR IGNORE INTO bitwi_sync_state (stream, watermark, updated_at, last_success_at, last_error)
         VALUES (?, ?, ?, ?, ?)`,
      );
      for (const r of rows) {
        insert.run(r.stream, r.watermark, r.updated_at, r.last_success_at, r.last_error);
      }
    }

    if (hasTable('bitwi_sync_uuids')) {
      const rows = mainDb
        .prepare('SELECT kind, local_id, uuid, created_at FROM bitwi_sync_uuids')
        .all() as { kind: string; local_id: string; uuid: string; created_at: string }[];
      const insert = target.prepare(
        `INSERT OR IGNORE INTO bitwi_sync_uuids (kind, local_id, uuid, created_at)
         VALUES (?, ?, ?, ?)`,
      );
      for (const r of rows) {
        insert.run(r.kind, r.local_id, r.uuid, r.created_at);
      }
    }

    if (hasTable('bitwi_sync_log')) {
      const rows = mainDb
        .prepare(
          'SELECT created_at, stream, status, message, payload_json FROM bitwi_sync_log ORDER BY id ASC',
        )
        .all() as {
        created_at: string;
        stream: string;
        status: string;
        message: string | null;
        payload_json: string | null;
      }[];
      const insert = target.prepare(
        `INSERT INTO bitwi_sync_log (created_at, stream, status, message, payload_json)
         VALUES (?, ?, ?, ?, ?)`,
      );
      for (const r of rows) {
        insert.run(r.created_at, r.stream, r.status, r.message, r.payload_json);
      }
    }
  })();
}

const BITWI_MIGRATIONS: { version: number; up: (target: Database.Database) => void }[] = [
  {
    version: 1,
    up: (target) => {
      createV1Schema(target);
      importLegacyTablesFromMainDb(target);
    },
  },
];

function runBitwiMigrations(target: Database.Database): void {
  const current = Number(target.pragma('user_version', { simple: true }) || 0);
  for (const migration of BITWI_MIGRATIONS) {
    if (migration.version <= current) continue;
    target.transaction(() => {
      migration.up(target);
      target.pragma(`user_version = ${migration.version}`);
    })();
  }
}

export function getBitwiDatabase(): Database.Database {
  const targetPath = getBitwiDbPath();
  if (bitwiDb && bitwiDb.open && bitwiDbPath === targetPath) {
    return bitwiDb;
  }
  closeBitwiDatabase();
  fs.mkdirSync(path.dirname(targetPath), { recursive: true });
  const instance = new Database(targetPath);
  instance.pragma('journal_mode = WAL');
  instance.pragma('busy_timeout = 5000');
  runBitwiMigrations(instance);
  bitwiDb = instance;
  bitwiDbPath = targetPath;
  return instance;
}

export function closeBitwiDatabase(): void {
  if (bitwiDb) {
    try {
      if (bitwiDb.open) bitwiDb.close();
    } catch {
      // Ignore close errors during shutdown or test teardown.
    }
  }
  bitwiDb = null;
  bitwiDbPath = null;
}
