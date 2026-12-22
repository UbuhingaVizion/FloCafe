import { randomUUID } from 'node:crypto';
import { getSettingValue, now, upsertSettings } from '../../db';
import { BITWI_SETTING_KEYS } from './config';
import { getBitwiDatabase } from './db';

export type BitwiStream = 'z' | 'stock_supply' | 'stock_inventory';
export type BitwiBatchStream = 'z' | 'stock';

const QUARANTINE_BACKOFF_STEPS_MS = [60_000, 300_000, 900_000, 1_800_000] as const;

type BackoffState = { attempts: number; retryAfterMs: number };
const quarantineBackoff: Record<BitwiBatchStream, BackoffState> = {
  z: { attempts: 0, retryAfterMs: 0 },
  stock: { attempts: 0, retryAfterMs: 0 },
};

export function getQuarantineBackoffUntil(stream: BitwiBatchStream): number {
  return quarantineBackoff[stream].retryAfterMs;
}

export function isStreamInQuarantineBackoff(
  stream: BitwiBatchStream,
  nowMs: number = Date.now(),
): boolean {
  return quarantineBackoff[stream].retryAfterMs > nowMs;
}

export function recordQuarantineBackoff(
  stream: BitwiBatchStream,
  nowMs: number = Date.now(),
): number {
  const state = quarantineBackoff[stream];
  const idx = Math.min(state.attempts, QUARANTINE_BACKOFF_STEPS_MS.length - 1);
  const delayMs = QUARANTINE_BACKOFF_STEPS_MS[idx];
  state.attempts += 1;
  state.retryAfterMs = nowMs + delayMs;
  return delayMs;
}

export function clearQuarantineBackoff(stream?: BitwiBatchStream): void {
  if (stream) {
    quarantineBackoff[stream] = { attempts: 0, retryAfterMs: 0 };
    return;
  }
  quarantineBackoff.z = { attempts: 0, retryAfterMs: 0 };
  quarantineBackoff.stock = { attempts: 0, retryAfterMs: 0 };
}

export function getWatermark(stream: BitwiStream): string {
  const row = getBitwiDatabase()
    .prepare('SELECT watermark FROM bitwi_sync_state WHERE stream = ?')
    .get(stream) as { watermark?: string | null } | undefined;
  return row?.watermark ?? '0';
}

export function setWatermark(stream: BitwiStream, watermark: string): void {
  getBitwiDatabase()
    .prepare(
      `INSERT INTO bitwi_sync_state (stream, watermark, updated_at, last_success_at, last_error)
       VALUES (?, ?, ?, ?, '')
       ON CONFLICT(stream) DO UPDATE SET
         watermark = excluded.watermark,
         updated_at = excluded.updated_at,
         last_success_at = excluded.last_success_at,
         last_error = ''`,
    )
    .run(stream, watermark, now(), now());
}

export function setStreamError(stream: BitwiStream, message: string): void {
  getBitwiDatabase()
    .prepare(
      `INSERT INTO bitwi_sync_state (stream, watermark, updated_at, last_success_at, last_error)
       VALUES (?, '0', ?, NULL, ?)
       ON CONFLICT(stream) DO UPDATE SET updated_at = excluded.updated_at, last_error = excluded.last_error`,
    )
    .run(stream, now(), message.slice(0, 1000));
}

function pendingBatchKey(stream: BitwiBatchStream): string {
  return stream === 'z' ? BITWI_SETTING_KEYS.pendingBatchZ : BITWI_SETTING_KEYS.pendingBatchStock;
}

export function getOrCreatePendingBatchId(stream: BitwiBatchStream): string {
  const key = pendingBatchKey(stream);
  const existing = (getSettingValue(key) || '').trim();
  if (existing) return existing;
  const fresh = randomUUID();
  upsertSettings({ [key]: fresh });
  return fresh;
}

export function clearPendingBatchId(stream: BitwiBatchStream): void {
  upsertSettings({ [pendingBatchKey(stream)]: '' });
}

export function getAuthHaltedReason(): string {
  return (getSettingValue(BITWI_SETTING_KEYS.authHalted) || '').trim();
}

export function setAuthHalted(reason: string): void {
  upsertSettings({ [BITWI_SETTING_KEYS.authHalted]: reason.slice(0, 500) });
}

export function clearAuthHalted(): void {
  upsertSettings({ [BITWI_SETTING_KEYS.authHalted]: '' });
}

export interface BitwiSyncLogEntry {
  id: number;
  created_at: string;
  stream: string;
  status: string;
  message: string | null;
}

export function getRecentSyncLogs(limit = 20): BitwiSyncLogEntry[] {
  return getBitwiDatabase()
    .prepare(
      'SELECT id, created_at, stream, status, message FROM bitwi_sync_log ORDER BY id DESC LIMIT ?',
    )
    .all(limit) as BitwiSyncLogEntry[];
}

export function logSync(stream: string, status: string, message = '', payload?: unknown): void {
  getBitwiDatabase()
    .prepare(
      `INSERT INTO bitwi_sync_log (created_at, stream, status, message, payload_json)
       VALUES (?, ?, ?, ?, ?)`,
    )
    .run(now(), stream, status, message.slice(0, 2000), payload ? JSON.stringify(payload) : null);
}

export function getOrCreateSyncUuid(kind: string, localId: string | number): string {
  const db = getBitwiDatabase();
  const key = String(localId);
  const existing = db
    .prepare('SELECT uuid FROM bitwi_sync_uuids WHERE kind = ? AND local_id = ?')
    .get(kind, key) as { uuid: string } | undefined;
  if (existing) return existing.uuid;
  const uuid = randomUUID();
  db.prepare(
    'INSERT OR IGNORE INTO bitwi_sync_uuids (kind, local_id, uuid, created_at) VALUES (?, ?, ?, ?)',
  ).run(kind, key, uuid, now());
  const row = db
    .prepare('SELECT uuid FROM bitwi_sync_uuids WHERE kind = ? AND local_id = ?')
    .get(kind, key) as { uuid: string };
  return row.uuid;
}
