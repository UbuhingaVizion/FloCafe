import { withDatabaseRequest } from '../../db';
import { isDemoMode } from '../../demo/runtime';
import { parseOutboundUrl } from '../../security/outbound-url';
import { subscribeDomainEvents } from '../domain-events';
import { isOfflineMode } from '../offline-mode';
import { buildStockBatch, buildZBatch, type SyncItemRef } from './adapters';
import { allowHttpInDev, readBitwiConfig } from './config';
import { closeBitwiDatabase } from './db';
import {
  clearPendingBatchId,
  clearQuarantineBackoff,
  getAuthHaltedReason,
  getOrCreatePendingBatchId,
  isStreamInQuarantineBackoff,
  logSync,
  recordQuarantineBackoff,
  setAuthHalted,
  setStreamError,
  setWatermark,
} from './state';

const DEFAULT_VERSION = process.env.npm_package_version || '3.19.0';
const INTERVAL_MS = 60_000;

let timer: NodeJS.Timeout | null = null;
let debounce: NodeJS.Timeout | null = null;
let running = false;
let unsubscribe: (() => void) | null = null;

export type SyncResult = {
  ok: boolean;
  skipped?: string;
  z?: { status: number; closures: number; quarantined: number };
  stock?: { status: number; movements: number; quarantined: number };
  error?: string;
};

async function postJson(
  baseUrl: string,
  path: string,
  token: string,
  payload: unknown,
): Promise<{ status: number; body: unknown; text: string }> {
  const url = parseOutboundUrl(`${baseUrl}${path}`, allowHttpInDev());
  const response = await fetch(url, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${token}`,
      'Content-Type': 'application/json',
      Accept: 'application/json',
    },
    body: JSON.stringify(payload),
    signal: AbortSignal.timeout(30_000),
  });
  const text = await response.text();
  let body: unknown = null;
  try {
    body = text ? JSON.parse(text) : null;
  } catch {
    body = text;
  }
  return { status: response.status, body, text };
}

function stringList(body: unknown, key: string): string[] {
  if (!body || typeof body !== 'object') return [];
  const raw = (body as Record<string, unknown>)[key];
  return Array.isArray(raw) ? raw.map((item) => String(item)) : [];
}

function contiguousAckedWatermark(
  refs: SyncItemRef[],
  acked: Set<string>,
  quarantined: Set<string>,
): number | null {
  let highest: number | null = null;
  for (const ref of refs) {
    if (quarantined.has(ref.uuid) || !acked.has(ref.uuid)) break;
    highest = ref.id;
  }
  return highest;
}

function isAuthError(status: number): boolean {
  return status === 401 || status === 403;
}

export type SyncOptions = {
  manual?: boolean;
  nowMs?: number;
};

export async function syncNow(options: SyncOptions = {}): Promise<SyncResult> {
  if (running) return { ok: false, skipped: 'already_running' };
  const config = readBitwiConfig();
  if (!config.enabled) return { ok: false, skipped: 'disabled' };
  if (isOfflineMode()) return { ok: false, skipped: 'offline' };
  if (!config.url || !config.siteCode || !config.token) {
    return { ok: false, skipped: 'not_configured' };
  }
  const authHalted = getAuthHaltedReason();
  if (authHalted) {
    return { ok: false, skipped: 'auth_halted', error: authHalted };
  }
  const manual = Boolean(options.manual);
  const nowMs = options.nowMs ?? Date.now();
  running = true;
  try {
    return await withDatabaseRequest(async () => {
      const result: SyncResult = { ok: true };
      let backedOffCount = 0;
      let attemptedCount = 0;

      if (!manual && isStreamInQuarantineBackoff('z', nowMs)) {
        backedOffCount += 1;
      } else {
        const zBatchId = getOrCreatePendingBatchId('z');
        const zBatch = buildZBatch(
          config.siteCode,
          DEFAULT_VERSION,
          zBatchId,
          config.startFromDate,
        );
        const closureCount = zBatch.closureRefs.length;
        if (closureCount > 0) {
          attemptedCount += 1;
          try {
            const response = await postJson(
              config.url,
              '/api/v1/pos/sync/',
              config.token,
              zBatch.payload,
            );
            if (isAuthError(response.status)) {
              const message = `HTTP ${response.status}: token rejected by Bitwi`;
              setAuthHalted(message);
              setStreamError('z', message);
              logSync('z', 'auth_error', message);
              return {
                ok: false,
                z: { status: response.status, closures: closureCount, quarantined: 0 },
                error: message,
              };
            }
            if (response.status === 200 || response.status === 422) {
              clearPendingBatchId('z');
              const quarantinedList = stringList(response.body, 'quarantined_closures');
              const quarantinedSet = new Set(quarantinedList);
              const ackedSet = new Set([
                ...stringList(response.body, 'accepted_closures'),
                ...stringList(response.body, 'already_processed_closures'),
                ...stringList(response.body, 'audit_only_closures'),
              ]);
              const nextMark = contiguousAckedWatermark(
                zBatch.closureRefs,
                ackedSet,
                quarantinedSet,
              );
              result.z = {
                status: response.status,
                closures: closureCount,
                quarantined: quarantinedList.length,
              };
              if (nextMark !== null) {
                setWatermark('z', String(nextMark));
              }
              if (quarantinedList.length > 0 || response.status === 422) {
                const delayMs = recordQuarantineBackoff('z', nowMs);
                const message = `HTTP ${response.status}: ${quarantinedList.length} closure(s) quarantined (next auto-retry in ${Math.round(delayMs / 1000)}s)`;
                setStreamError('z', message);
                logSync('z', 'quarantined', message, {
                  closures: closureCount,
                  quarantined: quarantinedList.length,
                });
                result.ok = false;
                result.error = message;
              } else {
                clearQuarantineBackoff('z');
                logSync('z', 'success', `status=${response.status}`, { closures: closureCount });
              }
            } else {
              if (response.status === 400 || response.status === 409) {
                clearPendingBatchId('z');
              }
              const message = `HTTP ${response.status}: ${response.text.slice(0, 300)}`;
              setStreamError('z', message);
              logSync('z', 'error', message);
              result.z = { status: response.status, closures: closureCount, quarantined: 0 };
              result.ok = false;
              result.error = message;
            }
          } catch (error) {
            const message = (error as Error).message;
            setStreamError('z', message);
            logSync('z', 'error', message);
            result.ok = false;
            result.error = message;
          }
        } else {
          clearPendingBatchId('z');
          clearQuarantineBackoff('z');
        }
      }

      if (!manual && isStreamInQuarantineBackoff('stock', nowMs)) {
        backedOffCount += 1;
      } else {
        const stockBatchId = getOrCreatePendingBatchId('stock');
        const stockBatch = buildStockBatch(
          config.siteCode,
          DEFAULT_VERSION,
          stockBatchId,
          { supply: 500, inventory: 500 },
          config.startFromDate,
        );
        const movementCount = stockBatch.supplyRefs.length + stockBatch.inventoryRefs.length;
        if (movementCount > 0) {
          attemptedCount += 1;
          try {
            const response = await postJson(
              config.url,
              '/api/v1/pos/stock/sync/',
              config.token,
              stockBatch.payload,
            );
            if (isAuthError(response.status)) {
              const message = `HTTP ${response.status}: token rejected by Bitwi`;
              setAuthHalted(message);
              setStreamError('stock_supply', message);
              setStreamError('stock_inventory', message);
              logSync('stock', 'auth_error', message);
              return {
                ...result,
                ok: false,
                stock: { status: response.status, movements: movementCount, quarantined: 0 },
                error: message,
              };
            }
            if (response.status === 200 || response.status === 422) {
              clearPendingBatchId('stock');
              const quarantinedList = stringList(response.body, 'quarantined_movements');
              const quarantinedSet = new Set(quarantinedList);
              const ackedSet = new Set([
                ...stringList(response.body, 'accepted_movements'),
                ...stringList(response.body, 'duplicate_movements'),
              ]);
              const nextSupplyMark = contiguousAckedWatermark(
                stockBatch.supplyRefs,
                ackedSet,
                quarantinedSet,
              );
              const nextInventoryMark = contiguousAckedWatermark(
                stockBatch.inventoryRefs,
                ackedSet,
                quarantinedSet,
              );
              result.stock = {
                status: response.status,
                movements: movementCount,
                quarantined: quarantinedList.length,
              };
              if (nextSupplyMark !== null) {
                setWatermark('stock_supply', String(nextSupplyMark));
              }
              if (nextInventoryMark !== null) {
                setWatermark('stock_inventory', String(nextInventoryMark));
              }
              if (quarantinedList.length > 0 || response.status === 422) {
                const delayMs = recordQuarantineBackoff('stock', nowMs);
                const message = `HTTP ${response.status}: ${quarantinedList.length} movement(s) quarantined (next auto-retry in ${Math.round(delayMs / 1000)}s)`;
                setStreamError('stock_supply', message);
                setStreamError('stock_inventory', message);
                logSync('stock', 'quarantined', message, {
                  movements: movementCount,
                  quarantined: quarantinedList.length,
                });
                result.ok = false;
                result.error = result.error ? `${result.error}; ${message}` : message;
              } else {
                clearQuarantineBackoff('stock');
                logSync('stock', 'success', `status=${response.status}`, {
                  movements: movementCount,
                });
              }
            } else {
              if (response.status === 400 || response.status === 409) {
                clearPendingBatchId('stock');
              }
              const message = `HTTP ${response.status}: ${response.text.slice(0, 300)}`;
              setStreamError('stock_supply', message);
              setStreamError('stock_inventory', message);
              logSync('stock', 'error', message);
              result.stock = { status: response.status, movements: movementCount, quarantined: 0 };
              result.ok = false;
              result.error = result.error ? `${result.error}; ${message}` : message;
            }
          } catch (error) {
            const message = (error as Error).message;
            setStreamError('stock_supply', message);
            setStreamError('stock_inventory', message);
            logSync('stock', 'error', message);
            result.ok = false;
            result.error = result.error ? `${result.error}; ${message}` : message;
          }
        } else {
          clearPendingBatchId('stock');
          clearQuarantineBackoff('stock');
        }
      }
      if (attemptedCount === 0 && backedOffCount > 0) {
        return { ok: true, skipped: 'quarantine_backoff' };
      }
      return result;
    });
  } finally {
    running = false;
  }
}

function scheduleSync(): void {
  if (debounce) return;
  debounce = setTimeout(() => {
    debounce = null;
    void syncNow().catch((error) => {
      console.warn('[BitwiSync] sync failed:', (error as Error).message);
    });
  }, 2_000);
}

export function startBitwiSync(): () => void {
  if (isDemoMode() || timer) return stopBitwiSync;
  unsubscribe = subscribeDomainEvents((event) => {
    if (event.type === 'cash.day_closed' || event.type === 'inventory.stock_changed') {
      scheduleSync();
    }
  });
  timer = setInterval(() => {
    void syncNow().catch((error) => {
      console.warn('[BitwiSync] sync failed:', (error as Error).message);
    });
  }, INTERVAL_MS);
  return stopBitwiSync;
}

export function stopBitwiSync(): void {
  if (timer) clearInterval(timer);
  if (debounce) clearTimeout(debounce);
  timer = null;
  debounce = null;
  if (unsubscribe) unsubscribe();
  unsubscribe = null;
  closeBitwiDatabase();
}
