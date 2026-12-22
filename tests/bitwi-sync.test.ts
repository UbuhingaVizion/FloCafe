/**
 * Bitwi sync adapter & worker integration tests.
 *
 * Covers:
 * - BIF 0-decimal minor-unit scaling in department_sales (no 100x inflation)
 * - Split-bill non-duplication and unpaid-bill / cancelled-item exclusion
 * - Cash-linked expense netting with reversal_of and non-cash exclusion
 * - startFromDate filtering for Z closures and stock movements
 * - Persistent batch_id across transient 5xx retries
 * - Strict contiguous watermark advancement on 422 / partial quarantine
 * - Auto-sync halt on 401/403 until credentials are updated
 *
 * Usage: node tests/run-electron-node-test.cjs tests/bitwi-sync.test.ts
 */
const Module = require('module');
const originalLoad = Module._load;
const fs = require('fs');
const os = require('os');
const path = require('path');
const http = require('http');

const testDir = fs.mkdtempSync(path.join(os.tmpdir(), 'flo-bitwi-sync-'));
Module._load = function (request: string) {
  if (request === 'electron') {
    return {
      app: { isPackaged: true, getPath: () => testDir, getVersion: () => '3.19.0' },
      safeStorage: {
        isEncryptionAvailable: () => true,
        encryptString: (v: string) => Buffer.from(`enc:${v}`, 'utf8'),
        decryptString: (b: Buffer) => b.toString('utf8').replace(/^enc:/, ''),
      },
    };
  }
  return originalLoad.apply(this, arguments as any);
};

process.env.JWT_SECRET = 'test-secret-bitwi-sync';
process.env.BITWI_SYNC_ALLOW_HTTP = '1';

const {
  initTestDb,
  assertOrThrow,
  assertEqualOrThrow,
  getResults,
  resetCounters,
  closeDatabase,
  now,
} = require('./helpers/test-setup');
const { getCurrentSchemaVersion, upsertSettings } = require('../main/db');
const { buildZBatch, buildStockBatch } = require('../main/services/bitwi/adapters');
const { saveBitwiConfig, readBitwiConfig } = require('../main/services/bitwi/config');
const { closeBitwiDatabase, getBitwiDbPath } = require('../main/services/bitwi/db');
const {
  getAuthHaltedReason,
  getOrCreateSyncUuid,
  getRecentSyncLogs,
  getWatermark,
  setWatermark,
} = require('../main/services/bitwi/state');
const { syncNow } = require('../main/services/bitwi/worker');

function seedBaseFixture(db: any) {
  upsertSettings({
    country: 'BI',
    currency: 'BIF',
    currency_symbol: 'FBu',
    timezone: 'Africa/Bujumbura',
    offline_mode: 'false',
  });

  const ts = now();
  db.prepare(
    `INSERT OR IGNORE INTO users (id, email, name, role, password, is_active, created_at, updated_at)
     VALUES ('user-owner', 'owner@pac.bi', 'Owner PAC', 'owner', 'hash', 1, ?, ?)`,
  ).run(ts, ts);

  db.prepare(
    `INSERT OR IGNORE INTO categories (id, name, is_active, created_at, updated_at)
     VALUES ('cat-lapin', 'Plats au lapin', 1, ?, ?),
            ('cat-boissons', 'Boissons', 1, ?, ?)`,
  ).run(ts, ts, ts, ts);

  db.prepare(
    `INSERT OR IGNORE INTO products (id, category_id, name, price, sale_unit, is_active, created_at, updated_at)
     VALUES ('prod-lapin', 'cat-lapin', 'Lapin Braisé', 25000, 'each', 1, ?, ?),
            ('prod-primus', 'cat-boissons', 'Primus 72cl', 5000, 'each', 1, ?, ?)`,
  ).run(ts, ts, ts, ts);

  db.prepare(
    `INSERT OR IGNORE INTO expense_categories (id, name, name_key, is_active, created_by, updated_by, created_at, updated_at)
     VALUES ('exp-cat-charbon', 'Charbon', 'charbon', 1, 'user-owner', 'user-owner', ?, ?)`,
  ).run(ts, ts);

  db.prepare(
    `INSERT OR IGNORE INTO supplies (id, name, base_unit, stock_quantity, is_active, created_at, updated_at)
     VALUES ('sup-rabbit', 'Lapin carcasse', 'kg', 20, 1, ?, ?)`,
  ).run(ts, ts);
}

function insertClosure(db: any, opts: { date: string; zNumber: number }) {
  const start = `${opts.date} 06:00:00`;
  const end = `${opts.date} 23:00:00`;
  const res = db
    .prepare(
      `INSERT INTO cash_closures (
         scope, business_date, period_start, period_end,
         opening_float_cents, expected_cash_cents, counted_cash_cents, variance_cents,
         gross_collected_cents, refunded_cents, net_collected_cents,
         bill_count, refund_count,
         payment_methods_json, staff_sales_json, tax_components_json,
         z_number, closed_by, created_at
       ) VALUES (
         'day', ?, ?, ?,
         50000, 105000, 105000, 0,
         105000, 0, 105000,
         2, 0,
         ?, ?, '[]',
         ?, 'user-owner', ?
       )`,
    )
    .run(
      opts.date,
      start,
      end,
      JSON.stringify([{ method: 'cash', count: 2, total_cents: 105000 }]),
      JSON.stringify([
        {
          user_id: 'user-owner',
          name: 'Owner PAC',
          role: 'owner',
          revenue_cents: 105000,
          orderCount: 2,
        },
      ]),
      opts.zNumber,
      end,
    );
  return Number(res.lastInsertRowid);
}

type MockRouteHandler = (
  reqPath: string,
  body: any,
  authHeader: string,
) => {
  status: number;
  body: any;
};

async function startMockBitwiServer(handlerRef: { current: MockRouteHandler }) {
  const requests: Array<{ path: string; auth: string; body: any }> = [];
  const server = http.createServer((req: any, res: any) => {
    const chunks: Buffer[] = [];
    req.on('data', (chunk: Buffer) => chunks.push(chunk));
    req.on('end', () => {
      const raw = Buffer.concat(chunks).toString('utf8');
      const parsed = raw ? JSON.parse(raw) : null;
      const auth = String(req.headers.authorization || '');
      requests.push({ path: req.url || '', auth, body: parsed });
      const reply = handlerRef.current(req.url || '', parsed, auth);
      res.writeHead(reply.status, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify(reply.body));
    });
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', () => resolve()));
  const addr = server.address();
  return {
    server,
    url: `http://127.0.0.1:${addr.port}`,
    requests,
    close: () => new Promise<void>((resolve) => server.close(() => resolve())),
  };
}

async function run() {
  resetCounters();
  const db = initTestDb();
  let mockServer: Awaited<ReturnType<typeof startMockBitwiServer>> | null = null;

  try {
    seedBaseFixture(db);

    console.log(
      '\n[1] BIF departmentSales: 0-decimal scaling, split-bill dedupe, unpaid/cancelled excluded',
    );
    const oldClosureId = insertClosure(db, { date: '2026-09-01', zNumber: 1 });
    const mainClosureId = insertClosure(db, { date: '2026-10-15', zNumber: 2 });

    // Order 1: 3x Lapin (75,000 BIF) split across TWO paid bills + 1 cancelled item (25,000 BIF)
    const ord1 = Number(
      db
        .prepare(
          `INSERT INTO orders (order_number, status, subtotal, total, created_at)
           VALUES ('ORD-SPLIT-1', 'completed', 75000, 75000, '2026-10-15 12:00:00')`,
        )
        .run().lastInsertRowid,
    );
    db.prepare(
      `INSERT INTO order_items (order_id, product_id, product_name, unit_price, quantity, subtotal, total, status)
       VALUES (?, 'prod-lapin', 'Lapin Braisé', 25000, 3, 75000, 75000, 'served'),
              (?, 'prod-lapin', 'Lapin Braisé', 25000, 1, 25000, 25000, 'cancelled')`,
    ).run(ord1, ord1);
    db.prepare(
      `INSERT INTO bills (bill_number, order_id, subtotal, total, paid_amount, payment_status, paid_at, created_at)
       VALUES ('BILL-S1A', ?, 37500, 37500, 37500, 'paid', '2026-10-15 12:30:00', '2026-10-15 12:00:00'),
              ('BILL-S1B', ?, 37500, 37500, 37500, 'paid', '2026-10-15 12:31:00', '2026-10-15 12:00:00')`,
    ).run(ord1, ord1);

    // Order 2: 6x Primus (30,000 BIF) paid normally
    const ord2 = Number(
      db
        .prepare(
          `INSERT INTO orders (order_number, status, subtotal, total, created_at)
           VALUES ('ORD-DRINK-2', 'completed', 30000, 30000, '2026-10-15 13:00:00')`,
        )
        .run().lastInsertRowid,
    );
    db.prepare(
      `INSERT INTO order_items (order_id, product_id, product_name, unit_price, quantity, subtotal, total, status)
       VALUES (?, 'prod-primus', 'Primus 72cl', 5000, 6, 30000, 30000, 'served')`,
    ).run(ord2);
    db.prepare(
      `INSERT INTO bills (bill_number, order_id, subtotal, total, paid_amount, payment_status, paid_at, created_at)
       VALUES ('BILL-D2', ?, 30000, 30000, 30000, 'paid', '2026-10-15 13:15:00', '2026-10-15 13:00:00')`,
    ).run(ord2);

    // Order 3: Unpaid bill on same business_date (must NOT appear in department_sales)
    const ord3 = Number(
      db
        .prepare(
          `INSERT INTO orders (order_number, status, subtotal, total, created_at)
           VALUES ('ORD-UNPAID-3', 'pending', 50000, 50000, '2026-10-15 14:00:00')`,
        )
        .run().lastInsertRowid,
    );
    db.prepare(
      `INSERT INTO order_items (order_id, product_id, product_name, unit_price, quantity, subtotal, total, status)
       VALUES (?, 'prod-lapin', 'Lapin Braisé', 25000, 2, 50000, 50000, 'pending')`,
    ).run(ord3);
    db.prepare(
      `INSERT INTO bills (bill_number, order_id, subtotal, total, paid_amount, payment_status, paid_at, created_at)
       VALUES ('BILL-U3', ?, 50000, 50000, 0, 'unpaid', NULL, '2026-10-15 14:00:00')`,
    ).run(ord3);

    // Cash-linked expense + partial reversal + non-cash bank transfer expense
    const drawerMoveId = Number(
      db
        .prepare(
          `INSERT INTO cash_drawer_movements (business_date, movement_type, amount_cents, reason, created_by, created_at)
           VALUES ('2026-10-15', 'pay_out', 10000, 'Charbon', 'user-owner', '2026-10-15 10:00:00')`,
        )
        .run().lastInsertRowid,
    );
    const revMoveId = Number(
      db
        .prepare(
          `INSERT INTO cash_drawer_movements (business_date, movement_type, amount_cents, reason, created_by, created_at)
           VALUES ('2026-10-15', 'pay_in', 2000, 'Retour monnaie charbon', 'user-owner', '2026-10-15 10:30:00')`,
        )
        .run().lastInsertRowid,
    );
    db.prepare(
      `INSERT INTO expenses (id, category_id, category_name, description, payee, amount_minor, currency_code, incurred_on, created_by, created_at)
       VALUES ('exp-cash-1', 'exp-cat-charbon', 'Charbon', 'Sac de charbon', 'Marché', 10000, 'BIF', '2026-10-14', 'user-owner', '2026-10-15 10:00:00'),
              ('exp-bank-2', 'exp-cat-charbon', 'Charbon', 'Livraison banque', 'Fournisseur', 40000, 'BIF', '2026-10-15', 'user-owner', '2026-10-15 11:00:00')`,
    ).run();
    db.prepare(
      `INSERT INTO expense_payments (id, expense_id, amount_minor, method, business_date, reversal_of, reason, cash_movement_id, created_by, created_at)
       VALUES ('ep-1', 'exp-cash-1', 10000, 'cash', '2026-10-15', NULL, NULL, ?, 'user-owner', '2026-10-15 10:00:00'),
              ('ep-2', 'exp-cash-1', 2000, 'cash', '2026-10-15', 'ep-1', 'Ajustement', ?, 'user-owner', '2026-10-15 10:30:00'),
              ('ep-3', 'exp-bank-2', 40000, 'bank_transfer', '2026-10-15', NULL, NULL, NULL, 'user-owner', '2026-10-15 11:00:00')`,
    ).run(drawerMoveId, revMoveId);

    const zBatch = buildZBatch(
      'PAC',
      '3.19.0',
      '11111111-1111-4111-8111-111111111111',
      '2026-10-01',
    );
    assertEqualOrThrow(
      zBatch.payload.closures.length,
      1,
      'startFromDate filters out historical September closure',
    );
    assertEqualOrThrow(
      zBatch.closureRefs[0].id,
      mainClosureId,
      'selected closure is the October row',
    );
    assertOrThrow(oldClosureId < mainClosureId, 'old closure id precedes main closure id');

    const closure = zBatch.payload.closures[0];
    assertEqualOrThrow(closure.currency_code, 'BIF', 'closure uses tenant BIF currency');
    assertEqualOrThrow(closure.timezone, 'Africa/Bujumbura', 'closure uses tenant timezone');
    assertEqualOrThrow(
      closure.period_start,
      '2026-10-15T06:00:00Z',
      'period_start formatted as UTC ISO-8601',
    );

    const deptById = new Map<string, number>(
      closure.department_sales.map((d: any) => [d.category_id, d.total_cents]),
    );
    assertEqualOrThrow(
      deptById.get('cat-lapin'),
      75000,
      'Plats au lapin is 75,000 BIF (not 7,500,000 and not doubled by split bills or unpaid/cancelled items)',
    );
    assertEqualOrThrow(deptById.get('cat-boissons'), 30000, 'Boissons is 30,000 BIF');

    assertEqualOrThrow(zBatch.payload.expenses.length, 1, 'only cash-linked net expense included');
    assertEqualOrThrow(
      zBatch.payload.expenses[0].flocafe_expense_id,
      'exp-cash-1',
      'cash expense id matches',
    );
    assertEqualOrThrow(
      zBatch.payload.expenses[0].amount_cents,
      8000,
      'reversal netted (10,000 - 2,000 = 8,000)',
    );
    assertEqualOrThrow(
      zBatch.payload.expenses[0].incurred_on,
      '2026-10-15',
      'expense incurred_on aligned to closure business_date',
    );

    console.log('\n[2] startFromDate filtering for buildStockBatch');
    db.prepare(
      `INSERT INTO supply_movements (supply_id, quantity_delta, movement_type, unit, stock_after, reason, actor_user_id, created_at)
       VALUES ('sup-rabbit', 10, 'receive', 'kg', 10, 'Old history', 'user-owner', '2026-09-01 09:00:00')`,
    ).run();
    const s1 = Number(
      db
        .prepare(
          `INSERT INTO supply_movements (supply_id, quantity_delta, movement_type, unit, stock_after, reason, actor_user_id, created_at)
           VALUES ('sup-rabbit', 15, 'receive', 'kg', 25, 'Livraison matin', 'user-owner', '2026-10-15 08:00:00')`,
        )
        .run().lastInsertRowid,
    );
    const s2 = Number(
      db
        .prepare(
          `INSERT INTO supply_movements (supply_id, quantity_delta, movement_type, unit, stock_after, reason, actor_user_id, created_at)
           VALUES ('sup-rabbit', -4, 'recipe_depletion', 'kg', 21, 'Service midi', 'user-owner', '2026-10-15 13:00:00')`,
        )
        .run().lastInsertRowid,
    );

    const stockPreview = buildStockBatch(
      'PAC',
      '3.19.0',
      '22222222-2222-4222-8222-222222222222',
      { supply: 500, inventory: 500 },
      '2026-10-01',
    );
    assertEqualOrThrow(
      stockPreview.supplyRefs.length,
      2,
      'startFromDate skips September supply history',
    );
    assertEqualOrThrow(stockPreview.supplyRefs[0].id, s1, 'first supply ref is s1');
    assertEqualOrThrow(stockPreview.supplyRefs[1].id, s2, 'second supply ref is s2');

    console.log(
      '\n[3] worker.ts: persistent batch_id across 500 retry, quarantine watermark guard, 401 auth halt',
    );
    let phase:
      | 'z500'
      | 'z200_stock422'
      | 'stock_partial'
      | 'stock_ok'
      | 'auth401'
      | 'auth_recovered' = 'z500';
    const handlerRef: { current: MockRouteHandler } = {
      current: (reqPath, body) => {
        if (phase === 'z500') {
          return { status: 500, body: { error: 'transient failure' } };
        }
        if (phase === 'z200_stock422') {
          if (reqPath.endsWith('/pos/sync/')) {
            return {
              status: 200,
              body: {
                accepted_closures: body.closures.map((c: any) => c.closure_uuid),
                quarantined_closures: [],
                already_processed_closures: [],
                audit_only_closures: [],
              },
            };
          }
          return {
            status: 422,
            body: {
              accepted_movements: [],
              duplicate_movements: [],
              quarantined_movements: body.movements.map((m: any) => m.movement_uuid),
            },
          };
        }
        if (phase === 'stock_partial') {
          return {
            status: 200,
            body: {
              accepted_movements: [body.movements[0].movement_uuid],
              duplicate_movements: [],
              quarantined_movements: [body.movements[1].movement_uuid],
            },
          };
        }
        if (phase === 'stock_ok') {
          return {
            status: 200,
            body: {
              accepted_movements: body.movements.map((m: any) => m.movement_uuid),
              duplicate_movements: [],
              quarantined_movements: [],
            },
          };
        }
        if (phase === 'auth401') {
          return { status: 401, body: { code: 'UNAUTHORIZED' } };
        }
        return {
          status: 200,
          body: {
            accepted_closures: (body.closures || []).map((c: any) => c.closure_uuid),
            quarantined_closures: [],
            already_processed_closures: [],
            audit_only_closures: [],
          },
        };
      },
    };
    mockServer = await startMockBitwiServer(handlerRef);

    saveBitwiConfig({
      enabled: true,
      url: mockServer.url,
      siteCode: 'PAC',
      token: 'secret-token-1',
      startFromDate: '2026-10-01',
    });
    const cfg = readBitwiConfig();
    assertEqualOrThrow(cfg.url, mockServer.url, 'BITWI_SYNC_ALLOW_HTTP enables local dev URL');
    assertEqualOrThrow(cfg.startFromDate, '2026-10-01', 'startFromDate persisted in settings');

    // 3a. HTTP 500 on both streams: watermarks stay 0 and pending batch_id persists
    const r1 = await syncNow();
    assertEqualOrThrow(r1.ok, false, 'syncNow returns ok=false on 500');
    assertEqualOrThrow(getWatermark('z'), '0', 'Z watermark does not advance on 500');
    assertEqualOrThrow(
      getWatermark('stock_supply'),
      '0',
      'stock watermark does not advance on 500',
    );
    const firstZBatchId = mockServer.requests.find((r) => r.path.endsWith('/pos/sync/'))!.body
      .batch_id;
    const firstStockBatchId = mockServer.requests.find((r) => r.path.endsWith('/pos/stock/sync/'))!
      .body.batch_id;

    // 3b. Retry: Z succeeds (200) with SAME batch_id; stock returns 422 (all quarantined) with SAME batch_id
    phase = 'z200_stock422';
    const r2 = await syncNow();
    assertEqualOrThrow(r2.ok, false, 'syncNow returns ok=false when stock returns 422');
    assertEqualOrThrow(getWatermark('z'), String(mainClosureId), 'Z watermark advances on 200');
    assertEqualOrThrow(
      getWatermark('stock_supply'),
      '0',
      'stock watermark MUST NOT advance when all movements are quarantined (422)',
    );
    const zReqs = mockServer.requests.filter((r) => r.path.endsWith('/pos/sync/'));
    const stockReqs = mockServer.requests.filter((r) => r.path.endsWith('/pos/stock/sync/'));
    assertEqualOrThrow(zReqs[1].body.batch_id, firstZBatchId, 'Z retry reuses persisted batch_id');
    assertEqualOrThrow(
      stockReqs[1].body.batch_id,
      firstStockBatchId,
      'stock retry reuses persisted batch_id',
    );

    const latestStockLog = getRecentSyncLogs(20).find(
      (entry: { stream: string; status: string }) => entry.stream === 'stock',
    );
    assertEqualOrThrow(
      latestStockLog?.status,
      'quarantined',
      '422 logged as quarantined, not success',
    );

    // 3b-bis. Quarantine backoff suppresses noisy 60s auto-ticks, while manual sync bypasses cooldown
    const reqCountAfter422 = mockServer.requests.length;
    const rBackoff = await syncNow({ nowMs: Date.now() + 10_000 });
    assertEqualOrThrow(
      rBackoff.skipped,
      'quarantine_backoff',
      'automatic tick skips quarantined stream during backoff window',
    );
    assertEqualOrThrow(
      mockServer.requests.length,
      reqCountAfter422,
      'no HTTP call sent during quarantine backoff',
    );

    // 3c. Partial quarantine via manual syncNow: s1 accepted, s2 quarantined -> watermark advances ONLY to s1
    phase = 'stock_partial';
    const r3 = await syncNow({ manual: true });
    assertEqualOrThrow(r3.ok, false, 'partial quarantine reports ok=false');
    assertEqualOrThrow(
      getWatermark('stock_supply'),
      String(s1),
      'watermark advances only through contiguous accepted prefix (s1)',
    );

    // 3d. Remaining movement s2 accepted once backoff elapses (5m second step) -> watermark reaches s2
    phase = 'stock_ok';
    const r4 = await syncNow({ nowMs: Date.now() + 310_000 });
    assertEqualOrThrow(r4.ok, true, 'syncNow succeeds once backoff elapses and s2 is accepted');
    assertEqualOrThrow(getWatermark('stock_supply'), String(s2), 'stock watermark advances to s2');

    // 3e. 401 halts auto-sync until config credentials are updated
    const closure3Id = insertClosure(db, { date: '2026-10-16', zNumber: 3 });
    phase = 'auth401';
    const reqCountBefore401 = mockServer.requests.length;
    const r5 = await syncNow();
    assertEqualOrThrow(r5.ok, false, 'syncNow returns ok=false on 401');
    assertOrThrow(Boolean(getAuthHaltedReason()), 'auth_halted flag is set on 401');
    assertEqualOrThrow(
      mockServer.requests.length,
      reqCountBefore401 + 1,
      '401 aborts immediately without calling stock endpoint',
    );

    const r6 = await syncNow();
    assertEqualOrThrow(r6.skipped, 'auth_halted', 'subsequent syncNow skips while auth_halted');
    assertEqualOrThrow(
      mockServer.requests.length,
      reqCountBefore401 + 1,
      'no HTTP call sent while auth_halted',
    );

    // Updating token clears auth_halted and resumes sync
    saveBitwiConfig({ token: 'secret-token-2' });
    assertEqualOrThrow(getAuthHaltedReason(), '', 'saveBitwiConfig clears auth_halted');
    phase = 'auth_recovered';
    const r7 = await syncNow();
    assertEqualOrThrow(r7.ok, true, 'syncNow resumes after credential update');
    assertEqualOrThrow(
      getWatermark('z'),
      String(closure3Id),
      'Z watermark advances after auth recovery',
    );

    // Cleanly validate setWatermark reset check
    setWatermark('z', String(closure3Id));
    assertEqualOrThrow(getWatermark('z'), String(closure3Id), 'watermark getter/setter roundtrip');

    // Sidecar isolation: bitwi-sync.db lives next to flo.db, and flo.db has no Bitwi tables
    assertOrThrow(
      fs.existsSync(getBitwiDbPath()),
      'bitwi-sync.db sidecar file is created next to flo.db',
    );
    const floBitwiTables = db
      .prepare("SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'bitwi_sync_%'")
      .all() as { name: string }[];
    assertEqualOrThrow(
      floBitwiTables.length,
      0,
      'flo.db contains no bitwi_sync_* tables (stays upstream-clean)',
    );
    assertEqualOrThrow(
      getCurrentSchemaVersion(),
      164,
      'flo.db schema version matches upstream v164',
    );

    // One-time legacy copy from flo.db into a fresh bitwi-sync.db
    closeBitwiDatabase();
    for (const suffix of ['', '-wal', '-shm']) {
      fs.rmSync(`${getBitwiDbPath()}${suffix}`, { force: true });
    }
    db.exec(`
      CREATE TABLE bitwi_sync_state (
        stream TEXT PRIMARY KEY, watermark TEXT, updated_at TEXT, last_success_at TEXT, last_error TEXT
      );
      CREATE TABLE bitwi_sync_uuids (
        kind TEXT NOT NULL, local_id TEXT NOT NULL, uuid TEXT NOT NULL, created_at TEXT NOT NULL,
        PRIMARY KEY (kind, local_id)
      );
      CREATE TABLE bitwi_sync_log (
        id INTEGER PRIMARY KEY AUTOINCREMENT, created_at TEXT NOT NULL, stream TEXT NOT NULL,
        status TEXT NOT NULL, message TEXT, payload_json TEXT
      );
    `);
    db.prepare(
      `INSERT INTO bitwi_sync_state (stream, watermark, updated_at, last_success_at, last_error)
       VALUES ('z', '42', ?, ?, '')`,
    ).run(now(), now());
    db.prepare(
      `INSERT INTO bitwi_sync_uuids (kind, local_id, uuid, created_at)
       VALUES ('closure', '42', 'legacy-uuid-42', ?)`,
    ).run(now());
    db.prepare(
      `INSERT INTO bitwi_sync_log (created_at, stream, status, message, payload_json)
       VALUES (?, 'z', 'success', 'legacy entry', NULL)`,
    ).run(now());

    assertEqualOrThrow(getWatermark('z'), '42', 'legacy watermark copied into bitwi-sync.db');
    assertEqualOrThrow(
      getOrCreateSyncUuid('closure', 42),
      'legacy-uuid-42',
      'legacy sync UUID copied into bitwi-sync.db',
    );
    assertEqualOrThrow(
      getRecentSyncLogs(5)[0]?.message,
      'legacy entry',
      'legacy sync log copied into bitwi-sync.db',
    );

    const { passed, failed, total } = getResults();
    console.log(`\nBitwi sync tests: ${passed}/${total} passed, ${failed} failed`);
    if (failed > 0) process.exit(1);
  } finally {
    if (mockServer) await mockServer.close();
    closeBitwiDatabase();
    closeDatabase();
    fs.rmSync(testDir, { recursive: true, force: true });
  }
}

run().catch((error) => {
  console.error(error);
  process.exit(1);
});
