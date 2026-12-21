import { randomUUID } from 'node:crypto';
import { getCurrencyMinorUnitFactor } from '../../countries';
import { getDatabase } from '../../db';
import { tenantTimezone } from '../cash-drawer-movements';
import { getTenantCurrency } from '../refund';
import { getOrCreateSyncUuid } from './state';

type Row = Record<string, unknown>;

export interface SyncItemRef {
  id: number;
  uuid: string;
}

function parseArray(value: unknown): Record<string, unknown>[] {
  if (typeof value !== 'string' || !value) return [];
  try {
    const parsed: unknown = JSON.parse(value);
    return Array.isArray(parsed) ? (parsed as Record<string, unknown>[]) : [];
  } catch {
    return [];
  }
}

function toMinorUnits(value: unknown, factor: number): number {
  return Math.round(Number(value || 0) * factor);
}

function cashMethod(method: string): boolean {
  return ['cash', 'especes', 'espèces'].includes(method.trim().toLowerCase());
}

function isoFromSql(value: unknown): string {
  const raw = String(value || '').trim();
  if (!raw) return new Date().toISOString();
  if (raw.includes('T')) return raw;
  return `${raw.replace(' ', 'T')}Z`;
}

function dateFromSql(value: unknown): string {
  const raw = String(value || '');
  return raw.slice(0, 10);
}

function cogsFromClosure(
  db: ReturnType<typeof getDatabase>,
  closure: Row,
): Record<string, unknown>[] {
  const rows = db
    .prepare(`
      SELECT ep.id, ep.expense_id, ep.amount_minor, ep.reversal_of,
             e.category_id, e.category_name, e.description, e.payee, e.incurred_on
      FROM expense_payments ep
      LEFT JOIN expenses e ON e.id = ep.expense_id
      WHERE ep.business_date = ? AND ep.cash_movement_id IS NOT NULL
      ORDER BY ep.created_at, ep.id
    `)
    .all(closure.business_date) as Row[];
  const byExpense = new Map<string, { row: Row; net: number }>();
  for (const row of rows) {
    const key = String(row.expense_id);
    const entry = byExpense.get(key) ?? { row, net: 0 };
    entry.net += Number(row.amount_minor || 0) * (row.reversal_of ? -1 : 1);
    byExpense.set(key, entry);
  }
  return [...byExpense.values()]
    .filter((entry) => entry.net > 0)
    .map((entry) => ({
      flocafe_expense_id: String(entry.row.expense_id),
      category_id: String(entry.row.category_id || ''),
      category_name: String(entry.row.category_name || ''),
      description: String(entry.row.description || ''),
      payee: String(entry.row.payee || ''),
      amount_cents: Math.round(entry.net),
      method: 'cash',
      incurred_on: String(closure.business_date),
      voided: false,
      financial_posting: false,
    }));
}

function departmentSales(
  db: ReturnType<typeof getDatabase>,
  closure: Row,
  minorFactor: number,
): Record<string, unknown>[] {
  const rows = db
    .prepare(`
      SELECT c.id AS category_id, COALESCE(c.name, 'Autre') AS category_name,
             COALESCE(SUM(oi.total), 0) AS total
      FROM order_items oi
      LEFT JOIN products p ON p.id = oi.product_id
      LEFT JOIN categories c ON c.id = p.category_id
      WHERE oi.order_id IN (
        SELECT DISTINCT b.order_id
        FROM bills b
        WHERE b.payment_status = 'paid'
          AND b.paid_at >= ? AND b.paid_at < ?
      )
      AND COALESCE(oi.status, '') NOT IN ('cancelled', 'voided', 'refunded')
      GROUP BY c.id, c.name
    `)
    .all(closure.period_start, closure.period_end) as Row[];
  return rows
    .map((row) => ({
      category_id: String(row.category_id || ''),
      category_name: String(row.category_name || 'Autre'),
      total_cents: toMinorUnits(row.total, minorFactor),
    }))
    .filter((row) => row.total_cents > 0);
}

function cashRefundsCents(db: ReturnType<typeof getDatabase>, closure: Row): number {
  try {
    const row = db
      .prepare(
        `SELECT COALESCE(SUM(amount_cents), 0) AS total FROM refunds
         WHERE lower(method) = 'cash' AND created_at >= ? AND created_at < ?`,
      )
      .get(closure.period_start, closure.period_end) as { total: number } | undefined;
    return Math.round(Number(row?.total || 0));
  } catch {
    return 0;
  }
}

export function buildZBatch(
  siteCode: string,
  flocafeVersion: string,
  batchId: string = randomUUID(),
  startFromDate: string | null = null,
) {
  const db = getDatabase();
  const currencyCode = getTenantCurrency(db) || 'BIF';
  const minorFactor = getCurrencyMinorUnitFactor(currencyCode);
  const storeTimezone = tenantTimezone() || 'Africa/Bujumbura';
  const zState = db.prepare('SELECT watermark FROM bitwi_sync_state WHERE stream = ?').get('z') as
    | { watermark?: string | null }
    | undefined;
  const lastId = Number(zState?.watermark ?? 0);
  const cutoff = (startFromDate || '').trim();
  const pending = (
    cutoff
      ? db
          .prepare(
            `SELECT cc.*, u.name AS closed_by_name
             FROM cash_closures cc
             LEFT JOIN users u ON u.id = cc.closed_by
             WHERE cc.scope = 'day' AND cc.id > ? AND cc.business_date >= ?
             ORDER BY cc.id ASC LIMIT 100`,
          )
          .all(lastId, cutoff)
      : db
          .prepare(
            `SELECT cc.*, u.name AS closed_by_name
             FROM cash_closures cc
             LEFT JOIN users u ON u.id = cc.closed_by
             WHERE cc.scope = 'day' AND cc.id > ?
             ORDER BY cc.id ASC LIMIT 100`,
          )
          .all(lastId)
  ) as Row[];
  const outClosures: Record<string, unknown>[] = [];
  const outExpenses: Record<string, unknown>[] = [];
  const closureRefs: SyncItemRef[] = [];
  for (const closure of pending) {
    const closureId = Number(closure.id);
    const closureUuid = getOrCreateSyncUuid('closure', closureId);
    closureRefs.push({ id: closureId, uuid: closureUuid });
    const paymentMethods = parseArray(closure.payment_methods_json).map((row) => ({
      method: String(row.method || row.name || 'unknown'),
      count: Number(row.count || 0),
      total_cents: Math.round(Number(row.total_cents ?? row.total ?? 0)),
    }));
    const cashSales = paymentMethods
      .filter((row) => cashMethod(row.method))
      .reduce((sum, row) => sum + row.total_cents, 0);
    const staffSales = parseArray(closure.staff_sales_json).map((row) => ({
      user_id: row.user_id ? String(row.user_id) : '',
      name: String(row.name || ''),
      role: String(row.role || ''),
      revenue_cents: Math.round(Number(row.revenue_cents ?? row.revenue ?? 0)),
      order_count: Number(row.orderCount ?? row.order_count ?? 0),
    }));
    const taxComponents = parseArray(closure.tax_components_json).map((row) => ({
      name: String(row.name || row.title || row.label || 'TVA'),
      rate: row.rate === undefined || row.rate === null ? null : Number(row.rate),
      amount_cents: Math.round(Number(row.amount_cents ?? row.amount ?? 0)),
    }));
    const taxTotal = taxComponents.reduce((sum, row) => sum + row.amount_cents, 0);
    const extras = (() => {
      if (typeof closure.extras_json !== 'string' || !closure.extras_json) return {};
      try {
        return JSON.parse(closure.extras_json);
      } catch {
        return {};
      }
    })();
    outClosures.push({
      closure_uuid: closureUuid,
      flocafe_closure_id: Number(closure.id),
      z_number: Number(closure.z_number),
      scope: closure.scope || 'day',
      business_date: closure.business_date,
      period_start: isoFromSql(closure.period_start),
      period_end: isoFromSql(closure.period_end),
      timezone: storeTimezone,
      currency_code: currencyCode,
      financials: {
        opening_float_cents: Number(closure.opening_float_cents || 0),
        cash_sales_cents: cashSales,
        cash_refunds_cents: cashRefundsCents(db, closure),
        pay_in_cents: Number(closure.pay_in_cents || 0),
        pay_out_cents: Number(closure.pay_out_cents || 0),
        safe_drop_cents: Number(closure.safe_drop_cents || 0),
        expected_cash_cents: Number(closure.expected_cash_cents || 0),
        counted_cash_cents: Number(closure.counted_cash_cents || 0),
        variance_cents: Number(closure.variance_cents || 0),
        gross_collected_cents: Number(closure.gross_collected_cents || 0),
        refunded_cents: Number(closure.refunded_cents || 0),
        net_collected_cents: Number(closure.net_collected_cents || 0),
        bill_count: Number(closure.bill_count || 0),
        refund_count: Number(closure.refund_count || 0),
      },
      tender_breakdown: paymentMethods,
      staff_sales: staffSales,
      department_sales: departmentSales(db, closure, minorFactor),
      tax_summary: {
        tax_enabled: taxTotal > 0,
        total_tax_cents: taxTotal,
        components: taxComponents,
      },
      extras,
      variance_flag: closure.variance_flag || '',
      variance_tolerance_cents: closure.variance_tolerance_cents ?? null,
      system_closed: Boolean(closure.system_closed),
    });
    outExpenses.push(...cogsFromClosure(db, closure));
  }
  return {
    batchId,
    lastClosureId: pending.length ? Number(pending[pending.length - 1].id) : lastId,
    closureRefs,
    payload: {
      schema_version: 1,
      batch_id: batchId,
      site_code: siteCode,
      terminal_id: 'main',
      sent_at: new Date().toISOString(),
      flocafe_version: flocafeVersion,
      closures: outClosures,
      expenses: outExpenses,
    },
  };
}

export function buildStockBatch(
  siteCode: string,
  flocafeVersion: string,
  batchId: string = randomUUID(),
  limits = { supply: 500, inventory: 500 },
  startFromDate: string | null = null,
) {
  const db = getDatabase();
  const supplyMark = Number(
    (
      db.prepare('SELECT watermark FROM bitwi_sync_state WHERE stream = ?').get('stock_supply') as
        | Row
        | undefined
    )?.watermark ?? 0,
  );
  const inventoryMark = Number(
    (
      db
        .prepare('SELECT watermark FROM bitwi_sync_state WHERE stream = ?')
        .get('stock_inventory') as Row | undefined
    )?.watermark ?? 0,
  );
  const cutoff = (startFromDate || '').trim();
  const supplyRows = (
    cutoff
      ? db
          .prepare(
            `SELECT m.*, s.name AS supply_name, s.base_unit AS supply_unit
             FROM supply_movements m
             LEFT JOIN supplies s ON s.id = m.supply_id
             WHERE m.id > ? AND substr(m.created_at, 1, 10) >= ?
             ORDER BY m.id ASC LIMIT ?`,
          )
          .all(supplyMark, cutoff, limits.supply)
      : db
          .prepare(
            `SELECT m.*, s.name AS supply_name, s.base_unit AS supply_unit
             FROM supply_movements m
             LEFT JOIN supplies s ON s.id = m.supply_id
             WHERE m.id > ? ORDER BY m.id ASC LIMIT ?`,
          )
          .all(supplyMark, limits.supply)
  ) as Row[];
  const inventoryRows = (
    cutoff
      ? db
          .prepare(
            `SELECT m.*, p.name AS product_name, p.sale_unit AS product_unit
             FROM inventory_movements m
             LEFT JOIN products p ON p.id = m.product_id
             WHERE m.id > ? AND substr(m.created_at, 1, 10) >= ?
             ORDER BY m.id ASC LIMIT ?`,
          )
          .all(inventoryMark, cutoff, limits.inventory)
      : db
          .prepare(
            `SELECT m.*, p.name AS product_name, p.sale_unit AS product_unit
             FROM inventory_movements m
             LEFT JOIN products p ON p.id = m.product_id
             WHERE m.id > ? ORDER BY m.id ASC LIMIT ?`,
          )
          .all(inventoryMark, limits.inventory)
  ) as Row[];
  const movements: Record<string, unknown>[] = [];
  const supplyRefs: SyncItemRef[] = [];
  const inventoryRefs: SyncItemRef[] = [];
  for (const row of supplyRows) {
    const rowId = Number(row.id);
    const movementUuid = getOrCreateSyncUuid('supply_movement', rowId);
    supplyRefs.push({ id: rowId, uuid: movementUuid });
    movements.push({
      movement_uuid: movementUuid,
      source_kind: 'SUPPLY',
      source_id: String(row.supply_id),
      source_name: String(row.supply_name || ''),
      movement_type: String(row.movement_type),
      quantity_delta: Number(row.quantity_delta),
      stock_after:
        row.stock_after === null || row.stock_after === undefined
          ? undefined
          : Number(row.stock_after),
      unit: String(row.unit || row.supply_unit || 'each'),
      unit_cost:
        row.unit_cost === null || row.unit_cost === undefined ? null : Number(row.unit_cost),
      total_cost:
        row.total_cost === null || row.total_cost === undefined ? null : Number(row.total_cost),
      reason: String(row.reason || ''),
      reference_type: String(row.reference_type || ''),
      reference_id: String(row.reference_id || ''),
      occurred_at: isoFromSql(row.created_at),
      business_date: dateFromSql(row.created_at),
    });
  }
  for (const row of inventoryRows) {
    const rowId = Number(row.id);
    const movementUuid = getOrCreateSyncUuid('inventory_movement', rowId);
    inventoryRefs.push({ id: rowId, uuid: movementUuid });
    const isAddon = Boolean(row.addon_id);
    const isVariant = Boolean(row.variant_id);
    const sourceKind = isAddon ? 'ADDON' : isVariant ? 'VARIANT' : 'PRODUCT';
    const sourceId = isAddon
      ? String(row.addon_id)
      : isVariant
        ? String(row.variant_id)
        : String(row.product_id);
    movements.push({
      movement_uuid: movementUuid,
      source_kind: sourceKind,
      source_id: sourceId,
      source_name: String(row.product_name || ''),
      movement_type: String(row.movement_type),
      quantity_delta: Number(row.quantity_delta),
      stock_after:
        row.stock_after === null || row.stock_after === undefined
          ? undefined
          : Number(row.stock_after),
      unit: String(row.product_unit || 'each'),
      unit_cost: null,
      total_cost: null,
      reason: String(row.reason || ''),
      reference_type: String(row.reference_type || ''),
      reference_id: String(row.reference_id || ''),
      occurred_at: isoFromSql(row.created_at),
      business_date: dateFromSql(row.created_at),
    });
  }
  return {
    batchId,
    lastSupplyId: supplyRows.length ? Number(supplyRows[supplyRows.length - 1].id) : supplyMark,
    lastInventoryId: inventoryRows.length
      ? Number(inventoryRows[inventoryRows.length - 1].id)
      : inventoryMark,
    supplyRefs,
    inventoryRefs,
    payload: {
      schema_version: 1,
      batch_id: batchId,
      site_code: siteCode,
      terminal_id: 'main',
      sent_at: new Date().toISOString(),
      flocafe_version: flocafeVersion,
      movements,
    },
  };
}
