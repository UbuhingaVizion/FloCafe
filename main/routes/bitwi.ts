import { Router, type Request, type Response } from 'express';
import { getDatabase, getSettingValue } from '../db';
import { requirePermission } from '../services/authorization';
import { bitwiTokenConfigured, readBitwiConfig, saveBitwiConfig } from '../services/bitwi/config';
import { getAuthHaltedReason, getWatermark } from '../services/bitwi/state';
import { syncNow } from '../services/bitwi/worker';

const router = Router();

function statusPayload() {
  const config = readBitwiConfig();
  const db = getDatabase();
  const logs = db
    .prepare(
      'SELECT id, created_at, stream, status, message FROM bitwi_sync_log ORDER BY id DESC LIMIT 20',
    )
    .all();
  const authHaltedReason = getAuthHaltedReason();
  return {
    enabled: config.enabled,
    configured: Boolean(config.url && config.siteCode && bitwiTokenConfigured()),
    url: config.url,
    site_code: config.siteCode,
    start_from_date: config.startFromDate,
    token_configured: bitwiTokenConfigured(),
    auth_halted: Boolean(authHaltedReason),
    auth_halted_reason: authHaltedReason || null,
    watermarks: {
      z: getWatermark('z'),
      stock_supply: getWatermark('stock_supply'),
      stock_inventory: getWatermark('stock_inventory'),
    },
    offline_mode: getSettingValue('offline_mode') === 'true',
    logs,
  };
}

router.get('/status', requirePermission('settings.view'), (_req: Request, res: Response) => {
  res.json(statusPayload());
});

router.put('/config', requirePermission('settings.manage'), (req: Request, res: Response) => {
  try {
    const body = req.body || {};
    saveBitwiConfig({
      enabled: typeof body.enabled === 'boolean' ? body.enabled : undefined,
      url: typeof body.url === 'string' ? body.url : undefined,
      siteCode: typeof body.site_code === 'string' ? body.site_code : undefined,
      token: typeof body.token === 'string' ? body.token : undefined,
      startFromDate:
        typeof body.start_from_date === 'string'
          ? body.start_from_date
          : body.start_from_date === null
            ? null
            : undefined,
    });
    res.json(statusPayload());
  } catch (error) {
    res.status(400).json({ error: (error as Error).message });
  }
});

router.post(
  '/sync-now',
  requirePermission('settings.manage'),
  async (_req: Request, res: Response) => {
    try {
      const result = await syncNow({ manual: true });
      res.json(result);
    } catch (error) {
      res.status(500).json({ error: (error as Error).message });
    }
  },
);

export const bitwiRoutes = router;
