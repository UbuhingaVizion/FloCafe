import { getSettingValue, upsertSettings } from '../../db';
import { electronSecretStorage } from '../../security/lan-tls/ca-store';
import { parseOutboundUrl } from '../../security/outbound-url';
import { clearQuarantineBackoff } from './state';

export const BITWI_SETTING_KEYS = {
  enabled: 'bitwi_sync_enabled',
  url: 'bitwi_sync_url',
  siteCode: 'bitwi_sync_site_code',
  tokenEncrypted: 'bitwi_sync_token_enc',
  startFromDate: 'bitwi_sync_start_from_date',
  authHalted: 'bitwi_sync_auth_halted',
  pendingBatchZ: 'bitwi_sync_pending_batch_z',
  pendingBatchStock: 'bitwi_sync_pending_batch_stock',
} as const;

export function allowHttpInDev(): boolean {
  return process.env.BITWI_SYNC_ALLOW_HTTP === '1' && process.env.NODE_ENV !== 'production';
}

export interface BitwiConfig {
  enabled: boolean;
  url: string;
  siteCode: string;
  token: string;
  startFromDate: string | null;
}

function decryptToken(value: string | null): string {
  if (!value) return '';
  try {
    const bytes = Buffer.from(value, 'hex');
    return electronSecretStorage().decrypt(bytes);
  } catch {
    return '';
  }
}

export function readBitwiConfig(): BitwiConfig {
  const envEnabled = process.env.BITWI_SYNC_ENABLED;
  const enabled =
    envEnabled !== undefined
      ? envEnabled === '1' || envEnabled.toLowerCase() === 'true'
      : getSettingValue(BITWI_SETTING_KEYS.enabled) === 'true';
  const rawUrl = process.env.BITWI_SYNC_URL || getSettingValue(BITWI_SETTING_KEYS.url) || '';
  const siteCode =
    process.env.BITWI_SYNC_SITE_CODE || getSettingValue(BITWI_SETTING_KEYS.siteCode) || '';
  const token =
    process.env.BITWI_SYNC_TOKEN ||
    decryptToken(getSettingValue(BITWI_SETTING_KEYS.tokenEncrypted));
  let url = '';
  if (rawUrl) {
    try {
      url = parseOutboundUrl(rawUrl, allowHttpInDev()).toString().replace(/\/+$/, '');
    } catch {
      url = '';
    }
  }
  return {
    enabled,
    url,
    siteCode: siteCode.trim().toUpperCase(),
    token,
    startFromDate: getSettingValue(BITWI_SETTING_KEYS.startFromDate) || null,
  };
}

export function saveBitwiConfig(input: {
  enabled?: boolean;
  url?: string;
  siteCode?: string;
  token?: string;
  startFromDate?: string | null;
}): void {
  const entries: Record<string, string> = {};
  if (input.enabled !== undefined) {
    entries[BITWI_SETTING_KEYS.enabled] = input.enabled ? 'true' : 'false';
  }
  if (input.url !== undefined) {
    const raw = input.url.trim();
    if (!raw) {
      entries[BITWI_SETTING_KEYS.url] = '';
    } else {
      const url = parseOutboundUrl(raw, allowHttpInDev());
      entries[BITWI_SETTING_KEYS.url] = url.toString().replace(/\/+$/, '');
    }
  }
  if (input.siteCode !== undefined) {
    entries[BITWI_SETTING_KEYS.siteCode] = input.siteCode.trim().toUpperCase();
  }
  if (input.token !== undefined && input.token !== '') {
    const storage = electronSecretStorage();
    if (!storage.isAvailable()) {
      throw new Error('Secure storage is unavailable; cannot store the Bitwi token.');
    }
    entries[BITWI_SETTING_KEYS.tokenEncrypted] = storage.encrypt(input.token).toString('hex');
  }
  if (input.startFromDate !== undefined) {
    const normalized = (input.startFromDate ?? '').trim();
    if (normalized && !/^\d{4}-\d{2}-\d{2}$/.test(normalized)) {
      throw new Error('start_from_date must use YYYY-MM-DD format.');
    }
    entries[BITWI_SETTING_KEYS.startFromDate] = normalized;
  }
  if (input.token !== undefined || input.url !== undefined || input.enabled !== undefined) {
    entries[BITWI_SETTING_KEYS.authHalted] = '';
  }
  upsertSettings(entries);
  clearQuarantineBackoff();
}

export function bitwiTokenConfigured(): boolean {
  return Boolean(
    process.env.BITWI_SYNC_TOKEN || getSettingValue(BITWI_SETTING_KEYS.tokenEncrypted),
  );
}
