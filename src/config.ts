/**
 * Centralized configuration module.
 *
 * Provides:
 * - type-safe access to configuration values;
 * - lazy validation (performed on first access);
 * - single source of truth for environment variables;
 * - helper utilities for parsing and validation.
 */

import 'dotenv/config';

/* ───────────────────── Helper parsers ───────────────────── */

export const parseIntSafe = (v?: string, def?: number): number | undefined => {
  if (!v) return def;
  const n = parseInt(v, 10);
  return Number.isFinite(n) ? n : def;
};

export const parseFloatSafe = (v?: string, def?: number): number | undefined => {
  if (!v) return def;
  const n = parseFloat(v);
  return Number.isFinite(n) ? n : def;
};

export const ms = (v?: string, def?: number): number | undefined => {
  if (!v) return def;
  // supports formats like "500", "2s", "1m", "5min", "1h", "2d"
  const s = String(v).trim().toLowerCase();
  const m = s.match(/^(\d+)\s*(ms|s|m|min|h|d)?$/);
  if (!m) return def;
  const n = Number(m[1]);
  const unit = m[2] || 'ms';
  const mul =
    unit === 'ms' ? 1 :
    unit === 's'  ? 1000 :
    unit === 'm' || unit === 'min' ? 60_000 :
    unit === 'h'  ? 3_600_000 :
    unit === 'd'  ? 86_400_000 : 1;
  return n * mul;
};

export const isEthAddress = (s?: string): boolean =>
  !!s && /^0x[a-fA-F0-9]{40}$/i.test(s);

/* ───────────────────── Configuration types ───────────────────── */

export interface TemporalConfig {
  address: string;
  namespace: string;
  taskQueue: string;
  appName: string;
  uiBase: string;
  identityBase: string;
}

export interface PipelineConfig {
  usdcContractAddress: string;
  dbrAddress: string;
  rpcUrl: string;
  batchSize: number;
  maxConcurrency: number;
  startBlock: string;
  endBlock: string;
  mode: PipelineMode;
}

export interface ClickHouseConfig {
  url: string;
  username: string;
  password: string;
  database: string;
  connectTimeoutMs: number;
  requestTimeoutMs: number;
  retry: {
    attempts: number;
    baseDelayMs: number;
    factor: number;
  };
}

export interface AppConfig {
  appName: string;
  temporal: TemporalConfig;
  pipeline: PipelineConfig;
  clickhouse: ClickHouseConfig;
}

export type PipelineMode = 'auto' | 'forward' | 'backfill';

/* ───────────────────── Configuration builder ───────────────────── */

let cachedConfig: AppConfig | null = null;
let validationErrors: string[] = [];

/**
 * Build a Temporal UI link for a specific workflow execution.
 */
export function buildTemporalUiLink(workflowId: string, runId: string, namespace?: string): string {
  const cfg = getConfig();
  const ns = namespace || cfg.temporal.namespace;
  return `${cfg.temporal.uiBase}/namespaces/${encodeURIComponent(ns)}/workflows/${encodeURIComponent(workflowId)}/${encodeURIComponent(runId)}`;
}

/**
 * Build an identity string for Temporal client or worker.
 */
export function buildIdentity(role: 'worker' | 'client'): string {
  const cfg = getConfig();
  return `${cfg.temporal.identityBase}:${role}:${process.pid}`;
}

/**
 * Resolve Temporal UI base URL from the gRPC address.
 */
function getTemporalUiBase(addr: string): string {
  if (process.env.TEMPORAL_UI_BASE) return process.env.TEMPORAL_UI_BASE;
  try {
    if (addr.includes('://')) {
      const u = new URL(addr);
      return `http://${u.hostname}:8233`;
    }
    const ipv6 = addr.match(/^\[([^\]]+)\]:(\d+)$/);
    if (ipv6) return `http://[${ipv6[1]}]:8233`;
    const host = addr.split(':')[0];
    return `http://${host}:8233`;
  } catch {
    return 'http://localhost:8233';
  }
}

/**
 * Build configuration object from environment variables.
 * Does not throw; validation errors are collected.
 */
function buildConfig(): AppConfig {
  const errors: string[] = [];
  
  // Application name
  const appName = process.env.APP_NAME || 'debridge-usdc-pipeline';
  
  // Temporal configuration
  const temporalAddress = process.env.TEMPORAL_ADDRESS || 'localhost:7233';
  const temporal: TemporalConfig = {
    address: temporalAddress,
    namespace: process.env.TEMPORAL_NAMESPACE || 'default',
    taskQueue: process.env.TEMPORAL_TASK_QUEUE || 'debridge-usdc-pipeline',
    appName: appName,
    uiBase: getTemporalUiBase(temporalAddress),
    identityBase: process.env.TEMPORAL_IDENTITY_BASE || appName,
  };
  
  // Pipeline configuration
  const rpcUrl = process.env.RPC_URL;
  const usdcAddress = process.env.USDC_ADDR || process.env.USDC_CONTRACT_ADDRESS;
  const watchAddress = process.env.DBR_ADDRESS || process.env.WATCH_ADDR;
  
  if (!rpcUrl) {
    errors.push('RPC_URL is required');
  }
  if (!usdcAddress || !isEthAddress(usdcAddress)) {
    errors.push('USDC_ADDR (or USDC_CONTRACT_ADDRESS) must be a valid Ethereum address');
  }
  if (!watchAddress || !isEthAddress(watchAddress)) {
    errors.push('DBR_ADDRESS (or WATCH_ADDR) must be a valid Ethereum address');
  }
  
  const pipeline: PipelineConfig = {
    usdcContractAddress: usdcAddress || '',
    dbrAddress: watchAddress || '',
    rpcUrl: rpcUrl || '',
    batchSize: parseIntSafe(process.env.BATCH_SIZE, 2000)!,
    maxConcurrency: parseIntSafe(process.env.MAX_CONCURRENCY, 2)!,
    startBlock: process.env.START_BLOCK || '0',
    endBlock: process.env.END_BLOCK || '0',
    mode: (() => {
      const raw = (process.env.PIPELINE_MODE || 'auto').toLowerCase();
      if (['auto', 'forward', 'backfill'].includes(raw)) {
        return raw as PipelineMode;
      }
      errors.push('PIPELINE_MODE must be one of: auto, forward, backfill');
      return 'auto';
    })(),
  };
  
  // ClickHouse configuration
  const clickhouseUrl =
    process.env.CLICKHOUSE_HOST ||
    process.env.CLICKHOUSE_HTTP_URL;
  const clickhouseDatabase =
    process.env.CLICKHOUSE_DB ||
    process.env.CLICKHOUSE_DATABASE;

  const clickhouse: ClickHouseConfig = {
    url: clickhouseUrl || 'http://localhost:8123',
    username: process.env.CLICKHOUSE_USER || 'default',
    password: process.env.CLICKHOUSE_PASSWORD || '',
    database: clickhouseDatabase || 'default',
    connectTimeoutMs: ms(process.env.CLICKHOUSE_CONNECT_TIMEOUT, 5_000)!,
    requestTimeoutMs: ms(process.env.CLICKHOUSE_REQUEST_TIMEOUT, 30_000)!,
    retry: {
      attempts: parseIntSafe(process.env.CLICKHOUSE_RETRY_ATTEMPTS, 3)!,
      baseDelayMs: ms(process.env.CLICKHOUSE_RETRY_BASE_DELAY, 1_000)!,
      factor: parseFloatSafe(process.env.CLICKHOUSE_RETRY_FACTOR, 2)!,
    },
  };
  
  validationErrors = errors;
  
  return {
    appName,
    temporal,
    pipeline,
    clickhouse,
  };
}

/**
 * Retrieve app configuration (lazy initialization).
 * Throws on first access when validation errors are present.
 */
export function getConfig(): AppConfig {
  if (!cachedConfig) {
    cachedConfig = buildConfig();
    
    // Surface collected validation errors on first access
    if (validationErrors.length > 0) {
      throw new Error(
        `❌ Configuration validation failed:\n${validationErrors.map(e => `  - ${e}`).join('\n')}\n\n` +
        `Please check your .env file and ensure all required variables are set.`
      );
    }
  }
  
  return cachedConfig;
}

/**
 * Validate configuration without throwing.
 * Returns an array of error messages (empty if valid).
 */
export function validateConfig(): string[] {
  if (!cachedConfig) {
    buildConfig();
  }
  return [...validationErrors];
}

/**
 * Check whether the configuration is valid.
 */
export function isConfigValid(): boolean {
  return validateConfig().length === 0;
}

/**
 * Reset cached configuration (handy in tests).
 */
export function resetConfig(): void {
  cachedConfig = null;
  validationErrors = [];
}

/* ───────────────────── Backward-compatibility exports ───────────────────── */

// For legacy code that expects direct property access.
// Still throws if configuration is invalid.
export const config = new Proxy({} as AppConfig, {
  get(_target, prop) {
    return getConfig()[prop as keyof AppConfig];
  }
});

// Legacy exports for compatibility
export const appName = process.env.APP_NAME || 'debridge-usdc-pipeline';
export const namespace = process.env.TEMPORAL_NAMESPACE || 'default';
export const taskQueue = process.env.TEMPORAL_TASK_QUEUE || 'debridge-usdc-pipeline';
export const temporalAddress = process.env.TEMPORAL_ADDRESS || 'localhost:7233';
