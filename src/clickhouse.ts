/**
 * Centralized ClickHouse client module.
 *
 * Provides:
 * - a singleton client instance;
 * - schema initialization from SQL files;
 * - retry logic with exponential backoff;
 * - managed connection lifecycle.
 */

import { createClient, ClickHouseClient } from '@clickhouse/client';
import { readFile } from 'fs/promises';
import * as path from 'path';
import { getConfig } from './config';

/* ───────────────────── Singleton client ───────────────────── */

let clickHouseClient: ClickHouseClient | null = null;
let isSchemaInitialized = false;

/**
 * Get (or create) the singleton ClickHouse client.
 */
export function getClickHouseClient(): ClickHouseClient {
  if (!clickHouseClient) {
    const cfg = getConfig();
    
    clickHouseClient = createClient({
      url: cfg.clickhouse.url,
      username: cfg.clickhouse.username,
      password: cfg.clickhouse.password,
      database: cfg.clickhouse.database,
      request_timeout: cfg.clickhouse.requestTimeoutMs,
    });
    
    console.log(`✅ ClickHouse client created: ${cfg.clickhouse.url}`);
  }
  
  return clickHouseClient;
}

/**
 * Close the ClickHouse client and reset internal state.
 */
export async function closeClickHouseClient(): Promise<void> {
  if (clickHouseClient) {
    try {
      await clickHouseClient.close();
      clickHouseClient = null;
      isSchemaInitialized = false;
      console.log('✅ ClickHouse client closed');
    } catch (error) {
      console.error('⚠️  Error closing ClickHouse client:', error);
      throw error;
    }
  }
}

/**
 * Indicate whether schema initialization has been performed.
 */
export function isSchemaReady(): boolean {
  return isSchemaInitialized;
}

/**
 * Reset the schema-initialized flag (useful for tests).
 */
export function resetSchemaFlag(): void {
  isSchemaInitialized = false;
}

/* ───────────────────── Schema initialization ───────────────────── */

/**
 * Create ClickHouse tables from SQL files.
 * Idempotent — safe to call repeatedly.
 */
export async function initializeClickHouseSchema(): Promise<void> {
  if (isSchemaInitialized) {
    console.log('ℹ️  ClickHouse schema already initialized, skipping');
    return;
  }
  
  const client = getClickHouseClient();
  
  try {
    console.log('🔧 Initializing ClickHouse schema from SQL files...');
    
    // Load and execute schema files in order
    const schemasDir = path.join(__dirname, '..', 'schemas');
    const schemaFiles = [
      'usdc_transfer_events.sql',
      'gas_statistics.sql',
      'progress.sql',
      'progress_alter.sql',
      // add new schema files here if needed
    ];
    
    for (const schemaFile of schemaFiles) {
      const schemaPath = path.join(schemasDir, schemaFile);
      
      try {
        const schemaSQL = await readFile(schemaPath, 'utf-8');
        const cleanSQL = schemaSQL.trim();
        
        if (cleanSQL) {
          await client.exec({ query: cleanSQL });
          console.log(`  ✅ Applied schema: ${schemaFile}`);
        } else {
          console.warn(`  ⚠️  Empty schema file: ${schemaFile}`);
        }
      } catch (error) {
        console.error(`  ❌ Failed to apply schema ${schemaFile}:`, error);
        throw error;
      }
    }
    
    isSchemaInitialized = true;
    console.log('✅ ClickHouse schema initialized successfully');
    
  } catch (error) {
    console.error('❌ Error initializing ClickHouse schema:', error);
    throw error;
  }
}

/* ───────────────────── Retry utilities ───────────────────── */

/**
 * Execute an operation with retries and exponential backoff.
 */
export async function retryWithBackoff<T>(
  operation: () => Promise<T>,
  options?: {
    attempts?: number;
    baseDelayMs?: number;
    factor?: number;
    isRetryable?: (error: unknown) => boolean;
  }
): Promise<T> {
  const cfg = getConfig();
  const attempts = options?.attempts ?? cfg.clickhouse.retry.attempts;
  const baseDelayMs = options?.baseDelayMs ?? cfg.clickhouse.retry.baseDelayMs;
  const factor = options?.factor ?? cfg.clickhouse.retry.factor;
  const isRetryable = options?.isRetryable;
  
  let lastError: unknown;
  
  for (let attempt = 0; attempt < attempts; attempt++) {
    try {
      return await operation();
    } catch (error) {
      lastError = error;
      
      // Stop retrying on last attempt
      if (attempt === attempts - 1) {
        break;
      }
      
      // Respect non-retryable errors
      if (isRetryable && !isRetryable(error)) {
        console.warn(`⚠️  Non-retryable error, aborting retry:`, error);
        break;
      }
      
      // Compute backoff delay with jitter
      const delay = Math.floor(
        baseDelayMs * Math.pow(factor, attempt) + Math.random() * 250
      );
      
      console.warn(
        `⚠️  Operation failed (attempt ${attempt + 1}/${attempts}), ` +
        `retrying in ${delay}ms...`,
        error
      );
      
      await new Promise(resolve => setTimeout(resolve, delay));
    }
  }
  
  throw lastError;
}

/* ───────────────────── Helper functions ───────────────────── */

/**
 * Insert rows into ClickHouse with retry logic.
 */
export async function insertRows<T = unknown>(
  table: string,
  rows: T[],
  format: 'JSONEachRow' | 'CSV' = 'JSONEachRow'
): Promise<void> {
  if (rows.length === 0) {
    console.warn(`⚠️  No rows to insert into ${table}`);
    return;
  }
  
  const client = getClickHouseClient();
  
  await retryWithBackoff(async () => {
    await client.insert({
      table,
      values: rows,
      format,
    });
  });
  
  console.log(`✅ Inserted ${rows.length} rows into ${table}`);
}

/**
 * Execute a query with retry logic
 */
export async function executeQuery(query: string): Promise<void> {
  const client = getClickHouseClient();
  
  await retryWithBackoff(async () => {
    await client.exec({ query });
  });
}

/**
 * Query and return JSON results with retry logic
 */
export async function queryJSON<T = unknown>(query: string): Promise<T[]> {
  const client = getClickHouseClient();
  
  return await retryWithBackoff(async () => {
    const result = await client.query({ query });
    const data = await result.json<T>();
    return data.data;
  });
}

/* ───────────────────── Type Exports ───────────────────── */

export type { ClickHouseClient };
export type ClickHouseInsertFn<T = unknown> = (rows: T[]) => Promise<void>;
