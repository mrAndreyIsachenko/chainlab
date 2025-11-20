#!/usr/bin/env tsx
import 'dotenv/config';

const APP_NAME = process.env.APP_NAME || 'debridge-usdc-pipeline';
const NODE_ENV = process.env.NODE_ENV || 'development';
const START_TS = new Date().toISOString();

const MODES = {
  worker: './worker',
  client: './client',
} as const;

function printHelp() {
  console.log(`
${APP_NAME} (${NODE_ENV})
Started: ${START_TS}

Usage:
  tsx index.ts <mode>

Modes:
  - worker
  - client

Examples:
  tsx index.ts worker
  tsx index.ts client
`);
}

function resolveMode(): keyof typeof MODES | undefined {
  const arg = process.argv[2];
  if (!arg) return;
  if (arg.startsWith('--mode=')) {
    return arg.split('=')[1] as keyof typeof MODES;
  }
  return arg as keyof typeof MODES;
}

async function main() {
  const mode = resolveMode();

  if (!mode || !MODES[mode]) {
    console.error(`❌ Unknown or missing mode: "${mode || '(empty)'}"`);
    printHelp();
    process.exit(2);
  }

  console.log(`🚀 Starting ${APP_NAME} in "${mode}" mode (env=${NODE_ENV})`);

  // Basic environment diagnostics (handy inside Docker)
  if (process.env.TEMPORAL_ADDRESS) console.log(`• TEMPORAL_ADDRESS=${process.env.TEMPORAL_ADDRESS}`);
  if (process.env.CLICKHOUSE_HOST) console.log(`• CLICKHOUSE_HOST=${process.env.CLICKHOUSE_HOST}`);

  // Handle fatal errors
  process.on('uncaughtException', (err) => {
    console.error('💥 Uncaught exception:', err);
    process.exit(1);
  });

  process.on('unhandledRejection', (reason) => {
    console.error('💥 Unhandled rejection:', reason);
    process.exit(1);
  });

  // Handle termination signals
  ['SIGINT', 'SIGTERM'].forEach((sig) => {
    process.on(sig, () => {
      console.log(`🛑 Received ${sig}, shutting down...`);
      process.exit(0);
    });
  });

  // Load the requested module
  try {
    await import(MODES[mode]);
  } catch (err) {
    console.error(`❌ Failed to start mode "${mode}":`, err);
    process.exit(1);
  }
}

main().catch((err) => {
  console.error('💥 Fatal error:', err);
  process.exit(1);
});
