#!/usr/bin/env ts-node

/**
 * Script to check pipeline progress towards 5000 events target
 * 
 * Usage:
 *   npm run check-progress
 *   # or
 *   ts-node scripts/check-progress.ts
 */

import 'dotenv/config';
import { getConfig } from '../src/config';
import { getClickHouseClient, closeClickHouseClient } from '../src/clickhouse';

const TARGET_EVENTS = 5000;

async function checkProgress() {
  // Validate config first
  try {
    getConfig();
  } catch (error) {
    console.error('❌ Configuration error:', error);
    process.exit(1);
  }
  
  const client = getClickHouseClient();

  try {
    console.log('📊 Checking pipeline progress...\n');

    // 1. Get total events collected
    const eventsResult = await client.query({
      query: 'SELECT COUNT(*) as total FROM usdc_transfer_events',
    });
    const eventsData = await eventsResult.json<{ total: string }>();
    const totalEvents = parseInt(eventsData.data[0]?.total || '0');

    // 2. Get unique transactions
    const txResult = await client.query({
      query: 'SELECT COUNT(DISTINCT tx_hash) as unique_tx FROM usdc_transfer_events',
    });
    const txData = await txResult.json<{ unique_tx: string }>();
    const uniqueTx = parseInt(txData.data[0]?.unique_tx || '0');

    // 3. Get last processed block
    const progressResult = await client.query({
      query: `
        SELECT 
          addr, 
          last_processed_block, 
          updated_at 
        FROM progress 
        ORDER BY updated_at DESC 
        LIMIT 1
      `,
    });
    const progressData = await progressResult.json<{
      addr: string;
      last_processed_block: number;
      updated_at: string;
    }>();
    const lastProgress = progressData.data[0];

    // 4. Get date range of collected events
    const dateRangeResult = await client.query({
      query: `
        SELECT 
          MIN(timestamp) as first_event,
          MAX(timestamp) as last_event
        FROM usdc_transfer_events
      `,
    });
    const dateRangeData = await dateRangeResult.json<{
      first_event: string;
      last_event: string;
    }>();
    const dateRange = dateRangeData.data[0];

    // Calculate progress
    const progressPercent = Math.min(100, Math.round((totalEvents / TARGET_EVENTS) * 100));
    const remaining = Math.max(0, TARGET_EVENTS - totalEvents);

    // Display results
    console.log('═══════════════════════════════════════════════════════');
    console.log('                  PIPELINE PROGRESS                    ');
    console.log('═══════════════════════════════════════════════════════');
    console.log();
    console.log(`🎯 Target:              ${TARGET_EVENTS.toLocaleString()} events`);
    console.log(`✅ Collected:           ${totalEvents.toLocaleString()} events`);
    console.log(`📊 Progress:            ${progressPercent}%`);
    console.log(`⏳ Remaining:           ${remaining.toLocaleString()} events`);
    console.log();
    console.log('───────────────────────────────────────────────────────');
    console.log();
    console.log(`🔗 Unique Transactions: ${uniqueTx.toLocaleString()}`);
    console.log(`📦 Events per TX:       ${uniqueTx > 0 ? (totalEvents / uniqueTx).toFixed(2) : '0'}`);
    console.log();

    if (lastProgress) {
      console.log('───────────────────────────────────────────────────────');
      console.log();
      console.log(`📍 Last Block:          ${lastProgress.last_processed_block.toLocaleString()}`);
      console.log(`🏷️  Address:             ${lastProgress.addr}`);
      console.log(`🕐 Last Update:         ${new Date(lastProgress.updated_at).toLocaleString()}`);
      console.log();
    }

    if (dateRange?.first_event && dateRange?.last_event) {
      console.log('───────────────────────────────────────────────────────');
      console.log();
      console.log(`📅 Date Range:`);
      console.log(`   First Event:         ${new Date(dateRange.first_event).toLocaleString()}`);
      console.log(`   Last Event:          ${new Date(dateRange.last_event).toLocaleString()}`);
      console.log();
    }

    console.log('═══════════════════════════════════════════════════════');

    // Progress bar
    const barLength = 50;
    const filledLength = Math.round((progressPercent / 100) * barLength);
    const emptyLength = barLength - filledLength;
    const progressBar = '█'.repeat(filledLength) + '░'.repeat(emptyLength);
    console.log();
    console.log(`[${progressBar}] ${progressPercent}%`);
    console.log();

    // Status message
    if (totalEvents >= TARGET_EVENTS) {
      console.log('🎉 TARGET REACHED! Pipeline has collected 5000+ events.');
    } else if (totalEvents > 0) {
      console.log(`⏳ In progress... ${remaining.toLocaleString()} events remaining.`);
    } else {
      console.log('⚠️  No events collected yet. Pipeline may not have started.');
    }
    console.log();

  } catch (error) {
    console.error('❌ Error checking progress:', error);
    process.exit(1);
  } finally {
    await closeClickHouseClient();
  }
}

// Run the script
checkProgress().catch(console.error);