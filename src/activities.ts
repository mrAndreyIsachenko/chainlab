
import { createPublicClient, http, parseAbiItem } from 'viem';
import { mainnet } from 'viem/chains';
import 'dotenv/config';
import { writeFile } from 'fs/promises';
import pLimit from 'p-limit';
import { Context } from '@temporalio/activity';
import { getConfig } from './config';
import {
  getClickHouseClient,
  initializeClickHouseSchema,
  closeClickHouseClient as closeClickHouse,
  retryWithBackoff
} from './clickhouse';
import { InvalidConfigError, InvalidAddressError } from './errors';
import { SQL } from './sql';

// More precise type describing the merged transaction payload
interface TransactionEvent {
  blockNumber: string;
  transactionHash: `0x${string}`;
  fromAddress: string;
  toAddress: string;
  value: string;
  gasPrice: string;
  gasUsed: string;
  timestamp: string; // ISO 8601 format
}

// Lazily create RPC client (on the first activity invocation)
let rpcClient: ReturnType<typeof createPublicClient> | null = null;

function getRpcClient() {
  if (!rpcClient) {
    const cfg = getConfig(); // throws if configuration is invalid
    const transport = http(cfg.pipeline.rpcUrl);
    rpcClient = createPublicClient({
      chain: mainnet,
      transport,
    });
    console.log(`✅ RPC client initialized: ${cfg.pipeline.rpcUrl}`);
  }
  return rpcClient;
}

// Read contract addresses from configuration
function getContractAddresses() {
  const cfg = getConfig();
  return {
    USDC_CONTRACT_ADDRESS: cfg.pipeline.usdcContractAddress as `0x${string}`,
    DBR_ADDRESS: cfg.pipeline.dbrAddress as `0x${string}`,
  };
}

const TRANSFER_EVENT_ABI = parseAbiItem('event Transfer(address indexed from, address indexed to, uint256 value)');

interface ProgressState {
  hasRow: boolean;
  lastProcessedBlock: bigint;
  earliestProcessedBlock: bigint;
}

function toBigInt(value: unknown): bigint {
  if (typeof value === 'bigint') return value;
  if (typeof value === 'number') return BigInt(value);
  if (typeof value === 'string' && value.trim() !== '') {
    try {
      return BigInt(value);
    } catch {
      return 0n;
    }
  }
  return 0n;
}

async function fetchProgressState(watchAddress: string): Promise<ProgressState> {
  const ch = getClickHouseClient();
  
  try {
    const result = await ch.query({
      query: SQL.selectProgressState,
      query_params: { addr: watchAddress.toLowerCase() }
    });

    const data = await result.json<{ last_processed_block?: string | number; earliest_processed_block?: string | number }>();
    const row = data.data?.[0];

    if (row) {
      return {
        hasRow: true,
        lastProcessedBlock: toBigInt(row.last_processed_block),
        earliestProcessedBlock: toBigInt(row.earliest_processed_block)
      };
    }
  } catch (error) {
    console.warn('⚠️  Error reading progress state, defaulting to 0/0:', error);
  }

  return {
    hasRow: false,
    lastProcessedBlock: 0n,
    earliestProcessedBlock: 0n
  };
}

// Exported for manual shutdown (e.g. test cleanup)
export async function closeClickHouseClient(): Promise<void> {
  await closeClickHouse();
}

// ============================================================================
// PRODUCTION-READY ACTIVITIES WITH HEARTBEAT AND LIGHTWEIGHT SUMMARIES
// ============================================================================

/**
 * Pipeline overrides that can be passed into activities.
 */
type ProcessingDirection = 'forward' | 'backfill';

export interface PipelineConfig {
  usdcContractAddress?: string;
  dbrAddress?: string;
  batchSize?: number;
  maxConcurrency?: number;
  startBlock?: string;
  endBlock?: string;
  direction?: ProcessingDirection;
  mode?: 'auto' | 'forward' | 'backfill';
}

/**
 * Compact summary of processed batch (keeps workflow history slim).
 */
export interface BatchProcessingSummary {
  direction: ProcessingDirection;
  eventsProcessed: number;
  startBlock: string;
  endBlock: string;
  lastProcessedBlock: string;
  minBlock: string;
  maxBlock: string;
  uniqueTransactions: number;
  hasMore: boolean;
  earliestProcessedBlock: string;
}

/**
 * Compact summary returned after statistics calculation.
 */
export interface StatisticsSummary {
  daysProcessed: number;
  dateRange: { from: string; to: string };
  totalGasConsumed: string;
}

/**
 * Fetch the last processed block from ClickHouse.
 * Used for incremental synchronization.
 */
export async function getLastProcessedBlock(pipelineConfig?: PipelineConfig): Promise<string> {
  await initializeClickHouseSchema();
  const cfg = getConfig();
  
  const watchAddress = (pipelineConfig?.dbrAddress ?? cfg.pipeline.dbrAddress) || '';
  const state = await fetchProgressState(watchAddress);

  if (state.hasRow && state.lastProcessedBlock > 0n) {
    console.log(`📍 Last processed block: ${state.lastProcessedBlock}`);
    return state.lastProcessedBlock.toString();
  }

  console.log('📍 No previous progress found, starting fresh');
  return '0';
}

/**
 * Return the total number of events already stored.
 */
export async function getTotalEventsCollected(): Promise<number> {
  await initializeClickHouseSchema();
  const ch = getClickHouseClient();
  
  try {
    const result = await ch.query({
      query: SQL.countUsdcTransferEvents
    });
    
    const data = await result.json<{ total?: string | number }>();
    const total = data.data?.[0]?.total;
    
    if (total !== undefined) {
      const count = typeof total === 'string' ? parseInt(total, 10) : total;
      console.log(`📊 Total events in database: ${count}`);
      return count;
    }
    
    return 0;
  } catch (error) {
    console.warn('⚠️  Error reading total events, assuming 0:', error);
    return 0;
  }
}

/**
 * Get earliest processed block (for backward backfill)
 */
export async function getEarliestProcessedBlock(pipelineConfig?: PipelineConfig): Promise<string> {
  await initializeClickHouseSchema();
  const cfg = getConfig();
  const watchAddress = (pipelineConfig?.dbrAddress ?? cfg.pipeline.dbrAddress) || '';

  const state = await fetchProgressState(watchAddress);
  if (state.hasRow && state.earliestProcessedBlock > 0n) {
    console.log(`📍 Earliest processed block: ${state.earliestProcessedBlock}`);
    return state.earliestProcessedBlock.toString();
  }

  console.log('📍 No earliest block recorded yet');
  return '0';
}

/**
 * Process a single batch of USDC transfer events.
 *
 * ✅ Writes directly to ClickHouse (keeps workflow history lean).
 * ✅ Sends heartbeats to Temporal so progress and timeouts are visible.
 * ✅ Returns a lightweight summary to store in workflow state.
 * ✅ Respects optional configuration overrides passed into the activity.
 *
 * @param pipelineConfig optional pipeline overrides.
 * @returns compact summary of processed batch.
 */
export async function processUsdcTransferBatch(
  pipelineConfig?: PipelineConfig
): Promise<BatchProcessingSummary> {
  const ctx = Context.current();
  
  const configMode = pipelineConfig?.mode ?? getConfig().pipeline.mode ?? 'auto';
  const direction: ProcessingDirection =
    pipelineConfig?.direction
    ?? (configMode === 'backfill' ? 'backfill' : 'forward');
  
  console.log(`🔄 Processing USDC transfer batch (${direction})...`);
  
  // Merge overrides with base configuration
  const cfg = getConfig();
  const usdcAddress = (pipelineConfig?.usdcContractAddress ?? cfg.pipeline.usdcContractAddress) || '';
  const watchAddress = (pipelineConfig?.dbrAddress ?? cfg.pipeline.dbrAddress) || '';
  const batchSize = BigInt(pipelineConfig?.batchSize ?? cfg.pipeline.batchSize ?? 2000);
  const maxConcurrency = pipelineConfig?.maxConcurrency ?? cfg.pipeline.maxConcurrency ?? 2;
  const minBlockLimit = pipelineConfig?.startBlock && pipelineConfig.startBlock !== '0'
    ? BigInt(pipelineConfig.startBlock)
    : 0n;
  const explicitEndBlock = pipelineConfig?.endBlock && pipelineConfig.endBlock !== '0'
    ? BigInt(pipelineConfig.endBlock)
    : null;
  
  // Validate addresses
  if (!usdcAddress || !usdcAddress.match(/^0x[a-fA-F0-9]{40}$/)) {
    throw new InvalidAddressError(`Invalid USDC contract address: ${usdcAddress}`);
  }
  if (!watchAddress || !watchAddress.match(/^0x[a-fA-F0-9]{40}$/)) {
    throw new InvalidAddressError(`Invalid watch address: ${watchAddress}`);
  }
  
  // Ensure tables exist
  await initializeClickHouseSchema();
  const ch = getClickHouseClient();
  
  // Send initial heartbeat
  ctx.heartbeat({ status: 'initializing', progress: 0 });
  
  try {
    // Load current progress
    const progressState = await fetchProgressState(watchAddress);
    const lastProcessedBigInt = progressState.lastProcessedBlock;
    const earliestProcessedBigInt = progressState.earliestProcessedBlock;
    
    const client = getRpcClient();
    const latestBlock = await client.getBlockNumber();
    
    let startBlockBigInt = 0n;
    let endBlockBigInt = 0n;
    let hasMore = true;
    
    if (direction === 'backfill') {
      // Determine upper bound for backward scan
      let backfillEnd = explicitEndBlock !== null
        ? explicitEndBlock
        : (progressState.hasRow && earliestProcessedBigInt > 0n
            ? earliestProcessedBigInt - 1n
            : latestBlock);
      
      if (progressState.hasRow) {
        if ((earliestProcessedBigInt === 0n && explicitEndBlock === null && progressState.lastProcessedBlock > 0n) ||
            (earliestProcessedBigInt > 0n && earliestProcessedBigInt <= minBlockLimit)) {
          console.log('📍 Backfill limit reached; no older blocks remaining within configured range');
          return {
            direction,
            eventsProcessed: 0,
            startBlock: earliestProcessedBigInt.toString(),
            endBlock: earliestProcessedBigInt.toString(),
            lastProcessedBlock: progressState.lastProcessedBlock.toString(),
            minBlock: earliestProcessedBigInt.toString(),
            maxBlock: progressState.lastProcessedBlock.toString(),
            uniqueTransactions: 0,
            hasMore: false,
            earliestProcessedBlock: earliestProcessedBigInt.toString()
          };
        }
      }
      
      if (backfillEnd < minBlockLimit) {
        backfillEnd = minBlockLimit;
        hasMore = false;
      }
      if (backfillEnd < 0n) {
        backfillEnd = 0n;
        hasMore = false;
      }
      
      const proposedStart = backfillEnd >= batchSize - 1n
        ? backfillEnd - (batchSize - 1n)
        : minBlockLimit;
      startBlockBigInt = proposedStart < minBlockLimit ? minBlockLimit : proposedStart;
      if (startBlockBigInt < 0n) startBlockBigInt = 0n;
      if (startBlockBigInt > backfillEnd) startBlockBigInt = backfillEnd;
      
      endBlockBigInt = backfillEnd;
      hasMore = startBlockBigInt > minBlockLimit;
      
      if (!progressState.hasRow) {
        console.log(`📍 Initial backfill: scanning blocks ${startBlockBigInt} -> ${endBlockBigInt} (latest: ${latestBlock})`);
      } else {
        console.log(`📍 Backfill batch: scanning blocks ${startBlockBigInt} -> ${endBlockBigInt} (earliest so far: ${earliestProcessedBigInt})`);
      }
    } else {
      // Forward/live mode
      const HISTORICAL_BLOCKS_LOOKBACK = 500_000n;
      const startOverride = pipelineConfig?.startBlock && pipelineConfig.startBlock !== '0'
        ? BigInt(pipelineConfig.startBlock)
        : null;
      const endOverride = explicitEndBlock;
      
      startBlockBigInt = startOverride
        ? startOverride
        : (lastProcessedBigInt > 0n
            ? lastProcessedBigInt + 1n
            : (latestBlock > HISTORICAL_BLOCKS_LOOKBACK ? latestBlock - HISTORICAL_BLOCKS_LOOKBACK : 1n));
      
      endBlockBigInt = endOverride ?? latestBlock;
      
      const candidateEnd = startBlockBigInt + batchSize - 1n;
      if (candidateEnd < endBlockBigInt) {
        endBlockBigInt = candidateEnd;
      }
      
      if (lastProcessedBigInt === 0n) {
        console.log(`📍 First forward run: starting from block ${startBlockBigInt} (latest - ${HISTORICAL_BLOCKS_LOOKBACK})`);
      } else {
        console.log(`📍 Forward resume: starting from block ${startBlockBigInt} (last processed: ${lastProcessedBigInt})`);
      }
      console.log(`📦 Forward batch range: ${startBlockBigInt} -> ${endBlockBigInt} (latest: ${latestBlock})`);
      hasMore = true;
    }
    
    if (endBlockBigInt < startBlockBigInt) {
      endBlockBigInt = startBlockBigInt;
    }
    
    ctx.heartbeat({ status: 'fetching_logs', startBlock: Number(startBlockBigInt), endBlock: Number(endBlockBigInt) });
    
    // Fetch logs for the current range
    const logs = await retryWithBackoff(() => client.getLogs({
      address: usdcAddress as `0x${string}`,
      event: TRANSFER_EVENT_ABI,
      args: {
        to: watchAddress as `0x${string}`,
      },
      fromBlock: startBlockBigInt,
      toBlock: endBlockBigInt
    }), { attempts: 5, baseDelayMs: 1000, factor: 2 });
    
    console.log(`📊 Found ${logs.length} events in batch`);
    
    if (logs.length === 0) {
      const scannedMinBlock = direction === 'backfill'
        ? startBlockBigInt
        : (progressState.hasRow && earliestProcessedBigInt > 0n ? earliestProcessedBigInt : startBlockBigInt);
      const scannedMaxBlock = endBlockBigInt;
      
      let newEarliestBlock = earliestProcessedBigInt;
      if (!progressState.hasRow || earliestProcessedBigInt === 0n || scannedMinBlock < earliestProcessedBigInt) {
        newEarliestBlock = scannedMinBlock;
      }
      
      let newLatestBlock = lastProcessedBigInt;
      if (scannedMaxBlock > newLatestBlock) {
        newLatestBlock = scannedMaxBlock;
      }
      
      await ch.insert({
        table: 'progress',
        values: [{
          addr: watchAddress.toLowerCase(),
          last_processed_block: Number(newLatestBlock),
          earliest_processed_block: Number(newEarliestBlock)
        }],
        format: 'JSONEachRow'
      });
      
      return {
        direction,
        eventsProcessed: 0,
        startBlock: startBlockBigInt.toString(),
        endBlock: endBlockBigInt.toString(),
        lastProcessedBlock: newLatestBlock.toString(),
        minBlock: scannedMinBlock.toString(),
        maxBlock: scannedMaxBlock.toString(),
        uniqueTransactions: 0,
        hasMore,
        earliestProcessedBlock: newEarliestBlock.toString()
      };
    }
    
    ctx.heartbeat({ status: 'fetching_details', eventsFound: logs.length });
    
    // Keep only valid logs
    const validLogs = logs.filter(log => 
      log.transactionHash !== null && log.blockHash !== null && log.blockNumber !== null
    );
    
    // Fetch receipts and blocks
    const uniqueBlockHashes = [...new Set(validLogs.map(l => l.blockHash!))];
    const limit = pLimit(maxConcurrency);
    
    const receipts = await Promise.all(
      validLogs.map((log, idx) => limit(async () => {
        if (idx % 10 === 0) {
          ctx.heartbeat({ status: 'fetching_receipts', progress: idx / validLogs.length });
        }
        // Throttle for Infura free tier (pause every 20 requests)
        if (idx > 0 && idx % 20 === 0) {
          await new Promise(resolve => setTimeout(resolve, 1000));
        }
        return retryWithBackoff(() => client.getTransactionReceipt({ hash: log.transactionHash }), { attempts: 5, baseDelayMs: 1000, factor: 2 });
      }))
    );
    
    const blocksArray = await Promise.all(
      uniqueBlockHashes.map((hash, idx) => limit(async () => {
        if (idx % 5 === 0) {
          ctx.heartbeat({ status: 'fetching_blocks', progress: idx / uniqueBlockHashes.length });
        }
        // Throttle for Infura free tier (pause every 15 requests)
        if (idx > 0 && idx % 15 === 0) {
          await new Promise(resolve => setTimeout(resolve, 1000));
        }
        return retryWithBackoff(() => client.getBlock({ blockHash: hash }), { attempts: 5, baseDelayMs: 1000, factor: 2 });
      }))
    );
    
    const blocksMap = new Map(blocksArray.map(b => [b.hash, b]));
    
    ctx.heartbeat({ status: 'processing_events', eventsCount: validLogs.length });
    
    // Build combined event data
    const combinedData: TransactionEvent[] = validLogs.map((log, index) => {
      const receipt = receipts[index];
      const block = blocksMap.get(log.blockHash!);
      const timestampMs = block ? Number(block.timestamp) * 1000 : Date.now();
      
      return {
        blockNumber: log.blockNumber.toString(),
        transactionHash: log.transactionHash,
        fromAddress: log.args.from ?? '0x0000000000000000000000000000000000000000',
        toAddress: log.args.to ?? '0x0000000000000000000000000000000000000000',
        value: (log.args.value ?? 0n).toString(),
        gasPrice: (receipt.effectiveGasPrice ?? (receipt as any).gasPrice ?? 0n).toString(),
        gasUsed: (receipt.gasUsed ?? 0n).toString(),
        timestamp: new Date(timestampMs).toISOString(),
      };
    });
    
    // Count unique transactions
    const uniqueTxHashes = new Set(combinedData.map(e => e.transactionHash));
    
    ctx.heartbeat({ status: 'storing_to_clickhouse', eventsCount: combinedData.length });
    
    // Write directly to ClickHouse (nothing goes back to workflow state)
    const eventsData = combinedData.map(event => ({
      tx_hash: event.transactionHash,
      block_number: event.blockNumber,
      from_address: event.fromAddress,
      to_address: event.toAddress,
      amount: event.value,
      gas_price: event.gasPrice,
      gas_used: event.gasUsed,
      timestamp: event.timestamp.replace('T', ' ').replace('Z', ''),
      date: event.timestamp.split('T')[0]
    }));
    
    // Insert in chunks
    const CHUNK_SIZE = 1000;
    for (let i = 0; i < eventsData.length; i += CHUNK_SIZE) {
      const chunk = eventsData.slice(i, i + CHUNK_SIZE);
      await retryWithBackoff(async () => {
        await ch.insert({
          table: 'usdc_transfer_events',
          values: chunk,
          format: 'JSONEachRow'
        });
      });
      
      ctx.heartbeat({ 
        status: 'inserting_events', 
        progress: Math.min(1, (i + CHUNK_SIZE) / eventsData.length) 
      });
    }
    
    // Derive batch block boundaries for the summary
    const blockNumbers = combinedData.map(event => BigInt(event.blockNumber));
    let batchMinBlock = blockNumbers.reduce((min, value) => (value < min ? value : min), blockNumbers[0]);
    let batchMaxBlock = blockNumbers.reduce((max, value) => (value > max ? value : max), blockNumbers[0]);
    
    if (batchMinBlock < startBlockBigInt) batchMinBlock = startBlockBigInt;
    if (batchMaxBlock > endBlockBigInt) batchMaxBlock = endBlockBigInt;
    
    let newEarliestBlock = earliestProcessedBigInt;
    if (!progressState.hasRow || earliestProcessedBigInt === 0n || batchMinBlock < earliestProcessedBigInt) {
      newEarliestBlock = batchMinBlock;
    }
    
    let newLatestBlock = lastProcessedBigInt;
    if (batchMaxBlock > newLatestBlock) {
      newLatestBlock = batchMaxBlock;
    }
    
    await ch.insert({
      table: 'progress',
      values: [{
        addr: watchAddress.toLowerCase(),
        last_processed_block: Number(newLatestBlock),
        earliest_processed_block: Number(newEarliestBlock)
      }],
      format: 'JSONEachRow'
    });
    
    console.log(`✅ Batch processed: ${combinedData.length} events, ${uniqueTxHashes.size} unique transactions`);
    
    // Return compact summary (no raw data). Convert bigint values to string for Temporal.
    return {
      direction,
      eventsProcessed: combinedData.length,
      startBlock: startBlockBigInt.toString(),
      endBlock: endBlockBigInt.toString(),
      lastProcessedBlock: newLatestBlock.toString(),
      minBlock: batchMinBlock.toString(),
      maxBlock: batchMaxBlock.toString(),
      uniqueTransactions: uniqueTxHashes.size,
      hasMore,
      earliestProcessedBlock: newEarliestBlock.toString()
    };
    
  } catch (error) {
    console.error('❌ Error processing batch:', error);
    throw error;
  }
}

/**
 * Calculate gas metrics based on ClickHouse data and persist the result.
 *
 * ✅ Reads directly from ClickHouse (no workflow history bloat).
 * ✅ Uses SQL window functions for all computations.
 * ✅ Writes aggregated values back to ClickHouse.
 * ✅ Returns a compact summary for the workflow state.
 *
 * @param pipelineConfig optional pipeline overrides.
 * @returns compact summary of computed statistics.
 */
export async function calculateAndStoreGasStatistics(
  pipelineConfig?: PipelineConfig
): Promise<StatisticsSummary> {
  const ctx = Context.current();
  
  console.log('📊 Calculating gas statistics from ClickHouse using SQL window functions...');
  
  await initializeClickHouseSchema();
  const ch = getClickHouseClient();
  
  ctx.heartbeat({ status: 'calculating_with_sql' });
  
  try {
    // Single SQL query with window functions handles everything:
    // 1. Deduplicates by tx_hash via ROW_NUMBER().
    // 2. Aggregates daily gas totals and price stats.
    // 3. Computes cumulative sum using SUM() OVER (ORDER BY date).
    // 4. Computes 7-day moving average using AVG() OVER (... ROWS BETWEEN 6 PRECEDING AND CURRENT ROW).
    const result = await retryWithBackoff(async () => {
      return await ch.query({
        query: SQL.gasStatisticsCalculation,
        format: 'JSONEachRow'
      });
    });

    type StatsRowType = {
      date: string;
      avg_gas_price: string;
      median_gas_price: string;
      min_gas_price: string;
      max_gas_price: string;
      total_gas_used: string;
      cumulative_gas: string;
      moving_avg_7d: string;
    };
    
    const dailyStats = (await result.json<StatsRowType>()) as unknown as { data: StatsRowType[] };
    
    if (!dailyStats.data || dailyStats.data.length === 0) {
      console.log('⚠️  No events found in database');
      return {
        daysProcessed: 0,
        dateRange: { from: 'N/A', to: 'N/A' },
        totalGasConsumed: '0'
      };
    }
    
    console.log(`✅ Calculated statistics for ${dailyStats.data.length} days using SQL window functions`);
    
    ctx.heartbeat({ status: 'storing_statistics', daysCount: dailyStats.data.length });
    
    // Persist statistics to ClickHouse
    await retryWithBackoff(async () => {
      await ch.insert({
        table: 'gas_statistics',
        values: dailyStats.data,
        format: 'JSONEachRow'
      });
    });
    
    console.log(`✅ Stored ${dailyStats.data.length} daily statistics`);
    
    // Build final summary
    const lastRow = dailyStats.data[dailyStats.data.length - 1];
    
    // Return compact summary
    return {
      daysProcessed: dailyStats.data.length,
      dateRange: {
        from: dailyStats.data[0].date,
        to: lastRow.date
      },
      totalGasConsumed: lastRow.cumulative_gas
    };
    
  } catch (error) {
    console.error('❌ Error calculating statistics:', error);
    throw error;
  }
}

/**
 * Produce output JSON based on statistics stored in ClickHouse.
 * Reads directly from the database (nothing flows through the workflow).
 *
 * @param pipelineConfig optional configuration overrides (reserved for future use).
 */
export async function createOutputFileFromClickHouse(
  pipelineConfig?: PipelineConfig
): Promise<void> {
  console.log('📄 Creating output file from ClickHouse data...');
  
  await initializeClickHouseSchema();
  const ch = getClickHouseClient();
  
  try {
    // Query statistics from ClickHouse
    const result = await ch.query({
      query: SQL.selectGasStatistics
    });
    
    const stats = await result.json<{
      date: string;
      total_gas_used: string;
      cumulative_gas: string;
      moving_avg_7d: string;
    }>();
    
    if (!stats.data || stats.data.length === 0) {
      console.log('⚠️  No statistics found in database');
      await writeFile('output.json', JSON.stringify({ 
        error: 'No statistics available',
        dailyGasConsumption: {},
        cumulativeGasConsumption: [],
        movingAverage7d: []
      }, null, 2));
      return;
    }
    
    // Transform data into output format
    const dailyGasConsumption: Record<string, string> = {};
    const cumulativeGasConsumption: Array<{ date: string; cumulativeGas: string }> = [];
    const movingAverage7d: Array<{ date: string; avgGasPrice: string }> = [];
    
    for (const row of stats.data) {
      dailyGasConsumption[row.date] = row.total_gas_used;
      cumulativeGasConsumption.push({
        date: row.date,
        cumulativeGas: row.cumulative_gas
      });
      movingAverage7d.push({
        date: row.date,
        avgGasPrice: row.moving_avg_7d
      });
    }
    
    const output = {
      dailyGasConsumption,
      cumulativeGasConsumption,
      movingAverage7d
    };
    
    await writeFile('output.json', JSON.stringify(output, null, 2));
    console.log(`✅ Output file created: output.json (${stats.data.length} days)`);
    
  } catch (error) {
    console.error('❌ Error creating output file:', error);
    throw error;
  }
}
