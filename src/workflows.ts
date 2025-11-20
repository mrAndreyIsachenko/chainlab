import { defineQuery, proxyActivities, setHandler } from '@temporalio/workflow';
import type * as activities from './activities';

const {
  processUsdcTransferBatch,
  calculateAndStoreGasStatistics,
  createOutputFileFromClickHouse,
  getTotalEventsCollected,
} = proxyActivities<typeof activities>({
  startToCloseTimeout: '10 minute',
  heartbeatTimeout: '30s',
  retry: {
    initialInterval: '1s',
    backoffCoefficient: 2,
    maximumInterval: '100s',
    maximumAttempts: 5,
    nonRetryableErrorTypes: [
      'InvalidConfigError',
      'AuthError',
      'RateLimitHardError',
      'InvalidAddressError',
      'DataValidationError',
    ],
  },
});

export type PipelineConfig = activities.PipelineConfig;

export interface WorkflowStatus {
  state: 'initializing' | 'processing' | 'completed' | 'failed';
  totalEvents: number;
  processedBatches: number;
  lastBatch?: {
    startBlock: string;
    endBlock: string;
    events: number;
  };
  lastUpdatedAt: number;
}

const TARGET_EVENTS = 5000;

export const statusQuery = defineQuery<WorkflowStatus>('status');

export async function debridgeUsdcPipeline(
  pipelineOverrides?: PipelineConfig,
): Promise<WorkflowStatus> {
  const status: WorkflowStatus = {
    state: 'initializing',
    totalEvents: 0,
    processedBatches: 0,
    lastUpdatedAt: Date.now(),
  };

  setHandler(statusQuery, () => status);

  try {
    status.state = 'processing';
    status.lastUpdatedAt = Date.now();

    status.totalEvents = await getTotalEventsCollected();
    
    let direction: 'forward' | 'backfill' =
      status.totalEvents >= TARGET_EVENTS ? 'forward' : 'backfill';
    
    while (true) {
      const summary = await processUsdcTransferBatch({
        ...pipelineOverrides,
        mode: direction,
        direction,
      });
    
      status.processedBatches += 1;
      status.totalEvents += summary.eventsProcessed;
      status.lastBatch = {
        startBlock: summary.startBlock,
        endBlock: summary.endBlock,
        events: summary.eventsProcessed,
      };
      status.lastUpdatedAt = Date.now();
    
      if (direction === 'backfill') {
        // Keep walking backwards until the target is reached or history is exhausted
        const shouldSwitchToForward =
          status.totalEvents >= TARGET_EVENTS ||
          !summary.hasMore ||
          summary.eventsProcessed === 0;
    
        if (!shouldSwitchToForward) {
          continue;
        }
    
        // Switch to forward mode to catch up with the tip
        direction = 'forward';
        continue;
      }
    
      // One forward pass is enough to finish the loop
      break;
    }

    await calculateAndStoreGasStatistics(pipelineOverrides);
    await createOutputFileFromClickHouse(pipelineOverrides);

    status.state = 'completed';
    status.lastUpdatedAt = Date.now();
  } catch (error) {
    status.state = 'failed';
    status.lastUpdatedAt = Date.now();
    throw error;
  }
  return status;
}
