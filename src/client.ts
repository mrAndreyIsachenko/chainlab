import 'dotenv/config';

import {
  Client,
  Connection,
  WorkflowExecutionAlreadyStartedError,
  WorkflowFailedError,
  WorkflowIdReusePolicy,
} from '@temporalio/client';
import { ActivityFailure } from '@temporalio/common';
import { nanoid } from 'nanoid';

import { debridgeUsdcPipeline, PipelineConfig } from './workflows';
import {
  buildIdentity,
  buildTemporalUiLink,
  getConfig,
  validateConfig,
} from './config';

function ensureRequiredEnv(): void {
  const errors = validateConfig();
  if (errors.length > 0) {
    throw new Error(`Missing/invalid env: ${errors.join(', ')}`);
  }

  if (!process.env.TEMPORAL_ADDRESS) {
    console.warn('TEMPORAL_ADDRESS is not set, defaulting to localhost:7233');
  }
  if (!process.env.CLICKHOUSE_HOST) {
    console.warn('CLICKHOUSE_HOST is not set, defaulting to http://localhost:8123');
  }
}

async function connectTemporal(address: string, retries = 5): Promise<Connection> {
  let lastError: unknown;

  for (let attempt = 0; attempt < retries; attempt++) {
    try {
      console.log(`Connecting to Temporal at ${address} (attempt ${attempt + 1}/${retries})`);
      return await Connection.connect({ address });
    } catch (error) {
      lastError = error;
      if (attempt < retries - 1) {
        const baseDelay = 500 * Math.pow(2, attempt);
        const jitter = Math.floor(Math.random() * 250);
        const delayMs = baseDelay + jitter;
        console.warn(`Connection failed, retrying in ${delayMs}ms...`);
        await new Promise((resolve) => setTimeout(resolve, delayMs));
      }
    }
  }

  throw new Error(`Failed to connect to Temporal after ${retries} attempts: ${lastError}`);
}

async function run(): Promise<void> {
  console.log('Starting deBridge USDC pipeline client...');
  ensureRequiredEnv();

  const config = getConfig();
  let connection: Connection | null = null;
  let workflowId: string | undefined;
  let runId: string | undefined;

  try {
    connection = await connectTemporal(config.temporal.address);
    console.log(
      `Connected to Temporal at ${config.temporal.address} (namespace: ${config.temporal.namespace})`,
    );

    const client = new Client({
      connection,
      namespace: config.temporal.namespace,
      identity: process.env.TEMPORAL_IDENTITY || buildIdentity('client'),
    });

    workflowId = process.env.WORKFLOW_ID || `${config.temporal.appName}-${nanoid()}`;
    console.log(`Starting workflow ${workflowId}`);

    const pipelineConfig: PipelineConfig = {
      usdcContractAddress: config.pipeline.usdcContractAddress,
      dbrAddress: config.pipeline.dbrAddress,
      batchSize: config.pipeline.batchSize,
      maxConcurrency: config.pipeline.maxConcurrency,
      startBlock: config.pipeline.startBlock,
      endBlock: config.pipeline.endBlock,
      mode: config.pipeline.mode,
    };

    const reusePolicy = process.env.WORKFLOW_ID
      ? WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE
      : WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE;

    let handle;
    try {
      handle = await client.workflow.start(debridgeUsdcPipeline, {
        args: [pipelineConfig],
        taskQueue: config.temporal.taskQueue,
        workflowId,
        workflowIdReusePolicy: reusePolicy,
        workflowExecutionTimeout: '24h',
        workflowRunTimeout: '12h',
        workflowTaskTimeout: '30s',
        memo: {
          startedBy: 'client.ts',
          timestamp: new Date().toISOString(),
        },
      });
      runId = handle.firstExecutionRunId;
    } catch (error) {
      if (error instanceof WorkflowExecutionAlreadyStartedError) {
        console.warn(
          `Workflow with ID "${workflowId}" already exists, attaching to the running execution.`,
        );
        handle = client.workflow.getHandle(workflowId);
        const description = await handle.describe();
        runId =
          (description as any).runId ??
          (description as any).workflowExecutionInfo?.execution?.runId ??
          (description as any).execution?.runId;
      } else {
        throw error;
      }
    }

    console.log('Workflow started successfully');
    console.log(`  Workflow ID: ${workflowId}`);
    console.log(`  Run ID: ${runId}`);
    console.log(`  Task Queue: ${config.temporal.taskQueue}`);
    const uiLink = workflowId && runId ? buildTemporalUiLink(workflowId, runId) : null;
    if (uiLink) {
      console.log(`  View in Temporal UI: ${uiLink}`);
    }

    // Periodically print progress if the workflow exposes the status query.
    const statusInterval = setInterval(async () => {
      try {
        const status = await handle.query('status');
        if (status && typeof status === 'object') {
          const info = status as any;
          console.log(
            `Progress: ${info.totalEvents ?? 0} events, ${info.processedBatches ?? 0} batches, state: ${info.state ?? 'unknown'}`,
          );
        }
      } catch {
        // Query may fail if the workflow already completed; ignore safely.
      }
    }, 10000);

    const result = await handle.result();
    clearInterval(statusInterval);

    console.log('Workflow completed successfully');
    console.log(`  Total events: ${result.totalEvents}`);
    console.log(`  Batches processed: ${result.processedBatches}`);
    if (result.lastBatch) {
      console.log(
        `  Last batch blocks: ${result.lastBatch.startBlock} → ${result.lastBatch.endBlock} (${result.lastBatch.events} events)`,
      );
    }
    console.log(`  Final state: ${result.state}`);
  } catch (error) {
    if (error instanceof WorkflowFailedError) {
      console.error('Workflow failed:', {
        workflowId,
        runId,
        message: error.message,
        name: error.name,
      });

      if (error.cause instanceof ActivityFailure) {
        console.error('Activity failure details:', {
          activityType: error.cause.activityType,
          activityId: error.cause.activityId,
          message: error.cause.message,
          cause: error.cause.cause,
        });
      } else if (error.cause) {
        console.error('Underlying error:', error.cause);
      }

      if (workflowId && runId) {
        console.error(`Inspect in Temporal UI: ${buildTemporalUiLink(workflowId, runId)}`);
      }
    } else {
      console.error('Error executing workflow:', error);
      if (workflowId && runId) {
        console.error(`Inspect in Temporal UI: ${buildTemporalUiLink(workflowId, runId)}`);
      }
    }
    throw error;
  } finally {
    if (connection) {
      await connection.close();
      console.log('Temporal connection closed');
    }
  }
}

run().catch((error) => {
  console.error('Fatal error:', error);
  process.exit(1);
});
