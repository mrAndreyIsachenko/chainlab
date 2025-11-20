import { Worker, NativeConnection } from '@temporalio/worker';
import * as activities from './activities';
import { getConfig } from './config';

async function connectTemporal(address: string, retries = 10): Promise<NativeConnection> {
  let lastError: unknown;

  for (let attempt = 0; attempt < retries; attempt++) {
    try {
      console.log(`Connecting to Temporal at ${address} (attempt ${attempt + 1}/${retries})`);
      return await NativeConnection.connect({ address });
    } catch (error) {
      lastError = error;
      const baseDelay = 500 * Math.pow(2, attempt);
      const jitter = Math.floor(Math.random() * 250);
      const delayMs = Math.min(10_000, baseDelay + jitter);
      console.warn(`Connection failed, retrying in ${delayMs}ms...`);
      await new Promise((resolve) => setTimeout(resolve, delayMs));
    }
  }

  throw new Error(`Failed to connect to Temporal after ${retries} attempts: ${lastError}`);
}

async function run() {
  const config = getConfig();
  console.log('Starting deBridge USDC pipeline worker...');

  const connection = await connectTemporal(config.temporal.address);

  const worker = await Worker.create({
    connection,
    workflowsPath: require.resolve('./workflows'),
    activities,
    taskQueue: config.temporal.taskQueue,
  });

  let shuttingDown = false;
  const shutdown = async (signal: string) => {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log(`Received ${signal}. Stopping worker...`);
    await worker.shutdown();
  };

  process.on('SIGTERM', () => void shutdown('SIGTERM'));
  process.on('SIGINT', () => void shutdown('SIGINT'));

  try {
    await worker.run();
  } finally {
    console.log('Worker run loop finished');
  }
}

run().catch((error) => {
  console.error('Worker failed to start:', error);
  process.exit(1);
});
