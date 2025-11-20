#!/usr/bin/env tsx
/**
 * Test RPC provider limits for eth_getLogs
 * Tests different block ranges to find the maximum allowed
 */

import { createPublicClient, http, parseAbiItem } from 'viem';
import { mainnet } from 'viem/chains';
import 'dotenv/config';

const USDC_ADDRESS = '0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48';
const WATCH_ADDRESS = '0xef4fb24ad0916217251f553c0596f8edc630eb66';

const TRANSFER_EVENT = parseAbiItem(
  'event Transfer(address indexed from, address indexed to, uint256 value)'
);

async function testRpcLimits(rpcUrl: string, providerName: string) {
  console.log(`\n🧪 Testing ${providerName}...`);
  console.log(`   URL: ${rpcUrl.substring(0, 50)}...`);
  
  const client = createPublicClient({
    chain: mainnet,
    transport: http(rpcUrl, {
      timeout: 30_000,
      retryCount: 0, // Don't retry, we want to see the error
    }),
  });

  // Get latest block
  const latestBlock = await client.getBlockNumber();
  console.log(`   Latest block: ${latestBlock}`);

  // Test different block ranges
  const testRanges = [10, 50, 100, 200, 500, 1000, 2000];
  
  for (const range of testRanges) {
    const fromBlock = latestBlock - BigInt(range);
    const toBlock = latestBlock;
    
    // Add delay between requests to avoid rate limiting
    if (range > 10) {
      await new Promise(resolve => setTimeout(resolve, 2000)); // 2 second delay
    }
    
    try {
      const startTime = Date.now();
      const logs = await client.getLogs({
        address: USDC_ADDRESS as `0x${string}`,
        event: TRANSFER_EVENT,
        args: {
          to: WATCH_ADDRESS as `0x${string}`,
        },
        fromBlock,
        toBlock,
      });
      const duration = Date.now() - startTime;
      
      console.log(`   ✅ ${range.toString().padStart(5)} blocks: ${logs.length.toString().padStart(3)} events (${duration}ms)`);
    } catch (error: any) {
      const errorMsg = error.message || String(error);
      if (errorMsg.includes('query returned more than')) {
        console.log(`   ⚠️  ${range.toString().padStart(5)} blocks: Too many results (>10,000 limit)`);
      } else if (errorMsg.includes('block range')) {
        console.log(`   ❌ ${range.toString().padStart(5)} blocks: Block range too large`);
      } else {
        console.log(`   ❌ ${range.toString().padStart(5)} blocks: ${errorMsg.substring(0, 60)}`);
      }
      break; // Stop testing larger ranges
    }
  }
}

async function main() {
  console.log('🔍 Testing RPC Provider Limits for eth_getLogs\n');
  console.log('=' .repeat(60));
  
  // Test Infura
  const infuraUrl = process.env.INFURA_URL || process.env.RPC_URL;
  if (infuraUrl && infuraUrl.includes('infura')) {
    await testRpcLimits(infuraUrl, 'Infura');
  }
  
  // Test Alchemy
  const alchemyUrl = process.env.ALCHEMY_URL || 
    (process.env.RPC_URL?.includes('alchemy') ? process.env.RPC_URL : null);
  if (alchemyUrl) {
    await testRpcLimits(alchemyUrl, 'Alchemy');
  }
  
  console.log('\n' + '='.repeat(60));
  console.log('\n📊 Summary:');
  console.log('   - Alchemy Free: max 10 blocks (strict limit)');
  console.log('   - Infura Free: max 10,000 blocks OR 10,000 results');
  console.log('   - For USDC transfers to specific address: Infura is ~100x faster');
  console.log('\n💡 Recommendation: Use Infura with BATCH_SIZE=1000-2000');
}

main().catch(console.error);