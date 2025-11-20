import { existsSync, readFileSync } from 'fs';
import * as path from 'path';

const cache = new Map<string, string>();

function resolveSqlPath(filename: string): string {
  const candidates = [
    path.join(__dirname, '..', 'queries', filename),
    path.join(__dirname, 'queries', filename),
  ];

  for (const candidate of candidates) {
    if (existsSync(candidate)) {
      return candidate;
    }
  }

  throw new Error(`SQL file not found: ${filename}`);
}

function loadSql(filename: string): string {
  if (cache.has(filename)) {
    return cache.get(filename)!;
  }

  const filePath = resolveSqlPath(filename);
  const sql = readFileSync(filePath, 'utf8').trim();
  cache.set(filename, sql);
  return sql;
}

export const SQL = {
  selectProgressState: loadSql('select_progress_state.sql'),
  countUsdcTransferEvents: loadSql('count_usdc_transfer_events.sql'),
  gasStatisticsCalculation: loadSql('gas_statistics_calculation.sql'),
  selectGasStatistics: loadSql('select_gas_statistics.sql'),
};
