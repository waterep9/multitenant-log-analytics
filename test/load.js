'use strict';

const { createTestApp, request, createTenant } = require('./helpers');
const { AggregationWorker } = require('../src/worker');

async function main() {
  const app = await createTestApp({ rateLimitPerMinute: 10000, maxBatchSize: 1000 });
  try {
    const tenant = await createTenant(app, '压测租户');
    await request(app.baseUrl, 'POST', '/v1/streams', { name: 'load', retentionDays: 1 }, {
      'X-API-Key': tenant.apiKey
    });
    const total = 500;
    const concurrency = 25;
    let next = 0;
    let accepted = 0;
    const started = Date.now();
    async function worker() {
      while (true) {
        const index = next++;
        if (index >= total) return;
        const result = await request(app.baseUrl, 'POST', '/v1/streams/load/logs', {
          id: `load-${index}`,
          timestamp: '2026-08-27T03:00:00.000Z',
          level: index % 10 === 0 ? 'error' : 'info',
          service: index % 2 === 0 ? 'api' : 'worker',
          message: `load ${index}`
        }, { 'X-API-Key': tenant.apiKey });
        if (result.response.status === 202) accepted += 1;
      }
    }
    await Promise.all(Array.from({ length: concurrency }, worker));
    const aggregator = new AggregationWorker(app.database, { owner: 'load-worker', batchSize: 1000 });
    const aggregated = aggregator.runOnce();
    const elapsedMs = Date.now() - started;
    console.log(JSON.stringify({
      requests: total,
      concurrency,
      accepted,
      aggregated,
      elapsedMs,
      requestsPerSecond: Math.round((total / elapsedMs) * 1000)
    }, null, 2));
  } finally {
    await app.close();
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
