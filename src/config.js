'use strict';

function numberEnv(name, fallback, min, max) {
  const value = Number(process.env[name]);
  if (!Number.isFinite(value)) return fallback;
  return Math.min(Math.max(Math.floor(value), min), max);
}

function loadConfig() {
  return {
    port: numberEnv('PORT', 8798, 1, 65535),
    databasePath: process.env.DATABASE_PATH || 'data/logs.db',
    adminToken: process.env.ADMIN_TOKEN || 'local-admin-token',
    rateLimitPerMinute: numberEnv('RATE_LIMIT_PER_MINUTE', 600, 1, 100000),
    maxPayloadBytes: numberEnv('MAX_PAYLOAD_BYTES', 524288, 1024, 10 * 1024 * 1024),
    maxBatchSize: numberEnv('MAX_BATCH_SIZE', 200, 1, 1000),
    workerBatchSize: numberEnv('WORKER_BATCH_SIZE', 100, 1, 1000),
    workerPollMs: numberEnv('WORKER_POLL_MS', 500, 50, 30000),
    workerLeaseMs: numberEnv('WORKER_LEASE_MS', 30000, 1000, 300000)
  };
}

module.exports = { loadConfig };
