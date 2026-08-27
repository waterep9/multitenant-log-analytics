'use strict';

const { loadConfig } = require('./config');
const { LogDatabase } = require('./database');
const { AggregationWorker } = require('./worker');

async function main() {
  const config = loadConfig();
  const database = new LogDatabase(config.databasePath);
  const worker = new AggregationWorker(database, {
    batchSize: config.workerBatchSize,
    leaseMs: config.workerLeaseMs,
    pollMs: config.workerPollMs
  });
  const shutdown = () => {
    worker.stop();
    database.close();
    process.exit(0);
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
  await worker.start();
}

if (require.main === module) {
  main().catch((error) => {
    console.error(error);
    process.exitCode = 1;
  });
}
