'use strict';

const http = require('node:http');
const { loadConfig } = require('./config');
const { LogDatabase } = require('./database');
const { LogService } = require('./service');
const { FixedWindowRateLimiter } = require('./rate-limit');
const { Metrics } = require('./metrics');
const { createApi } = require('./api');

function start() {
  const config = loadConfig();
  const database = new LogDatabase(config.databasePath);
  const service = new LogService(database, config);
  const metrics = new Metrics();
  const server = http.createServer(createApi({
    service,
    database,
    metrics,
    config,
    limiter: new FixedWindowRateLimiter(config.rateLimitPerMinute)
  }));
  server.listen(config.port, () => console.log(`log-api listening on ${config.port}`));
  const shutdown = () => server.close(() => {
    database.close();
    process.exit(0);
  });
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

if (require.main === module) start();

module.exports = { start };
