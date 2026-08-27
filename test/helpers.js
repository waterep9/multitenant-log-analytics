'use strict';

const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const http = require('node:http');
const { LogDatabase } = require('../src/database');
const { LogService } = require('../src/service');
const { FixedWindowRateLimiter } = require('../src/rate-limit');
const { Metrics } = require('../src/metrics');
const { createApi } = require('../src/api');

async function createTestApp(options = {}) {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'log-analytics-'));
  const database = new LogDatabase(path.join(directory, 'logs.db'));
  const config = {
    adminToken: 'test-admin',
    maxPayloadBytes: 128 * 1024,
    maxBatchSize: options.maxBatchSize || 200,
    rateLimitPerMinute: options.rateLimitPerMinute || 1000
  };
  const service = new LogService(database, config);
  const metrics = new Metrics();
  const server = http.createServer(createApi({
    service,
    database,
    metrics,
    config,
    limiter: new FixedWindowRateLimiter(config.rateLimitPerMinute)
  }));
  await new Promise((resolve) => server.listen(0, resolve));
  return {
    database,
    service,
    baseUrl: `http://127.0.0.1:${server.address().port}`,
    async close() {
      await new Promise((resolve) => server.close(resolve));
      database.close();
      fs.rmSync(directory, { recursive: true, force: true });
    }
  };
}

async function request(baseUrl, method, route, body, headers = {}) {
  const response = await fetch(`${baseUrl}${route}`, {
    method,
    headers: { ...(body === undefined ? {} : { 'Content-Type': 'application/json' }), ...headers },
    body: body === undefined ? undefined : JSON.stringify(body)
  });
  const text = await response.text();
  return { response, body: text ? JSON.parse(text) : null };
}

async function createTenant(app, name = '测试租户') {
  const result = await request(app.baseUrl, 'POST', '/admin/tenants', { name }, {
    Authorization: 'Bearer test-admin'
  });
  return result.body;
}

module.exports = { createTestApp, request, createTenant };
