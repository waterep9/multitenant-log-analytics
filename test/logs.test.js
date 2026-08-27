'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { AggregationWorker } = require('../src/worker');
const { createTestApp, request, createTenant } = require('./helpers');

async function createStream(app, apiKey, name = 'app') {
  return request(app.baseUrl, 'POST', '/v1/streams', { name, retentionDays: 7 }, { 'X-API-Key': apiKey });
}

test('日志接入支持幂等，聚合 Worker 生成分钟统计', async (t) => {
  const app = await createTestApp();
  t.after(() => app.close());
  const tenant = await createTenant(app);
  await createStream(app, tenant.apiKey, 'orders');
  const timestamp = '2026-08-27T01:00:30.000Z';
  const headers = { 'X-API-Key': tenant.apiKey };
  const first = await request(app.baseUrl, 'POST', '/v1/streams/orders/logs', {
    logs: [
      { id: 'log-1', timestamp, level: 'error', service: 'checkout', message: '支付失败', attrs: { orderId: '1' } },
      { id: 'log-2', timestamp, level: 'info', service: 'checkout', message: '重试开始' }
    ]
  }, headers);
  assert.equal(first.response.status, 202);
  assert.equal(first.body.created, 2);
  const repeated = await request(app.baseUrl, 'POST', '/v1/streams/orders/logs', {
    id: 'log-1', timestamp, level: 'error', service: 'checkout', message: '重复'
  }, headers);
  assert.equal(repeated.body.created, 0);
  assert.equal(repeated.body.duplicated, 1);
  const worker = new AggregationWorker(app.database, { owner: 'test-worker', batchSize: 10 });
  assert.equal(worker.runOnce(), 2);
  const rollups = await request(app.baseUrl, 'GET', '/v1/streams/orders/rollups?from=2026-08-27T00:59:00.000Z&to=2026-08-27T01:01:00.000Z', undefined, headers);
  assert.equal(rollups.body.items.length, 2);
  const errorRollup = rollups.body.items.find((item) => item.level === 'error');
  assert.equal(errorRollup.count, 1);
});

test('告警规则在聚合后触发，且同一分钟只产生一次告警', async (t) => {
  const app = await createTestApp();
  t.after(() => app.close());
  const tenant = await createTenant(app);
  await createStream(app, tenant.apiKey, 'prod');
  const headers = { 'X-API-Key': tenant.apiKey };
  const rule = await request(app.baseUrl, 'POST', '/v1/streams/prod/alert-rules', {
    name: '错误突增', service: 'api', level: 'error', threshold: 2, windowMinutes: 1
  }, headers);
  assert.equal(rule.response.status, 201);
  await request(app.baseUrl, 'POST', '/v1/streams/prod/logs', {
    logs: [
      { id: 'e1', timestamp: '2026-08-27T02:00:01.000Z', level: 'error', service: 'api', message: '500' },
      { id: 'e2', timestamp: '2026-08-27T02:00:10.000Z', level: 'error', service: 'api', message: '502' },
      { id: 'e3', timestamp: '2026-08-27T02:00:20.000Z', level: 'error', service: 'api', message: '503' }
    ]
  }, headers);
  const worker = new AggregationWorker(app.database, { owner: 'alert-worker', batchSize: 10 });
  assert.equal(worker.runOnce(), 3);
  const alerts = await request(app.baseUrl, 'GET', '/v1/streams/prod/alerts', undefined, headers);
  assert.equal(alerts.body.items.length, 1);
  assert.equal(alerts.body.items[0].observed_count, 2);
});

test('租户之间日志流和查询互相隔离', async (t) => {
  const app = await createTestApp();
  t.after(() => app.close());
  const first = await createTenant(app, '租户 A');
  const second = await createTenant(app, '租户 B');
  await createStream(app, first.apiKey, 'private');
  await request(app.baseUrl, 'POST', '/v1/streams/private/logs', {
    id: 'secret', level: 'info', service: 'a', message: 'private'
  }, { 'X-API-Key': first.apiKey });
  const hidden = await request(app.baseUrl, 'GET', '/v1/streams/private/logs', undefined, {
    'X-API-Key': second.apiKey
  });
  assert.equal(hidden.response.status, 404);
});

test('多个 Worker 不会重复领取同一批聚合任务', async (t) => {
  const app = await createTestApp();
  t.after(() => app.close());
  const tenant = await createTenant(app);
  await createStream(app, tenant.apiKey, 'lease');
  await request(app.baseUrl, 'POST', '/v1/streams/lease/logs', {
    logs: Array.from({ length: 5 }, (_, index) => ({
      id: `lease-${index}`, level: 'warn', service: 'worker', message: String(index)
    }))
  }, { 'X-API-Key': tenant.apiKey });
  const first = new AggregationWorker(app.database, { owner: 'worker-a', batchSize: 5 });
  const second = new AggregationWorker(app.database, { owner: 'worker-b', batchSize: 5 });
  assert.equal(first.runOnce(), 5);
  assert.equal(second.runOnce(), 0);
  assert.equal(app.database.stats().jobs_done, 5);
});

test('租户限流返回 429', async (t) => {
  const app = await createTestApp({ rateLimitPerMinute: 1 });
  t.after(() => app.close());
  const tenant = await createTenant(app);
  const headers = { 'X-API-Key': tenant.apiKey };
  assert.equal((await request(app.baseUrl, 'GET', '/v1/streams', undefined, headers)).response.status, 200);
  assert.equal((await request(app.baseUrl, 'GET', '/v1/streams', undefined, headers)).response.status, 429);
});
