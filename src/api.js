'use strict';

const { URL } = require('node:url');

function json(res, statusCode, body, headers = {}) {
  const payload = Buffer.from(JSON.stringify(body));
  res.writeHead(statusCode, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': payload.length,
    ...headers
  });
  res.end(payload);
}

function text(res, statusCode, body, headers = {}) {
  const payload = Buffer.from(body);
  res.writeHead(statusCode, {
    'Content-Type': 'text/plain; charset=utf-8',
    'Content-Length': payload.length,
    ...headers
  });
  res.end(payload);
}

async function readJson(req, maxBytes) {
  const chunks = [];
  let size = 0;
  for await (const chunk of req) {
    size += chunk.length;
    if (size > maxBytes) {
      const error = new Error('请求体过大');
      error.statusCode = 413;
      throw error;
    }
    chunks.push(chunk);
  }
  const textValue = Buffer.concat(chunks).toString('utf8');
  return textValue ? JSON.parse(textValue) : {};
}

function createApi({ service, database, limiter, metrics, config }) {
  return async function handler(req, res) {
    const started = Date.now();
    try {
      const url = new URL(req.url, 'http://localhost');
      if (req.method === 'GET' && url.pathname === '/health') {
        text(res, 200, 'ok');
        return;
      }
      if (req.method === 'GET' && url.pathname === '/metrics') {
        text(res, 200, metrics.render(database.stats()), {
          'Content-Type': 'text/plain; version=0.0.4; charset=utf-8'
        });
        return;
      }

      const isAdmin = url.pathname.startsWith('/admin/');
      const tenant = isAdmin ? null : service.authenticate(req.headers['x-api-key']);
      if (isAdmin) {
        if (req.headers.authorization !== `Bearer ${config.adminToken}`) {
          json(res, 401, { error: '未授权' });
          return;
        }
      } else {
        if (!tenant) {
          json(res, 401, { error: '无效的 API Key' });
          return;
        }
        const allowance = limiter.check(tenant.id);
        if (!allowance.allowed) {
          metrics.increment('log_rate_limited_total');
          json(res, 429, { error: '请求过于频繁' }, {
            'Retry-After': String(Math.ceil(allowance.retryAfterMs / 1000))
          });
          return;
        }
      }

      if (req.method === 'POST' && url.pathname === '/admin/tenants') {
        json(res, 201, service.createTenant(await readJson(req, config.maxPayloadBytes)));
        return;
      }
      if (req.method === 'POST' && url.pathname === '/v1/streams') {
        json(res, 201, service.createStream(tenant, await readJson(req, config.maxPayloadBytes)));
        return;
      }
      if (req.method === 'GET' && url.pathname === '/v1/streams') {
        json(res, 200, { items: database.listStreams(tenant.id) });
        return;
      }

      const ingestMatch = url.pathname.match(/^\/v1\/streams\/([^/]+)\/logs$/);
      if (ingestMatch && req.method === 'POST') {
        const streamName = decodeURIComponent(ingestMatch[1]);
        const result = service.ingest(tenant, streamName, await readJson(req, config.maxPayloadBytes));
        metrics.increment('logs_ingested_total', result.created);
        json(res, result.created > 0 ? 202 : 200, result);
        return;
      }
      if (ingestMatch && req.method === 'GET') {
        const stream = service.resolveStream(tenant, decodeURIComponent(ingestMatch[1]));
        json(res, 200, {
          items: database.queryLogs(tenant.id, stream.id, {
            level: url.searchParams.get('level'),
            service: url.searchParams.get('service'),
            from: url.searchParams.get('from'),
            to: url.searchParams.get('to'),
            limit: Math.min(Number(url.searchParams.get('limit')) || 100, 500)
          })
        });
        return;
      }

      const rollupMatch = url.pathname.match(/^\/v1\/streams\/([^/]+)\/rollups$/);
      if (rollupMatch && req.method === 'GET') {
        const stream = service.resolveStream(tenant, decodeURIComponent(rollupMatch[1]));
        const now = new Date();
        const from = url.searchParams.get('from') || new Date(now.getTime() - 60 * 60000).toISOString();
        const to = url.searchParams.get('to') || now.toISOString();
        json(res, 200, { items: database.queryRollups(tenant.id, stream.id, from, to) });
        return;
      }

      const ruleMatch = url.pathname.match(/^\/v1\/streams\/([^/]+)\/alert-rules$/);
      if (ruleMatch && req.method === 'POST') {
        json(res, 201, service.createAlertRule(
          tenant,
          decodeURIComponent(ruleMatch[1]),
          await readJson(req, config.maxPayloadBytes)
        ));
        return;
      }
      if (ruleMatch && req.method === 'GET') {
        const stream = service.resolveStream(tenant, decodeURIComponent(ruleMatch[1]));
        json(res, 200, { items: database.listAlertRules(tenant.id, stream.id) });
        return;
      }

      const alertMatch = url.pathname.match(/^\/v1\/streams\/([^/]+)\/alerts$/);
      if (alertMatch && req.method === 'GET') {
        const stream = service.resolveStream(tenant, decodeURIComponent(alertMatch[1]));
        json(res, 200, { items: database.listAlerts(tenant.id, stream.id) });
        return;
      }

      json(res, 404, { error: '未找到资源' });
    } catch (error) {
      json(res, error.statusCode || 400, { error: error.message });
    } finally {
      metrics.increment('log_http_requests_total');
      metrics.increment('log_http_request_duration_ms_total', Date.now() - started);
    }
  };
}

module.exports = { createApi };
