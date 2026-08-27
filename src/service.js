'use strict';

const crypto = require('node:crypto');
const { randomToken, sha256 } = require('./crypto');

const LEVELS = new Set(['debug', 'info', 'warn', 'error', 'fatal']);

function requireObject(value, field = '请求体') {
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error(`${field}必须是对象`);
  return value;
}

function requireString(value, field, max = 200) {
  if (typeof value !== 'string' || value.trim() === '') throw new Error(`${field}不能为空`);
  const result = value.trim();
  if (result.length > max) throw new Error(`${field}长度不能超过 ${max}`);
  return result;
}

function positiveInt(value, field, min = 1, max = 1000000) {
  const result = Number(value);
  if (!Number.isInteger(result) || result < min || result > max) {
    throw new Error(`${field}必须是 ${min} 到 ${max} 之间的整数`);
  }
  return result;
}

function normalizeLevel(level) {
  const value = requireString(level, '日志级别', 20).toLowerCase();
  if (!LEVELS.has(value)) throw new Error('日志级别无效');
  return value;
}

function bucketMinute(timestamp) {
  const date = new Date(timestamp);
  date.setUTCSeconds(0, 0);
  return date.toISOString();
}

class LogService {
  constructor(database, config) {
    this.database = database;
    this.config = config;
  }

  createTenant(input) {
    requireObject(input);
    const name = requireString(input.name, '租户名称', 100);
    const apiKey = randomToken('log_');
    const tenant = {
      id: crypto.randomUUID(),
      name,
      apiKeyHash: sha256(apiKey),
      createdAt: new Date().toISOString()
    };
    this.database.createTenant(tenant);
    return { id: tenant.id, name, apiKey, createdAt: tenant.createdAt };
  }

  authenticate(apiKey) {
    return apiKey ? this.database.findTenantByHash(sha256(apiKey)) : null;
  }

  createStream(tenant, input, actor = 'api') {
    requireObject(input);
    const stream = {
      id: crypto.randomUUID(),
      tenantId: tenant.id,
      name: requireString(input.name, '日志流名称', 100),
      retentionDays: input.retentionDays === undefined ? 7 : positiveInt(input.retentionDays, '保留天数', 1, 3650),
      createdAt: new Date().toISOString()
    };
    try {
      const created = this.database.createStream(stream);
      this.audit(tenant.id, actor, 'create_stream', created.id, { name: created.name });
      return created;
    } catch (error) {
      if (error.code === 'ERR_SQLITE_ERROR' && error.errcode === 2067) {
        const conflict = new Error('日志流名称已存在');
        conflict.statusCode = 409;
        throw conflict;
      }
      throw error;
    }
  }

  ingest(tenant, streamName, input, actor = 'api') {
    requireObject(input);
    const stream = this.database.getStreamByName(tenant.id, requireString(streamName, '日志流名称', 100));
    if (!stream) {
      const error = new Error('日志流不存在');
      error.statusCode = 404;
      throw error;
    }
    const logs = Array.isArray(input.logs) ? input.logs : [input];
    if (logs.length === 0 || logs.length > this.config.maxBatchSize) {
      throw new Error(`日志批次大小必须是 1 到 ${this.config.maxBatchSize}`);
    }
    const now = new Date().toISOString();
    let created = 0;
    let duplicated = 0;
    const accepted = [];
    this.database.transaction(() => {
      for (const item of logs) {
        const normalized = this.normalizeLog(tenant.id, stream.id, item, now);
        try {
          this.database.insertLog(normalized, {
            id: crypto.randomUUID(),
            tenantId: tenant.id,
            streamId: stream.id,
            logId: normalized.id,
            availableAt: now,
            createdAt: now
          });
          created += 1;
          accepted.push({ id: normalized.id, ingestKey: normalized.ingestKey });
        } catch (error) {
          if (error.code === 'ERR_SQLITE_ERROR' && error.errcode === 2067) {
            duplicated += 1;
            const existing = this.database.getLogByIngestKey(tenant.id, stream.id, normalized.ingestKey);
            accepted.push({ id: existing.id, ingestKey: normalized.ingestKey, duplicated: true });
            continue;
          }
          throw error;
        }
      }
      this.audit(tenant.id, actor, 'ingest_logs', stream.id, { created, duplicated });
    });
    return { created, duplicated, accepted };
  }

  normalizeLog(tenantId, streamId, item, now) {
    requireObject(item, '日志项');
    const timestamp = item.timestamp ? new Date(item.timestamp).toISOString() : now;
    return {
      id: crypto.randomUUID(),
      tenantId,
      streamId,
      ingestKey: requireString(item.idempotencyKey || item.id, '日志幂等键', 200),
      timestamp,
      level: normalizeLevel(item.level),
      service: requireString(item.service, '服务名', 120),
      message: requireString(item.message, '日志内容', 2000),
      attrsJson: JSON.stringify(requireObject(item.attrs || {}, '日志属性')),
      createdAt: now
    };
  }

  createAlertRule(tenant, streamName, input, actor = 'api') {
    requireObject(input);
    const stream = this.database.getStreamByName(tenant.id, requireString(streamName, '日志流名称', 100));
    if (!stream) {
      const error = new Error('日志流不存在');
      error.statusCode = 404;
      throw error;
    }
    const rule = {
      id: crypto.randomUUID(),
      tenantId: tenant.id,
      streamId: stream.id,
      name: requireString(input.name, '规则名称', 100),
      service: input.service === undefined ? null : requireString(input.service, '服务名', 120),
      level: normalizeLevel(input.level),
      threshold: positiveInt(input.threshold, '阈值', 1, 100000),
      windowMinutes: positiveInt(input.windowMinutes || 1, '窗口分钟数', 1, 1440),
      createdAt: new Date().toISOString()
    };
    try {
      this.database.createAlertRule(rule);
      this.audit(tenant.id, actor, 'create_alert_rule', rule.id, { name: rule.name });
      return rule;
    } catch (error) {
      if (error.code === 'ERR_SQLITE_ERROR' && error.errcode === 2067) {
        const conflict = new Error('告警规则名称已存在');
        conflict.statusCode = 409;
        throw conflict;
      }
      throw error;
    }
  }

  resolveStream(tenant, streamName) {
    const stream = this.database.getStreamByName(tenant.id, requireString(streamName, '日志流名称', 100));
    if (!stream) {
      const error = new Error('日志流不存在');
      error.statusCode = 404;
      throw error;
    }
    return stream;
  }

  audit(tenantId, actor, action, target, detail) {
    this.database.insertAudit({
      id: crypto.randomUUID(),
      tenantId,
      actor,
      action,
      target,
      detailJson: JSON.stringify(detail),
      createdAt: new Date().toISOString()
    });
  }
}

module.exports = {
  LogService,
  requireObject,
  requireString,
  positiveInt,
  normalizeLevel,
  bucketMinute
};
