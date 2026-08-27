'use strict';

const fs = require('node:fs');
const path = require('node:path');
const { DatabaseSync } = require('node:sqlite');

class LogDatabase {
  constructor(filePath) {
    fs.mkdirSync(path.dirname(filePath), { recursive: true });
    this.db = new DatabaseSync(filePath);
    this.db.exec('PRAGMA journal_mode = WAL; PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 5000;');
    this.migrate();
  }

  migrate() {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS tenants (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        api_key_hash TEXT NOT NULL UNIQUE,
        created_at TEXT NOT NULL
      );

      CREATE TABLE IF NOT EXISTS streams (
        id TEXT PRIMARY KEY,
        tenant_id TEXT NOT NULL,
        name TEXT NOT NULL,
        retention_days INTEGER NOT NULL,
        created_at TEXT NOT NULL,
        UNIQUE (tenant_id, name),
        FOREIGN KEY (tenant_id) REFERENCES tenants(id) ON DELETE CASCADE
      );

      CREATE TABLE IF NOT EXISTS logs (
        id TEXT PRIMARY KEY,
        tenant_id TEXT NOT NULL,
        stream_id TEXT NOT NULL,
        ingest_key TEXT NOT NULL,
        timestamp TEXT NOT NULL,
        level TEXT NOT NULL,
        service TEXT NOT NULL,
        message TEXT NOT NULL,
        attrs_json TEXT NOT NULL,
        created_at TEXT NOT NULL,
        UNIQUE (tenant_id, stream_id, ingest_key),
        FOREIGN KEY (tenant_id) REFERENCES tenants(id) ON DELETE CASCADE,
        FOREIGN KEY (stream_id) REFERENCES streams(id) ON DELETE CASCADE
      );

      CREATE TABLE IF NOT EXISTS aggregate_jobs (
        id TEXT PRIMARY KEY,
        tenant_id TEXT NOT NULL,
        stream_id TEXT NOT NULL,
        log_id TEXT NOT NULL UNIQUE,
        status TEXT NOT NULL,
        available_at TEXT NOT NULL,
        lease_owner TEXT,
        lease_expires_at TEXT,
        created_at TEXT NOT NULL,
        processed_at TEXT,
        last_error TEXT,
        FOREIGN KEY (tenant_id) REFERENCES tenants(id) ON DELETE CASCADE,
        FOREIGN KEY (stream_id) REFERENCES streams(id) ON DELETE CASCADE,
        FOREIGN KEY (log_id) REFERENCES logs(id) ON DELETE CASCADE
      );

      CREATE TABLE IF NOT EXISTS log_rollups (
        tenant_id TEXT NOT NULL,
        stream_id TEXT NOT NULL,
        bucket_minute TEXT NOT NULL,
        service TEXT NOT NULL,
        level TEXT NOT NULL,
        count INTEGER NOT NULL,
        updated_at TEXT NOT NULL,
        PRIMARY KEY (tenant_id, stream_id, bucket_minute, service, level),
        FOREIGN KEY (tenant_id) REFERENCES tenants(id) ON DELETE CASCADE,
        FOREIGN KEY (stream_id) REFERENCES streams(id) ON DELETE CASCADE
      );

      CREATE TABLE IF NOT EXISTS alert_rules (
        id TEXT PRIMARY KEY,
        tenant_id TEXT NOT NULL,
        stream_id TEXT NOT NULL,
        name TEXT NOT NULL,
        service TEXT,
        level TEXT NOT NULL,
        threshold INTEGER NOT NULL,
        window_minutes INTEGER NOT NULL,
        active INTEGER NOT NULL DEFAULT 1,
        created_at TEXT NOT NULL,
        UNIQUE (tenant_id, stream_id, name),
        FOREIGN KEY (tenant_id) REFERENCES tenants(id) ON DELETE CASCADE,
        FOREIGN KEY (stream_id) REFERENCES streams(id) ON DELETE CASCADE
      );

      CREATE TABLE IF NOT EXISTS alert_events (
        id TEXT PRIMARY KEY,
        tenant_id TEXT NOT NULL,
        stream_id TEXT NOT NULL,
        rule_id TEXT NOT NULL,
        bucket_minute TEXT NOT NULL,
        observed_count INTEGER NOT NULL,
        status TEXT NOT NULL,
        created_at TEXT NOT NULL,
        UNIQUE (tenant_id, rule_id, bucket_minute),
        FOREIGN KEY (tenant_id) REFERENCES tenants(id) ON DELETE CASCADE,
        FOREIGN KEY (stream_id) REFERENCES streams(id) ON DELETE CASCADE,
        FOREIGN KEY (rule_id) REFERENCES alert_rules(id) ON DELETE CASCADE
      );

      CREATE TABLE IF NOT EXISTS audit_log (
        id TEXT PRIMARY KEY,
        tenant_id TEXT,
        actor TEXT NOT NULL,
        action TEXT NOT NULL,
        target TEXT NOT NULL,
        detail_json TEXT NOT NULL,
        created_at TEXT NOT NULL
      );

      CREATE INDEX IF NOT EXISTS idx_logs_query
      ON logs(tenant_id, stream_id, timestamp DESC);
      CREATE INDEX IF NOT EXISTS idx_jobs_ready
      ON aggregate_jobs(status, available_at, lease_expires_at);
      CREATE INDEX IF NOT EXISTS idx_rollups_query
      ON log_rollups(tenant_id, stream_id, bucket_minute DESC);
    `);
  }

  transaction(fn) {
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const result = fn();
      this.db.exec('COMMIT');
      return result;
    } catch (error) {
      this.db.exec('ROLLBACK');
      throw error;
    }
  }

  createTenant(tenant) {
    this.db.prepare('INSERT INTO tenants (id, name, api_key_hash, created_at) VALUES (?, ?, ?, ?)')
      .run(tenant.id, tenant.name, tenant.apiKeyHash, tenant.createdAt);
    return tenant;
  }

  findTenantByHash(hash) {
    return this.db.prepare('SELECT * FROM tenants WHERE api_key_hash = ?').get(hash) || null;
  }

  createStream(stream) {
    this.db.prepare(`
      INSERT INTO streams (id, tenant_id, name, retention_days, created_at)
      VALUES (?, ?, ?, ?, ?)
    `).run(stream.id, stream.tenantId, stream.name, stream.retentionDays, stream.createdAt);
    return this.getStreamByName(stream.tenantId, stream.name);
  }

  getStreamByName(tenantId, name) {
    return this.db.prepare('SELECT * FROM streams WHERE tenant_id = ? AND name = ?').get(tenantId, name) || null;
  }

  listStreams(tenantId) {
    return this.db.prepare(`
      SELECT id, name, retention_days, created_at
      FROM streams WHERE tenant_id = ? ORDER BY name
    `).all(tenantId);
  }

  insertLog(record, job) {
    this.db.prepare(`
      INSERT INTO logs (
        id, tenant_id, stream_id, ingest_key, timestamp, level, service,
        message, attrs_json, created_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    `).run(
      record.id,
      record.tenantId,
      record.streamId,
      record.ingestKey,
      record.timestamp,
      record.level,
      record.service,
      record.message,
      record.attrsJson,
      record.createdAt
    );
    this.db.prepare(`
      INSERT INTO aggregate_jobs (
        id, tenant_id, stream_id, log_id, status, available_at, created_at
      ) VALUES (?, ?, ?, ?, 'queued', ?, ?)
    `).run(job.id, job.tenantId, job.streamId, job.logId, job.availableAt, job.createdAt);
  }

  getLogByIngestKey(tenantId, streamId, ingestKey) {
    return this.db.prepare(`
      SELECT id, timestamp, level, service, message, attrs_json, created_at
      FROM logs WHERE tenant_id = ? AND stream_id = ? AND ingest_key = ?
    `).get(tenantId, streamId, ingestKey) || null;
  }

  queryLogs(tenantId, streamId, filters) {
    const params = [tenantId, streamId];
    const clauses = ['tenant_id = ?', 'stream_id = ?'];
    if (filters.level) { clauses.push('level = ?'); params.push(filters.level); }
    if (filters.service) { clauses.push('service = ?'); params.push(filters.service); }
    if (filters.from) { clauses.push('timestamp >= ?'); params.push(filters.from); }
    if (filters.to) { clauses.push('timestamp <= ?'); params.push(filters.to); }
    params.push(filters.limit || 100);
    return this.db.prepare(`
      SELECT id, timestamp, level, service, message, attrs_json, created_at
      FROM logs WHERE ${clauses.join(' AND ')}
      ORDER BY timestamp DESC LIMIT ?
    `).all(...params);
  }

  claimJobs(owner, limit, leaseExpiresAt, now) {
    return this.transaction(() => {
      const rows = this.db.prepare(`
        SELECT id FROM aggregate_jobs
        WHERE status = 'queued' AND available_at <= ?
          AND (lease_expires_at IS NULL OR lease_expires_at < ?)
        ORDER BY created_at ASC LIMIT ?
      `).all(now, now, limit);
      const update = this.db.prepare(`
        UPDATE aggregate_jobs
        SET status = 'processing', lease_owner = ?, lease_expires_at = ?
        WHERE id = ? AND status = 'queued'
      `);
      const ids = rows.filter((row) => update.run(owner, leaseExpiresAt, row.id).changes === 1).map((row) => row.id);
      if (ids.length === 0) return [];
      return this.db.prepare(`
        SELECT j.id AS job_id, l.*
        FROM aggregate_jobs j JOIN logs l ON l.id = j.log_id
        WHERE j.id IN (${ids.map(() => '?').join(',')})
      `).all(...ids);
    });
  }

  markJobDone(jobId, now) {
    this.db.prepare(`
      UPDATE aggregate_jobs
      SET status = 'done', processed_at = ?, lease_owner = NULL, lease_expires_at = NULL
      WHERE id = ?
    `).run(now, jobId);
  }

  markJobFailed(jobId, error, now) {
    this.db.prepare(`
      UPDATE aggregate_jobs
      SET status = 'queued', available_at = ?, lease_owner = NULL,
          lease_expires_at = NULL, last_error = ?
      WHERE id = ?
    `).run(now, error.slice(0, 500), jobId);
  }

  incrementRollup(log, bucketMinute, now) {
    this.db.prepare(`
      INSERT INTO log_rollups (
        tenant_id, stream_id, bucket_minute, service, level, count, updated_at
      ) VALUES (?, ?, ?, ?, ?, 1, ?)
      ON CONFLICT(tenant_id, stream_id, bucket_minute, service, level)
      DO UPDATE SET count = count + 1, updated_at = excluded.updated_at
    `).run(log.tenant_id, log.stream_id, bucketMinute, log.service, log.level, now);
  }

  createAlertRule(rule) {
    this.db.prepare(`
      INSERT INTO alert_rules (
        id, tenant_id, stream_id, name, service, level, threshold,
        window_minutes, active, created_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, ?)
    `).run(rule.id, rule.tenantId, rule.streamId, rule.name, rule.service,
      rule.level, rule.threshold, rule.windowMinutes, rule.createdAt);
    return rule;
  }

  listAlertRules(tenantId, streamId) {
    return this.db.prepare(`
      SELECT id, name, service, level, threshold, window_minutes, active, created_at
      FROM alert_rules
      WHERE tenant_id = ? AND stream_id = ?
      ORDER BY name
    `).all(tenantId, streamId);
  }

  activeRulesForLog(log) {
    return this.db.prepare(`
      SELECT * FROM alert_rules
      WHERE tenant_id = ? AND stream_id = ? AND active = 1
        AND level = ?
        AND (service IS NULL OR service = ?)
    `).all(log.tenant_id, log.stream_id, log.level, log.service);
  }

  countForRule(log, rule, bucketMinute) {
    const from = new Date(Date.parse(bucketMinute) - (rule.window_minutes - 1) * 60000).toISOString();
    const serviceClause = rule.service ? 'AND service = ?' : '';
    const params = rule.service
      ? [log.tenant_id, log.stream_id, rule.level, from, bucketMinute, rule.service]
      : [log.tenant_id, log.stream_id, rule.level, from, bucketMinute];
    return this.db.prepare(`
      SELECT COALESCE(SUM(count), 0) AS count
      FROM log_rollups
      WHERE tenant_id = ? AND stream_id = ? AND level = ?
        AND bucket_minute >= ? AND bucket_minute <= ?
        ${serviceClause}
    `).get(...params).count;
  }

  insertAlertEvent(event) {
    try {
      this.db.prepare(`
        INSERT INTO alert_events (
          id, tenant_id, stream_id, rule_id, bucket_minute,
          observed_count, status, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, 'open', ?)
      `).run(event.id, event.tenantId, event.streamId, event.ruleId,
        event.bucketMinute, event.observedCount, event.createdAt);
      return true;
    } catch (error) {
      if (error.code === 'ERR_SQLITE_ERROR' && error.errcode === 2067) return false;
      throw error;
    }
  }

  listAlerts(tenantId, streamId, limit = 50) {
    return this.db.prepare(`
      SELECT e.id, r.name AS rule_name, e.bucket_minute, e.observed_count,
             e.status, e.created_at
      FROM alert_events e JOIN alert_rules r ON r.id = e.rule_id
      WHERE e.tenant_id = ? AND e.stream_id = ?
      ORDER BY e.created_at DESC LIMIT ?
    `).all(tenantId, streamId, limit);
  }

  queryRollups(tenantId, streamId, from, to) {
    return this.db.prepare(`
      SELECT bucket_minute, service, level, count
      FROM log_rollups
      WHERE tenant_id = ? AND stream_id = ?
        AND bucket_minute >= ? AND bucket_minute <= ?
      ORDER BY bucket_minute DESC, service, level
    `).all(tenantId, streamId, from, to);
  }

  insertAudit(entry) {
    this.db.prepare(`
      INSERT INTO audit_log (id, tenant_id, actor, action, target, detail_json, created_at)
      VALUES (?, ?, ?, ?, ?, ?, ?)
    `).run(entry.id, entry.tenantId, entry.actor, entry.action,
      entry.target, entry.detailJson, entry.createdAt);
  }

  stats() {
    return {
      tenants: this.db.prepare('SELECT COUNT(*) AS count FROM tenants').get().count,
      streams: this.db.prepare('SELECT COUNT(*) AS count FROM streams').get().count,
      logs: this.db.prepare('SELECT COUNT(*) AS count FROM logs').get().count,
      jobs_queued: this.db.prepare("SELECT COUNT(*) AS count FROM aggregate_jobs WHERE status = 'queued'").get().count,
      jobs_done: this.db.prepare("SELECT COUNT(*) AS count FROM aggregate_jobs WHERE status = 'done'").get().count,
      alerts_open: this.db.prepare("SELECT COUNT(*) AS count FROM alert_events WHERE status = 'open'").get().count
    };
  }

  close() {
    this.db.close();
  }
}

module.exports = { LogDatabase };
