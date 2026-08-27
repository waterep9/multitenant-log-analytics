'use strict';

const crypto = require('node:crypto');
const { bucketMinute } = require('./service');

class AggregationWorker {
  constructor(database, options = {}) {
    this.database = database;
    this.owner = options.owner || process.env.WORKER_ID || `worker-${process.pid}`;
    this.batchSize = options.batchSize || 100;
    this.leaseMs = options.leaseMs || 30000;
    this.pollMs = options.pollMs || 500;
    this.running = false;
  }

  runOnce() {
    const now = new Date().toISOString();
    const jobs = this.database.claimJobs(
      this.owner,
      this.batchSize,
      new Date(Date.now() + this.leaseMs).toISOString(),
      now
    );
    for (const job of jobs) {
      try {
        this.processJob(job);
        this.database.markJobDone(job.job_id, new Date().toISOString());
      } catch (error) {
        this.database.markJobFailed(job.job_id, error.message, new Date().toISOString());
      }
    }
    return jobs.length;
  }

  processJob(log) {
    this.database.transaction(() => {
      const bucket = bucketMinute(log.timestamp);
      const now = new Date().toISOString();
      this.database.incrementRollup(log, bucket, now);
      const rules = this.database.activeRulesForLog(log);
      for (const rule of rules) {
        const observed = this.database.countForRule(log, rule, bucket);
        if (observed >= rule.threshold) {
          this.database.insertAlertEvent({
            id: crypto.randomUUID(),
            tenantId: log.tenant_id,
            streamId: log.stream_id,
            ruleId: rule.id,
            bucketMinute: bucket,
            observedCount: observed,
            createdAt: now
          });
        }
      }
    });
  }

  async start() {
    this.running = true;
    while (this.running) {
      const processed = this.runOnce();
      if (processed === 0) await new Promise((resolve) => setTimeout(resolve, this.pollMs));
    }
  }

  stop() {
    this.running = false;
  }
}

module.exports = { AggregationWorker };
