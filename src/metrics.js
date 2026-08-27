'use strict';

class Metrics {
  constructor() {
    this.counters = new Map();
  }

  increment(name, value = 1) {
    this.counters.set(name, (this.counters.get(name) || 0) + value);
  }

  render(extra = {}) {
    const lines = [
      '# HELP log_analytics_info Log analytics platform information.',
      '# TYPE log_analytics_info gauge',
      'log_analytics_info{version="1"} 1'
    ];
    for (const [name, value] of this.counters) {
      lines.push(`# TYPE ${name} counter`, `${name} ${value}`);
    }
    for (const [name, value] of Object.entries(extra)) {
      lines.push(`# TYPE ${name} gauge`, `${name} ${value}`);
    }
    return `${lines.join('\n')}\n`;
  }
}

module.exports = { Metrics };
