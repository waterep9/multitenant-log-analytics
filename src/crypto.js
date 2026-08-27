'use strict';

const crypto = require('node:crypto');

function randomToken(prefix) {
  return `${prefix}${crypto.randomBytes(24).toString('base64url')}`;
}

function sha256(value) {
  return crypto.createHash('sha256').update(value).digest('hex');
}

module.exports = { randomToken, sha256 };
