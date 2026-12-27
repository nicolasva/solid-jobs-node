'use strict';

// Ruby, Python and Node.js servers share one Redis: the scripts must be the ones of the Ruby version, byte for byte.
const test = require('node:test');
const assert = require('node:assert/strict');
const crypto = require('node:crypto');
const claim = require('../lib/claim');
const recovery = require('../lib/recovery');
const timer = require('../lib/timer');
const { RELEASE } = require('../lib/publication_barrier');
const { encode, fieldTexts, remember } = require('../lib/json_text');

const FINGERPRINTS = {
  RESERVE: '267150e85e9fcf4cd5ac5306e187185706d768fb',
  POP_READY: '566439ecab76a7a3796d302dd320cb7193e5d830',
  REGISTER: '8471ae104cf054a911b2140229322a5df9410d1c',
  ACK: '647596b6683a3f6556626eab555efd34cad2ee28',
  REQUEUE: '17f923edcb14eda0993c03123482e6e749a3e44c',
  PROMOTE: 'a54fe6e055fea05f381ef36811620559a4596fff',
  QUARANTINE: '86ab61335cf147fdf5b9c6e8444b6fe0fae0c90c',
  RESTORE_ONE: '17fa586f8fd7533e6a37d2f763ad4b79ea0d5dff',
  RELEASE: 'ea299fcab1c5af6db813be73b0ece3c373c87ddf',
};

test('the scripts are those of SolidJobs 0.7.0 for Ruby', () => {
  const scripts = { ...claim, ...timer, ...recovery, RELEASE };
  for (const [name, fingerprint] of Object.entries(FINGERPRINTS)) {
    assert.equal(crypto.createHash('sha1').update(scripts[name]).digest('hex'), fingerprint, name);
  }
});

test('a job that is only moved keeps the text of its fields', () => {
  const text = ' { "a\\u0062" : [1.0, "x\\"]"] , "n":12345678901234567890,"t":true, "o" :{"k":[{}]} } ';
  assert.deepEqual([...fieldTexts(text)], [['ab', '[1.0, "x\\"]"]'], ['n', '12345678901234567890'], ['t', 'true'], ['o', '{"k":[{}]}']]);
  const original = JSON.parse(text);
  const moved = remember({ ...original, t: false, added: 'é' }, { text, original });
  assert.equal(encode(moved), '{"ab":[1.0, "x\\"]"],"n":12345678901234567890,"t":false,"o":{"k":[{}]},"added":"é"}');
  assert.equal(encode({ a: 1 }), '{"a":1}');
});
