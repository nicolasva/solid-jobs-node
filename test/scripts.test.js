'use strict';

// Ruby, Python and Node.js servers share one Redis: the scripts must be the ones of the Ruby version, byte for byte.
const test = require('node:test');
const assert = require('node:assert/strict');
const crypto = require('node:crypto');
const claim = require('../lib/claim');
const quarantine = require('../lib/quarantine');
const recovery = require('../lib/recovery');
const timer = require('../lib/timer');
const { RELEASE } = require('../lib/publication_barrier');
const { encode, fieldTexts, remember } = require('../lib/json_text');

const FINGERPRINTS = {
  RESERVE: '9140596c51d534aa79271f2a958cf69e5fbd55bf',
  POP_READY: '9039d286eb3ff1ee80a4949823a24922f0a4d42a',
  REGISTER: '8471ae104cf054a911b2140229322a5df9410d1c',
  ACK: '647596b6683a3f6556626eab555efd34cad2ee28',
  REQUEUE: '17f923edcb14eda0993c03123482e6e749a3e44c',
  PROMOTE: 'a54fe6e055fea05f381ef36811620559a4596fff',
  QUARANTINE: '86ab61335cf147fdf5b9c6e8444b6fe0fae0c90c',
  FROM_LIST: '504988cb7c4d1f9e900c9f031c97c2433e905c08',
  POSTPONE: 'b7f7feea0431fcf5591edc9433840f925a6b7449',
  RESTORE_ONE: '2b46f0e8718442d32a4d55ab63d77076c589365f',
  RELEASE: 'ea299fcab1c5af6db813be73b0ece3c373c87ddf',
};

test('the scripts are those of SolidJobs 0.9.0 for Ruby', () => {
  const scripts = { ...claim, ...timer, ...quarantine, ...recovery, RELEASE };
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
