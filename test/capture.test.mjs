import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { spawn } from 'node:child_process';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import { readCapture } from '../src/capture.mjs';

test('台账和来件可以由独立进程读取', async () => {
  const catalog = JSON.parse(await readFile(new URL('../fixtures/catalog.json', import.meta.url)));
  assert.ok(Object.keys(catalog).length >= 2);
  const expected = await readCapture();
  assert.ok(expected.length >= 10);
  const child = spawn(process.execPath, ['src/capture.mjs', 'stream'], { stdio: ['ignore', 'pipe', 'inherit'] });
  const exit = once(child, 'exit');
  let output = '';
  child.stdout.setEncoding('utf8');
  for await (const chunk of child.stdout) {
    output += chunk;
  }
  assert.deepEqual(await exit, [0, null]);
  assert.deepEqual(output.trimEnd().split('\n').map(line => JSON.parse(line)), expected);
});

test('台架时标有序，身份和事件完整', async () => {
  const frames = await readCapture();
  assert.ok(new Set(frames.map(frame => frame.kind)).size >= 4);
  assert.ok(new Set(frames.map(frame => frame.source)).size >= 3);
  let previous = -1;
  const ids = new Set();
  for (const frame of frames) {
    assert.ok(Number.isSafeInteger(frame.at) && frame.at >= previous);
    assert.ok(typeof frame.kind === 'string' && frame.kind.length > 0);
    assert.ok(typeof frame.source === 'string' && frame.source.length > 0);
    assert.ok(frame.data && Object.getPrototypeOf(frame.data) === Object.prototype);
    ids.add(frame.id);
    previous = frame.at;
  }
  assert.equal(ids.size, frames.length);
});

test('清单对象的大小、摘要、共享引用与修订', async () => {
  const packages = JSON.parse(await readFile(new URL('../fixtures/packages.json', import.meta.url)));
  assert.ok(packages.length >= 3);
  const byObservation = new Map();
  for (const item of packages) {
    const revisions = byObservation.get(item.observation) ?? new Set();
    assert.ok(!revisions.has(item.revision));
    revisions.add(item.revision);
    byObservation.set(item.observation, revisions);
    for (const object of item.items) {
      const bytes = await readFile(new URL('../fixtures/payloads/' + object.object, import.meta.url));
      assert.equal(bytes.length, object.bytes);
      assert.equal(createHash('sha256').update(bytes).digest('hex'), object.sha256);
    }
  }
  assert.ok([...byObservation.values()].some(revisions => revisions.size > 1));
  const hashes = packages.flatMap(item => item.items.map(object => object.sha256));
  assert.ok(new Set(hashes).size < hashes.length);
});
