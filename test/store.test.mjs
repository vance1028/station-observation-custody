import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtemp, rm, stat } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { ObjectStore } from '../src/store.mjs';

const sha = buffer => createHash('sha256').update(buffer).digest('hex');

async function freshStore(byteLimit = 1024 * 1024) {
  const dir = await mkdtemp(join(tmpdir(), 'custody-store-'));
  const store = new ObjectStore(join(dir, 'node'), byteLimit);
  await store.init();
  return { dir, store };
}

test('分片写入、断点续传与全量核对', async () => {
  const { dir, store } = await freshStore();
  const payload = Buffer.from('the quick brown fox jumps over the lazy dog'.repeat(128));
  const digest = sha(payload);
  const total = payload.length;

  // 断在对象内部：先写头部，尾部缺失（模拟对象内部断传）
  await store.writeRange(digest, total, 0, payload.subarray(0, 100));
  assert.equal(store.has(digest), false);
  assert.equal(store.status(digest, total).state, 'partial');
  assert.deepEqual(store.nextGap(digest, total), { offset: 100, length: total - 100 });
  assert.equal(store.used(), 100);

  // 重连只补缺的内容
  const gap = store.nextGap(digest, total);
  await store.writeRange(digest, total, gap.offset, payload.subarray(gap.offset));
  assert.equal(store.has(digest), true);
  assert.equal(store.sizeOf(digest), total);

  const got = await store.readAll(digest);
  assert.deepEqual(got, payload);
  await rm(dir, { recursive: true, force: true });
});

test('相同区间重复上送不重复占额度，完整对象去重', async () => {
  const { dir, store } = await freshStore();
  const payload = Buffer.alloc(1000, 7);
  const digest = sha(payload);
  await store.writeRange(digest, 1000, 0, payload.subarray(0, 400));
  await store.writeRange(digest, 1000, 0, payload.subarray(0, 400)); // 完全重复
  await store.writeRange(digest, 1000, 300, payload.subarray(300)); // 部分重叠直到结尾
  assert.equal(store.used(), 1000);
  assert.equal(store.has(digest), true);
  // 已完整后再写直接返回 complete，不产生新字节
  const again = await store.writeRange(digest, 1000, 0, payload.subarray(0, 10));
  assert.equal(again.state, 'complete');
  assert.equal(store.used(), 1000);
  await rm(dir, { recursive: true, force: true });
});

test('落盘预算被严格执行，不能反复承诺同一额度', async () => {
  const { dir, store } = await freshStore(500);
  const digest = sha(Buffer.alloc(900, 1));
  await store.writeRange(digest, 900, 0, Buffer.alloc(500, 1));
  assert.equal(store.used(), 500);
  await assert.rejects(
    store.writeRange(digest, 900, 500, Buffer.alloc(100, 1)),
    error => error.code === 'ENOSPACE',
  );
  // 被拒后额度没有被预支
  assert.equal(store.used(), 500);
  await rm(dir, { recursive: true, force: true });
});

test('摘要不符：完整写入但哈希不对时拒绝提升并清除暂存', async () => {
  const { dir, store } = await freshStore();
  const claimed = sha(Buffer.from('claimed content'));
  const actual = Buffer.from('different bytes on the wire'.repeat(20));
  await assert.rejects(
    store.writeRange(claimed, actual.length, 0, actual),
    error => error.code === 'EHASHMISMATCH',
  );
  assert.equal(store.has(claimed), false);
  assert.equal(store.used(), 0);
  const { ObjectStore: Rebuilt } = await import('../src/store.mjs');
  const rebuilt = new Rebuilt(join(dir, 'node'), 1024 * 1024);
  await rebuilt.init();
  assert.equal(rebuilt.used(), 0);
  await rm(dir, { recursive: true, force: true });
});

test('重启后以实际落盘证据裁剪 journal 声称的区间', async () => {
  const { dir, store } = await freshStore();
  const payload = Buffer.alloc(1200, 9);
  const digest = sha(payload);
  await store.writeRange(digest, 1200, 0, payload.subarray(0, 600));
  await store.writeRange(digest, 1200, 600, payload.subarray(600, 900));
  // 模拟"日志比字节多"：直接截断物理文件，journal 仍声称到 900
  const part = join(dir, 'node', 'partials', `${digest}.part`);
  const handle = await import('node:fs/promises').then(fs => fs.open(part, 'r+'));
  await handle.truncate(700);
  await handle.close();
  assert.equal((await stat(part)).size, 700);

  const rebuilt = new ObjectStore(join(dir, 'node'), 1024 * 1024);
  await rebuilt.init();
  const status = rebuilt.status(digest, 1200);
  assert.equal(status.state, 'partial');
  // 只承认磁盘上确实存在的 [0,700)
  assert.deepEqual(status.ranges, [[0, 700]]);
  assert.equal(rebuilt.used(), 700);
  assert.deepEqual(rebuilt.nextGap(digest, 1200), { offset: 700, length: 500 });

  // 补齐后仍能完成
  await rebuilt.writeRange(digest, 1200, 700, payload.subarray(700));
  assert.equal(rebuilt.has(digest), true);
  assert.deepEqual(await rebuilt.readAll(digest), payload);
  await rm(dir, { recursive: true, force: true });
});

test('乱序写入产生物理洞时不提升，补齐洞后才核对成功', async () => {
  const { dir, store } = await freshStore();
  const payload = Buffer.from('0123456789'.repeat(100)); // 1000 字节
  const digest = sha(payload);
  await store.writeRange(digest, 1000, 0, payload.subarray(0, 300));
  await store.writeRange(digest, 1000, 700, payload.subarray(700)); // 跳到尾部，中间有洞
  assert.equal(store.has(digest), false);
  assert.deepEqual(store.nextGap(digest, 1000), { offset: 300, length: 400 });
  // 补齐洞
  await store.writeRange(digest, 1000, 300, payload.subarray(300, 700));
  assert.equal(store.has(digest), true);
  assert.deepEqual(await store.readAll(digest), payload);
  await rm(dir, { recursive: true, force: true });
});

test('evict 只删除指定完整对象，partial 不可读出', async () => {
  const { dir, store } = await freshStore();
  const payload = Buffer.from('abcdef');
  const digest = sha(payload);
  await store.writeRange(digest, 6, 0, payload.subarray(0, 3));
  assert.throws(() => store.openReadStream(digest), /没有完整副本/);
  await store.writeRange(digest, 6, 3, payload.subarray(3));
  const { stream } = store.openReadStream(digest, 1, 4);
  const chunks = [];
  for await (const block of stream) chunks.push(block);
  assert.deepEqual(Buffer.concat(chunks), Buffer.from('bcd'));
  assert.equal(await store.evict(digest), true);
  assert.equal(store.has(digest), false);
  await rm(dir, { recursive: true, force: true });
});
