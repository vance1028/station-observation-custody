import assert from 'node:assert/strict';
import test from 'node:test';
import { addRange, covered, coversAll, firstGap, clampToFileLength } from '../src/ranges.mjs';

test('区间插入保持有序并合并相邻/重叠区间', () => {
  let ranges = [];
  ranges = addRange(ranges, 10, 20);
  ranges = addRange(ranges, 0, 5);
  assert.deepEqual(ranges, [[0, 5], [10, 20]]);
  // 相邻即合并
  ranges = addRange(ranges, 5, 10);
  assert.deepEqual(ranges, [[0, 20]]);
  // 重复区间幂等
  ranges = addRange(ranges, 3, 8);
  assert.deepEqual(ranges, [[0, 20]]);
  // 大区间吞并
  ranges = addRange(ranges, 30, 40);
  ranges = addRange(ranges, 15, 35);
  assert.deepEqual(ranges, [[0, 40]]);
  assert.equal(covered(ranges), 40);
});

test('缺口定位用于只补缺的字节', () => {
  let ranges = addRange([], 0, 32);
  ranges = addRange(ranges, 64, 96);
  assert.deepEqual(firstGap(ranges, 96), { offset: 32, length: 32 });
  ranges = addRange(ranges, 32, 64);
  assert.equal(firstGap(ranges, 96), null);
  assert.equal(coversAll(ranges, 96), true);
  assert.equal(coversAll([[0, 95]], 96), false);
});

test('重启裁剪：超出实际文件长度的旧进度不被承认', () => {
  const ranges = [[0, 100], [120, 200]];
  const clipped = clampToFileLength(ranges, 150);
  assert.deepEqual(clipped, [[0, 100], [120, 150]]);
  assert.equal(covered(clipped), 130);
  assert.deepEqual(clampToFileLength([[200, 300]], 100), []);
});
