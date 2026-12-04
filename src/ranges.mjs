/**
 * 整数半开区间 [start, end) 的集合运算。
 * 传输会断在对象内部、相同区间可以重来，节点只承认自己实际落盘的字节，
 * 因此所有进度都用区间集表达，而不是一个"当前偏移量"。
 */

/** 保持有序、无重叠、相邻即合并的区间列表里插入一个新区间。 */
export function addRange(ranges, start, end) {
  if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) || end < start) {
    throw new Error(`非法区间 [${start}, ${end})`);
  }
  if (start === end) return ranges;
  const next = [];
  let i = 0;
  // 完全落在新区间左侧、且不相邻的旧区间
  while (i < ranges.length && ranges[i][1] < start) {
    next.push(ranges[i]);
    i += 1;
  }
  let mergedStart = start;
  let mergedEnd = end;
  // 与新区间相交或相邻的旧区间，整体吞并
  while (i < ranges.length && ranges[i][0] <= mergedEnd) {
    mergedStart = Math.min(mergedStart, ranges[i][0]);
    mergedEnd = Math.max(mergedEnd, ranges[i][1]);
    i += 1;
  }
  next.push([mergedStart, mergedEnd]);
  while (i < ranges.length) {
    next.push(ranges[i]);
    i += 1;
  }
  return next;
}

/** 区间集覆盖的字节总数。 */
export function covered(ranges) {
  return ranges.reduce((sum, [start, end]) => sum + (end - start), 0);
}

/** 区间集是否完整覆盖 [0, size)。 */
export function coversAll(ranges, size) {
  return ranges.length === 1 && ranges[0][0] === 0 && ranges[0][1] === size;
}

/**
 * 在 [0, size) 内找第一个缺口，返回 {offset, length}；
 * 已齐备时返回 null。用于重连后只补缺的内容。
 */
export function firstGap(ranges, size) {
  let cursor = 0;
  for (const [start, end] of ranges) {
    if (start > cursor) return { offset: cursor, length: start - cursor };
    cursor = Math.max(cursor, end);
    if (cursor >= size) return null;
  }
  if (cursor < size) return { offset: cursor, length: size - cursor };
  return null;
}

/** 丢弃越过实际文件长度的区间（重启后以磁盘证据裁剪旧进度）。 */
export function clampToFileLength(ranges, fileLength) {
  const kept = [];
  for (const [start, end] of ranges) {
    if (start >= fileLength) continue;
    kept.push([start, Math.min(end, fileLength)]);
  }
  return kept;
}
