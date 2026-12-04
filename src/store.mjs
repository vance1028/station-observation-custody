/**
 * 内容寻址对象库。
 *
 * 目录布局（每个节点一个独立根目录）：
 *   objects/<sha256>            已核对完整的对象（原子 rename 落盘）
 *   objects/<sha256>.meta       完整对象的元数据 {sha256,bytes}
 *   partials/<sha256>.part      未传完的字节，按真实偏移写入（可能稀疏）
 *   partials/<sha256>.journal   已落盘区间的追加日志，重启后据此恢复
 *
 * 关键不变式：
 *  - 只有全量 SHA-256 核对通过、原子改名进 objects/ 的字节才算"完整对象"，
 *    partial 永远不会被当作完整副本交付或承诺。
 *  - journal 每条记录都在对应字节 fsync 之后追加并 fsync；重启时再按文件实际
 *    长度裁剪区间，旧进度无法承认没落盘的字节。
 *  - 相同内容按 sha256 去重，两路重复上送只占一份额度。
 */
import {
  createHash,
} from 'node:crypto';
import {
  appendFile,
  mkdir,
  open,
  readFile,
  rename,
  rm,
  stat,
  readdir,
} from 'node:fs/promises';
import { createReadStream } from 'node:fs';
import { join } from 'node:path';
import {
  addRange,
  clampToFileLength,
  covered,
  coversAll,
  firstGap,
} from './ranges.mjs';

const OBJECTS = 'objects';
const PARTIALS = 'partials';

function shaPath(root, sha) {
  return join(root, OBJECTS, sha);
}
function metaPath(root, sha) {
  return join(root, OBJECTS, `${sha}.meta`);
}
function partialPath(root, sha) {
  return join(root, PARTIALS, `${sha}.part`);
}
function journalPath(root, sha) {
  return join(root, PARTIALS, `${sha}.journal`);
}

async function fsyncDirectory(dir) {
  const handle = await open(dir, 'r');
  try {
    await handle.sync();
  } finally {
    await handle.close();
  }
}

export class ObjectStore {
  /**
   * @param {string} root 本节点存储根目录
   * @param {number} byteLimit 落盘预算（完整对象 + 未传完字节都计入）
   */
  constructor(root, byteLimit) {
    this.root = root;
    this.byteLimit = byteLimit;
    /** @type {Map<string, {bytes:number, ranges:Array<[number,number]>}>} */
    this.partials = new Map();
    /** @type {Map<string, number>} sha -> 完整大小 */
    this.complete = new Map();
    /** 同一 sha 的并发写串行化，不同 sha 互不阻塞 */
    this.locks = new Map();
  }

  async init() {
    await mkdir(join(this.root, OBJECTS), { recursive: true });
    await mkdir(join(this.root, PARTIALS), { recursive: true });
    const objectFiles = await readdir(join(this.root, OBJECTS));
    for (const name of objectFiles) {
      if (name.endsWith('.meta')) continue;
      const info = await stat(join(this.root, OBJECTS, name));
      this.complete.set(name, info.size);
    }
    const partialFiles = await readdir(join(this.root, PARTIALS));
    for (const name of partialFiles) {
      if (!name.endsWith('.part')) continue;
      const sha = name.slice(0, -'.part'.length);
      if (this.complete.has(sha)) {
        await rm(partialPath(this.root, sha), { force: true });
        await rm(journalPath(this.root, sha), { force: true });
        continue;
      }
      await this.#recoverPartial(sha);
    }
  }

  /** 重启恢复：以磁盘上的实际文件长度裁剪 journal 里声称的区间。 */
  async #recoverPartial(sha) {
    const part = partialPath(this.root, sha);
    const journal = journalPath(this.root, sha);
    const info = await stat(part);
    let ranges = [];
    let raw = '';
    try {
      raw = await readFile(journal, 'utf8');
    } catch {
      // 没有 journal：一个字节都不能承认
    }
    for (const line of raw.split(/\r?\n/u).filter(Boolean)) {
      const entry = JSON.parse(line);
      ranges = addRange(ranges, entry.offset, entry.offset + entry.length);
    }
    ranges = clampToFileLength(ranges, info.size);
    if (ranges.length === 0) {
      this.partials.set(sha, { bytes: info.size, ranges: [] });
    } else {
      this.partials.set(sha, { bytes: info.size, ranges });
    }
  }

  /** 串行化对同一 sha 的操作，返回释放函数。 */
  async #acquire(sha) {
    // 简单的链式锁：后来者等前一个 promise 结束
    while (this.locks.has(sha)) {
      await this.locks.get(sha);
    }
    let release;
    const ticket = new Promise(resolve => {
      release = resolve;
    });
    this.locks.set(sha, ticket);
    return () => {
      this.locks.delete(sha);
      release();
    };
  }

  has(sha) {
    return this.complete.has(sha);
  }

  /** 完整对象大小；不存在返回 null。 */
  sizeOf(sha) {
    return this.complete.get(sha) ?? null;
  }

  /**
   * 某 sha 的现状：complete / partial / absent，以及已落盘区间。
   * 供协议层回答"你持有哪些字节"。
   */
  status(sha, expectedBytes = null) {
    if (this.complete.has(sha)) {
      return { state: 'complete', bytes: this.complete.get(sha), ranges: [[0, this.complete.get(sha)]] };
    }
    const partial = this.partials.get(sha);
    if (partial) {
      return { state: 'partial', bytes: expectedBytes ?? partial.bytes, ranges: partial.ranges };
    }
    return { state: 'absent', bytes: expectedBytes, ranges: [] };
  }

  /**
   * 当前实际占用：完整对象字节 + 每个 partial 的已落盘字节。
   * 同一 sha 只算一次，重复上送不会重复承诺额度。
   */
  used() {
    let total = 0;
    for (const size of this.complete.values()) total += size;
    for (const { ranges } of this.partials.values()) total += covered(ranges);
    return total;
  }

  available() {
    return this.byteLimit - this.used();
  }

  /**
   * 预估接收一个（可能已部分持有、可能去重）对象还需要多少新字节。
   * 不产生承诺，仅用于预算判断。
   */
  projectedNeed(sha, totalBytes) {
    if (this.complete.has(sha)) return 0;
    const partial = this.partials.get(sha);
    const have = partial ? covered(partial.ranges) : 0;
    return Math.max(0, totalBytes - have);
  }

  /**
   * 写入一个字节区间。调用方负责该区间属于清单声明的对象。
   * 字节先落盘并 fsync，再追加 journal 并 fsync，最后更新内存区间。
   *
   * @returns {Promise<{state:string, ranges:Array, stored:number}>}
   */
  async writeRange(sha, expectedTotal, offset, chunk) {
    if (!Number.isSafeInteger(offset) || offset < 0) {
      throw Object.assign(new Error('offset 非法'), { code: 'EBADRANGE' });
    }
    if (!chunk || chunk.length === 0) {
      throw Object.assign(new Error('空片段'), { code: 'EBADRANGE' });
    }
    const end = offset + chunk.length;
    if (expectedTotal != null && end > expectedTotal) {
      throw Object.assign(new Error(`区间越过清单声明的对象大小 ${expectedTotal}`), { code: 'EOVERFLOW' });
    }
    const release = await this.#acquire(sha);
    try {
      if (this.complete.has(sha)) {
        return { state: 'complete', ranges: [[0, this.complete.get(sha)]], stored: 0 };
      }
      const target = partialPath(this.root, sha);
      // 预算检查：新字节 = 本次区间里尚未落盘的部分（重复区间不重复计费）
      const before = this.partials.get(sha);
      const beforeCovered = before ? covered(before.ranges) : 0;
      const speculativeRanges = addRange(before?.ranges ?? [], offset, end);
      const afterCovered = covered(speculativeRanges);
      const newBytes = afterCovered - beforeCovered;
      if (this.used() + newBytes > this.byteLimit) {
        throw Object.assign(
          new Error(`落盘预算不足：需要再写 ${newBytes} 字节，可用 ${this.available()}`),
          { code: 'ENOSPACE', available: this.available(), need: newBytes },
        );
      }
      // r+ 尊重写入位置（a+ 会强制追加到 EOF，破坏偏移续传）；文件不存在则先创建
      let handle;
      try {
        handle = await open(target, 'r+');
      } catch (error) {
        if (error.code !== 'ENOENT') throw error;
        handle = await open(target, 'w');
        await handle.close();
        handle = await open(target, 'r+');
      }
      try {
        await handle.write(chunk, 0, chunk.length, offset);
        await handle.sync();
      } finally {
        await handle.close();
      }
      await appendFile(
        journalPath(this.root, sha),
        JSON.stringify({ offset, length: chunk.length }) + '\n',
      );
      await fsyncDirectory(join(this.root, PARTIALS));
      const merged = addRange(before?.ranges ?? [], offset, end);
      const info = await stat(target);
      this.partials.set(sha, { bytes: Math.max(info.size, end), ranges: merged });
      if (expectedTotal != null && coversAll(merged, expectedTotal)) {
        return await this.#finalize(sha, expectedTotal);
      }
      return { state: 'partial', ranges: merged, stored: newBytes };
    } finally {
      release();
    }
  }

  /** 全量核对并把 partial 提升为完整对象；摘要不符则拒绝并清除。 */
  async #finalize(sha, expectedTotal) {
    const target = partialPath(this.root, sha);
    const info = await stat(target);
    if (info.size !== expectedTotal) {
      throw Object.assign(
        new Error(`对象 ${sha} 实际长度 ${info.size} 与清单 ${expectedTotal} 不符`),
        { code: 'EBADSIZE' },
      );
    }
    // 区间齐备才算数；乱序写入留下的物理洞不能被当成零字节参与核对
    const partial = this.partials.get(sha);
    if (!partial || !coversAll(partial.ranges, expectedTotal)) {
      return { state: 'partial', ranges: partial?.ranges ?? [], stored: 0 };
    }
    const hash = createHash('sha256');
    const verify = await new Promise((resolve, reject) => {
      const stream = createReadStream(target);
      stream.on('data', block => hash.update(block));
      stream.on('end', () => resolve(hash.digest('hex')));
      stream.on('error', reject);
    });
    if (verify !== sha) {
      // 摘要不符：这不是清单声明的内容，丢弃暂存，绝不占额度也绝不交付
      await rm(target, { force: true });
      await rm(journalPath(this.root, sha), { force: true });
      this.partials.delete(sha);
      throw Object.assign(
        new Error(`对象 ${sha} 全量核对失败（实际 ${verify}），已丢弃暂存内容`),
        { code: 'EHASHMISMATCH', actual: verify },
      );
    }
    const destination = shaPath(this.root, sha);
    await rename(target, destination);
    await fsyncDirectory(join(this.root, OBJECTS));
    await appendFile(metaPath(this.root, sha), JSON.stringify({ sha256: sha, bytes: expectedTotal }) + '\n');
    await rm(journalPath(this.root, sha), { force: true });
    await fsyncDirectory(join(this.root, PARTIALS));
    this.partials.delete(sha);
    this.complete.set(sha, expectedTotal);
    return { state: 'complete', ranges: [[0, expectedTotal]], stored: 0 };
  }

  /**
   * 打开完整对象的一段只读流（Range 请求用）。partial 不允许读出。
   */
  openReadStream(sha, start = 0, end = undefined) {
    if (!this.complete.has(sha)) {
      throw Object.assign(new Error(`对象 ${sha} 没有完整副本，拒绝读出`), { code: 'ENOENT' });
    }
    const size = this.complete.get(sha);
    const stop = end === undefined ? size : Math.min(end, size);
    if (start < 0 || start > size || stop < start) {
      throw Object.assign(new Error('读取区间非法'), { code: 'EBADRANGE' });
    }
    return { stream: createReadStream(shaPath(this.root, sha), { start, end: stop - 1 }), size };
  }

  /** 读取完整对象字节（仅小对象/测试用；大对象请走 openReadStream）。 */
  async readAll(sha) {
    if (!this.complete.has(sha)) {
      throw Object.assign(new Error(`对象 ${sha} 没有完整副本`), { code: 'ENOENT' });
    }
    return readFile(shaPath(this.root, sha));
  }

  /** 下一个缺口；完整或不存在时返回 null。 */
  nextGap(sha, totalBytes) {
    if (this.complete.has(sha)) return null;
    const partial = this.partials.get(sha);
    return firstGap(partial?.ranges ?? [], totalBytes);
  }

  /**
   * 删除一个完整对象。调用方（角色层）必须先确认它不再是任何有效清单的唯一副本。
   */
  async evict(sha) {
    if (!this.complete.has(sha)) return false;
    await rm(shaPath(this.root, sha), { force: true });
    await rm(metaPath(this.root, sha), { force: true });
    await fsyncDirectory(join(this.root, OBJECTS));
    this.complete.delete(sha);
    return true;
  }

  /** 清理被丢弃的 partial（例如摘要不符后重新接收前的复位）。 */
  async dropPartial(sha) {
    this.partials.delete(sha);
    await rm(partialPath(this.root, sha), { force: true });
    await rm(journalPath(this.root, sha), { force: true });
  }
}
