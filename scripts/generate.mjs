#!/usr/bin/env node
/**
 * 同格式资料生成器：产出与 fixtures 完全同构的新观测包（packages 片段 + payloads）。
 *
 * 用法：
 *   node scripts/generate.mjs --out <dir> --observation VALLEY-99 --revision 1 [--seed 7]
 *
 * 产物：
 *   <dir>/packages.json   单条清单（角色/sha256/bytes/object，结构与 fixtures 一致）
 *   <dir>/payloads/*.bin  对应合成字节（确定性伪随机，可重复生成）
 *
 * 这些资料与台架资料走完全相同的登记/接触/发布链路，验证链路不绑定固定样本。
 */
import { createHash } from 'node:crypto';
import { mkdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { parseArgs } from 'node:util';

function parseCli() {
  const { values } = parseArgs({
    options: {
      out: { type: 'string' },
      observation: { type: 'string' },
      revision: { type: 'string', default: '1' },
      seed: { type: 'string', default: '1' },
    },
  });
  if (!values.out || !values.observation) throw new Error('需要 --out 和 --observation');
  return values;
}

/** 确定性伪随机字节生成器（LCG），同 seed 同 observation 产出可复现。 */
function deterministicBytes(length, seed) {
  let state = seed >>> 0;
  const buffer = Buffer.alloc(length);
  for (let i = 0; i < length; i += 1) {
    state = (Math.imul(state, 1103515245) + 12345) >>> 0;
    buffer[i] = state >>> 24;
  }
  return buffer;
}

async function main() {
  const flags = parseCli();
  const revision = Number(flags.revision);
  const seedBase = Number(flags.seed);
  const payloadsDir = join(flags.out, 'payloads');
  await mkdir(payloadsDir, { recursive: true });

  // 与 catalog.roles 对齐的三类角色，大小刻意取不同值
  const roles = [
    { role: 'light', bytes: 40000 + (seedBase % 7) * 1024 },
    { role: 'dark', bytes: 20000 + (seedBase % 5) * 512 },
    { role: 'health', bytes: 4096 },
  ];
  const items = [];
  for (const [index, entry] of roles.entries()) {
    const seed = seedBase * 1000 + revision * 17 + index + 1;
    const bytes = deterministicBytes(entry.bytes, seed);
    const sha256 = createHash('sha256').update(bytes).digest('hex');
    const object = `${flags.observation.toLowerCase()}-${entry.role}-r${revision}.bin`;
    await writeFile(join(payloadsDir, object), bytes);
    items.push({ role: entry.role, object, sha256, bytes: entry.bytes });
  }
  const pkg = {
    observation: flags.observation,
    revision,
    capturedMs: Date.now(),
    items,
  };
  await writeFile(join(flags.out, 'packages.json'), JSON.stringify([pkg], null, 2));
  console.log(JSON.stringify({ event: 'generated', ...pkg, dir: flags.out }, null, 2));
}

main().catch(error => {
  console.error(JSON.stringify({ error: error.message }));
  process.exit(1);
});
