/**
 * 后来生成的同格式资料也能走完整链路：
 * 用 scripts/generate.mjs 产出全新观测包，经站端→区站→中心发布，
 * 并按引用下载逐对象核对摘要。
 */
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { harness, REPO, CATALOG } from './helpers/harness.mjs';

const sha = buffer => createHash('sha256').update(buffer).digest('hex');

async function generate(out, observation, revision, seed) {
  const child = spawn(process.execPath, [join(REPO, 'scripts', 'generate.mjs'),
    '--out', out, '--observation', observation, '--revision', String(revision), '--seed', String(seed)], {
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let stderr = '';
  child.stderr.on('data', d => { stderr += d; });
  const [code] = await once(child, 'exit');
  if (code !== 0) throw new Error(`生成器失败：${stderr}`);
}

test('新生成的同格式资料走通登记→中转→发布→引用下载，逐对象摘要一致', async () => {
  const genDir = await mkdtemp(join(tmpdir(), 'custody-gen-'));
  const h = await harness({ ports: [20901, 20902, 20903, 20904] });
  try {
    const observation = 'VALLEY-99';
    await generate(genDir, observation, 1, 42);
    const packagesFile = join(genDir, 'packages.json');
    const payloadsDir = join(genDir, 'payloads');
    const [pkg] = JSON.parse(await readFile(packagesFile, 'utf8'));

    // 站端登记（与台架资料完全相同的命令路径）
    const registered = await h.cli('RIDGE', ['import', '--manifest', packagesFile,
      '--payloads', payloadsDir, '--observation', observation, '--revision', '1']);
    assert.equal(registered.key, `${observation}#1`);

    // 经 EAST 中转发中心，多轮接触直到齐备
    for (let i = 0; i < 15; i += 1) {
      await h.cli('RIDGE', ['contact', '--peer', 'EAST', '--direction', 'push']);
      await h.cli('EAST', ['contact', '--peer', 'ARCHIVE', '--direction', 'push']);
      const overview = await h.http('ARCHIVE', '/overview');
      const manifest = overview.manifests.find(m => m.key === `${observation}#1`);
      if (manifest && manifest.items.every(item => item.state === 'complete')) break;
    }
    const archive = await h.http('ARCHIVE', '/overview');
    const got = archive.manifests.find(m => m.key === `${observation}#1`);
    assert.ok(got, '中心应已收到新资料清单');
    assert.ok(got.items.every(item => item.state === 'complete'));

    // 发布并按引用逐角色下载，与生成的 payload 逐字节核对
    const citation = await h.cli('ARCHIVE', ['publish', '--observation', observation, '--revision', '1']);
    assert.ok(citation.citation);
    for (const item of pkg.items) {
      const response = await fetch(
        `http://127.0.0.1:${h.ports.ARCHIVE}/citations/${encodeURIComponent(citation.citation.id)}/objects/${item.role}`,
      );
      assert.equal(response.status, 200);
      const downloaded = Buffer.from(await response.arrayBuffer());
      const original = await readFile(join(payloadsDir, item.object));
      assert.equal(sha(downloaded), item.sha256);
      assert.deepEqual(downloaded, original);
    }
  } finally {
    await h.stop();
    await h.cleanup();
    await rm(genDir, { recursive: true, force: true });
  }
});
