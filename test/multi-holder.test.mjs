/**
 * 多持有方与跨链路协调场景：
 *  - 同一接管请求重复到达只产生一条承诺，义务视图反映已承担义务、共用字节、风险暂存；
 *  - 链路断开再恢复后，中心从所有已知持有方把对象取齐；
 *  - 凭原观测编号始终能查到谁持有完整可担保副本，不会出现两个区站都以为对方接管。
 */
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { harness, PACKAGES, PAYLOADS, CATALOG } from './helpers/harness.mjs';

const sha = buffer => createHash('sha256').update(buffer).digest('hex');

async function relaxedCatalog() {
  const base = JSON.parse(await readFile(CATALOG, 'utf8'));
  const catalog = structuredClone(base);
  for (const node of catalog.nodes) node.byteLimit = Math.max(node.byteLimit, 524288);
  const dir = await mkdtemp(join(tmpdir(), 'custody-multi-'));
  const file = join(dir, 'catalog.json');
  await writeFile(file, JSON.stringify(catalog, null, 2));
  return { file, dir };
}

function toManifest(pkg) {
  return {
    observation: pkg.observation,
    revision: pkg.revision,
    capturedMs: pkg.capturedMs,
    items: pkg.items.map(({ role, sha256, bytes }) => ({ role, sha256, bytes })),
  };
}

test('重复接管请求幂等，义务视图如实反映承诺、共用字节与风险暂存', async () => {
  const { file, dir } = await relaxedCatalog();
  const h = await harness({ ports: [20301, 20302, 20303, 20304], catalogFile: file });
  try {
    const packages = JSON.parse(await readFile(PACKAGES, 'utf8'));
    const m17 = toManifest(packages.find(p => p.observation === 'VALLEY-17' && p.revision === 1));
    const m18 = toManifest(packages.find(p => p.observation === 'VALLEY-18' && p.revision === 1));
    await h.http('EAST', '/manifests', {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ manifest: m17 }),
    });
    await h.http('EAST', '/manifests', {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ manifest: m18 }),
    });

    const first = await h.http('EAST', '/holds', {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ observation: 'VALLEY-18', revision: 1, requestedBy: 'desk', latestContactMs: 85 }),
    });
    assert.equal(first.hold.status, 'promised');
    // 重复请求：返回同一条承诺，不会出现两个节点各自以为对方接管
    const second = await h.http('EAST', '/holds', {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ observation: 'VALLEY-18', revision: 1, requestedBy: 'desk', latestContactMs: 99 }),
    });
    assert.equal(second.duplicated, true);
    assert.equal(second.hold.id, first.hold.id);
    const holds = (await h.http('EAST', '/holds?observation=VALLEY-18&revision=1')).holds;
    assert.equal(holds.length, 1);

    // 义务视图：承诺 sha 去重，字节尚未接收时 committedBytes=0 但义务已登记
    const obligations = await h.http('EAST', '/obligations');
    assert.equal(obligations.holds, 1);
    assert.equal(new Set(obligations.shas).size, obligations.shas.length);
    for (const s of new Set(m18.items.map(i => i.sha256))) assert.ok(obligations.shas.includes(s));
    assert.equal(obligations.committedBytes, 0);
    assert.equal(obligations.available, obligations.byteLimit);

    // 暂存一个不属于任何承诺的未完成片段 -> 进入风险暂存视图
    const strayTotal = Buffer.alloc(8192, 11);
    const strayDigest = sha(strayTotal);
    await h.http('EAST', `/objects/${strayDigest}`, {
      method: 'PUT',
      headers: { 'content-type': 'application/octet-stream', 'x-range': '0-2047', 'x-total': String(strayTotal.length) },
      body: strayTotal.subarray(0, 2048),
    });
    const withRisk = await h.http('EAST', '/obligations');
    assert.ok(withRisk.riskyStaging.some(p => p.sha256 === strayDigest));
  } finally {
    await h.stop();
    await h.cleanup();
    await rm(dir, { recursive: true, force: true });
  }
});

test('链路断开再恢复：中心从所有已知持有方取齐，凭原编号可查担保方', async () => {
  const { file, dir } = await relaxedCatalog();
  const h = await harness({ ports: [20401, 20402, 20403, 20404], catalogFile: file });
  try {
    await h.cli('RIDGE', ['import', '--manifest', PACKAGES, '--payloads', PAYLOADS,
      '--observation', 'VALLEY-18', '--revision', '1']);
    // 两路分别持续上送，直到各自拿齐（每次接触受 bytesPerContact 限制，需多轮）
    for (let i = 0; i < 12; i += 1) {
      await h.cli('RIDGE', ['contact', '--peer', 'EAST', '--direction', 'push']);
      await h.cli('RIDGE', ['contact', '--peer', 'WEST', '--direction', 'push']);
    }
    for (const relay of ['EAST', 'WEST']) {
      const overview = await h.http(relay, '/overview');
      const manifest = overview.manifests.find(m => m.key === 'VALLEY-18#1');
      assert.ok(manifest.items.every(item => item.state === 'complete'), `${relay} 应拿齐整包`);
    }

    // 断开 EAST 到 ARCHIVE 的链路：CLI 直接改 EAST 自己的拓扑文件
    const linkDown = await h.cli('EAST', ['link', '--peer', 'ARCHIVE', '--enabled', 'down']);
    assert.equal(linkDown.enabled, false);
    const blocked = await h.cli('EAST', ['contact', '--peer', 'ARCHIVE', '--direction', 'push']);
    assert.equal(blocked.completed, false);
    assert.ok(blocked.interrupts.some(i => i.code === 'ELINKDOWN'));

    // WEST 链路正常，先转交它持有的完整副本
    for (let i = 0; i < 12; i += 1) {
      await h.cli('WEST', ['contact', '--peer', 'ARCHIVE', '--direction', 'push']);
    }

    // 恢复 EAST 链路并续传，中心从两路取齐
    await h.cli('EAST', ['link', '--peer', 'ARCHIVE', '--enabled', 'up']);
    for (let i = 0; i < 12; i += 1) {
      await h.cli('EAST', ['contact', '--peer', 'ARCHIVE', '--direction', 'push']);
      const overview = await h.http('ARCHIVE', '/overview');
      const manifest = overview.manifests.find(m => m.key === 'VALLEY-18#1');
      if (manifest && manifest.items.every(item => item.state === 'complete')) break;
    }
    const archive = await h.http('ARCHIVE', '/overview');
    const m18 = archive.manifests.find(m => m.key === 'VALLEY-18#1');
    assert.ok(m18, '中心通过清单交换知道 VALLEY-18#1');
    assert.ok(m18.items.every(item => item.state === 'complete'), '中心从所有持有方取齐完整对象');

    // 凭原观测编号查担保：以对象持有事实为准，至少一个区站持有完整副本
    const guarantors = [];
    for (const relay of ['EAST', 'WEST']) {
      const statuses = await Promise.all(m18.items.map(item =>
        h.http(relay, `/objects/${item.sha256}/status`).then(s => s.state).catch(() => 'absent')));
      if (statuses.every(state => state === 'complete')) guarantors.push(relay);
    }
    assert.ok(guarantors.length >= 1, '至少一个区站仍持有完整可担保副本');
  } finally {
    await h.stop();
    await h.cleanup();
    await rm(dir, { recursive: true, force: true });
  }
});
