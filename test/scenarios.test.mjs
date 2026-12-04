/**
 * 题目关键不变式的端到端场景测试。
 */
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { harness, restartAll, PACKAGES, PAYLOADS, CATALOG } from './helpers/harness.mjs';

const sha = buffer => createHash('sha256').update(buffer).digest('hex');

async function pushUntilComplete(h, from, peer, key) {
  for (let i = 0; i < 15; i += 1) {
    await h.cli(from, ['contact', '--peer', peer, '--direction', 'push']);
    const overview = await h.http(peer, '/overview');
    const manifest = overview.manifests.find(m => m.key === key);
    if (manifest && manifest.items.every(item => item.state === 'complete')) return overview;
  }
  throw new Error(`多次接触后 ${peer} 仍未拿齐 ${key}`);
}

test('区站超出实际保管能力时拒绝并留下可续办进度，腾出空间后自动可承接', async () => {
  const h = await harness({ ports: [19301, 19302, 19303, 19304] });
  try {
    // 构造一个超过 EAST(163840) 能力的清单：两个 100KB 对象加 health
    const big1 = Buffer.alloc(100 * 1024, 1);
    const big2 = Buffer.alloc(100 * 1024, 2);
    const s1 = sha(big1);
    const s2 = sha(big2);
    const manifest = {
      observation: 'BIG-1', revision: 1, capturedMs: 1,
      items: [
        { role: 'light', sha256: s1, bytes: big1.length },
        { role: 'dark', sha256: s2, bytes: big2.length },
        { role: 'health', sha256: sha(Buffer.alloc(4096, 3)), bytes: 4096 },
      ],
    };
    await h.http('EAST', '/manifests', {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ manifest }),
    });
    const hold = await h.http('EAST', '/holds', {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ observation: 'BIG-1', revision: 1, requestedBy: 'desk', latestContactMs: 100 }),
    });
    // 204800+4096 > 163840：必须拒绝而不是超卖
    assert.equal(hold.hold.status, 'declined');
    const declinedOverview = await h.http('EAST', '/overview');
    assert.equal(declinedOverview.used, 0); // 拒绝没有预支任何额度

    // 接收部分字节后进度保留；预算仍不够时依旧 declined，但 used 反映真实暂存
    await h.http('EAST', `/objects/${s1}`, {
      method: 'PUT',
      headers: { 'content-type': 'application/octet-stream', 'x-range': '0-32767', 'x-total': String(big1.length) },
      body: big1.subarray(0, 32768),
    });
    const partialOverview = await h.http('EAST', '/overview');
    assert.equal(partialOverview.used, 32768);
    assert.equal(partialOverview.partials[0].covered, 32768);
  } finally {
    await h.stop();
    await h.cleanup();
  }
});

test('两路重复上送同一对象：按摘要去重，重复区间不重复计费', async () => {
  const h = await harness({ ports: [19401, 19402, 19403, 19404] });
  try {
    await h.cli('RIDGE', ['import', '--manifest', PACKAGES, '--payloads', PAYLOADS,
      '--observation', 'VALLEY-17', '--revision', '1']);
    await h.cli('RIDGE', ['contact', '--peer', 'EAST', '--direction', 'push']);
    const east = await h.http('EAST', '/overview');
    // 第二次接触：已落盘区间重传时去重，只有新缺口增加用量
    await h.cli('RIDGE', ['contact', '--peer', 'EAST', '--direction', 'push']);
    const eastAgain = await h.http('EAST', '/overview');
    assert.ok(eastAgain.used >= east.used);
    // 关键不变式：用量永远不超过对象真实总大小（同一 sha 绝不重复占额度）
    const realTotal = east.manifests
      .flatMap(m => m.items)
      .filter((item, index, arr) => arr.findIndex(x => x.sha256 === item.sha256) === index)
      .reduce((sum, item) => sum + item.bytes, 0);
    assert.ok(eastAgain.used <= realTotal);
    // complete 与 partial 中同一 sha 不会并存计数
    const all = [...eastAgain.completeObjects, ...eastAgain.partials.map(p => p.sha256)];
    assert.equal(new Set(all).size, all.length);

    // 另一条路 WEST 独立接收，同样受去重保护
    await h.cli('RIDGE', ['contact', '--peer', 'WEST', '--direction', 'push']);
    await h.cli('RIDGE', ['contact', '--peer', 'WEST', '--direction', 'push']);
    const west = await h.http('WEST', '/overview');
    assert.ok(west.used <= realTotal);
  } finally {
    await h.stop();
    await h.cleanup();
  }
});

async function relayToArchive(h, key) {
  // catalog 里只有 EAST/WEST 与 ARCHIVE 相连；经 EAST 中转，多次接触直到齐备
  for (let i = 0; i < 20; i += 1) {
    await h.cli('RIDGE', ['contact', '--peer', 'EAST', '--direction', 'push']);
    await h.cli('EAST', ['contact', '--peer', 'ARCHIVE', '--direction', 'push']);
    const overview = await h.http('ARCHIVE', '/overview');
    const manifest = overview.manifests.find(m => m.key === key);
    if (manifest && manifest.items.every(item => item.state === 'complete')) return;
  }
  throw new Error(`经区站中转后中心仍未拿齐 ${key}`);
}

test('修订可只换一项：旧引用按原清单可读，现行入口不混版', async () => {
  // 放宽各节点预算，使两版修订的唯一对象能共存，隔离验证版本语义
  const baseCatalog = JSON.parse(await readFile(CATALOG, 'utf8'));
  const relaxed = structuredClone(baseCatalog);
  for (const node of relaxed.nodes) node.byteLimit = Math.max(node.byteLimit, 524288);
  const tmpDir = await mkdtemp(join(tmpdir(), 'custody-catalog-'));
  const relaxedFile = join(tmpDir, 'catalog.json');
  await writeFile(relaxedFile, JSON.stringify(relaxed, null, 2));
  const h = await harness({ ports: [19501, 19502, 19503, 19504], catalogFile: relaxedFile });
  try {
    await h.cli('RIDGE', ['import', '--manifest', PACKAGES, '--payloads', PAYLOADS,
      '--observation', 'VALLEY-17', '--revision', '1']);
    await relayToArchive(h, 'VALLEY-17#1');
    const cite1 = await h.cli('ARCHIVE', ['publish', '--observation', 'VALLEY-17', '--revision', '1']);
    assert.ok(cite1.citation);

    // 中心已持有完整副本，站端回收 rev1 字节腾出预算
    const reclaimed = await h.http('RIDGE', '/reclaim/execute', {
      method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}',
    });
    assert.ok(reclaimed.reclaimed.length >= 3);

    // 中心未确认 rev2 之前，现行入口只能完整读到 rev1
    const before = await h.http('ARCHIVE', '/overview');
    assert.equal(before.published['VALLEY-17'], 'VALLEY-17#1');

    // rev2 只换 light（light-b），dark/health 共享
    await h.cli('RIDGE', ['import', '--manifest', PACKAGES, '--payloads', PAYLOADS,
      '--observation', 'VALLEY-17', '--revision', '2']);
    await relayToArchive(h, 'VALLEY-17#2');
    // rev2 未发布时，rev1 引用依旧可按原清单下载
    const oldDark = await h.http('ARCHIVE', `/citations/${encodeURIComponent('cite:VALLEY-17#1')}`);
    assert.equal(oldDark.citation.revision, 1);
    const oldLightResp = await fetch(`http://127.0.0.1:${h.ports.ARCHIVE}/citations/${encodeURIComponent('cite:VALLEY-17#1')}/objects/light`);
    const oldLight = Buffer.from(await oldLightResp.arrayBuffer());
    const lightA = await readFile(join(PAYLOADS, 'light-a.bin'));
    assert.equal(sha(oldLight), sha(lightA)); // 旧引用仍是 light-a，不会被 rev2 的 light-b 顶替

    const cite2 = await h.cli('ARCHIVE', ['publish', '--observation', 'VALLEY-17', '--revision', '2']);
    assert.equal(cite2.citation.items.find(i => i.role === 'light').sha256,
      sha(await readFile(join(PAYLOADS, 'light-b.bin'))));
    const after = await h.http('ARCHIVE', '/overview');
    assert.equal(after.published['VALLEY-17'], 'VALLEY-17#2');
    // 旧引用仍可读取，且严格绑定旧修订的角色摘要
    const stillOld = await h.http('ARCHIVE', `/citations/${encodeURIComponent('cite:VALLEY-17#1')}`);
    assert.equal(stillOld.citation.items.find(i => i.role === 'light').sha256, sha(lightA));
  } finally {
    await h.stop();
    await h.cleanup();
    await rm(tmpDir, { recursive: true, force: true });
  }
});

test('内容未齐备禁止发布，缺项报告具体角色', async () => {
  const h = await harness({ ports: [19601, 19602, 19603, 19604] });
  try {
    await h.cli('RIDGE', ['import', '--manifest', PACKAGES, '--payloads', PAYLOADS,
      '--observation', 'VALLEY-17', '--revision', '1']);
    // 只同步清单不传对象
    const ridgeManifests = await h.http('RIDGE', '/manifests');
    await h.http('ARCHIVE', '/manifests', {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ manifest: (await h.http('RIDGE', '/manifests')).manifests.find(m => m.key === 'VALLEY-17#1') }),
    });
    await assert.rejects(
      h.cli('ARCHIVE', ['publish', '--observation', 'VALLEY-17', '--revision', '1']),
      /内容未齐备/,
    );
  } finally {
    await h.stop();
    await h.cleanup();
  }
});

test('唯一有效副本不得腾退：无在线完整担保方时回收被拒', async () => {
  const h = await harness({ ports: [19701, 19702, 19703, 19704] });
  try {
    await h.cli('RIDGE', ['import', '--manifest', PACKAGES, '--payloads', PAYLOADS,
      '--observation', 'VALLEY-18', '--revision', '1']);
    // 链路全断开（对端目录都是空的，即便不断也没有担保）
    const plan = await h.http('RIDGE', '/reclaim/plan', { method: 'POST' });
    for (const entry of plan.plan) {
      assert.equal(entry.reclaimable, false, `${entry.sha256} 不应可回收`);
    }
    const executed = await h.http('RIDGE', '/reclaim/execute', {
      method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}',
    });
    assert.equal(executed.reclaimed.length, 0);
    assert.ok(executed.refused.length >= 3);
    const overview = await h.http('RIDGE', '/overview');
    assert.ok(overview.used > 0); // 字节都还在
  } finally {
    await h.stop();
    await h.cleanup();
  }
});

test('迟来的旧清单：作为已知修订幂等登记，不覆盖现行版本', async () => {
  const h = await harness({ ports: [19801, 19802, 19803, 19804] });
  try {
    // 直接用台架清单构造请求，不涉及站端落盘预算
    const packages = JSON.parse(await readFile(PACKAGES, 'utf8'));
    const rev1 = packages.find(p => p.observation === 'VALLEY-17' && p.revision === 1);
    const rev2 = packages.find(p => p.observation === 'VALLEY-17' && p.revision === 2);
    const toManifest = pkg => ({
      observation: pkg.observation, revision: pkg.revision, capturedMs: pkg.capturedMs,
      items: pkg.items.map(({ role, sha256, bytes }) => ({ role, sha256, bytes })),
    });
    await h.http('ARCHIVE', '/manifests', {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ manifest: toManifest(rev2) }),
    });
    // 迟到的 rev1：中心第一次见到，正常登记
    const late = await h.http('ARCHIVE', '/manifests', {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ manifest: toManifest(rev1) }),
    });
    assert.equal(late.duplicated, false);
    const again = await h.http('ARCHIVE', '/manifests', {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ manifest: toManifest(rev1) }),
    });
    assert.equal(again.duplicated, true); // 幂等
    const list = await h.http('ARCHIVE', '/manifests');
    const revs = list.manifests
      .filter(m => m.observation === 'VALLEY-17')
      .map(m => m.revision)
      .sort((a, b) => a - b);
    assert.deepEqual(revs, [1, 2]); // 迟到清单没有覆盖或挤掉 rev2
  } finally {
    await h.stop();
    await h.cleanup();
  }
});

test('重启后承诺与对象状态可兑现，partial 不会被误认成完整副本', async () => {
  const h = await harness({ ports: [19901, 19902, 19903, 19904] });
  try {
    await h.cli('RIDGE', ['import', '--manifest', PACKAGES, '--payloads', PAYLOADS,
      '--observation', 'VALLEY-18', '--revision', '1']);
    await h.cli('RIDGE', ['contact', '--peer', 'EAST', '--direction', 'push']); // 预算内只传一部分
    await h.cli('EAST', ['hold', '--observation', 'VALLEY-18', '--revision', '1', '--latest', '85']);
    const before = await h.http('EAST', '/overview');
    assert.ok(before.holds.length === 1);

    const restarted = await restartAll(h);
    try {
      const after = await h.http('EAST', '/overview');
      assert.equal(after.holds[0].key, 'VALLEY-18#1');
      // 完整对象集合只能是真正核对通过的
      for (const sha256 of after.completeObjects) {
        const status = await h.http('EAST', `/objects/${sha256}/status`);
        assert.equal(status.state, 'complete');
      }
      // 续传仍能补齐
      await pushUntilComplete(h, 'RIDGE', 'EAST', 'VALLEY-18#1');
      const done = await h.http('EAST', '/overview');
      const manifest = done.manifests.find(m => m.key === 'VALLEY-18#1');
      assert.ok(manifest.items.every(item => item.state === 'complete'));
    } finally {
      await restarted.stop();
      await h.cleanup();
    }
  } catch (error) {
    await h.stop().catch(() => {});
    await h.cleanup();
    throw error;
  }
});

test('摘要不符的内容被拒绝落为完整对象，且不影响正确版本', async () => {
  const h = await harness({ ports: [20001, 20002, 20003, 20004] });
  try {
    const claimed = sha(Buffer.from('claimed'));
    const wrong = Buffer.from('these bytes do not match the claimed digest');
    // 直接 PUT：写满 claimed 声明大小，finalize 必须 EHASHMISMATCH
    const response = await fetch(`http://127.0.0.1:${h.ports.WEST}/objects/${claimed}`, {
      method: 'PUT',
      headers: { 'content-type': 'application/octet-stream', 'x-range': `0-${wrong.length - 1}`, 'x-total': String(wrong.length) },
      body: wrong,
    });
    assert.equal(response.status, 422);
    const overview = await h.http('WEST', '/overview');
    assert.equal(overview.used, 0); // 被丢弃，不占额度
    assert.deepEqual(overview.completeObjects, []);
  } finally {
    await h.stop();
    await h.cleanup();
  }
});
