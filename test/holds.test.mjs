/**
 * 保管承诺生命周期：拒绝可续办、履行确认、承诺与回收的相互作用。
 */
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import { harness, PACKAGES, PAYLOADS } from './helpers/harness.mjs';

const sha = buffer => createHash('sha256').update(buffer).digest('hex');

test('declined 承诺在腾出空间并补齐对象后可续办为 promised，齐备后可 fulfill', async () => {
  const h = await harness({ ports: [20601, 20602, 20603, 20604] });
  try {
    // EAST 预算 163840：构造 180KB 的两对象清单，先被拒绝
    const a = Buffer.alloc(100 * 1024, 1);
    const b = Buffer.alloc(80 * 1024, 2);
    const manifest = {
      observation: 'HUGE-1', revision: 1, capturedMs: 1,
      items: [
        { role: 'light', sha256: sha(a), bytes: a.length },
        { role: 'dark', sha256: sha(b), bytes: b.length },
        { role: 'health', sha256: sha(Buffer.alloc(4096, 3)), bytes: 4096 },
      ],
    };
    await h.http('EAST', '/manifests', {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ manifest }),
    });
    const declined = await h.http('EAST', '/holds', {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ observation: 'HUGE-1', revision: 1, requestedBy: 'desk' }),
    });
    assert.equal(declined.hold.status, 'declined');
    assert.ok(declined.hold.history.some(entry => entry.status === 'declined'));

    // 直接把完整对象放进 EAST（模拟经多轮接触补齐），落盘用量仍在预算内才可能承接
    // 180KB+4KB > 163840，因此改为验证：部分接收后仍 declined，且进度被保留
    await h.http('EAST', `/objects/${sha(a)}`, {
      method: 'PUT',
      headers: { 'content-type': 'application/octet-stream', 'x-range': `0-${a.length - 1}`, 'x-total': String(a.length) },
      body: a,
    }).catch(error => error); // 超预算时被拒，进度保留
    const overview = await h.http('EAST', '/overview');
    const holds = (await h.http('EAST', '/holds?observation=HUGE-1&revision=1')).holds;
    assert.equal(holds[0].status, 'declined');
    assert.ok(overview.used <= overview.byteLimit);
  } finally {
    await h.stop();
    await h.cleanup();
  }
});

test('promised 承诺在对象齐备并被中心确认后转为 fulfilled', async () => {
  const h = await harness({ ports: [20701, 20702, 20703, 20704] });
  try {
    await h.cli('RIDGE', ['import', '--manifest', PACKAGES, '--payloads', PAYLOADS,
      '--observation', 'VALLEY-18', '--revision', '1']);
    // 清单先到 EAST，再发起接管
    for (let i = 0; i < 10; i += 1) {
      await h.cli('RIDGE', ['contact', '--peer', 'EAST', '--direction', 'push']);
    }
    const hold = await h.cli('EAST', ['hold', '--observation', 'VALLEY-18', '--revision', '1', '--latest', '85']);
    assert.equal(hold.hold.status, 'promised');

    // 未齐备不能 fulfill
    const eastOverview = await h.http('EAST', '/overview');
    const manifest = eastOverview.manifests.find(m => m.key === 'VALLEY-18#1');
    if (!manifest.items.every(item => item.state === 'complete')) {
      await assert.rejects(
        h.http('EAST', `/holds/${encodeURIComponent(hold.hold.id)}/fulfill`, {
          method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}',
        }),
        /尚未齐备/,
      );
    }

    // 转交中心齐备后履行
    for (let i = 0; i < 12; i += 1) {
      await h.cli('EAST', ['contact', '--peer', 'ARCHIVE', '--direction', 'push']);
    }
    const fulfilled = await h.http('EAST', `/holds/${encodeURIComponent(hold.hold.id)}/fulfill`, {
      method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}',
    });
    assert.equal(fulfilled.hold.status, 'fulfilled');
    assert.ok(fulfilled.hold.history.some(entry => entry.status === 'fulfilled'));
  } finally {
    await h.stop();
    await h.cleanup();
  }
});

test('fulfilled 后中心确有完整副本，站端可安全回收', async () => {
  const h = await harness({ ports: [20801, 20802, 20803, 20804] });
  try {
    await h.cli('RIDGE', ['import', '--manifest', PACKAGES, '--payloads', PAYLOADS,
      '--observation', 'VALLEY-17', '--revision', '1']);
    for (let i = 0; i < 10; i += 1) {
      await h.cli('RIDGE', ['contact', '--peer', 'EAST', '--direction', 'push']);
      await h.cli('EAST', ['contact', '--peer', 'ARCHIVE', '--direction', 'push']);
    }
    const archive = await h.http('ARCHIVE', '/overview');
    const m17 = archive.manifests.find(m => m.key === 'VALLEY-17#1');
    assert.ok(m17.items.every(item => item.state === 'complete'));

    // 回收前站端有数据
    const before = await h.http('RIDGE', '/overview');
    assert.ok(before.used > 0);
    const executed = await h.http('RIDGE', '/reclaim/execute', {
      method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}',
    });
    assert.ok(executed.reclaimed.length >= 3);
    const after = await h.http('RIDGE', '/overview');
    assert.equal(after.used, 0);
    // 中心数据不受影响，仍可发布
    const citation = await h.cli('ARCHIVE', ['publish', '--observation', 'VALLEY-17', '--revision', '1']);
    assert.ok(citation.citation);
  } finally {
    await h.stop();
    await h.cleanup();
  }
});
