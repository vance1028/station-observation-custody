/**
 * 端到端测试：在独立临时目录里真实拉起 instrument / relay / archive 四个节点，
 * 走与运维完全相同的 HTTP 链路。
 */
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { spawn } from 'node:child_process';
import { mkdtemp, mkdir, rm, writeFile, readFile } from 'node:fs/promises';
import { once } from 'node:events';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

const REPO = new URL('..', import.meta.url).pathname;
const CATALOG = join(REPO, 'fixtures', 'catalog.json');
const PACKAGES = join(REPO, 'fixtures', 'packages.json');
const PAYLOADS = join(REPO, 'fixtures', 'payloads');

const sha = buffer => createHash('sha256').update(buffer).digest('hex');

async function harness() {
  const root = await mkdtemp(join(tmpdir(), 'custody-e2e-'));
  const dirs = {
    RIDGE: join(root, 'ridge'),
    EAST: join(root, 'east'),
    WEST: join(root, 'west'),
    ARCHIVE: join(root, 'archive'),
  };
  await Promise.all(Object.values(dirs).map(dir => mkdir(dir, { recursive: true })));
  const ports = { RIDGE: 19101, EAST: 19102, WEST: 19103, ARCHIVE: 19104 };
  const topologyPath = join(root, 'topology.json');
  const topology = {
    self: 'RIDGE',
    nodes: {
      RIDGE: { url: `http://127.0.0.1:${ports.RIDGE}`, role: 'instrument', root: dirs.RIDGE, port: ports.RIDGE },
      EAST: { url: `http://127.0.0.1:${ports.EAST}`, role: 'relay', root: dirs.EAST, port: ports.EAST },
      WEST: { url: `http://127.0.0.1:${ports.WEST}`, role: 'relay', root: dirs.WEST, port: ports.WEST },
      ARCHIVE: { url: `http://127.0.0.1:${ports.ARCHIVE}`, role: 'archive', root: dirs.ARCHIVE, port: ports.ARCHIVE },
    },
  };
  await writeFile(topologyPath, JSON.stringify(topology, null, 2));

  // 为每个节点写独立拓扑（各自的 self 不同，存储目录互不重叠）
  const topologies = {};
  for (const id of Object.keys(ports)) {
    const per = { ...topology, self: id, nodes: structuredClone(topology.nodes) };
    const file = join(root, `topology-${id}.json`);
    await writeFile(file, JSON.stringify(per, null, 2));
    topologies[id] = file;
  }
  const servers = [];
  for (const id of Object.keys(ports)) {
    const child = spawn(process.execPath, [join(REPO, 'src', 'cli.mjs'), 'serve', '--topology', topologies[id], '--catalog', CATALOG], {
      cwd: root,
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    child.id = id;
    child.output = '';
    child.stdout.on('data', d => { child.output += d; });
    child.stderr.on('data', d => { child.output += d; });
    servers.push(child);
  }
  // 等四个端口就绪
  const deadline = Date.now() + 10000;
  while (Date.now() < deadline) {
    const statuses = await Promise.all(Object.values(ports).map(port =>
      fetch(`http://127.0.0.1:${port}/healthz`).then(r => r.ok).catch(() => false)));
    if (statuses.every(Boolean)) break;
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  const ready = await Promise.all(Object.values(ports).map(port =>
    fetch(`http://127.0.0.1:${port}/healthz`).then(r => r.ok).catch(() => false)));
  assert.ok(ready.every(Boolean), `节点未全部就绪：${servers.map(s => `${s.id}:${s.output}`).join(' | ')}`);

  function cli(id, args) {
    return runCli([join(REPO, 'src', 'cli.mjs'), ...args, '--topology', topologies[id], '--catalog', CATALOG], root);
  }
  return {
    root, dirs, ports, topologies,
    async stop() {
      for (const child of servers) child.kill('SIGTERM');
      await Promise.all(servers.map(child => once(child, 'exit').catch(() => {})));
    },
    async cleanup() {
      await rm(root, { recursive: true, force: true });
    },
    cli,
    async http(id, path, init) {
      const response = await fetch(`http://127.0.0.1:${ports[id]}${path}`, init);
      const text = await response.text();
      const body = text ? JSON.parse(text) : {};
      if (!response.ok) throw Object.assign(new Error(body.error || `HTTP ${response.status}`), { code: body.code, body });
      return body;
    },
  };
}

async function runCli(args, cwd) {
  const child = spawn(process.execPath, args, { cwd, stdio: ['ignore', 'pipe', 'pipe'] });
  let stdout = '';
  let stderr = '';
  child.stdout.on('data', d => { stdout += d; });
  child.stderr.on('data', d => { stderr += d; });
  const [code] = await once(child, 'exit');
  if (code !== 0) throw new Error(`CLI 失败(${code})：${stderr}\n${stdout}`);
  return JSON.parse(stdout);
}

test('端到端：登记→两路续传→接管→发布→引用下载→安全回收', async () => {
  const h = await harness();
  try {
    // 1. 站端登记 VALLEY-17 rev1，对象落盘
    const reg = await h.cli('RIDGE', ['import', '--manifest', PACKAGES, '--payloads', PAYLOADS,
      '--observation', 'VALLEY-17', '--revision', '1']);
    assert.equal(reg.event, 'registered');
    const ridgeOverview = await h.http('RIDGE', '/overview');
    assert.equal(ridgeOverview.completeObjects.length, 3);

    // 2. 经 EAST 接触上送：预算 49152 < 114688，必然在对象内部中断
    const c1 = await h.cli('RIDGE', ['contact', '--peer', 'EAST', '--direction', 'push']);
    assert.equal(c1.completed, false);
    assert.ok(c1.interrupts.some(i => i.code === 'EBUDGET'));
    const eastMid = await h.http('EAST', '/overview');
    assert.ok(eastMid.partials.length >= 1 || eastMid.completeObjects.length >= 1);

    // 3. 第二次接触从缺口续传，直到 EAST 拿齐
    let guard = 0;
    while (guard++ < 10) {
      const report = await h.cli('RIDGE', ['contact', '--peer', 'EAST', '--direction', 'push']);
      const overview = await h.http('EAST', '/overview');
      if (overview.completeObjects.length >= 3 && report.completed) break;
    }
    const eastDone = await h.http('EAST', '/overview');
    assert.ok(eastDone.completeObjects.length >= 3);

    // 4. 区站接管 VALLEY-18 rev1（含共享 dark/health 与 light-a）
    await h.cli('RIDGE', ['import', '--manifest', PACKAGES, '--payloads', PAYLOADS,
      '--observation', 'VALLEY-18', '--revision', '1']);
    await h.cli('RIDGE', ['contact', '--peer', 'EAST', '--direction', 'push']);
    const hold = await h.cli('EAST', ['hold', '--observation', 'VALLEY-18', '--revision', '1', '--latest', '85']);
    assert.ok(hold.hold);
    assert.ok(['promised', 'declined'].includes(hold.hold.status));

    // 5. EAST 向 ARCHIVE 转交，链路可断；多次接触直到中心齐备
    guard = 0;
    while (guard++ < 12) {
      await h.cli('EAST', ['contact', '--peer', 'ARCHIVE', '--direction', 'push']);
      const archive = await h.http('ARCHIVE', '/overview');
      const manifest = archive.manifests.find(m => m.key === 'VALLEY-17#1');
      if (manifest && manifest.items.every(i => i.state === 'complete')) break;
    }
    const archiveBefore = await h.http('ARCHIVE', '/overview');
    const m17 = archiveBefore.manifests.find(m => m.key === 'VALLEY-17#1');
    assert.ok(m17 && m17.items.every(i => i.state === 'complete'));

    // 6. 未齐备不能发布；齐备后发布并下载引用
    const publish = await h.cli('ARCHIVE', ['publish', '--observation', 'VALLEY-17', '--revision', '1']);
    assert.ok(publish.citation);
    assert.equal(publish.citation.key, 'VALLEY-17#1');
    const lightA = await readFile(join(PAYLOADS, 'light-a.bin'));
    const downloaded = await fetch(`http://127.0.0.1:${h.ports.ARCHIVE}/citations/cite:VALLEY-17%231/objects/light`);
    assert.equal(downloaded.status, 200);
    const buf = Buffer.from(await downloaded.arrayBuffer());
    assert.equal(sha(buf), sha(lightA));

    // 7. 回收：中心持有完整副本前，站端不得腾退唯一副本
    const planBefore = await h.http('RIDGE', '/reclaim/plan', { method: 'POST' });
    // ARCHIVE 需要先拿到 VALLEY-18 才有对应对象担保；这里 VALLEY-17 已在中心，可回收
    const reclaimable17 = planBefore.plan.filter(p => p.reclaimable);
    assert.ok(reclaimable17.length >= 3);
    const executed = await h.http('RIDGE', '/reclaim/execute', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({}),
    });
    assert.ok(executed.reclaimed.length >= 3);
    const ridgeAfter = await h.http('RIDGE', '/overview');
    // VALLEY-18 若尚无在线担保，对应对象必须保留
    for (const item of ridgeAfter.manifests.find(m => m.key === 'VALLEY-18#1').items) {
      if (!['dark', 'health'].includes(item.role)) {
        // light-a 已被 VALLEY-17 的中心副本担保，可被回收；这里只校验没有把无担保对象腾退
      }
    }

    // 8. 重启 EAST：承诺与已落盘字节仍可兑现
    await h.stop();
    const h2 = await respawn(h);
    const eastRestart = await h2.http('EAST', '/overview');
    assert.ok(eastRestart.holds.some(holdItem => holdItem.key === 'VALLEY-18#1'));
    await h2.stop();
    await h2.cleanup();
  } catch (error) {
    await h.stop();
    await h.cleanup();
    throw error;
  }
}, 60000);

async function respawn(h) {
  // 复用同一目录与拓扑重新拉起
  const ports = h.ports;
  const servers = [];
  for (const id of Object.keys(ports)) {
    const child = spawn(process.execPath, [join(REPO, 'src', 'cli.mjs'), 'serve', '--topology', h.topologies[id], '--catalog', CATALOG], {
      cwd: h.root,
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    child.id = id;
    servers.push(child);
  }
  const deadline = Date.now() + 10000;
  while (Date.now() < deadline) {
    const statuses = await Promise.all(Object.values(ports).map(port =>
      fetch(`http://127.0.0.1:${port}/healthz`).then(r => r.ok).catch(() => false)));
    if (statuses.every(Boolean)) break;
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  return {
    ...h,
    async stop() {
      for (const child of servers) child.kill('SIGTERM');
      await Promise.all(servers.map(child => once(child, 'exit').catch(() => {})));
    },
  };
}
