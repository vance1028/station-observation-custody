#!/usr/bin/env node
/**
 * 本机运维演示：用独立存储目录拉起 instrument/relay/archive 四类节点，
 * 按可观察的步骤走完登记、断链续接、区站接管、修订发布、合作方取阅、空间回收。
 *
 * 用法：
 *   node scripts/demo.mjs setup     在 .demo/ 下生成拓扑并启动四个节点
 *   node scripts/demo.mjs run       执行完整剧情（节点已在运行）
 *   node scripts/demo.mjs status    打印四个节点的保管总览
 *   node scripts/demo.mjs stop      停止全部节点
 *   node scripts/demo.mjs clean     停止并删除 .demo/
 *
 * 该脚本只用标准库，通过与值班员相同的 CLI/HTTP 路径操作，不直接读写节点存储。
 */
import { spawn } from 'node:child_process';
import { openSync } from 'node:fs';
import { mkdir, readFile, rm, writeFile } from 'node:fs/promises';
import { once } from 'node:events';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const REPO = join(fileURLToPath(new URL('..', import.meta.url)));
const DEMO = join(REPO, '.demo');
const CATALOG = join(REPO, 'fixtures', 'catalog.json');
const PACKAGES = join(REPO, 'fixtures', 'packages.json');
const PAYLOADS = join(REPO, 'fixtures', 'payloads');
const IDS = ['RIDGE', 'EAST', 'WEST', 'ARCHIVE'];
const PORTS = { RIDGE: 21001, EAST: 21002, WEST: 21003, ARCHIVE: 21004 };
const ROLES = { RIDGE: 'instrument', EAST: 'relay', WEST: 'relay', ARCHIVE: 'archive' };
const children = new Map();

function log(title, body) {
  console.log(`\n=== ${title} ===`);
  if (body !== undefined) console.log(typeof body === 'string' ? body : JSON.stringify(body, null, 2));
}

function openLog(path) {
  return openSync(path, 'a');
}

async function cli(id, args) {
  const topology = join(DEMO, `topology-${id}.json`);
  const child = spawn(process.execPath, [join(REPO, 'src', 'cli.mjs'), ...args,
    '--topology', topology, '--catalog', CATALOG], { cwd: DEMO, stdio: ['ignore', 'pipe', 'pipe'] });
  let stdout = '';
  let stderr = '';
  child.stdout.on('data', d => { stdout += d; });
  child.stderr.on('data', d => { stderr += d; });
  const [code] = await once(child, 'exit');
  if (code !== 0) throw new Error(`${id} ${args.join(' ')} 失败：${stderr}`);
  return stdout.trim() ? JSON.parse(stdout) : {};
}

async function http(id, path, init) {
  const response = await fetch(`http://127.0.0.1:${PORTS[id]}${path}`, init);
  const body = await response.json();
  if (!response.ok) throw Object.assign(new Error(body.error), { code: body.code });
  return body;
}

async function setup() {
  await rm(DEMO, { recursive: true, force: true });
  const nodes = {};
  for (const id of IDS) {
    const root = join(DEMO, id.toLowerCase());
    await mkdir(root, { recursive: true });
    nodes[id] = {
      url: `http://127.0.0.1:${PORTS[id]}`, role: ROLES[id], root, port: PORTS[id], enabled: true,
    };
  }
  for (const id of IDS) {
    await writeFile(join(DEMO, `topology-${id}.json`),
      JSON.stringify({ self: id, nodes: structuredClone(nodes) }, null, 2));
  }
  for (const id of IDS) {
    // stdio 重定向到日志文件并完全 detach，避免父进程管道影响后续 CLI 子进程
    const out = await openLog(join(DEMO, `${id}.log`));
    const child = spawn(process.execPath, [join(REPO, 'src', 'cli.mjs'), 'serve',
      '--topology', join(DEMO, `topology-${id}.json`), '--catalog', CATALOG], {
      cwd: DEMO, stdio: ['ignore', out, out], detached: true,
    });
    child.unref();
    children.set(id, child);
  }
  const deadline = Date.now() + 10000;
  while (Date.now() < deadline) {
    const ok = await Promise.all(IDS.map(id =>
      fetch(`http://127.0.0.1:${PORTS[id]}/healthz`).then(r => r.ok).catch(() => false)));
    if (ok.every(Boolean)) break;
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  log('节点已启动', IDS.map(id => `${id}(${ROLES[id]}) @127.0.0.1:${PORTS[id]} 存储=${join(DEMO, id.toLowerCase())}`));
  // 脱离脚本后仍保持运行：记录 pid
  await writeFile(join(DEMO, 'pids.json'), JSON.stringify(Object.fromEntries(
    [...children].map(([id, child]) => [id, child.pid]))));
  return children;
}

async function run() {
  // 1. 站端登记新包
  log('1. 站端登记 VALLEY-17 修订1（图像/暗场/站况）');
  log('登记结果', await cli('RIDGE', ['import', '--manifest', PACKAGES, '--payloads', PAYLOADS,
    '--observation', 'VALLEY-17', '--revision', '1']));

  // 2. 第一次接触，预算只够传一部分，断在对象内部
  log('2. RIDGE→EAST 第一次接触（预算 49152 字节，预期在对象内部中断）');
  log('接触报告', await cli('RIDGE', ['contact', '--peer', 'EAST', '--direction', 'push']));

  // 3. 多轮续接，直到 EAST 拿齐
  log('3. 多轮接触只补缺口，直到 EAST 拿齐整包');
  for (let i = 0; i < 8; i += 1) {
    await cli('RIDGE', ['contact', '--peer', 'EAST', '--direction', 'push']);
    const overview = await http('EAST', '/overview');
    const manifest = overview.manifests.find(m => m.key === 'VALLEY-17#1');
    if (manifest && manifest.items.every(item => item.state === 'complete')) {
      log(`EAST 在第 ${i + 1} 轮接触后拿齐`, { used: overview.used, complete: overview.completeObjects.length });
      break;
    }
  }

  // 4. 值班台通过邻区链路也送一份到 WEST（两路）
  log('4. 经第二条路 RIDGE→WEST 上送（去重，独立计费）');
  for (let i = 0; i < 10; i += 1) {
    await cli('RIDGE', ['contact', '--peer', 'WEST', '--direction', 'push']);
    const overview = await http('WEST', '/overview');
    const manifest = overview.manifests.find(m => m.key === 'VALLEY-17#1');
    if (manifest && manifest.items.every(item => item.state === 'complete')) break;
  }
  log('WEST 总览', (await http('WEST', '/overview')));

  // 5. 站端登记下一观测窗并请求 EAST 接管
  log('5. 登记 VALLEY-18 修订1并请求 EAST 接管');
  await cli('RIDGE', ['import', '--manifest', PACKAGES, '--payloads', PAYLOADS,
    '--observation', 'VALLEY-18', '--revision', '1']).catch(error => log('站端预算提示', error.message));
  for (let i = 0; i < 10; i += 1) {
    await cli('RIDGE', ['contact', '--peer', 'EAST', '--direction', 'push']);
  }
  log('接管承诺', await cli('EAST', ['hold', '--observation', 'VALLEY-18', '--revision', '1',
    '--by', 'NIGHT-DESK', '--latest', '85']));
  log('EAST 义务视图（已承担义务/可共用字节/风险暂存）', await http('EAST', '/obligations'));

  // 6. 断开 EAST→中心，演示链路只在部分时段可用；WEST 先转交
  log('6. 断开 EAST→ARCHIVE 链路，WEST 继续向中心转交');
  log('链路开关', await cli('EAST', ['link', '--peer', 'ARCHIVE', '--enabled', 'down']));
  for (let i = 0; i < 10; i += 1) {
    await cli('WEST', ['contact', '--peer', 'ARCHIVE', '--direction', 'push']);
  }
  log('EAST 接触被拒（可续办）', await cli('EAST', ['contact', '--peer', 'ARCHIVE', '--direction', 'push']));

  // 7. 恢复链路，EAST 续传，中心取齐后发布 rev1
  log('7. 恢复 EAST→ARCHIVE，续传直到中心齐备并发布 VALLEY-17#1');
  await cli('EAST', ['link', '--peer', 'ARCHIVE', '--enabled', 'up']);
  for (let i = 0; i < 12; i += 1) {
    await cli('EAST', ['contact', '--peer', 'ARCHIVE', '--direction', 'push']);
    const overview = await http('ARCHIVE', '/overview');
    const manifest = overview.manifests.find(m => m.key === 'VALLEY-17#1');
    if (manifest && manifest.items.every(item => item.state === 'complete')) break;
  }
  log('发布引用', await cli('ARCHIVE', ['publish', '--observation', 'VALLEY-17', '--revision', '1']));

  // 8. 合作方按引用下载，并演示修订隔离
  log('8. 合作方按引用下载图像（严格绑定修订1）');
  const cite = await cli('ARCHIVE', ['citation', '--citation', 'cite:VALLEY-17#1',
    '--role', 'light', '--out', join(DEMO, 'partner-light-a.bin')]);
  log('下载结果', cite.downloaded);

  // 9. 站端回收：中心已担保，字节可释放
  log('9. 站端回收已移交字节');
  log('回收计划', await http('RIDGE', '/reclaim/plan', { method: 'POST' }));
  log('回收执行', await http('RIDGE', '/reclaim/execute', {
    method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}',
  }));
  log('演示完成。可用 node scripts/demo.mjs status 查看各节点状态。');
}

async function status() {
  for (const id of IDS) {
    try {
      const overview = await http(id, '/overview');
      log(`${id} (${ROLES[id]})`, {
        used: overview.used, byteLimit: overview.byteLimit, available: overview.available,
        completeObjects: overview.completeObjects.length,
        partials: overview.partials.map(p => ({ sha256: p.sha256.slice(0, 12), covered: p.covered })),
        manifests: overview.manifests.map(m => m.key),
        holds: overview.holds.map(h => `${h.key}:${h.status}`),
        citations: overview.citations.map(c => c.id),
      });
    } catch {
      log(`${id} 未运行`);
    }
  }
}

async function stop() {
  try {
    const pids = JSON.parse(await readFile(join(DEMO, 'pids.json'), 'utf8'));
    for (const pid of Object.values(pids)) {
      try { process.kill(pid, 'SIGTERM'); } catch { /* 已退出 */ }
    }
  } catch {
    for (const child of children.values()) child.kill('SIGTERM');
  }
  log('已停止全部演示节点');
}

const [command] = process.argv.slice(2);
try {
  if (command === 'setup') await setup();
  else if (command === 'run') await run();
  else if (command === 'status') await status();
  else if (command === 'stop') await stop();
  else if (command === 'clean') { await stop(); await rm(DEMO, { recursive: true, force: true }); }
  else console.log('用法: setup | run | status | stop | clean');
} catch (error) {
  console.error('演示失败：', error);
  process.exitCode = 1;
}
