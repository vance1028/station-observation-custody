/**
 * 端到端测试共享夹具：在独立临时目录拉起四个节点并返回 CLI/HTTP 操作句柄。
 */
import { spawn } from 'node:child_process';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { once } from 'node:events';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

export const REPO = new URL('../../', import.meta.url).pathname;
export const CATALOG = join(REPO, 'fixtures', 'catalog.json');
export const PACKAGES = join(REPO, 'fixtures', 'packages.json');
export const PAYLOADS = join(REPO, 'fixtures', 'payloads');

export async function runCli(args, cwd) {
  const child = spawn(process.execPath, args, { cwd, stdio: ['ignore', 'pipe', 'pipe'] });
  let stdout = '';
  let stderr = '';
  child.stdout.on('data', d => { stdout += d; });
  child.stderr.on('data', d => { stderr += d; });
  const [code] = await once(child, 'exit');
  if (code !== 0) throw new Error(`CLI 失败(${code})：${stderr}\n${stdout}`);
  return JSON.parse(stdout);
}

export async function harness({ ports = [19201, 19202, 19203, 19204], catalogFile = CATALOG } = {}) {
  const root = await mkdtemp(join(tmpdir(), 'custody-e2e-'));
  const ids = ['RIDGE', 'EAST', 'WEST', 'ARCHIVE'];
  const dirs = {};
  const portOf = {};
  ids.forEach((id, index) => {
    dirs[id] = join(root, id.toLowerCase());
    portOf[id] = ports[index];
  });
  await Promise.all(Object.values(dirs).map(dir => mkdir(dir, { recursive: true })));
  const baseNodes = {};
  for (const id of ids) {
    baseNodes[id] = {
      url: `http://127.0.0.1:${portOf[id]}`,
      role: id === 'RIDGE' ? 'instrument' : id === 'ARCHIVE' ? 'archive' : 'relay',
      root: dirs[id],
      port: portOf[id],
      enabled: true,
    };
  }
  const topologies = {};
  for (const id of ids) {
    const file = join(root, `topology-${id}.json`);
    await writeFile(file, JSON.stringify({ self: id, nodes: structuredClone(baseNodes) }, null, 2));
    topologies[id] = file;
  }
  const servers = [];
  for (const id of ids) {
    const child = spawn(process.execPath, [join(REPO, 'src', 'cli.mjs'), 'serve',
      '--topology', topologies[id], '--catalog', catalogFile], {
      cwd: root, stdio: ['ignore', 'pipe', 'pipe'],
    });
    child.id = id;
    child.logs = '';
    child.stderr.on('data', d => { child.logs += d; });
    servers.push(child);
  }
  const deadline = Date.now() + 10000;
  while (Date.now() < deadline) {
    const statuses = await Promise.all(ids.map(id =>
      fetch(`${baseNodes[id].url}/healthz`).then(r => r.ok).catch(() => false)));
    if (statuses.every(Boolean)) break;
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  const ready = await Promise.all(ids.map(id =>
    fetch(`${baseNodes[id].url}/healthz`).then(r => r.ok).catch(() => false)));
  if (!ready.every(Boolean)) {
    throw new Error(`节点未就绪：${servers.map(s => `${s.id}:${s.logs}`).join(' | ')}`);
  }

  const api = {
    root, dirs, ports: portOf, topologies, ids, catalogFile,
    cli(id, args) {
      return runCli([join(REPO, 'src', 'cli.mjs'), ...args,
        '--topology', topologies[id], '--catalog', catalogFile], root);
    },
    async http(id, path, init) {
      const response = await fetch(`${baseNodes[id].url}${path}`, init);
      const text = await response.text();
      const body = text ? JSON.parse(text) : {};
      if (!response.ok) throw Object.assign(new Error(body.error || `HTTP ${response.status}`), { code: body.code, body });
      return body;
    },
    async setLink(id, peer, enabled) {
      const topology = JSON.parse(await readFileMaybe(topologies[id]));
      topology.nodes[peer].enabled = enabled;
      await writeFile(topologies[id], JSON.stringify(topology, null, 2));
    },
    async stop() {
      for (const child of servers) child.kill('SIGTERM');
      await Promise.all(servers.map(child => once(child, 'exit').catch(() => {})));
    },
    async cleanup() {
      await rm(root, { recursive: true, force: true });
    },
  };
  return api;
}

async function readFileMaybe(file) {
  const { readFile } = await import('node:fs/promises');
  return readFile(file, 'utf8');
}

/** 停掉全部节点后用同一目录重新拉起，验证重启持久性。 */
export async function restartAll(h) {
  await h.stop();
  const servers = [];
  for (const id of h.ids) {
    const child = spawn(process.execPath, [join(REPO, 'src', 'cli.mjs'), 'serve',
      '--topology', h.topologies[id], '--catalog', h.catalogFile], {
      cwd: h.root, stdio: ['ignore', 'pipe', 'pipe'],
    });
    child.id = id;
    servers.push(child);
  }
  const deadline = Date.now() + 10000;
  while (Date.now() < deadline) {
    const statuses = await Promise.all(h.ids.map(id =>
      fetch(`http://127.0.0.1:${h.ports[id]}/healthz`).then(r => r.ok).catch(() => false)));
    if (statuses.every(Boolean)) break;
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  return {
    async stop() {
      for (const child of servers) child.kill('SIGTERM');
      await Promise.all(servers.map(child => once(child, 'exit').catch(() => {})));
    },
  };
}
