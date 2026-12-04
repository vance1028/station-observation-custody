#!/usr/bin/env node
/**
 * 站端 / 区站 / 中心统一命令行入口。
 *
 * 运行模型：每个节点用 `serve` 常驻一个 HTTP 服务，持有该节点的内存状态；
 * 其余子命令都是该服务的 HTTP 客户端（每次调用是独立进程），因此运维操作与
 * 节点间链路走完全相同的协议，也不会出现"命令行写了盘、服务却不知道"的状态分裂。
 *
 * 通用参数：--topology <file> --catalog <file>
 */
import { readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { parseArgs } from 'node:util';
import { createHash } from 'node:crypto';
import { NodeState } from './state.mjs';
import { NodeServer } from './server.mjs';
import { readCatalog, readTopology, nodeByteLimit } from './config.mjs';
import { jsonRequest, rawGet, ProtocolError } from './protocol.mjs';

function parseCli() {
  const { values, positionals } = parseArgs({
    allowPositionals: true,
    options: {
      topology: { type: 'string' },
      catalog: { type: 'string' },
      peer: { type: 'string' },
      direction: { type: 'string', default: 'both' },
      manifest: { type: 'string' },
      payloads: { type: 'string' },
      observation: { type: 'string' },
      revision: { type: 'string' },
      role: { type: 'string' },
      relay: { type: 'string' },
      citation: { type: 'string' },
      out: { type: 'string' },
      enabled: { type: 'string' },
      latest: { type: 'string' },
      by: { type: 'string' },
      shas: { type: 'string', multiple: true },
    },
  });
  return { command: positionals[0], rest: positionals.slice(1), flags: values };
}

async function loadConfig(flags) {
  if (!flags.topology || !flags.catalog) throw new Error('必须提供 --topology 和 --catalog');
  const catalog = await readCatalog(flags.catalog);
  const topology = await readTopology(flags.topology);
  const nodeId = topology.self;
  const nodeConfig = topology.nodes[nodeId];
  return { catalog, topology, nodeId, nodeConfig };
}

/**
 * 站端登记一份相机新生成的包：
 *  1. 从台架 packages + payloads 读清单并逐对象核对摘要；
 *  2. 通过本机 HTTP 登记清单；
 *  3. 把本地 payload 分块 PUT 进对象库（大文件同样按块流式，不整包进内存）。
 */
async function importViaHttp(base, nodeId, packagesFile, payloadsDir, observation, revision) {
  const packages = JSON.parse(await readFile(packagesFile, 'utf8'));
  const match = packages.find(pkg => pkg.observation === observation && pkg.revision === revision);
  if (!match) throw new Error(`台架中没有 ${observation} 修订 ${revision}`);
  const manifest = {
    observation: match.observation,
    revision: match.revision,
    capturedMs: match.capturedMs,
    items: match.items.map(item => ({ role: item.role, sha256: item.sha256, bytes: item.bytes, object: item.object })),
  };
  const registered = await jsonRequest(`${base}/manifests`, {
    method: 'POST', nodeId, body: { manifest },
  });
  const uploaded = [];
  for (const item of manifest.items) {
    const status = await jsonRequest(`${base}/objects/${item.sha256}/status`, { nodeId });
    if (status.state === 'complete') {
      uploaded.push({ role: item.role, deduped: true });
      continue;
    }
    const bytes = await readFile(join(payloadsDir, item.object));
    if (bytes.length !== item.bytes) throw new Error(`payload ${item.object} 大小不符`);
    if (createHash('sha256').update(bytes).digest('hex') !== item.sha256) {
      throw new Error(`payload ${item.object} 摘要不符`);
    }
    const chunkSize = 16384;
    for (let offset = 0; offset < bytes.length; offset += chunkSize) {
      const end = Math.min(offset + chunkSize, bytes.length);
      await jsonRequest(`${base}/objects/${item.sha256}`, {
        method: 'PUT',
        nodeId,
        headers: { 'x-range': `${offset}-${end - 1}`, 'x-total': String(item.bytes) },
        body: bytes.subarray(offset, end),
      });
    }
    uploaded.push({ role: item.role, bytes: item.bytes });
  }
  return { event: 'registered', key: registered.manifest.key, uploaded };
}

async function main() {
  const { command, rest, flags } = parseCli();
  const { catalog, topology, nodeId, nodeConfig } = await loadConfig(flags);
  const base = nodeConfig.url;

  // serve 是唯一直接持有存储的进程
  if (command === 'serve') {
    const state = new NodeState({
      root: nodeConfig.root,
      role: nodeConfig.role,
      nodeId,
      byteLimit: nodeByteLimit(catalog, nodeId),
      allowedRoles: catalog.roles,
    });
    await state.init();
    const server = new NodeServer({ state, topology, catalog, topologyFile: flags.topology });
    const address = await server.listen(nodeConfig.port, nodeConfig.host ?? '127.0.0.1');
    console.log(JSON.stringify({ event: 'listening', node: nodeId, role: nodeConfig.role, address }));
    await new Promise(() => {});
    return;
  }

  if (flags.revision !== undefined) {
    const revision = Number(flags.revision);
    if (!Number.isSafeInteger(revision) || revision <= 0) throw new Error('--revision 必须是正整数');
    flags.revision = revision;
  }

  let output;
  switch (command) {
    case 'import': {
      if (nodeConfig.role !== 'instrument') throw new Error('只有站端登记相机新生成的包');
      output = await importViaHttp(base, nodeId, flags.manifest, flags.payloads, flags.observation, flags.revision);
      break;
    }

    case 'register-manifest': {
      const body = JSON.parse(await readFile(flags.manifest, 'utf8'));
      output = await jsonRequest(`${base}/manifests`, {
        method: 'POST', nodeId, body: body.manifest ? body : { manifest: body },
      });
      break;
    }

    case 'contact': {
      if (!flags.peer) throw new Error('接触需要 --peer');
      output = await jsonRequest(`${base}/contact`, {
        method: 'POST',
        nodeId,
        body: { peer: flags.peer, direction: flags.direction },
      });
      break;
    }

    case 'hold': {
      if (nodeConfig.role !== 'relay') throw new Error('接管请求只对区站生效');
      output = await jsonRequest(`${base}/holds`, {
        method: 'POST',
        nodeId,
        body: {
          observation: flags.observation,
          revision: flags.revision,
          requestedBy: flags.by ?? 'NIGHT-DESK',
          latestContactMs: flags.latest !== undefined ? Number(flags.latest) : Date.now(),
        },
      });
      break;
    }

    case 'obligations': {
      output = await jsonRequest(`${base}/obligations`, { nodeId });
      break;
    }

    case 'publish': {
      if (nodeConfig.role !== 'archive') throw new Error('只有档案库可以发布');
      output = await jsonRequest(`${base}/publish`, {
        method: 'POST',
        nodeId,
        body: {
          observation: flags.observation,
          revision: flags.revision,
          citationId: flags.citation || `cite:${flags.observation}#${flags.revision}`,
        },
      });
      break;
    }

    case 'citation': {
      const citationId = flags.citation || `cite:${flags.observation}#${flags.revision}`;
      const citation = await jsonRequest(`${base}/citations/${encodeURIComponent(citationId)}`, { nodeId });
      output = citation;
      if (flags.role && flags.out) {
        const response = await rawGet(
          `${base}/citations/${encodeURIComponent(citationId)}/objects/${encodeURIComponent(flags.role)}`,
          { nodeId },
        );
        if (!response.ok) throw new ProtocolError(`下载失败 HTTP ${response.status}`, 'EHTTP', response.status);
        const chunks = [];
        for await (const chunk of response.body) chunks.push(chunk);
        await writeFile(flags.out, Buffer.concat(chunks));
        output = { ...citation, downloaded: { role: flags.role, out: flags.out } };
      }
      break;
    }

    case 'reclaim': {
      const action = rest[0] ?? 'plan';
      output = await jsonRequest(`${base}/reclaim/${action}`, {
        method: 'POST',
        nodeId: 'night-desk-cli',
        body: flags.shas ? { shas: flags.shas } : {},
      });
      break;
    }

    case 'link': {
      if (!flags.peer) throw new Error('链路操作需要 --peer');
      topology.nodes[flags.peer].enabled = flags.enabled !== 'down';
      await writeFile(flags.topology, JSON.stringify(topology, null, 2));
      output = { event: 'link', peer: flags.peer, enabled: topology.nodes[flags.peer].enabled };
      break;
    }

    case 'overview': {
      output = await jsonRequest(`${base}/overview`, { nodeId });
      break;
    }

    case 'manifest': {
      const key = `${flags.observation}#${flags.revision}`;
      output = await jsonRequest(`${base}/manifests/${encodeURIComponent(key)}`, { nodeId });
      break;
    }

    default:
      throw new Error(`未知命令 ${command}`);
  }
  console.log(JSON.stringify(output, null, 2));
}

main()
  .then(() => process.exit(0))
  .catch(error => {
    console.error(JSON.stringify({ error: error.message, code: error.code || 'EINTERNAL', details: error.details }));
    process.exit(1);
  });
