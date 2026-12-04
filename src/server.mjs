/**
 * 节点 HTTP 服务端。三类角色（instrument/relay/archive）共用同一套对象与清单协议，
 * 角色差异体现在：relay 受理保管承诺，archive 受理发布与引用，instrument 受理回收。
 *
 * 路由（:sha 为 64 位十六进制摘要）：
 *   GET  /healthz
 *   GET  /overview
 *   POST /manifests                 登记/同步清单
 *   GET  /manifests                 清单列表
 *   GET  /manifests/:key            单份清单（key = observation#revision）
 *   GET  /objects/:sha/status       持有状态 complete/partial/absent + 已落盘区间
 *   GET  /objects/:sha?range=start-end  流式读取完整对象的一段
 *   PUT  /objects/:sha              写入区间（header: x-range, x-total）
 *   POST /holds                     relay：接管请求
 *   GET  /holds                     relay：承诺列表
 *   GET  /holds?observation=&revision=
 *   POST /holds/:id/fulfill         archive 确认收齐
 *   POST /publish                   archive：按单一清单发布并出具引用
 *   GET  /citations/:id             archive：读取引用
 *   GET  /citations/:id/objects/:role  按引用下载某角色对象（只读该修订）
 *   POST /reclaim/plan              instrument：生成回收计划（实时探测担保方）
 *   POST /reclaim/execute           instrument：执行回收
 */
import { createServer } from 'node:http';
import { NodeState } from './state.mjs';
import {
  NODE_HEADER,
  ProtocolError,
  readJson,
  sendError,
  sendJson,
} from './protocol.mjs';
import {
  committedObligations,
  isLocallyReferenced,
  markFulfilled,
  processHoldRequest,
  reclaimPlan,
  reevaluateDeclined,
} from './custody.mjs';
import { jsonRequest } from './protocol.mjs';
import { ContactDriver } from './contact.mjs';

/**
 * 解码路径段。客户端可能传入已编码字符串，而 new URL 会再编码一次，
 * 因此循环解码直到不再含百分号转义（最多两次，覆盖双重编码）。
 */
function decodeKey(value) {
  let decoded = value;
  for (let i = 0; i < 2 && decoded.includes('%'); i += 1) {
    try {
      decoded = decodeURIComponent(decoded);
    } catch {
      break;
    }
  }
  return decoded;
}

export class NodeServer {
  /**
   * @param {object} opts
   * @param {NodeState} opts.state
   * @param {object} opts.topology 拓扑（含邻居 url，用于回收时实时探测）
   * @param {object} opts.catalog 台架 catalog（接触预算）
   * @param {string} [opts.topologyFile] 拓扑文件，提供后链路开关即时生效
   */
  constructor({ state, topology, catalog, topologyFile = null }) {
    this.state = state;
    this.topology = topology;
    this.topologyFile = topologyFile;
    this.catalog = catalog;
    this.contactDriver = new ContactDriver({ state, topology, catalog, topologyFile });
    this.server = createServer((req, res) => this.#handle(req, res).catch(error => sendError(res, error)));
  }

  /** 重新读取拓扑文件，使运维的 link down/up 不必重启进程即生效。 */
  async #refreshTopology() {
    if (this.topologyFile) {
      const { readTopology } = await import('./config.mjs');
      this.topology = await readTopology(this.topologyFile);
      this.contactDriver.topology = this.topology;
    }
  }

  listen(port, host = '127.0.0.1') {
    return new Promise(resolve => {
      this.server.listen(port, host, () => resolve(this.server.address()));
    });
  }

  close() {
    return new Promise((resolve, reject) => this.server.close(error => (error ? reject(error) : resolve())));
  }

  #peerId(req) {
    return String(req.headers[NODE_HEADER] || 'unknown');
  }

  async #handle(req, res) {
    const { pathname } = new URL(req.url, 'http://localhost');
    const method = req.method;
    const parts = pathname.split('/').filter(Boolean);
    const peer = this.#peerId(req);

    if (method === 'GET' && pathname === '/healthz') {
      return sendJson(res, 200, { node: this.state.nodeId, role: this.state.role, ok: true });
    }
    if (method === 'GET' && pathname === '/overview') {
      return sendJson(res, 200, this.state.overview());
    }

    // ---- 接触：由持有存储的服务进程亲自执行，保证内存状态与落盘一致 ----
    if (method === 'POST' && pathname === '/contact') {
      const body = await readJson(req);
      if (!body.peer) throw new ProtocolError('接触需要 peer', 'EBADREQUEST', 400);
      await this.#refreshTopology();
      const report = await this.contactDriver.runContact(body.peer, {
        direction: body.direction ?? 'both',
      });
      return sendJson(res, 200, report);
    }

    // ---- 清单 ----
    if (parts[0] === 'manifests') {
      if (method === 'POST' && parts.length === 1) {
        const body = await readJson(req);
        const { manifest, duplicated } = await this.state.registerManifest(body.manifest ?? body, peer);
        await reevaluateDeclined(this.state);
        return sendJson(res, duplicated ? 200 : 201, { manifest, duplicated });
      }
      if (method === 'GET' && parts.length === 1) {
        return sendJson(res, 200, { manifests: this.state.listManifests() });
      }
      if (method === 'GET' && parts.length === 2) {
        const manifest = this.state.getManifest(decodeKey(parts[1]));
        if (!manifest) throw new ProtocolError('清单不存在', 'ENOENT', 404);
        return sendJson(res, 200, { manifest });
      }
    }

    // ---- 对象 ----
    if (parts[0] === 'objects') {
      return await this.#handleObject(req, res, parts, method, peer);
    }

    // ---- 保管承诺（relay）----
    if (parts[0] === 'holds') {
      return await this.#handleHold(req, res, parts, method, peer);
    }

    // ---- 义务视图：已承担义务、实际可共用字节、仍有风险的暂存 ----
    if (method === 'GET' && pathname === '/obligations') {
      if (this.state.role !== 'relay') throw new ProtocolError('义务视图只对区站有意义', 'EFORBIDDEN', 403);
      const obligations = committedObligations(this.state);
      const risky = this.state.overview().partials
        .filter(partial => !obligations.shas.includes(partial.sha256))
        .map(partial => ({ sha256: partial.sha256, covered: partial.covered }));
      return sendJson(res, 200, {
        node: this.state.nodeId,
        byteLimit: this.state.store.byteLimit,
        used: this.state.store.used(),
        available: this.state.store.available(),
        ...obligations,
        riskyStaging: risky,
      });
    }

    // ---- 档案发布与引用（archive）----
    if (pathname === '/publish' && method === 'POST') {
      if (this.state.role !== 'archive') throw new ProtocolError('只有档案库可以发布', 'EFORBIDDEN', 403);
      const body = await readJson(req);
      const manifest = this.state.getManifest(`${body.observation}#${body.revision}`);
      if (!manifest) throw new ProtocolError('清单未登记', 'ENOMANIFEST', 404);
      const citationId = body.citationId || `cite:${manifest.observation}#${manifest.revision}`;
      const citation = await this.state.publish(manifest, citationId);
      return sendJson(res, 201, { citation });
    }
    if (parts[0] === 'citations') {
      return await this.#handleCitation(req, res, parts, method);
    }

    // ---- 回收（instrument）----
    if (parts[0] === 'reclaim') {
      return await this.#handleReclaim(req, res, parts, method, peer);
    }

    throw new ProtocolError(`未知路由 ${method} ${pathname}`, 'ENOTFOUND', 404);
  }

  async #handleObject(req, res, parts, method, peer) {
    const sha = parts[1];
    if (!/^[a-f0-9]{64}$/u.test(sha ?? '')) {
      throw new ProtocolError('对象摘要非法', 'EBADREQUEST', 400);
    }
    if (method === 'GET' && parts.length === 3 && parts[2] === 'status') {
      const status = this.state.store.status(sha);
      return sendJson(res, 200, { sha256: sha, ...status });
    }
    if (method === 'GET' && parts.length === 2) {
      const rangeHeader = req.headers.range;
      let start = 0;
      let end;
      if (rangeHeader) {
        const match = /^bytes=(\d+)-(\d*)$/u.exec(rangeHeader);
        if (!match) throw new ProtocolError('Range 头格式非法', 'EBADRANGE', 400);
        start = Number(match[1]);
        end = match[2] ? Number(match[2]) + 1 : undefined;
      }
      const { stream, size } = this.state.store.openReadStream(sha, start, end);
      res.writeHead(206, {
        'content-type': 'application/octet-stream',
        'content-length': (end ?? size) - start,
        'x-sha256': sha,
        'x-total': String(size),
        'x-range': `${start}-${(end ?? size) - 1}`,
        [NODE_HEADER]: this.state.nodeId,
      });
      stream.on('error', error => sendError(res, error));
      return stream.pipe(res);
    }
    if (method === 'PUT' && parts.length === 2) {
      const range = /^(\d+)-(\d+)$/u.exec(String(req.headers['x-range'] ?? ''));
      if (!range) throw new ProtocolError('缺少合法 x-range: start-end', 'EBADRANGE', 400);
      const offset = Number(range[1]);
      const endExclusive = Number(range[2]) + 1;
      const total = req.headers['x-total'] ? Number(req.headers['x-total']) : null;
      const chunks = [];
      let received = 0;
      for await (const chunk of req) {
        chunks.push(chunk);
        received += chunk.length;
        if (offset + received > endExclusive) {
          throw new ProtocolError('实际字节超过声明区间', 'EBADRANGE', 400);
        }
      }
      if (offset + received !== endExclusive) {
        throw new ProtocolError('实际字节少于声明区间，拒绝承认不完整片段', 'EBADRANGE', 400);
      }
      const buffer = Buffer.concat(chunks);
      const result = await this.state.store.writeRange(sha, total, offset, buffer);
      await reevaluateDeclined(this.state);
      return sendJson(res, 200, { sha256: sha, from: peer, ...result });
    }
    throw new ProtocolError('对象路由不支持该方法', 'EMETHOD', 405);
  }

  async #handleHold(req, res, parts, method, peer) {
    if (this.state.role !== 'relay') {
      throw new ProtocolError('只有区站受理保管承诺', 'EFORBIDDEN', 403);
    }
    if (method === 'POST' && parts.length === 1) {
      const body = await readJson(req);
      const { hold, duplicated } = await processHoldRequest(this.state, {
        observation: body.observation,
        revision: body.revision,
        requestedBy: body.requestedBy ?? peer,
        latestContactMs: body.latestContactMs,
      });
      return sendJson(res, duplicated ? 200 : 201, { hold, duplicated });
    }
    if (method === 'GET' && parts.length === 1) {
      const url = new URL(req.url, 'http://localhost');
      const observation = url.searchParams.get('observation');
      const revision = url.searchParams.get('revision');
      let holds = this.state.listHolds();
      if (observation) {
        holds = holds.filter(hold => hold.observation === observation
          && (revision === null || hold.revision === Number(revision)));
      }
      return sendJson(res, 200, { holds });
    }
    if (method === 'POST' && parts.length === 3 && parts[2] === 'fulfill') {
      const hold = await markFulfilled(this.state, decodeKey(parts[1]));
      return sendJson(res, 200, { hold });
    }
    throw new ProtocolError('承诺路由不支持该方法', 'EMETHOD', 405);
  }

  async #handleCitation(req, res, parts, method) {
    if (this.state.role !== 'archive') throw new ProtocolError('只有档案库持有引用', 'EFORBIDDEN', 403);
    if (method !== 'GET') throw new ProtocolError('引用只读', 'EMETHOD', 405);
    const citationId = decodeKey(parts[1]);
    const citation = this.state.getCitation(citationId);
    if (!citation) throw new ProtocolError('引用不存在或已失效', 'ENOENT', 404);
    if (parts.length === 2) return sendJson(res, 200, { citation });
    // /citations/:id/objects/:role —— 严格按该修订清单读取，禁止跨修订拼凑
    if (parts.length === 4 && parts[2] === 'objects') {
      const role = decodeKey(parts[3]);
      const item = citation.items.find(entry => entry.role === role);
      if (!item) throw new ProtocolError(`引用 ${citationId} 不含角色 ${role}`, 'ENOENT', 404);
      const { stream, size } = this.state.store.openReadStream(item.sha256);
      res.writeHead(200, {
        'content-type': 'application/octet-stream',
        'content-length': size,
        'x-sha256': item.sha256,
        'x-role': role,
        'x-citation': citationId,
      });
      stream.on('error', error => sendError(res, error));
      return stream.pipe(res);
    }
    throw new ProtocolError('引用路由非法', 'ENOTFOUND', 404);
  }

  async #handleReclaim(req, res, parts, method, peer) {
    if (this.state.role !== 'instrument') throw new ProtocolError('只有站端执行本地回收', 'EFORBIDDEN', 403);
    if (method !== 'POST') throw new ProtocolError('回收只接受 POST', 'EMETHOD', 405);
    if (parts[1] === 'plan') {
      const guarantors = await this.#probeGuarantors();
      const plan = reclaimPlan(this.state, guarantors);
      return sendJson(res, 200, { plan, peer });
    }
    if (parts[1] === 'execute') {
      const body = await readJson(req);
      const only = Array.isArray(body.shas) ? new Set(body.shas) : null;
      const guarantors = await this.#probeGuarantors();
      const plan = reclaimPlan(this.state, guarantors);
      const reclaimed = [];
      const refused = [];
      for (const entry of plan) {
        if (only && !only.has(entry.sha256)) continue;
        if (!entry.reclaimable) {
          refused.push({ sha256: entry.sha256, reason: entry.reason });
          continue;
        }
        // 双保险：仍被本地清单引用且无在线完整担保方时，store 层之外再拦一次
        if (isLocallyReferenced(this.state, entry.sha256) && entry.guarantors.length === 0) {
          refused.push({ sha256: entry.sha256, reason: '唯一有效副本保护' });
          continue;
        }
        const bytes = this.state.store.sizeOf(entry.sha256);
        await this.state.store.evict(entry.sha256);
        reclaimed.push({ sha256: entry.sha256, bytes, guarantors: entry.guarantors });
      }
      return sendJson(res, 200, {
        reclaimed,
        refused,
        usedAfter: this.state.store.used(),
        availableAfter: this.state.store.available(),
      });
    }
    throw new ProtocolError('回收路由非法', 'ENOTFOUND', 404);
  }

  /**
   * 实时向所有在线邻居询问每个被引用 sha 的持有状态。
   * 回收决策只信当前在线、确实持有完整副本的担保方，不信陈旧承诺。
   */
  async #probeGuarantors() {
    await this.#refreshTopology();
    const bySha = new Map();
    const peers = Object.entries(this.topology.nodes).filter(([id]) => id !== this.state.nodeId);
    const shas = [...this.state.referencedShas()];
    await Promise.all(peers.map(async ([id, node]) => {
      if (node.enabled === false) return;
      for (const sha of shas) {
        try {
          const info = await jsonRequest(`${node.url}/objects/${sha}/status`, {
            nodeId: this.state.nodeId,
          });
          const list = bySha.get(sha) ?? [];
          list.push({
            node: id,
            hasComplete: info.state === 'complete',
            bytes: info.state === 'complete' ? info.bytes : null,
          });
          bySha.set(sha, list);
        } catch {
          // 链路不可达：该邻居本次不构成担保
        }
      }
    }));
    return bySha;
  }
}
