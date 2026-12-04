/**
 * 接触（contact）驱动：一次链路会话内完成清单交换与对象补缺。
 *
 * 特性：
 *  - bytesPerContact 是同一路接触两个方向合计的载荷字节预算，由双方共享一个计数器；
 *    预算耗尽立即中断，已落盘字节保留，下次接触从第一个缺口继续（只补缺的内容）。
 *  - 拉模式：接收方根据自己已知清单声明的对象，向持有方查询状态并拉缺口，
 *    因此相同内容两路到达时按 sha 去重，重复区间不重复计费。
 *  - 对象按流式 Range 搬运，资料可以大于进程可用内存。
 *  - 任何 fetch 失败都按"链路中断、可续办"处理，不回滚已持久化的进度。
 */
import { contactBudget, readTopology } from './config.mjs';
import { jsonRequest, rawGet, ProtocolError } from './protocol.mjs';

export class ContactDriver {
  /**
   * @param {object} opts
   * @param {import('./state.mjs').NodeState} opts.state
   * @param {object} opts.topology
   * @param {object} opts.catalog
   * @param {string} [opts.topologyFile] 拓扑文件路径；提供后每次接触重新读取，使 link down/up 即时生效
   */
  constructor({ state, topology, catalog, topologyFile = null }) {
    this.state = state;
    this.topology = topology;
    this.catalog = catalog;
    this.topologyFile = topologyFile;
  }

  /** 每次接触前刷新拓扑视图，链路开关在文件里改了就能立即反映。 */
  async #refreshTopology() {
    if (this.topologyFile) this.topology = await readTopology(this.topologyFile);
  }

  async #peer(peerId) {
    await this.#refreshTopology();
    const node = this.topology.nodes[peerId];
    if (!node) throw Object.assign(new Error(`拓扑中没有邻居 ${peerId}`), { code: 'ENOENT' });
    if (node.enabled === false) {
      throw Object.assign(new Error(`链路到 ${peerId} 当前断开`), { code: 'ELINKDOWN' });
    }
    return node;
  }

  /**
   * 执行一次接触。direction 决定谁主动拉对象：
   *  'pull' 本节点从 peer 拉自己需要的对象；
   *  'push' 本节点把自己完整/部分对象推给 peer（peer 缺什么由 peer 状态决定）；
   *  'both' 先交换清单，再双向补缺（默认）。
   *
   * @returns {Promise<object>} 接触报告（预算、传输、中断原因都可审计）
   */
  async runContact(peerId, { direction = 'both' } = {}) {
    const report = {
      self: this.state.nodeId,
      peer: peerId,
      startedMs: Date.now(),
      budgetBytes: 0,
      spentBytes: 0,
      manifestsExchanged: 0,
      transfers: [],
      interrupts: [],
      completed: true,
    };
    let node;
    let budget;
    try {
      node = await this.#peer(peerId);
      budget = contactBudget(this.catalog, this.state.nodeId, peerId);
    } catch (error) {
      // 链路断开/未配置：返回可续办报告而不是抛栈，运维据此判断本次接触没有发生
      report.budgetBytes = 0;
      report.completed = false;
      report.interrupts.push({ at: Date.now(), code: error.code, message: error.message });
      report.endedMs = Date.now();
      report.usedAfter = this.state.store.used();
      return report;
    }
    if (budget === null) {
      report.completed = false;
      report.interrupts.push({ at: Date.now(), code: 'ENOLINK', message: `catalog 未定义到 ${peerId} 的链路` });
      report.endedMs = Date.now();
      report.usedAfter = this.state.store.used();
      return report;
    }
    report.budgetBytes = budget;
    const meter = {
      budget,
      spent: 0,
      /** 申请 n 字节额度；不足时返回实际可用值，为 0 表示本次接触必须结束 */
      take(n) {
        const granted = Math.max(0, Math.min(n, this.budget - this.spent));
        this.spent += granted;
        report.spentBytes = this.spent;
        return granted;
      },
      exhausted() {
        return this.spent >= this.budget;
      },
    };

    try {
      await this.#exchangeManifests(peerId, node, report);
      if (direction === 'both' || direction === 'pull') {
        await this.#pullObjects(peerId, node, meter, report);
      }
      if (direction === 'both' || direction === 'push') {
        await this.#pushObjects(peerId, node, meter, report);
      }
    } catch (error) {
      report.completed = false;
      report.interrupts.push({ at: Date.now(), code: error.code || 'EUNKNOWN', message: error.message });
    }
    report.endedMs = Date.now();
    report.usedAfter = this.state.store.used();
    return report;
  }

  /** 双向交换清单：把本地清单推给邻居，并拉回邻居有而本地没有的。 */
  async #exchangeManifests(peerId, node, report) {
    const local = this.state.listManifests();
    for (const manifest of local) {
      await jsonRequest(`${node.url}/manifests`, {
        method: 'POST',
        nodeId: this.state.nodeId,
        body: { manifest },
      });
      report.manifestsExchanged += 1;
    }
    const remote = await jsonRequest(`${node.url}/manifests`, { nodeId: this.state.nodeId });
    for (const manifest of remote.manifests ?? []) {
      const { duplicated } = await this.state.registerManifest(manifest, peerId);
      if (!duplicated) report.manifestsExchanged += 1;
    }
  }

  /** 本节点需要的对象清单：本地已知所有清单引用、且本地未完整的 sha（去重）。 */
  #wantedObjects() {
    const map = new Map();
    for (const manifest of this.state.listManifests()) {
      for (const item of manifest.items) {
        if (!map.has(item.sha256)) map.set(item.sha256, item.bytes);
      }
    }
    return [...map.entries()]
      .filter(([sha]) => !this.state.store.has(sha))
      .map(([sha, bytes]) => ({ sha, bytes }));
  }

  async #pullObjects(peerId, node, meter, report) {
    for (const { sha, bytes } of this.#wantedObjects()) {
      if (meter.exhausted()) {
        report.interrupts.push({ at: Date.now(), code: 'EBUDGET', message: '接触预算耗尽，等待下次接触续传' });
        report.completed = false;
        return;
      }
      let remote;
      try {
        remote = await jsonRequest(`${node.url}/objects/${sha}/status`, { nodeId: this.state.nodeId });
      } catch (error) {
        report.interrupts.push(this.#interrupt(sha, error));
        report.completed = false;
        return;
      }
      if (remote.state === 'absent') continue; // 该邻居也没有，换路或等以后
      await this.#fillFromPeer(peerId, node, sha, bytes, meter, report, 'pull');
    }
  }

  /**
   * 推模式：询问 peer 缺什么，把本地完整对象的字节喂给它。
   * 用于站端->区站的上送，以及区站->中心的转交。
   */
  async #pushObjects(peerId, node, meter, report) {
    // peer 的需求由它的清单决定：取 peer 清单，与本地完整/部分对象求交
    const remoteManifests = await jsonRequest(`${node.url}/manifests`, { nodeId: this.state.nodeId });
    const wanted = new Map();
    for (const manifest of remoteManifests.manifests ?? []) {
      for (const item of manifest.items) wanted.set(item.sha256, item.bytes);
    }
    for (const [sha, bytes] of wanted) {
      if (meter.exhausted()) {
        report.interrupts.push({ at: Date.now(), code: 'EBUDGET', message: '接触预算耗尽，等待下次接触续传' });
        report.completed = false;
        return;
      }
      let remote;
      try {
        remote = await jsonRequest(`${node.url}/objects/${sha}/status`, { nodeId: this.state.nodeId });
      } catch (error) {
        report.interrupts.push(this.#interrupt(sha, error));
        report.completed = false;
        return;
      }
      if (remote.state === 'complete') continue;
      if (!this.state.store.has(sha)) continue; // 本地不完整就不能当来源
      // 本地完整，按 peer 的缺口区间喂字节
      const ranges = remote.ranges ?? [];
      let cursor = 0;
      for (const [start, end] of ranges) {
        if (start > cursor) {
          await this.#streamRangeToPeer(peerId, node, sha, bytes, cursor, start, meter, report);
          if (meter.exhausted()) return;
        }
        cursor = Math.max(cursor, end);
      }
      if (cursor < bytes) {
        await this.#streamRangeToPeer(peerId, node, sha, bytes, cursor, bytes, meter, report);
      }
    }
  }

  /** 拉模式：根据本地缺口，从邻居的完整对象流式取字节并写入本地。 */
  async #fillFromPeer(peerId, node, sha, total, meter, report, direction) {
    while (!this.state.store.has(sha)) {
      if (meter.exhausted()) {
        report.interrupts.push({ at: Date.now(), code: 'EBUDGET', message: `对象 ${sha.slice(0, 12)} 续传等待下次接触` });
        report.completed = false;
        return;
      }
      const gap = this.state.store.nextGap(sha, total);
      if (!gap) return;
      const granted = meter.take(gap.length);
      if (granted === 0) {
        report.completed = false;
        return;
      }
      const end = gap.offset + granted;
      let response;
      try {
        response = await rawGet(`${node.url}/objects/${sha}`, {
          nodeId: this.state.nodeId,
          headers: { Range: `bytes=${gap.offset}-${end - 1}` },
        });
      } catch (error) {
        report.interrupts.push(this.#interrupt(sha, error));
        report.completed = false;
        return;
      }
      if (!response.ok) {
        const text = await response.text().catch(() => '');
        report.interrupts.push({ sha256: sha, code: 'EHTTP', message: `对端拒绝区间：${text}` });
        report.completed = false;
        return;
      }
      // 流式落盘：逐块累积到当前区间，避免整对象进内存
      const chunks = [];
      let received = 0;
      try {
        for await (const chunk of response.body) {
          chunks.push(chunk);
          received += chunk.length;
          if (received > granted) {
            throw new ProtocolError('对端返回字节超出申请区间', 'EBADRANGE');
          }
        }
      } catch (error) {
        report.interrupts.push(this.#interrupt(sha, error));
        report.completed = false;
        return;
      }
      if (received === 0) {
        report.interrupts.push(this.#interrupt(sha, new ProtocolError('对端未返回字节', 'ELINK')));
        report.completed = false;
        return;
      }
      const buffer = Buffer.concat(chunks);
      try {
        await this.state.store.writeRange(sha, total, gap.offset, buffer);
      } catch (error) {
        if (error.code === 'ENOSPACE' || error.code === 'EHASHMISMATCH') {
          report.interrupts.push(this.#interrupt(sha, error));
          report.completed = false;
          return;
        }
        throw error;
      }
      report.transfers.push({ sha256: sha, direction, offset: gap.offset, length: received });
    }
  }

  /** 推模式：读本地完整对象的一段，PUT 到 peer 的缺口。 */
  async #streamRangeToPeer(peerId, node, sha, total, start, end, meter, report) {
    const length = end - start;
    const granted = meter.take(length);
    if (granted === 0) {
      report.completed = false;
      report.interrupts.push({ at: Date.now(), code: 'EBUDGET', message: '接触预算耗尽' });
      return;
    }
    const stop = start + granted;
    const { stream } = this.state.store.openReadStream(sha, start, stop);
    const chunks = [];
    for await (const chunk of stream) chunks.push(chunk);
    const buffer = Buffer.concat(chunks);
    try {
      await jsonRequest(`${node.url}/objects/${sha}`, {
        method: 'PUT',
        nodeId: this.state.nodeId,
        headers: {
          'x-range': `${start}-${stop - 1}`,
          'x-total': String(total),
          'content-type': 'application/octet-stream',
        },
        body: buffer,
      });
      report.transfers.push({ sha256: sha, direction: 'push', offset: start, length: buffer.length });
    } catch (error) {
      report.interrupts.push(this.#interrupt(sha, error));
      report.completed = false;
    }
  }

  #interrupt(sha, error) {
    return { sha256: sha, at: Date.now(), code: error.code || 'EUNKNOWN', message: error.message };
  }
}
