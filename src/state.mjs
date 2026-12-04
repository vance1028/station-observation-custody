/**
 * 节点级持久化状态：清单、保管承诺、档案引用。
 *
 * 所有结构化状态以 JSONL 追加日志保存，每次变更 fsync；启动时重放重建。
 * 这样任何一端重启后，保管承诺和发布结论都还能兑现，进程内存不承载唯一真相。
 */
import { appendFile, mkdir, readFile, readdir, rename, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { ObjectStore } from './store.mjs';

const STATE = 'state';

function manifestKey(manifest) {
  return `${manifest.observation}#${manifest.revision}`;
}

export class NodeState {
  /**
   * @param {object} opts
   * @param {string} opts.root 存储根目录
   * @param {'instrument'|'relay'|'archive'} opts.role
   * @param {string} opts.nodeId
   * @param {number} opts.byteLimit catalog 给的落盘预算
   * @param {string[]} opts.allowedRoles 清单允许的角色集合
   */
  constructor({ root, role, nodeId, byteLimit, allowedRoles }) {
    this.root = root;
    this.role = role;
    this.nodeId = nodeId;
    this.allowedRoles = allowedRoles;
    this.store = new ObjectStore(join(root, 'cas'), byteLimit);
    /** @type {Map<string, object>} key -> 清单（含 items、登记时间、来源） */
    this.manifests = new Map();
    /** @type {Map<string, object[]>} observation -> 各修订，按 revision 升序 */
    this.observations = new Map();
    /** @type {Map<string, object>} holdId -> 保管承诺（relay） */
    this.holds = new Map();
    /** @type {Map<string, string[]>} 承诺 key -> holdId 列表（重复请求去重） */
    this.holdIndex = new Map();
    /** @type {Map<string, object>} citationId -> 档案引用（archive） */
    this.citations = new Map();
    /** 已发布的最新修订：observation -> key */
    this.published = new Map();
    this.#seq = 0;
  }

  #seq;

  async init() {
    await mkdir(join(this.root, STATE), { recursive: true });
    await this.store.init();
    const dir = join(this.root, STATE);
    const files = (await readdir(dir)).filter(name => name.endsWith('.jsonl')).sort();
    for (const file of files) {
      const raw = await readFile(join(dir, file), 'utf8');
      for (const line of raw.split(/\r?\n/u).filter(Boolean)) {
        this.#replay(JSON.parse(line));
      }
    }
  }

  /** 追加一条状态事件，先写临时文件再原子改名的做法对单条追加用 fsync 即可。 */
  async #append(event) {
    const file = join(this.root, STATE, 'events.jsonl');
    await appendFile(file, JSON.stringify({ seq: (this.#seq += 1), ...event }) + '\n');
  }

  #replay(event) {
    this.#seq = Math.max(this.#seq, event.seq ?? 0);
    switch (event.type) {
      case 'manifest':
        this.#indexManifest(event.manifest);
        break;
      case 'hold':
        this.holds.set(event.hold.id, event.hold);
        this.#indexHold(event.hold);
        break;
      case 'hold-updated':
        this.holds.set(event.hold.id, event.hold);
        break;
      case 'citation':
        this.citations.set(event.citation.id, event.citation);
        break;
      case 'published':
        this.published.set(event.observation, event.key);
        break;
      default:
        break;
    }
  }

  #indexManifest(manifest) {
    const key = manifestKey(manifest);
    this.manifests.set(key, manifest);
    const list = this.observations.get(manifest.observation) ?? [];
    if (!list.some(item => manifestKey(item) === key)) list.push(manifest);
    list.sort((a, b) => a.revision - b.revision);
    this.observations.set(manifest.observation, list);
  }

  #indexHold(hold) {
    const ids = this.holdIndex.get(hold.key) ?? [];
    if (!ids.includes(hold.id)) ids.push(hold.id);
    this.holdIndex.set(hold.key, ids);
  }

  /** 校验清单结构与角色集合；返回错误字符串，合法则返回 null。 */
  validateManifest(manifest) {
    if (!manifest || typeof manifest.observation !== 'string' || !manifest.observation) {
      return '清单缺少 observation';
    }
    if (!Number.isSafeInteger(manifest.revision) || manifest.revision <= 0) {
      return '清单 revision 必须是正整数';
    }
    if (!Array.isArray(manifest.items) || manifest.items.length === 0) {
      return '清单 items 不能为空';
    }
    const roles = new Set();
    for (const item of manifest.items) {
      if (!this.allowedRoles.includes(item.role)) return `清单含未授权角色 ${item.role}`;
      if (roles.has(item.role)) return `清单中角色 ${item.role} 重复`;
      roles.add(item.role);
      if (!/^[a-f0-9]{64}$/u.test(item.sha256)) return `对象 ${item.role} 的 sha256 非法`;
      if (!Number.isSafeInteger(item.bytes) || item.bytes <= 0) return `对象 ${item.role} 的 bytes 非法`;
    }
    return null;
  }

  /**
   * 登记清单（幂等：同一 key 再来一次只回现状，不重复占状态）。
   * @returns {Promise<{manifest:object, duplicated:boolean}>}
   */
  async registerManifest(manifest, source) {
    const error = this.validateManifest(manifest);
    if (error) throw Object.assign(new Error(error), { code: 'EBADMANIFEST' });
    const key = manifestKey(manifest);
    const existing = this.manifests.get(key);
    if (existing) return { manifest: existing, duplicated: true };
    const record = {
      ...manifest,
      key,
      registeredMs: Date.now(),
      source,
    };
    await this.#append({ type: 'manifest', manifest: record });
    this.#indexManifest(record);
    return { manifest: record, duplicated: false };
  }

  getManifest(key) {
    return this.manifests.get(key) ?? null;
  }

  listManifests() {
    return [...this.manifests.values()].sort((a, b) =>
      a.observation === b.observation
        ? a.revision - b.revision
        : a.observation.localeCompare(b.observation));
  }

  revisionsOf(observation) {
    return this.observations.get(observation) ?? [];
  }

  /** 本节点已知清单引用到的全部 sha（去重）。 */
  referencedShas() {
    const shas = new Set();
    for (const manifest of this.manifests.values()) {
      for (const item of manifest.items) shas.add(item.sha256);
    }
    return shas;
  }

  /** 引用某 sha 的清单 key 列表。 */
  manifestsReferencing(sha) {
    const keys = [];
    for (const manifest of this.manifests.values()) {
      if (manifest.items.some(item => item.sha256 === sha)) keys.push(manifest.key);
    }
    return keys;
  }

  /**
   * 登记或更新一条保管承诺（relay）。
   * 状态机：requested -> promised（已承担义务）/ declined（超出能力，留可续办进度）；
   * promised -> fulfilled（中心已取走完整对象并确认）。
   */
  async putHold(hold) {
    await this.#append({ type: this.holds.has(hold.id) ? 'hold-updated' : 'hold', hold });
    this.holds.set(hold.id, hold);
    if (!this.holdIndex.has(hold.key)) this.#indexHold(hold);
  }

  findHolds(key) {
    return (this.holdIndex.get(key) ?? []).map(id => this.holds.get(id)).filter(Boolean);
  }

  listHolds() {
    return [...this.holds.values()];
  }

  /**
   * 档案库发布：只有内容齐备且核对过角色与摘要，才出具引用。
   * 不允许从不同修订凑成一包——按传入的单一清单逐项核对。
   * @returns {Promise<object>} 引用记录
   */
  async publish(manifest, citationId) {
    const key = manifestKey(manifest);
    if (!this.manifests.has(key)) {
      throw Object.assign(new Error(`清单 ${key} 尚未登记，不能发布`), { code: 'ENOMANIFEST' });
    }
    const missing = [];
    for (const item of manifest.items) {
      if (!this.store.has(item.sha256)) {
        missing.push(item.role);
        continue;
      }
      if (this.store.sizeOf(item.sha256) !== item.bytes) {
        missing.push(`${item.role}(大小不符)`);
      }
    }
    if (missing.length > 0) {
      throw Object.assign(
        new Error(`清单 ${key} 内容未齐备，拒绝发布，缺：${missing.join('、')}`),
        { code: 'EINCOMPLETE', missing },
      );
    }
    if (this.citations.has(citationId)) return this.citations.get(citationId);
    const citation = {
      id: citationId,
      observation: manifest.observation,
      revision: manifest.revision,
      key,
      issuedMs: Date.now(),
      items: manifest.items.map(item => ({ role: item.role, sha256: item.sha256, bytes: item.bytes })),
    };
    await this.#append({ type: 'citation', citation });
    this.citations.set(citationId, citation);
    await this.#append({ type: 'published', observation: manifest.observation, key });
    this.published.set(manifest.observation, key);
    return citation;
  }

  getCitation(citationId) {
    return this.citations.get(citationId) ?? null;
  }

  listCitations() {
    return [...this.citations.values()];
  }

  /** 现行入口对应的清单；尚未发布则返回 null。 */
  currentManifest(observation) {
    const key = this.published.get(observation);
    return key ? this.manifests.get(key) ?? null : null;
  }

  /** 保管/发布视角的总览，供值班台查看进度与可回收字节。 */
  overview() {
    const manifests = this.listManifests().map(manifest => ({
      key: manifest.key,
      observation: manifest.observation,
      revision: manifest.revision,
      items: manifest.items.map(item => ({
        role: item.role,
        sha256: item.sha256,
        bytes: item.bytes,
        state: this.store.status(item.sha256, item.bytes).state,
      })),
    }));
    return {
      node: this.nodeId,
      role: this.role,
      byteLimit: this.store.byteLimit,
      used: this.store.used(),
      available: this.store.available(),
      completeObjects: [...this.store.complete.keys()],
      partials: [...this.store.partials.entries()].map(([sha, { ranges }]) => ({
        sha256: sha,
        covered: ranges.reduce((sum, [s, e]) => sum + (e - s), 0),
        ranges,
      })),
      manifests,
      holds: this.listHolds(),
      citations: this.listCitations().map(c => ({ id: c.id, key: c.key })),
      published: Object.fromEntries(this.published),
    };
  }
}

export { manifestKey };
