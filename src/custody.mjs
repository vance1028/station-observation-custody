/**
 * 保管承诺引擎（relay 的核心）与回收判定（instrument / relay 共用）。
 *
 * 承诺状态机（针对一整份清单修订 key）：
 *   requested  已登记意向，尚未承担义务，不预支额度
 *   promised   已向设备承诺接管：预算已按对象预留，重启后仍可兑现
 *   declined   超出实际保管能力被拒绝，但进度保留，可在腾出空间后续办
 *   fulfilled  中心档案库已取走该清单全部完整对象并确认
 *
 * 同一对象可能被多份清单引用，也可能从两路重复上送：预算按 sha 去重计算，
 * 一个已承诺接管的对象恰好也是另一包缺失部分时，复用已落盘字节，不重复承诺额度。
 */
import { manifestKey } from './state.mjs';

function holdIdFor(nodeId, key) {
  return `hold:${nodeId}:${key}`;
}

/**
 * 计算 relay 为承接一份清单还需要的**新字节**（已完整/已暂存的部分扣除）。
 */
export function needForManifest(state, manifest) {
  let need = 0;
  const seen = new Set();
  for (const item of manifest.items) {
    if (seen.has(item.sha256)) continue;
    seen.add(item.sha256);
    need += state.store.projectedNeed(item.sha256, item.bytes);
  }
  return need;
}

/**
 * 已承诺（promised）义务当前实际占用的预算口径：
 * 完整对象 + 这些对象的 partial 已落盘字节，按 sha 去重。
 * 给下一轮观测窗的答复要反映已经承担的义务。
 */
export function committedObligations(state) {
  const shas = new Set();
  let holds = 0;
  for (const hold of state.listHolds()) {
    if (hold.status !== 'promised') continue;
    holds += 1;
    for (const sha of hold.shas) shas.add(sha);
  }
  let committedBytes = 0;
  const objects = [];
  for (const sha of shas) {
    const info = state.store.status(sha);
    const have = info.state === 'complete'
      ? info.bytes
      : info.ranges.reduce((sum, [s, e]) => sum + (e - s), 0);
    committedBytes += have;
    objects.push({ sha256: sha, state: info.state, haveBytes: have });
  }
  return { holds, shas: [...shas], committedBytes, objects };
}

/**
 * 处理一份接管请求。返回持久化后的 hold 记录。
 * 拒绝（declined）不抛异常，而是留下可续办进度，由调用方据此答复。
 */
export async function processHoldRequest(state, { observation, revision, requestedBy, latestContactMs }) {
  const key = `${observation}#${revision}`;
  const manifest = state.getManifest(key);
  if (!manifest) {
    throw Object.assign(
      new Error(`本节点没有清单 ${key}，无法接管：请先在接触中同步清单`),
      { code: 'ENOMANIFEST' },
    );
  }
  const id = holdIdFor(state.nodeId, key);
  const existing = state.listHolds().find(hold => hold.id === id);
  if (existing) {
    // 幂等：重复的接管意向返回同一承诺，不会出现两个节点各自误解
    return { hold: existing, duplicated: true };
  }
  const shas = [...new Set(manifest.items.map(item => item.sha256))];
  const need = needForManifest(state, manifest);
  const hold = {
    id,
    node: state.nodeId,
    key,
    observation,
    revision,
    requestedBy,
    latestContactMs,
    shas,
    status: 'requested',
    createdAt: Date.now(),
    updatedAt: Date.now(),
    needBytesAtRequest: need,
    history: [{ at: Date.now(), status: 'requested', note: `接管意向登记，尚需 ${need} 字节` }],
  };
  await state.putHold(hold);
  return { hold: await tryPromote(state, id), duplicated: false };
}

/**
 * 尝试把 requested/declined 的承诺提升为 promised。
 * 只有预算（含已承诺预留）真的够时才承担义务；否则 declined 并保留进度。
 */
export async function tryPromote(state, holdId) {
  const hold = state.listHolds().find(item => item.id === holdId);
  if (!hold) throw Object.assign(new Error(`承诺 ${holdId} 不存在`), { code: 'ENOENT' });
  if (hold.status === 'promised' || hold.status === 'fulfilled') return hold;

  const manifest = state.getManifest(hold.key);
  const need = needForManifest(state, manifest);
  // 已承担义务预留的字节不能再许诺给别人：used 已包含 promised 对象的实际占用，
  // 而新承诺需要的增量 = 本清单尚缺字节；两者之和不得超过落盘预算。
  const affordable = state.store.available() >= need;
  const now = Date.now();
  if (affordable) {
    hold.status = 'promised';
    hold.updatedAt = now;
    hold.history.push({ at: now, status: 'promised', note: `预算可覆盖，尚需接收 ${need} 字节` });
  } else {
    hold.status = 'declined';
    hold.updatedAt = now;
    hold.history.push({
      at: now,
      status: 'declined',
      note: `超出保管能力：需要 ${need}，可用 ${state.store.available()}，进度保留可续办`,
    });
  }
  await state.putHold(hold);
  return hold;
}

/** 每当有新字节落盘后，尝试把被拒的承诺转为承诺（可续办）。 */
export async function reevaluateDeclined(state) {
  const changed = [];
  for (const hold of state.listHolds()) {
    if (hold.status === 'declined' || hold.status === 'requested') {
      const updated = await tryPromote(state, hold.id);
      if (updated.status === 'promised') changed.push(updated);
    }
  }
  return changed;
}

/**
 * 中心确认取齐后，把承诺标记 fulfilled。relay 仍保留对象直到它们不再被任何有效引用需要。
 */
export async function markFulfilled(state, holdId) {
  const hold = state.listHolds().find(item => item.id === holdId);
  if (!hold) throw Object.assign(new Error(`承诺 ${holdId} 不存在`), { code: 'ENOENT' });
  const manifest = state.getManifest(hold.key);
  const missing = manifest.items
    .filter(item => !state.store.has(item.sha256))
    .map(item => item.role);
  if (missing.length > 0) {
    throw Object.assign(
      new Error(`承诺 ${holdId} 尚未齐备，不能标记 fulfilled，缺：${missing.join('、')}`),
      { code: 'EINCOMPLETE', missing },
    );
  }
  hold.status = 'fulfilled';
  hold.updatedAt = Date.now();
  hold.history.push({ at: Date.now(), status: 'fulfilled', note: '档案库确认收齐' });
  await state.putHold(hold);
  return hold;
}

/**
 * 某 sha 在本节点是否仍被"有效引用"需要：
 *  - 任何 promised/requested 承诺，或
 *  - 任何本地登记清单（archive 的已发布引用、relay 的中转清单）。
 * fulfilled 的承诺不再阻止回收（中心已有完整副本）。
 */
export function isLocallyReferenced(state, sha) {
  for (const hold of state.listHolds()) {
    if (hold.status === 'promised' || hold.status === 'requested') {
      if (hold.shas.includes(sha)) return true;
    }
  }
  return state.manifestsReferencing(sha).length > 0;
}

/**
 * 回收判定（instrument）：只有当某个仍被本地清单引用的对象，
 * 在至少一个可达且当前确实持有**完整核对副本**的保管方那里有担保，才允许回收。
 *
 * @param {object} state 本节点状态
 * @param {object} guarantors 实时探测结果 [{node, hasComplete, bytes}]
 * @returns 每个对象的可回收结论
 */
export function reclaimPlan(state, guarantorsBySha) {
  const plan = [];
  for (const sha of state.referencedShas()) {
    if (!state.store.has(sha)) {
      plan.push({ sha256: sha, reclaimable: false, reason: '本地无完整副本，无可回收字节', guarantors: [] });
      continue;
    }
    const live = guarantorsBySha.get(sha) ?? [];
    const valid = live.filter(g => g.hasComplete && g.bytes === state.store.sizeOf(sha));
    const referencedHere = state.manifestsReferencing(sha);
    if (valid.length === 0) {
      plan.push({
        sha256: sha,
        reclaimable: false,
        reason: '仍是唯一有效副本或无在线担保方，禁止腾退',
        referencedBy: referencedHere,
        guarantors: live,
      });
      continue;
    }
    plan.push({
      sha256: sha,
      reclaimable: true,
      reason: '已有在线保管方持有核对完整副本，本地字节可回收',
      bytes: state.store.sizeOf(sha),
      referencedBy: referencedHere,
      guarantors: valid.map(g => g.node),
    });
  }
  return plan;
}

export { manifestKey };
