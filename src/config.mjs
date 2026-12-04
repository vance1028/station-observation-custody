/**
 * 现场设备配置。
 *
 * catalog 给出每个节点的落盘预算 byteLimit（包含未传完的块和已承诺保管的对象），
 * 以及每一路接触两个方向合计可用的载荷字节数 bytesPerContact。
 *
 * topology 是本地运行视图：每个节点自己的 id、存储目录、监听端口、各邻居的基础地址。
 * 链路可以在拓扑里被显式断开（enabled=false），模拟区站到中心只在部分时段可用。
 */
import { readFile } from 'node:fs/promises';

/**
 * 读取台架 catalog。
 * @param {string|URL} file catalog.json 路径
 */
export async function readCatalog(file) {
  const catalog = JSON.parse(await readFile(file, 'utf8'));
  for (const node of catalog.nodes) {
    if (!Number.isSafeInteger(node.byteLimit) || node.byteLimit <= 0) {
      throw new Error(`catalog 中节点 ${node.id} 的 byteLimit 非法`);
    }
  }
  for (const contact of catalog.contacts) {
    if (!Number.isSafeInteger(contact.bytesPerContact) || contact.bytesPerContact <= 0) {
      throw new Error(`catalog 中链路 ${contact.a}-${contact.b} 的 bytesPerContact 非法`);
    }
  }
  return catalog;
}

/**
 * 读取本地拓扑配置。
 * @param {string|URL} file topology.json 路径
 */
export async function readTopology(file) {
  const topology = JSON.parse(await readFile(file, 'utf8'));
  if (!topology.self || !topology.nodes?.[topology.self]) {
    throw new Error('拓扑缺少 self 或本节点定义');
  }
  for (const [id, node] of Object.entries(topology.nodes)) {
    if (!node.url) throw new Error(`拓扑节点 ${id} 缺少 url`);
    node.enabled = node.enabled !== false;
  }
  return topology;
}

/** 取一条无向链路的接触预算；找不到则返回 null。 */
export function contactBudget(catalog, a, b) {
  const hit = catalog.contacts.find(
    link => (link.a === a && link.b === b) || (link.a === b && link.b === a),
  );
  return hit ? hit.bytesPerContact : null;
}

/** 取本节点在 catalog 里的落盘预算。 */
export function nodeByteLimit(catalog, nodeId) {
  const hit = catalog.nodes.find(node => node.id === nodeId);
  if (!hit) throw new Error(`catalog 中没有节点 ${nodeId}`);
  return hit.byteLimit;
}
