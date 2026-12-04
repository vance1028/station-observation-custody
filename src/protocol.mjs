/**
 * 节点间 HTTP 协议工具。只使用 Node 标准库。
 *
 * 约定：
 *  - 控制面一律 JSON；对象字节走 application/octet-stream 的流式 Range。
 *  - 每个请求带 X-Node-Id，服务端据此识别对端身份。
 *  - 错误响应统一 {error, code, details}，客户端按 code 分支处理。
 *  - 链路断开表现为 fetch 抛错或 ECONNREFUSED，由接触驱动按"可续办"处理，不丢状态。
 */

export const NODE_HEADER = 'x-node-id';

export class ProtocolError extends Error {
  constructor(message, code, status, details = undefined) {
    super(message);
    this.name = 'ProtocolError';
    this.code = code;
    this.status = status;
    this.details = details;
  }
}

/** 解析 JSON 请求体，限制大小防止元数据爆炸。 */
export async function readJson(req, maxBytes = 1_048_576) {
  const chunks = [];
  let total = 0;
  for await (const chunk of req) {
    total += chunk.length;
    if (total > maxBytes) {
      throw new ProtocolError('请求体超过元数据上限', 'EBADREQUEST', 413);
    }
    chunks.push(chunk);
  }
  if (chunks.length === 0) return {};
  try {
    return JSON.parse(Buffer.concat(chunks).toString('utf8'));
  } catch {
    throw new ProtocolError('JSON 解析失败', 'EBADREQUEST', 400);
  }
}

export function sendJson(res, status, body) {
  const payload = Buffer.from(JSON.stringify(body), 'utf8');
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': payload.length,
  });
  res.end(payload);
}

export function sendError(res, error) {
  const status = error.status ?? (
    error.code === 'ENOSPACE' ? 507
      : error.code === 'EHASHMISMATCH' ? 422
        : error.code === 'EINCOMPLETE' ? 409
          : error.code === 'EBADMANIFEST' || error.code === 'EBADREQUEST' || error.code === 'EBADRANGE' ? 400
            : error.code === 'ENOENT' ? 404
              : error.code === 'ECONFLICT' ? 409
                : 500
  );
  sendJson(res, status, { error: error.message, code: error.code ?? 'EINTERNAL', details: error.details });
}

/**
 * 发起一次 JSON 请求。abortSignal 用于接触预算耗尽/链路断开时主动中断。
 * @returns {Promise<any>} 解析后的 JSON
 */
export async function jsonRequest(url, { method = 'GET', body, nodeId, signal, headers = {} }) {
  const init = {
    method,
    signal,
    headers: { [NODE_HEADER]: nodeId, ...headers },
  };
  if (body !== undefined) {
    if (Buffer.isBuffer(body)) {
      init.headers['content-length'] = body.length;
      init.body = body;
    } else {
      const payload = Buffer.from(JSON.stringify(body), 'utf8');
      init.headers['content-type'] = init.headers['content-type'] || 'application/json; charset=utf-8';
      init.headers['content-length'] = payload.length;
      init.body = payload;
    }
  }
  let response;
  try {
    response = await fetch(url, init);
  } catch (error) {
    throw new ProtocolError(`联系 ${url} 失败：${error.message}`, 'ELINK', 0);
  }
  const text = await response.text();
  let parsed;
  try {
    parsed = text ? JSON.parse(text) : {};
  } catch {
    throw new ProtocolError(`对端返回了非 JSON（${response.status}）`, 'EBADRESPONSE', response.status);
  }
  if (!response.ok) {
    throw new ProtocolError(parsed.error || `HTTP ${response.status}`, parsed.code || 'EHTTP', response.status, parsed.details);
  }
  return parsed;
}

/** 流式 GET 一个 Range，返回 {response} 由调用方按需读取/中断。 */
export async function rawGet(url, { nodeId, signal, headers = {} }) {
  try {
    return await fetch(url, { method: 'GET', signal, headers: { [NODE_HEADER]: nodeId, ...headers } });
  } catch (error) {
    throw new ProtocolError(`联系 ${url} 失败：${error.message}`, 'ELINK', 0);
  }
}
