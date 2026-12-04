# 离线观测包的分级保管和档案交付

地面相机的观测包包含成像、暗场及站况。它们经相邻区站中转，供资料中心发布。
所有设备标识、测量、时标和运行记录均为合成台架资料。

本项目用 Node.js（仅标准库）实现可分别运行的**站端（instrument）/ 区站（relay）/ 中心档案库（archive）**
三类资料保管与交付服务，覆盖：登记、断点续传、区站接管、可断开链路、修订发布、合作方引用取阅、安全回收。

## 快速开始

```sh
npm ci --offline --no-audit --no-fund
npm test                 # 29 项测试：单元 + 真实四节点端到端

# 本机演示：独立存储目录 + 可断开链路，逐步演示完整剧情
npm run demo:setup       # 在 .demo/ 下启动四个节点（detached，脚本退出后仍运行）
npm run demo:run         # 登记→断链续接→接管→断链/恢复→发布→引用下载→回收
npm run demo:status      # 查看四个节点的保管进度、预算、承诺、引用
npm run demo:clean       # 停止节点并删除 .demo/
```

演示中合作方下载的 `.demo/partner-light-a.bin` 与 `fixtures/payloads/light-a.bin` 的 SHA-256 完全一致。

后来生成的同格式资料也能走同一条链路：

```sh
node scripts/generate.mjs --out /tmp/newpkg --observation VALLEY-99 --revision 1 --seed 42
# 产物 /tmp/newpkg/packages.json 与 /tmp/newpkg/payloads/*.bin，结构与 fixtures 同构
# test/generated.test.mjs 验证它能登记、中转、发布并按引用逐字节核对
```

## 架构

```
fixtures/                合成台架：catalog（预算/链路）、packages（清单）、frames（来件日志）、payloads（字节）
src/
  config.mjs             读取 catalog 与本机拓扑；接触字节预算、落盘预算
  ranges.mjs             整数区间集：合并/覆盖/首个缺口/按文件长度裁剪（续传与重启证据的基础）
  store.mjs              内容寻址对象库：完整对象 + 可续传 partials + 追加 journal，fsync 持久化
  state.mjs              节点状态：清单、保管承诺、档案引用（JSONL 事件日志，启动重放）
  custody.mjs            承诺状态机、预算判定、义务视图、唯一副本保护与回收计划
  protocol.mjs           HTTP 协议：JSON 控制面、二进制 Range 数据面、统一错误码
  contact.mjs            接触驱动：有字节预算、可断开、只补缺口的一次链路会话
  server.mjs             节点 HTTP 服务（三角色同构，按 role 开放不同能力）
  cli.mjs                统一命令行；serve 常驻，其余子命令都是该服务的 HTTP 客户端
scripts/
  demo.mjs               本机四节点编排演示
  generate.mjs           同格式新观测资料生成器
test/                    node:test 单元与端到端测试
```

### 进程模型

每个节点用 `serve` 常驻一个 HTTP 服务并持有该节点的内存状态与存储句柄；其余 CLI 子命令
（`import`/`contact`/`hold`/`publish`/`citation`/`reclaim`/`link` 等）都是独立进程，通过本机 HTTP
调用服务。这样运维操作与节点间链路走的是**同一份协议代码**，不会出现“命令行写了盘、服务却不知道”的状态分裂。

### 存储布局（每个节点一个独立根目录）

```
<root>/cas/objects/<sha256>          全量核对通过、原子 rename 的完整对象
<root>/cas/objects/<sha256>.meta
<root>/cas/partials/<sha256>.part    未传完字节，按真实偏移写入（允许有洞）
<root>/cas/partials/<sha256>.journal 已落盘区间的追加日志
<root>/state/events.jsonl            清单/承诺/引用/发布事件，启动重放重建
```

## 关键不变式与实现方式

- **只认落盘证据，重启不承认没落盘的字节**：字节先写盘并 `fsync`，再追加 journal 并 `fsync`；
  重启后按物理文件实际长度裁剪 journal 声称的区间（`ranges.clampToFileLength`）。partial 永远不会被当作完整副本交付。
- **对象内部断传、重连只补缺**：进度用区间集而非单一偏移量表达；`firstGap` 给出下一个缺口，
  接触按 `Range` 流式补该缺口。相同区间重传幂等，乱序到达允许物理洞，补齐后才全量 SHA-256 核对。
- **内容寻址去重，额度不重复承诺**：按 sha256 存储，多份清单引用同一对象、两路重复上送都只占一份字节；
  落盘用量 = 完整对象字节 + 各 partial 已覆盖字节，写入按“新增覆盖区间”计费。
- **预算硬约束**：`store.used() + 新增字节 > byteLimit` 即 `ENOSPACE` 拒绝，被拒不预支额度；
  接触还有 `bytesPerContact` 双向合计预算，耗尽即中断并保留可续办进度。
- **区站接管承诺可兑现、可拒绝、可续办**：承诺状态机 `requested → promised/declined → fulfilled`，
  持久化到事件日志，重启后仍在。预算不足返回 `declined` 并保留已暂存进度；后续字节落盘会自动重新评估提升。
- **唯一有效副本不得腾退**：站端回收前实时探测在线邻居，只有存在**当前在线且持有核对完整副本**的担保方才可回收；
  无担保、仅 partial、链路断开都拒绝腾退。
- **档案发布齐备性与角色/摘要核对**：只有单一清单的每个角色对象都在库且大小相符才出具不可变引用；
  缺项报具体角色（`EINCOMPLETE`）。引用严格绑定该修订的角色摘要，**禁止跨修订拼凑**。
- **修订语义**：修订可只换一项，共享对象按 sha 复用；旧引用始终按原清单可读；中心确认新版本前，
  现行入口保持可完整读取的上一版。迟来的旧清单按已知修订幂等登记，不覆盖现行版本。
- **摘要不符**：全量核对失败（`EHASHMISMATCH`）时丢弃暂存、不占额度、不交付，正确版本不受影响。
- **多持有方与断链恢复**：中心可从所有已知持有方取齐；接触遇链路断开返回带 `ELINKDOWN/EBUDGET/ELINK`
  的结构化报告而非丢状态。`link down/up` 改拓扑文件即时生效，无需重启。

## 命令参考

通用参数：`--topology <拓扑.json> --catalog <catalog.json>`。

| 命令 | 角色 | 作用 |
| --- | --- | --- |
| `serve` | 全部 | 常驻节点服务 |
| `import --manifest <packages.json> --payloads <dir> --observation O --revision R` | instrument | 登记新包并核对落盘本地对象 |
| `register-manifest --manifest <file>` | 全部 | 登记任意同格式清单 |
| `contact --peer <id> [--direction push\|pull\|both]` | 全部 | 执行一次有预算、可续传的接触 |
| `hold --observation O --revision R [--by 值班台] [--latest ms]` | relay | 提交接管请求，返回 promised/declined |
| `obligations` | relay | 已承担义务、可共用字节、风险暂存视图 |
| `publish --observation O --revision R` | archive | 齐备核对后出具引用 |
| `citation --citation <id> [--role light --out file]` | archive | 读取引用/按角色下载该修订对象 |
| `reclaim plan` / `reclaim execute` | instrument | 回收计划（实时探测担保方）/ 执行回收 |
| `link --peer <id> --enabled up\|down` | 全部 | 断开或恢复一条链路 |
| `overview` / `manifest --observation O --revision R` | 全部 | 保管进度总览 / 单份清单 |

## 台架格式

`fixtures/frames.ndjson` 使用 UTF-8，每行一个 JSON 对象。外层 id 是采集来件标识，source 是原始报告方，
kind 是来件类别，at 按接收顺序记录时间，data 是业务字段。`contact` 的 open/close 标识一次传输接触起止，
`chunk` 是接收端看到的、从 offset 覆盖 length 的字节片段（相同区间可重来）。`manifest-seen` 是发现新清单，
`hold-request` 是值班台接管意向。来件声称的摘要可与台架对象不同（如 cap-13），用于验证摘要核对；
清单中的对象内容则可按摘要核对。`catalog.json` 的 `byteLimit` 包含未传完块和已承诺对象，
`bytesPerContact` 是同一路接触两个方向合计的载荷预算。

`npm run --silent capture` 可逐行重送原始来件（只读台架资料）。
