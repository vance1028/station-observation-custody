# 离线观测包的分级保管和档案交付

地面相机的观测包包含成像、暗场及站况。它们经相邻区站中转，供资料中心发布。 所有设备标识、测量、时标和运行记录均为合成台架资料。

## 读取和验证来件

使用 Node.js 24.22.2 和随发行版提供的 npm。依赖只使用 Node.js 标准库，无需构建或访问外网。

```sh
npm ci --offline --no-audit --no-fund
npm test
npm start
```

`npm run --silent capture` 可逐行向标准输出重送原始来件。该入口只读取台架资料。

## 台架格式

`fixtures/frames.ndjson` 使用 UTF-8，每行一个 JSON 对象。外层 id 是采集来件的标识，source 表示原始报告方，kind 是来件类别，at 按台架接收顺序记录时间，data 是原始业务字段。没有另行注明单位时，at 使用毫秒。设备产生时间和送达时间分别记录。

catalog.json 的 byteLimit 是节点可用于资料的落盘预算，包含未传完的块和已承诺保管的对象。bytesPerContact 是同一路接触内两个方向合计可用的载荷字节数。

packages.json 每条是相机清单，observation 和 revision 合在一起标识一份发布修订。items 里的 role、sha256、bytes 给出对象角色、原始字节的 SHA-256 和大小。object 是材料中的文件名，只在台架中寻址使用。

frames.ndjson 中的 contact 是链路日志，open 和 close 标识该次传输接触的起止。chunk 是接收端看到的字节片段，区间从 offset 开始并覆盖 length 个字节。相同区间可以重来。恢复时节点以其实际保管证据为准。

manifest-seen 是相机发现一份新清单的记录。hold-request 是值班台提出的接管意向，latestContactMs 是本轮结束时刻。payloads/ 的是合成字节片段。清单修订号按同一观测单调增长，旧修订的对象引用依然有效。来件声称的摘要与台架对象可不同，清单中的对象内容则可按摘要核对。
