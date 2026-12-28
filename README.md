<!--
  SPDX-FileCopyrightText: 2026 object not found
  SPDX-License-Identifier: MIT
-->

# ONF Energy Edge · ONF 储能网关

作者 **object not found** · [objectnotfound6@gmail.com](mailto:objectnotfound6@gmail.com) · [MIT](LICENSE)

每个进程只读轮询一台 Modbus TCP 设备，先写 SQLite，再异步上传。平台离线时仍可采集、查看积压和重试。主程序只需 Python 3.10+ 标准库，无写寄存器或控制入口。

## 用审核包验证一次上报

解压第十轮完整审核包，准备 Java 17 和 Python 3.10+。从 `onf-energy-edge` 目录打开 Windows PowerShell。若演示服务已启动，跳过第一步。

1. 运行 `..\review-10\Start-Review.ps1`，等到出现 `Local demo ready`。
2. 运行 `python -m tests.check_demo --station 2 --port 8760`。它会启动临时模拟电表，向第二站 ESS-01 **写入一条模拟采样**。
3. 看到 `PASS` 表示首次接收、丢失确认后重开 SQLite、重发去重和历史回读都通过。可在[控制台](http://127.0.0.1:8760/)切到第二站查看最新值。
4. 本次启动的服务用 `..\review-10\Stop-Review.ps1` 停止。

审核包监听 **8760**，从源码启动的服务端默认 **8710**。自检优先采用 `--port`，其次读取 `ONF_PORT`，默认 8710。自检会校验 [examples/demo.json](examples/demo.json)，请保留原文件。

## 从源码观察离线补传

在仓库根目录打开两个终端。示例向 `http://127.0.0.1:8710` 的第一站 ESS-01 上报。

1. 在终端一运行 `python -m edge_gateway simulate`，看到模拟电表监听 `127.0.0.1:15020` 后保留窗口。
2. 在终端二运行以下命令采集一次，再查看本地队列。

~~~sh
python -m edge_gateway run --once
python -m edge_gateway status
~~~

首次运行时，若 API 在线，成功后 `pending` 为 0。若 API 离线，单次命令以非零状态退出，`pending` 为 1。启动同级 `onf-energy-server` 演示 API 后，执行以下命令，确认 `pending` 回到 0。

~~~sh
python -m edge_gateway flush
python -m edge_gateway status
~~~

持续采集用 `python -m edge_gateway run`，默认每 10 秒一次。在两个终端分别按 `Ctrl+C` 停止采集与模拟器。`demo` 模式要求平台和电表都在 `127.0.0.1`，先验证 `/api/me` 返回 `demo=true`，不会发送环境中的令牌。

## 接入设备

将示例复制到 Git 已忽略的 `examples/site.local.json`。映射仅适用于模拟器。接入前向设备方核对地址基准、范围、功能码、字序、量纲、方向与轮询周期，在受控网络内限制访问目标。

| 配置项 | 填写规则 |
|---|---|
| `mode`、`server_url` | 真实接入用 `live` 和 HTTPS 基地址，省略 `/api`、凭证与查询串 |
| `station_id`、`device_code` | 已登记的站点和设备，编码与平台保持一致 |
| `queue` | 相对配置文件目录解析的 `.sqlite` 或 `.sqlite3` 文件。每个采集进程独占一个队列 |
| `interval_seconds`、`max_pending` | 每 1 至 86,400 秒采一次。积压上限 1 至 10,000,000 条，到达上限暂停采样，保留原记录 |
| `modbus.host`、`port`、`unit` | 设备地址、TCP 端口和单元号（1 至 255） |
| `modbus.function` | 3 读保持寄存器，4 读输入寄存器。一次读取连续区间，含空隙最多 125 个寄存器 |
| `modbus.fields` | 至少一项。`address` 从 0 起算且不能重叠，`type` 指定类型，`scale` 为非零乘数，默认 1 |

支持 `i16`、`u16`、`i32`、`u32`、`f32`。寄存器内按大端读取，32 位量默认高字在前，低字在前时设置 `"swap_words": true`。展示编号不能直接当协议地址，详见 [Modbus 规范](https://www.modbus.org/modbus-specifications)。

示例各字段乘数均为 0.1。地址 0 读到 −125 时，`powerKw` 为 −12.5 kW。

| 地址 | 字段 | 类型 | 含义 |
|---|---|---|---|
| 0 | powerKw | i16 | 储能功率 kW，放电正、充电负 |
| 1 | soc | u16 | 荷电百分比 0 至 100 |
| 2 | temperatureC | i16 | 温度 °C |
| 3 | loadKw | u16 | 负荷功率 kW |
| 4 | pvKw | u16 | 光伏功率 kW |
| 5 | gridKw | i16 | 并网功率 kW，购电正、上网负 |

从运行环境注入 `ONF_INGEST_TOKEN`，勿写入配置、URL、命令行或仓库。上传验证证书和主机名，不跟随重定向。先在测试站点核对读数和方向，再持续采集。

~~~sh
python -m edge_gateway run --config examples/site.local.json --once
python -m edge_gateway status --config examples/site.local.json
python -m edge_gateway run --config examples/site.local.json
~~~

## 代码与排障

- [modbus.py](edge_gateway/modbus.py) 按收到设备响应时的 Unix 毫秒打时间戳。请保持时钟同步。断连、异常响应、超范围或非有限数会使本次采样失败，下周期重连，不补零。
- [gateway.py](edge_gateway/gateway.py) 使用 SQLite WAL 和 FULL 同步。提交后立即唤醒发送线程，空队列最多等 5 秒。复用同一目标的 HTTP 连接，按入队顺序取最多 100 条，不等待凑批。
- 上传到 `POST /api/stations/{stationId}/telemetry`，带 `X-ONF-Energy: 1`，live 另加 Bearer 凭证。仅当 HTTP 200 且 `accepted`、`duplicates` 均为非负整数、合计等于发送条数时删除对应记录。丢失回执后按原时间和内容重放，平台按设备与时间去重。
- 失败次数和下次重试时间会持久化，退避 1 至 300 秒。`status` 的 `oldest_ms` 与 `due_ms` 均为 Unix 毫秒。持续出现 400、409 或鉴权失败会阻塞整批。检查站点、映射、时钟和凭证，人工核对冲突或超出过去 365 天至未来 5 分钟窗口的记录。处理后用 `flush` 跳过等待，另请监控磁盘和积压。

## 从旧版切换

停止采集，用原版本和配置执行 `flush` 与 `status`。有积压时保留原队列和配置并排查。排空后停掉队列读写，备份 SQLite 和配套日志，切换后核对文件路径。模式、目标、站点、设备、采集地址、端口或单元号变化时使用新队列。升级时同步更新请求头和令牌。MQTT 另见[旧主题与持久会话](adapters/mqtt/README.md#旧主题与持久会话)。

## 其他验证入口

- `python -m unittest discover -s tests -v` 使用临时数据库、本机随机端口和模拟响应，不需要平台或仪表。
- [MQTT 适配器](adapters/mqtt/README.md) 和 [HTTP 模拟器](tools/simulator.py) 独立运行，不使用上述 SQLite 队列。
- `python tools/simulator.py --count 2` 默认只打印 UTC+8 最近两个已结束的 15 分钟时段。`ts` 标记起点，`powerKw` 为段均值，`soc` 为段末值。13:37 运行时末段为 13:15 至 13:30。默认 96 点为滚动一天，只有覆盖当地零点至次日零点才可整日导入交易工作台。Modbus 即时采样不能直接当作时段均值。
