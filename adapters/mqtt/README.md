<!--
  SPDX-FileCopyrightText: 2026 object not found
  SPDX-License-Identifier: MIT
-->

# ONF Energy · MQTT 单设备上行适配器

[bridge.py](bridge.py) 将单台设备的 MQTT 遥测按接收顺序转给 ONF Energy HTTP API。只订阅，不发布消息或下发指令。重投依赖 Broker 持久会话，适配器不使用本地 SQLite 或死信存储。

## 启动与验证

1. 安装 Python 3.10+，在本目录的独立虚拟环境中安装 Eclipse Paho MQTT 2.1.0 并测试。

~~~sh
python -m pip install --only-binary=:all: --require-hashes -r requirements.txt
python -m unittest -v test_bridge
~~~

2. 在平台登记站点和设备。Broker 使用 MQTT 3.1.1、QoS 1 和持久会话。只允许设备向指定主题发布、适配器订阅该主题，禁用保留消息。每个绑定独占一个固定的 `--client-id`，由 1 至 23 个英文字母或数字组成。
3. 从运行环境注入 `ONF_INGEST_TOKEN`。若 Broker 要求认证，同时注入 `ONF_MQTT_USER` 和 `ONF_MQTT_PASSWORD`。密钥不要写入命令行、主题、URL 或仓库。
4. 以下命令连接本机 Broker `mqtt://127.0.0.1:1883` 和 API `http://127.0.0.1:8710`。按 `Ctrl+C` 停止。

~~~sh
python bridge.py --station 1 --device ESS-01 --client-id OnfStation1ESS01
~~~

其他地址用 `--broker mqtts://主机:端口` 和 `--api https://主机:端口`，只允许协议、主机与可选端口。证书按系统信任库和主机名验证，私有 Broker 可用 `--mqtt-ca` 指定 PEM 文件。仅 `127.0.0.1`、`::1` 和 `localhost` 允许明文。

5. 从发布端向 `onfenergy/stations/1/devices/ESS-01/telemetry` 发送一条 QoS 1 消息。先将 `ts` 替换为实际采样的 Unix 毫秒整数，再在平台核对设备、时间和读数。

~~~json
{"deviceCode":"ESS-01","ts":1800000000000,"soc":52.6,"powerKw":42,"temperatureC":26.3,"loadKw":410,"pvKw":186,"gridKw":182}
~~~

每条消息只含一个 UTF-8 JSON 对象，最多 4096 字节。设备编码区分大小写且须与启动参数一致，至少填写一个有效数值。功率单位 kW，放电和购电为正，SOC 用百分数，温度用摄氏度。客户端收完消息才检查长度，请在 Broker 端也限制大小。

适配器按启动参数向 `POST /api/stations/1/telemetry` 提交数组，带 `X-ONF-Energy: 1` 和 Bearer 凭证。消息不能改变站点、地址或请求头。HTTP 直连并复用连接，不使用环境代理或跟随重定向。

## 确认与恢复

| 情况 | 处理方式 |
|---|---|
| HTTP 200，`accepted` 与 `duplicates` 均为非负整数且合计等于发送条数 | 按顺序向 Broker 发送 PUBACK。重投时保留原始时间和数据 |
| 主题、保留标记、设备或格式不符，或单条返回 400、409、413、422 | 批量拒绝先逐条复核。对无效消息记录编号、原因及原报文 SHA-256，随后确认并丢弃。收集标准错误并限制日志访问。QoS 0 直接丢弃 |
| 断连、超时、重定向、认证失败、限流、服务异常或回执不完整 | 当前消息不确认，进程以 1 退出。由进程管理器退避重启，沿用原客户端 ID |

网络线程校验并入队。发送端空闲时立即处理，最多合并已排队的 32 条严格递增读数，重复或迟到时间戳另起一批。HTTP 套接字超时 6 秒。队列最多 128 条，含在途消息，建议 Broker 在途窗口低于此值。队满断开，旧连接回执作废。

重投受 Broker 会话有效期和积压上限约束，无法保证零丢失或端到端恰好一次。上线前请核对设备归属、采样时间窗口和权限，避免误配导致永久丢样。

## 旧主题与持久会话

先暂停发布，保留原服务、适配器和会话，确认旧主题积压及在途消息全部排空。**切勿直接复用旧会话**，新适配器会确认并丢弃主题不匹配的消息。

停止旧适配器，设置新主题权限，用新的固定客户端 ID 订阅。订阅生效后切换发布端，用一条样本核对回执和平台读数，再恢复连续采集。

## 测试范围与确认速度

本地测试用临时 MQTT 套接字和 HTTP 服务覆盖订阅、正常与重复回执、冲突、主题与设备校验，以及 503 时断开且不确认。目标 Broker 的证书、权限、掉线重投和队列上限仍需实测。

保留实际在途窗口，分别记录发布时间和适配器向 Broker 确认的时间。发布端收到的 PUBACK 只说明 Broker 已接收。比较同一稳定时段的发布数、确认数和积压趋势，另报逐条延迟及停发后的排空时间。窗口过小会限制批量合并。

例如每秒 20 条连续发布 60 条，首尾相隔 2.95 秒。每次 HTTP 响应至少耗时 200 毫秒时，全部确认最早在第 3.15 秒。总平均最多为每秒 19.05 条，包含末批等待，不能据此判断持续处理能力。
