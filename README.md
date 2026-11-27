# 暴雨站点回传联调

模拟低洼路口的断续上联、探头缓存与机房回执。 站点、班次和观测均为合成资料，设备端只在本机回环地址监听。

## 本地运行

使用 Python 3.11 和标准库。运行资料检查、启动设备接口并核对接口行为的命令如下。

```text
python device_peer.py inspect
python device_peer.py serve
python -m unittest -v
```

换一套演练时，给 inspect 或 serve 指定 --case，目录里放 station.json 和 wire.ndjson。端口默认 8076，可通过 --port 指定。

## 站点资料

网关按 retention_bytes 保有非易失记录。链路额度只在 link 消息给出的窗口可用。priority 中的 alarm 是抢送，archive 是常规补送，同一站点每连续 3 个能容纳常规记录的可用窗口，至少留 1 次机会给最早未交接的 archive。收端回执逐帧列出持久引用，积水报告 与站点人员确认属于不同消息。 初始收端为空；演练里给出的 ref 是设备或对端携带的引用，记录历史请求的回执时可用它追查设备日志。

at、sample_s 和链路额度生存期都用演练秒。size 是线上记录完整占用的字节数。

## 设备接口

- GET /station 返回当前站点资料。
- POST /advance 接收含 through 的 JSON 对象，公布截至该游标的观测。开始时未公布任何观测。
- GET /events 使用 after 和 limit 按到达顺序读取已经公布的观测，返回 events 与 next。after 为已读的最后游标，默认 0。limit 默认为 100，最大 500。at 表示到达时刻，fields 内单独给设备观察时刻，可以比先前收到的观测早。
- POST /commands 接收包含 target、operation、ref 的 JSON，可带 params。202 表示设备侧收件，返回收件序号和 ref。
- GET /commands 返回本次模拟会话收到的请求，可在设备台交叉核对。事先采集的观测须由 /advance 公布。

send 面向网关，params 可带 link 以及拟传送的帧身份。release 面向网关，params 带拟回收的帧身份。请求收件只是本站设备端接到了请求。

## 观测字段

- `link`  gateway、link、state、bytes、through_s，是链路可用报告。额度用完或经过 through_s 后不能继续发。
- `frame`  gateway、sensor、boot、seq、sample_s、size、priority 和 payload。payload 是 depth_mm，或带 incident、phase 和 ordinal 的积水状态；同一 incident 的 ordinal 在设备上递增。
- `attempt`  gateway、link、ref、state；state 为 timeout 或 rejected。超时不证明对端没有收到。
- `durable`  ref、frames，frames 元素按 [sensor,boot,seq] 编码，是机房持久可取回的帧身份。
- `overwrite`  gateway、frames，是本机已覆盖的帧身份。
- `handled`  incident、ordinal、desk，为人工处置承诺。
