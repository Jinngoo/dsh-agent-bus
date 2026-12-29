# @jinngoo/dsh-agent-bus

DSH Host 插件：**同工作区在岗 agent 的发现与传话**。

多个 agent 在同一个工作区里各干各的、节奏完全不同时，一个 agent 发现文件被并发改了，
可以先看「同工作区还有谁在岗」，再直接问那个 agent，并等它回答。不用改 DSH 核心。

0.3.0 起可选**跨机协作**：多台电脑各跑 DSH，通过 `ds-harness-remote` 的第三方插件流放进同一个显式配置的 `room`，互相发现与传话。

## 它提供什么

两个模型工具，对所有会话可用：

| 工具 | 作用 |
|---|---|
| `workspace_agents` | 列出同工作区（会话原始工作目录 `session.header.cwd` 相同）在岗的 agent：会话 id、标题、running / idle、同进程还是其他 DSH 进程；配了 `room` + 远端 peer 时，还会列出远端机器上的在岗 agent（`reach: "remote"`，带 `host` 标签）。列表包含自己。 |
| `workspace_message` | 给其中一个在岗 agent 发消息（本机或配置好的远端机器都行）。`wait_ms` > 0 时阻塞等回复（回复会作为你的下一条输入到达）；`reply_to` 回复收到的消息。 |

「在岗」= 该会话在一个活着的 DSH 进程里有 live Agent（插件在给它刷心跳）。
已关闭 / 已归档 / 冷存储的会话不在列表里；对它们发消息会被拒绝并列出当前在岗者。

## 典型用法

1. agent A 改 `src/x.ts` 时发现内容和自己上次读到的不一样 → 调 `workspace_agents`。
2. 看到同工作区的 agent B 正在干活 → `workspace_message({ to: "<B 的 session id>", text: "我是谁、我在改什么、你是不是也在改 src/x.ts？", wait_ms: 30000 })`。
3. B 在下一个 step 边界收到消息（若 B 空闲，会直接开一轮）；B 用 `workspace_message({ to: "<A>", text: "...", reply_to: "<消息 id>" })` 回答。
4. A 的等待返回；B 的回答作为下一条输入消息进入 A 的会话。若 A 没等或已超时，B 的回复照样会唤醒 A 的一轮新 turn——不会丢。

这只解决「发现 + 询问/通知 + 等待」，**不是文件锁**：它不会阻止任何一方写文件；写权仍由各 agent 自己判断。

## 跨机协作（可选，经 DS Harness Remote）

前提：每台机器都装了本插件；都安装并登录 `ds-harness-remote`（同一账号、设备互相信任，主机在线）；在每台机器的 Remote 设置里打开**「第三方插件授权」**，允许本插件的流 `@jinngoo/dsh-agent-bus · stream agent-bus/bus`。然后在每台机器的本插件 config 里显式配置同一个 `room` 和对方机器的 `deviceId`（即 `remote_list_hosts` 返回的 `hostId`）：

```yaml
# 每台机器的 profile cordis.patch.yml（示意：Windows 机器把 Mac 的 deviceId 写进 remotePeers）
- id: agent-bus
  name: '@jinngoo/dsh-agent-bus'
  config:
    room: 'jinnan-dev'
    remotePeers:
      - name: JindeMac-mini
        deviceId: '01a2c0ea-df89-7b6f-b63a-fbbd1eaf65b8'
```

两边都要把对方写进 `remotePeers`；`name` 只用于展示。不配 `room` 或 `remotePeers` 时完全退回本地模式（零影响）。

工作方式（`src/remote.js`）：

- **发现**：`workspace_agents` 向每个配置的远端 peer 打开一条 Remote plugin stream（`openPluginStream(ctx, deviceId, '@jinngoo/dsh-agent-bus', 'agent-bus/bus')`），发 `{"t":"discover","room":...}`；对端校验 `peerDeviceId` 是自己配置的 peer 且 `room` 相同后，返回它本进程的 live agents（id / 标题 / running|idle）。结果缓存 3s；连不上/被拒的 peer 列在 `unavailable` 里，不影响本地列表。
- **发消息**：目标在远端时发 `{"t":"send","room":...,"message":{...}}`；对端校验通过后 `agent.steer()` 交给目标并回 `ack`。`reply_to` 的回复走同一机制回到发起方：命中 waiter 就解除 `wait_ms` 等待，同时照常作为下一步输入进入会话。
- **协议**：一条流 = 一个 newline-delimited JSON 请求 + 一个响应；不跨流复用、不在结果未知时自动重发（遵守 Remote 的「禁止自动重发未确认数据」）。默认超时 6s（`remoteTimeoutMs`）。
- **安全**：出站只发往 `remotePeers` 里显式列出的设备。入站由 DS Harness Remote 自身认证与授信（对端是已配对/信任的同账号设备，且主机主人在 Remote「第三方插件授权」里放行了本插件的流），插件层再要求 `room` 一致。因为同一安装的 host 设备 id 与 client 设备 id 不同，入站不能用 `remotePeers` 的 host id 做白名单。传输的账号/设备信任/P2P/E2E 由 DS Harness Remote 负责；本插件不新增密钥。
- **降级**：`ds-harness-remote` 不存在、版本不提供 `registerPluginStream/openPluginStream`、或未授权时，远端行显示在 `unavailable` 里，本地文件总线照常工作；插件加载不会被它拖垮。

## 安装

前提：DSH 0.4.x（`engines.dsh: ^0.4.0-rc.1`）。纯 JS、零运行时依赖、无需构建。0.1.x 面向 DSH 0.3.x。

GitHub 直装：

```sh
dsh plugin --profile <profile> add git+https://github.com/Jinngoo/dsh-agent-bus.git
```

或在 DSH 的 **Plugins → Add plugin** 里选本地目录（本地 checkout 直接安装即可）。

安装后由本包的 `cordis.patch.yml` 自动插入 `agent-bus` 一行，不需要手改 profile 的 `cordis.patch.yml`。

## 实现要点

- **工作区文件总线**：`.dsh/agent-bus/`（相对会话原始工作目录，可用 `dir` 改）。
  - `peers/<sessionId>.json`：在岗卡（标题、状态、pid、host、心跳时间）。每个 Host 的插件为本进程 live Agent 刷新，默认每 5s 一次，45s 过期。
  - `mail/<收件人 sessionId>/<时间戳>-<随机>.json`：待投递消息。发送方原子写入（临时文件 + rename），接收方先用 `.claimed-*` 重命名抢占再投递，成功即删。
- **投递**：每个 Host 的插件用独立定时器（默认 1s）轮询本进程 live Agent 的收件箱，把消息用 `agent.steer(message)` 交给它——与 DSH 自己的 `send_message` 同一个边界：运行中的目标在下一个 step 收到，空闲的目标开一轮新 turn。
- **来源与样式**：注入消息的 source 是 DSH 现有的 `{ kind: 'agent-message', form: 'relay', senderSessionId }`，正文用 `<system-reminder>` 包裹并写明发送者、消息 id、如何回复。
- **等回复**：`workspace_message` 在内存里登记一个 waiter（按 会话 + 消息 id），收到 `reply_to` 匹配的回复时只解除等待；回复本身仍会 steer 进收件箱，所以不会重复消费，也不会丢。超时/取消后到达的回复同样走正常的 steer 路径。
- **跨进程**：因为共享状态只在工作区目录里，同一台机器上另一个 DSH 进程（甚至另一个 profile）只要工作目录相同、装了这个插件，就能互相看到并通信。跨机器/容器共享同一工作区同理，前提是文件系统对双方可见。
- **跨机**：不走文件系统，走 DS Harness Remote 的第三方插件双向流（见上节）；`room` 是 profile 级的显式配置，不是从工作目录推导的。
- **零运行时依赖**：只 import Node 内置模块；配置不合法会被夹到安全范围；没有 `Config` 导出（loader 原样传 config）。

## 防呆与不把自己搞崩

- 所有收件箱/心跳 I/O 都在 try/catch 里，失败按 key 节流到每分钟最多一条 `console.warn`，绝不让异常逃出轮询器；工具错误只让这次工具调用失败。
- 单条消息最长 `maxMessageChars`（默认 8000，超出截断并注明）；每个会话每分钟最多 `maxMessagesPerMinute`（默认 20）条，防止两个 agent 互问死循环。
- 每次 tick 每个会话最多处理 8 条消息；投递失败最多重试 3 次后丢弃并告警。
- 损坏/超大（>128KB）/非法的记录直接跳过并清理；临时文件与抢占残留 10 分钟后清理；不在岗会话的信箱 7 天后清理。
- 定时器 `unref()`；插件卸载时清掉定时器、让所有等待中的调用报错返回、删除本进程写的心跳卡（残留由 TTL 兜底）。
- 拒绝给自己发消息；只允许发给当前在岗且同工作区的会话；`wait_ms` 上限 120s（默认 0，不等待）。
- 文件总线目录必须落在工作区内（`../`、绝对路径外逃会被拒绝并禁用该会话的 bus）。
- 跨机请求一律有超时、长度上限（单帧 128KB）与校验；远端消息同样走 `isBusMessage` 校验、截断与限速；远端失败只体现在本次工具结果或 `unavailable` 列表里，不会影响本地轮询与收件箱。跨机发送在结果未知时**不自动重试**，报错会明确说「不要自动重发」。

## 配置（`cordis.patch.yml` 的 `config`，全部可省）

| 键 | 默认 | 说明 |
|---|---|---|
| `dir` | `.dsh/agent-bus` | 总线目录（相对工作区根，不得逃出工作区） |
| `pollIntervalMs` | `1000` | 轮询收件箱/心跳的周期（200–60000） |
| `heartbeatIntervalMs` | `5000` | 心跳重写周期（≥1000） |
| `peerTtlMs` | `45000` | 心跳过期时间（≥5000） |
| `maxMessageChars` | `8000` | 单条消息最大字符数（200–100000） |
| `maxMessagesPerMinute` | `20` | 每会话每分钟发送上限（1–600） |
| `includeSubagents` | `false` | 是否在 `workspace_agents` 里列出子 agent（默认隐藏；发给子 agent 仍可寻址） |
| `waitMaxMs` | `120000` | `wait_ms` 上限（1000–600000） |
| `room` | `''` | 跨机逻辑房间名；空 = 不启用跨机。同一 room 的配置 peer 才能互相通信 |
| `remotePeers` | `[]` | 对端机器：`[{ name, deviceId }]`（也可写裸 deviceId 字符串）；deviceId 即 `remote_list_hosts` 的 `hostId` |
| `remoteTimeoutMs` | `6000` | 每次跨机请求（discover / send）超时（1000–30000） |
| `remoteCacheMs` | `3000` | 发现结果缓存（0–60000）；`workspace_message` 选路时强制刷新 |

## 限制（如实说明）

- 只认**原始工作目录相同**的会话（`session.header.cwd`）；在会话里 `cd` 到别处不改归属；不同 git worktree 的会话算不同工作区。
- 只能发现**装了本插件且宿主进程还活着**的会话；DSH 不持久化 live agent，重启后不会自动唤醒冷会话（对方下次被唤醒/恢复时才会读到遗留消息）。
- 消息以 **user 角色**（`agent-message/relay` 来源）进入目标历史，目标模型会把它当作 peer 报告而不是用户指令；正文里已这样标注，但它不是安全边界。
- 总线的文件布局是 v1 私有约定，不是稳定协议；升级会保留版本字段 `v`。
- 跨机只有在「对方也在线且跑着本插件 + Remote 已授权本插件的 stream」时才可达；远端只通告**它本进程的 live agents**（不含同机其他 DSH 进程的文件总线 peer，也不含冷会话）。
- `room` 是**每台机器一份**（profile 级）的配置，不按工作区区分：配了一个 room 后，该机器所有会话的 `workspace_agents` 都会看到这个 room 的远端 agent。需要把某台机器限制在某个 room 时，请给那台机器配对应的 room。
- 跨机协作解决的是「跨机器发现 + 询问/等待」，不提供跨机文件锁或共享工作区；两台机器各自的文件/仓库同步（git push/pull 等）仍是你们自己的事。
- 依赖 `ds-harness-remote`（社区插件，0.x）的第三方插件流接口 `registerPluginStream / openPluginStream`；该接口若在未来版本变更，本插件会退回本地模式，需要升级适配。
## 验证情况

- **单元/集成测试**（`npm test`，24 个用例全过）：本地 13 个（两个 live agent 互发、`wait_ms` 等待/超时/迟到回复、跨进程心跳卡与信箱、过期卡、限流、截断、投递失败重试与丢弃、销毁清理、路径穿越拒绝）；Remote 传输 11 个（one-exchange 帧编解码跨任意分块、超时/截断/畸形帧、handler 错误隔离、endpoint/协议校验；两台机器的实例经内存版 Remote plugin stream 互相发现、带等待的提问/回复双向各一轮、不可达/room 不一致/未配置对端被拒、不配 room 时传输保持惰性）。
- **真实 DSH Host（web profile）**：
  - 插件经 `plugin_manager install_bundle` 安装，`include:agent-bus` 为 `active`，两个工具出现在 Host 工具清单里；
  - 本会话（lead）的 `workspace_agents` 正常列出自己；用 `tests/live-peer-reply.mjs` 模拟另一个 DSH 进程写心跳卡 + 回信：`workspace_agents` 识别为 `other DSH process`，`workspace_message` 带 `wait_ms` 发出后收到回复（`timedOut:false`），回复以下一步 `<system-reminder>` 消息到达；
  - 两个真实独立会话互发：新会话调用 `workspace_agents` 看到 lead，并用 `workspace_message` 把消息送到 lead 的下一个 step；lead 用 `reply_to` 回信，新会话的确认回到 lead；空闲会话被新消息唤醒；子会话结束后其心跳卡被轮询器自动移除。
  - **A 路线（Remote Tools）**：Windows 会话经 `remote_list_hosts` → `remote_list_workspaces` → `remote_create_session` → `remote_send_message` → `remote_wait_sessions` → `remote_read_session` 与 Mac 上的会话往返成功（约 2 秒，返回 `ROUTE-A-OK | host=JindeMac-mini.local | platform=Darwin | ...`）。
- **B 路线（Remote 插件流）实机联调**：见下方「跨机实测记录」。
- **未验证**：浏览器里插件页的图标/文案渲染（未开页面目视检查）；`ds-harness-remote` 未来版本若改动插件流接口，需要重新适配。

> 设计依据：DSH 0.4.0-rc.1 的 `ctx.agents`、`ctx.sessionQuery.readTitle`、`agent.steer()` 与 `agent-message` 来源定义（`packages/core/agent/src/index.ts`、`packages/session-query/session-query/src/index.ts`、`packages/core/agent/src/runtime-types.ts`、`packages/subagent/subagent/src/continuation-messages.ts`）。

## 跨机实测记录（2026-12-29，v0.3.1）

环境：Windows（DSH 0.4.0-rc.1，profile web，agent-bus 0.3.1）↔ macOS `JindeMac-mini.local`（DSH 0.4.0-rc.1，profile web，agent-bus 0.3.1）；两端 `ds-harness-remote` 0.6.13，同一账号并已建立设备信任。

配置：两端 Remote 的第三方插件授权（`remoteRpcPluginGrants`）放行 `@jinngoo/dsh-agent-bus` 的 `stream agent-bus/bus`；两端 `agent-bus` 用同一个 `room: jinnan-dev`，`remotePeers` 各写对方的 host `deviceId`（即 `remote_list_hosts` 的 `hostId`，Windows ↔ Mac 互指）。

结果：

- **双向发现**：Windows 的 `workspace_agents` 列出 Mac 的 10 个在岗会话（`remote: JindeMac-mini`，含 idle），Mac 侧也列出 Windows 的 4 个会话（`remote: JinNanPC`）。
- **带等待的提问 / 回复**：Windows 调 `workspace_message({ to: "session-442307be-…", wait_ms: 60000 })` 发到 Mac 会话；Mac 会话在下一步收到带发送者与消息 id 的 `<system-reminder>`，用 `workspace_message({ text: "MAC-B-OK：…", reply_to: "m-my8ja4yy-ab4effc0" })` 回复；Windows 的等待解除（`timedOut:false`），回复 `m-my8ja4nc-f22de734` 作为下一步消息到达（`This answers your message m-my8ja4yy-ab4effc0`）。
- **过程中确认的坑**：① DS Harness Remote 同一安装的 host 设备 id 与 client 设备 id 不同，入站不能拿 `remotePeers` 里的 host id 做白名单（v0.3.1 起入站以 Remote 认证/授信 + room 一致为准）；② `github:` 来源的插件升级后要触发一次 Host 重组（例如改一行 profile patch 注释）才会加载新代码；③ 两端都要在 Remote 的第三方插件授权里放行本插件的 stream，且 `remotePeers` 填的是对方的 host `deviceId`。
- **未覆盖**：3 台及以上 / 多 room 并存、Remote 断线重连或重启后的恢复、非 macOS 对端、Remote 插件未来版本的接口变化。

## 兼容性复核（DSH 0.4.0-rc.1，2026-12-29）

当前版本 **0.3.1**，面向 DSH 0.4.0-rc.1（`engines.dsh: ^0.4.0-rc.1`）。对照目标源码核对，核心逻辑无需改动：

- `ctx.agents.get(id)` 仍返回 `Agent | undefined`，`list()` 仍返回 `Agent[]`（`packages/core/agent/src/index.ts:544, 552`）；`Agent.status`、`Agent.session`、`Agent.steer(UserMessage)` 仍存在（`runtime-types.ts:230-236, 304`）。
- `SessionHeader.cwd` 与 `SessionHeader.origin` 仍是持久化字段（`packages/core/session/src/types.ts:98-148`），文件总线按原始工作目录分组的前提不变；`ctx.agents.list()` 仍只列本进程 live Agent，跨进程发现仍依赖心跳卡。
- `ctx.tools.register()` 仍接受 `host: 'independent'`、`isConcurrencySafe`、`output: { schema, render }` 与 `execute(args, exec)`；`exec.agent` / `exec.signal` 仍传入（`packages/core/tools/src/contracts.ts`、`pipeline.ts`）。
- `ctx.get('sessionQuery').readTitle(sessionId)` 仍存在（`packages/session-query/session-query/src/index.ts:239`）；`agent-message` 的 `{ kind: 'agent-message', form: 'relay', senderSessionId }` 来源仍是 DSH 内置形态（`packages/session/tool-session-control/src/index.ts:125`）。
- 本次 `npm test` **24/24 PASS**（假 ctx 单测 + 内存版 Remote plugin stream 的跨机集成测试；不依赖 DSH 运行时）。2026-12-29 本机真实 web profile 重载后 `include:agent-bus` 为 `active`。

## 许可

[![License: MITNC-1.1](https://img.shields.io/badge/License-MITNC--1.1-red.svg)](https://github.com/the-shop/mitnc/blob/v1.1/LICENSE)

本项目采用 **MIT + No Capture License（MITNC-1.1）**，属于 source-available（非 OSI 开源）许可证。完整条款见 [LICENSE](LICENSE)。
