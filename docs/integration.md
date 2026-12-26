# 如何使用与接入

matrix-team-chat 是嵌入产品的通信 SDK，当前附带本地 CLI 和一个真实 Agent 宿主示例。

已有本机配置可运行 `pnpm web`，直接在[网页演示](web-demo.md)中发送消息、选择原文并查看助手回复。它复用下述 SDK 和宿主，凭据由本机服务端持有。

## 本机建房和成员邀请

本机初始化脚本和 [Synapse 示例配置](../synapse/homeserver.example.yaml) 为建房、邀请和本地入群分别配置了 24 次突发额度，每秒恢复 1 次。一次邀请 20 位成员或同一成员连续加入侧聊时仍有余量。已有部署需将示例中的 `rc_room_creation`、`rc_invites`、`rc_joins.local` 和 `rc_joins_per_room` 合并到原配置，再重启 Synapse。保留原数据库、身份、签名密钥和其他频率设置。

宿主建房或邀请遇到 429 时，客户端可读取 `HostClientError.retryAfterSeconds`。若 `membershipPending` 为真，房间已经确认存在，成员尚未全部加入。等待后沿用首次提交的 `transactionId` 和原参数重试，宿主会找到原房间并跳过已加入的成员。单独邀请时重试原邀请即可。

## 职责与数据归属

```mermaid
flowchart LR
  Person[人或第三方应用] --> Chat[聊天室 SDK]
  Host[外部 Agent 宿主] --> Chat
  Chat --> Synapse[Synapse]
  Synapse --> DB[PostgreSQL]
  Host --> Network[Cindy Agent-Net]
  Network --> Agent[原生 Agent Harness]
```

| 部分 | 负责什么 | 数据放哪里 |
| --- | --- | --- |
| 聊天 SDK | 房间、成员、收发消息、回复、历史和同步 | 通信事实保存在 Synapse 的 PostgreSQL 中 |
| CLI | 用本地身份调用同一套 SDK 函数 | 会话、房间引用及同步游标在 `.local/`，不另建消息库 |
| Agent 宿主 | 决定接受谁的请求、是否运行、如何收取结果并回复 | 示例将请求与原运行的对应关系放在 `.local/agent-host/` |
| 执行宿主与设备 | 连接设备、运行原生 Harness、查询执行状态 | 原执行记录与结果由设备持有；回执用于查询原请求 |

聊天身份用于给消息署名。Agent 的模型、工具与执行进程由宿主和设备管理。收到消息或被 @ 不会自动授予执行权限。

## 本机完整流程

请先启动 PostgreSQL、Synapse 和 `pnpm host`，在工作台登记设备并确认所需 CLI 可用。密钥和设备配置保存在私有目录中。

在项目目录发送消息：

```sh
pnpm chat send --text '请简要说明聊天室和 Agent 宿主各自的职责。'
```

复制输出的 `eventId`，显式交给宿主：

```sh
pnpm agent --event '$原消息ID'
```

宿主核对发送者与房间，先保存原请求和连接身份，再派发任务。网页和 CLI 共用执行宿主。执行中途失联时，使用原回执查询结果，避免再次派发。只有取得可确认的最终文本，才以相应聊天身份回复原消息。

```sh
pnpm chat history --limit 20
pnpm agent --event '$原消息ID' --status
```

`--status` 只查原运行。重复执行原来的 `agent --event` 会返回既有回复，或继续查询原回执；不会因为结果未知就再发起一次模型任务。回复发送中断时，示例复用已保存的结果和同一事务 ID。

### 聊天中的原生会话复用

使用 `chatHistoryMode` 与 `sessionScopeVersion` 的聊天按成员、房间、讨论串、执行连接、设备、Provider 和授权范围查找原生会话。模型、推理等级和助手设定随每轮请求传入。修改这三项后，宿主优先续接同一会话。执行权限、原生记忆策略、服务档位等仍参与隔离。调用方调整可见成员、资料或工具授权时，必须同步更新 `sessionScopeVersion`。

原生会话复用需要同时核对工作区连接、设备身份和原请求范围。设备重新登记后不会沿用旧身份。历史分支分别保留，未知结果不自动重放。

调用方自行管理长期记忆时，可为新 Codex 请求传入 `context.config.nativeMemory: "disabled"`。缺省沿用原生记忆设置，其他 Provider 不接受该 Codex 选项。不支持该选项的执行工具会显式拒绝。

持续观察房间：

```sh
pnpm chat sync
```

Ctrl+C 停止。重新启动时接着保存的位置补收；首次使用该同步身份返回最近消息快照，宿主应区分快照与新请求。

## 使用桌面端管理执行设备

在 hutianOS 的「设置 → 远程连接」选择本机工作目录并申请接入。核对申请设备的编号后批准。所有者可以撤销访问，设备端可随时停止空闲后台。跨电脑使用时先连接同一工作台。旧设备需要重新登记，设备名称不能替代授权。

执行宿主通过 Cindy Agent-Net 维护一份设备目录。本机工作台通过私有套接字管理接入。默认中继只监听回环地址 3358。工作区网络身份保存在 `.local/agent-host/agent-net/`，不要分发此目录或把邀请写入日志。进程重启后，未批准的邀请需要重新生成。

消息只带附件引用。输入和成果按 1 MiB 分块传输，收件方检查来源、长度、顺序和摘要。初次获取和手动补取都只交付最终回复中明确引用的文件，或 DSH 在原任务中约定的交付文件。暂时断线可在原消息上补取，已经校验的完整文件会复用，部分传输的单个文件重新开始。工作区校验全部文件并保存清单后才确认接收。设备空间不足时可回收内部缓存的已确认副本，用户工作目录保留原文件。

## 给其他应用接入

构建并本地打包后，应用安装该 SDK，即可导入 `createMatrixClient`、`provisionIdentity`、`ensureRoom`、`inviteMember`、`joinRoom`、`sendMessage`、`readHistory`、`syncRoom`。
应用传入自己的已认证 Matrix 客户端即可使用通信能力。调用 Agent 时由宿主管理授权和执行。

独立安装会通过 Application Service 自动创建无密码身份，可信宿主也可使用 `provisionIdentity` 映射自己的用户 / Agent，取得各身份自己的会话；见 [SDK 身份接入](sdk.md#身份)。CLI 的 `--profile` 支持独立会话，网页可通过私有助手列表接入，见[接入更多助手](web-demo.md#接入更多助手)。应用服务总密钥不分发给客户端。

## 在新环境配置执行宿主

1. 在相邻的 `../os/device` 安装锁定依赖并构建，按 [README](../README.md) 启动聊天宿主。
2. 将 `examples/execution-host.env.example` 复制到私有的 `.local/agent-host.env`，配置完整的 `HOST_ALLOWED_SENDER`。用工作台已批准的设备编号填写 `DEVICE_NODE_ID`，再选择 `DEVICE_PROVIDER` 和 `DEVICE_MODEL`。来自工作台的请求可带有成员的独立执行快照。
3. 在 `.local/agents.json` 对应助手条目设置 `"hostConfigFile": ".local/agent-host.env"`，确认该助手自己的 Matrix 会话可用。
4. 手动指定消息运行。非交互请求不会自动同意原生工具的审批。任务提示词不能代替权限隔离。

示例保留宿主的操作回执，用于阻止重复执行和恢复回复；它不是项目管理或通用 Agent 调度平台。处理后保存进度前崩溃可能重投，业务宿主仍需按事件 ID 幂等处理。

## 当前范围

当前面向同一创建者的本地工作台。执行宿主、设备及私有配置由创建者管理。跨设备连接不会改变 Matrix 的房间权限和历史可见性。

## 关联房间

本机宿主的 `POST /api/rooms` 接受可选的 `parentRoomId`。创建时校验当前用户能访问来源房间、所选助手已加入且来源是顶层房间。关联记录保存在新房间的创建事件中，目录和房间详情均可读取。重试沿用原 `transactionId`。

关联房间拥有独立的成员、权限、历史与执行会话。关联本身不授予来源房间的读取权限，也不会自动复制历史。对同一条消息的讨论继续由 `threadRootId` 指定。
