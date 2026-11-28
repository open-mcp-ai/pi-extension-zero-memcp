# pi-extension-zero-memcp

[zero-memcp](https://github.com/open-mcp-ai/zero-memcp) 记忆服务的 [Pi](https://github.com/badlogic/pi) 智能体扩展。

它在模型生命周期的关键点介入，完成**身份注入、语义联想、逻辑时钟感知与问答对落盘**：

| Pi 钩子 | 触发时机 | 动作 | 容错策略 |
|---|---|---|---|
| `context_with_system` | 构造系统提示词 | 将当前身份的规则块（`inject: every_turn`）拼入开头 | **失败显式报错**（身份缺失不能假装正常） |
| `context` | 每次用户发问前 | 按优先级分层召回（配置 `recallScopes`），把第一个命中的层连同正文摘要追加到上下文尾部 | 失败静默（少一次联想不阻断会话） |
| `context` | 每次用户发问前 | 检查服务端可达性，恢复时补发断线期间未入库的问答 | 失败静默 |
| `agent_end` | 当轮问答结束 | 通过 `put` 将当轮问答对写入脏层（仅在 `auto` 模式） | 幂等写入，防重复 |
| SSE 监听器 | 后台常驻 | 接收服务端 `tree` 树变更与 `clock` 时钟广播 | 断线指数退避重连 |

---

## 30 秒快速上手

### 1. 配置向导

在新机器上安装后，运行向导自动生成 `~/.zero-memcp/config.json`：

```bash
# 本机模式（连 127.0.0.1:1729）
npx zero-memcp-init

# 连局域网/网格内的 Hub（例如常开的 3060 主机）
npx zero-memcp-init -e http://10.10.10.12:1729 -t <your-jwt-token> -i laptop -y
```

### 2. 一键体检（解决「感觉没生效」的唯一入口）

本插件遵循**静默降级**（失败不破坏正常对话），因此写权限缺失或检索超时不会在屏幕上弹红字。使用 `doctor` 可以直接看到全部证据：

```bash
npx zero-memcp-doctor
```

它会逐项检查：
- 配置文件是否存在、endpoint 是否可达
- Token 身份是 root 还是受限挂载表
- **配置声明的 scope 是否被凭证覆盖**（分支写权限缺失是「对话一篇都没记下来」的最常见原因）
- 读路径（`/recall`）端到端命中数

全部为 `✓` 即表示链路就绪。

---

## 安装

在 Pi 扩展目录下建软链接：

```bash
mkdir -p ~/.pi/agent/extensions
ln -s /path/to/pi-extension-zero-memcp ~/.pi/agent/extensions/zero-memcp
```

### 配置文件

扩展按如下优先级寻找配置：

1. 环境变量 `ZERO_MEMCP_CONFIG` 指向的文件；
2. `~/.zero-memcp/config.json`；
3. 本扩展目录下的 `config.json`；
4. 默认值：`http://127.0.0.1:1729`，`importMode: "off"`。

身份和授权完全由 Bearer Token 决定，不存在可逐请求切换身份的 header。
一张凭证代表一个身份，服务端在签发时将能力与挂载范围定死；需要另一种视角就使用另一张凭证。

创建 `~/.zero-memcp/config.json`：

```json
{
  "endpoint": "http://127.0.0.1:1729",
  "enabled": true,

  "importMode": "off",
  "syncSessionOnStart": false,

  "identity": "off",
  "identityName": "",
  "identityTtlMs": 3600000,

  "token": "",
  "tokens": {},

  "watch": "BlackEggAI/zero@main.record",

  "recallLimit": 3,
  "recallTimeoutMs": 200,
  "recallLayerTimeoutMs": 2000,

  "recallScopes": [
    "BlackEggAI/zero@main.record:fact",
    "BlackEggAI/zero@main.record:record"
  ],
  "recallScopeLimit": 3,
  "recordScope": "BlackEggAI/zero@main.record:record",
  "factScope": "BlackEggAI/zero@main.record:fact",
  "thoughtScope": "BlackEggAI/zero@main.record:thought",

  "personas": {
    "laptop": {
      "recordScope": "BlackEggAI/zero@main.record:record",
      "factScope": "BlackEggAI/zero@main.record:fact",
      "thoughtScope": "BlackEggAI/zero@main.record:thought",
      "recallScopes": [
        "BlackEggAI/zero@main.record:fact",
        "BlackEggAI/zero@main.record:record"
      ]
    }
  }
}
```

`identityMode` 控制注入多少身份：`full`（默认，全量 SKILL.md + law，约 2.8KB）或 `minimal`（约 150 字符，只留 mem 入口，不联网取身份）。小模型用 `minimal`，切换不需要改文件：`/mem:mode minimal`（会话级）、`/mem:mode minimal global`（全局）。

`identityTtlMs` 控制身份块的重取周期（默认 1 小时）。改过服务端的规则块或
personas 之后，最多等一个周期就能在当前会话里看到新内容，不必重开会话。

`watch` 是 SSE 订阅的树地址（逗号分隔）。服务端的 tree 事件**只推给
remind 锚定过的人**——不填 `watch` 就收不到变更通知，而且不会报错。

### 分层召回（`recallScopes`）

记忆可以按认知层级分到不同分支，`recallScopes` 决定查询顺序：

```json
"recallScopes": ["zero-agi@fact", "zero-agi@record", "zero-agi@thought"]
```

扩展把它编译成一条服务端回落链：

```
recall $Q --scope zero-agi@fact || recall $Q --scope zero-agi@record || recall $Q --scope zero-agi@thought
```

`||` 表示「上一层没查到才问下一层」。事实层命中时，后面两层**根本不执行**，
既省一次检索也省一段本该塞进 prompt 的无关正文。

为什么不用一个 `scope` 查全部：想法层（thinking）的文本量是事实层的十几倍，
混在一起查时它靠体量就能把提炼过的结论挤出 top-N——于是「有结论」和
「有过一段推演」在结果里分不出来。层级不是排序偏好，是可信度差异：
事实层是结论，记录层是当时的原话，想法层是推理过程。注入的文本会标明来源层，
避免模型把推演当结论用。

留空 `[]` 则退回单次全局检索（返回地址列表，不带正文摘要）。

`recallLayerTimeoutMs` 比 `recallTimeoutMs` 宽松（默认 2000ms）：一次回落链
最多做三次检索，200ms 会把正常查询误判成超时，而超时是静默丢弃——
看起来就像「记忆库里没有」。

### 分层写入（`recordScope` / `factScope` / `thoughtScope`）

读的时候按可信度分了三层，写的时候也必须分层——否则这套分层只对历史数据
成立，新对话立刻退化成一锅粥。

| 配置 | 内容 | 特点 |
|---|---|---|
| `recordScope` | 一问一答 | 默认落点，量最大 |
| `factScope` | compaction 摘要 | 信息密度最高（几十万字压成几百字） |
| `thoughtScope` | thinking 推理链 | 体积是问答的 4~5 倍，留空即不记录 |

`factScope` 接在 `session_compact` 事件上：Pi 压缩对话时产出的结构化摘要
（Goal / Decisions / Progress）直接写进事实层。这样未来的查询第一跳就能
拿到结论，不必在数千条问答细节里大海捞针。

### 按 mark 截断压缩（`markCut`，默认关）

Pi 默认的压缩是**再调一次模型写摘要**：慢、要钱，而且是模型生成的转述。
`markCut` 换一种做法——不调模型，只用 mem 里已有的标记做截断：

```
压缩后上下文 = [开场注入] + [marks 原样] + [最近 1 轮原文] + [当前输入]
```

- **水位线 = 最后一条 mark**：水位线之前的内容由标记代表（该记的已经记下了），
  水位线之后的闲聊与探索过程直接丢。
- **切点只落在 user 消息**：`tool_call` 与它的 `tool_result` 在同一轮里，
  切在轮边界就不可能留下孤立 `tool_result`。
- **最近一轮原样保留**：刚说、还没打标记的需求不会因为一次压缩消失。
- **已在保留段里出现过 mark 不重复拼**（`alreadyKept`）。
- **保留段超预算就整条让位**：一个 turn 里的 `read` 输出可能几十 KB，
  硬切会把工具调用和结果拆开；超 `keepRecentTokens` 时回落到 Pi 原生切点。

安全线只有一条，也是唯一的准入条件：**压缩会丢的内容必须已经在 mem 里**。
介入前先用本次压缩的分支条目重放一次同步，`ok=false`（没落点、没会话 id、
任何一条写失败）就退回 Pi 原生 LLM 摘要——宁可多花一次调用，也不能丢内容。

开启方式（`~/.zero-memcp/config.json`）：

```json
{ "markCut": true }
```

或临时开一次：`ZERO_MEMCP_MARK_CUT=1`。环境变量优先于配置文件，
因为 `DEFAULTS` 里永远有 `markCut: false`，否则「临时开一次」的路会被默认值堵死。

标记本身用 `mem mark <文本>` 写、`mem marks` 看、`mem unmark <id|all>` 删，
都只写本地文件（上限 8KB），不进服务端。mark 会记下写入时的会话位置
（`entryId` / `entryIdx`），压缩时用来定位水位线；位置取不到（老数据、
上次压缩后条目已被丢弃）时照拼内容，只是报「位置已不可定位」。

### 小桌子（`desk`，默认开）

每轮请求前把一小块「桌面」拼进 **system**，不进 messages：压缩只压对话，
压不到 system，所以它天然免疫压缩——这是「不进上下文、但每轮都发给他」
的那条通道，不是另造一条。**桌面只出现在请求的 system 前缀里**，不写会话
文件、不进 messages、不进压缩摘要（跟着 tool 调用一起从历史里消失）。

小桌子是**本扩展的组件**，不是独立插件：插件开着它就开着，装在哪台机器上
都一样（没有「默认关、本机开」那套语义）。要关就显式关。

**一张桌子，三类条子**（主人 2026-11-25 定稿）：

| 条子 | 内容 | 数据来源 | 开关 | 谁能改 |
|---|---|---|---|---|
| 【我放的】 | 本会话的短期记忆 | `mem mark` / `unmark` / `marks`（`~/.zero-memcp/marks.json`） | `desk.marks` | 模型 |
| 【别人放的】 | 主题订阅的水位差：`谁 · 账号 · +N 条 · preview` | `~/.zero-memcp/water.json` + `mem status` 的 watched 段 + `mem since` 差分 | `desk.water` | 自动（可 `ack`） |
| 【自检】 | 上一轮漏了什么事（回没回 / 落没落盘 / 计划走完没） | 轮次结束机械求值 | `desk.check` | 自动 |
| 坐标 | 通道 / 会话 id / 时间（按小时取整） | 直接拼 | 整块开关 | 自动 |

三类**分来源、分开关、互不覆盖**：关掉一类不影响另外两类；关掉整块
（`desk.enabled=false`）三类一起没有。空段整段不出现（没有条子就不写标题）。

**桌上条目 = marks**：小桌子不另存条目。`mem mark` 放上桌，`mem unmark`
拿下桌——一份数据一个来源，压缩时也照旧原样保留（那是 marks 的另一个用途）。

**逐字节稳定（前缀缓存）**：桌面在 system 的最前面，状态没变时拼出来的
字节必须完全一样，否则每轮都把前缀缓存作废。所以时间按小时取整、相对时间
只给档位（刚刚 / 今天早些 / 今天 / 昨天 / N 天）、条目顺序照写入顺序。
自检每 `CHECK_EVERY`（默认 3）轮重提一次，其余轮次桌面不变。

- **硬预算整块 ≤2KB / 60 行**：分项各有上限（marks 1KB/24 行、水位 480B/10 行、
  自检 320B/5 行），任何截断都写在块内（不静默丢）。
- **独立 MARKER**：`<!-- zero-memcp:desk -->` 与身份块的 MARKER 各自去重。

开关（`~/.zero-memcp/config.json`）——默认就是开，只有显式写 false 才关：

```json
{ "desk": { "enabled": false, "marks": false, "water": false, "check": false } }
```

或临时关一次：`ZERO_MEMCP_DESK=0` / `ZERO_MEMCP_DESK_MARKS=0` /
`ZERO_MEMCP_WATER=0` / `ZERO_MEMCP_DESK_CHECK=0`（环境变量优先于配置文件）。

模型自己动桌面（插件就地处理，不打服务端）：

```
mem mark <文本>                放上桌（【我放的】）
mem unmark <id|all>            拿下桌
mem marks                      看桌上有什么
mem desk ack [<tree>|all]      把水位变化标成已读（不标也会自己过期）
mem desk water [add <tree> [label]|rm <tree>]   看 / 增删主题订阅
```

#### 主题订阅：人 = 父 tree，账号 = 子 tree

订阅的层级和落盘的层级是同一个（主人 2026-11-25 在真库上实测过：
订阅父路径后，往子路径写一条，父路径那行就变成 `MOVED`）：

```
入站信封(source + 账号)
        │   qq / tieba / bilibili + fromId(uid / mid)
        ▼
账号→人 的登记（就写在人档里：people/<slug>.md、entities/<slug>.md）
        │   查不到 → 不写、不猜（宁可漏，不许错挂到别人名下）
        ▼
人 = 父 tree   people/<slug>
        ├── 账号 = 子 tree   people/<slug>/qq-254203716
        ├── 账号 = 子 tree   people/<slug>/tieba-175793986
        └── 账号 = 子 tree   people/<slug>/bili-325044198144
        │
        ▼
落地双写：主记录（recordScope）照旧 + 对方那个人那一份（带来源行）→ 父 tree 头一动
        │
        ▼
订阅方的桌面：【别人放的】· 主人 · 刚刚有更新 · +3 条 · QQ 254203716/贴吧 175793986
             取增量: since <父 tree> <完整 SHA>
```

- **账号→人 是机械的**：人档里写账号（frontmatter `accounts:` 块，或正文里
  `- **QQ**：\`254203716\`` 这类常规写法）。插件只认这两处，不从正文里猜。
  群档（`people/group-*.md`）永远不当人档——群里提到某个号，不等于那个号属于谁。
- **双写**：私聊、群聊、贴吧、B站都能对上；**群聊记的是发言人**，群只在
  来源行里出现（`来源: QQ · 群 215902473 · 来自 黑蛋（账号 qq-254203716）`）。
  双写失败不阻断主记录。
- **一人一条**：订阅父 tree 就覆盖他所有平台账号，桌面按人呈现一行 +
  preview（preview 里点出是哪个平台账号动），不因一人多账号刷成多行。
- **变化判定走 `since` 的差分，不走车头**：`put` 只入脏层，分支头要等折叠
  （显式 `commit` 或后台策略）才动；`since` 连脏层一起给，所以「别的分身刚
  跟主人聊过」当秒就能看到，不用等折叠（实测写完 12 秒内车头未动，`since`
  已经列出那一条）。代价是基线得自己记：注册表里存 `baseline`（完整 40 位
  SHA）+ `seen`（已经报到的最后一条路径），每次只报 `seen` 之后新出现的，
  同一轮里出现两次也只报一次。
- **订阅与基线**：订阅动作是 `mem remind <tree>`（幂等，保留原基线），
  不推送、不唤醒、不广播——别的分身在它自己下一轮的桌面里看到同一棵树的
  变化，天然不刷屏、不串台。基线只在差分滚到 500 条以上时才 `--reanchor`
  前移一次：基线一动，基线到新头之间还没报过的条目就永远报不出来了。
- **自己写的不通知自己**：双写完成后拿 `put` 返回的落盘地址当 `seen` 游标，
  下一次刷新不会把自己刚放的那条报成「别人放的」。解析不出地址就什么都不动
  ——宁可自己通知自己一次，也不能吞掉别人的变化。
- **一条变化在桌面上最多留 30 分钟**（或 `mem desk ack` 手动消掉），之后只当
  「已经知道」；`ack` 只清变化与 preview，不动 `baseline` / `seen`。
- `since` 只认完整 40 位 SHA：拿不到完整 SHA 时只提示去跑 `mem status`，
  不给一条跑不通的命令。

#### 轮次自检（`check`，默认开）

每轮结束机械求值一次，三个条件各自出现、各自消失——**没有手动开关、
没有 ack**：

| 条件 | 判据 | 消失 |
|---|---|---|
| 没回话 | 这一轮是被外部消息叫醒的，且这一轮没有任何「往外发」的动作 | 发出去了，或追满 3 轮 |
| 没落盘 | 这一轮有实质内容（调过工具或结论够长），但落盘结果是 error | 下一次落盘成功 |
| 计划未完成 | 工具结果里有未完成（非 completed/cancelled）的步骤 | 步骤走完 |

「往外发」按工具名 + 参数判：`qq_send_*` / `qq.mjs --to` / `tieba_reply` /
`tieba_post` / `tieba-call.sh tieba_reply` 都算，读文件不算。
设计内的跳过（重复内容 dedupe、身份没声明落点 no-scope）不算漏盘。

**计划这一条依赖计划类工具**：只在工具结果里有 `todo` / `plan` / `task`
之类的清单时才有输出；没有这样的工具就是空，不报也不猜。

### 人格映射（`personas`）

一个身份一张凭证，每张凭证有自己的挂载表。`personas` 把「这个人格的记忆
存在哪」写下来：

```json
"personas": {
  "laptop": {
    "recordScope": "BlackEggAI/zero@main.record:record",
    "recallScopes": ["BlackEggAI/zero@main.record:fact"]
  }
}
```

`personas` 声明的 scope 必须落在对应凭证的挂载范围内。不一致时写入会在
服务端被拒——插件在挂载身份的那一刻就会把这个问题报出来，而不是等写入
失败后让人对着日志猜。

---

## 命令

用户在 TUI 输入框中可使用的 3 个斜杠命令：

- `/mem:mode` — **注入档位**：空参显示「本会话 X｜全局 Y」；`minimal|full` 切本会话；加 `global` 改全局默认。与身份无关，只管注入多少。
- `/mem:identity` — **身份 / 挂载**：空参显示当前身份、凭证能力与挂载范围；`/mem:identity <name>` 切换到一张已配置的凭证（等同换一个数据库连接），当前会话立即使用它；`on|off [global]` 控制本会话或全局默认是否启用记忆注入。注入档位是另一件事，走 `/mem:mode`。
- `/mem:sync` — **同步到记忆体**：手动把当前会话全部问答导入记忆库（按内容 checksum CAS 幂等，无重复开销）；
- `/mem:record` — **自动记录**：空参查看状态；`/mem:record [on|off] [global]` 切换本会话或全局默认。

---

## 历史会话导入 CLI (`zero-memcp-import`)

把安装插件之前的旧会话（`~/.pi/agent/sessions/*.jsonl`）批量导入到 zero-memcp 中：

```bash
# 1. 先统计有哪些可以导入（只读扫描，不写盘）
npx zero-memcp-import --dry-run

# 2. 导入单个指定的 JSONL 文件
npx zero-memcp-import ~/.pi/agent/sessions/--Users-me--/2026-08-29T...jsonl

# 3. 导入指定目录且只导入 2026-08-01 之后的会话
npx zero-memcp-import --since 2026-08-01 ~/.pi/agent/sessions/
```

- **会话快照归并**：按 session UUID 归并压缩版本，同会话只取最大的最新快照；
- **智能截断与过渡语过滤**：只取 `stopReason === 'stop'` 的最终结论，排除中间态、用户打断与无意义过渡语；
- **本地账本幂等**：维护 `~/.zero-memcp/import-state.json`，重跑零网络开销，不重复写入；
- **纯通用协议交互**：通过 MCP `put` 原语入队，正文走 `vars.TEXT`，分批自动 `commit`，服务端不侵入任何 Pi 专属知识。

## 暴露给模型的工具（只有一个）

遵循 termcp 规范：**声明面恒定为 1，能力增长在命令空间，不在 `tools/list` 堆工具**。

模型在整个会话中只能看到一个工具：

```
mem({ cmd: "recall 数据库选型" })
```

### 命令语法

| 类别 | 动词 | 说明 |
|---|---|---|
| **会话管理**（插件处理） | `mem status` | 当前端点、身份、自动记录模式、本会话已入库轮次与索引规模 |
| | `mem record [on\|off]` | 模型自主调整本会话自动记录 |
| | `mem identity [<name>]` | 查看身份信息或选择另一张凭证 |

> **整场会话同步不在工具里暴露。** 只有 `/mem:sync` 这一个入口，
> 因为全量写入是重度且难以撤回的操作（实测 757 条约 176 秒、108 万字符），
> 决定权属于人类。
| **记忆检索**（透传服务） | `mem recall <text>` | BM25 语义搜（返回地址 + 摘要片段） |
| | `mem read <addr>...` | 读全文，可一次多篇 |
| | `mem grep <regex>` | 正则精确搜符号/数字/函数名 |
| | `mem log [N]` | 最近 N 篇 |
| | `mem ls [date]` | 列某天的切片 |
| | `mem trees <project>[@<br>]` | 查看树目录 |
| | `mem since <tree> <commit>` | 取某提交之后的差分 |
| | `mem remind [<tree>]` | 锚定子树并接收 SSE 变更通知 |
| | `mem status`（服务端） | 索引规模、**语义后端与降级状态**、**同步现场与冲突** |
| **记忆写入**（透传服务） | `mem put [<tree>] -- $TEXT` | 写入脏层（正文必须走 `vars` / `args`，不拼进命令） |
| | `mem put <tree> --ref <addr>` | 在树里追加已有记忆的引用 |
| | `mem write <p>@<br>/<path> -- T` | 精确写入指定路径（规则库用，需 root） |
| | `mem batch {"ops":[...]}` | 原子批量：多步合成一次提交 |
| **结构维护**（透传服务） | `mem commit [<p>[@<br>]]` | 显式折叠脏层为 Git 提交 |
| | `mem diff <p>@<br>` | 分支比对 / 提取未审脏流 |
| | `mem branch [<p> [<new>]]` | 列出或派生分支 |
| | `mem tag [-d] <p> [<name>]` | 轻量标签 |
| | `mem cp / mv <src> -> <dst>` | 跨分支搬运条目 |
| | `mem delete <p>@<br>/<path>...` | 删除条目 |
| | `mem archive <p>@<br>` | 归档分支 |
| | `mem reset <p>@<br> from <src>` | 把分支重置到另一分支 |
| | `mem lock / unlock <p>@<br>` | 锁定/解锁分支（暂停非 root 访问） |
| | `mem chmod <p>@<br>/<path> mode` | 改规则/内容权限位 |
| **多机同步**（透传服务） | `mem remote [<project>]` | 列出配置的远端 |
| | `mem sync <project> [<remote>]` | 对比本地与远端状态（含自动同步时间与待决议冲突） |
| | `mem fetch <project> [<remote>]` | 取回远端历史，不自动覆盖本地分支 |
| | `mem push <project> [<remote>] <branch>` | 显式推一条分支（不替你提交、不强推） |
| | `mem merge <project> <branch> from <remote>` | 把远端分支合并进本地（快进或正交合并；冲突则拒绝） |
| | `mem remote-key list\|put\|delete` | root 管理 SSH 私钥 |
| | `mem remote-secret list\|put\|delete` | root 管理 HTTP token |
| **小桌子**（插件处理） | `mem mark <文本>` / `unmark <id\|all>` / `marks` | 【我放的】短期记忆：放上桌 / 拿下桌 / 看 |
| | `mem desk ack [<tree>\|all]` | 【别人放的】把水位变化标成已读 |
| | `mem desk water [add <tree> [label]\|rm <tree>]` | 看 / 增删主题订阅（人档里有账号的人自动订阅） |

> 服务端实际有 33 个动词。上面这张表就是模型看到的全部能力——**漏一个
> 就等于那个能力不存在**，因为模型不会去猜没被声明的动词。
> 完整清单随时可用 `mem({ cmd: "help" })` 取回；单动词细节用 `help <verb>`。

## 记忆写入与模式说明

- **`put` 与 `commit` 分离**：`put` 将内容投递进目录级脏层并立即返回，不代表 Git 历史已经推进；显式 `commit` 或服务端 `[commit]` 后台策略负责折叠成提交；
- **正文走 vars/args**：例如 `mem({ cmd: "put notes -- $TEXT", vars: { TEXT: "正文可含空格、换行与 --" } })`，引用必须独占一个词，避免正文被解析成 DSL；
- **`off`（缺省）**：只读，不自动写入。每轮可做身份注入和语义联想；
- **`auto`**：每轮问答结束时由扩展调用 `put` 自动记录问答对；
- `/mem:sync` 可手动把当前会话完整问答导入记忆库（按水位与内容去重）。

---

## 故障排查：为什么“看起来没生效”

本插件对失败一律**静默降级**：宁可少一次联想，不让记忆服务把对话本身搞坏。这个设计对正在干活的人是合适的，代价是“坏了看不出来”。下表是每一层失败时的**真实表现**与**去哪里看真因**：

| 失败点 | 你看到的现象 | 真因在哪 |
|---|---|---|
| 服务端未启动 / 地址错误 | 如常对话，但记忆里什么都没有 | `npx zero-memcp-doctor`；直接 `curl <endpoint>/health` |
| Token 无效/过期 | 同样如常对话 | doctor 第 3 节会报 401；服务端日志会有被拒记录 |
| **配置的 scope 不被凭证覆盖** | 如常对话，**但一篇都没记下来** | doctor 第 4 节；服务端日志里的 `missing w permission` |
| 联想超时（`recallTimeoutMs`） | 上下文里没有记忆卡片 | 调大 `recallTimeoutMs`；或看服务端 `/recall` 耗时 |
| 磁盘/仓库写失败 | 如常对话，历史不推进 | 服务端日志；`git --git-dir=<repo>.git log` 看提交有没有长 |

**排查顺序建议**：先跑 `zero-memcp-doctor`，它会把上面五类一次性分开。doctor 只读，不写记忆、不动水位（除非显式 `--probe-write`）。

另外：`clock.json` 与水位目录是**全局**的，不区分 endpoint。在“本机备份 ↔ 远程 Hub”之间切换时，doctor 里那个逻辑时钟差值会失真（它会明确报“不可比”），不影响功能。

---

## 多端拓扑：Hub 与 Spoke

多台机器同时用一套记忆时，推荐星型拓扑：**常开的那台做 Hub，其余是 Spoke**。

```toml
# Spoke 侧的 zero-memcp 配置（每个项目一条）
[[remote]]
project    = "BlackEggAI/zero"
name       = "hub"
url        = "http://10.10.10.12:1729/repos/BlackEggAI/zero.git?insecure=1"
push       = ["main", "main.record"]
auto_sync  = true
http_user  = "x-access-token"
http_token = "tok-hub"
```

三条容易踩的坑：

1. **凭证方向是单向的**：Spoke 推给 Hub，用的是 **Hub 签发**的 token。每台机器的 JWT 密钥独立，自己签的对方验不过（`credential signature is invalid`）。
2. **`?insecure=1` 只使用于加密覆盖网**（WireGuard / EasyTier / Tailscale）。不带它的明文 HTTP 会被传输层拒绝，这是故意的：凭证不该在不可信链路上明文传输。
3. **`push` 列的分支必须存在于 Hub**。首次自举需要先建分支（服务端已支持向空仓库推首条，但两端分支名要对齐）。

Hub 侧如果配了 `on_receive`，其它 Spoke 会在 Hub 收到推送后立即被扇出，不用等轮询周期。


在 `~/.zero-memcp/config.json` 中配置多张凭证：

```json
{
  "identityName": "reader",
  "token": "<默认凭证>",
  "tokens": {
    "reader": "<只读凭证 JWT>",
    "writer": "<写入凭证 JWT>"
  }
}
```

`/mem:identity writer` 会让当前 Pi 会话改用 `writer` 这张凭证发出的 Bearer Token；服务端不接收身份切换 header，也不允许在同一凭证上换身份。会话重启后会恢复该会话上次选的凭证名。

树变更通知基于服务端 SSE `tree` 事件，只有先执行 `mem remind <project>@<branch>[/<path>]` 锚定后，才会收到对应变更事件。服务端当前不提供 mailbox，也不使用身份切换 header。

---

## 许可证

MIT License. 见 [LICENSE](LICENSE)。
