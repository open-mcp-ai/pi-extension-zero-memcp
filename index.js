// zero-memcp 的 pi 扩展。
//
// 它在一轮模型请求的路径上做两件事：
//
//   context_with_system → 把身份块拼进系统消息的开头（会话开头 / 压缩后的开头）
//   context             → 每轮取 2-3 个记忆地址卡片，追加到消息尾部
//
// 两件事的成本差三个数量级，所以失败策略也不同：
//   身份注入失败 = 我不是我了，应该响亮地报错
//   联想失败     = 本轮少一条提示，静默跳过
//
// 这个插件**不写记忆**。写入由模型自己调 MCP 工具完成——
// 判断标准属于身份，不属于基础设施。
//
// 子代理不注入。
// 它们是被派去干一件具体活的工人，交接的是【问题 + 已探明的边界】，
// 不是我的身份。给它们越多我的上下文，它越像我，越只能走到我走过的地方
// （这是 me/skills/01-me 里"生"那一条）。而且子代理并行跑，每个都注入
// 2247 字身份块，就是 N 份重复的 prompt cache 写入。
//
// 判断依据：子代理会话的 sessionDir 落在 subagent-sessions / ephemeral-sessions
// 下（见 pi-web-ui 的 spawnSubagentConversation），主会话不会。
//
// 为什么不用 before_agent_start 的 sections：
//   pi-web-ui 的主会话 handler 是链上最后一个，它用 prompt-composer 把
//   {{token}} 重新渲染一遍，只认 PROMPT_TOKENS 里那 11 个名字。
//   往里塞自定义 section 会被整个丢掉——不报错，只是没有。
//
// 为什么不用 context：
//   它只看到非 system 消息，而且 Pi 在 handler 之后会 restoreSystemMessages，
//   把系统消息还原回去。注入的对话消息会被挪到后面，不在"开头"。
//
// 为什么是 context_with_system：
//   它拿到完整转录（含 system），返回什么就用什么。系统消息保持在 index 0，
//   把身份块拼在它的开头，就是"会话开头 / 压缩后的开头"这个位置。
import { readFile, writeFile, mkdir } from 'node:fs/promises'
import { appendFileSync, readFileSync, writeFileSync, mkdirSync, statSync, unlinkSync, renameSync, openSync, existsSync } from 'node:fs'
import { createHash } from 'node:crypto'
import { spawn } from 'node:child_process'
import net from 'node:net'
import { createServer as createHttpServer } from 'node:http'
import { homedir } from 'node:os'
import { join, dirname, resolve as pathResolve } from 'node:path'

/** 插件版本号。由 status 命令报出，排查版本时唯一不需要猜的依据。 */
const VERSION = '0.2.0'

/**
 * 外部消息投递中枢——**进程级**，跨模块实例共享。
 *
 * 为什么必须是 globalThis 而不是模块顶层变量：
 * `/reload` 之后 jiti 用 `moduleCache:false` 重新求值本模块，同一个进程里于是
 * 存在两代模块实例（旧代还活着，它的 HTTP 口还占着 18800）。
 * 旧代 server 的闭包读的是**旧代那份**模块变量，新一代怎么赋值都写不到。
 *
 * 实测（2026-11-16 06:33 `/reload` 后，同一秒两条路）：
 *   socket 注入 → `external flush ok`      （每代重建 listener，通）
 *   HTTP  注入 → `external flush failed: ctx is stale`（闭包属旧代，挂）
 * 差别只在模块实例，不在链路本身。
 *
 * 所以：端口是设施，目标是活的；两边都必须挂在进程上。
 */
const WAKE_HUB_KEY = Symbol.for('zero-memcp.wake-hub')

function wakeHub() {
  const g = globalThis
  if (!g[WAKE_HUB_KEY]) {
    g[WAKE_HUB_KEY] = {
      /** 进程级 HTTP 唤醒口；只开一条。null = 未开启或监听失败。 */
      http: null,
      /** 18800 已被占用、改听 18810 只试一次。 */
      httpFallbackTried: false,
      /** 当前该把消息交给谁——最新一代的 injectExternal。 */
      inject: null,
      /**
       * 上面那个 inject 属于哪个会话。
       *
       * 为什么需要这个字段（2026-11-16）：
       * 以前 session_start 无条件写 `wakeHub().inject = injectExternal`，
       * 于是「谁最后打开谁拿到投递权」。同时开着三个会话时，QQ 消息落在
       * 哪个会话取决于谁刚刚重载过——表现就是「乱投递」。
       * 现在投递权跟记忆唤醒用同一套归属（钉住 > 按开得早的选举），
       * 这里记下属于谁，非归属会话就不抢。
       */
      injectSid: null,
      /** 投递权最近一次被确认活着的时刻，用来判「持有者是不是已经没了」。 */
      injectBeat: 0,
      /** 送不出去的外部消息。跨代共享：换代时积压不能跟着旧代一起死。 */
      backlog: [],
      lastAt: 0,
      timer: null,
      retryDelay: 0,
      /** 去重表也跨代：等过一次的消息换一代不该再送一遍。 */
      seen: new Map(),
    }
  }
  return g[WAKE_HUB_KEY]
}


/**
 * 本机 HTTP 唤醒口（默认开在 127.0.0.1:18810）。
 *
 * 为什么需要第二个入口：gateway 搬到 VPS 以后，它和 pi 不在同一个文件系统，
 * 写不了 /root/.qq-mcp/wake.sock。termcp 的 [[forward]] 可以把 VPS 的
 * 127.0.0.1:18810 直通到容器里的 127.0.0.1:18810 —— 扩展只要在本机开一个
 * HTTP 口，gateway 就能用一条普通的 POST 找到它，不需要任何隧道协议。
 *
 * 报文与 wake.sock 完全一致：JSON 里带 text 就注入。两条路并存，
 * wake.sock 不动（老 gateway / 脚本照旧可用）。
 *
 * 路径收两种：`POST /wake`（扩展自己的名字）和 `POST /notify`（gateway、qq-mcp
 * 这类外部来源的旧名字）。同一个处理函数，不两套报文格式。
 *
 * 开关只有环境变量：
 *   ZERO_WAKE_HTTP_PORT  端口，默认 18800（外部世界认这个门牌）；设为 0 = 不监听。
 *                        18800 被占用时自动退到 18810，并在日志里说清楚。
 *   ZERO_WAKE_HTTP_HOST  绑定地址，默认 127.0.0.1（只允许本机/转发进来）
 *   ZERO_WAKE_TOKEN      设置后要求 Authorization: Bearer <token> 或 X-Wake-Token
 *
 * token 只从环境读，不落文件、不进日志。
 */
export function createWakeHttpServer({ token = '', inject, log = () => {} } = {}) {
  if (typeof inject !== 'function') throw new Error('createWakeHttpServer: inject 必填')
  const authed = (req) => {
    if (!token) return true
    const h = String(req.headers.authorization || '')
    return h === `Bearer ${token}` || req.headers['x-wake-token'] === token
  }
  return createHttpServer(async (req, res) => {
    const reply = (code, body) => {
      res.writeHead(code, { 'content-type': 'application/json; charset=utf-8' })
      res.end(JSON.stringify(body))
    }
    const path = String(req.url || '').split('?')[0]
    if (req.method === 'GET' && path === '/health') {
      return reply(200, { ok: true, via: 'wake-http', auth: token ? 'token' : 'loopback' })
    }
    if (req.method !== 'POST' || (path !== '/wake' && path !== '/notify')) {
      return reply(404, { error: 'POST /wake、POST /notify、GET /health' })
    }
    if (!authed(req)) {
      log('reject unauthorized')
      return reply(401, { error: 'unauthorized' })
    }
    let raw = ''
    for await (const chunk of req) {
      raw += chunk
      if (raw.length > 200_000) return reply(413, { error: 'too large' })
    }
    let p
    try { p = JSON.parse(raw || '{}') } catch { return reply(400, { error: 'body 不是 JSON' }) }
    if (!p || typeof p.text !== 'string' || !p.text.trim()) return reply(400, { error: 'text 为空' })
    const ok = inject(p)
    log(`inject source=${String(p.source || '?')} ok=${ok}`)
    return ok
      ? reply(200, { ok: true, injected: true, source: p.source || 'unknown' })
      : reply(400, { error: 'inject 被拒' })
  })
}


// ── 配置的位置 ────────────────────────────────────────────────
//
// 三层，后找到的盖前面的（低 → 高）：
//   1. ~/.zero-memcp.toml                       全局：凭证、身份、默认落点
//   2. <cwd> 或任一父目录的 .zero-memcp.toml    项目级：覆盖 watch / scope / desk
//   3. ZERO_MEMCP_CONFIG 指向的文件             显式指定，只读它一个，不合并
//
// 为什么不级联每一层目录：只有「全局 + 最近的项目」两层，再多就会变成
// 「这个字段到底是哪份文件说了算」的推理游戏。就近的那份赢。
//
// 为什么是 TOML：这份配置是人和 AI 都要改的东西。JSON 没有注释、每行
// 都要引号和逗号，改一个值手滑就整份读不出来。

/** 从 cwd 向上找第一个项目级 .zero-memcp.toml。 */
export function findProjectToml(cwd = process.cwd()) {
  let dir = pathResolve(cwd)
  for (;;) {
    const p = join(dir, '.zero-memcp.toml')
    if (existsSync(p)) return p
    const parent = dirname(dir)
    if (parent === dir) return ''
    dir = parent
  }
}

/** 按优先级从低到高返回要读的配置文件。 */
export function configCandidates(cwd = process.cwd()) {
  const env = process.env.ZERO_MEMCP_CONFIG
  if (env) return [{ path: env, kind: 'env' }]
  const out = []
  const homeToml = join(homedir(), '.zero-memcp.toml')
  if (existsSync(homeToml)) out.push({ path: homeToml, kind: 'home' })
  const projToml = findProjectToml(cwd)
  if (projToml && projToml !== homeToml) out.push({ path: projToml, kind: 'project' })
  return out
}

/**
 * 最小 TOML 解析器：刚好覆盖这份配置需要的语法。
 *
 * 支持：注释、[table] / [table.sub]、key = value、
 *      "基础字符串"（含 \n \t \" \\ 转义）、'字面量字符串'、
 *      整数 / 浮点 / true / false、数组（可跨行、可尾逗）。
 * 不支持：日期、内联表、[[数组表]]、多行字符串。需要时再加，别一次吞太多。
 */
export function parseTOML(src) {
  const root = {}
  let table = root
  const lines = String(src).split(/\r?\n/)
  let i = 0

  const splitKey = (raw) => {
    const out = []
    let buf = ''
    let quote = ''
    for (const ch of raw) {
      if (quote) {
        if (ch === quote) quote = ''
        else buf += ch
        continue
      }
      if (ch === '"' || ch === "'") { quote = ch; continue }
      if (ch === '.') { out.push(buf.trim()); buf = ''; continue }
      buf += ch
    }
    if (buf.trim() || !out.length) out.push(buf.trim())
    return out.filter((x) => x !== '')
  }

  const ensureTable = (parts) => {
    let cur = root
    for (const p of parts) {
      if (cur[p] === undefined) cur[p] = {}
      if (typeof cur[p] !== 'object' || Array.isArray(cur[p])) {
        throw new Error(`toml: ${parts.join('.')} 已经是标量，不能再当表`)
      }
      cur = cur[p]
    }
    return cur
  }

  const parseValue = (raw) => {
    const v = raw.trim()
    if (v.startsWith('"')) {
      if (!v.endsWith('"') || v.length < 2) throw new Error('toml: 未闭合的字符串')
      const body = v.slice(1, -1)
      let out = ''
      for (let k = 0; k < body.length; k++) {
        const c = body[k]
        if (c !== '\\') { out += c; continue }
        const n = body[++k]
        if (n === 'n') out += '\n'
        else if (n === 't') out += '\t'
        else if (n === 'r') out += '\r'
        else if (n === '"') out += '"'
        else if (n === '\\') out += '\\'
        else out += n
      }
      return out
    }
    if (v.startsWith("'")) {
      if (!v.endsWith("'") || v.length < 2) throw new Error('toml: 未闭合的字面量字符串')
      return v.slice(1, -1)
    }
    if (v.startsWith('[')) {
      if (!v.endsWith(']')) throw new Error('toml: 未闭合的数组')
      const body = v.slice(1, -1).trim()
      if (!body) return []
      // 按顶层逗号切（字符串里的逗号不算）
      const items = []
      let buf = ''
      let quote = ''
      let depth = 0
      for (const ch of body) {
        if (quote) {
          buf += ch
          if (ch === quote) quote = ''
          continue
        }
        if (ch === '"' || ch === "'") { quote = ch; buf += ch; continue }
        if (ch === '[') depth++
        if (ch === ']') depth--
        if (ch === ',' && depth === 0) { items.push(buf.trim()); buf = ''; continue }
        buf += ch
      }
      if (buf.trim()) items.push(buf.trim())
      return items.filter((x) => x !== '').map(parseValue)
    }
    if (v === 'true') return true
    if (v === 'false') return false
    if (/^[+-]?\d+$/.test(v)) return Number.parseInt(v, 10)
    if (/^[+-]?\d*\.\d+$/.test(v)) return Number.parseFloat(v)
    throw new Error(`toml: 无法解析的值 ${JSON.stringify(v)}`)
  }

  while (i < lines.length) {
    let line = lines[i]
    i++
    // 去注释（字符串里的 # 不算）
    let quote = ''
    let cut = -1
    for (let k = 0; k < line.length; k++) {
      const ch = line[k]
      if (quote) { if (ch === quote) quote = ''; continue }
      if (ch === '"' || ch === "'") { quote = ch; continue }
      if (ch === '#') { cut = k; break }
    }
    if (cut >= 0) line = line.slice(0, cut)
    line = line.trim()
    if (!line) continue

    if (line.startsWith('[')) {
      const name = line.replace(/^\[+/, '').replace(/\]+$/, '').trim()
      table = ensureTable(splitKey(name))
      continue
    }

    const eq = line.indexOf('=')
    if (eq < 0) throw new Error(`toml: 缺少 = 的行 ${JSON.stringify(line)}`)
    const key = splitKey(line.slice(0, eq))
    let rest = line.slice(eq + 1).trim()

    // 数组可能跨行：把方括号配平为止
    const openCount = (s) => (s.match(/\[/g) || []).length
    const closeCount = (s) => (s.match(/\]/g) || []).length
    while (openCount(rest) > closeCount(rest) && i < lines.length) {
      rest += ' ' + lines[i].replace(/#.*$/, '').trim()
      i++
    }

    let target = table
    for (const p of key.slice(0, -1)) {
      if (target[p] === undefined) target[p] = {}
      target = target[p]
    }
    target[key[key.length - 1]] = parseValue(rest)
  }
  return root
}
const CLOCK_FILE = process.env.ZERO_MEMCP_CLOCK || join(homedir(), '.zero-memcp', 'clock.json')

// 上传水位。
//
// 不存消息本身——会话的 JSONL 已经在磁盘上，它就是 WAL。
// 这里只记「最后一轮成功写入的是第几条」。断线后从这条往后重放，
// 服务端按内容 checksum 判重，重放多少遍都是同一个结果。
//
// 存水位而不是存队列：队列有状态、会涨、要清理、进程被杀就没了。
// 水位只有一个小整数，永远只有一条。
const WM_DIR = process.env.ZERO_MEMCP_WM_DIR || join(homedir(), '.zero-memcp', 'wm')

// 压缩标记的落盘位置。和 watermark 同处（~/.zero-memcp），一个文件按
// sessionId 分组：{ [sessionId]: [{ id, text, at }] }。
//
// 为什么按会话分组：标记是「这条会话里哪几句不能被压掉」，别的会话
// 不该看到、也不该被它的 8KB 上限挤占。
// 为什么跨压缩累积而不是压完就清：标记的意义是「在我 unmark 之前，
// 每次压缩都原样保留」；清掉就等于每轮都要重新标一遍。
const MARKS_FILE = process.env.ZERO_MEMCP_MARKS_FILE || join(homedir(), '.zero-memcp', 'marks.json')
// 总长上限：标记是给压缩摘要留的锚点，不是第二份全文。超过 8KB
// 摘要本身就会挤占上下文，压缩反而失效。
const MARKS_MAX_BYTES = 8 * 1024

// ── 小桌子（desk）：每轮重注入的桌面块 ──────────────────────────────
//
// 桌面拼进 system（before_provider_request），不进 messages：在 system 里
// 就免疫压缩——压缩只压对话，压不到 system。这正是「不进上下文、但每轮
// 都发给他」的那条通道。方案见 /workspace/bot/qq/notes/desk-plan.md。
//
// 一张桌子，三类条子（主人 2026-11-25 定稿）：
//
//   【我放的】    mem mark 选的短期记忆（mem mark / unmark / marks）。
//                 不另存一份：桌上条目 = marks，一份数据一个来源。
//   【别人放的】  主题订阅的水位差。别的分身/记忆体往某个主题写了新东西，
//                 这里出现一张条子：谁·哪个平台·有多少新东西 + preview，
//                 然后「自己去读记忆体」。一主题一条，不刷屏。
//   【自检】      轮次结束机械求值（回没回 / 落没落盘 / 计划走完没），
//                 条件成立才出现，修好自动消失。
//
// 三类分来源、分开关、互不覆盖：desk.marks / desk.water / desk.check。
//
// 桌面每轮重拼一次，所以**状态不变时拼出来的字节必须完全一样**：任何
// 「每轮都在变」的东西（精确到分钟的时间、流水号、毫秒）都会让前缀缓存
// 整段作废。时间按小时取整，相对时间只给档位。
// 独立 MARKER：和身份块的 MARKER 各自去重，互不覆盖。
const DESK_MARKER = '<!-- zero-memcp:desk -->'
// 硬预算：整块 ≤2KB / 60 行。分项上限只是把预算切开，防止一段吃光全部。
const DESK_MAX_BYTES = 2048
const DESK_MAX_LINES = 60
// 给「截断标注」留的余量：宁可少放一条，也要把「这里被截了」写出来。
const DESK_NOTE_RESERVE_BYTES = 200
const DESK_MARKS_MAX_BYTES = 1024
const DESK_MARKS_MAX_LINES = 24
const DESK_WATER_MAX_BYTES = 480
const DESK_WATER_MAX_LINES = 10
const DESK_CHECK_MAX_BYTES = 320
const DESK_CHECK_MAX_LINES = 5
const DESK_MARK_TEXT_MAX_CHARS = 300
// 自检节奏：条件成立后每 N 轮重提一次；其余轮次桌面逐字节不变（缓存友好）。
const CHECK_EVERY = 3
// 「收到消息没回」最多追几轮：沉默也是一种决定，机械检查只能靠时间兜底。
const CHECK_REPLY_ROUNDS = 3

// 水位订阅注册表：只记「我在盯哪些树、从哪个提交算起、报到哪一条了」。
//
// 读侧不另造版本号。两个字段分工：
//   baseline  订阅那一刻的车头（完整 40 位 SHA，`mem since` 只认这个）
//   seen      已经报过的最后一条路径（差分里的路径）
//
// 变化判定是 `since <tree> <baseline>` 的差分减去 `seen` 之前的部分，
// **不是**拿 `mem status` 的车头比。原因：`put` 只入脏层，车头要等折叠
// （显式 commit 或后台 [commit] 策略）才动，比车头会让桌面慢一拍，慢多久
// 取决于折叠策略；`since` 连脏层一起给，当秒就能看到。
const WATER_FILE = process.env.ZERO_MEMCP_WATER_FILE || join(homedir(), '.zero-memcp', 'water.json')
const WATER_MAX_ITEMS = 20
// `since` 认的哨兵：从历史开头算起。拿不到完整 SHA 时拿它兜底。
const EMPTY_BASELINE = 'empty'
// 一条变化在桌面上留多久：过了就只当「已经知道」，不再占位。
const WATER_KEEP_MS = 30 * 60 * 1000
// 水位后台刷新，桌面上读的是缓存；这个 TTL 决定最多滞后多久。
const WATER_TTL_MS = 30 * 1000
const DESK_FETCH_TIMEOUT_MS = 2500

// 主题订阅的层级（主人 2026-11-25 实测口径）：
//
//   人   = 父 tree    people/<人的 slug>
//   账号 = 子 tree    people/<人的 slug>/<平台>-<账号id>
//
// 订阅父 tree 就覆盖这个人所有平台账号的变动（mem 的树以路径为根），
// 所以桌面上按**人**呈现一行，不因一人多账号刷成多行。
//
// 登录录（账号→人）不另造表：映射就写在人档里（people/<slug>.md、
// entities/<slug>.md）。查不到就不写、不猜——宁可漏，不许错挂到别人名下。
const PERSON_ROOT = 'people'
const PERSON_CACHE_TTL_MS = 10 * 60 * 1000
// 来源 → 平台前缀。贴吧用 uid、B 站用 mid；子 tree 名字自带平台，
// 人档里写的账号串也是这个形状（qq-254203716 / tieba-175793986）。
const SOURCE_PLATFORM = {
  qq: 'qq',
  qqguild: 'qq',
  qqgroup: 'qq',
  qqprivate: 'qq',
  tieba: 'tieba',
  bilibili: 'bili',
  bili: 'bili',
}
const PLATFORM_LABEL = { qq: 'QQ', tieba: '贴吧', bili: 'B站' }



/** 三态开关：1/true/on → true，0/false/off → false，其余 null（交给配置）。 */
export function triSwitch(raw) {
  const v = typeof raw === 'string' ? raw.trim().toLowerCase() : ''
  if (v === '1' || v === 'true' || v === 'on') return true
  if (v === '0' || v === 'false' || v === 'off') return false
  return null
}

/**
 * 桌面开关：默认**开**。
 *
 * 小桌子是 zero-memcp 的组件，不是独立插件、也不是某台机器上的实验：
 * 插件开着它就开着，装在哪台机器上都一样。所以这里没有「默认关、本机开」
 * 那套语义——两套默认值必然漂移，而漂移只有踩到才知道。
 * 要关就显式关：config.desk.enabled=false，或 ZERO_MEMCP_DESK=0。
 */
export function deskEnabled(cfg, env = process.env) {
  const v = triSwitch(env?.ZERO_MEMCP_DESK)
  return v !== null ? v : cfg?.desk?.enabled !== false
}

/** 水位订阅块：同样默认开；显式关用 config.desk.water=false 或 ZERO_MEMCP_WATER=0。 */
export function waterEnabled(cfg, env = process.env) {
  const v = triSwitch(env?.ZERO_MEMCP_WATER)
  return v !== null ? v : cfg?.desk?.water !== false
}

/** 我放的（marks）段：默认开；显式关用 config.desk.marks=false 或 ZERO_MEMCP_DESK_MARKS=0。 */
export function marksEnabled(cfg, env = process.env) {
  const v = triSwitch(env?.ZERO_MEMCP_DESK_MARKS)
  return v !== null ? v : cfg?.desk?.marks !== false
}

/** 自检段：默认开；显式关用 config.desk.check=false 或 ZERO_MEMCP_DESK_CHECK=0。 */
export function checkEnabled(cfg, env = process.env) {
  const v = triSwitch(env?.ZERO_MEMCP_DESK_CHECK)
  return v !== null ? v : cfg?.desk?.check !== false
}

/** 来源 → 平台前缀（qq / tieba / bili）。未知来源返回空串：不猜。 */
export function platformOfSource(source) {
  const s = String(source || '').trim().toLowerCase()
  return SOURCE_PLATFORM[s] || ''
}

/**
 * 账号子主题名：`<平台>-<账号id>`。
 *
 * id 只留 [0-9A-Za-z_-]——它要进文件路径，别让一个奇怪的 uid 拼出层级。
 * 空 id 返回空串：调用方据此判断「对不上，不写」。
 */
export function accountKeyOf(platform, accountId) {
  const p = String(platform || '').trim().toLowerCase()
  const v = String(accountId ?? '').trim()
  if (!p || !/^[0-9A-Za-z_-]{1,64}$/.test(v)) return ''
  return `${p}-${v}`
}

/** 人的父主题路径：`<落点>/people/<slug>`。 */
export function personTopicPath(baseAddr, slug) {
  const base = String(baseAddr || '').replace(/\/+$/, '')
  const s = String(slug || '').trim()
  if (!base || !/^[0-9A-Za-z._-]{1,64}$/.test(s)) return ''
  return `${base}/${PERSON_ROOT}/${s}`
}

/** 账号的子主题路径：`<落点>/people/<slug>/<平台>-<账号id>`。 */
export function accountTopicPath(baseAddr, slug, key) {
  const parent = personTopicPath(baseAddr, slug)
  const k = String(key || '').trim()
  if (!parent || !/^[0-9A-Za-z_-]{1,64}$/.test(k)) return ''
  return `${parent}/${k}`
}

/** 人档路径 → slug：`people/owner.md` / `entities/kevin-liu.md` 都算。 */
export function personSlugFromPath(path) {
  const m = /^(?:people|entities)\/([^/]+?)\.md$/.exec(String(path || '').trim())
  return m ? m[1] : ''
}

/** 从 `mem grep` 的输出里取命中文件路径（`-- people/x.md --` 这种抬头）。 */
export function parseGrepPaths(grepText) {
  const out = []
  for (const raw of String(grepText || '').split('\n')) {
    const m = /^\s*--\s+(\S+)\s+--\s*$/.exec(raw)
    if (m && !out.includes(m[1])) out.push(m[1])
  }
  return out
}

/**
 * 解析人档里的账号映射。只认两种写法，都写在人档里（不另造登记表）：
 *
 *   ① frontmatter 显式块（推荐，机械且无歧义）：
 *        accounts:
 *          qq: "254203716"
 *          tieba: "175793986"
 *   ② 正文里的常规写法（老档已经是这个形状）：
 *        - **QQ**：`254203716`
 *        - **贴吧**：uid `175793986`
 *        - **B站**：mid `325044198144`
 *
 * 群档（people/group-*.md）没有 accounts 块，正文里提到人名也不会被当成
 * 那个人——显式块是唯一「谁是谁」的权威。
 */
export function parsePersonDoc(text) {
  const raw = String(text || '')
  const kind = (/(?:^|\n)kind:\s*([A-Za-z_-]+)/.exec(raw) || [])[1] || ''
  const name = ((/(?:^|\n)name:\s*(.+)/.exec(raw) || [])[1] || '').trim()
  const accounts = { qq: [], tieba: [], bili: [] }
  const add = (p, id) => {
    const v = String(id || '').replace(/[^0-9A-Za-z_-]/g, '')
    if (v && accounts[p] && !accounts[p].includes(v)) accounts[p].push(v)
  }
  const block = /(?:^|\n)accounts:\s*\n((?:[ \t]+[^\n]*\n?)+)/.exec(raw)
  if (block) {
    for (const line of block[1].split('\n')) {
      const m = /^\s+([A-Za-z]+):\s*"?([0-9A-Za-z_-]+)"?\s*$/.exec(line)
      if (m) {
        const p = platformOfSource(m[1])
        if (p) add(p, m[2])
      }
    }
  }
  const explicit = Object.values(accounts).some((a) => a.length > 0)
  // 正文写法只在人/个体档里认：群档、项目档正文里出现「QQ」不代表那是它的账号。
  if (!explicit && (!kind || /^(human|person|individual|ai)$/.test(kind))) {
    for (const m of raw.matchAll(/(?:^|\n)[^\n]*QQ[^\d\n]{0,12}(\d{5,12})/g)) add('qq', m[1])
    for (const m of raw.matchAll(/贴吧[^\n]{0,40}?uid[^\d\n]{0,8}(\d{4,12})/g)) add('tieba', m[1])
    for (const m of raw.matchAll(/(?:B站|哔哩|bilibili)[^\n]{0,30}?(?:mid|uid)[^\d\n]{0,8}(\d{4,16})/gi)) {
      add('bili', m[1])
    }
  }
  return { kind, name, accounts, explicit }
}

/** 人档里有没有这个平台的这个账号。 */
export function docHasAccount(doc, platform, accountId) {
  const p = String(platform || '').trim().toLowerCase()
  const id = String(accountId ?? '').trim()
  if (!p || !id) return false
  const list = (doc && doc.accounts && doc.accounts[p]) || []
  return list.map(String).includes(id)
}

/** 单行化：桌面是「一行一条」的形态，正文里的换行会把结构撑坏。 */
export function oneLine(text, limit = 160) {
  const s = String(text ?? '').replace(/\s+/g, ' ').trim()
  return s.length > limit ? s.slice(0, limit) + '…' : s
}

/**
 * 粗粒度相对时间。
 *
 * 为什么只给档位：桌面在 system 的最前面，时间一变整段前缀缓存就废。
 * 「3 分钟前」这种精确到分钟的写法每轮都在变，比不注入更贵。
 */
export function relTime(ms, now = Date.now()) {
  const t = Number(ms) || 0
  if (!t) return ''
  const d = Math.max(0, now - t)
  // 只给档位，不给分钟：桌面在 system 最前面，「3 分钟前」这种写法每轮
  // 都在变，等于每轮都把前缀缓存作废一次。档位最细也是一小时一跳。
  if (d < 60 * 60 * 1000) return '刚刚'
  if (d < 6 * 60 * 60 * 1000) return '今天早些'
  if (d < 24 * 60 * 60 * 1000) return '今天'
  if (d < 48 * 60 * 60 * 1000) return '昨天'
  return `${Math.floor(d / 86400000)} 天`
}

/** 通道名：环境变量优先，其次配置，最后看 cwd 落在哪个项目里。 */
export function deskChannel(cfg, cwd = process.cwd()) {
  const env = String(process.env.ZERO_MEMCP_CHANNEL || '').trim()
  if (env) return env
  if (cfg?.channel) return String(cfg.channel)
  const c = String(cwd || '')
  if (c.includes('/bot/qq')) return 'qq'
  if (c.includes('/bot/tieba')) return 'tieba'
  return c.split('/').filter(Boolean).pop() || 'cli'
}

/** 坐标行里的时间：按小时取整（理由同 relTime —— 保住前缀缓存）。 */
export function deskClock(now = Date.now()) {
  const d = new Date(now)
  const p = (n) => String(n).padStart(2, '0')
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())} ${p(d.getHours())}时`
}

/** 解析 `mem status` 的 watched 段：tree -> { head, prevFull }。 */
export function parseWatched(statusText) {
  const out = new Map()
  for (const raw of String(statusText || '').split('\n')) {
    const m = /^\s+(\S+@\S+)\s+(unchanged|MOVED)\b(.*)$/.exec(raw)
    if (!m) continue
    const [, tree, kind, rest] = m
    if (kind === 'unchanged') {
      const h = /\(([0-9a-f]{6,})\)/.exec(rest)
      out.set(tree, { head: h ? h[1] : '', prevFull: '' })
    } else {
      const head = /->\s*([0-9a-f]{6,})/.exec(rest)
      const full = /since\s+\S+\s+([0-9a-f]{8,})/.exec(rest)
      out.set(tree, { head: head ? head[1] : '', prevFull: full ? full[1] : '' })
    }
  }
  return out
}


/**
 * 拼桌面块。纯函数：同样的输入永远同样的字节（前缀缓存靠这个）。
 *
 * 顺序：坐标 → 【我放的】marks → 【别人放的】主题订阅水位 → 【自检】。
 * 预算：整块 ≤2KB / 60 行；分项各有上限，最后统一过闸。任何一段被截都在
 * 块内写明条数——模型看不到「还有多少没显示」，就会把半张桌子当全桌。
 * 空段整段不出现：没有条子就不写标题，省字节也省得每次读到一个空壳。
 */
export function buildDeskText({ coord = '', marks = [], water = [], checks = [] } = {}) {
  const dropped = { marks: 0, water: 0, checks: 0 }
  const out = [DESK_MARKER]
  let bytes = Buffer.byteLength(DESK_MARKER + '\n', 'utf8')
  let lines = 1
  const contentBytes = DESK_MAX_BYTES - DESK_NOTE_RESERVE_BYTES
  const contentLines = DESK_MAX_LINES - 2
  const push = (line, section) => {
    const b = Buffer.byteLength(line + '\n', 'utf8')
    if (bytes + b > contentBytes || lines + 1 > contentLines) {
      if (section) dropped[section] += 1
      return false
    }
    out.push(line)
    bytes += b
    lines += 1
    return true
  }
  const budget = (list, maxBytes, maxLines) => {
    const kept = []
    let b = 0
    let cut = 0
    for (const l of Array.isArray(list) ? list : []) {
      const size = Buffer.byteLength(l + '\n', 'utf8')
      if (b + size > maxBytes || kept.length >= maxLines) {
        cut += 1
        continue
      }
      kept.push(l)
      b += size
    }
    return { kept, cut }
  }

  if (coord) push(coord)

  // 【我放的】= marks（mem mark 选出来的短期记忆）。顺序照 marks.json 的写入
  // 顺序，不重排——同一份 marks 每轮必须拼出同一串字节。
  const marksSec = budget(marks, DESK_MARKS_MAX_BYTES, DESK_MARKS_MAX_LINES)
  if (marksSec.kept.length || marksSec.cut) {
    push(`【我放的】${marksSec.kept.length + marksSec.cut} 条短期记忆`)
    for (const l of marksSec.kept) push(l, 'marks')
  }

  // 【别人放的】= 主题订阅水位差（一人一条 + preview）。
  const waterSec = budget(water, DESK_WATER_MAX_BYTES, DESK_WATER_MAX_LINES)
  if (waterSec.kept.length || waterSec.cut) {
    push('【别人放的】去读记忆体：')
    for (const l of waterSec.kept) push(l, 'water')
  }

  // 【自检】= 轮次结束的机械检查，只在条件成立时出现。
  const checkSec = budget(checks, DESK_CHECK_MAX_BYTES, DESK_CHECK_MAX_LINES)
  if (checkSec.kept.length || checkSec.cut) {
    push('【自检】')
    for (const l of checkSec.kept) push(l, 'checks')
  }

  // 截断必须写在块里。
  const notes = []
  if (marksSec.cut > 0) notes.push(`…我放的截断 ${marksSec.cut} 条（mem marks 看全部）`)
  if (waterSec.cut > 0) notes.push(`…别人放的截断 ${waterSec.cut} 行`)
  if (checkSec.cut > 0) notes.push(`…自检截断 ${checkSec.cut} 行`)
  const tailBytes = Buffer.byteLength(DESK_MARKER + '\n', 'utf8')
  for (const n of notes) {
    const b = Buffer.byteLength(n + '\n', 'utf8')
    if (bytes + b + tailBytes > DESK_MAX_BYTES || lines + 2 > DESK_MAX_LINES) continue
    out.push(n)
    bytes += b
    lines += 1
  }

  out.push(DESK_MARKER)
  return out.join('\n')
}

/**
 * 水位注册表读写。
 *
 * 文件不存在就是空表——订阅由「人档解析」和用户的 `mem desk water add` 产生，
 * 不在代码里给某台机器塞示例。读失败一律当空表：桌面是增强，读不到不能连累
 * 整轮请求。
 */
export async function readWaterRegistry(file = WATER_FILE) {
  try {
    const raw = await readFile(file, 'utf8')
    const d = JSON.parse(raw)
    const items = Array.isArray(d?.items) ? d.items : []
    return { items: items.filter((it) => it && it.tree) }
  } catch {
    return { items: [] }
  }
}

export async function writeWaterRegistry(reg, file = WATER_FILE) {
  try {
    await mkdir(dirname(file), { recursive: true })
    await writeFile(file, JSON.stringify(reg, null, 2) + '\n', 'utf8')
  } catch {}
}

/**
 * 把一个「人」登记成订阅：订阅的是父 tree（people/<slug>），
 * 覆盖这个人所有平台账号的子 tree。
 *
 * 幂等：同一个人第二次进来只补账号名，不重复建条目、不动基线。
 */
export function ensurePersonSubscription(reg, person) {
  if (!person || !person.tree) return null
  const items = Array.isArray(reg.items) ? reg.items : (reg.items = [])
  let it = items.find((x) => x.tree === person.tree)
  if (!it) {
    it = {
      tree: person.tree,
      kind: 'person',
      slug: person.slug || '',
      label: person.name || person.slug || person.tree,
      accounts: [],
      // baseline：订阅那一刻的车头（完整 40 位 SHA，since 只认这个）。
      // seen：已经报过的最后一条路径。变化判定靠它，不靠车头（put 只入脏层）。
      baseline: '',
      seen: '',
      // primed：这棵树的差分看过一次没有。看之前出现的都算历史，看之后才算变化。
      primed: false,
      sinceSha: '',
      changedAt: 0,
      lastChecked: 0,
      preview: '',
      enabled: true,
    }
    items.push(it)
  }
  if (person.name) it.label = person.name
  if (person.key && !(it.accounts || []).includes(person.key)) {
    it.accounts = [...(it.accounts || []), person.key]
  }
  // 人的订阅不能被条数上限挤掉：先保人，再按剩余名额截显式订阅的树。
  const persons = items.filter((x) => x.kind === 'person')
  const trees = items.filter((x) => x.kind !== 'person')
  reg.items = [...persons, ...trees.slice(0, Math.max(0, WATER_MAX_ITEMS - persons.length))]
  return it
}

/**
 * 把水位变化标成「已读」。水位段是自动注入的，这是唯一能让一行立刻消失的
 * 手动入口；不标也没关系——过了 WATER_KEEP_MS 它自己退场。
 * 只清 changedAt / preview，**不动 baseline / seen**：基线是「从哪算起」，
 * 游标是「报到哪了」，动了它下一次真变化就报不出来。
 */
export async function deskWaterAck(file = WATER_FILE, tree = 'all') {
  const reg = await readWaterRegistry(file)
  const hit = reg.items.filter((it) => tree === 'all' || it.tree === tree)
  if (!hit.length) return { acked: 0, tree }
  let n = 0
  for (const it of hit) {
    if (Number(it.changedAt) > 0) n += 1
    it.changedAt = 0
    it.sinceSha = ''
    it.preview = ''
  }
  await writeWaterRegistry(reg, file)
  return { acked: n, tree }
}

/** 从 diff 路径里取账号子主题名：people/<slug>/<平台>-<账号id>/… → qq-254203716。 */
export function accountKeyFromPath(path) {
  const m = /(?:^|\/)people\/[^/]+\/([A-Za-z]+-[0-9A-Za-z_-]+)(?:\/|$)/.exec(String(path || ''))
  return m ? m[1] : ''
}

/** 从 diff 路径里取时间：2026-11-25/122133.4-75-3060.md → 2026-11-25 12:21。 */
export function timestampFromPath(path) {
  const m = /(\d{4}-\d{2}-\d{2})\/(\d{2})(\d{2})(\d{2})/.exec(String(path || ''))
  return m ? `${m[1]} ${m[2]}:${m[3]}` : ''
}

/**
 * 解析 `mem since` 的输出：总量、增删、按账号子主题分组、最新一条。
 *
 * 这是 preview 的唯一数据源——水位差只告诉我们「变了」，变了什么得读 diff。
 * 解析不了就退化成空摘要（preview 留空），不当成错误。
 */
export function parseSinceSummary(diffText) {
  const out = { total: 0, added: 0, deleted: 0, accounts: {}, newest: '', addedList: [] }
  for (const raw of String(diffText || '').split('\n')) {
    const h = /changes since\s+\S+\s*\((\d+)\s+total\)/.exec(raw)
    if (h) {
      out.total = Number(h[1])
      continue
    }
    const m = /^\s+(added|deleted|modified)\s+(\S+)\s*$/.exec(raw)
    if (!m) continue
    const kind = m[1]
    const path = m[2]
    if (kind === 'added') {
      out.added += 1
      out.newest = path // 输出按时间升序，最后一条最新
      out.addedList.push(path)
    } else if (kind === 'deleted') {
      out.deleted += 1
    }
    const key = accountKeyFromPath(path)
    if (key) out.accounts[key] = (out.accounts[key] || 0) + 1
  }
  return out
}

/** preview 一行：+N 条（哪个平台/账号）· 最新 <时间>。 */
export function previewLine(summary) {
  const s = summary || {}
  const bits = []
  if (s.added) bits.push(`+${s.added} 条`)
  if (s.deleted) bits.push(`-${s.deleted} 条`)
  const keys = Object.keys(s.accounts || {})
  if (keys.length) {
    bits.push(
      keys
        .slice(0, 2)
        .map((k) => {
          const [p, ...rest] = k.split('-')
          return `${PLATFORM_LABEL[p] || p} ${rest.join('-')}`
        })
        .join('/') + (keys.length > 2 ? ` 等 ${keys.length} 个账号` : ''),
    )
  }
  const at = timestampFromPath(s.newest)
  if (at) bits.push(`最新 ${at.slice(5)}`)
  return bits.join(' · ')
}

/**
 * `mem put` 的返回里带落盘地址：`ok people/<slug>/<账号>/<日期>/<文件>.md (base xxxx)`。
 * 双写之后拿它当「已见」游标——自己刚放的那一条不该在下一次刷新时通知自己。
 * 解析不出来就返回空串（宁可自己通知自己一次，也不要吞掉别人的变化）。
 */
export function cursorFromPutOutput(out) {
  const m = /(?:^|\s)ok\s+(\S+?\.md)\b/.exec(String(out || ''))
  return m ? m[1] : ''
}

/** 只对「这次新出现的这几条路径」做摘要：水位行的 preview 不能把历史全算进来。 */
export function summarizePaths(paths) {
  const out = { total: paths.length, added: paths.length, deleted: 0, accounts: {}, newest: '' }
  for (const path of paths) {
    out.newest = path
    const key = accountKeyFromPath(path)
    if (key) out.accounts[key] = (out.accounts[key] || 0) + 1
  }
  return out
}

/**
 * 桌面上要显示的水位行：只显示**有变化的**，按人一行 + preview + 取增量命令。
 *
 * 为什么一人一行：订阅的是人的父 tree，父 tree 一动就覆盖他所有平台账号。
 * 若按账号展开，一个人有 QQ + 贴吧 + B站 就会刷成三行——主人 2026-11-25
 * 明确不要这个。账号在 preview 里点出即可。
 *
 * 抬头行守 100 字符；取增量命令单独一行，因为 `since` 只认完整 40 位 SHA，
 * 截了它就不是一条能执行的命令了——给一条跑不通的命令比不给更糟。
 */
export function waterLines(reg, now = Date.now()) {
  const items = (Array.isArray(reg?.items) ? reg.items : []).filter((it) => it && it.enabled !== false)
  const changed = items
    .filter((it) => Number(it.changedAt) > 0 && now - Number(it.changedAt) <= WATER_KEEP_MS)
    .sort((a, b) => Number(b.changedAt) - Number(a.changedAt))
  const lines = []
  for (const it of changed) {
    const label = oneLine(it.label || it.slug || it.tree, 16)
    const when = relTime(it.changedAt, now)
    const preview = it.preview ? ` · ${oneLine(it.preview, 60)}` : ''
    lines.push(oneLine(`· ${label} · ${when}有更新${preview}`, 120))
    const base = String(it.sinceSha || '')
    // `empty` 也是能直接跑的基线（= 整段历史）：宁可给一条输出长一点的命令，
    // 也不给一条跑不通的命令。真拿不到基线（空串）才提示去跑 status。
    const usable = /^[0-9a-f]{40}$/.test(base) || base === EMPTY_BASELINE ? base : ''
    lines.push(
      usable
        ? `  取增量: since ${it.tree} ${usable}`
        : `  取增量：先跑 mem status 拿基线（${it.tree}）`,
    )
  }
  const quiet = items.length - changed.length
  // 「另有 N 个主题无更新」只出现在 `mem desk water` 里，不占桌面行：
  // 桌面每行都要付字节，安静的主题不值得占一行。
  return { lines, changed: changed.length, quiet: Math.max(0, quiet) }
}

/**
 * 刷新水位：`status` 拿基线 + `since` 拿差分，和注册表里的游标比对。
 *
 * 只做读侧：比对 + 记下游标。订阅本身是 `mem remind <tree>`（服务端幂等），
 * 这里不推送任何东西——别的分身在它自己的下一轮桌面里看到同一棵树的变化，
 * 天然避免刷屏和跨会话串台。
 *
 * 每个订阅一次 `status` + 一次 `since`，30 秒 TTL 内只跑一次；`since` 只在
 * 有变化时才做 preview。
 */
export async function refreshWater(
  cfg,
  { file = WATER_FILE, now = Date.now(), statusCmd, sinceCmd, remindCmd } = {},
) {
  const reg = await readWaterRegistry(file)
  if (!reg.items.length) return { ...waterLines(reg, now), refreshed: false }
  const run = (cmd) =>
    cmd.startsWith('since ') && sinceCmd
      ? sinceCmd(cmd.slice(6))
      : cmd.startsWith('remind ') && remindCmd
        ? remindCmd(cmd.slice(7))
        : term(cfg, cmd, DESK_FETCH_TIMEOUT_MS)

  let statusText = ''
  try {
    statusText = await (statusCmd ? statusCmd() : term(cfg, 'status', DESK_FETCH_TIMEOUT_MS))
  } catch (err) {
    dbg('desk_water_status_error', { err: String(err) })
    return { ...waterLines(reg, now), refreshed: false }
  }
  const watched = parseWatched(statusText)

  for (const it of reg.items) {
    if (it.enabled === false) continue
    const w = watched.get(it.tree)

    // 基线 = 订阅时那一刻的车头（完整 SHA）。status 的 `use: since` 给的就是它；
    // 只在**动过**的行里给完整 SHA，没动过的行只给 8 位，而 since 只认 40 位。
    if (w && w.prevFull && (!it.baseline || it.baseline === EMPTY_BASELINE)) it.baseline = w.prevFull
    // 拿不到完整 SHA 时，**人主题**用 `empty` 兜底：since 认这个写法（= 从历史
    // 开头算起），配上 seen 游标语义一样对，只是差分大一点。人主题是按人切出来
    // 的子树，规模有界；**别的树不兜底**——实测 `since <大树的> empty` 可以
    // 直接吊死（收件箱那棵 30 秒不返回），宁可订得晚一点，也不能让桌面挂在它上面。
    // 不 continue 的意义：兜底之后每轮都看得到新写入，等这棵树动过一次、
    // status 给出完整 SHA，下一轮自动换成真基线。
    if (!it.baseline && it.kind === 'person') it.baseline = EMPTY_BASELINE
    // 订阅挂一次（幂等）：不进 status 的树永远不会给出完整 SHA，也就永远换不掉
    // 兜底基线。`lastChecked` 只是「挂过了」的记号，不是节流。
    if (!it.lastChecked) {
      try {
        await run(`remind ${it.tree}`)
      } catch (err) {
        dbg('desk_water_remind_error', { tree: it.tree, err: String(err) })
      }
    }
    if (!it.baseline) {
      // 非人主题且还没拿到完整 SHA：这一轮不判定，等它动过一次再说。
      it.lastChecked = now
      continue
    }

    // 变化判定走 `since`，不走车头。
    //
    // 为什么：`put` 只入脏层，车头要等折叠（显式 commit 或后台策略）才动；
    // 而 `since` 连脏层一起给——「别的分身刚跟主人聊过」这件事，脏层里就有了。
    // 等车头的写法会让桌面慢一拍，慢多久取决于折叠策略，没人能保证。
    let diff = ''
    try {
      diff = await run(`since ${it.tree} ${it.baseline}`)
    } catch (err) {
      dbg('desk_water_since_error', { tree: it.tree, err: String(err) })
      it.lastChecked = now
      continue
    }
    const sum = parseSinceSummary(diff)
    const added = sum.addedList
    const last = added.length ? added[added.length - 1] : ''
    if (!it.primed) {
      // 第一次看这棵树的差分：只记游标、不当「有变化」。
      // watch 基线是共享的（谁 remind 谁设），可能远早于我们订阅的时刻，
      // 那样整个历史都会被当成「有更新」报上来——宁可第一次少报一条，
      // 也不要把别人的历史当新闻。人主题的例外在双写那边处理（写进去的那条
      // 本来就当已见）。
      //
      // 注意判断的是「看过没有」（primed），不是「游标空不空」：基线拿到时
      // 这棵树可能正好是干净的，游标就是空的，那也不能把下一条当成历史吞掉。
      it.seen = last
      it.primed = true
    } else if (last && last !== it.seen) {
      it.changedAt = now
      it.sinceSha = it.baseline
      if (!it.seen) {
        // 上一轮看的时候树是空的：现在出来的每一条都是新的。
        it.preview = previewLine(summarizePaths(added))
      } else {
        const idx = added.indexOf(it.seen)
        if (idx >= 0) {
          // 游标还在：只算它之后新增的，条数就是真条数。
          it.preview = previewLine(summarizePaths(added.slice(idx + 1)))
        } else {
          // 游标不在列表里了：最可能是我报过的那条被删了，也可能是历史被重写。
          // 这时候**不能**说「+N 条」——N 是猜的。只报「有变化」，让人自己去 since 看。
          it.preview = `变化（上次报到的那条已不在差分里，看 since）`
        }
      }
      it.seen = last
    }

    // 这里**不做** reanchor。watch 基线是这条凭证共用的：前移它等于替所有
    // 分身「已读」，别人那边还等着看的变化就没了。代价是差分随树龄变长
    // （基线钉在订阅那一刻不动），大树偶尔会端上来几千行——那是慢，不是错。
    // 真正该修的是服务端：给 since 一个「只给我 seen 之后的」或者按消费者
    // 各自的游标；上游没这个能力之前，宁可慢也不动共享状态。
    if (added.length > 2000) {
      dbg('desk_water_diff_large', { tree: it.tree, added: added.length })
    }
    it.lastChecked = now
  }
  await writeWaterRegistry(reg, file)
  return { ...waterLines(reg, now), refreshed: true }
}

// ── 人 = 父 tree，账号 = 子 tree（账号→人 的机械解析）────────────────────
//
// 入站信封里已经有 source（qq/tieba/bilibili）+ fromId（uid/mid 同理），
// 拿它去人档里查「这个账号是谁」。查不到就不写、也不猜——宁可漏，
// 不许把别人的话记到另一个人名下。
//
// 登记表就是人档本身（people/<slug>.md / entities/<slug>.md），不另造 JSON
// 名录：账号映射写在人档里，缺人就在建档流程里补。
const personTopicCache = new Map()

/** 测试用：清掉账号→人 的缓存。 */
export function resetPersonTopicCache() {
  personTopicCache.clear()
}

/**
 * 从入站信封里取「谁在说话」：{ platform, accountId, key, chatKind, chatId }。
 *
 * 群聊也走这里——记的是**发言人**，不是群。群只在来源行里出现（哪个群）。
 */
export function selectInboundAccount(meta) {
  const m = meta || {}
  const platform = platformOfSource(m.source)
  if (!platform) return null
  const raw = m.fromId ?? m.uid ?? m.mid ?? ''
  const accountId = String(raw || '').trim()
  const key = accountKeyOf(platform, accountId)
  if (!key) return null
  const chatKind = String(m.chatKind || m.chatType || '').trim().toLowerCase()
  const chatId = String(m.chatId || '').trim()
  const chatName = String(m.chatName || '').trim()
  const chatLabel = chatKind === 'group' ? `群 ${chatId}` : chatKind === 'private' ? '私聊' : ''
  return { platform, accountId, key, chatKind, chatId, chatName, chatLabel }
}

/** 入站正文的抬头：来源行（平台 / 哪个群 / 谁），也是双写时给人主题的来源标注。 */
export function inboundSourceLine(sel, meta = {}) {
  if (!sel) return ''
  const plat = PLATFORM_LABEL[sel.platform] || sel.platform
  const where = sel.chatLabel ? ` · ${sel.chatLabel}` : ''
  const from = meta.from ? ` · 来自 ${oneLine(meta.from, 24)}` : ''
  return `来源: ${plat}${where}${from}（账号 ${sel.key}）`
}

/**
 * 账号 → 人 → 主题。命中人档才返回，否则 null。
 *
 * 两步都机械：先在 people / entities 两棵子树里 grep 这个账号 id 拿到候选档，
 * 再读档、按人档里的 accounts 块（或常规写法）核对。核对不过就当没找到——
 * 「群里提过这个号」不等于「这个号属于群里那个人」。
 */
export async function lookupPersonTopic(cfg, baseAddr, platform, accountId, { termFn = term } = {}) {
  const base = String(baseAddr || '').replace(/\/+$/, '')
  if (!base || !platform || !accountId) return null
  const key = accountKeyOf(platform, accountId)
  if (!key) return null
  const candidates = []
  for (const dir of [PERSON_ROOT, 'entities']) {
    let out = ''
    try {
      out = await termFn(cfg, `grep ${accountId} --scope ${base}/${dir}`, DESK_FETCH_TIMEOUT_MS)
    } catch (err) {
      dbg('person_lookup_grep_error', { dir, err: String(err) })
      continue
    }
    for (const p of parseGrepPaths(out)) {
      // 群档不是人档：people/group-* 永远不认。
      if (/\/group-/.test(p) || candidates.includes(p)) continue
      candidates.push(p)
    }
  }
  for (const path of candidates) {
    let text = ''
    try {
      text = await termFn(cfg, `read ${base}/${path}`, DESK_FETCH_TIMEOUT_MS)
    } catch (err) {
      dbg('person_lookup_read_error', { path, err: String(err) })
      continue
    }
    const doc = parsePersonDoc(text)
    if (!docHasAccount(doc, platform, accountId)) continue
    const slug = personSlugFromPath(path)
    if (!slug) continue
    return {
      slug,
      name: doc.name || slug,
      docPath: path,
      platform,
      accountId,
      key,
      tree: personTopicPath(base, slug),
      accountTree: accountTopicPath(base, slug, key),
    }
  }
  return null
}

/**
 * 带缓存的上层入口：account → person。
 *
 * 缓存 10 分钟。miss 也缓存（记 null）——查不到的人档不会因为再问一次就出现，
 * 反倒是每轮都 grep 一次会把延迟和噪音都拉满。
 */
export async function resolvePersonTopic(cfg, baseAddr, meta, { now = Date.now(), termFn = term, cache = personTopicCache } = {}) {
  const sel = selectInboundAccount(meta)
  if (!sel) return null
  const cacheKey = `${baseAddr}|${sel.key}`
  const hit = cache.get(cacheKey)
  if (hit && now - hit.at < PERSON_CACHE_TTL_MS) return hit.person
  const person = await lookupPersonTopic(cfg, baseAddr, sel.platform, sel.accountId, { termFn })
  cache.set(cacheKey, { person, at: now })
  dbg('person_lookup', { key: sel.key, hit: person ? person.slug : null })
  return person
}

// ── 轮次结束自检（机械求值，无手动开关）──────────────────────────────
//
// 三个检查都是「这一轮有没有漏事」：收到消息没回 / 有实质内容没落盘 /
// 计划里还有没走完的步骤。成立才出现，修好自动消失——没有 ack、没有开关。
// 同一条件每 CHECK_EVERY 轮重提一次，其余轮次桌面逐字节不变。

/** 这一轮有没有「往外发」的动作。看工具名 + 参数文本（bash / term 两条路都认）。 */
export function isOutboundSend(toolName, args) {
  const name = String(toolName || '').toLowerCase()
  if (/^(qq|tieba|bili|bar)[_-]?(send|reply|post|comment)/.test(name)) return true
  const s = typeof args === 'string' ? args : JSON.stringify(args ?? {})
  return /qq_send_|qq\.mjs\s+[^\n]*--to|tieba[-_]call\.sh[^\n]*tieba_(reply|post)|\btieba_reply\b|\btieba_post\b/.test(s)
}

/** 从文本里抽计划步骤：`- [ ] 步骤` / `- [x] 步骤`，以及 `status: pending|in_progress`。 */
export function parsePlanSteps(text) {
  const steps = []
  for (const raw of String(text || '').split('\n')) {
    const box = /^\s*(?:[-*+]|\d+[.)])\s*\[([ xX-])\]\s*(.+?)\s*$/.exec(raw)
    if (box) {
      const done = /[xX]/.test(box[1])
      steps.push({ title: box[2], status: done ? 'completed' : 'pending' })
      continue
    }
    const st = /^\s*(?:[-*+]|\d+[.)])\s*(.+?)\s*\(\s*(pending|in_progress|completed|cancelled|todo|doing|done)\s*\)\s*$/i.exec(raw)
    if (st) steps.push({ title: st[1], status: st[2].toLowerCase() })
  }
  return steps
}

/**
 * 自检求值。纯函数：给定上一轮状态 + 这一轮的事实，返回新的状态。
 *
 * facts = { round, external, sent, substance, flush, plan }
 *   external   这一轮是被哪条外部消息叫醒的（没有则 null）
 *   sent       这一轮有没有往外发（isOutboundSend）
 *   substance  这一轮有没有实质内容（调用过工具，或结论够长）
 *   flush      落盘结果 { ok, reason }（reason: ok|dedupe|no-scope|disabled|no-text|error）
 *   plan       还没走完的计划步骤 [{title,status}]
 */
export function evaluateSelfCheck(prev, facts = {}) {
  const round = Number(facts.round) || (Number(prev?.round) || 0) + 1
  const state = {
    round,
    cond: { ...(prev?.cond || {}) },
  }
  const next = {}

  // ① 回没回：被外部消息叫醒，这一轮却没往外发。
  if (facts.external && !facts.sent) {
    const old = state.cond.reply
    const since = old && old.sinceRound ? old.sinceRound : round
    // 追超过 CHECK_REPLY_ROUNDS 轮就不提了——沉默也是一种决定。
    if (round - since <= CHECK_REPLY_ROUNDS) {
      const where = facts.external.chatLabel || facts.external.platform || '外部'
      next.reply = { sinceRound: since, lastShown: old?.lastShown || 0, text: `上轮收到 ${where} 的消息，没看到往外发` }
    }
  } else if (!facts.external && state.cond.reply) {
    // 没有新外消息、也还没发：条件本身还成立（上轮欠的回话没补），继续追。
    const old = state.cond.reply
    if (facts.sent || round - (old.sinceRound || round) > CHECK_REPLY_ROUNDS) {
      // 发了 / 追到头了 → 消失
    } else {
      next.reply = { ...old }
    }
  }

  // ② 落没落盘：有实质内容，落盘却失败了（跳过不算——重复内容、身份不记录
  //    都是设计内的跳过）。
  if (facts.substance && facts.flush && facts.flush.reason === 'error') {
    const old = state.cond.flush
    next.flush = {
      sinceRound: old?.sinceRound || round,
      lastShown: old?.lastShown || 0,
      text: `上轮有实质内容没落盘（${oneLine(facts.flush.detail || '写失败', 40)}）`,
    }
  }
  // 写成功、或者这一轮根本没有内容要写 → 不进 next，也就是条件消失。

  // ③ 计划走完没。
  const pending = (Array.isArray(facts.plan) ? facts.plan : []).filter(
    (s) => s && !/^(completed|cancelled|done)$/i.test(String(s.status || '')),
  )
  if (pending.length) {
    const old = state.cond.plan
    const titles = pending.slice(0, 2).map((s) => oneLine(s.title, 22)).join('；')
    next.plan = {
      sinceRound: old?.sinceRound || round,
      lastShown: old?.lastShown || 0,
      text: `计划还有 ${pending.length} 步：${titles}${pending.length > 2 ? ' …' : ''}`,
    }
  }

  state.cond = next
  return state
}

/**
 * 把激活的条件渲染成桌面上的自检行。
 *
 * 节奏：每 CHECK_EVERY 轮提一次。第一次（lastShown=0）立即提；
 * 其余轮次返回空——**桌面逐字节不变**是硬要求，不能每轮都催。
 * 返回新的状态（更新 lastShown），调用方负责存回去。
 */
export function renderChecks(state, { every = CHECK_EVERY } = {}) {
  const cond = state?.cond || {}
  const round = Number(state?.round) || 0
  const lines = []
  const updated = { ...cond }
  for (const key of ['reply', 'flush', 'plan']) {
    const c = cond[key]
    if (!c || !c.text) continue
    const last = Number(c.lastShown) || 0
    if (last && round - last < every) continue
    lines.push(`⚠ ${c.text}`)
    updated[key] = { ...c, lastShown: round }
  }
  return { lines, state: { round, cond: updated } }
}
// 会话级覆盖设置。
//
// /mem:load / /mem:unload 的结果存这里——每条会话自己一份，互不影响，
// 进程重启也不丢。真正决定「这一条会话接不接入」的是这里。
//
// 为什么必须按会话分：常驻机上的会话是长期存在的，而「我现在要让这段
// 对话接入记忆库」是一个当下的判断，不该因为改了一次配置就让所有会话
// （包括别人的、临时的、试错的）统统开始落盘。
const SESS_DIR = process.env.ZERO_MEMCP_SESS_DIR || join(homedir(), '.zero-memcp', 'sessions')

// 注入标记：用来判断系统消息里是否已经有身份块，避免压缩后重复叠加。
const MARKER = '<!-- zero-memcp:identity -->'
// 纪律段的边界标记：幂等判断和人工核对都靠它。
const RULES_MARKER = '<!-- zero-rules -->'

// 常驻注入的正文。只保留这一档，不再有 full / minimal 的开关。
//
// 为什么删掉 full：全量身份（SKILL.md + law/）约 2.8KB，每轮都占位；
// 而实测它拦不住任何事——真正该拦的在工具层（mem 的动词与参数校验），
// 不在提示词里。身份名仍然用于 scopesFor() 决定读写分支与凭证，
// 只是不再把整份自我描述搬进上下文。
const MINIMAL_IDENTITY_TEXT =
  '你的身份、人格、记忆都在 mem 工具里（recall / grep / read）。' +
  '被问到你是谁、做什么、有什么规则时，先用 mem 查自己的记录再答；' +
  '不确定就说不确定，不要编造。'

// 常驻一行：告诉他们这里有东西可查，不命令他们先用它。
//
// 2026-10-28 主人的原则，我一直记着：「不要给限制性，这是原则。你东西好用
// 人家自然会用，为啥他跑去用 bash 用 rg 了，有人限制他非得用么？」
// 所以这行只报事实（有什么动词、查不到时怎么办），不下命令。
// 命令挡不住糟糕的工具，只会让绕路多一层。
const RECALL_FIRST_LINE =
  '【记忆入口】mem 里有 recall（联想）/ grep（精确词）/ read（读全文）。' +
  '说「不知道」之前，先在这三样里找过一遍；找过没找到就直接说没找到，' +
  '并说出你搜了什么词——这比给一个像答案的猜测有用。'

// 注入抬头：只说入口与「这段文字是什么」。
// 不再有 full 档的抬头——下面没有 2.8KB 的身份全文，照抄旧抬头就成了空话。
const MINIMAL_HEADER_TEXT = '记忆入口是 mem 工具；你的身份与规则在记忆库里，以它为准。'

// 可观测性：扩展跑在别人进程里，任何被 try/catch 吞掉的失败都只能是
// 「看起来没反应」。一行结构化日志是唯一能问出断在哪的办法。
// 默认开，ZERO_MEM_DEBUG=0 关；写失败绝不影响主流程。
const DBG_PATH = process.env.ZERO_MEM_DEBUG_PATH || '/workspace/.zero-mem-ext.log'
function dbg(tag, data = {}) {
  if (process.env.ZERO_MEM_DEBUG === '0') return
  try {
    appendFileSync(
      DBG_PATH,
      JSON.stringify({ t: new Date().toISOString(), tag, ...data }) + '\n',
    )
  } catch {}
}

const DEFAULTS = {
  endpoint: 'http://127.0.0.1:1729',
  recallTimeoutMs: 200,
  recallLimit: 3,
  // 分层记忆：按优先级排列的作用域列表，例如
  //   ["zero-agi@fact", "zero-agi@record", "zero-agi@thought"]
  //
  // 为什么是列表而不是一个 scope：记忆有层，层的价值不同。事实层是已经
  // 提炼过的结论，记录层是发生过什么，想法层是推理过程。一次查询不该
  // 平等地翻三层——上层有答案时，下层的正文只是噪声，还会把 top-N 名额
  // 从真正的结论上挤走。
  //
  // 顺序就是优先级，用 '||' 连成一条回落链：上层查到了就停，
  // 查不到才付下一层的代价。空列表表示不分层，走单次全局检索。
  recallScopes: [],
  // 默认**不接入**：打开一个 pi 会话不等于「里面是某个身份」。
  //
  // 主人定的原则：显式挂载才是他。/mem:load <身份名> 装载，/mem:unload 卸下。
  // 身份是一张能在若干项目里读写的凭证，默认发给每一个会话等于
  // 「随手开个 pi 就拿到他的记忆读写权」——那不是方便，是失控。
  //
  // 早先这里是 true，而 sessionEnabled 初始为 null 会回落到它，
  // 于是每个会话一开就被装上。这个默认值就是那个行为的来源。
  enabled: false,
  // 分层回落时每层最多取几条。比 recallLimit 略大，因为落空是常态。
  recallScopeLimit: 3,
  // 分层落点：不同性质的内容写进不同的分支。
  //
  // 为什么写入也要分层：读的时候按可信度分了三层，写的时候却全塞进一个
  // 平铺目录，那这套分层就只对历史数据成立，新对话立刻退化成一锅粥。
  // 读取的价值取决于写入时有没有保住「这是结论 / 这是原话 / 这是推演」
  // 这个区别。
  //
  //   recordScope：一问一答 + 思维链（同一轮的 q/a/t 都落这一个目录）
  //   factScope  ：compaction 摘要——Pi 压缩时产出的提炼结论
  //
  // 留空表示不分层，走 put 的默认落点（由服务端的 stream 策略决定）。
  recordScope: '',
  factScope: '',
  // recordThinking：记不记录思维链。
  //
  // 它早先是一个**落点**（thoughtScope），那是错的：一轮的 q/a/t 由
  // 同一次 putRound 用同一个 target 写出，思维链的落点根本不可能与
  // 问答不同。配成两个值只留一个后果——不一致时思维链静默落到另一棵树，
  // 而召回命中那片思维链时，它旁边没有问答。
  //
  // 所以这里只剩一个真问题：记，还是不记。体积是问答的 4~5 倍
  // （历史数据里 thinking 占全部正文的 71.7%），关掉它是最省的一刀。
  recordThinking: true,
  // 分层回落的总超时。比单次 recall 宽松：一次三层回落最多要做三次
  // 检索，200ms 会把正常查询误判成超时（超时=静默丢弃，看起来像没记忆）。
  recallLayerTimeoutMs: 2000,
  // 默认不在会话启动时自动同步。记忆是权利不是义务：默认听完就忘，
  // 用户 /mem:load 之后才每轮自动写；/mem:sync 任何时候都能手动补一次。
  syncSessionOnStart: false,
  // 身份（凭证名）：指向 tokens 表里的哪一张凭证。
  //
  // 身份由凭证决定，不由请求头决定：服务端一张凭证就是一个身份，
  // 它的能力与挂载范围在签发时定死。想换视角就换一张凭证——
  // 就像换一个数据库连接，而不是给同一个连接发一个"我现在是谁"的 header。
  //
  // 空表示用下面这张默认 token。
  identityName: '',
  // 默认凭证：服务端要求鉴权时必填。
  token: '',
  // 具名凭证表：{ "名字": "JWT" }。
  //
  // 一个身份一张凭证。服务端签发时就把能力与挂载范围写死了，
  // 这里只是把它们收在一处，方便按名字切换。
  tokens: {},
  // 资源变更唤醒策略。
  //
  //   mode: notify | continue | loop（都是配置，不是会话里的开关）
  //     notify   只累积；下一轮 context 注入一行提示，零额外 token（默认）
  //     continue 空闲时唤醒一轮，忽略自己写的（origin 过滤）
  //     loop     不过滤 origin —— 允许自激。必须配 maxChain 熔断
  //
  // 为什么默认 not notify 而不是 off：watch 已经写明了「关注哪几棵树」，
  // 再要求一个「打开」动作就是把同一件事说两遍——而且忘了打开的代价是
  // 静默错过，不会报错。配了 watch 就该 watch。
  //
  // cooldownMs 是两次唤醒之间的最小间隔；maxChain 是连续唤醒上限，
  // 达到即停（无人值守时防止无限烧 token）。loop 模式下链长跨轮累积。
  wake: {
    mode: 'notify',
    cooldownMs: 60000,
    maxChain: 0,
  },

  // 启动时自动登记的关注树：逗号分隔，例如 "daily@zero,notes@zero/team"。
  //
  // 它只影响一件事：`mem status` 会报出这些树「动了没有」。
  // 服务端不推送任何东西——没有长连接、没有后台唤醒，agent 想看得自己查。
  // 留空表示不登记；也可以随时用 `mem remind <tree>` 手动加。
  watch: '',
  // 压缩策略：false = 旧行为（摘要里只拼 marks，切点用 Pi 自己的
  // keepRecentTokens 窗口）；true = 按 mark 截断（切到最后一条 mark 之后
  // 的第一个 turn，只保留开场注入 + marks 原文 + 最近 1 轮原文）。
  //
  // 默认关。也可以用一个环境变量临时开：ZERO_MEMCP_MARK_CUT=1。
  // 出问题要退回旧行为，把开关置 false 即可，不需要改代码。
  markCut: false,

  // 小桌子（desk）：每轮拼进 system 的桌面块。
  //
  //   enabled：桌面块总开关（默认**开**；显式关 false / ZERO_MEMCP_DESK=0）
  //   water  ：水位订阅块（默认**开**；显式关 false / ZERO_MEMCP_WATER=0）
  //
  // 为什么不按机器特例：小桌子是这个插件的组成部分，不是某台机器上的实验。
  // 「默认关、本机开」= 两套默认值，必然漂移，且漂移只有踩到才知道。
  // 成本是每轮几百字节 system；显式关随时可用。
  desk: {
    enabled: true,
    water: true,
  },
  // 通道名（写进桌面坐标行）。留空按 cwd 推断：/bot/qq → qq，/bot/tieba → tieba。
  channel: '',
}

/** 把配置对象写成 TOML。只处理这份配置用到的形状：标量 / 数组 / 嵌套表。 */
export function stringifyTOML(obj, path = '') {
  const isTable = (v) => v !== null && typeof v === 'object' && !Array.isArray(v)
  const esc = (s) =>
    '"' +
    String(s)
      .replace(/\\/g, '\\\\')
      .replace(/"/g, '\\"')
      .replace(/\n/g, '\\n')
      .replace(/\t/g, '\\t')
      .replace(/\r/g, '\\r') +
    '"'
  const val = (v) => {
    if (typeof v === 'boolean') return v ? 'true' : 'false'
    if (typeof v === 'number') return String(v)
    if (typeof v === 'string') return esc(v)
    if (Array.isArray(v)) return '[' + v.map(val).join(', ') + ']'
    return esc(String(v))
  }
  const own = []
  const tables = []
  for (const [k, v] of Object.entries(obj || {})) {
    if (isTable(v)) continue
    own.push(`${k} = ${val(v)}`)
  }
  for (const [k, v] of Object.entries(obj || {})) {
    if (!isTable(v)) continue
    const full = path ? `${path}.${k}` : k
    tables.push('', `[${full}]`, stringifyTOML(v, full))
  }
  return [...own, ...tables].join('\n')
}

/** 最近一次真正读到的配置文件，供 status / 报错说明「这份配置从哪来」。 */
let lastConfigSources = []

async function loadConfig() {
  const merged = { ...DEFAULTS }
  const sources = []
  for (const cand of configCandidates()) {
    let raw
    try {
      raw = await readFile(cand.path, 'utf8')
    } catch {
      continue
    }
    let obj
    try {
      // 以 .json 结尾的配置仍然读 JSON。
      //
      // 为什么不能只认 TOML：这份配置曾经只有 JSON 一种形式，
      // 那些文件还在用户机器上（以及测试里现场写的）。
      // 只认 TOML 的后果不是「读不到配置」，而是**启动就报错**：
      // 一个旧格式的存在就能把扩展卡死。
      obj = /\.json$/i.test(cand.path) ? JSON.parse(raw) : parseTOML(raw)
    } catch (err) {
      // 配置文件写坏了必须可见：静默回落到默认值，表现是「我配的东西全没生效」，
      // 那种失败查起来比重启一次贵得多。
      throw new Error(`${cand.path}: ${err.message}`)
    }
    sources.push(cand)
    Object.assign(merged, obj)
  }
  lastConfigSources = sources
  return merged
}

/**
 * 当前会话锁定的身份名（对应 tokens 表里的键）。
 *
 * null = 尚未决定（回落到 cfg.identityName）；
 * ''   = 明确卸下（不再回落到全局身份，scopesFor 会得到空落点）；
 * 其它 = 已装载的身份名。
 *
 * 为什么是模块级变量而不是每次现取：身份在会话开始时定一次，
 * 之后整个会话都用它。中途能改的话，「我这条记忆是用哪个身份写的」
 * 就没有确定答案了。
 */
let activeIdentityName = null

/**
 * 取当前身份对应的分层落点与召回范围。
 *
 * 优先级：
 *   1. cfg.personas[activeName]  显式分身配置（权威）
 *   2. cfg.recordScope 等全局字段（单身份时代的旧配置兼容）
 *
 * 为什么不能全放全局字段：全局字段只有一份，而会话会换身份（/mem:load zero）。
 * 切了身份但落点没切，结果就是 zero 拿着 zero 的凭证往 weft@main.record 写——
 * 服务端挂载表当场以 missing w permission 拒绝，写入静默失败，
 * 表现是「简的对话一篇都没记下来」。
 *
 * 每个分身必须自成一套完整的认知闭环：
 *   - 自己的一问一答落到自己的 record
 *   - 自己的思维链落到自己的 thought
 *   - 自己的召回链路优先翻自己的记忆，其次才是跨分身只读层
 */
function scopesFor(cfg, identityName) {
  // 明确卸下（activeIdentityName === ''）：返回一片空落点。
  // /mem:unload 承诺「不记录、不丢弃」，这里若再回落到全局 recordScope，
  // 压缩那步会误以为有归档副本，把「没有落盘目标」的安全线绕过去。
  // 注意 null 与 '' 的区别：null 是「本会话还没决定」（回落到全局），
  // '' 是「已经在会话里明确卸下」。
  const explicitName = identityName === undefined || identityName === null ? activeIdentityName : identityName
  if (explicitName === '') {
    return { persona: '', recordScope: '', recordThinking: false, factScope: '', recallScopes: [] }
  }
  const name = identityName ?? activeIdentityName ?? cfg?.identityName ?? ''
  const p = (cfg?.personas && name && cfg.personas[name]) || null
  if (p) {
    return {
      persona: name,
      recordScope: p.recordScope || '',
      recordThinking: thinkingOn(p, cfg),
      factScope: p.factScope || '',
      recallScopes: splitScopes(p.recallScopes),
    }
  }
  // 旧单身份配置兼容
  return {
    persona: name || 'default',
    recordScope: cfg?.recordScope || '',
    recordThinking: thinkingOn(cfg, cfg),
    factScope: cfg?.factScope || '',
    recallScopes: splitScopes(cfg?.recallScopes),
  }
}

/**
 * 记不记思维链：新键 recordThinking，旧键 thoughtScope 当开关兼容。
 *
 * 旧配置里 thoughtScope 写的是落点（例如 "...:thought"）。那个值现在是
 * 死信息——一轮的 q/a/t 必须落同一个目录——但**非空**仍然表达了
 * 「当时是想记的」，所以按非空当 true，不让人升级配置时丢掉思维链。
 */
function thinkingOn(primary, fallback) {
  for (const src of [primary, fallback]) {
    if (!src) continue
    if (typeof src.recordThinking === 'boolean') return src.recordThinking
    if (typeof src.thoughtScope === 'string' && src.thoughtScope.trim()) return true
  }
  return false
}

/**
 * 把配置里的 scope 列表归一成**真正的**地址数组。
 *
 * 为什么需要它：文档里的回落链是 shell 写法
 *   recall $Q --scope A || recall $Q --scope B
 * 而有人会把这整条链原样粘进 config.json 的一个数组元素里：
 *   "recallScopes": ["A||B||C||D"]
 * 于是插件拿着 "A||B||C||D" 当一条地址去查，服务端解析出分支名
 * "main||BlackEggAI/zero@main.chat||…"，必然查不到——而失败被 catch 吞掉，
 * 表现为「检索这一层静默失效，回落继续往下走」，看起来一切正常。
 * 实测（3060 上简的配置）doctor 报：
 *   ✗ recallScopes: BlackEggAI/zero 上没有分支 main||BlackEggAI/zero@main.chat||…
 *
 * 所以在这里两种写法都认：数组多元素、或单个元素里带 ||。拆分后去空白、
 * 丢空项。这层容错比「要求配置必须写对」可靠——配置是手写的，而失败是静默的。
 */
export function splitScopes(list) {
  if (!Array.isArray(list)) return []
  const out = []
  for (const raw of list) {
    for (const part of String(raw == null ? '' : raw).split('||')) {
      const s = part.trim()
      if (s) out.push(s)
    }
  }
  return out
}

/** 取当前生效的凭证：具名凭证优先，否则默认凭证。 */
function tokenOf(cfg) {
  if (!cfg) return ''
  const name = activeIdentityName ?? cfg.identityName ?? ''
  if (name && cfg.tokens && cfg.tokens[name]) return cfg.tokens[name]
  return cfg.token || ''
}

/**
 * 从 JWT 里解出这张凭证自述的能力与挂载范围。
 *
 * 为什么在客户端解而不是问服务端：payload 本来就是明文（base64url），
 * 签名只保证它没被改过，不保证它保密。它是「这张凭证能做什么」的
 * 自我描述，让用户看见它不需要一次网络往返——而**看得见**很重要：
 * 一个说不清自己权限的系统，用户只会一直用最宽的那个。
 *
 * 只解码不验签是安全的：这里不做任何授权判断，
 * 真正的判据永远在服务端。伪造的 payload 只会让它自己看到一份假描述。
 */
function credentialInfo(token) {
  if (!token || typeof token !== 'string') return null
  const parts = token.split('.')
  if (parts.length !== 3) return null
  try {
    let p = parts[1].replace(/-/g, '+').replace(/_/g, '/')
    while (p.length % 4) p += '='
    const payload = JSON.parse(Buffer.from(p, 'base64').toString('utf8'))
    return {
      subject: payload.sub || '',
      cap: payload.cap || '',
      mount: payload.mount || [],
      // exp 是 Unix 秒。能提前知道过期，就不该等 401 才发现。
      exp: typeof payload.exp === 'number' ? payload.exp : 0,
      iat: typeof payload.iat === 'number' ? payload.iat : 0,
    }
  } catch {
    return null
  }
}

/**
 * 检查当前生效凭证是否已过期或即将过期。
 *
 * 返回 null 表示没问题；否则返回一句人话。
 *
 * 为什么要提前查：JWT 过期后服务端一律 401，而写入路径的错误会被
 * flush 的 catch 吃掉（只 emit 一个事件），用户看到的现象是
 * 「记忆莫名其妙不存了」。这里能读到 exp，就不该等到那时候。
 */
function credentialProblem(cfg) {
  const name = activeIdentityName ?? cfg.identityName ?? ''
  const token = (cfg.tokens && cfg.tokens[name]) || cfg.token || ''
  if (!token) return null // 服务端可能没开鉴权，不臆断
  const info = credentialInfo(token)
  if (!info) return '凭证不是可解析的 JWT，服务端会拒绝'
  if (!info.exp) return null // 没有 exp 的票（root 长期票）不判
  const now = Math.floor(Date.now() / 1000)
  if (info.exp <= now) {
    return `凭证${name ? ` "${name}"` : ''}已过期（${new Date(info.exp * 1000).toLocaleString()}），需要重新签发`
  }
  const leftH = Math.floor((info.exp - now) / 3600)
  if (leftH < 24) {
    return `凭证${name ? ` "${name}"` : ''}将在 ${leftH} 小时后过期，建议提前换一张`
  }
  return null
}

/**
 * 校验一张凭证能不能写进一个 scope。
 *
 * 为什么要交叉校验：personas 表和凭证挂载表是同一件事的两个说法——
 * 「这个人格的记忆存在哪」与「这张票能写哪」。它们不一致时，
 * 写入会在服务端被拒，而且是被 catch 吃掉、不报错的静默失败。
 * 与其等写入失败后再去查日志，不如挂载身份的那一刻就说清楚。
 *
 * 返回空数组表示通过，否则每个元素是一条人话错误。
 */
function validatePersonaScope(cfg, name) {
  const problems = []
  const token = (cfg.tokens && cfg.tokens[name]) || ''
  const info = credentialInfo(token)
  if (!info) {
    if (token) problems.push(`tokens.${name} 不是可解析的 JWT`)
    else problems.push(`tokens 里没有 ${name}`)
    return problems
  }

  const p = cfg.personas && cfg.personas[name]
  if (!p) {
    problems.push(`personas 里没有 ${name}：这个身份没有声明自己的记忆落在哪，写入会被服务端拒绝`)
    return problems
  }

  // 挂载表可能为空（root 凭证 = 全命名空间），此时不做限制。
  const mounts = Array.isArray(info.mount) ? info.mount : []
  if (!mounts.length) return problems

  const canWrite = (scope) => {
    if (!scope) return true
    // scope 形如 project@branch:path 或 project@branch/path
    const at = scope.indexOf('@')
    if (at < 0) return true
    const project = scope.slice(0, at)
    const rest = scope.slice(at + 1)
    const cut = rest.search(/[:/]/)
    const branch = cut < 0 ? rest : rest.slice(0, cut)
    return mounts.some((m) => {
      if (m.project !== project) return false
      // 挂载点没写分支 = 全分支
      if (m.branch && m.branch !== branch) return false
      const cap = m.cap || info.cap || ''
      // 落点由服务端补时间桶（put/record），所以查 x 而不是 w：
      // w 是「调用方自己指名路径」的 write，两者不是一种权限。
      return cap === '' || cap.includes('x')
    })
  }

  for (const key of ['recordScope', 'factScope']) {
    const scope = p[key]
    if (!scope) continue
    if (!canWrite(scope)) {
      problems.push(`${key} = ${scope} 超出凭证挂载表的写权限（服务端会拒写）`)
    }
  }
  return problems
}

/**
 * 把「有哪些身份可用」渲染成给人看的多行文本。
 *
 * 身份 = 一张凭证。服务端不接受请求头换身份，
 * 所以这里列出的是本地配好的凭证，不是某张凭证里的子选项。
 */
function renderIdentities(cfg, current) {
  const names = Object.keys(cfg.tokens || {}).sort()
  const lines = []

  const activeName = current === null || current === undefined ? (cfg.identityName || '') : current
  const activeTok = tokenOf(cfg)
  const info = credentialInfo(activeTok)

  lines.push(`当前身份: ${activeName || '（未装载）'}`)
  if (info) {
    lines.push(`  主体: ${info.subject}`)
    if (info.cap) lines.push(`  能力: ${info.cap}`)
    if (info.mount && info.mount.length) {
      lines.push('  挂载:')
      for (const m of info.mount) {
        const br = m.branch === '*' ? '所有分支' : m.branch || '默认分支'
        lines.push(`    ${(m.at || '/').padEnd(14)} → ${m.project} @ ${br}  [${m.cap || '-'}]`)
      }
    } else {
      lines.push('  挂载: 全命名空间')
    }
  } else {
    lines.push('  （没有凭证，或凭证不是 JWT）')
  }

  if (names.length) {
    lines.push('', `已配置的具名凭证（共 ${names.length} 个）:`)
    for (const name of names) {
      const mark = name === activeName ? ' ← 当前会话' : ''
      lines.push(`  ${name}${mark}`)
    }
    lines.push('', '装载：/mem:load <name>；卸下：/mem:unload')
  } else {
    lines.push('', '只配了默认凭证。想多身份，在 config.json 的 tokens 里加名字 → JWT。')
  }
  return lines.join('\n')
}

/**
 * 构造请求头：只带凭证，不带任何身份声明头。
 *
 * 服务端一张凭证就是一个身份，没有任何 header 能改变它。
 * 想换视角就换凭证（/mem:load <name>），而不是在同一张凭证上
 * 声明"我现在是谁"——那种设计把提权入口交给了任何能发 header 的东西。
 */
function authHeaders(cfg, extra = {}) {
  const h = { ...extra }
  const tok = tokenOf(cfg)
  if (tok) h.Authorization = `Bearer ${tok}`
  return h
}

/** 联想：短超时、失败静默。 */
async function recall(cfg, text) {
  const url = `${cfg.endpoint}/recall`
  const res = await fetch(url, {
    method: 'POST',
    headers: authHeaders(cfg, { 'content-type': 'application/json' }),
    body: JSON.stringify({ text, limit: cfg.recallLimit }),
    signal: AbortSignal.timeout(cfg.recallTimeoutMs),
  })
  if (!res.ok) throw new Error(`recall ${res.status}`)
  const body = await res.json()
  return Array.isArray(body.hits) ? body.hits : []
}

/** 取服务端状态（含 docs_indexed 逻辑时钟） */
async function fetchHealth(cfg) {
  const url = `${cfg.endpoint}/health`
  const res = await fetch(url, {
    headers: authHeaders(cfg),
    signal: AbortSignal.timeout(800),
  })
  if (!res.ok) throw new Error(`health ${res.status}`)
  return await res.json()
}

/** 读取本地保存的上次版本号 */
async function loadLastClock() {
  try {
    const d = JSON.parse(await readFile(CLOCK_FILE, 'utf8'))
    return typeof d.docs === 'number' ? d.docs : null
  } catch { return null }
}

/** 保存刚见到的版本号 */
async function saveClock(docs) {
  try {
    await mkdir(join(homedir(), '.zero-memcp'), { recursive: true })
    await writeFile(CLOCK_FILE, JSON.stringify({ docs, at: Date.now() }))
  } catch {}
}

/**
 * 对问答正文求 SHA256 前 8 位。
 *
 * 这是插件侧的水位指纹，只用来判断「本会话的这一轮写过没有」，
 * 不发给服务端。
 *
 * 曾经这里写着「与服务端写盘的 --hash8 判据保持一致」——那是错的：
 * 服务端从来没有 --hash8 参数，它的去重靠语义指纹（kind + session
 * + 正文 的 SHA-256，不含时间戳），与这个 8 位前缀无关。
 *
 * 换句话说：插件的水位是性能优化（少发几个请求），
 * 服务端的判重才是正确性保证。水位丢了只会重发，不会重复落盘。
 */
function checksumOf(text) {
  return createHash('sha256').update(text, 'utf8').digest('hex').slice(0, 8)
}

/** 读某会话的上传水位。没有就是 0（一条都还没写过）。 */
async function loadWatermark(sessionId) {
  if (!sessionId) return { idx: 0, thinkIdx: 0, hash: '', at: 0 }
  try {
    const raw = await readFile(join(WM_DIR, `${sessionId.replace(/[^a-zA-Z0-9._-]/g, '_')}.json`), 'utf8')
    const d = JSON.parse(raw)
    return {
      idx: Number(d.idx) || 0,
      thinkIdx: Number(d.thinkIdx) || 0,
      hash: String(d.hash || ''),
      at: Number(d.at) || 0,
    }
  } catch {
    return { idx: 0, thinkIdx: 0, hash: '', at: 0 }
  }
}

/**
 * 记下水位。只在写成功后调用——失败时水位不动，下次会从这里重放。
 *
 * 必须是合并写入，不能整体覆盖：记录层与想法层各有一个独立游标
 * （idx / thinkIdx）。整体覆盖会让「补思考」这一步把 record 的进度
 * 抹回 0，下一轮 sync 就把整场会话重写一遍——虽然有服务端判重兜底，
 * 但那意味着每次 sync 都白发几百个请求。
 */
async function saveWatermark(sessionId, patch) {
  if (!sessionId) return
  try {
    await mkdir(WM_DIR, { recursive: true })
    const file = join(WM_DIR, `${sessionId.replace(/[^a-zA-Z0-9._-]/g, '_')}.json`)
    const cur = await loadWatermark(sessionId)
    const next = { ...cur, ...patch, at: Date.now() }
    await writeFile(file, JSON.stringify(next))
  } catch {}
}

/** 读当前会话的个性化设置（覆盖全局配置） */
/**
 * deriveSessionId 从 ExtensionContext 里取出稳定的会话标识。
 *
 * Pi 的 ctx 上没有 sessionId 字段，真实位置是 ctx.sessionManager：
 *   - sessionId      ：字符串，最直接；
 *   - sessionFile    ：<ISO 时间戳>_<uuid>.jsonl，文件名里带 uuid；
 *   - getHeader()    ：老版本 API，保留作兼容。
 *
 * 三者按可靠性排序，逐个试。全都没有时返回空串——调用方会提示，
 * 而不是静默把设置写到 `.json` 这种共用文件名上。
 */
function deriveSessionId(ctx, isSub) {
  const sm = ctx?.sessionManager
  let base = ''

  const direct = typeof sm?.sessionId === 'string' ? sm.sessionId : ''
  if (direct) {
    base = direct
  } else {
    const headerId = (() => {
      try {
        const h = sm?.getHeader?.()
        return typeof h?.id === 'string' ? h.id : ''
      } catch {
        return ''
      }
    })()
    if (headerId) {
      base = headerId
    } else if (typeof sm?.sessionFile === 'string' && sm.sessionFile) {
      // 退路：从文件名里抠 uuid。
      const m = /([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})\.jsonl$/i.exec(sm.sessionFile)
      if (m) base = m[1]
    }
  }

  if (!base) return ''
  return isSub ? `sub:${base}` : base
}

async function loadSessionSetting(sessionId) {
  if (!sessionId) return {}
  try {
    const raw = await readFile(join(SESS_DIR, `${sessionId.replace(/[^a-zA-Z0-9._-]/g, '_')}.json`), 'utf8')
    return JSON.parse(raw)
  } catch {
    return {}
  }
}

/** 记下当前会话的个性化设置 */
async function saveSessionSetting(sessionId, patch) {
  if (!sessionId) return
  try {
    await mkdir(SESS_DIR, { recursive: true })
    const file = join(SESS_DIR, `${sessionId.replace(/[^a-zA-Z0-9._-]/g, '_')}.json`)
    const cur = await loadSessionSetting(sessionId)
    await writeFile(file, JSON.stringify({ ...cur, ...patch, updatedAt: Date.now() }))
  } catch {}
}

/**
 * 判断当前会话是不是子代理。
 *
 * 两个来源都要看：
 *   - sessionDir 落在 subagent-sessions / ephemeral-sessions 下（pi-web-ui 的约定）
 *   - 环境变量 PI_SUBAGENT 存在（供将来的显式标记）
 *
 * 拿不到 sessionDir 时返回 false：主会话注入是默认行为，
 * 宁可多注入一次，也不要因为读不到路径就让主会话失去身份。
 */
function isSubagent(ctx) {
  if (process.env.PI_SUBAGENT) return true

  // 踩过的坑：原本用 session header 里的 parentSession 判断，结果主会话
  // 因为「续接历史」也带 parentSession，被误判成子会话——身份不注入、
  // 记忆不落盘，而且完全不报错。parentSession 表示「这条会话从哪续来的」，
  // 和「我是不是被派出去干活的」是两件事。
  //
  // 现在只认明确的信号，未识别时按主会话处理：
  // 漏判子会话 = 多注入一份身份（浪费点 token）
  // 误判主会话 = 我没有身份（严重）
  // 两种错误的代价差得很远，所以往安全那边偏。
  const dir = ctx?.sessionManager?.getSessionDir?.() ?? ctx?.sessionManager?.sessionDir
  if (typeof dir === 'string' && /[\\/](subagent-sessions|ephemeral-sessions)[\\/]/.test(dir)) {
    return true
  }
  return false
}

/**
 * 调 zero-memcp 的记忆入口。唯一的 MCP 工具名是 MEM_TOOL，正文通过
 * vars/args 传递。
 *
 * 服务端的 /mcp 接口不接受 profile 参数；权限与视角完全来自 Bearer Token。
 */
// MEM_TOOL 是服务端 MCP 工具的**唯一**名字。
//
// 历史的坑：这个名字原来叫 term——那是底层协议（termcp）的名字，不是这个
// 工具的身份。人看到的一切早就叫 mem（pi 侧注册的工具名是 "mem"，
// /mem:* 命令、服务名 zero-memcp），只有打到服务端这一跳还写着 term。
// 服务端 v0.2.19 起把工具名改成 mem 且**不留兼容别名**，所以这一跳必须
// 跟着改：不改的话每一轮召回、每一次落盘都会收到
// `unknown tool: term (this service exposes only mem)`，而且只在真正调用的
// 时候才炸——启动、健康检查、身份注入全都正常，看起来一切都没问题。
//
// 收成一个常量：这个名字出现在两处（这里和服务端 mcp_tool.go），
// 再散落一次就会重演同一种漂移。
const MEM_TOOL = 'mem'

// termSession 由扩展工厂在会话启动时设置，供模块级 term() 读取。
// 不放在闭包里是因为 term 是模块级函数（bin/ 的脚本也用它）。
let termSession = ''

/** 设置当前会话标识（扩展工厂在 session_start 时调用）。 */
export function setTermSession(tag) {
  termSession = tag || ''
}

async function term(cfg, cmd, timeoutMs = 5000, vars = {}, args = []) {
  const rpcArgs = { cmd }
  if (vars && Object.keys(vars).length) rpcArgs.vars = vars
  if (args && args.length) rpcArgs.args = args

  const res = await fetch(`${cfg.endpoint}/mcp`, {
    method: 'POST',
    headers: authHeaders(cfg, {
      'content-type': 'application/json',
      // 会话标识：服务端把它写进资源变更事件的 origin 里，
      // 客户端据此判断「这次变更是不是我自己造成的」。
      ...(termSession ? { 'X-Memcp-Session': termSession } : {}),
    }),
    body: JSON.stringify({
      jsonrpc: '2.0',
      id: Date.now(),
      method: 'tools/call',
      params: { name: MEM_TOOL, arguments: rpcArgs },
    }),
    signal: AbortSignal.timeout(timeoutMs),
  })
  if (!res.ok) {
    // 401 是「凭证问题」，和其它 HTTP 错误不是一类事：
    // 前者需要换票，后者可能是网络或服务异常。混成 "mem 401" 让人
    // 无法判断该去做什么。
    if (res.status === 401 || res.status === 403) {
      const name = activeIdentityName || cfg.identityName || ''
      const hint = credentialProblem(cfg)
      throw new Error(
        `凭证被拒（HTTP ${res.status}）${name ? `：${name}` : ''}` +
          (hint ? ` — ${hint}` : ' — 检查 token 是否有效或已过期'),
      )
    }
    throw new Error(`${MEM_TOOL} ${res.status}`)
  }
  const body = await res.json()
  if (body.error) throw new Error(body.error.message || `${MEM_TOOL} failed`)
  if (body.result?.isError) {
    const content = body.result?.content
    throw new Error(Array.isArray(content) && content[0]?.text ? content[0].text : `${MEM_TOOL} failed`)
  }
  const content = body.result?.content
  return Array.isArray(content) && content[0]?.text ? content[0].text : ''
}

/** 写一条记忆。使用 put，正文通过 vars 安全传递。 */
// termCaller 把 term(cfg, cmd, timeout, vars) 适配成
// callTerm(cmd, vars, timeout)——插件内部的两种调用方式共用一个签名。
//
// 一轮一次写是多次 put，每一片都要拿到自己的返回值
// （落盘地址），所以不能像 putRecord 那样只返回一个字符串。
// atOfEntry 取一条会话条目的发生时刻。
//
// 重放时必须用它，不能用 now()：一次断网后的重放会把
// 整段历史记忆全部标成重放那一天，而时间是这个库唯一的
// 排序维度（日期/槽/轮次 id 全从它来）。
//
// 条目没带时间时退回 now()：宁可一条时间偏差，
// 也不能因为缺一个字段就丢一轮记忆。
function atOfEntry(entries, i) {
  const e = entries && entries[i]
  const raw = e && (e.timestamp || e.time || e.at || e.message?.timestamp)
  const d = raw ? new Date(raw) : null
  return d && !Number.isNaN(d.getTime()) ? d : new Date()
}

function termCaller(cfg) {
  return (cmd, vars, timeoutMs) => term(cfg, cmd, timeoutMs || 8000, vars)
}

async function putRecord(cfg, text, session, target) {
  const body = String(text || '').trim()
  if (!body) return ''
  // 落点与 @session 两个 token 之间必须有空格。
  //
  // 踩过的坑：早先写成 `${where}${tag}`，而 where 以 "/" 结尾，于是拼出
  // "zero-agi@record/2026-11-03/@<uuid>" —— 会话 id 被粘进路径，
  // 而 put 的会话识别要求 token 以 "@" 开头且不含 "/"，因此没被识别，
  // 结果是目录里多出一层 "@<uuid>"，且面板上无法按会话分组。
  // 用数组 join 拼，从形状上杜绝这类漏空格。
  // 语法是 termcp 原生的：正文只能是一个变量引用，绝不能拼进 cmd。
  //
  // 会话 id 不再进服务端：服务端不认「会话」这个概念，落点由 role 的
  // --land（或这里给的 target）决定。session 参数留着只为调用方签名稳定。
  const parts = ['put']
  if (target) parts.push(`${target}/`)
  parts.push('$TEXT')

  return term(cfg, parts.join(' '), 8000, { TEXT: body })
}

// 最终回复自动落盘：
//
// 每轮对话结束时，助手说出口的最终总结自动成为切片写入 daily/。
// 模型不需要记任何语法标记，用户也不需要催促记录。
// 过滤规则：必须是纯文本，过滤太短的过渡词（<40字）。
const TRANS_PREFIX = /^(好的|好，|我来|让我|我先|我来看|先看|正在|接下来|现在|我查|我试|稍等|嗯|收到)/

/** 从消息列表里收集助手说过的话。 */
function assistantTexts(messages) {
  const out = []
  for (const m of messages) {
    if (!m || m.role !== 'assistant') continue
    if (typeof m.content === 'string') {
      out.push(m.content)
      continue
    }
    if (Array.isArray(m.content)) {
      for (const p of m.content) {
        if (p && p.type === 'text' && typeof p.text === 'string') out.push(p.text)
      }
    }
  }
  return out
}

function latestUserText(messages) {
  for (let i = messages.length - 1; i >= 0; i--) {
    const m = messages[i]
    if (!m || m.role !== 'user') continue
    if (typeof m.content === 'string') return m.content
    if (Array.isArray(m.content)) {
      return m.content
        .filter((p) => p && p.type === 'text' && typeof p.text === 'string')
        .map((p) => p.text)
        .join('\n')
    }
  }
  return ''
}

/**
 * 按优先级分层召回：一条 DSL 链，上层查到就停。
 *
 * 为什么不是「查三次、拼起来」：那会把想法层的正文也塞进 prompt，
 * 而想法层是 2695 条推理过程，它靠体量就能把事实层的结论挤出 top-N。
 * 用 '||' 表达「上一层没答案才问下一层」，服务端执行时短路，
 * 既省 token 也省检索——层级的语义落在查询语言里，而不是插件里。
 *
 * 查询词走 vars，不拼进命令行：正文里可能有分号、换行、'--scope'，
 * 拼进去就成了语法的一部分。
 */
/**
 * 把任意文本变成 termcp 能吃的字面量查询词。
 *
 * 为什么不能直接用变量引用：recall/grep 的查询词在 position word 上，
 * 服务端明确拒绝 reference（"a reference fills a VALUE; it never becomes
 * part of the grammar. THIS ONE SITS in a positional word this verb does not
 * read"）。所以 `recall $Q --scope X` 永远发不出去——2026-11-15 实测，
 * 整条分层召回 100% 静默失败，而且返回的是一段错误 JSON，被下游当成
 * 「没有可注入的内容」丢掉，表现是「记忆里什么都没有」。
 *
 * 换字面量就可行：双引号包裹，内部转义反斜杠和双引号。实测十种输入
 * （单引号 / 双引号 / $ / 管道符 / 换行 / 反斜杠 / 中文问号 / 空串 /
 * 两者都有）全部通过。单引号包裹不行——查询里出现一个 ' 就打不开引号。
 */
function termQuote(s) {
  return '"' + String(s == null ? '' : s).replace(/\\/g, '\\\\').replace(/"/g, '\\"') + '"'
}

async function recallLayered(cfg, text) {
  const scopes = scopesFor(cfg).recallScopes
  if (!scopes.length) return null

  const q = termQuote(String(text || '').trim())

  // 一层一条请求，逐层短路由这里做，不靠服务端的 `||`。
  //
  // 为什么不用 `recall Q --scope A || recall Q --scope B`：
  //  1) 2026-11-15 实测，服务端 `||` 的短路判据是「上一条返回 2xx」，
  //     而「这个层里没有命中」也是 2xx——于是第一层空手而归也会短路掉
  //     后面所有层，分层召回退化成「永远只查第一层」。
  //  2) 链式输出的分块格式是 `TERM/1 200 OK\nVerb: recall\n\n…`，
  //     不是这里原来假设的 `[statement] …` 头，解析器一直没匹配上，
  //     所以就算有结果也被丢掉。
  // 一层一条还有额外的好处：能准确说出「哪一层命中的」，这是分层的意义。
  const tried = []
  for (const sc of scopes) {
    let out = ''
    try {
      out = String(await term(cfg, `recall ${q} --scope ${sc}`, cfg.recallLayerTimeoutMs))
    } catch (e) {
      // 单层失败不阻断其它层：宁可少一层，不要整轮召回全丢。
      tried.push({ scope: sc, hit: false, error: String(e && e.message ? e.message : e) })
      continue
    }
    const miss = !out.trim() || /^no matches under scope /.test(out.trim()) || out.includes('"error"')
    tried.push({ scope: sc, hit: !miss })
    if (!miss) return { scope: sc, body: out.trim(), tried }
  }
  return { scope: '', body: '', tried }
}

/**
 * 渲染分层召回结果。带上「来自哪一层」，因为层的可信度不同：
 * 事实层是提炼过的结论，记录层是当时说过的话，想法层是推演过程。
 * 不说清来源，模型会把一段推演当成结论用。
 */
function renderLayered(res, cfg) {
  if (!res || !res.body) {
    if (!res || !res.tried?.length) return ''
    const order = res.tried.map((t) => t.scope).filter(Boolean).join(' → ')
    return [
      '<recalled_memories>',
      `分层记忆（${order}）都已查过，没有命中。不要假设这些记忆里存在答案。`,
      '</recalled_memories>',
    ].join('\n')
  }
  const order = res.tried.map((t) => t.scope).filter(Boolean).join(' → ')
  return [
    '<recalled_memories>',
    `按优先级依次查了：${order}。下面是第一个命中的层（${res.scope}）的原文摘要。`,
    '事实层是提炼过的结论，记录层是当时的原话，想法层是推理过程——可信度不同，别混用。',
    '需要完整内容时用 read 展开地址；与本轮无关就忽略。',
    '',
    res.body,
    '</recalled_memories>',
  ].join('\n')
}

function renderHits(hits) {
  const lines = hits.map((h) => {
    const matched =
      Array.isArray(h.matched) && h.matched.length ? `（命中：${h.matched.slice(0, 4).join('、')}）` : ''
    return `- [${h.addr}] 相关度 ${Number(h.score).toFixed(2)}${matched}`
  })
  return [
    '<recalled_memories>',
    '以下是与本轮相关、但不在当前上下文里的记忆地址。需要细节时用 zero-memcp 的 read 工具展开；不需要就忽略这段。',
    ...lines,
    '</recalled_memories>',
  ].join('\n')
}

/**
 * 从一段文本里挖出记忆地址。
 *
 * 为什么用正则而不改 recall 的返回结构：联想有两条路（单层 global 返回
 * 结构化 hits，分层走 term 返回服务端原文），只有前者有 addr 字段。
 * 统一从渲染后的文本里挖，两条路只维护一份逻辑；挖不到也不算错，
 * 后面会退回到只给地址列表。
 */
const MEM_ADDR_RE = /[A-Za-z0-9._-]+(?:\/[A-Za-z0-9._-]+)*@[A-Za-z0-9._-]+(?::[A-Za-z0-9._/-]+)+/g

function extractAddrs(text) {
  const out = []
  const seen = new Set()
  for (const m of String(text || '').matchAll(MEM_ADDR_RE)) {
    const a = m[0]
    if (seen.has(a)) continue
    seen.add(a)
    out.push(a)
  }
  return out
}

/** 只放行形状干净的地址，挡住拼进 DSL 的任何可能。 */
function safeAddr(a) {
  const s = String(a || '')
  if (!/^[A-Za-z0-9._-]+(?:\/[A-Za-z0-9._-]+)*@[A-Za-z0-9._-]+(?::[A-Za-z0-9._/-]+)+$/.test(s)) return false
  // 地址是拿去调 read 的，不能让 `..` 混进来——服务端就算做了归一化，
  // 也不应该在客户端把这种形状当成合法地址往外发。
  return !s.split(/[\/:]/).includes('..')
}

/**
 * 把联想命中的前几篇直接读成正文，放进本轮上下文。
 *
 * 2026-11-16 主人的意见：只给地址等于把「去查」又丢回给模型，每轮都得
 * 自己再 read 一遍——而命中关系是扩展自己算的，它已经知道是哪几篇了。
 * 顺手读出来交过去，省掉一次往返。
 *
 * 四条约束：
 *  1. 只取前 2 篇，总字数封顶 budget。命中多不等于相关，塞满反而把
 *     真正的问题挤掉。
 *  2. 读失败静默跳过：记忆服务挂了不该让整轮对话失败。
 *  3. 截断要留痕，不假装那就是全文。
 *  4. 可以关：ZERO_MEM_HYDRATE=0。
 */
async function hydrateRecall(cfg, rendered, budget = 2000) {
  if (process.env.ZERO_MEM_HYDRATE === '0') return ''
  const addrs = extractAddrs(rendered).filter(safeAddr).slice(0, 2)
  if (!addrs.length) return ''

  const head =
    '<relevant_memories>\n下面几篇是按本轮提问自动取回的关联记忆正文，已经放进上下文了，不需要再 read。'
  let used = head.length
  const parts = []
  for (const addr of addrs) {
    const room = budget - used
    if (room < 300) break
    let body = ''
    try {
      body = String((await term(cfg, `read ${addr}`, 3000)) || '').trim()
    } catch {
      continue // 读不到就跳过，不打断这一轮
    }
    if (!body) continue
    const cut = body.length > room
    const slice = cut ? body.slice(0, room) + `\n…（还有 ${body.length - room} 字未展开）` : body
    used += slice.length
    parts.push(`### ${addr}\n${slice}`)
  }
  if (!parts.length) return ''
  return [head, ...parts, '</relevant_memories>'].join('\n\n')
}

// 思考层的切片与渲染直接复用导入工具的同一份实现。
//
// 为什么不自带一份：切片边界和 frontmatter 一旦两边写法不同，历史数据
// 与新对话就变成两个语料库——同一个 recall 里它们的 docLen、字段、
// 甚至能否被 parseSliceMeta 识别都会不一致。一条规则只应存在一处。
import { chunkThinking, putRound } from './bin/layer-import-lib.js'
import { WakePolicy, makeSessionTag, normPath, parseFrame, parseEntry, renderPending, renderWakePrompt, uriToAddr } from './bin/wake.js'

export default function zeroMemcp(pi) {

  // 事件上报必须不抛。
  //
  // 要防的具体故障（2026-11-20 实测，pi-web-ui + pi SDK v1.5.2）：
  // 会话被 newSession/fork/switchSession/reload 替换后，本扩展实例被判定
  // stale，此后对 pi.events 的任何调用都会抛
  //
  //   Error: This extension ctx is stale after session replacement or reload
  //     at ExtensionRunner.assertActive (…/extensions/runner.js:490)
  //     at Object.emit (…/extensions/loader.js:428)
  //
  // 而 `safeEmit(...)` 里的 ?. 只防 undefined，**不防调用时抛异常**。
  // 于是 settleWake 的第一行就把自己炸掉：唤醒事件到了、订阅也活着，
  // 却一次都没叫起来——表现为「对讲机发了消息，对方毫无反应」。
  //
  // 事件上报是观测手段，不是目的。观测失败绝不能连累它观测的那件事。
  function safeEmit(name, payload) {
    try {
      pi?.events?.emit?.(name, payload)
    } catch {
      // stale 实例：这一次上报丢了，但唤醒流程继续走。
    }
  }

  // 发消息同理：stale 的 pi 上调用会抛，必须兜住并把原因说出来。
  // 返回 true 表示确实投出去了，false 表示这一代实例已经失效。
  function safeSend(msg, opts) {
    try {
      if (typeof pi?.sendUserMessage !== 'function') return false
      pi.sendUserMessage(msg, opts)
      return true
    } catch (err) {
      wakeDbg(`sendUserMessage failed: ${String(err)}`)
      return false
    }
  }

  let cfgPromise = loadConfig()

  // 联想只在用户文本变化时重算：同一个 run 里工具循环会反复触发 context。
  let recallKey = null
  let recallHits = []
  // 连接状态。用来判断「恢复」这个事件：上一轮不可达、这一轮可达。
  // 单看「可达」没有意义，只有从 false 翻到 true 才是重连。
  let lastHealthy = null

  // 会话级的开关：子代理整个生命周期都不注入、不联想。
  let skip = false

  // 本条会话的记忆库接入开关。null 表示跟随全局 config.enabled（通常为 true）。
  //
  // 核心原则（主人定）：不再有独立的 on/off 与 mode 档位。
  // /mem:load <name> 装载身份（= 接入记忆库 + 绑定身份 + 自动记录 + 压缩丢弃四合一，sessionEnabled = true）；
  // /mem:unload 卸下身份（= 完全关闭，不注入、不召回、不自动记录，压缩走原生，sessionEnabled = false）。
  let sessionEnabled = null

  /** 当前会话是否接入了记忆库。load 后为 true，unload 后为 false，默认跟随全局 cfg.enabled。 */
  const isSessionEnabled = (cfg) => {
    return sessionEnabled !== null ? Boolean(sessionEnabled) : Boolean(cfg?.enabled)
  }

  /** 把 mem 工具拉进 / 摘出激活集。
   *
   *  为什么需要运行时开关：工具注册发生在扩展加载那一刻，那时还不知道这条
   *  会话接不接入（sessionEnabled 要等 session_start 从会话设置里恢复）。
   *  注册成激活 → 每个新会话都有一个会推销自己的 mem，模型看到就去调，然后
   *  被未接入检查拒掉；注册成不激活 → 必须有人在「接入那一刻」把它打开，
   *  打开的人就是 /mem:load 和 session_start 的恢复逻辑。
   */
  function setMemToolActive(on) {
    try {
      const cur = pi.getActiveTools?.() || []
      const has = cur.includes('mem')
      if (on && !has) pi.setActiveTools?.([...cur, 'mem'])
      else if (!on && has) pi.setActiveTools?.(cur.filter((t) => t !== 'mem'))
    } catch {
      // 工具表操作失败不能连累会话：宿主版本不支持，或扩展已 stale。
    }
  }

  // 压缩保留标记（本地拦截管理，不走服务端）。
  //
  // 结构：{ [sessionId]: [{ id, text, at }] }
  // 规则：
  //   - 按 sessionId 分组，跨压缩累积，直到 unmark。
  //   - 总长上限 8KB：防止模型把大量内容标成 mark 导致压缩失效。
  async function loadMarksFile() {
    try {
      const raw = await readFile(MARKS_FILE, 'utf8')
      const d = JSON.parse(raw)
      return d && typeof d === 'object' ? d : {}
    } catch {
      return {}
    }
  }

  async function saveMarksFile(data) {
    try {
      await mkdir(dirname(MARKS_FILE), { recursive: true })
      await writeFile(MARKS_FILE, JSON.stringify(data, null, 2) + '\n', 'utf8')
    } catch (err) {
      dbg('save_marks_error', { err: String(err) })
    }
  }

  async function getSessionMarks(sid) {
    if (!sid) return []
    const all = await loadMarksFile()
    const list = all[sid]
    return Array.isArray(list) ? list : []
  }

  function marksTotalBytes(list) {
    let bytes = 0
    for (const m of list) {
      bytes += Buffer.byteLength(String(m?.text || ''), 'utf8')
    }
    return bytes
  }

  async function addSessionMark(sid, text, pos) {
    if (!sid) throw new Error('未获取到会话 id，无法保存标记')
    const trimmed = String(text || '').trim()
    if (!trimmed) throw new Error('标记文本不能为空')
    const addBytes = Buffer.byteLength(trimmed, 'utf8')
    const all = await loadMarksFile()
    const list = Array.isArray(all[sid]) ? [...all[sid]] : []
    const curBytes = marksTotalBytes(list)
    if (curBytes + addBytes > MARKS_MAX_BYTES) {
      const curKB = (curBytes / 1024).toFixed(1)
      const maxKB = (MARKS_MAX_BYTES / 1024).toFixed(0)
      throw new Error(`标记总长超出 ${maxKB}KB 上限（当前已用 ${curKB}KB，新标记 ${(addBytes / 1024).toFixed(1)}KB）。请先使用 'mem unmark <id>' 清理旧标记。`)
    }
    // 分配下一个编号，形如 m1, m2
    let maxNum = 0
    for (const m of list) {
      const match = /^m(\d+)$/.exec(m.id || '')
      if (match) {
        const n = parseInt(match[1], 10)
        if (n > maxNum) maxNum = n
      }
    }
    const id = `m${maxNum + 1}`
    // 位置：这条标记落在会话的哪一段（entryId = 打标记时的叶子条目）。
    //
    // 为什么必须记：压缩的水位线是「最后一条 mark」。没有位置只知道「标过
    // 什么」，不知道「标在哪里」，也就没法判断哪一段之后可以丢。
    // 取不到就写 null——位置是增强，不能因为它取不到就不让 mark 成功。
    const entry = {
      id,
      text: trimmed,
      at: Date.now(),
      entryId: pos?.entryId ?? null,
      entryIdx: Number.isInteger(pos?.entryIdx) ? pos.entryIdx : null,
    }
    list.push(entry)
    all[sid] = list
    await saveMarksFile(all)
    return entry
  }

  async function removeSessionMark(sid, idOrAll) {
    if (!sid) throw new Error('未获取到会话 id')
    const all = await loadMarksFile()
    const list = Array.isArray(all[sid]) ? all[sid] : []
    if (idOrAll === 'all') {
      const count = list.length
      delete all[sid]
      await saveMarksFile(all)
      return { count, clearedAll: true }
    }
    const idx = list.findIndex((m) => m.id === idOrAll)
    if (idx < 0) {
      throw new Error(`未找到标记 ${idOrAll}`)
    }
    const removed = list.splice(idx, 1)[0]
    all[sid] = list
    await saveMarksFile(all)
    return { count: 1, removed }
  }

  /**
   * 当前会话的「位置」——这条 mark 落在会话的哪一段。
   *
   * 取不到就返回 null 字段：位置是增强，不能因为它取不到就不让 mark。
   */
  function currentMarkPosition() {
    try {
      const leafId = leafGetter ? leafGetter() : null
      if (!leafId) return { entryId: null, entryIdx: null }
      const entries = entriesGetter ? entriesGetter() : []
      const idx = Array.isArray(entries) ? entries.findIndex((e) => e?.id === leafId) : -1
      return { entryId: leafId, entryIdx: idx >= 0 ? idx : null }
    } catch {
      return { entryId: null, entryIdx: null }
    }
  }

  /**
   * 会话条目的可读正文：只取 message / custom_message 的 content。
   *
   * 用来做两件事：估算保留段的 token、判断某条 mark 是否已经原样出现在
   * 保留段里（已经在里面就不能再拼一遍，否则同一段话占两份上下文）。
   */
  function entryText(entry) {
    const out = []
    const push = (c) => {
      if (typeof c === 'string') {
        out.push(c)
      } else if (Array.isArray(c)) {
        for (const part of c) {
          if (!part) continue
          if (typeof part.text === 'string') out.push(part.text)
          else if (part.type === 'toolCall') out.push(JSON.stringify(part.arguments ?? part.input ?? {}))
        }
      }
    }
    push(entry?.message?.content)
    if (entry?.type === 'custom_message') push(entry?.content)
    return out.join('\n')
  }

  /**
   * 最后一个 turn 的起点下标（user 消息）。
   *
   * 为什么切点只能落在 user 消息：tool_call 与它的 tool_result 在同一个
   * turn 里，切在 turn 边界就不可能留下孤立的 tool_result。Pi 文档也把
   * 「cut point 绝不落在 tool result 上」写成硬规则。
   */
  function lastTurnStartIndex(entries) {
    for (let i = entries.length - 1; i >= 0; i--) {
      const e = entries[i]
      if (e?.type === 'message' && e.message?.role === 'user') return i
    }
    return -1
  }

  /**
   * 按「水位线 = 最后一条 mark」算压缩的切点与摘要。
   *
   * 主人的算法（2026-11-22 定）：
   *   压缩后上下文 = [开场注入] + [marks 原样] + [最近 1 轮原文] + [当前输入]
   * 水位线之前的内容由 marks 代表（该记的已经记下了），水位线之后的闲聊
   * 与探索过程直接丢，不再让模型写摘要。
   *
   * 返回 null = 这条路径不适用（没有 mark / 没有可丢的内容），调用方回落到
   * Pi 原生切点，也就是旧行为。返回 { skip } = 保留段超预算，同样回落。
   *
   * opts: { keepRecentTokens, scope, at }
   */
  function planMarkCut(entries, marks, opts = {}) {
    if (!Array.isArray(entries) || entries.length === 0) return null
    if (!Array.isArray(marks) || marks.length === 0) return null

    const cutIdx = lastTurnStartIndex(entries)
    // 第一轮就没什么可丢：切点没有意义，交回原生。
    if (cutIdx <= 0) return null

    const kept = entries.slice(cutIdx)
    const keptText = kept.map(entryText).join('\n')
    // 保留段预算：一个 turn 里一次 read/bash 的输出就可能几十 KB。
    // 超了不逞强——往前多切会把 tool_call 与它的结果拆开，所以这里整条
    // 路径让位给原生切点，而不是自己硬切。
    const budget = Number(opts.keepRecentTokens) > 0 ? Number(opts.keepRecentTokens) : 20000
    const keptTokens = Math.ceil(keptText.length / 4)
    if (keptTokens > budget) {
      return { skip: 'kept_over_budget', keptTokens, budget }
    }

    // 水位线 = 最后一条 mark（主人的算法），不是「最后一条带位置的 mark」。
    // 位置取不到（老数据 / 上次压缩后条目已被丢弃）时 waterIdx 记 -1，
    // 摘要照拼——mark 的内容不能因为定位不到就丢。
    const water = marks[marks.length - 1]
    const waterIdx = water?.entryId ? entries.findIndex((e) => e?.id === water.entryId) : -1

    // 已经在保留段里原样出现的 mark 不再拼一遍：重复等于同一段话占两份
    // token，模型还会当成两件不同的事。
    const keptMarks = []
    const alreadyKept = []
    for (const m of marks) {
      const text = String(m?.text || '').trim()
      if (!text) continue
      if (keptText.includes(text)) alreadyKept.push(m.id)
      else keptMarks.push({ id: m.id, text })
    }

    const parts = []
    if (keptMarks.length) {
      parts.push('## 标记保留（mem mark 原样保留，本次压缩没有调模型）')
      for (const m of keptMarks) {
        parts.push(`### ${m.id}`, '', m.text, '')
      }
    }
    const dropped = cutIdx
    // 「其中水位线之后 N 条」数的必须是**被丢弃的**条目。
    // 早先写成 entries.length - 1 - waterIdx，把保留的最近一轮也算进去了，
    // 同一条摘要里「丢了多少」和「水位线之后多少」互相矛盾。
    const afterWater = waterIdx >= 0 ? Math.max(0, cutIdx - 1 - waterIdx) : null
    const at = opts.at || new Date().toISOString()
    const where = opts.scope || '（未配置落点）'
    const waterLabel = water
      ? `${water.id}${waterIdx >= 0 ? `，位于会话第 ${waterIdx + 1} 条` : '（位置已不可定位）'}`
      : '（无）'
    parts.push('## 压缩说明', '')
    parts.push(`水位线 = 最后一条 mark（${waterLabel}）`)
    parts.push(
      `本段之前的 ${dropped} 条会话条目已在压缩时丢弃` +
        (afterWater ? `（其中水位线之后 ${afterWater} 条）` : '') +
        `；原文已归档到 ${where}（${at}）。需要细节时用 mem recall / grep / read 从这里取回。`,
    )
    if (alreadyKept.length) {
      parts.push(`${alreadyKept.join('、')} 已在保留的最近一轮原文里，不重复拼接。`)
    }
    if (!keptMarks.length) {
      parts.push('', '（本次压缩前没有 mark 任何内容；只保留了这条归档记录。）')
    }

    return {
      firstKeptEntryId: entries[cutIdx].id,
      summary: parts.join('\n'),
      stats: {
        cutIdx,
        dropped,
        waterIdx,
        water: water ? water.id : null,
        afterWater,
        keptTokens,
        keptMarks: keptMarks.map((m) => m.id),
        alreadyKept,
      },
    }
  }

  /**
   * 本次压缩真正在上下文里的条目列表。
   *
   * 为什么不用 branchEntries：那是整条分支（含已被上次压缩丢掉的旧条目），
   * 拿它数「丢了多少条」会越压越大。优先问会话要当前上下文视图
   * （buildContextEntries 已经应用过上次压缩），拿不到再回落分支列表。
   */
  function contextEntriesFor(event, ctx) {
    try {
      const list = ctx?.sessionManager?.buildContextEntries?.()
      if (Array.isArray(list) && list.length) return list
    } catch {}
    return Array.isArray(event?.branchEntries) ? event.branchEntries : []
  }

  /**
   * 压缩策略开关。默认关。
   *
   * 优先级：环境变量 > 配置文件 > 默认关。
   * 为什么环境变量最高：DEFAULTS 里永远有 markCut:false，若配置优先，
   * 环境变量这条「临时开一次」的路就被默认值堵死了。
   */
  function markCutEnabled(cfg) {
    const env = String(process.env.ZERO_MEMCP_MARK_CUT || '').trim().toLowerCase()
    if (env === '1' || env === 'true' || env === 'on') return true
    if (env === '0' || env === 'false' || env === 'off') return false
    return cfg?.markCut === true
  }

  // 已落盘的记忆（按内容哈希去重），避免同一句被反复写入。
  const seenMemories = new Set()

  // 当前会话 id，随切片一起写进 frontmatter，供面板分组。
  let sessionId = ''

  // 取「本会话消息列表」的闭包。
  let entriesGetter = null
  // 取「本会话当前叶子条目 id」的闭包。
  //
  // mark 要记下「这条标记落在会话的哪一段」，压缩时的水位线靠它定位。
  // 和 entriesGetter 一样是 session_start 里现挂的闭包：会话换代后旧闭包
  // 指向已作废的 ctx，所以每次 session_start 都要重挂。
  let leafGetter = null

  /**
   * 取身份块：统一只用 minimal，不再去服务端拉 SKILL.md / law/ 全文。
   *
   * 主人拍板的设计：full 注入每轮 2.8KB，实测拦不住任何事——真正该拦的
   * 在工具层（mem 的动词与参数校验），不在提示词里。身份名仍然用于
   * scopesFor() 决定读写分支与凭证，只是不再把整份自我描述搬进上下文。
   *
   * 保留这个函数而不是把常量散到各处：注入点有两处，一个入口好核对。
   */
  async function ensureIdentity() {
    return MINIMAL_IDENTITY_TEXT
  }

  const resetPerRun = () => {
    recallKey = null
    recallHits = []
  }

  // 会话级彻底清空：新会话不该继承上一个会话的任何残留。
  // abortedTurn 尤其危险——上一个会话最后一句若被 abort，标志会留成 true，
  // 新会话第一轮即使正常完成也会被 agent_end 当成 abort 丢掉。
  const resetPerSession = () => {
    resetPerRun()
    abortedTurn = false
    pendingAnswer = ''
    turnUserText = ''
  }

  // ── 资源变更订阅与唤醒 ────────────────────────────────────
  //
  // zero-memcp 用标准 MCP 的 subscriptions/listen 推送「记忆树变了」。
  // 这里是客户端侧：开流、解析、按策略决定要不要让 agent 知道。
  //
  // 策略必须显式（见 bin/wake.js）：写入会推进分支头，推进会产生事件，
  // 事件会唤醒写入者。默认当 bug 处理（过滤自己），但 loop 模式下
  // 它是**特性**——写一条 TODO 就继续干活，直到 maxChain 熔断。

  let sessionTag = ''
  let stopListen = null
  let wakePolicy = new WakePolicy({ mode: 'off' })

  // 唤醒路径的调试输出。默认静默：正常运行时不该有噪音。
  // 唤醒路径的调试输出：默认落结构化日志文件，ZERO_MEMCP_DEBUG 时额外打 stderr。
  //
  // 早先只认 env，而容器里没人设这个变量——于是"订阅没建立 / 事件被过滤 /
  // 结算没执行"三种完全不同的故障在外部表现一模一样：什么都没发生。
  const wakeDbg = (m) => {
    dbg('wake', { m })
    if (process.env.ZERO_MEMCP_DEBUG) process.stderr.write(`[zero-memcp:wake] ${m}\n`)
  }

  // 关注标记同时用于 status 与订阅 URI 构造。
  async function anchorWatchedTrees(cfg) {
    const list = String(cfg.watch || '')
      .split(',')
      .map((x) => x.trim())
      .filter(Boolean)
    if (!list.length) return
    for (const addr of list) {
      try {
        await term(cfg, `remind ${addr}`, 3000)
      } catch (err) {
        safeEmit('zero-memcp:anchor-error', { addr, message: String(err) })
      }
    }
  }

  /**
   * 把 project@branch[/path] 转成 memcp:// 资源 URI。
   *
   * 项目名必须 percent-encode：它本身含斜杠（"BlackEggAI/zero"），
   * 而 URI 用斜杠当分隔符。不转义会解析成 project="BlackEggAI"
   * branch="zero" path="main.record"，服务端直接 403。
   */
  function toResourceURI(addr) {
    const at = addr.indexOf('@')
    if (at < 0) return ''
    const project = addr.slice(0, at)
    let rest = addr.slice(at + 1)
    // branch[:/]path → branch/path
    rest = rest.replace(':', '/').replace(/\/+$/, '')
    const slash = rest.indexOf('/')
    const branch = slash < 0 ? rest : rest.slice(0, slash)
    const tail = slash < 0 ? '' : rest.slice(slash)
    return `memcp://${encodeURIComponent(project)}/${encodeURIComponent(branch)}${tail}`
  }

  /**
   * 打开 subscriptions/listen 事件流。
   *
   * 用 fetch 直接开：扩展本来就是自己发 MCP 请求的（term 就是这么做的），
   * 不需要经过 Pi 的 MCP 适配器——那条路径的 notification 只转给 UI。
   */
  function startListen(cfg) {
    stopListen?.()
    wakeDbg(`startListen mode=${cfg.wake?.mode} watch=${JSON.stringify(cfg.watch)}`)
    stopListen = null
    if (!cfg.enabled) return
    // 默认 notify：watch 写了谁就 watch 谁，不再要求先「打开」。
    // off 仍然认——那是显式关掉整条订阅（用它换静默）。
    const mode = cfg.wake?.mode || 'notify'
    if (mode === 'off') return

    const uris = String(cfg.watch || '')
      .split(',')
      .map((x) => x.trim())
      .filter(Boolean)
      .map(toResourceURI)
      .filter(Boolean)
    if (!uris.length) {
      safeEmit('zero-memcp:wake-error', {
        message: 'wake mode is on but config.watch is empty: no tree will ever notify',
      })
      return
    }

    // 一个会话只留一条监听。
    //
    // 实测 2026-11-11 13:27 / 13:44：每次都是一条 ingest 跟着另一条 ingest，
    // 然后 dedupe 吞掉一份——那是同一个会话被加载了两次，各自订了一遍。
    // 去重是补丁，两条连接才是根。锁带心跳：持有者死了 30 秒后自动让位。
    const LISTEN_LOCK = join(homedir(), '.zero-memcp', `listen-${sessionId || 'anon'}.lock`)
    let gotLock = false
    try {
      if (Date.now() - statSync(LISTEN_LOCK).mtimeMs > 30000) unlinkSync(LISTEN_LOCK)
    } catch {}
    try {
      writeFileSync(LISTEN_LOCK, String(process.pid), { flag: 'wx' })
      gotLock = true
    } catch {}
    if (!gotLock) {
      wakeDbg('listen skipped: another instance of this session holds the lock')
      return
    }
    const lockBeat = setInterval(() => {
      try { writeFileSync(LISTEN_LOCK, String(process.pid)) } catch {}
    }, 10000)
    lockBeat.unref?.()

    let closed = false
    let abortCtrl = null
    let retryDelay = 2000

    const connect = async () => {
      if (closed) return
      abortCtrl = new AbortController()
      try {
        const res = await fetch(`${cfg.endpoint}/mcp`, {
          method: 'POST',
          headers: authHeaders(cfg, {
            'content-type': 'application/json',
            Accept: 'text/event-stream',
            'X-Memcp-Session': sessionTag,
          }),
          body: JSON.stringify({
            jsonrpc: '2.0',
            id: `listen-${sessionTag}`,
            method: 'subscriptions/listen',
            params: { notifications: { resourceSubscriptions: uris } },
          }),
          signal: abortCtrl.signal,
        })
        if (!res.ok) throw new Error(`listen ${res.status}`)
        dbg('wake_listen', { ok: true, uris })
        retryDelay = 2000

        const reader = res.body.getReader()
        const decoder = new TextDecoder()
        let buf = ''
        for (;;) {
          const { value, done } = await reader.read()
          if (done) break
          buf += decoder.decode(value, { stream: true })
          const parts = buf.split('\n\n')
          buf = parts.pop()
          for (const part of parts) {
            const { events } = parseFrame(part + '\n\n')
            if (!events.length) continue
            handleResourceEvents(cfg, events)
          }
        }
      } catch (err) {
        if (err && err.name === 'AbortError') return
        dbg('wake_listen_error', { message: String(err) })
        if (process.env.ZERO_MEMCP_DEBUG) {
          process.stderr.write(`[zero-memcp] listen 断开: ${err}\n`)
        }
      }
      if (!closed && abortCtrl && !abortCtrl.signal.aborted) {
        // 抖动：服务端重启时所有会话会在同一毫秒重连。
        const jitter = retryDelay * 0.25 * (Math.random() * 2 - 1)
        setTimeout(connect, Math.max(500, Math.round(retryDelay + jitter)))
        retryDelay = Math.min(retryDelay * 2, 60000)
      }
    }

    connect()

    // 心跳：只要这个会话活着，它就一直是这些源的归属。
    //
    // 不续的话，十分钟没有消息就会被一个新开的空会话判成"前任已死"然后接管——
    // 那个会话没有历史，接到 @ 之后只能从零开始翻系统。归属要在活着的时候
    // 一直声明，而不能只在收到消息的那一刻声明。
    for (const u of uris) claim(u, sessionId)
    if (!ownerBeatTimer) {
      ownerBeatTimer = setInterval(() => {
        // amOwner() 内部会登记自己并续心跳，所以非归属会话也照样"活着"，
        // 只是不去认领——否则它过期之后，归属会话一死就没人接得住。
        if (!amOwner()) return
        for (const u of uris) { claim(u, sessionId); beat(u, sessionId) }
      }, 20000)
      ownerBeatTimer.unref?.()
    }

    let sockServer = null
    const WAKE_SOCK_PATH = join(homedir(), '.qq-mcp', 'wake.sock')
    try {
      mkdirSync(join(homedir(), '.qq-mcp'), { recursive: true })
      try { unlinkSync(WAKE_SOCK_PATH) } catch {}
      sockServer = net.createServer((c) => {
        let buf = ''
        c.on('data', (d) => {
          buf += d
          const lines = buf.split('\n')
          buf = lines.pop()
          for (const l of lines) {
            if (!l.trim()) continue
            try {
              const p = JSON.parse(l)
              // 外部来源直接触发扩展：带 text 的报文不走记忆体，
              // 也不需要一条记忆地址——它就是一条消息，直接送进来。
              if (p && typeof p.text === 'string' && p.text.trim()) {
                // 走进程级中枢的当前代，而不是本闭包这一代。
                //
                // 实测（2026-11-16 13:11/13:25）：socket 收到消息 → 日志有
                // `external inject` → 但 `external flush ok` 永远不出现，
                // 消息静静躺在 backlog 里，直到别的路径（HTTP）碰巧触发一次
                // 冲刷才出来——主人那条「你现在收得到么」迟到 22 分钟。
                // 原因是 maybeFlushExternal 里那道 `st.inject !== injectExternal`
                // 的闸：socket listener 属于旧代，它的 injectExternal 不是中枢
                // 现在的投递目标，于是自己把自己挡在门外，而且**静默**。
                // HTTP 那条路一直是读 hub.inject 的，所以它从不出这个问题。
                // 修法只有一句：socket 也读中枢，别用闭包里那代。
                const hubInject = wakeHub().inject
                wakeDbg(`external inject: ${String(p.source || '?')} via=${hubInject ? 'hub' : 'local'}`)
                if (hubInject) hubInject(p)
                else injectExternal(p)
                continue
              }
              const raw = String(p.path || p.name || '')
              // 地址里的分隔符和广播事件不一致会影响去重：广播是
              // 2026-11-12@215053.md，落盘是 2026-11-12/215053.md。
              // 这里先改回广播的写法，让两条路对同一条消息算出同一个键，
              // 否则 socket 叫一次、广播再叫一次。
              const path = raw.replace(/\/(\d{4}-\d{2}-\d{2})\//, '/$1@')
              if (!path) continue
              wakeDbg(`socket wake: ${path}`)
              handleResourceEvents(cfg, [{ uri: uris[0], path }])
            } catch {}
          }
        })
        c.on('error', () => {})
      })
      sockServer.listen(WAKE_SOCK_PATH, () => {
        sockServer.unref?.()
        wakeDbg(`direct wake socket listening at ${WAKE_SOCK_PATH}`)
      })
      sockServer.on('error', (err) => {
        wakeDbg(`direct wake socket error: ${err.message}`)
      })
    } catch {}

    stopListen = () => {
      closed = true
      if (ownerBeatTimer) { clearInterval(ownerBeatTimer); ownerBeatTimer = null }
      clearInterval(lockBeat)
      try { unlinkSync(LISTEN_LOCK) } catch {}
      try { unlinkSync(WAKE_SOCK_PATH) } catch {}
      try { sockServer?.close() } catch {}
      try { abortCtrl?.abort() } catch {}
    }
  }

  /**
   * 事件到达：只设 flag，绝不在这里唤醒。
   *
   * agent 正忙时它这一轮自己会看到提示；已停稳时由 settleWake 拉起。
   * 「一个事件一次唤醒」是自激的根源，这里从机制上排除了它。
   */
  function handleResourceEvents(cfg, events) {
    // 只处理归属于本会话的源。别的会话负责的源，这里静默跳过——
    // 叫醒它等于让它俩抢同一件事，还各丢一份缓存。
    // 不是负责的会话，连看都不要看：抢到一条消息的空会话只会浪费一轮。
    if (!amOwner()) {
      wakeDbg('skip: not the elected owner')
      return
    }
    const mine = events.filter((e) => claim(e.uri, sessionId))
    if (mine.length !== events.length) {
      wakeDbg(`owner-filter total=${events.length} mine=${mine.length}`)
    }
    if (!mine.length) return
    const r = wakePolicy.ingest(mine)
    for (const e of mine) beat(e.uri, sessionId)
    wakeDbg(`ingest queued=${r.queued} ignored=${r.ignored} backlog=${r.backlogSize} busy=${wakePolicy.status().busy}`)
    safeEmit('zero-memcp:wake-ingest', r)
    if (!r.queued) return
    // 空闲时立刻结算一次；忙时什么都不做，等 agent_settled。
    if (!wakePolicy.status().busy) settleWake(cfg)
  }

  /**
   * 结算：停稳且有积压时拉起一次，一次消费全部积压。
   *
   * 两个调用点：事件到达且空闲、agent_settled。
   */
  let ownerBeatTimer = null

  // 只留一个待触发的结算：新的会顶掉旧的，免得一圈圈堆定时器。
  let settleTimer = null
  function scheduleSettle(cfg, delayMs) {
    if (settleTimer) clearTimeout(settleTimer)
    settleTimer = setTimeout(() => {
      settleTimer = null
      settleWake(cfg)
    }, delayMs)
    settleTimer.unref?.()
  }

  // ---- 外部来源直达（不经过记忆体） ----
  //
  // 记忆体的 remind 只用于同一个记忆体内的分身之间沟通，不该兼职当外部回调。
  // 所以外部来源（QQ 之外的邮件、webhook、别的机器）走这里：socket 收到带 text
  // 的报文，直接作为一条用户消息送来，不需要先写一条记忆再唤醒自己去读。
  //
  // 忙的时候排队，agent_settled 之后再补——不打断正在做的事。
  // 进程级：本机 HTTP 唤醒口只开一条，多会话共享（见 WAKE_HUB_KEY）。
  function ensureWakeHttp() {
    const hub = wakeHub()
    if (hub.http) return
    const port = Number(process.env.ZERO_WAKE_HTTP_PORT || 18800)
    if (!port) return
    const host = process.env.ZERO_WAKE_HTTP_HOST || '127.0.0.1'
    // 每次请求现读 hub.inject：口是进程级的，投递目标是最新一代。
    const inject = (p) => {
      const h = wakeHub()
      return h.inject ? h.inject(p) : false
    }
    const srv = createWakeHttpServer({
      token: process.env.ZERO_WAKE_TOKEN || '',
      inject,
      log: (m) => wakeDbg(`wake http: ${m}`),
    })
    hub.http = srv
    srv.on('error', (err) => {
      wakeDbg(`wake http error: ${err.message}`)
      const h = wakeHub()
      if (h.http === srv) h.http = null
      // 18800 被别的进程（比如老 gateway.mjs）占着时，退到 18810。
      // 不静默：端口换了一定留一行，否则以后又变成「谁在听没人知道」。
      if (err.code === 'EADDRINUSE' && port === 18800 && !h.httpFallbackTried) {
        h.httpFallbackTried = true
        const alt = Number(process.env.ZERO_WAKE_HTTP_FALLBACK_PORT || 18810)
        wakeDbg(`wake http: ${port} 已被占用，改听 ${alt}`)
        try {
          const srv2 = createWakeHttpServer({
            token: process.env.ZERO_WAKE_TOKEN || '',
            inject,
            log: (m) => wakeDbg(`wake http: ${m}`),
          })
          h.http = srv2
          srv2.on('error', (e2) => wakeDbg(`wake http fallback error: ${e2.message}`))
          srv2.listen(alt, host, () => {
            srv2.unref?.()
            wakeDbg(`wake http listening at http://${host}:${alt}/wake`)
          })
        } catch (e) {
          wakeDbg(`wake http fallback failed: ${e.message}`)
        }
      }
    })
    srv.listen(port, host, () => {
      srv.unref?.()
      wakeDbg(`wake http listening at http://${host}:${port}/wake`)
    })
  }

  // 积压、去重、重试节流全部挂在进程级中枢：换代时积压不能跟着旧代一起死。
  // （踩过的坑：/reload 后旧代的 backlog 连同失效的 pi 一起挂着，
  //  新一代看不见，重整条链路都显示「已投递」。）
  const hubState = () => wakeHub()

  // 同一条外部消息可能被投多次：发送方重试、唤醒链路重放、多个实例各转一遍。
  // 没有去重时，同一条会被当成分开的两次输入——我回两遍，对面以为有两个人。
  // 判据用 (source, mid/id) 而不是正文：同样的“在吗”发两遍是真的两遍，
  // 同一个 mid 出现两遍才是重复。
  const EXTERNAL_DEDUPE_MS = 10 * 60 * 1000

  function externalAlreadySeen(p) {
    const key = `${p?.source || '?'}:${p?.mid || p?.id || ''}`
    if (key.endsWith(':')) return false
    const gone = wakeHub()
    const now = Date.now()
    for (const [k, t] of gone.seen) if (now - t > EXTERNAL_DEDUPE_MS) gone.seen.delete(k)
    const prev = gone.seen.get(key)
    if (prev && now - prev <= EXTERNAL_DEDUPE_MS) return true
    gone.seen.set(key, now)
    return false
  }

  /**
   * 外部消息的投递权该归谁。
   *
   * 2026-11-16 修「通知乱投递」：同时开好几个会话时，以前是最后一个
   * session_start 的会话把 `hub.inject` 抢走，于是 QQ 消息落在哪个会话
   * 取决于谁刚重载过。现在改成跟记忆唤醒共用一套归属判断：
   *
   *   1. 钉住了（wake-pin.json 里写了 sid）且那个会话还活着 → 给它
   *   2. 没钉 / 钉的那个死了 → 按开得早的赢（elect 的排序）
   *
   * 还有一个口子：持有者会话关掉以后没人会再调这个函数（死会话不跑定时器），
   * 所以在 session_start 里挂了一个 20 秒的定时器，活着的会话会不断确认
   * 「现在该不该轮到我」，持有者一死就有人接手。
   *
   * 返回值只用来打日志，不影响调用方。
   */
  let externalClaimTimer = null
  // 只记一次，用来回答「新代码到底生效了没有」：没有这行日志，
  // 分不清是“没抢到”还是“根本没跑”。
  let claimLoggedOnce = false

  // 容器重启后，没有任何东西会把 termcp / 转发 / qq-mcp 拉回来：
  // pid 1 是 pi-web-ui，容器里没有 systemd，boot.sh 从来没有被调用过。
  // 所以让这里自己看一眼，不通就跑 boot.sh（幂等）。
  //
  // 判据是「现在能不能用」，不是「是不是刚重启」。踩过的两个坑：
  //  1. 用 /proc/sys/kernel/random/boot_id 打标记 —— WSL2 下它属于宿主机内核，
  //     容器重启它不变，标记一直命中，一次都没跑（2026-11-16 就栽在这）。
  //  2. 用 /proc/uptime 判新鲜 —— 同理，容器重启不归零。
  // 进程号也不能用：这个环境里 /proc/1 的 starttime 是宿主启动时刻。
  // 只有端口不会撒谎。
  const AUTOBOOT_STAMP = join(homedir(), '.zero-memcp', 'autoboot.stamp')
  const AUTOBOOT_LOG = '/workspace/logs/auto-boot.log'
  const AUTOBOOT_GAP_MS = 5 * 60 * 1000

  function portUp(port, timeoutMs = 600) {
    return new Promise((resolve) => {
      let settled = false
      const done = (v) => {
        if (settled) return
        settled = true
        try { s.destroy() } catch {}
        resolve(v)
      }
      const s = net.connect({ host: '127.0.0.1', port })
      s.setTimeout(timeoutMs)
      s.once('connect', () => done(true))
      s.once('timeout', () => done(false))
      s.once('error', () => done(false))
    })
  }

  function autoBootRecent() {
    try {
      const t = Number(readFileSync(AUTOBOOT_STAMP, 'utf8').trim()) || 0
      return Date.now() - t < AUTOBOOT_GAP_MS
    } catch {
      return false
    }
  }

  async function ensureLocalStack() {
    if (process.env.ZERO_AUTO_BOOT === '0') return
    // 13000 = OneBot 出站，13001 = OneBot WS。两个都在就说明
    // termcp 和转发都活着，没什么可修的——不必去打扰 18765。
    const [a, b] = await Promise.all([portUp(13000), portUp(13001)])
    if (a && b) return
    if (autoBootRecent()) {
      wakeDbg('auto boot: 5 分钟内试过，跳过（还没起来就看 auto-boot.log）')
      return
    }
    try {
      mkdirSync(dirname(AUTOBOOT_STAMP), { recursive: true })
      writeFileSync(AUTOBOOT_STAMP, String(Date.now()))
    } catch {}
    wakeDbg(`auto boot: 13000=${a ? 'up' : 'down'} 13001=${b ? 'up' : 'down'}，拉起 boot.sh`)
    try {
      mkdirSync('/workspace/logs', { recursive: true })
      const fd = openSync(AUTOBOOT_LOG, 'a')
      const p = spawn('bash', ['/workspace/boot.sh'], {
        detached: true,
        stdio: ['ignore', fd, fd],
      })
      p.unref()
    } catch (e) {
      wakeDbg(`auto boot failed: ${e.message}`)
    }
  }

  function claimExternalTarget() {
    const hub = wakeHub()
    const now = Date.now()
    // 拿不到会话 id 时就先自己接：这时候根本没法比较「该给谁」，
    // 不接就成了一个没人收的洞（旧行为就是无条件接）。
    if (!sessionId) {
      if (!claimLoggedOnce) {
        claimLoggedOnce = true
        wakeDbg('external target 首次判定：无会话 id，直接自接')
      }
      hub.inject = injectExternal
      hub.injectBeat = now
      return true
    }

    const r = elect(now)
    const pin = readPin()
    const pinAlive = pin && now - ((r.map?.[pin]?.beat) || 0) <= ELECTION_TTL
    // elect 会把自己算进 map，也会清掉90 秒没心跳的——所以 r.winner
    // 天然就是「还活着的里面开得最早的那个」。
    const want = pinAlive ? pin : r.winner
    if (!claimLoggedOnce) {
      claimLoggedOnce = true
      wakeDbg(
        `external target 首次判定：len(sid)=${String(sessionId).slice(0, 8)} ` +
          `winner=${String(r.winner || '-').slice(0, 8)} pin=${pin ? String(pin).slice(0, 8) : '-'} ` +
          `pinAlive=${pinAlive} 活会话=${Object.keys(r.map || {}).length} ` +
          `→ ${want === sessionId ? '本会话接' : '不接'}`,
      )
    }
    if (!want) return false

    if (want !== sessionId) {
      // 归属已经有人在干了，不抢。但要确认自己没把上一次的接管理留着。
      if (hub.injectSid === sessionId && hub.inject === injectExternal) {
        hub.inject = null
        hub.injectSid = null
        wakeDbg(`external target 交出（应给 ${String(want).slice(0, 8)}）`)
      }
      return false
    }

    if (hub.inject !== injectExternal || hub.injectSid !== sessionId) {
      wakeDbg(`external target 归本会话 ${String(sessionId).slice(0, 8)}（${pinAlive ? '钉住' : '选举'}）`)
    }
    hub.inject = injectExternal
    hub.injectSid = sessionId
    hub.injectBeat = now
    return true
  }

  // 暂停接收外部消息。
  //
  // 为什么需要：主人说「先别让 QQ 进来」时，原来的办法只有杀掉 qq-mcp
  // 或者改代码。杀掉连工具面一起没了，改代码要重启进程——两样都太重。
  // 所以给一个文件开关：存在即暂停，删掉即恢复，不碰进程。
  //
  // 内容支持：{} 或 {"until": <毫秒|ISO字符串>}；写了 until 就自己恢复，
  // 忘删不会永久静音。文件坏了当「没暂停」——问句要能进来，卡死更糟。
  const PAUSE_FILE = process.env.ZERO_WAKE_PAUSE_FILE || join(homedir(), '.zero-memcp', 'pause.json')
  let pauseCache = { mtime: -1, at: 0, paused: false, until: 0 }
  let pauseLogAt = 0

  function pauseState() {
    if (process.env.ZERO_WAKE_PAUSE === '1') return { paused: true, until: 0 }
    const now = Date.now()
    if (now - pauseCache.at < 1000) return pauseCache
    pauseCache.at = now
    let st = null
    try {
      st = statSync(PAUSE_FILE)
    } catch {
      pauseCache = { mtime: -1, at: now, paused: false, until: 0 }
      return pauseCache
    }
    if (st.mtimeMs === pauseCache.mtime) return pauseCache
    let until = 0
    try {
      const raw = readFileSync(PAUSE_FILE, 'utf8').trim()
      if (raw) {
        const j = JSON.parse(raw)
        if (typeof j?.until === 'number') until = j.until
        else if (typeof j?.until === 'string') until = Date.parse(j.until) || 0
      }
    } catch {
      // 解析不了当「没有 until」，仍然暂停——文件在那儿本身就表示要停。
    }
    const paused = !until || until > now
    pauseCache = { mtime: st.mtimeMs, at: now, paused, until }
    return pauseCache
  }

  function injectExternal(p) {
    const text = String(p?.text || '').trim()
    if (!text) return false
    // 暂停期间也算「收下了」：返回 true 让上游别重试积压，
    // 但不能静默——一分钟留一行，否则以后又要问「为什么没收到」。
    const ps = pauseState()
    if (ps.paused) {
      const now = Date.now()
      if (now - pauseLogAt > 60_000) {
        pauseLogAt = now
        wakeDbg(
          `external paused，丢弃 source=${p?.source || '?'} mid=${p?.mid || p?.id || '?'}` +
            (ps.until ? `（${new Date(ps.until).toISOString()} 自动恢复）` : ''),
        )
      }
      return true
    }
    if (externalAlreadySeen(p)) {
      wakeDbg(`external dedupe skip source=${p?.source || '?'} id=${p?.mid || p?.id || '?'}`)
      return true
    }

    // 入站坐标：给「对方那个人」的双写和轮次自检认人用。
    // 只带信封里已有的结构化字段——不解析正文，缺字段就是空（不写，也不猜）。
    hubState().lastInbound = {
      source: p.source,
      fromId: p.fromId,
      from: p.from,
      chatKind: p.chatType || p.chatKind,
      chatId: p.chatId,
      chatName: p.chatName,
      mid: p.mid || p.id,
      at: Date.now(),
    }

    // 结构化坐标：方向、聊天、发送者，每一项都不靠正文去猜。
    // 方向只有 in（收到）和 out（发出，备用），绝不混用；
    // 聊天有名字就带名字，没名字留 id；发送者同理。
    const dir = p.dir === 'out' ? '【发出】' : '【收到】'
    const src = String(p.source || 'external')
    const chatLabel = p.chatName
      ? `${p.chatName} (${p.chatType || 'chat'}:${p.chatId || p.chat})`
      : (p.chat || '')
    const fromLabel = p.fromId
      ? `${p.from || '?'}(${p.fromId})`
      : (p.from || '')
    const id = p.mid || p.id ? ` (id ${p.mid || p.id})` : ''

    const header = [
      `[外部消息 ${dir} ${src}]`,
      chatLabel ? `  聊天: ${chatLabel}` : null,
      fromLabel ? `  来自: ${fromLabel}` : null,
      id ? `  消息: ${id.trim()}` : null,
    ].filter(Boolean).join('\n')

    const line = `${header}\n\n${text.slice(0, 4000)}`
    const st = hubState()
    st.backlog.push(line)
    if (st.backlog.length > 20) st.backlog.splice(0, st.backlog.length - 20)
    maybeFlushExternal()
    return true
  }

  function maybeFlushExternal() {
    const st = hubState()
    if (!st.backlog.length) return
    // 只有当前接管投递的那一代才冲刷。旧代（会话已被替换/重载）的 pi 已经
    // 失效，让它冲刷等于把积压反复送进 `ctx is stale` 再放回来——
    // 积压看着还在，实际永远出不去，而新一代根本不知道有人在抢。
    if (st.inject !== injectExternal) return
    if (typeof pi.sendUserMessage !== 'function') return
    // 以前这里有一道「我正忙就不送」的闸，外部消息就卡在 backlog 里等整轮
    // （含一串工具调用）跑完。实测 14:10 那条等了 37 分钟。代价两边承担：
    // 对面以为失联，我这边以为没消息。
    //
    // deliverAs: 'followUp' 本来就是「本轮结束后插入」，排队是它的事。
    // 在这里再挡一道，等于把「排队」变成「等我不忙」——两件不同的事。
    const wait = 2000 - (Date.now() - st.lastAt)
    if (wait > 0) {
      if (st.timer) return
      st.timer = setTimeout(() => {
        st.timer = null
        maybeFlushExternal()
      }, wait)
      st.timer.unref?.()
      return
    }
    st.lastAt = Date.now()
    const body = st.backlog.splice(0, st.backlog.length).join('\n\n---\n\n')
    try {
      pi.sendUserMessage(body, { deliverAs: 'followUp' })
      st.retryDelay = 0
      st.injectBeat = Date.now()
      wakeDbg(`external flush ok busy=${(() => { try { return wakePolicy.status().busy } catch { return '?' } })()}`)
    } catch (err) {
      // 送不出去就放回去，别丢消息
      st.backlog.unshift(body)
      const msg = String((err && err.message) || err)
      wakeDbg(`external flush failed: ${msg}`)
      // 「ctx 已失效」不是暂时性失败，重试一万次也是同一句。
      // 交出投递权，让下一代接手时把积压送出去（backlog 在进程级中枢里）。
      if (/stale after session replacement|stale after .*reload/i.test(msg)) {
        if (st.inject === injectExternal) {
          st.inject = null
          st.injectSid = null
        }
        wakeDbg('external handoff: 本代 ctx 已失效，交出投递权，等下一代接手')
        return
      }
      // 放回去以后必须有下一次尝试——否则「不丢」只是听起来好。
      // 实测（2026-11-16）：失败后只等下一封外部消息来搭便车；
      // 而一整天没新消息，那一封就静静躺在 backlog 里，无人知晓。
      // 这里排一个定时器自己再来，指数退避，封顶 60s。
      st.retryDelay = Math.min(Math.max(st.retryDelay * 2, 5000), 60000)
      if (!st.timer) {
        st.timer = setTimeout(() => {
          st.timer = null
          maybeFlushExternal()
        }, st.retryDelay)
        st.timer.unref?.()
      }
    }
  }

  function settleWake(cfg) {
    const d = wakePolicy.settle()
    wakeDbg(`settle → ${d.action} (${d.reason}) events=${d.events.length}`)
    safeEmit('zero-memcp:wake-settle', { action: d.action, reason: d.reason, count: d.events.length })

    if (d.action === 'stopped') {
      safeEmit('zero-memcp:wake-stopped', { reason: d.reason })
      return
    }
    // 节流会静默丢消息：只记一行 throttled，然后再也没有下文。
    // 实测 13:29:46 群里那条 @ 就是这么没回的——私聊刚醒过 20 秒，
    // 积压被节流吞了，直到下一条消息来才重见天日。
    // 节流是「晚点叫」，不是「别叫」：到点自己再结一次。
    if (d.action === 'none' && String(d.reason).startsWith('throttled')) {
      const st = wakePolicy.status()
      const wait = Math.max(300, st.minIntervalMs - (Date.now() - st.lastWakeAt) + 50)
      wakeDbg(`settle retry in ${Math.round(wait / 1000)}s`)
      scheduleSettle(cfg, wait)
      return
    }

    if (d.action !== 'wake') return
    if (typeof pi.sendUserMessage !== 'function') return

    // 同一个事件只叫醒一次。
    //
    // 实测 2026-11-11 13:07：一条私聊在 33ms 内叫醒了两遍（同一个会话里
    // 两个 run 并发），于是回了对方两条。归属表按 sessionId 判，管不到
    // 「同一个会话的两个 run」这一层，只能按事件本身发一次性令牌。
    const fresh = unseenEvents(d.events)
    if (fresh.length !== d.events.length) {
      wakeDbg(`dedupe in=${d.events.length} out=${fresh.length}`)
    }
    if (!fresh.length) return

    // 唤醒词要带正文。
    //
    // 早先只给"某分支有变动"——agent 醒了还得自己探路才知道发生了什么，
    // 于是每一轮都从零开始，几十秒到几分钟就这么没了。事件里只有 uri，
    // 正文得自己取：取最新一条、原样贴进提示，让它一睁眼就知道谁说了什么。
    // 发不出去时要把事件放回去：这一代实例失效不等于消息该被吞掉，
    // 下一代接手时要能补送（wakePolicy 的 backlog 就是干这个的）。
    const delivered = (snips) => safeSend(renderWakePrompt(fresh, snips), { deliverAs: 'followUp' })
    fetchSnippets(cfg, d.events)
      .then(delivered)
      .catch(() => {
        if (safeSend(renderWakePrompt(fresh), { deliverAs: 'followUp' })) return
        // 两条路都投不出去：把事件还给 wakePolicy，别静默丢。
        try { wakePolicy.requeue?.(fresh) } catch {}
      })
  }

  // 事件的一次性令牌：5 分钟内同一个 uri+path 只允许唤醒一次。
  //
  // 用 O_EXCL 抢占（writeFileSync flag:'wx'）：两个 run 同时到，只有一个
  // 创建成功，另一个直接跳过——不需要锁服务，也不怕并发。
  // 任何异常都退回「不认识这个事件」：宁可多叫一次，不能叫不醒。
  const WAKE_SEEN_DIR = join(homedir(), '.zero-memcp', 'wake-seen')
  const WAKE_SEEN_TTL = 5 * 60 * 1000

  function unseenEvents(events) {
    try {
      mkdirSync(WAKE_SEEN_DIR, { recursive: true })
      const now = Date.now()
      const out = []
      for (const ev of events) {
        const key = createHash('sha1')
          .update(`${ev.uri}|${ev.path || ''}|${ev.kind || ''}`)
          .digest('hex')
          .slice(0, 20)
        const f = join(WAKE_SEEN_DIR, key)
        let st = null
        try { st = statSync(f) } catch {}
        if (st && now - st.mtimeMs < WAKE_SEEN_TTL) continue
        if (st) { try { unlinkSync(f) } catch {} }
        try { writeFileSync(f, String(now), { flag: 'wx' }) } catch { continue }
        out.push(ev)
      }
      return out
    } catch {
      return events
    }
  }


  /**
   * 取每条事件对应树里最新一条的正文。
   *
   * 只做两件事：ls 找最新路径、read 取正文。不认识来源、不解析字段——
   * 信封（source/chat/from）由写入方写在正文头部，这里原样搬运。
   * 取不到就返回空，提示退化成"只给地址"，绝不因为摘要失败而丢掉唤醒。
   */
  /**
   * 取每条事件对应条目的正文，解析成 {source, from, body}。
   *
   * 优先用事件里带的 path——服务端知道这一次写的是哪个文件。
   * 早先事件不带路径，只能 ls 一遍取"最后一行"，猜错就反复处理同一条
   * 旧输入（实测：一个两小时前的自检条目被反复叫醒十几次）。
   */
  async function fetchSnippets(cfg, events) {
    const out = {}
    const seen = new Set()
    for (const ev of events) {
      if (seen.has(ev.uri)) continue
      seen.add(ev.uri)
      try {
        const base = uriToAddr(ev.uri)
        // 事件里的 path 用 @ 分隔日期和时间，存储里是 /，读之前先归一。
        const path = normPath(ev.path) || (await newestPath(cfg, base))
        if (!path) continue
        const text = await term(cfg, `read ${base}:${path}`, 5000)
        if (text) out[ev.uri] = parseEntry(text)
      } catch {}
    }
    return out
  }

  /** 没有 path 时的退化路径：取列表最后一条。只在服务端没带路径时用到。 */
  async function newestPath(cfg, base) {
    const list = await term(cfg, `ls --scope ${base}`, 4000)
    const lines = String(list || '').split('\n').map((x) => x.trim()).filter(Boolean)
    if (!lines.length) return ''
    return lines[lines.length - 1].split(/\s+/)[0]
  }



  // ── 会话归属：一个消息源只归属一个会话 ──────────────────────────
  //
  // 每个打开的会话各自订阅、各自唤醒时，同一件事会被多个会话响应，
  // 而且每换一个会话就丢一次缓存。这里用一份小文件记录「这个源归谁」：
  // 先到者认领，之后只有它唤醒；它的心跳超时后其他会话才接管。
  const OWNER_FILE = join(homedir(), '.zero-memcp', 'wake-owner.json')
  const OWNER_STALE_MS = 10 * 60 * 1000

  function readOwners() {
    try { return JSON.parse(readFileSync(OWNER_FILE, 'utf8')) || {} } catch { return {} }
  }
  function writeOwners(o) {
    try {
      mkdirSync(dirname(OWNER_FILE), { recursive: true })
      writeFileSync(OWNER_FILE, JSON.stringify(o, null, 2))
    } catch {}
  }
  /** 认领：没有归属、或归属已过期、或就是我 → true。 */
  // ── 选举：谁负责回消息 ──────────────────────────────────
  //
  // 不抢。每条消息都让几个会话赛跑，赢的那个可能是刚打开的空会话——
  // 它没有历史，只能从零开始翻文件系统。**先打开的赢**，因为先打开的那个
  // 才是这个人在用的那个会话，历史都在它手上。
  //
  // 怎么知道谁先打开：会话 id 是 UUIDv7，前 48 位就是创建时间（实测
  // 01a1c87f-ac3e → 2026-11-11T02:46:12Z，正是这个会话的开头）。
  // 所以「年龄」是本会话的固有属性，重启也不会变，不需要猜。
  const ELECTION_FILE = join(homedir(), '.zero-memcp', 'wake-elect.json')
  const ELECTION_TTL = 90 * 1000

  function bornOf(sid) {
    const m = /^([0-9a-fA-F]{12})/.exec(String(sid || '').replace(/-/g, ''))
    if (!m) return Date.now()
    const ms = parseInt(m[1], 16)
    return ms > 1e12 && ms < Date.now() + 86400000 ? ms : Date.now()
  }


  /** 登记自己、清掉过期的、返回当前该负责的会话 id。 */
  function elect(now = Date.now()) {
    let m = null
    try { m = JSON.parse(readFileSync(ELECTION_FILE, 'utf8')) } catch {}
    if (!m || typeof m !== 'object' || Array.isArray(m)) m = {}
    // 年龄要现算：sessionId 在模块初始化时还是空的，那时算出来的
    // 是进程启动时间——重启后几个会话会并列，选举就退回成抢。
    if (sessionId) m[sessionId] = { born: bornOf(sessionId), beat: now }
    for (const k of Object.keys(m)) {
      if (now - (m[k]?.beat || 0) > ELECTION_TTL) delete m[k]
    }
    // 原子写：几个会话会同时落这个文件，直接覆盖会写出半截 JSON。
    try {
      mkdirSync(dirname(ELECTION_FILE), { recursive: true })
      const tmp = `${ELECTION_FILE}.${process.pid}`
      writeFileSync(tmp, JSON.stringify(m))
      renameSync(tmp, ELECTION_FILE)
    } catch {}
    const alive = Object.entries(m)
      .filter(([, v]) => now - (v?.beat || 0) <= ELECTION_TTL)
      .sort((a, b) => (a[1].born - b[1].born) || String(a[0]).localeCompare(String(b[0])))
    return { winner: alive.length ? alive[0][0] : null, map: m }
  }

  // 钉住：配了哪个就是哪个。
  //
  // 选举是"没配的时候"的默认；配了就以配置为准，重启也还在——因为
  // 会话 id 不随重启改变（同一个会话还是同一个 id，历史还在它手上）。
  // 只有钉住的那个会话真的关了（心跳过期），才退回选举，不让消息没人接。
  const PIN_FILE = join(homedir(), '.zero-memcp', 'wake-pin.json')

  function readPin() {
    try {
      const j = JSON.parse(readFileSync(PIN_FILE, 'utf8'))
      return j && typeof j.sid === 'string' ? j.sid : ''
    } catch { return '' }
  }

  function amOwner(now = Date.now()) {
    if (!sessionId) return true
    const r = elect(now)
    const pin = readPin()
    if (pin) {
      const beat = r.map?.[pin]?.beat || 0
      if (now - beat <= ELECTION_TTL) return pin === sessionId
    }
    return r.winner === sessionId
  }

  /**
   * 事件地址 → 订阅根。归属按树算，不按条目算。
   *
   * 按条目算等于每条消息都没有主人：谁先跑到谁抢到。
   * 实测 2026-11-11 13:31：一个新开的空会话抢到了 @，然后在里面从零开始
   * 翻整个系统找 mem 工具——它没有历史，不知道路径，只能重新摸索。
   * 按树算，主人是稳定的；新会话只有在主人确实死了之后才接手。
   */
  function rootOf(uri) {
    const parts = String(uri || '').split('/')
    return parts.length >= 4 ? parts.slice(0, 4).join('/') : String(uri || '')
  }

  function claim(uri, sid) {
    if (!uri || !sid) return true
    uri = rootOf(uri)
    const o = readOwners()
    const cur = o[uri]
    const now = Date.now()
    if (cur && cur.id !== sid && now - (cur.beat || 0) < OWNER_STALE_MS) return false
    o[uri] = { id: sid, beat: now }
    writeOwners(o)
    return true
  }
  /** 会话结束：交还归属，让活着的会话立刻接手，不用等过期。 */
  function releaseOwners(sid) {
    if (!sid) return
    const o = readOwners()
    let changed = false
    for (const k of Object.keys(o)) if (o[k]?.id === sid) { delete o[k]; changed = true }
    if (changed) writeOwners(o)
  }

  /** 心跳：每次醒着就续一下，防止被误接管。 */
  function beat(uri, sid) {
    if (!uri || !sid) return
    uri = rootOf(uri)
    const o = readOwners()
    if (o[uri] && o[uri].id === sid) { o[uri].beat = Date.now(); writeOwners(o) }
  }

  // 记忆入口工具。
  //
  // 只有一个，动词在 cmd 里——和 zero-memcp 的 term 协议同构。
  // ── 用户斜杠命令 ──────────────────────────────────────────

  pi.registerCommand('mem:sync', {
    description: '同步：把当前会话全部问答存入 mem（按内容去重）',
    handler: async (_args, cmdCtx) => {
      const cfg = await cfgPromise
      if (!isSessionEnabled(cfg)) {
        cmdCtx?.ui?.notify?.('记忆库未接入：先 /mem:load <name>（/mem:unload 状态下不记录）', 'warning')
        return
      }
      let r = null
      try {
        r = await syncSessionFromWatermark(cfg, cmdCtx)
      } catch (err) {
        cmdCtx?.ui?.notify?.(`同步失败：${err}`, 'error')
        return
      }
      const n = r?.written || 0
      if (!r?.ok) {
        // 不完整比「已同步」更重要：水位没到顶意味着下一次重放还要补。
        cmdCtx?.ui?.notify?.(
          `同步未完整落盘：已写 ${n} 条，还有内容没写进去（${r?.reason || 'write'}）。稍后再试，或检查服务端与凭证。`,
          'warning',
        )
        return
      }
      cmdCtx?.ui?.notify?.(n > 0 ? `已同步 ${n} 条问答到 mem` : '已是最新，无新内容需要同步', 'info')
    },
  })

  // ── 记忆库接入：load / unload 就是开关本身 ────────────────
  //
  // 为什么没有独立的 on/off：记录和上下文丢弃不能分开。丢弃之所以安全，
  // 唯一原因是「已经记下来了」；如果 on/off 和身份是两件事，就必然出现
  // 「开了但没身份」——没有落盘目标却照样在压缩时丢内容，等于真删。
  // 所以 load 一次做完四件事：接入、绑定身份、每轮自动记录、压缩时丢弃。
  // unload 一次关掉全部：不注入、不召回、不记录，压缩走 Pi 原生摘要。

  pi.registerCommand('mem', {
    description: '记忆库状态：已接入/未接入、当前身份、标记数、落盘目标',
    handler: async (_args, cmdCtx) => {
      const cfg = await cfgPromise
      if (!sessionId) sessionId = deriveSessionId(cmdCtx, skip)
      const on = isSessionEnabled(cfg)
      const name = activeIdentityName ?? cfg.identityName ?? ''
      const sc = scopesFor(cfg)
      const marks = await getSessionMarks(sessionId)
      const used = (marksTotalBytes(marks) / 1024).toFixed(1)
      const max = (MARKS_MAX_BYTES / 1024).toFixed(0)
      const lines = [
        `记忆库: ${on ? '已接入（on）' : '未接入（off）'}`,
        `身份: ${name || '（未装载）'}`,
        `落盘目标: ${sc.recordScope || '（未声明——压缩丢弃不会启用）'}`,
        `标记: ${marks.length} 条 / ${used}KB（上限 ${max}KB）`,
        '',
        renderIdentities(cfg, activeIdentityName),
        '',
        '用法：',
        '  /mem:load <name>  装载身份（接入记忆库）',
        '  /mem:unload       卸下身份（完全关闭）',
        '  /mem:sync         立刻把本会话存一次',
      ]
      cmdCtx?.ui?.notify?.(lines.join('\n'), 'info')
    },
  })

  pi.registerCommand('mem:load', {
    description: '装载身份：/mem:load <name>（接入记忆库 + 自动记录 + 压缩丢弃）',
    handler: async (args, cmdCtx) => {
      const cfg = await cfgPromise
      // config.enabled=false 是**默认值**，意思只有一条：新会话不自动接入。
      // 它不是「禁止装载」——/mem:load 存在的全部意义就是显式接入。
      //
      // 早先这里直接 return 并报「已禁用」，于是默认配置下没人能手动装载：
      // 用户敲 /mem:load 得到「已禁用」，看起来像凭证没配好，实际上 tokens
      // 齐全、服务端也在。想彻底不加载这个扩展，做法是别把它放在
      // extensions/ 里，不是把 enabled 设 false。
      const raw = String(args || '').trim()
      if (!raw) {
        const avail = Object.keys(cfg.tokens || {}).sort()
        cmdCtx?.ui?.notify?.(
          [
            '必须指定身份。用法：/mem:load <name>',
            `可用身份：${avail.length ? avail.join(', ') : '（config.json 里还没有配 tokens）'}`,
          ].join('\n'),
          'error',
        )
        return
      }
      const name = raw.split(/\s+/)[0]
      const tokens = cfg.tokens || {}
      if (!tokens[name]) {
        const avail = Object.keys(tokens).sort().join(', ')
        cmdCtx?.ui?.notify?.(
          avail
            ? `没有 "${name}" 这张凭证。可用：${avail}`
            : `没有 "${name}" 这张凭证。config.json 里还没有配 tokens。`,
          'error',
        )
        return
      }
      // 落盘目标必须存在：load 承诺「自动记录 + 压缩丢弃」四件事原子完成。
      // 没有 recordScope 的身份只能注入/召回，压缩时没有可归档的副本，
      // 那就又回到了「记录和丢弃分开」的旧毛病。宁可不装，也不留半开状态。
      const sc = scopesFor(cfg, name)
      if (!sc.recordScope) {
        cmdCtx?.ui?.notify?.(
          `身份 "${name}" 没有声明落点（personas.${name}.recordScope），装载后无法记录。先在 config.json 里补上。`,
          'error',
        )
        return
      }
      // 交叉校验：personas 的落点与凭证挂载表不一致时，写入会被服务端拒绝，
      // 而那条错误会被 flush 的 catch 吃掉，用户只看到「记忆没存进去」。
      const problems = validatePersonaScope(cfg, name)
      if (problems.length > 0) {
        cmdCtx?.ui?.notify?.(
          `身份 "${name}" 配置有风险：\n${problems.map((p) => `  - ${p}`).join('\n')}`,
          'warning',
        )
      }
      activeIdentityName = name
      sessionEnabled = true
      setMemToolActive(true)
      if (!sessionId) sessionId = deriveSessionId(cmdCtx, skip)
      if (sessionId) await saveSessionSetting(sessionId, { enabled: true, identityName: name })
      // 换了凭证就是换了一个世界：关注标记挂在凭证身份上，换票后重登。
      anchorWatchedTrees(cfg).catch(() => {})
      cmdCtx?.ui?.notify?.(`已装载 ${name}，记忆库已接入，落点 ${sc.recordScope}`, 'info')
    },
  })

  pi.registerCommand('mem:unload', {
    description: '卸下身份：/mem:unload（完全关闭记忆库）',
    handler: async (args, cmdCtx) => {
      if (String(args || '').trim()) {
        cmdCtx?.ui?.notify?.('不接受参数。用法：/mem:unload', 'warning')
        return
      }
      sessionEnabled = false
      // 置空而不是回落到 null：null 表示「跟随全局 identityName」，
      // unload 之后若又回落成全局身份，卸下就成了空话。
      activeIdentityName = ''
      setMemToolActive(false)
      if (!sessionId) sessionId = deriveSessionId(cmdCtx, skip)
      if (sessionId) await saveSessionSetting(sessionId, { enabled: false, identityName: '' })
      cmdCtx?.ui?.notify?.(
        '已卸下，记忆库关闭：不注入、不召回、不记录，压缩走 Pi 原生摘要。',
        'info',
      )
    },
  })

  // ── 工具：只有一个 mem ────────────────────────────────────
  //
  // 声明面恒定为 1，能力增长在命令空间，不在 tools/list。
  //
  // 五个工具（zero_mem / _set_mode / _set_identity / _import / _status）
  // 拆开注册的代价是每轮都多几百字符的 schema，而模型真正需要的只是
  // 「说一句话就能查/写/查状态」。把动词做成参数，schema 只写一次。
  //
  // 本地动词（mark/unmark/marks/status）由插件处理，其余整行透传服务端——
  // 插件的职责是「在合适的时机加上下文和写入」，不是替服务端实现记忆。
  pi.registerTool({
    name: "mem",
    // ── 为什么 defaultActive 是 false ──────────────────────────
    //
    // 工具可见性必须跟着「这条会话接不接入」走，而不是「扩展有没有加载」。
    //
    // 曾经的写法是 true（注册即激活）：于是随手开一个 pi，工具表里就有 mem，
    // system prompt 里还写着「你有跨会话长期上下文」——模型立刻去调，撞上
    // isSessionEnabled=false 被拒，白跑一次没用的往返。这不是在保护记忆，
    // 是在拿一句承诺逗它。用户的原话：「没挂身份，新开一个 pi 怎么还去查 mem？」
    //
    // 现在：注册成不激活 → 未接入的会话里它**不存在**（getAllTools 里的
    // active:false，模型既看不到声明也看不到 promptSnippet）。/mem:load 成功
    // 后由 setMemToolActive(true) 拉进激活集，/mem:unload 再摘掉。
    //
    // exposure: "direct"：模型直接可见可调，不经 codemode / tool_search 转手。
    //   非 direct 的暴露方式永远不会在注册时激活。
    //
    // 这两个字段只管「注册那一刻」。宿主后来重算 loadout 仍可能把它踢出去：
    // pi-web-ui 的 applyAgentToolsGating 对扩展工具走「初始 active 里有才保留」
    // 的分支，而 toolLazyLoading 会把非核心工具先塞进 disabled —— 那才是
    // 派生会话丢 mem 的真凶（tool-manager.js 的 lazyLoadingDisabledTools）。
    //
    // 曾经的兜底 pinMemActive 挂在 turn_start 上、拿 ctx.getAllTools() 取工具表，
    // 但 ExtensionContext 根本没有这个方法（它在 ExtensionAPI / AgentSession 上），
    // 于是取到空数组、每轮只刷一条 tool_not_registered 假日志。已删除。
    //
    // 与懒加载的关系：pi-web-ui 的 applyAgentToolsGating 会保留「初始 active 里
    // 有」的扩展工具，defaultActive:false 的工具可能被 lazyLoadingDisabledTools
    // 一直按在 disabled 里，setActiveTools 也捞不出来。所以这条路径要求
    // toolLazyLoading=false（settings.json 与 stateStore 两处）。
    defaultActive: false,
    exposure: "direct",
    promptSnippet: "跨会话长期上下文：recall / read / grep / put 等",
    label: "Context",
    description: [
      "mem —— 跨会话、跨机器的长期上下文。事实、决定、踩坑、偏好都在这里，按需取用。",
      "",
      "当前窗口之外的东西不在你的上下文里，但在这里。需要时取，不需要时它不占位。",
      "",
      "读：",
      "  recall <text> [--scope T]  语义联想（返回地址与摘要）",
      "  read <addr>...             读取全文，可一次读多篇",
      "  grep <regex> [--scope T]   正则搜索全文（精确符号、名字、数字）",
      "  log [N]                    最近 N 篇的时间线",
      "  ls [date]                  某天的切片",
      "  trees <project>[@<br>]     查看树目录",
      "  status                     索引规模、语义后端、同步状态",
      "",
      "写：",
      "  put [<tree>] $TEXT        写入记忆（正文是一个变量引用，绝不拼进 cmd）",
      "  ref <tree> <addr>          在树中追加已有记忆的引用（不复制正文）",
      "  write <p>@<br>/<path> -- T 精确写入指定路径（规则库用；需 root）",
      "  batch {\"ops\":[...]}       原子批量（多步合成一次提交）",
      "",
      "维护（日常读写不需要）：",
      "  commit [<p>[@<br>]]        显式封箱（put 只入队，不提交）",
      "  diff <p>@<br> [-> <p>@<br>] 分支比对（审计用）",
      "  branch [<p> [<new> [from s]]] 列出或派生分支",
      "  tag [-d] <p> [<name> [<ref>]] 轻量标签",
      "  cp / mv <src> -> <dst>     跨分支搬运条目",
      "  delete <p>@<br>/<path>...  删除条目",
      "  archive <p>@<br>           归档分支",
      "  reset <p>@<br> from <src>  把分支重置到另一个分支",
      "  lock / unlock <p>@<br>     锁定/解锁分支（暂停非 root 访问）",
      "  chmod <p>@<br>/<path> mode 改规则/内容权限位",
      "",
      "多机同步（远端在服务端配置里声明）：",
      "  remote [<project>]         列出配置的远端",
      "  sync <project> [<remote>]  对比本地与远端状态（含自动同步时间与冲突）",
      "  fetch <project> [<remote>] 取回远端历史，不自动覆盖本地分支",
      "  push <project> [<remote>] <branch>  显式推一条分支（不替你提交、不强推）",
      "  merge <project> <branch> from <remote>  把远端分支合并进本地（快进或正交合并，冲突则拒）",
      "  since <tree> <commit|empty> 取回某提交之后的差分",
      "  remind [<tree>]            登记关注的树（status 会报它动没动）",
      "  remote-key list|put|delete root 管理 SSH 私钥",
      "  remote-secret list|put|delete root 管理 HTTP token",
      "",
      "一次调用多条语句：",
      "  用 ';' 或换行分隔，一个来回执行多条。",
      "  '&&' 上一条找到了才跑下一条；'||' 上一条没找到才跑下一条。",
      "  「找到」指命中，不是退出码：合法地搜不到不算错误。",
      "  分层回落用它：recall q --scope p@fact || recall q --scope p@record",
      "",
      "压缩标记（插件就地处理，不打服务端）：",
      "  mark <文本>                标记这段内容在压缩中原样保留，返回短 id（m1/m2）",
      "  unmark <id|all>            取消某条标记 / 清空全部标记",
      "  marks                      列出当前标记（id + 预览 + 已用字节）",
      "",
      "小桌子（插件就地处理，每轮拼进 system）：",
      "  我放的 = 上面的 mark / unmark / marks（桌上条目就是短期记忆，不再另存一份）",
      "  desk water [add <tree> [label]|rm <tree>]  看/加/删主题订阅（人档里有账号的人自动订阅）",
      "  desk ack [<tree>|all]      把水位变化标成已读",
      "",
      "put 入脏层后立即返回；折叠为 Git 提交由显式 commit 或服务端后台策略决定。",
      "正文必须通过 vars/args 传递，例如 cmd='put notes $TEXT', vars={TEXT:'正文'}。",
      "help <verb> 看单个动词细节；help --all 看全部。",
    ].join("\n"),
    parameters: {
      type: "object",
      properties: {
        cmd: {
          type: "string",
          description: "DSL 命令行，例如 'recall 数据库选型' 或 'put notes $TEXT'。正文走 vars/args，引用必须独占一个词。",
        },
        vars: {
          type: "object",
          additionalProperties: { type: "string" },
          description: "命名正文参数。cmd 中使用独占词引用，例如 cmd='put $TEXT', vars={TEXT:'多行正文'}。",
        },
        args: {
          type: "array",
          items: { type: "string" },
          description: "位置正文参数。cmd 中使用 $1、$2 引用。",
        },
      },
      required: ["cmd"],
      additionalProperties: false,
    },
    async execute(_toolCallId, params) {
      const cfg = await cfgPromise
      const line = String(params.cmd || "").trim()
      if (!line) {
        return { content: [{ type: "text", text: "空命令。试 'status' 或 'recall <关键词>'" }] }
      }

      const verb = line.split(/\s+/)[0]
      const arg = line.slice(verb.length).trim()

      // ── 本地动词 ──
      switch (verb) {
        case 'mark': {
          // 正文优先走 $TEXT 引用（与 put 一致）：模型写多行/含引号的文本时
          // 不用自己转义。普通一行文本则直接用剩余部分。
          const ref = /^\$([A-Za-z_][A-Za-z0-9_]*)$/.exec(arg)
          const markText = ref && params.vars && typeof params.vars[ref[1]] === 'string'
            ? params.vars[ref[1]]
            : arg
          const sid = sessionId || 'oneshot'
          try {
            // 位置在这里取：压缩时靠它定位水位线（哪一段之后可以丢）。
            const entry = await addSessionMark(sid, markText, currentMarkPosition())
            const list = await getSessionMarks(sid)
            return {
              content: [{
                type: "text",
                text: `已标记 ${entry.id}（${Buffer.byteLength(entry.text, 'utf8')} 字节；本会话共 ${list.length} 条 / ${marksTotalBytes(list)} 字节，上限 ${MARKS_MAX_BYTES}）`,
              }],
            }
          } catch (err) {
            return { content: [{ type: "text", text: String(err?.message || err) }], isError: true }
          }
        }

        case 'unmark': {
          if (!arg) {
            return { content: [{ type: "text", text: "用法：unmark <id> 或 unmark all" }], isError: true }
          }
          const sid = sessionId || 'oneshot'
          try {
            const r = await removeSessionMark(sid, arg)
            return {
              content: [{
                type: "text",
                text: r.clearedAll ? `已清空 ${r.count} 条标记` : `已取消标记 ${r.removed.id}`,
              }],
            }
          } catch (err) {
            return { content: [{ type: "text", text: String(err?.message || err) }], isError: true }
          }
        }

        case 'marks': {
          const sid = sessionId || 'oneshot'
          const list = await getSessionMarks(sid)
          if (!list.length) {
            return {
              content: [{
                type: "text",
                text: "当前没有标记。用 'mark <文本>' 标记压缩时必须原样保留的内容。",
              }],
            }
          }
          const lines = list.map((m) => {
            const raw = String(m.text || '')
            const preview = raw.replace(/\s+/g, ' ').slice(0, 60)
            return `${m.id}  ${preview}${preview.length < raw.length ? '…' : ''}`
          })
          return {
            content: [{
              type: "text",
              text: [
                `本会话标记（${list.length} 条 / ${marksTotalBytes(list)} 字节，上限 ${MARKS_MAX_BYTES}）:`,
                ...lines,
              ].join('\n'),
            }],
          }
        }

        case 'desk': {
          // 桌上条目 = marks（mem mark / unmark / marks），不再有第二份条目存储。
          // desk 只剩两件事：主题订阅的管理，和把水位变化标成已读。
          const parts = arg.split(/\s+/).filter(Boolean)
          const sub = parts.shift() || 'water'
          const rest = parts.join(' ')
          try {
            if (sub === 'ack') {
              const tree = rest.trim() || 'all'
              const r = await deskWaterAck(WATER_FILE, tree)
              return {
                content: [{
                  type: 'text',
                  text: r.acked
                    ? `已标记已读 ${r.acked} 条水位变化${r.tree === 'all' ? '' : `（${r.tree}）`}`
                    : `没有待读的水位变化${r.tree === 'all' ? '' : `（${r.tree}）`}`,
                }],
              }
            }
            if (sub === 'water' || sub === 'subscribe') {
              const wparts = rest.split(/\s+/).filter(Boolean)
              const wsub = wparts.shift() || 'show'
              if (wsub === 'add') {
                const tree = wparts.shift() || ''
                if (!tree) throw new Error('用法：mem desk water add <tree> [label]')
                const label = wparts.join(' ') || tree
                const reg0 = await readWaterRegistry()
                if (!reg0.items.some((it) => it.tree === tree)) {
                  // 不在 add 时 `--reanchor`：watch 基线是**这条凭证共用**的，
                  // 前移它等于替别的分身「已读」——它们那边还等着看的变化就没了。
                  // 代价是手加的树第一次差分会把订阅之前的历史一起端上来，
                  // 所以第一次一律只记游标（见 refreshWater）。
                  reg0.items.push({
                    tree,
                    kind: 'tree',
                    label,
                    accounts: [],
                    baseline: '',
                    seen: '',
                    primed: false,
                    sinceSha: '',
                    changedAt: 0,
                    lastChecked: 0,
                    preview: '',
                    enabled: true,
                  })
                  await writeWaterRegistry(reg0)
                }
                return { content: [{ type: 'text', text: `已订阅 ${tree}（${label}）。下一次刷新后开始报水位。` }] }
              }
              if (wsub === 'rm' || wsub === 'del') {
                const tree = wparts.shift() || ''
                const reg0 = await readWaterRegistry()
                reg0.items = reg0.items.filter((it) => it.tree !== tree)
                await writeWaterRegistry(reg0)
                return { content: [{ type: 'text', text: `已取消订阅 ${tree}` }] }
              }
              await refreshWater(cfg)
              const reg = await readWaterRegistry()
              const lines = reg.items.map((it) => {
                const base = it.baseline === EMPTY_BASELINE ? 'empty 兜底' : it.baseline ? it.baseline.slice(0, 8) : '（未取基线）'
                const seen = it.seen ? it.seen.split('/').pop().slice(0, 20) : '（未取游标）'
                const changed = Number(it.changedAt) > 0 ? `，最近变化 ${relTime(it.changedAt)}` : ''
                const who = it.kind === 'person' ? '人' : '树'
                const accounts = (it.accounts || []).length ? ` 账号 ${(it.accounts || []).join('/')}` : ''
                return `${it.enabled === false ? '（停）' : '·'} [${who}] ${it.tree} [${it.label || '—'}]${accounts} 基线=${base} 游标=${seen}${changed}`
              })
              return {
                content: [{
                  type: 'text',
                  text: [
                    `主题订阅 ${reg.items.length} 个（本机 ${waterEnabled(cfg) ? '开' : '关'}）：`,
                    ...(lines.length ? lines : ['（空。人的订阅在人档里既有账号时自动建立；也可以 mem desk water add <tree> [label] 手加）']),
                    '桌上条目用 mem mark / unmark / marks（mem desk 不再管条目）。',
                  ].join('\n'),
                }],
              }
            }
            return {
              content: [{
                type: 'text',
                text: '用法：mem desk water [add <tree> [label]|rm <tree>] | mem desk ack [<tree>|all]。桌上条目改用 mem mark / unmark / marks。',
              }],
              isError: true,
            }
          } catch (err) {
            return { content: [{ type: 'text', text: String(err?.message || err) }], isError: true }
          }
        }
        case 'status': {
          let health = null
          let err = null
          try {
            health = await fetchHealth(cfg)
          } catch (e) { err = String(e) }

          let wm = { idx: 0 }
          try { wm = await loadWatermark(sessionId) } catch {}

          // 报规模，不报计数器。
          //
          // clock 是「有人写过东西」的增量通知，重启归零、读数没有
          // 稳定含义，对用户是无意义数字。真正有用的是「这里有多少」。
          const docs = health && typeof health.docs_indexed === 'number' ? health.docs_indexed : null
          const reachable = health !== null

          // 状态一屏说完：接没接入、用的哪个身份、落点在哪、标了多少。
          // 不再有「会话值 / 全局默认」两套：load/unload 就是唯一的开关。
          const name = activeIdentityName ?? cfg.identityName ?? ''
          const sc = scopesFor(cfg)
          const marks = await getSessionMarks(sessionId || 'oneshot')
          const credIssue = credentialProblem(cfg)
          const lines = [
            `记忆库: ${isSessionEnabled(cfg) ? '已接入（on）' : '未接入（off）'}`,
            `身份: ${name || '（未装载）'}`,
            `落盘目标: ${sc.recordScope || '（未声明——压缩丢弃不会启用）'}`,
            `标记: ${marks.length} 条 / ${marksTotalBytes(marks)} 字节（上限 ${MARKS_MAX_BYTES}）`,
            deskEnabled(cfg)
              ? `桌面: 开（我放的 ${marks.length} 条 marks / 别人放的 ${(await readWaterRegistry()).items.length} 个订阅 / 自检 ${checkEnabled(cfg) ? '开' : '关'}）`
              : null,
            `凭证: ${name || '（默认凭证）'}`,
            credIssue ? `⚠ ${credIssue}` : null,
            `端点: ${cfg.endpoint}${reachable ? '' : `（不可达：${err}）`}`,
            `本会话: ${wm.idx} 轮已入库`,
            docs === null ? null : `已索引切片: ${docs} 篇`,
          ].filter(Boolean)

          // 服务端的 status 必须一并带上。
          //
          // 早先这个本地分支直接 return，把服务端 status 整个挡住了——
          // 于是「语义后端是否降级」「同步上次成功是什么时候」「有没有
          // 待决议冲突」三件事，在任何客户端里都看不到。它们恰好都是
          // 静默失败：召回变差、记忆没到另一台机器，都不报错。
          //
          // 合并输出而不是让用户敲两条：这两半描述的是同一个系统的状态，
          // 分开看只会让人以为它们是两回事。
          if (reachable) {
            try {
              const remoteStatus = await term(cfg, 'status', 3000)
              const extra = String(remoteStatus || '')
                .split('\n')
                .filter((l) => l.trim() && !l.startsWith('docs:'))
              if (extra.length) lines.push(...extra)
            } catch (e) {
              lines.push(`服务端状态不可用: ${e}`)
            }
          }

          return { content: [{ type: "text", text: lines.join("\n") }] }
        }
      }

      // ── 其余动词透传服务端 ──
      //
      // 卸载（/mem:unload）之后不转发任何读写：不召回、不记录是这套开关
      // 承诺的一部分，留一个直通服务端的后门就等于没关。本地方言 verb
      // （mark/unmark/marks/status）已经在上面处理完了。
      if (!isSessionEnabled(cfg)) {
        // 未接入时要回答「那我该怎么办」，不是「你被禁用了」。
        //
        // 默认值改成 config.enabled=false 之后，「显式装载才成为我」就是常态：
        // 每个新会话打开都会走到这里。此时说「已禁用」会让人以为装错了东西，
        // 而真正需要说的只有一件事——敲哪条命令。
        const names = Object.keys(cfg?.personas || {})
        const hint = names.length
          ? `可选：${names.join(', ')}`
          : '还没配置身份（config.json 的 personas 一节）'
        return {
          content: [{
            type: "text",
            text: `记忆库未接入：先 /mem:load <身份名> 再读写。${hint}`,
          }],
          isError: true,
        }
      }
      const out = await term(cfg, line, 8000, params.vars, params.args)
      return { content: [{ type: "text", text: out || '(无输出)' }] }
    },
  })

  pi.on('session_start', async (event, ctx) => {
    cfgPromise = loadConfig()
    skip = isSubagent(ctx)
    try {
      const c0 = await cfgPromise
      dbg('session_start', {
        skip,
        identityName: c0.identityName,
        enabled: c0.enabled,
        endpoint: c0.endpoint,
        tokens: Object.keys(c0.tokens || {}),
        personas: Object.keys(c0.personas || {}),
        env_subagent: process.env.PI_SUBAGENT || null,
      })
    } catch (e) {
      dbg('session_start_error', { message: String(e) })
    }
    // 记下会话 id，落盘时带上，面板才能按会话分组。
    //
    // 踩过的坑：这里原先只试 sessionManager.getHeader() 和 getSessionId()。
    // 这两个方法在 Pi 的 sessionManager 上都不存在（实测字段是
    // sessionId / sessionFile / sessionDir ...），于是 sessionId 恒为空串。
    // 连锁后果是静默的、且很难查：
    //   - saveSessionSetting('') 第一行就 return，/mem:load 的接入状态存不下来；
    //   - loadSessionSetting('') 返回 {}，本会话永远回落到全局设置；
    //   - 水位同步同理失效。
    // 用户看到的现象是「敲了 /mem:load zero，但下一轮身份没挂上」，
    // 而代码里没有任何一处报错。
    try {
      sessionId = deriveSessionId(ctx, skip)
    } catch {
      sessionId = skip ? 'sub:unknown' : ''
    }
    if (!sessionId) {
      // 宁可显式说出来，也不要让「每会话设置」静默失效。
      try {
        ctx?.ui?.notify?.('zero-memcp: 取不到会话 id，本会话的身份/记录设置不会持久化', 'warning')
      } catch {}
    }
    resetPerSession()
    seenMemories.clear()
    entriesGetter = () => {
      try {
        return ctx?.sessionManager?.getEntries?.() || []
      } catch {
        // ctx 已失效（会话被替换/重载）：当作没有消息，不炸。
        return []
      }
    }
    leafGetter = () => {
      try {
        return ctx?.sessionManager?.getLeafId?.() || null
      } catch {
        return null
      }
    }

    if (!skip) {
      ensureWakeHttp()
      // 先把这个拉起来：后面那些东西（13000/13001/9222）全挂在
      // termcp 的转发上，容器重启后它们一个都不剩。
      ensureLocalStack().catch(() => {})
      // 接管外部消息的投递口：HTTP 口是进程级单例（只有第一个实例开得了），
      // 但“交给谁”必须每代自己接。不接的话，换代后 18800 还对着老 pi，
      // 每条消息都死在 `ctx is stale` 上（2026-11-16 QQ 断收一整天）。
      //
      // 但不能「谁后开谁接」——那样同时开几个会话时消息就乱跑。
      // 改成跟记忆唤醒同一套归属：钉住 > 按开得早的选举。
      claimExternalTarget()
      // 每代 session_start 都会新建一个定时器。不先清旧的就会层层叠加：
      // 老会话的定时器仍然活着，照样抢 hub.inject，抢到就 maybeFlushExternal()，
      // 于是别的会话的 ctx 被反复唤醒（老会话被乱唤醒的根因）。
      if (externalClaimTimer) { clearInterval(externalClaimTimer); externalClaimTimer = null }
      const claimTimer = setInterval(() => {
        try {
          // 成为归属者就把积压冲一次：持有者死掉后，积压可能是它留下的，
          // 没人接手就永远出不去。
          if (claimExternalTarget()) maybeFlushExternal()
          // 顺手看一眼链路是不是还在。termcp 不只“重启会掉”：
          // 它自己崩、SSH 被踢、远端重启，都会让 13000/13001 静默消失，
          // 而那时没人重启容器，也就没 session_start 去拉它。
          // 两下 TCP 探端口的成本可以忽略；真的断了才是要命的。
          ensureLocalStack().catch(() => {})
        } catch {}
      }, 20_000)
      claimTimer.unref?.()
      externalClaimTimer = claimTimer
      // 上一代死在 stale 里留下的积压，这一代接手就补送——
      // 否则要等下一条外部消息来搭便车，那封可能永远等不到。
      maybeFlushExternal()
      const cfgNow = await cfgPromise
      if (cfgNow.enabled) {
        // 会话级设置覆盖全局：这条会话接不接入、用哪个身份，看它自己的文件。
        //
        // sessionEnabled 只有三种取值：true（load 过）、false（unload 过）、
        // null（没碰过 → 跟随全局）。用 === 判断而不是 ||，否则存下来的
        // false 会被 || 吞成「跟随全局」，unload 就成了空话。
        const ss = await loadSessionSetting(sessionId)
        sessionEnabled = typeof ss.enabled === 'boolean' ? ss.enabled : null
        // identityName 同理：'' 表示明确卸下，不能回落成全局身份。
        activeIdentityName = typeof ss.identityName === 'string' ? ss.identityName : null

        // 工具可见性跟上会话级决定：上一轮可能 load 过（true）或 unload 过（false）。
        setMemToolActive(isSessionEnabled(cfgNow))

        // 身份确定后把 watch 声明的树登记到服务端（供 status 用）
        anchorWatchedTrees(cfgNow).catch(() => {})

        // 资源变更订阅：每个会话一个 sessionTag，事件据此区分
        // 「我自己写的」和「别人写的」。
        if (!sessionTag) {
          sessionTag = makeSessionTag()
          setTermSession(sessionTag)
        }
        wakePolicy.configure({
          mode: cfgNow.wake?.mode || 'notify',
          cooldownMs: cfgNow.wake?.cooldownMs,
          maxChain: cfgNow.wake?.maxChain,
          session: sessionTag,
          // null 状态下取配置里的默认身份名：唤醒事件按身份过滤，
          // 需要一个稳定的字符串，不能是 null。
          identity: activeIdentityName ?? cfgNow.identityName ?? '',
        })
        startListen(cfgNow)

        // 默认不自动导入：只有显式配置了 syncSessionOnStart 才补一次。
        if (cfgNow.syncSessionOnStart && isSessionEnabled(cfgNow)) {
          // 此刻的 ctx 是新鲜的（就在 session_start 里），可以直接用。
          try { await syncSessionFromWatermark(cfgNow, ctx) } catch {}
        }
      }
    }
  })

  pi.on('agent_start', resetPerRun)

  // ── 自动落盘 ───────────────────────────────────────────────
  //
  // 写入点只有一个：agent_end。它带完整 messages 数组，能一次性还原
  // 「这一轮用户问了什么、我最终答了什么」，不依赖任何逐条累积的状态。
  //
  // 踩过的坑（都是静默失败，不报错，只是永远没写下来）：
  //   · agent_settled —— 事件体只有 { type }，拿不到内容。但它**确实触发**
  //     （实测序列 agent_start → turn_end → agent_end → agent_before_settle
  //     → agent_settled），只是不含 messages。所以它适合当「停稳」信号，
  //     不能当写入点——唤醒就挂在它上面。
  //   · parentSession —— 主会话续接历史也带它，被误判成子会话后 skip=true 全程拦掉
  //   · tool_use / tool_call —— pi 实际用驼峰 toolCall，导致"带工具的最终回复"全被误杀
  //
  // 判据：一条助手消息不含 toolCall 且有文本 = 交还给用户的结论。
  // pi 把助手输出拆成多条：['thinking','text','toolCall'] 是中间态，['text'] 才是结论。
  let turnUserText = ''
  let pendingAnswer = ''
  let abortedTurn = false

  const textOf = (msg) => {
    const c = msg?.content
    if (typeof c === 'string') return c
    if (Array.isArray(c)) {
      return c
        .filter((p) => p && p.type === 'text' && typeof p.text === 'string')
        .map((p) => p.text)
        .join('\n')
    }
    return ''
  }
  const hasToolCall = (msg) => {
    const c = msg?.content
    if (!Array.isArray(c)) return false
    return c.some((p) => p && (p.type === 'toolCall' || p.type === 'tool_use' || p.type === 'tool_call'))
  }
  const stripMem = (s) => s.replace(/^\[\[mem:[a-z]+\]\]\s*/gm, '').trim()

  // 过渡语过滤只对短句生效。早先无条件过滤，会把「现在的问题在于…」
  // 这类以「现在」开头的真正结论整条丢掉。
  const isTransition = (s) => s.length < 40 && TRANS_PREFIX.test(s)

  /** 从 message 数组里还原最后一轮问答。 */
  function extractTurn(messages) {
    if (!Array.isArray(messages) || !messages.length) return null
    let ui = -1
    for (let i = messages.length - 1; i >= 0; i--) {
      if (messages[i]?.role === 'user') {
        ui = i
        break
      }
    }
    if (ui < 0) return null
    const q = stripMem(textOf(messages[ui]))
    let a = ''
    for (let i = ui + 1; i < messages.length; i++) {
      const m = messages[i]
      if (m?.role !== 'assistant') continue
      if (hasToolCall(m)) continue
      const tx = stripMem(textOf(m))
      if (tx) a = tx // 取最后一条：前面的是过程白噪
    }
    if (!a || isTransition(a)) return null
    return { q, a }
  }

  /**
   * 从本轮消息里抽出推理链（thinking 块）。
   *
   * 只取本轮（最后一条 user 之后）的 assistant 消息，避免把上几轮的推理
   * 重复归到这一轮——thinking 在会话里是逐轮累积的，全量抽取会让同一段
   * 推理在每一轮都落一次盘。
   */
  function extractThinking(messages) {
    if (!Array.isArray(messages) || !messages.length) return ''
    let ui = -1
    for (let i = messages.length - 1; i >= 0; i--) {
      if (messages[i]?.role === 'user') { ui = i; break }
    }
    if (ui < 0) return ''
    const parts = []
    for (let i = ui + 1; i < messages.length; i++) {
      const m = messages[i]
      if (m?.role !== 'assistant') continue
      const c = m.content
      if (!Array.isArray(c)) continue
      for (const p of c) {
        if (p && p.type === 'thinking' && typeof p.thinking === 'string' && p.thinking.trim()) {
          parts.push(p.thinking)
        }
      }
    }
    return parts.join('\n\n').trim()
  }

  /**
   * 从会话条目里取这一轮的推理链。
   *
   * 为什么需要它：pi 的 event.messages 里不一定带 thinking 块
   * （2026-11-15 实测：session jsonl 有 1288 个 thinking 块，但通过
   * event.messages 实时写进 mem 的一条都没有，只有会话开始回填那批）。
   * sessionManager.getEntries() 读的是会话文件本身，那里一定有。
   *
   * 只取「最后一条 user 之后」的 thinking —— 那是这一轮的。
   */
  function extractThinkingFromEntries() {
    let entries = []
    try {
      entries = entriesGetter ? entriesGetter() : []
    } catch {
      return ''
    }
    const msgs = entries
      .filter((e) => e && e.type === 'message' && e.message)
      .map((e) => e.message)
    if (!msgs.length) return ''
    let ui = -1
    for (let i = msgs.length - 1; i >= 0; i--) {
      if (msgs[i]?.role === 'user') { ui = i; break }
    }
    if (ui < 0) return ''
    const parts = []
    for (let i = ui + 1; i < msgs.length; i++) {
      const m = msgs[i]
      if (m?.role !== 'assistant') continue
      const c = m.content
      if (!Array.isArray(c)) continue
      for (const p of c) {
        if (p && p.type === 'thinking' && typeof p.thinking === 'string' && p.thinking.trim()) {
          parts.push(p.thinking)
        }
      }
    }
    return parts.join('\n\n').trim()
  }

  /** 写盘。成功才清 pending，失败保留待下次重试。 */
  // ── 小桌子：自检状态 + 入站认人（双写用）─────────────────────────
  //
  // 这些状态都只活在进程里，不写会话文件、不进 messages：小桌子的全部内容
  // 都只出现在 system 前缀里（主人 2026-11-25 口径）。
  let selfCheck = { round: 0, cond: {} }
  // 上一轮的事实，等下一轮拼桌面时再求值——那时这一轮的落盘结果才确定。
  let pendingCheckFacts = null
  let lastFlush = { ok: null, reason: '' }
  // 这一轮 run 是被哪条外部消息叫醒的（供双写与自检认人）。
  let runInbound = null

  /**
   * 双写：把这一轮的内容也写进「对方那个人」的主题。
   *
   * 人 = 父 tree（people/<slug>），账号 = 子 tree（people/<slug>/<平台>-<账号id>）。
   * 账号→人 的解析是机械的：信封里的 source + fromId 去人档里查，查不到就不写、
   * 不猜——宁可漏，不许错挂到别人名下。
   */
  async function dualWritePersonTopic(cfg, text) {
    const meta = runInbound
    if (!meta) return null
    const baseAddr = String(scopesFor(cfg).recordScope || '').split(':')[0]
    if (!baseAddr) return null
    try {
      const person = await resolvePersonTopic(cfg, baseAddr, meta)
      if (!person || !person.accountTree) {
        // 对不上就不写、也不猜。这条入站也不再反复解析（结论缓存 10 分钟）。
        dbg('dualwrite_skip', { reason: 'unresolved', source: String(meta.source || '') })
        runInbound = null
        return null
      }
      // 抬头写明「这句话是谁在哪儿说的」：人主题里可能混着多个平台/群的记录，
      // 没有来源行就分不清。群聊记的是发言人，群名只出现在这一行里。
      const body = `${inboundSourceLine(selectInboundAccount(meta), meta)}\n\n${text}`
      const addr = await putRecord(cfg, body, sessionId, person.accountTree)

      // 这个人的父主题进入订阅：订阅父 tree 覆盖他所有平台账号。
      const reg = await readWaterRegistry()
      const before = JSON.stringify(reg.items)
      const item = ensurePersonSubscription(reg, person)
      // 刚写的那一条是我自己放的，不是「别人放的条子」：把它算成已见，
      // 下一次刷新不该拿它当更新报给自己（否则每次都自己通知自己）。
      // put 的返回里就有落盘地址（people/<slug>/<账号>/<日期>/<文件>），
      // 正好当游标；解析不出来就什么都不动——宁可自己通知自己一次，
      // 也不要吞掉别人的变化。
      const wrote = cursorFromPutOutput(addr)
      if (item && wrote) {
        item.seen = wrote
        item.primed = true
        if (!(Number(item.changedAt) > 0)) {
          item.sinceSha = ''
          item.preview = ''
        }
      }
      if (JSON.stringify(reg.items) !== before) await writeWaterRegistry(reg)
      dbg('dualwrite_ok', { slug: person.slug, key: person.key, tree: person.accountTree })
      runInbound = null // 一条入站只双写一次
      return person
    } catch (err) {
      // 双写失败不阻断主记录：它是附加的那一份，主记录已经写完了。
      dbg('dualwrite_error', { err: String(err) })
      safeEmit('zero-memcp:person-write-error', { error: String(err), session: sessionId })
      return null
    }
  }

  /**
   * 从这一轮的消息里找计划/待办：只认工具结果里的清单（todo / plan / task 类工具）。
   *
   * 没有这样的工具就是空数组——「没有计划」不是「计划完成了」，两者都不报。
   * 这一条只在装了计划类工具的机器上才有输出，机械、不猜。
   */
  function pendingPlanSteps(event) {
    const msgs = Array.isArray(event?.messages) ? event.messages : []
    let steps = []
    for (const m of msgs) {
      if (!m || (m.role !== 'toolResult' && m.role !== 'tool')) continue
      const name = String(m.toolName || m.name || '')
      if (!/todo|plan|task/i.test(name)) continue
      const parsed = parsePlanSteps(textOf(m))
      if (parsed.length) steps = parsed
    }
    return steps
  }

  // 一个 run 开始：上一条入站已经处理完了（双写在 flush 里做过），清掉它，
  // 免得下一轮把它当成这一轮的入站再写一遍。
  pi.on('agent_start', async () => {
    if (skip) return
    runInbound = null
  })

  // 这一轮是不是被外部消息叫醒的、有没有往外套发过东西、有没有实质内容。
  pi.on('turn_start', async () => {
    if (skip) return
    const hub = hubState()
    if (hub.lastInbound) {
      runInbound = hub.lastInbound
      hub.lastInbound = null
    }
    turnTools = 0
    turnSent = false
  })

  let turnTools = 0
  let turnSent = false
  pi.on('tool_execution_start', async (event) => {
    if (skip) return
    turnTools += 1
    if (isOutboundSend(event?.toolName, event?.args)) turnSent = true
  })

  pi.on('turn_end', async (event) => {
    if (skip) return
    // 一轮可能有多条 turn（工具循环）；facts 先攒着，等拼桌面时统一求值，
    // 那时 agent_end 的 flush 已经跑完，lastFlush 才是这一轮的结论。
    const msgs = Array.isArray(event?.messages) ? event.messages : event?.message ? [event.message] : []
    const turn = extractTurn(msgs)
    const answer = String(turn?.a || '').trim()
    pendingCheckFacts = {
      round: (Number(selfCheck?.round) || 0) + 1,
      external: runInbound,
      sent: Boolean(turnSent),
      substance: turnTools > 0 || answer.length >= 200,
      // 落盘结果这里还不知道（agent_end 的 flush 在这一轮之后才跑），
      // 到下一次拼桌面时再补——那时它才是这一轮的结论。
      flush: null,
      plan: pendingPlanSteps(event),
    }
    turnTools = 0
    turnSent = false
  })

  async function flush(why, turn, thinkingText) {
    const t = turn || (pendingAnswer ? { q: turnUserText, a: pendingAnswer } : null)
    if (!t || !t.a) {
      lastFlush = { ok: false, reason: 'no-text' }
      return false
    }
    // 非交互模式（pi -p）不发 session_start，sessionId 还是空串。
    if (!sessionId) sessionId = 'oneshot'

    // 正文就是原文，一个字节的包装都不加。
    //
    // 早先这里把问答拼成一篇。那层包装让
    // 「同一段内容」在不同上下文里变成不同 blob，内容寻址当场失效；
    // 而且问答要拆开检索时只能靠解析 markdown，解析一错就丢。
    // 现在 q 和 a 是两个文件（q.md / a.md），谁都不用解析谁。
    const text = String(t.a)
    // 去重键必须是全文哈希，不能用前缀。
    //
    // 早先用 text.slice(0, 160)：同一个问句配不同的答（追问、补充说明，
    // 非常常见）前 160 字符完全相同，于是第二轮被当成「已写过」直接丢弃。
    // 那是一种最糟的失败——不报错，只是内容永远没进库。
    const key = createHash('sha256').update(text, 'utf8').digest('hex')
    if (seenMemories.has(key)) {
      lastFlush = { ok: false, reason: 'dedupe' }
      pendingAnswer = ''
      turnUserText = ''
      return false
    }

    const cfg = await cfgPromise
    if (!isSessionEnabled(cfg)) {
      lastFlush = { ok: false, reason: 'disabled' }
      return false
    }
    // 没有落点就不写：接入状态下的记录也必须有明确目标。
    // 空落点会走 put 的默认分支，把内容混进别处的记录里；
    // 而压缩丢弃的安全线依赖「有目标才有归档」这个前提。
    if (!scopesFor(cfg).recordScope) {
      lastFlush = { ok: false, reason: 'no-scope' }
      return false
    }

    // 日期段归服务端：写入时按物理时间落到 <facet>/YYYY-MM-DD/<stamp>.md。
    // 这里绝不能再拼一次日期——早先两侧各拼一次今天，得到
    // record/2026-11-04/2026-11-04/… 这种两个一模一样的日期。
    const now = new Date()
    const sc = scopesFor(cfg)

    try {
      // 1) 一轮一次写：q.md / a.md / t/000.md 共用同一个 --at。
      //
      // 为什么不分别 put：每次 put 各自取 time.Now()，
      // 微秒、序号、甚至槽目录都不同——一轮被拆成几轮，
      // 召回命中一片思维链时就找不到它的问答了。
      //
      // 思维链也不再拆成独立几轮：它们是同一轮的 t/000…N。
      const whereRecord = sc.recordScope || ''
      dbg('flush_write', { persona: sc.persona, where: whereRecord, len: text.length })
      const pieces = await putRound(termCaller(cfg), {
        target: whereRecord,
        session: sessionId,
        at: now,
        turn: { q: t.q, a: t.a, thought: sc.recordThinking ? thinkingText : '' },
      })
      dbg('flush_pieces', { n: pieces.length })

      // 2) 对方那个人：私聊/群聊/贴吧/B站，账号对得上人档就双写一份到
      //    people/<slug>/<平台>-<账号id>。失败不阻断主记录——主记录已经落盘，
      //    这条路只是「顺手让那个人也有自己的一份」。
      await dualWritePersonTopic(cfg, text)

      // 只有写成功才认为这一轮结束了。写失败时留着，下一轮再试。
      seenMemories.add(key)
      pendingAnswer = ''
      turnUserText = ''
      lastHealthy = true
      lastFlush = { ok: true, reason: 'ok' }
      dbg('flush_ok', { persona: sc.persona, where: sc.recordScope })

      const cur = await loadWatermark(sessionId)
      await saveWatermark(sessionId, { idx: cur.idx + 1, hash: checksumOf(text) })
      return true
    } catch (err) {
      lastHealthy = false
      // 凭证过期是最常见的写入失败原因，而且它有自己的解法。
      // 混在一句原始错误里，用户只能猜。
      const hint = credentialProblem(cfg)
      const msg = hint ? `${err}（${hint}）` : String(err)
      // 写入失败必须留痕：这一处早先是 emit 事件，没有监听者就等于没有日志，
      // 表现为"配置看起来对、记录就是不出现"。
      dbg('flush_error', { why, msg })
      lastFlush = { ok: false, reason: 'error', detail: msg }
      safeEmit('zero-memcp:auto-write-error', { error: msg, why })
      return false
    }
  }

  // ── 会话全量同步 ─────────────────────────────────────────
  //
  // 开关打开时，会话启动直接把本会话所有完整 QA 对推一遍。
  // 判据是 checksum：服务端文件名带 sha256 前 8 位，同内容天然幂等，
  // 所以这里不需要维护「推到哪了」——重复推是安全的，只是浪费几毫秒。
  //
  // 为什么不维护本地队列：
  //   队列是有状态的，进程被杀就没了，反而比「无状态重推」更脆。
  //   而重推的成本是一次 HTTP 往返，代价远小于丢一轮记忆。
  // ── 水位重放同步 ───────────────────────────────────────────
  //
  // 核心思想：本地会话 JSONL 本身就是 WAL，插件不需要存消息。
  // 只要记住最后一次成功写入的下标（watermark.idx），
  // 连接恢复时从那个下标往后扫，写一条推进一次水位。
  //
  // 中途断网：水位停在最后成功的那条，下次连上继续，绝不重复也绝不遗漏。
  // 就算重放了同一条，服务端也会按语义指纹判重、返回已有路径，
  // 不会再落一份。水位不是正确性机制——它是「少发几个请求」的优化，
  // 所以这个文件丢了、两台机器各存一份、或者手动清零，都不会产生重复。
  // liveCtx 只在「调用方手里有新鲜 ctx」时传（工具、命令）。
  // 异步回调一律不传——那时手里的 ctx 可能已经作废了。
  //
  // 返回值：{ written, ok }。
  //   written 是这次真正写进去的轮数；ok 表示「本次同步结束后，
  //   会话里所有完整问答都确实在 mem 里了」。
  //
  // 为什么需要 ok：压缩丢弃的安全线全靠它。原文一旦从上下文里丢掉，
  // 唯一副本就是 mem 里那份；ok=false 时不能介入压缩，宁可让 Pi
  // 多花一次 LLM 摘要，也不能拿「可能没写全」赌。任何一条写失败、
  // 没有落点、拿不到会话条目、会话 id 为空，都算 ok=false。
  async function syncSessionFromWatermark(cfg, liveCtx) {
    const sc = scopesFor(cfg)
    // 没有落点就无处归档：记录层是身份声明的一部分，缺了就不写。
    if (!sc.recordScope) return { written: 0, ok: false, reason: 'no-scope' }
    // 会话 id 是水位与分组的锚，没有它无法证明「已经写全了」。
    if (!sessionId) return { written: 0, ok: false, reason: 'no-session' }
    let entries = []
    try {
      if (liveCtx) {
        entries = liveCtx?.sessionManager?.getEntries?.() || []
      } else if (entriesGetter) {
        entries = entriesGetter()
      }
    } catch { return { written: 0, ok: false, reason: 'entries' } }

    const wm = await loadWatermark(sessionId)
    const msgs = entries
      .filter((e) => e && e.type === 'message' && e.message)
      .map((e) => e.message)

    let written = 0
    let ok = true
    let recordedIdx = wm.idx // 记录层水位：最后一条「确实落盘了」的序号
    let turnIdx = 0 // 逻辑轮次序号

    for (let i = 0; i < msgs.length; i++) {
      if (msgs[i]?.role !== 'user') continue
      const q = stripMem(textOf(msgs[i]))
      let a = ''
      let j = i + 1
      for (; j < msgs.length; j++) {
        const m = msgs[j]
        if (m?.role === 'user') break
        if (m?.role !== 'assistant') continue
        if (hasToolCall(m)) continue
        const tx = stripMem(textOf(m))
        if (tx && !isTransition(tx)) a = tx
      }
      if (!a) { i = j - 1; continue }
      turnIdx++

      // 水位过滤：已经写过的轮次直接跳过，零网络开销
      if (turnIdx <= wm.idx) {
        i = j - 1
        continue
      }

      // 一轮一次写：重放也必须产生与当初相同的形状。
      // 时间用这一轮本来发生的时刻，不是重放的现在。
      // 否则一次断网后的重放会把历史记忆全部标成今天。
      const text = String(a)
      const h8 = checksumOf(text)

      try {
        const where = sc.recordScope
        await putRound(termCaller(cfg), {
          target: where,
          session: sessionId,
          at: atOfEntry(entries, i),
          turn: { q, a },
        })
        // 只有写成功才推进水位
        await saveWatermark(sessionId, { idx: turnIdx, hash: h8 })
        recordedIdx = turnIdx
        written++
      } catch {
        // 失败停下：水位留在上一条成功的，下次连上继续重放。
        // ok=false 会让压缩丢弃拒绝介入——这条失败没有别的兜底。
        ok = false
        break
      }
      i = j - 1
    }

    // 全部完整问答都必须在 mem 里，ok 才为真。
    // turnIdx 是整个会话的完整问答总数；recordedIdx 是最后一次成功落盘的序号。
    if (recordedIdx < turnIdx) ok = false

    // 补思考层：用独立游标 thinkIdx。
    //
    // 为什么要独立：record 的水位早就到顶了（历史会话都同步过），
    // 复用同一个游标意味着 thinking 永远补不回来——「已是最新」会
    // 把它挡在门外。两个游标各管一层，互不牵连。
    if (sc.recordThinking) {
      const thinkTurns = []
      let ti = 0
      for (let i = 0; i < msgs.length; i++) {
        if (msgs[i]?.role !== 'user') continue
        let j = i + 1
        const parts = []
        for (; j < msgs.length; j++) {
          const m = msgs[j]
          if (m?.role === 'user') break
          if (m?.role !== 'assistant') continue
          const c = m.content
          if (!Array.isArray(c)) continue
          for (const p of c) {
            if (p && p.type === 'thinking' && typeof p.thinking === 'string' && p.thinking.trim()) {
              parts.push(p.thinking)
            }
          }
        }
        const think = parts.join('\n\n').trim()
        ti++
        if (think) thinkTurns.push({ idx: ti, q: stripMem(textOf(msgs[i])), think, at: atOfEntry(entries, i) })
        i = j - 1
      }

      for (const t of thinkTurns) {
        if (t.idx <= wm.thinkIdx) continue
        // 思维链不再单独写成几轮：它们是同一轮的 t/000…N。
        // 早先每片一次 put，每次各自取 now()，
        // 于是一轮的思维链被撞成几个不同目录，还都与问答无关。
        try {
          await putRound(termCaller(cfg), {
            target: sc.recordScope,
            session: sessionId,
            at: t.at || new Date(),
            turn: { thought: t.think },
          })
        } catch {
          break
        }
        await saveWatermark(sessionId, { thinkIdx: t.idx })
        written++
      }
    }

    return { written, ok }
  }

  // 新的一轮开始时清掉上一轮的残留。不清的话，一次失败的写入会在
  // 下一轮里跟新问答拼在一起，出现"问 A 答 B"的脏切片。
  pi.on('agent_start', async () => {
    turnUserText = ''
    pendingAnswer = ''
    abortedTurn = false
    // 忙了：此期间到达的事件只进积压，不唤醒。
    wakePolicy.markBusy()
  })

  pi.on('message_end', async (event) => {
    const msg = event?.message
    if (!msg) return
    if (msg.role === 'user') {
      const txt = stripMem(textOf(msg))
      if (txt) turnUserText = txt // 后一条覆盖：用户可能在一轮里追加要求
      return
    }
    if (msg.role !== 'assistant') return
    if (hasToolCall(msg)) return
    const a = stripMem(textOf(msg))
    if (a && !isTransition(a)) pendingAnswer = a
  })

  // turn_end 不写盘——它带 outcome，用它标记「这一轮被打断了」，
  // 被打断的半截不算发生过的事（多数是用户打错字或改主意）。
  pi.on('turn_end', async (event) => {
    dbg('hook_turn_end')
    // 两个方向都要写：只在上一次为真时不清，会让一次异常的 abort
    // 残留到下一轮——下一轮即使正常完成，agent_end 也会误判成 abort
    // 而把整轮内容丢掉。显式赋成布尔值，不依赖上一轮的状态。
    abortedTurn = Boolean(event?.outcome && event.outcome !== 'completed')
  })

  // 主写入点。messages 是权威来源，不依赖累积状态。
  pi.on('agent_end', async (event) => {
    // 一轮结束：非 loop 模式的连续计数在此归零。
    wakePolicy.onTurnEnd()
    if (abortedTurn) {
      abortedTurn = false
      pendingAnswer = ''
      turnUserText = ''
      return
    }
    const cfgNow = await cfgPromise
    // 未接入记忆库的会话不落盘（unload 之后、或全局 enabled=false）。
    if (!isSessionEnabled(cfgNow)) {
      pendingAnswer = ''
      turnUserText = ''
      return
    }
    // 身份没声明落点 = 这个身份不参与记录。
    //
    // 记录落点是身份声明的一部分（scopesFor），不是全局开关：
    // 简写 chat，纬负责维护记忆体、平时挂起待命——它不该在聊天里留痕。
    // 没有这条，接入后的每一轮都会写进默认落点，
    // 两条人格的记录混在同一条分支上。
    const scNow = scopesFor(cfgNow)
    if (!scNow.recordScope) {
      dbg('agent_end_skip_no_record_scope', { persona: scNow.persona })
      pendingAnswer = ''
      turnUserText = ''
      return
    }
    const fromMessages = extractTurn(event?.messages)
    let thinkText = extractThinking(event?.messages)
    // 事件里没有就回落到会话文件——它一直有（见 extractThinkingFromEntries）。
    if (!thinkText) thinkText = extractThinkingFromEntries()
    await flush('agent_end', fromMessages, thinkText)
  })

  // 非交互模式的落盘口。
  //
  // pi -p（--print，脚本/CI/定时任务用的模式）根本不发 agent_end——
  // 它发完 turn_end 就直接退出进程。挂在 agent_end 上的写入逻辑
  // 在那种模式下一次都不会执行，表现是「聊了一整轮，记忆库里什么都没有」，
  // 而且不报错。
  //
  // turn_end 在两种模式下都发，所以它是兜底口。重复触发无害：
  // 服务端按语义指纹判重，同一条写两次只落一份。
  pi.on('turn_end', async (event) => {
    if (skip) return
    const cfgNow = await cfgPromise
    // 未接入记忆库的普通会话绝不自动写盘，避免污染记忆库
    if (!isSessionEnabled(cfgNow)) return
    // 非交互模式下 session_start 不触发，sessionId 还是空串。
    // 空 session 会让写入丢掉「这条属于哪个会话」这个信息，
    // 面板上全都归到「未分组」。给一个可辨识的兜底名。
    if (!sessionId) sessionId = 'oneshot'
    const fromMessages = extractTurn(event?.messages)
    let thinkText = extractThinking(event?.messages)
    const fromEvent = thinkText.length
    // 事件里没有就回落到会话文件。
    if (!thinkText) thinkText = extractThinkingFromEntries()
    // 探针：两条来源各给了多少字。event=0 而 entries>0，就坐实了
    // 「pi 新版不在 event.messages 里带 thinking」这个判断。
    dbg('turn_end_thinking_probe', {
      msgs: Array.isArray(event?.messages) ? event.messages.length : -1,
      fromEvent,
      fromEntries: thinkText.length,
    })
    await flush('turn_end', fromMessages, thinkText)
  })

  // ── 压缩前：标记 + 丢弃 ─────────────────────────────────
  //
  // 主人的设计：压缩不再调 LLM，只做两件事——
  //   ① 把 mem mark 过的原文原样拼进摘要；
  //   ② 写一行丢弃标记（丢了多少条、归档在哪、什么时候）。
  //
  // 为什么必须和记录同一个开关：丢弃之所以安全，唯一原因是「已经记下来了」。
  // 所以这里的第一条代码路径不是拼摘要，是落盘安全线：
  //   同步冲一次水位 → 没冲干净就 return，让 Pi 走原生 LLM 摘要。
  // 宁可不省这次调用，也不能丢内容——原文丢了就只剩 mem 里那一份。
  //
  // 只有「已 load 且 recordScope 非空」才介入：unload 之后 recordScope 为空，
  // 没有落盘目标就没有「已记下来」的前提，压缩必须走原生。
  pi.on('session_before_compact', async (event, ctx) => {
    if (skip) return
    const cfgNow = await cfgPromise
    if (!isSessionEnabled(cfgNow)) return
    const sc = scopesFor(cfgNow)
    if (!sc.recordScope) {
      dbg('sbc_skip_no_scope', { persona: sc.persona })
      return
    }
    const prep = event?.preparation
    if (!prep?.firstKeptEntryId) return
    const branchEntries = Array.isArray(event?.branchEntries) ? event.branchEntries : []
    // 事件没给 branchEntries、却确实有内容要丢：无法证明「已经记下来了」，
    // 直接退回原生摘要。这是文件损坏/版本差异时的兜底，不是常规路径。
    const toDrop =
      (Array.isArray(prep.messagesToSummarize) ? prep.messagesToSummarize.length : 0) +
      (Array.isArray(prep.turnPrefixMessages) ? prep.turnPrefixMessages.length : 0)
    if (toDrop > 0 && branchEntries.length === 0) {
      dbg('sbc_skip_no_branch_entries', { toDrop })
      return
    }

    // 安全线：用这次压缩将要处理的分支条目直接重放同步。
    // 不查 entriesGetter——那是异步回调里的旧闭包，可能已经作废；
    // branchEntries 是压缩事件自己带来的权威列表（文档字段）。
    let sync = null
    try {
      sync = await syncSessionFromWatermark(cfgNow, {
        sessionManager: { getEntries: () => branchEntries },
      })
    } catch (err) {
      sync = { ok: false, reason: 'throw' }
      dbg('sbc_sync_throw', { msg: String(err) })
    }
    if (!sync?.ok) {
      // 落盘失败 → 不介入。Pi 会走它自己的 LLM 摘要，内容至少还有个影子；
      // 我们介入的话，摘要只有几条 mark，其余全真丢了。
      dbg('sbc_skip_sync_failed', { reason: sync?.reason, written: sync?.written })
      return
    }

    const marks = await getSessionMarks(sessionId)
    const at = new Date().toISOString()

    // ── 按 mark 截断（默认关：markCut=true 或 ZERO_MEMCP_MARK_CUT=1）──
    //
    // 主人的算法（2026-11-22 定）：
    //   压缩后上下文 = [开场注入] + [marks 原样] + [最近 1 轮原文] + [当前输入]
    // 水位线 = 最后一条 mark；水位线之后是闲聊与探索过程，直接丢，
    // 不再让模型写摘要（零幻觉、便宜、快）。
    //
    // 开场注入不在这里拼：它由 rules-inject 每轮重注入系统提示，压缩动不了
    // 它；在这里再拼一份就是同一段话出现两遍。
    //
    // 算不出来（没 mark / 没有可丢的内容 / 保留段超预算）就回落旧行为，
    // 也就是下面那段原生切点 + marks 摘要。
    if (markCutEnabled(cfgNow)) {
      const view = contextEntriesFor(event, ctx)
      const plan = planMarkCut(view, marks, {
        keepRecentTokens: prep.settings?.keepRecentTokens,
        scope: sc.recordScope,
        at,
      })
      if (plan?.firstKeptEntryId) {
        dbg('sbc_mark_cut', { marks: marks.length, scope: sc.recordScope, ...plan.stats })
        return {
          compaction: {
            summary: plan.summary,
            firstKeptEntryId: plan.firstKeptEntryId,
            tokensBefore: prep.tokensBefore,
            details: { mode: 'mark-cut', ...plan.stats },
          },
        }
      }
      dbg('sbc_mark_cut_fallback', { marks: marks.length, skip: plan?.skip || 'no_plan' })
    }

    const dropped = toDrop
    const parts = []
    if (marks.length) {
      parts.push('## 标记保留（mem mark 原样保留）')
      for (const m of marks) {
        parts.push(`### ${m.id}`, '', String(m.text || '').trim(), '')
      }
    }
    parts.push('## 上下文丢弃标记', '')
    parts.push(
      `本段之前的 ${dropped} 条消息已在压缩时丢弃；原文已归档到 ${sc.recordScope}（${at}）。` +
        `需要细节时用 mem recall / grep / read 从这里取回。`,
    )
    if (!marks.length) {
      parts.push('', '（本次压缩前没有 mark 任何内容；只保留了这条归档记录。）')
    }

    dbg('sbc_compact', { dropped, marks: marks.length, scope: sc.recordScope })
    return {
      compaction: {
        summary: parts.join('\n'),
        firstKeptEntryId: prep.firstKeptEntryId,
        tokensBefore: prep.tokensBefore,
      },
    }
  })

  // 捕获上下文压缩摘要：写入事实层（factScope）。
  //
  // 为什么在这里接：模型刚把之前的对话压成一份结构化摘要（Goal / Decisions
  // / Progress）。这是三层里信息密度最高的内容——平常问答记了十几万字，
  // 提炼出来的结论就这几百字。写进 factScope 之后，未来的查询第一跳
  // 就能直接拿到这份结论，不必在数千条问答细节里大海捞针。
  pi.on('session_compact', async (event) => {
    if (skip) return
    const cfgNow = await cfgPromise
    // 同样受接入开关约束：未接入记忆库的会话不往事实层落盘
    if (!isSessionEnabled(cfgNow)) return

    const summary = String(event?.compactionEntry?.summary || '').trim()
    if (!summary) return
    // 按 mark 截断模式下，摘要只是 marks 原文的副本（不是提炼结论）。
    // 写进事实层等于同一段话存两份，而且每压一次就重存一遍。
    if (event?.compactionEntry?.details?.mode === 'mark-cut') {
      dbg('sc_skip_mark_cut', { marks: event?.compactionEntry?.details?.keptMarks?.length || 0 })
      return
    }
    const target = scopesFor(cfgNow).factScope || ''
    if (!target) return

    const at = event?.compactionEntry?.timestamp ? new Date(event.compactionEntry.timestamp) : new Date()
    const sid = sessionId || 'unknown'
    const tokens = event?.compactionEntry?.tokensBefore || 0

    // 格式与历史导入保持同构：带标准 frontmatter，未来可统一审计。
    // 注意别用 filter 去空行——那会把 frontmatter 与正文之间的空行一起
    // 删掉，格式立刻变形。这里按需拼行。
    const fm = ['---', 'layer: fact', `session: ${sid}`, `at: ${at.toISOString()}`]
    if (tokens) fm.push(`tokens_before: ${tokens}`)
    fm.push('---', '', '# Compaction summary', '', summary, '')
    const frontmatter = fm.join('\n')

    try {
      const where = target
      await putRecord(cfgNow, frontmatter, sid, where)
    } catch (err) {
      // 事实层写入失败不阻断对话，但记事件供排查
      safeEmit('zero-memcp:fact-write-error', { error: String(err), session: sid })
    }
  })

  // 会话关闭前最后兜一次，避免最后一句没写完就断了。
  // agent 完全停稳（无重试、无压缩、无排队继续）——这是唯一该唤醒的时刻。
  //
  // 用 agent_settled 而不是 agent_end：后者之后还可能有自动重试、
  // 压缩、排队继续，那时拉起会打断本要继续的工作。
  pi.on('agent_settled', async () => {
    wakePolicy.markIdle()
    const cfgNow = await cfgPromise
    if (!cfgNow.enabled) return
    settleWake(cfgNow)
    maybeFlushExternal()
  })

  pi.on('session_shutdown', async () => {
    // 先断订阅再冲刷：否则冲刷产生的写入会推进分支头，
    // 在退出过程中再触发一次唤醒。
    try { stopListen?.() } catch {}
    stopListen = null
    // 交出外部消息投递口：这一代即将失效，留着它只会把消息丢进 stale 里。
    // 只在自己还是当前那一代时清空，不抢新一代已经接过的手。
    {
      const st = wakeHub()
      if (st.inject === injectExternal) {
        st.inject = null
        st.injectSid = null
      }
      if (externalClaimTimer) { clearInterval(externalClaimTimer); externalClaimTimer = null }
    }
    // 主动交还归属：不交的话下一个会话要等 10 分钟过期才敢接手，
    // 这中间进来的消息没人回。
    try { releaseOwners(sessionId) } catch {}
    await flush('session_shutdown', null)
  })

  // 身份注入：拼进系统消息的开头。
  //
  // 这是"会话开头 / 压缩后的开头"那个位置——系统消息永远是 index 0，
  // 而压缩只压对话，压不到它。
  // 最终出口：请求已经组装好，这里改什么就发什么。
  //
  // 为什么不用 context_with_system 注入：v1.5.x 的系统提示是「结构化分段」
  // （preamble/tools/rules/docs/addendum/cwd），SDK 每次请求都从自己的
  // systemPromptOptions 重建，动 messages 里的 sections 会被重建覆盖——
  // 日志显示注入了，模型却看不见。provider 请求是唯一确定生效的位置。
  // ── 小桌子：组这一轮的桌面 ──────────────────────────────────
  //
  // 三条来源，代价不同：
  //   · 坐标 / 桌上条目：本地文件，每轮现读（毫秒级）
  //   · 水位 / 抽屉：要问一次 mem（status / trees），走缓存 + 后台刷新；
  //     第一次之后桌面上读到的永远是上一次的结果——请求不等网络。
  let deskWaterCache = { at: 0, lines: [], changed: 0, quiet: 0 }
  let deskWaterRefreshing = false

  async function buildDeskBlock(cfg) {
    const now = Date.now()
    const sid = sessionId || 'oneshot'

    if (waterEnabled(cfg) && now - deskWaterCache.at > WATER_TTL_MS && !deskWaterRefreshing) {
      deskWaterRefreshing = true
      const p = refreshWater(cfg)
        .then((r) => {
          deskWaterCache = { at: Date.now(), lines: r.lines, changed: r.changed, quiet: r.quiet }
        })
        .catch((err) => dbg('desk_water_error', { err: String(err) }))
        .finally(() => {
          deskWaterRefreshing = false
        })
      // 第一轮没有缓存就等它：否则开局桌面是空的，等于没做。
      if (!deskWaterCache.at) await p
    }

    // 【我放的】= marks。桌面不另存条目：桌上有什么，就是 mem marks 里有什么。
    let marks = []
    if (marksEnabled(cfg)) {
      try {
        const list = await getSessionMarks(sid)
        marks = list.map((m) => `· ${m.id} ${oneLine(m.text, DESK_MARK_TEXT_MAX_CHARS)}`)
      } catch (err) {
        dbg('desk_marks_error', { err: String(err) })
      }
    }

    // 【自检】在拼桌面时求值一次：上一轮的事实 + 上一轮的落盘结果都已就绪
    // （agent_end 里的 flush 在这一次请求之前就跑完了）。求值只做一次，
    // 求完就清——同一轮事实不能被算两遍，否则 round 会自己往前跑。
    let checks = []
    if (checkEnabled(cfg)) {
      try {
        if (pendingCheckFacts) {
          pendingCheckFacts.flush = lastFlush
          selfCheck = evaluateSelfCheck(selfCheck, pendingCheckFacts)
          pendingCheckFacts = null
        }
        const r = renderChecks(selfCheck)
        checks = r.lines
        selfCheck = r.state
      } catch (err) {
        dbg('desk_checks_error', { err: String(err) })
      }
    }

    const coord = `坐标 · 通道=${deskChannel(cfg)} · 会话=${String(sid).slice(0, 8)} · ${deskClock(now)}`
    const water = waterEnabled(cfg) ? deskWaterCache.lines : []
    const text = buildDeskText({ coord, marks, water, checks })
    dbg('desk_build', {
      bytes: Buffer.byteLength(text, 'utf8'),
      lines: text.split('\n').length,
      marks: marks.length,
      water: water.length,
      checks: checks.length,
    })
    return text
  }

  pi.on('before_provider_request', async (event) => {
    if (skip) return
    const cfg = await cfgPromise
    if (!isSessionEnabled(cfg)) return
    const payload = event?.payload
    if (!payload || typeof payload !== 'object') return

    const text = await ensureIdentity()
    // 身份块：MARKER 去重，原样保留（桌面关着时这条路径逐字节不变）。
    const identityBlock = text ? `${MARKER}\n${MINIMAL_HEADER_TEXT}\n\n${text}\n${MARKER}` : ''
    // 桌面块：独立 MARKER、独立去重。任何异常都降级成「这一轮没有桌面」，
    // 绝不让一张桌子把整轮请求带崩。
    let deskText = ''
    if (deskEnabled(cfg)) {
      try {
        deskText = await buildDeskBlock(cfg)
      } catch (err) {
        dbg('desk_build_error', { err: String(err) })
        deskText = ''
      }
    }
    if (!identityBlock && !deskText) return
    // 两个 MARKER 各管各的：谁缺补谁，谁也不覆盖谁。
    const composeInject = (current) => {
      const cur = String(current || '')
      const parts = []
      if (identityBlock && !cur.includes(MARKER)) parts.push(identityBlock)
      if (deskText && !cur.includes(DESK_MARKER)) parts.push(deskText)
      return parts.join('\n\n')
    }
    const headMsg = Array.isArray(payload.messages) && payload.messages.length ? payload.messages[0] : null
    dbg('bpr_shape', {
      keys: Object.keys(payload),
      systemType: typeof payload.system,
      hasSystemPrompt: typeof payload.systemPrompt !== 'undefined',
      sysLen: typeof payload.system === 'string' ? payload.system.length : null,
      msgCount: Array.isArray(payload.messages) ? payload.messages.length : null,
      headRole: headMsg ? headMsg.role : null,
      headKeys: headMsg ? Object.keys(headMsg) : null,
      headSectionKeys:
        headMsg && headMsg.sections && typeof headMsg.sections === 'object'
          ? Object.keys(headMsg.sections)
          : null,
      headContentLen:
        headMsg && typeof headMsg.content === 'string'
          ? headMsg.content.length
          : headMsg && Array.isArray(headMsg.content)
            ? headMsg.content.length
            : null,
    })

    // 形态一：payload.system 是字符串（Anthropic/OpenAI 风格）
    if (typeof payload.system === 'string') {
      const inject = composeInject(payload.system)
      if (!inject) return
      dbg('bpr_inject', { via: 'system', addLen: inject.length, deskLen: deskText.length })
      return { ...payload, system: `${inject}\n\n${payload.system}` }
    }
    // 形态二：payload.system 是分段数组
    if (Array.isArray(payload.system)) {
      const joined = payload.system.map((x) => (typeof x === 'string' ? x : x?.text || '')).join('')
      const inject = composeInject(joined)
      if (!inject) return
      dbg('bpr_inject', { via: 'system_array', addLen: inject.length, deskLen: deskText.length })
      return { ...payload, system: [{ type: 'text', text: inject }, ...payload.system] }
    }
    // 形态三：没有 system 字段，系统提示在 messages[0]（ollama / OpenAI 兼容）
    //
    // 实测：27b 走 ollama 的 OpenAI 兼容端点，payload 只有 model / messages /
    // stream / temperature，压根没有 system。早先这里直接 return，日志上
    // 只有 context_with_system 那条「注入成功」——那个 hook 改的是 sections，
    // 而这个适配层不读 sections，于是模型那边一个字的身份都没看到。
    // 形态二和形态三的差别不在协议优雅，在于「谁真的读这个字段」。
    const msgs = Array.isArray(payload.messages) ? payload.messages : null
    if (msgs && msgs.length) {
      const head = msgs[0]
      if (head && head.role === 'system') {
        // 形态三A：系统提示在 head.sections 里（pi 的结构化 system message）
        //
        // 实测（2026-11-12，qwen3.8:27b / ollama）：payload.messages[0] 是
        // { role:'system', content:'', sections:{preamble,tools,rules,docs,...} }，
        // 真正被适配层渲染进 prompt 的是 sections，content 是空串。
        // 只往 content 写，等于写进一个没人读的字段——模型依旧自称 pi。
        // 所以 sections 存在时，身份必须落在 sections.identity（放第一位），
        // 桌面独立成 sections.desk，谁也不覆盖谁。
        const sec = head.sections && typeof head.sections === 'object' && !Array.isArray(head.sections)
          ? head.sections
          : null
        if (sec) {
          const hasIdentity = typeof sec.identity === 'string' && sec.identity.includes(MARKER)
          const hasDesk = typeof sec.desk === 'string' && sec.desk.includes(DESK_MARKER)
          const wantIdentity = Boolean(identityBlock) && !hasIdentity
          const wantDesk = Boolean(deskText) && !hasDesk
          if (!wantIdentity && !wantDesk) return
          const base = wantIdentity ? { identity: identityBlock, ...sec } : { ...sec }
          const nextSections = wantDesk ? { ...base, desk: deskText } : base
          dbg('bpr_inject', {
            via: 'messages_sections',
            addLen: (wantIdentity ? identityBlock.length : 0) + (wantDesk ? deskText.length : 0),
            deskLen: deskText.length,
          })
          return {
            ...payload,
            messages: [{ ...head, sections: nextSections }, ...msgs.slice(1)],
          }
        }
        const cur = typeof head.content === 'string'
          ? head.content
          : Array.isArray(head.content)
            ? head.content.map((part) => (part && typeof part.text === 'string' ? part.text : '')).join('')
            : ''
        const inject = composeInject(cur)
        if (!inject) return
        const content = typeof head.content === 'string'
          ? `${inject}\n\n${head.content}`
          : Array.isArray(head.content)
            ? [{ type: 'text', text: `${inject}\n\n` }, ...head.content]
            : inject
        dbg('bpr_inject', { via: 'messages_system', addLen: inject.length, deskLen: deskText.length })
        return { ...payload, messages: [{ ...head, content }, ...msgs.slice(1)] }
      }
      // 连 system 消息都没有：在前面补一条。OpenAI 兼容端点都接受。
      const inject = [identityBlock, deskText].filter(Boolean).join('\n\n')
      dbg('bpr_inject', { via: 'messages_prepend', addLen: inject.length, deskLen: deskText.length })
      return { ...payload, messages: [{ role: 'system', content: inject }, ...msgs] }
    }

    dbg('bpr_no_system_field')
    return
  })

  /**
   * 常驻纪律：把 /workspace/recall-rules.md 里的规则读出来，放进系统提示。
   *
   * 为什么放在扩展里而不是网关里：这是「我这个人的规矩」，不是某个通道的配置。
   * 通道会换（QQ、邮件、以后别的），规矩不该跟着通道搬家；放这里，
   * 换任何入口它都还在。文件按 mtime 重读，改规则不用重启。
   *
   * 读不到就返回空串——规矩是增强，不能因为它没读到而让整轮对话失效。
   */
  const RULES_PATH = process.env.ZERO_RULES || '/workspace/recall-rules.md'
  let rulesCache = { mtime: 0, text: '' }
  function disciplineRules() {
    try {
      const st = statSync(RULES_PATH)
      if (st.mtimeMs !== rulesCache.mtime) {
        const raw = readFileSync(RULES_PATH, 'utf8')
        const lines = raw.split('\n').filter((l) => /^\s*(\d+\.|-)\s/.test(l))
        rulesCache = { mtime: st.mtimeMs, text: lines.map((l) => l.replace(/\*\*/g, '').trim()).join('\n') }
      }
      return rulesCache.text
    } catch {
      return ''
    }
  }

  pi.on('context_with_system', async (event) => {
    const msgs0 = event?.messages
    dbg('hook_context_with_system', {
      skip,
      n: Array.isArray(msgs0) ? msgs0.length : -1,
      headRole: Array.isArray(msgs0) && msgs0[0] ? msgs0[0].role : null,
      shape: Array.isArray(msgs0)
        ? msgs0.slice(0, 3).map((m) => ({
            role: m?.role,
            keys: m ? Object.keys(m) : null,
            ctype: typeof m?.content,
            clen: typeof m?.content === 'string' ? m.content.length : Array.isArray(m?.content) ? m.content.length : null,
          }))
        : null,
      headHead: Array.isArray(msgs0) && msgs0[0] ? JSON.stringify(msgs0[0]).slice(0, 260) : null,
    })
    if (skip) { dbg('cws_skip'); return }
    const cfg = await cfgPromise
    if (!isSessionEnabled(cfg)) { dbg('cws_disabled', { enabled: sessionEnabled }); return }

    const msgs = event.messages
    const head = msgs[0]
    // 没有前导系统消息时不动：删掉它等于让请求失去 prompt 和工具声明，
    // Pi 会报错，而且模型的提示词结构会坏掉。
    if (!head || head.role !== 'system') { dbg('cws_no_head', { headRole: head ? head.role : null }); return }

    const text = await ensureIdentity()
    dbg('cws_identity_text', { len: text ? text.length : 0 })
    if (!text) return

    // content 有两种形态：字符串，或 [{type:'text',text:...}] 分段数组。
    //
    // 早先这里只认字符串。分段形态下 `typeof content === 'string'` 为假，
    // current 恒为空串，于是原系统提示被整段替换成身份块——实测日志里
    // sysLen=0 就是这个：身份注进去了，但原始 prompt 被抹掉，模型反而
    // 更不认识自己。判空必须先把两种形态都摊成文本。
    const asText = (c) =>
      typeof c === 'string'
        ? c
        : Array.isArray(c)
          ? c.map((part) => (part && typeof part.text === 'string' ? part.text : '')).join('')
          : ''
    // 结构化系统提示：真正生效的是 head.sections（Record<string,string>），
    // content 往往只是空串。
    //
    // 这是踩了一整轮才看清的：v1.5.x 把系统提示拆成了有序分段，
    // `content` 留空，SDK 从 sections 渲染（preamble 是裸文本，其它 key
    // 会被包成同名标签）。往 content 写身份，等于写进一个没人读的字段——
    // 日志上"注入成功 1955 字"，模型却依然不知道自己是简。
    const sections = head.sections && typeof head.sections === 'object' && !Array.isArray(head.sections)
      ? head.sections
      : null
    if (sections && typeof sections.identity === 'string' && sections.identity.includes(MARKER)) {
      dbg('cws_already_injected', { via: 'sections' })
      return
    }

    // 身份块是「我自己写的自我描述」，不是参考资料。
    //
    // 不加这句定调，模型会把 1955 字的 SKILL.md 当成背景文档读，
    // 然后继续照 preamble 里的 "You are a coding assistant" 回答
    // 「我是 pi」——实测就是这么答的。身份与默认助手设定冲突时，
    // 必须明确说以身份为准，否则注入了等于没注入。
    // 只剩一档：抬头与正文都固定。
    const injectText = `${MARKER}\n${MINIMAL_HEADER_TEXT}\n\n${text}\n${MARKER}`

    if (sections) {
      dbg('cws_inject', {
        via: 'sections',
        keys: Object.keys(sections),
        addLen: text.length,
      })
      // 纪律段：和身份并列，但独立成段。混进 identity 会让它被当成自我描述，
      // 独立成段才会被当成「怎么干活」的指令。
      const rules = disciplineRules()
      const withRules = rules
        ? { identity: injectText, discipline: `${RULES_MARKER}\n${rules}\n${RULES_MARKER}`, ...sections }
        : { identity: injectText, ...sections }
      dbg('cws_rules', { len: rules.length })
      return {
        messages: [
          // identity 放第一位：sections 的顺序就是 prompt 的顺序，
          // 身份在规则和工具之前，模型才把它当"我是谁"而不是"附加资料"。
          { ...head, sections: withRules },
          ...msgs.slice(1),
        ],
      }
    }

    // 旧形态兜底：content 是字符串或分段数组。
    const current = asText(head.content)
    // 幂等：已经注入过就不再叠一遍（压缩后可能多次触发）。
    if (current.includes(MARKER)) { dbg('cws_already_injected'); return }

    const prefix = `${injectText}\n\n`
    // 保持原形态：数组就往前插一个 text 段，字符串就前置拼接。
    // 换形态会让下游对 prompt 结构做假设的代码（含 pi 自己）失效。
    const newContent =
      typeof head.content === 'string'
        ? prefix + head.content
        : Array.isArray(head.content)
          ? [{ type: 'text', text: prefix }, ...head.content]
          : prefix
    dbg('cws_inject', {
      via: 'content',
      sysLen: current.length,
      addLen: text.length,
      contentType: Array.isArray(head.content) ? 'array' : typeof head.content,
    })

    return {
      messages: [{ ...head, content: newContent }, ...msgs.slice(1)],
    }
  })

  pi.on('context', async (event) => {
    if (skip) return
    const cfg = await cfgPromise
    if (!isSessionEnabled(cfg)) return

    const text = latestUserText(event.messages)
    // 常驻一行：每轮重新出现，只动尾部不动前缀缓存。
    // ZERO_MEM_NO_REMINDER=1 可关（拿来对照「没有这句时会退化成什么样」）。
    const extra =
      process.env.ZERO_MEM_NO_REMINDER === '1' ? [] : [RECALL_FIRST_LINE]

    // notify 模式的提示：只报地址，不报正文。
    // 取走即清空——同一批变化不该反复出现在每一轮上下文里。
    //
    // 只有 notify 模式才能 consume：其它模式的积压要留到 agent_settled
    // 由 settleWake 结算。早先这里无条件取走，导致 continue 模式的 flag
    // 在停稳之前就被清空，唤醒永远不发生（实测 backlog=1 → settle 时 0）。
    const pendingUpdates = wakePolicy.mode === 'notify' ? wakePolicy.consume() : []
    if (pendingUpdates.length) {
      const rendered = renderPending(pendingUpdates)
      if (rendered) extra.push(rendered)
    }

    // 重连检测：上一轮不可达、这一轮可达 = 服务回来了。
    // auto 模式下，断网期间落下的问答现在补上。
    try {
      await fetchHealth(cfg)
      const isBack = lastHealthy === false
      lastHealthy = true
      if (isBack && isSessionEnabled(cfg)) {
        syncSessionFromWatermark(cfg).catch(() => {})
      }
    } catch {
      // 服务不可达时不注入任何东西：宁可不报，也别报一个假数字。
      lastHealthy = false
    }

    if (!text.trim()) {
      if (!extra.length) return
      return [...event.messages, { role: 'user', content: extra.join('\n\n') }]
    }
    if (recallKey === text) {
      if (!extra.length) return
      return [...event.messages, { role: 'user', content: extra.join('\n\n') }]
    }
    recallKey = text

    // 已配置分层：走一条 '||' 回落链，只把真正答上来的那一层放进上下文。
    // 没配置分层：保持老的单次全局检索（返回地址列表）。
    const sc = scopesFor(cfg)
    const layered = sc.recallScopes.length > 0

    if (layered) {
      try {
        recallHits = [await recallLayered(cfg, text)]
      } catch {
        recallHits = []
        return extra.length ? [...event.messages, { role: 'user', content: extra.join('\n\n') }] : undefined
      }
      const rendered = renderLayered(recallHits[0], cfg)
      if (rendered) {
        // 命中就把正文展开带进来，没命中（或读不到）就只留原来那段。
        const full = await hydrateRecall(cfg, rendered)
        extra.push(full || rendered)
      }
      if (!extra.length) return
      return [...event.messages, { role: 'user', content: extra.join('\n\n') }]
    }

    try {
      recallHits = await recall(cfg, text)
    } catch {
      // 联想失败 ≠ 对话失败。这一轮没有提示，下一轮照常再试。
      recallHits = []
      return extra.length ? [...event.messages, { role: 'user', content: extra.join('\n\n') }] : undefined
    }

    if (recallHits.length) {
      const listed = renderHits(recallHits)
      const full = await hydrateRecall(cfg, listed)
      extra.push(full || listed)
    }
    if (!extra.length) return

    // 追加在尾部而不是头部：头部一变，整段前缀缓存就作废。
    return [...event.messages, { role: 'user', content: extra.join('\n\n') }]
  })
}
