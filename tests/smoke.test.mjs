// 扩展的冒烟测试：不启动真实 Pi，用最小 fake 验证「注册了就一定能跑」。
//
// 存在的理由很具体：命令 handler 里的裸 `ctx` 是 ReferenceError，
// `node --check` 抓不到（语法合法），真实使用中也不报
// （交互模式下 sessionId 早已赋值，那个分支进不去）。只有把命令真的
// 调一次才能发现——那正是这些测试要做的事。
//
// 2026-11-21 命令面重构后，这里同时验证：
//   · load / unload 是记忆库唯一的开关；
//   · session_before_compact 的落盘安全线真的会拒绝介入；
//   · mem mark / unmark / marks 只在本地写文件，且守 8KB 上限。

import { test } from 'node:test'
import assert from 'node:assert'
import { readFileSync, writeFileSync, mkdtempSync } from 'node:fs'
import { createServer } from 'node:http'
import { tmpdir } from 'node:os'
import { fileURLToPath } from 'node:url'
import { dirname, join } from 'node:path'

const here = dirname(fileURLToPath(import.meta.url))
const src = readFileSync(join(here, '..', 'index.js'), 'utf8')

/**
 * 构造一个最小的 Pi API 桩：只实现扩展真正用到的方法。
 *
 * 关键在于 registerCommand / on / registerTool 都要**真的记录**，
 * 否则测试无法验证「注册了什么」，也调不到 handler。
 */
function makePiStub() {
  const commands = new Map()
  const events = new Map()
  const tools = new Map()
  const notifications = []

  return {
    commands,
    events,
    tools,
    notifications,
    api: {
      registerCommand(name, opts) {
        commands.set(name, opts)
      },
      on(ev, handler) {
        if (!events.has(ev)) events.set(ev, [])
        events.get(ev).push(handler)
        return () => {}
      },
      registerTool(def) {
        tools.set(def.name, def)
      },
      events: { emit() {} },
      sendUserMessage() {},
    },
  }
}

/** 造一个最小的命令上下文（ExtensionCommandContext 的子集）。 */
function makeCmdCtx({ sessionId = '' } = {}) {
  const notifications = []
  return {
    notifications,
    sessionManager: sessionId ? { sessionId } : undefined,
    // 默认不给 sessionManager：模拟「取不到会话 id」的最坏情况，
    // 这正是裸 ctx 那个 bug 的触发条件。
    ui: {
      notify(msg, level) {
        notifications.push({ msg, level })
      },
    },
  }
}

async function loadExtension(tag = '') {
  // 带 query 的 import 让每个用例拿到独立的模块实例：
  // MARKS_FILE / SESS_DIR / WM_DIR 都是 import 时读环境变量算出来的。
  const { default: zeroMemcp } = await import(`../index.js${tag ? `?${tag}` : ''}`)
  const stub = makePiStub()
  await zeroMemcp(stub.api)
  return stub
}

/**
 * 用临时目录装载一个隔离的扩展实例。
 *
 * 配置、会话设置、水位、mark 文件全部落在 temp 里——测试不碰
 * 真实的 ~/.zero-memcp，也不会串到别的用例。
 */
async function loadIsolated(cfgObj, tag) {
  const dir = mkdtempSync(join(tmpdir(), `zm-${tag}-`))
  const cfgPath = join(dir, 'config.json')
  writeFileSync(cfgPath, JSON.stringify(cfgObj))
  const env = {
    ZERO_MEMCP_CONFIG: cfgPath,
    ZERO_MEMCP_SESS_DIR: join(dir, 'sessions'),
    ZERO_MEMCP_WM_DIR: join(dir, 'wm'),
    ZERO_MEMCP_MARKS_FILE: join(dir, 'marks.json'),
    ZERO_MEMCP_WATER_FILE: join(dir, 'water.json'),
    ZERO_MEM_DEBUG: '0',
    ZERO_MEM_DEBUG_PATH: join(dir, 'dbg.log'),
  }
  const prev = {}
  for (const [k, v] of Object.entries(env)) {
    prev[k] = process.env[k]
    process.env[k] = v
  }
  const stub = await loadExtension(tag)
  return {
    stub,
    dir,
    restore() {
      for (const k of Object.keys(env)) {
        if (prev[k] === undefined) delete process.env[k]
        else process.env[k] = prev[k]
      }
    },
  }
}

test('扩展能加载，并注册全部命令与工具', async () => {
  const stub = await loadExtension()
  assert.ok(stub.tools.has('mem'), '应注册 mem 工具')
  // 最终命令面只有四个记忆命令。
  //
  // /mem:wake 已删除（唤醒策略仍在，但不再由人工命令驱动）。
  // 测试不能因为「代码删了、测试没删」而红：那会把一个
  // 已定的产品决定变成永久的失败噪声。
  for (const name of ['mem', 'mem:load', 'mem:unload', 'mem:sync']) {
    assert.ok(stub.commands.has(name), `应注册命令 ${name}`)
  }
  // 旧命令必须删干净，不能留一半。
  for (const name of ['mem:record', 'mem:mode', 'mem:role', 'mem:on', 'mem:off', 'mem:identity', 'mem:wake']) {
    assert.ok(!stub.commands.has(name), `旧命令 ${name} 应已删除`)
  }
})

test('mem 工具的 description 覆盖服务端全部关键动词', async () => {
  const stub = await loadExtension()
  const desc = stub.tools.get('mem').description

  const mustMention = [
    'recall', 'read', 'grep', 'log', 'ls', 'trees', 'status',
    'put', 'write', 'batch',
    'commit', 'diff', 'branch', 'tag', 'cp', 'mv', 'delete',
    'archive', 'reset', 'lock', 'chmod',
    'remote', 'sync', 'fetch', 'push', 'merge', 'since', 'remind',
    'remote-key', 'remote-secret',
    // 三个本地标记动词：模型看不见就不会用
    'mark', 'unmark', 'marks',
  ]
  const missing = mustMention.filter((v) => !desc.includes(v))
  assert.deepEqual(missing, [], `description 缺少动词: ${missing.join(', ')}`)
})

test('/mem:load 无参数时报错并列出可用身份', async () => {
  const { stub, restore } = await loadIsolated({
    enabled: true,
    tokens: { writer: 'dummy', reader: 'dummy2' },
    personas: { writer: { recordScope: 'p@b:record' } },
  }, 'load-usage')
  try {
    const cmd = stub.commands.get('mem:load')
    const ctx = makeCmdCtx()
    await assert.doesNotReject(() => cmd.handler('', ctx), '空参不应抛异常')
    const text = ctx.notifications.map((n) => n.msg).join('\n')
    assert.match(text, /必须指定身份/)
    assert.match(text, /writer/)
    assert.match(text, /reader/)
  } finally {
    restore()
  }
})

test('/mem:load 名字不存在时报错并列出可用身份', async () => {
  const { stub, restore } = await loadIsolated({
    enabled: true,
    tokens: { writer: 'dummy' },
    personas: { writer: { recordScope: 'p@b:record' } },
  }, 'load-bad-name')
  try {
    const ctx = makeCmdCtx()
    await stub.commands.get('mem:load').handler('nobody', ctx)
    const text = ctx.notifications.map((n) => n.msg).join('\n')
    assert.match(text, /没有 "nobody" 这张凭证/)
    assert.match(text, /writer/)
  } finally {
    restore()
  }
})

test('/mem:load 成功后报出落点；/mem:unload 后完全关闭', async () => {
  const { stub, restore } = await loadIsolated({
    enabled: true,
    tokens: { writer: 'dummy' },
    personas: { writer: { recordScope: 'p@b:record' } },
  }, 'load-unload')
  try {
    const ctx = makeCmdCtx({ sessionId: 'sess-load-1' })
    await stub.commands.get('mem:load').handler('writer', ctx)
    const loaded = ctx.notifications.map((n) => n.msg).join('\n')
    assert.match(loaded, /已装载 writer/)
    assert.match(loaded, /记忆库已接入/)
    assert.match(loaded, /p@b:record/)

    // 接入后 /mem 状态应显示已接入
    const statusCtx = makeCmdCtx({ sessionId: 'sess-load-1' })
    await stub.commands.get('mem').handler('', statusCtx)
    assert.match(statusCtx.notifications.map((n) => n.msg).join('\n'), /记忆库: 已接入/)

    await stub.commands.get('mem:unload').handler('', ctx)
    assert.match(ctx.notifications.map((n) => n.msg).join('\n'), /已卸下，记忆库关闭/)

    const afterCtx = makeCmdCtx({ sessionId: 'sess-load-1' })
    await stub.commands.get('mem').handler('', afterCtx)
    assert.match(afterCtx.notifications.map((n) => n.msg).join('\n'), /记忆库: 未接入/)
  } finally {
    restore()
  }
})

test('/mem:unload 带参数时报错且不改变状态', async () => {
  const { stub, restore } = await loadIsolated({
    enabled: true,
    tokens: { writer: 'dummy' },
    personas: { writer: { recordScope: 'p@b:record' } },
  }, 'unload-args')
  try {
    const ctx = makeCmdCtx({ sessionId: 'sess-unload-args' })
    await stub.commands.get('mem:load').handler('writer', ctx)
    await stub.commands.get('mem:unload').handler('now', ctx)
    assert.match(ctx.notifications.map((n) => n.msg).join('\n'), /不接受参数/)
    const statusCtx = makeCmdCtx({ sessionId: 'sess-unload-args' })
    await stub.commands.get('mem').handler('', statusCtx)
    assert.match(statusCtx.notifications.map((n) => n.msg).join('\n'), /记忆库: 已接入/)
  } finally {
    restore()
  }
})

test('/mem:sync 在服务不可达时给出通知而不崩溃', async () => {
  const stub = await loadExtension()
  const cmd = stub.commands.get('mem:sync')
  await assert.doesNotReject(() => cmd.handler('', makeCmdCtx()))
})

test('mem mark/unmark/marks 本地生效，且守 8KB 上限', async () => {
  const { stub, restore } = await loadIsolated({ enabled: true }, 'marks')
  try {
    const tool = stub.tools.get('mem')
    const call = (cmd) => tool.execute('t', { cmd })

    const r1 = await call('mark 第一条：数据库选 PostgreSQL')
    assert.match(r1.content[0].text, /已标记 m1/)

    const r2 = await call('mark 第二条：不回滚已发布的迁移')
    assert.match(r2.content[0].text, /已标记 m2/)

    const list = await call('marks')
    assert.match(list.content[0].text, /m1/)
    assert.match(list.content[0].text, /m2/)
    assert.match(list.content[0].text, /本会话标记（2 条/)

    const un = await call('unmark m1')
    assert.match(un.content[0].text, /已取消标记 m1/)
    const list2 = await call('marks')
    assert.doesNotMatch(list2.content[0].text, /m1/)

    // 8KB 上限：一次塞 9000 字节必须被拒，而不是悄悄写进去
    const big = await call('mark ' + 'x'.repeat(9000))
    assert.equal(big.isError, true)
    assert.match(big.content[0].text, /8KB/)

    const clear = await call('unmark all')
    assert.match(clear.content[0].text, /已清空 1 条标记/)
    const empty = await call('marks')
    assert.match(empty.content[0].text, /当前没有标记/)
  } finally {
    restore()
  }
})

test('mem mark 支持 $TEXT 引用（多行/含引号的正文不用自己转义）', async () => {
  const { stub, restore } = await loadIsolated({ enabled: true }, 'marks-ref')
  try {
    const tool = stub.tools.get('mem')
    const out = await tool.execute('t', {
      cmd: 'mark $TEXT',
      vars: { TEXT: '第一行\n第二行 "带引号"' },
    })
    assert.match(out.content[0].text, /已标记 m1/)
    const list = await tool.execute('t', { cmd: 'marks' })
    assert.match(list.content[0].text, /第一行/)
  } finally {
    restore()
  }
})

test('session_before_compact 已注册', async () => {
  const stub = await loadExtension()
  assert.ok(stub.events.has('session_before_compact'), '应注册 session_before_compact')
  assert.ok(stub.events.has('session_compact'), 'session_compact 仍保留（压缩后写 fact 层）')
})

test('session_before_compact：未接入 / 无落点 / 落盘失败都不介入', async () => {
  // endpoint 不可达：putRecord 一定失败，用来验证安全线。
  const { stub, restore } = await loadIsolated({
    endpoint: 'http://127.0.0.1:1',
    enabled: true,
    identityName: '',
    tokens: { writer: 'dummy' },
    personas: { writer: { recordScope: 'p@b:record' } },
  }, 'sbc-fail')
  try {
    const compact = stub.events.get('session_before_compact')[0]
    const branchEntries = [
      { type: 'message', message: { role: 'user', content: '问题一' } },
      { type: 'message', message: { role: 'assistant', content: '这是一个足够长的回答，用来验证同步确实尝试过落盘。' } },
    ]
    const prep = { messagesToSummarize: [1, 2], firstKeptEntryId: 'e1', tokensBefore: 100 }
    const event = { preparation: prep, branchEntries }

    // 默认 enabled=true 但 identityName 为空 → scopesFor().recordScope 为空 → 不介入
    assert.equal(await compact(event), undefined, '没有落点不应介入')

    const ctx = makeCmdCtx({ sessionId: 'sess-sbc-fail' })
    await stub.commands.get('mem:load').handler('writer', ctx)
    // 已 load，但服务端不可达 → 落盘失败 → 不介入
    assert.equal(await compact(event), undefined, '落盘失败不应介入')

    // unload 之后彻底不介入
    await stub.commands.get('mem:unload').handler('', ctx)
    assert.equal(await compact(event), undefined, 'unload 后不应介入')
  } finally {
    restore()
  }
})

test('session_before_compact：落盘成功后返回「标记原文 + 丢弃标记」，不调 LLM', async () => {
  const requests = []
  const server = createServer((req, res) => {
    let body = ''
    req.on('data', (c) => { body += c })
    req.on('end', () => {
      requests.push({ url: req.url, body })
      res.writeHead(200, { 'content-type': 'application/json' })
      res.end(JSON.stringify({
        jsonrpc: '2.0',
        id: 1,
        result: { content: [{ type: 'text', text: 'ok' }] },
      }))
    })
  })
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
  const port = server.address().port

  const { stub, restore } = await loadIsolated({
    endpoint: `http://127.0.0.1:${port}`,
    enabled: true,
    identityName: '',
    tokens: { writer: 'dummy' },
    personas: { writer: { recordScope: 'p@b:record' } },
  }, 'sbc-ok')
  try {
    const ctx = makeCmdCtx({ sessionId: 'sess-sbc-ok' })
    await stub.commands.get('mem:load').handler('writer', ctx)
    await stub.tools.get('mem').execute('t', { cmd: 'mark 保留这句关键决定' })

    const compact = stub.events.get('session_before_compact')[0]
    const branchEntries = [
      { type: 'message', message: { role: 'user', content: '问题一' } },
      { type: 'message', message: { role: 'assistant', content: '这是一个足够长的回答，用来验证同步确实把完整问答写进了记忆库。' } },
    ]
    const out = await compact({
      preparation: {
        messagesToSummarize: [{}, {}, {}],
        turnPrefixMessages: [],
        firstKeptEntryId: 'entry-42',
        tokensBefore: 1234,
      },
      branchEntries,
    })

    assert.ok(out?.compaction, '落盘成功应返回自定义 compaction')
    assert.equal(out.compaction.firstKeptEntryId, 'entry-42')
    assert.equal(out.compaction.tokensBefore, 1234)
    assert.match(out.compaction.summary, /保留这句关键决定/, 'mark 原文必须原样在摘要里')
    assert.match(out.compaction.summary, /3 条消息已在压缩时丢弃/)
    assert.match(out.compaction.summary, /p@b:record/)
    assert.ok(requests.length >= 1, '介入前必须至少落盘一次')
  } finally {
    restore()
    await new Promise((resolve) => server.close(resolve))
  }
})

test('源码里不存在命令作用域内的裸 ctx 引用', () => {
  const lines = src.split('\n')
  const offenders = []
  let inCmd = false
  let depth = 0
  let name = ''

  lines.forEach((line, i) => {
    const m = line.match(/pi\.registerCommand\('([^']+)'/)
    if (m) {
      inCmd = true
      depth = 0
      name = m[1]
    }
    if (!inCmd) return

    depth += (line.match(/\{/g) || []).length - (line.match(/\}/g) || []).length

    // 跳过注释行：说明文字里提到 ctx 是正常的。
    const code = line.replace(/\/\/.*$/, '')
    const bare = code.match(/(?<![.\w])ctx(?![.\w:])/g)
    if (bare) {
      const isParam =
        /function[^(]*\([^)]*\bctx\b[^)]*\)/.test(code) || /\([^)]*\bctx\b[^)]*\)\s*=>/.test(code)
      if (!isParam) offenders.push(`${name} 行${i + 1}: ${line.trim()}`)
    }
    if (depth === 0 && i > 0) inCmd = false
  })

  assert.deepEqual(offenders, [], `命令作用域里出现裸 ctx：\n${offenders.join('\n')}`)
})

test('事件流只走 /mcp 的标准订阅，不再有自定义端点', () => {
  assert.doesNotMatch(src, /\/events/, '不应再连自定义 /events 端点')
  assert.doesNotMatch(src, /startSSEListener/, '不应有自建的 SSE 监听器')
  assert.match(src, /subscriptions\/listen/, '应使用标准 subscriptions/listen')
  assert.match(src, /notifications\/resources\/updated|parseFrame/, '应解析标准资源变更通知')
})

test('唤醒策略默认关闭，且任何一种模式都要显式配置', () => {
  assert.match(src, /mode: 'off'/, 'wake.mode 默认应为 off')
})

test('去重键用全文哈希而不是前缀截断', () => {
  assert.doesNotMatch(src, /const key = text\.slice\(/, '去重键不应使用前缀截断')
  assert.match(src, /const key = createHash\('sha256'\)\.update\(text/, '去重键应为全文哈希')
})

test('注入只有 minimal 一档：短、带 MARKER、不联网取全量身份', async () => {
  // endpoint 故意不可达：minimal 注入不该为 2.8KB 跑一趟网络。
  const { stub, restore } = await loadIsolated({
    endpoint: 'http://127.0.0.1:1',
    enabled: true,
    token: 'dummy',
  }, 'minimal')
  try {
    const handler = stub.events.get('before_provider_request')[0]
    assert.ok(handler, '应注册 before_provider_request')
    const out = await handler({ payload: { system: 'BASE' } })
    const sys = out?.system || ''
    assert.match(sys, /zero-memcp:identity/, '必须带 MARKER（幂等靠它）')
    assert.match(sys, /recall/, '必须点出 mem 入口')
    assert.ok(sys.length < 400, `注入应短，实际 ${sys.length} 字符`)
    assert.doesNotMatch(sys, /SKILL|law\//, '不应带全量身份内容')
    assert.match(sys, /BASE/, '原系统提示必须保住')
  } finally {
    restore()
  }
})

test('provider payload 没有 system 字段时，注入进 messages[0]（ollama/OpenAI 兼容）', async () => {
  const { stub, restore } = await loadIsolated({
    endpoint: 'http://127.0.0.1:1', enabled: true, token: 'dummy',
  }, 'ollama')
  try {
    const bip = stub.events.get('before_provider_request')[0]
    assert.ok(bip, '应注册 before_provider_request')

    const out = await bip({ payload: { model: 'm', stream: true, messages: [
      { role: 'system', content: 'You are pi.' }, { role: 'user', content: 'hi' },
    ] } })
    const sys = String(out.messages[0].content)
    assert.match(sys, /zero-memcp:identity/, '身份块必须真的进 messages[0]')
    assert.match(sys, /You are pi/, '原系统提示不能被覆盖')

    const out2 = await bip({ payload: { model: 'm', messages: [{ role: 'user', content: 'hi' }] } })
    assert.equal(out2.messages[0].role, 'system', '没有 system 消息时应补一条在最前')
    assert.match(String(out2.messages[0].content), /zero-memcp:identity/)

    const again = await bip({ payload: out })
    assert.equal(again, undefined, '已注入过应原样放行（返回 undefined）')
  } finally {
    restore()
  }
})

test('桌面块只进 system 前缀：对话消息一个字不动', async () => {
  const { stub, restore } = await loadIsolated(
    { endpoint: 'http://127.0.0.1:1', enabled: true, token: 'dummy', desk: { enabled: true } },
    'desk-sys',
  )
  try {
    const bip = stub.events.get('before_provider_request')[0]
    const payload = {
      system: 'BASE',
      messages: [
        { role: 'user', content: 'hi' },
        { role: 'assistant', content: 'ok' },
      ],
    }
    const out = await bip({ payload })
    assert.match(String(out.system), /zero-memcp:desk/, '桌面必须在 system 里')
    assert.match(String(out.system), /坐标 · /, '坐标行在')
    assert.equal(out.messages[0].content, 'hi', '用户消息不许被碰')
    assert.equal(out.messages[1].content, 'ok', '助手消息不许被碰')
    assert.ok(!JSON.stringify(out.messages).includes('zero-memcp:desk'), '对话消息里不许出现桌面')
  } finally {
    restore()
  }
})

test('桌面块：关掉就没有；状态不变时两次注入逐字节相同', async () => {
  const on = await loadIsolated(
    { endpoint: 'http://127.0.0.1:1', enabled: true, token: 'dummy', desk: { enabled: true } },
    'desk-stable',
  )
  try {
    const bip = on.stub.events.get('before_provider_request')[0]
    const a = await bip({ payload: { system: 'BASE' } })
    const b = await bip({ payload: { system: 'BASE' } })
    assert.ok(a.system.includes('zero-memcp:desk'))
    assert.equal(a.system, b.system, '状态没变，桌面必须逐字节相同（前缀缓存）')
    assert.match(a.system, /会话=oneshot|会话=/, '坐标行在')
  } finally {
    on.restore()
  }
  const off = await loadIsolated(
    { endpoint: 'http://127.0.0.1:1', enabled: true, token: 'dummy', desk: { enabled: false } },
    'desk-off',
  )
  try {
    const bip = off.stub.events.get('before_provider_request')[0]
    const out = await bip({ payload: { system: 'BASE' } })
    assert.ok(!String(out?.system || '').includes('zero-memcp:desk'), '显式关掉后不许有桌面')
  } finally {
    off.restore()
  }
})

// scope 列表里的 `||` 回落链必须被拆开。
//
// 文档里的回落链是 shell 写法：
//   recall $Q --scope A || recall $Q --scope B
// 而有人会把这整条链原样粘进 config.json 的**一个**数组元素里。于是插件
// 拿 "A||B||C" 当一条地址去查，服务端解析出分支名 "main||BlackEggAI/…"，
// 必然查不到——失败又被 catch 吞掉，表现为「检索静默失效」，看着一切正常。
// 实测（3060 上简的配置）doctor 报：
//   ✗ recallScopes: 没有分支 main||BlackEggAI/zero@main.chat||…
test('scope 列表里带 || 的回落链被拆成多条地址', async () => {
  const { readFileSync } = await import('node:fs')
  const src = readFileSync(new URL('../index.js', import.meta.url), 'utf8')
  if (!/function splitScopes\s*\(/.test(src)) {
    assert.fail('index.js 里没有 splitScopes：带 || 的配置会静默失效')
  }
  // 直接跑函数体：用 vm 取出定义，避免为了一个纯函数把模块整体加载起来。
  const vm = await import('node:vm')
  const body = src.match(/function splitScopes\(list\)\s*\{[\s\S]*?\n\}/)
  assert.ok(body, '没抓到 splitScopes 的定义')
  const fn = vm.runInNewContext(body[0] + '; splitScopes')
  assert.deepEqual(
    fn(['A||B||C']),
    ['A', 'B', 'C'],
    '单个元素里带 || 应拆成三条',
  )
  assert.deepEqual(fn(['A', ' B ', '', 'C']), ['A', 'B', 'C'], '去空白、丢空项')
  assert.deepEqual(fn('not-an-array'), [], '非数组返回空')
})

// 未接入时的提示必须告诉人「敲哪条命令」，并列出可选身份。
//
// 默认值改成 config.enabled=false 之后（显式装载才成为我），每个新会话打开
// 都会走到这个分支。此时若只说「zero-memcp 已禁用（config.enabled=false）」，
// 人会以为装错了东西；真正需要说的只有一件事——/mem:load <身份名>。
test('未接入时的提示给出装载命令与可选身份', async () => {
  const { readFileSync } = await import('node:fs')
  const src = readFileSync(new URL('../index.js', import.meta.url), 'utf8')
  const at = src.indexOf('if (!isSessionEnabled(cfg)) {\n        // 未接入时要回答')
  assert.ok(at > 0, '没找到未接入分支')
  const branch = src.slice(at, at + 900)
  assert.match(branch, /\/mem:load/, '提示里必须给出装载命令')
  assert.match(branch, /personas/, '提示里必须列出可选身份')
  assert.doesNotMatch(
    branch,
    /已禁用（config\.enabled=false）/,
    '不该再把人引向「已禁用」这个结论',
  )
})

// 默认值必须是「不接入」。
//
// 这条测试守的是一件很容易被"顺手改回去"的事：DEFAULTS.enabled 曾是 true，
// 而 sessionEnabled 初始为 null 会回落到它 —— 于是**打开任何一个 pi 会话，
// 里面就已经是主人那个身份了**，读写权随手发放。主人要的是显式挂载。
//
// DEFAULTS 没有导出（index.js 是给 pi 加载的单体模块，import 会跑它的模块级
// 代码，测试里不碰），所以这里按源码结构断言：DEFAULTS 那个对象字面量里
// enabled 必须是 false。这是结构断言，不是行为断言——行为由 /mem:load 的
// 那条测试覆盖。
test('DEFAULTS.enabled 必须是 false（显式挂载才是身份）', async () => {
  const { readFileSync } = await import('node:fs')
  const src = readFileSync(new URL('../index.js', import.meta.url), 'utf8')
  const at = src.indexOf('const DEFAULTS = {')
  assert.ok(at > 0, '没找到 DEFAULTS')
  // 取到配对的收尾大括号：DEFAULTS 内部没有嵌套对象字面量以外的大括号，
  // 用「顶格 }」作结束标记。
  const end = src.indexOf('\n}\n', at)
  assert.ok(end > at, '没找到 DEFAULTS 的收尾')
  const block = src.slice(at, end)
  // 只断言**顶层**那一个 enabled：DEFAULTS 里还有 desk.enabled / desk.water，
  // 那是桌面块总开关，和「身份接入」无关，把它们一并禁掉是错的断言。
  // 顶层字段在块内没有缩进（两格缩进的是嵌套对象的字段）。
  assert.match(
    block,
    /^  enabled:\s*false,/m,
    'DEFAULTS.enabled 必须是 false：否则每开一个 pi 会话就自动装上身份',
  )
  assert.doesNotMatch(
    block,
    /^  enabled:\s*true,/m,
    'DEFAULTS 顶层不该再有 enabled: true（desk.enabled 另算，它是两格以上缩进）',
  )
})
