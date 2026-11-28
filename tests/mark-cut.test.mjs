// 按 mark 截断（markCut）的回归测试。
//
// 主人的算法（2026-11-22）：
//   压缩后上下文 = [开场注入] + [marks 原样] + [最近 1 轮原文] + [当前输入]
// 水位线 = 最后一条 mark；水位线之后的闲聊与探索直接丢，不再让模型写摘要。
//
// 这里守住四条底线：
//   ① 默认关：开关没开时，firstKeptEntryId 仍然是 Pi 原生切点（旧行为）；
//   ② 切点只落在 user 消息上：tool_call 与它的 tool_result 永远同进同退；
//   ③ 已经在保留段里原样出现的 mark 不再拼一遍（不重复占 token）；
//   ④ 保留段超预算时整条路径让位给原生，不硬切。

import { test } from 'node:test'
import assert from 'node:assert'
import { createServer } from 'node:http'
import { mkdtempSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

const ROOT = new URL('..', import.meta.url).pathname

/** 假的记忆体服务：只回 ok，让落盘安全线通过。 */
async function mockMem() {
  const seen = []
  const srv = createServer((req, res) => {
    let body = ''
    req.on('data', (c) => { body += c })
    req.on('end', () => {
      seen.push(body)
      res.writeHead(200, { 'content-type': 'application/json' })
      res.end(JSON.stringify({ jsonrpc: '2.0', id: 1, result: { content: [{ type: 'text', text: 'ok' }] } }))
    })
  })
  await new Promise((r) => srv.listen(0, '127.0.0.1', r))
  return { seen, port: srv.address().port, close: () => new Promise((r) => srv.close(r)) }
}

/** 起一个隔离的扩展实例：独立的 config / marks / 水位目录。 */
async function loadIsolated({ markCut, port, tag, sid }) {
  const dir = mkdtempSync(join(tmpdir(), `zm-${tag}-`))
  const cfgFile = join(dir, 'config.json')
  writeFileSync(cfgFile, JSON.stringify({
    endpoint: `http://127.0.0.1:${port}`,
    enabled: true,
    identityName: 'writer',
    tokens: { writer: 'dummy' },
    personas: { writer: { recordScope: 'test@local/record' } },
    markCut,
    wake: { mode: 'off' },
  }))
  const prev = {}
  const env = {
    ZERO_MEMCP_CONFIG: cfgFile,
    ZERO_MEMCP_MARKS_FILE: join(dir, 'marks.json'),
    ZERO_MEMCP_WM_DIR: join(dir, 'wm'),
    ZERO_MEMCP_SESS_DIR: join(dir, 'sessions'),
    ZERO_MEM_DEBUG: '0',
    ZERO_MEMCP_MARK_CUT: '',
  }
  for (const [k, v] of Object.entries(env)) { prev[k] = process.env[k]; process.env[k] = v }
  const { default: install } = await import(`${ROOT}index.js?t=${tag}-${Date.now()}`)

  const handlers = {}
  const commands = {}
  const tools = {}
  const pi = {
    on: (name, fn) => { (handlers[name] ||= []).push(fn) },
    registerCommand: (name, def) => { commands[name] = def },
    registerTool: (def) => { tools[def.name] = def },
    events: { emit() {} },
  }
  install(pi)
  // 接入记忆库：/mem:load 会写下 sessionId + sessionEnabled，
  // 没有这一步压缩钩子会以「未接入」直接返回（和 smoke 测试同一套做法）。
  await commands['mem:load'].handler('writer', {
    sessionManager: { sessionId: sid || 'test-session' },
    ui: { notify() {} },
  })
  // 扩展里 mem 工具是通过 registerTool 注册的；这里只关心 mark 的定位写入，
  // 直接走 addSessionMark 的对外行为（mem mark 动词）不好拿，改成读文件校验。
  const restore = () => {
    for (const [k, v] of Object.entries(prev)) {
      if (v === undefined) delete process.env[k]
      else process.env[k] = v
    }
  }
  return { dir, handlers, commands, tools, restore, marksFile: env.ZERO_MEMCP_MARKS_FILE }
}

/** 造一条带 tool_call/tool_result 的分支。 */
function makeBranch() {
  const e = []
  const add = (id, type, message) => { e.push({ id, type, parentId: e.length ? e[e.length - 1].id : null, ...(message ? { message } : {}) }) }
  add('e1', 'session')
  add('e2', 'message', { role: 'user', content: [{ type: 'text', text: '旧问题1' }] })
  add('e3', 'message', { role: 'assistant', content: [{ type: 'text', text: '旧回答1' }] })
  add('e4', 'message', { role: 'user', content: [{ type: 'text', text: '旧问题2' }] })
  add('e5', 'message', { role: 'assistant', content: [{ type: 'toolCall', id: 'c1', name: 'read', arguments: {} }] })
  add('e6', 'message', { role: 'toolResult', toolCallId: 'c1', toolName: 'read', content: [{ type: 'text', text: '旧结果' }] })
  add('e7', 'message', { role: 'assistant', content: [{ type: 'text', text: '旧回答2' }] })
  add('e8', 'message', { role: 'user', content: [{ type: 'text', text: '最近一轮问题' }] })
  add('e9', 'message', { role: 'assistant', content: [{ type: 'toolCall', id: 'c2', name: 'grep', arguments: {} }] })
  add('e10', 'message', { role: 'toolResult', toolCallId: 'c2', toolName: 'grep', content: [{ type: 'text', text: '最近结果' }] })
  add('e11', 'message', { role: 'assistant', content: [{ type: 'text', text: '最近回答' }] })
  return e
}

function compactEvent(branch, overrides = {}) {
  return {
    preparation: {
      firstKeptEntryId: 'e8',
      messagesToSummarize: branch.filter((x) => x.message).map((x) => x.message),
      turnPrefixMessages: [],
      tokensBefore: 100000,
      settings: { keepRecentTokens: 20000 },
      ...overrides,
    },
    branchEntries: branch,
    reason: 'manual',
  }
}

async function runHook(h, branch, marks, opts = {}) {
  const hook = h.handlers.session_before_compact[0]
  assert.ok(hook, 'session_before_compact 必须注册')
  // 会话上下文：优先用 buildContextEntries（模拟 Pi 的真实投影）
  const ctx = { sessionManager: { buildContextEntries: () => branch, getEntries: () => branch } }
  // 通过 marks 文件喂 mark：扩展在压缩时读的是 marks.json
  const sid = opts.sid || 'test-session'
  writeFileSync(h.marksFile, JSON.stringify({ [sid]: marks }))
  return hook(compactEvent(branch, opts.preparation), ctx)
}

test('默认关：markCut 未开时走 Pi 原生切点（旧行为不变）', async () => {
  const mem = await mockMem()
  const h = await loadIsolated({ markCut: false, port: mem.port, tag: 'off' })
  try {
    const branch = makeBranch()
    const out = await runHook(h, branch, [{ id: 'm1', text: '规则', at: Date.now(), entryId: 'e3', entryIdx: 2 }])
    assert.ok(out?.compaction, '应当仍由扩展接管（旧行为）')
    assert.strictEqual(out.compaction.firstKeptEntryId, 'e8', 'firstKeptEntryId 必须沿用 preparation 的值')
    assert.strictEqual(out.compaction.details?.mode, undefined, '默认关时不带 mark-cut 标记')
    assert.match(out.compaction.summary, /规则/)
  } finally { h.restore(); await mem.close() }
})

test('开启后：切点落在最近一轮的 user 边界，tool 调用与结果成对保留', async () => {
  const mem = await mockMem()
  const h = await loadIsolated({ markCut: true, port: mem.port, tag: 'on' })
  try {
    const branch = makeBranch()
    const out = await runHook(h, branch, [
      { id: 'm1', text: '长期规则A', at: Date.now(), entryId: 'e3', entryIdx: 2 },
      { id: 'm2', text: '水位线结论B', at: Date.now(), entryId: 'e7', entryIdx: 6 },
    ])
    assert.ok(out?.compaction, '应当返回自定义压缩')
    assert.strictEqual(out.compaction.details.mode, 'mark-cut')
    assert.strictEqual(out.compaction.firstKeptEntryId, 'e8', '切点 = 最近一轮的 user 条目')
    assert.strictEqual(out.compaction.details.water, 'm2', '水位线 = 最后一条 mark')
    assert.strictEqual(out.compaction.details.cutIdx, 7)
    assert.match(out.compaction.summary, /长期规则A/)
    assert.match(out.compaction.summary, /水位线结论B/)
    assert.match(out.compaction.summary, /水位线 = 最后一条 mark（m2/)
    // 切点必须是 user 消息：这样 tool_call 与 tool_result 天然同进同退
    const kept = branch.slice(out.compaction.details.cutIdx)
    assert.strictEqual(kept[0].message.role, 'user')
    const callIds = new Set(kept.filter((x) => x.message?.role === 'assistant')
      .flatMap((x) => (Array.isArray(x.message.content) ? x.message.content : []))
      .filter((p) => p.type === 'toolCall').map((p) => p.id))
    const resultIds = kept.filter((x) => x.message?.role === 'toolResult').map((x) => x.message.toolCallId)
    for (const id of resultIds) assert.ok(callIds.has(id), `保留段里不能有孤立 tool_result: ${id}`)
  } finally { h.restore(); await mem.close() }
})

test('开启后：已在保留段里原样出现的 mark 不重复拼接', async () => {
  const mem = await mockMem()
  const h = await loadIsolated({ markCut: true, port: mem.port, tag: 'dedupe' })
  try {
    const branch = makeBranch()
    // 这条 mark 的内容就在最近一轮里（e11 的回答）
    const out = await runHook(h, branch, [
      { id: 'm1', text: '更早的规则', at: Date.now(), entryId: 'e3', entryIdx: 2 },
      { id: 'm2', text: '最近回答', at: Date.now(), entryId: 'e11', entryIdx: 10 },
    ])
    assert.ok(out?.compaction)
    assert.deepStrictEqual(out.compaction.details.keptMarks, ['m1'])
    assert.deepStrictEqual(out.compaction.details.alreadyKept, ['m2'])
    assert.match(out.compaction.summary, /更早的规则/)
    assert.match(out.compaction.summary, /已在保留的最近一轮原文里/)
  } finally { h.restore(); await mem.close() }
})

test('开启后：保留段超预算时整条路径让位给原生切点', async () => {
  const mem = await mockMem()
  const h = await loadIsolated({ markCut: true, port: mem.port, tag: 'budget' })
  try {
    const branch = makeBranch()
    // 把预算压到 1 token，保留段必然超
    const out = await runHook(h, branch, [
      { id: 'm1', text: '规则', at: Date.now(), entryId: 'e3', entryIdx: 2 },
    ], { preparation: { settings: { keepRecentTokens: 1 } } })
    assert.ok(out?.compaction, '应当回落旧行为而不是硬切')
    assert.strictEqual(out.compaction.firstKeptEntryId, 'e8', '回落时沿用 preparation 的切点')
    assert.strictEqual(out.compaction.details?.mode, undefined)
  } finally { h.restore(); await mem.close() }
})

test('开启后：没有 mark 时不接管（没有可保留的内容，交回原生）', async () => {
  const mem = await mockMem()
  const h = await loadIsolated({ markCut: true, port: mem.port, tag: 'nomark' })
  try {
    const branch = makeBranch()
    const out = await runHook(h, branch, [])
    assert.ok(out?.compaction)
    assert.strictEqual(out.compaction.details?.mode, undefined, '无 mark 时走旧行为')
    assert.strictEqual(out.compaction.firstKeptEntryId, 'e8')
  } finally { h.restore(); await mem.close() }
})

test('开启后：「水位线之后 N 条」只数被丢弃的条目，水位线取最后一条 mark', async () => {
  const mem = await mockMem()
  const h = await loadIsolated({ markCut: true, port: mem.port, tag: 'count' })
  try {
    const branch = makeBranch()
    // 水位线落在 e5（idx 4）；切点 = e8（idx 7）→ 丢弃 7 条，其中水位线之后 2 条（e6、e7）
    const out = await runHook(h, branch, [
      { id: 'm1', text: '规则A', at: Date.now(), entryId: 'e3', entryIdx: 2 },
      { id: 'm2', text: '水位线B', at: Date.now(), entryId: 'e5', entryIdx: 4 },
    ])
    assert.ok(out?.compaction)
    assert.strictEqual(out.compaction.details.dropped, 7)
    assert.strictEqual(out.compaction.details.afterWater, 2)
    assert.match(out.compaction.summary, /本段之前的 7 条会话条目已在压缩时丢弃（其中水位线之后 2 条）/)
  } finally { h.restore(); await mem.close() }
})

test('开启后：最后一条 mark 没记到位置时，仍然拿它当水位线', async () => {
  const mem = await mockMem()
  const h = await loadIsolated({ markCut: true, port: mem.port, tag: 'nopos' })
  try {
    const branch = makeBranch()
    const out = await runHook(h, branch, [
      { id: 'm1', text: '有位置的规则', at: Date.now(), entryId: 'e3', entryIdx: 2 },
      { id: 'm2', text: '没位置的最新结论', at: Date.now(), entryId: null, entryIdx: null },
    ])
    assert.ok(out?.compaction)
    assert.strictEqual(out.compaction.details.water, 'm2', '水位线必须是最新那条 mark')
    assert.strictEqual(out.compaction.details.waterIdx, -1)
    assert.strictEqual(out.compaction.details.afterWater, null)
    assert.match(out.compaction.summary, /m2（位置已不可定位）/)
    assert.doesNotMatch(out.compaction.summary, /其中水位线之后/)
    assert.match(out.compaction.summary, /没位置的最新结论/)
  } finally { h.restore(); await mem.close() }
})
