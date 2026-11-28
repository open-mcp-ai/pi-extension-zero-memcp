// 小桌子 v2 的纯函数测试：三类条子 / 开关互不影响 / 人-账号主题 / 双写判定 /
// 自检节奏 / 逐字节稳定。
//
// 为什么这些值得测：桌面每轮都拼一次，任何一处「截断没标注」「每轮字节不同」
// 都会被放大到每一轮请求里；而「账号→人」判错一次，就是把别人的话记到
// 另一个人名下——那是最不可挽回的一类错误。
import { test } from 'node:test'
import assert from 'node:assert'
import { mkdtempSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import {
  accountKeyFromPath,
  accountKeyOf,
  accountTopicPath,
  buildDeskText,
  checkEnabled,
  deskEnabled,
  deskWaterAck,
  refreshWater,
  cursorFromPutOutput,
  summarizePaths,
  docHasAccount,
  ensurePersonSubscription,
  evaluateSelfCheck,
  inboundSourceLine,
  isOutboundSend,
  lookupPersonTopic,
  marksEnabled,
  parseGrepPaths,
  parsePersonDoc,
  parsePlanSteps,
  parseSinceSummary,
  personSlugFromPath,
  personTopicPath,
  platformOfSource,
  previewLine,
  readWaterRegistry,
  renderChecks,
  resolvePersonTopic,
  resetPersonTopicCache,
  selectInboundAccount,
  waterEnabled,
  waterLines,
  writeWaterRegistry,
} from '../index.js'

const DESK_MARKER = '<!-- zero-memcp:desk -->'

const OWNER_DOC = `---
kind: human
role: owner
name: 主人
---

- **QQ**：\`254203716\`
- **贴吧**：uid \`175793986\`，un \`windworst\`
`
const GROUP_DOC = `# 群 215902473

真人：黑蛋（254203716，主人）、开发蛆、Bigby（2577110290）。
`
const BILI_DOC = `---
kind: human
name: 阿蓝
accounts:
  bili: "325044198144"
  qq: "1590089401"
---
`

// ── 开关 ────────────────────────────────────────────────

test('开关：三类条子各自独立，主开关关掉就整块没有', () => {
  assert.equal(deskEnabled({}, {}), true)
  assert.equal(marksEnabled({}, {}), true)
  assert.equal(waterEnabled({}, {}), true)
  assert.equal(checkEnabled({}, {}), true)
  // 只关一类，别的不动。
  assert.equal(marksEnabled({ desk: { marks: false } }, {}), false)
  assert.equal(waterEnabled({ desk: { marks: false } }, {}), true)
  assert.equal(checkEnabled({ desk: { marks: false } }, {}), true)
  assert.equal(waterEnabled({ desk: { water: false } }, {}), false)
  assert.equal(marksEnabled({ desk: { water: false } }, {}), true)
  // 环境变量最高。
  assert.equal(waterEnabled({ desk: { water: false } }, { ZERO_MEMCP_WATER: '1' }), true)
  assert.equal(marksEnabled({ desk: { marks: true } }, { ZERO_MEMCP_DESK_MARKS: '0' }), false)
  assert.equal(checkEnabled({ desk: { check: true } }, { ZERO_MEMCP_DESK_CHECK: '0' }), false)
  // 主开关不在 marks/water/check 的判定里：它管整块，不替代分开关。
  assert.equal(deskEnabled({ desk: { enabled: false } }, {}), false)
})

// ── 桌面块 ───────────────────────────────────────────────

test('桌面块：包在独立 MARKER 里，带坐标行，空段整段不出现', () => {
  const text = buildDeskText({ coord: '坐标 · 通道=qq · 会话=abc · 2026-11-25 04时' })
  assert.ok(text.startsWith(DESK_MARKER))
  assert.ok(text.endsWith(DESK_MARKER))
  assert.ok(text.includes('通道=qq'))
  assert.ok(!text.includes('zero-memcp:identity'), '不能混进身份块的 MARKER')
  // 没有条子就不写标题：省字节，也省得每轮读一个空壳。
  assert.ok(!text.includes('【我放的】'))
  assert.ok(!text.includes('【别人放的】'))
  assert.ok(!text.includes('【自检】'))
})

test('桌面块：三类条子各有标题，互不覆盖', () => {
  const text = buildDeskText({
    coord: '坐标 · 通道=qq',
    marks: ['· m1 群消息默认裸发'],
    water: ['· 主人 · 刚刚有更新 · +2 条', '  取增量: since X/people/owner ' + 'a'.repeat(40)],
    checks: ['⚠ 上轮收到 私聊 的消息，没看到往外发'],
  })
  assert.ok(text.includes('【我放的】1 条短期记忆'))
  assert.ok(text.includes('【别人放的】'))
  assert.ok(text.includes('【自检】'))
  assert.ok(text.includes('· m1 群消息默认裸发'))
  assert.ok(text.includes('去读记忆体'))
  // 顺序固定：坐标 → 我放的 → 别人放的 → 自检。
  const i1 = text.indexOf('【我放的】')
  const i2 = text.indexOf('【别人放的】')
  const i3 = text.indexOf('【自检】')
  assert.ok(i1 < i2 && i2 < i3)
})

test('桌面块：同样的输入拼出完全一样的字节（前缀缓存靠这个）', () => {
  const input = {
    coord: '坐标 · 通道=qq · 会话=01a210a1 · 2026-11-25 04时',
    marks: ['· m1 一条', '· m2 两条'],
    water: ['· 主人 · 刚刚有更新 · +3 条'],
    checks: ['⚠ 计划还有 1 步：第二步'],
  }
  assert.equal(buildDeskText(input), buildDeskText(input))
})

test('桌面块：塞满时被截断到 ≤2KB / 60 行，且块内写明截断', () => {
  const marks = Array.from({ length: 40 }, (_, i) => `· m${i + 1} 第 ${i + 1} 条短期记忆，长度足够撑起预算`)
  const text = buildDeskText({ coord: '坐标 · 通道=qq', marks })
  const bytes = Buffer.byteLength(text, 'utf8')
  const lines = text.split('\n').length
  assert.ok(bytes <= 2048, `应 ≤2048 字节，实际 ${bytes}`)
  assert.ok(lines <= 60, `应 ≤60 行，实际 ${lines}`)
  assert.ok(text.includes('我放的截断'), '截断必须在块内标注')
  assert.ok(text.includes('【我放的】40 条短期记忆'), '条目总数要写出来，不能只列前几条')
})

// ── 账号 → 人 ────────────────────────────────────────────

test('来源 → 平台：只认认识的来源，未知返回空（不猜）', () => {
  assert.equal(platformOfSource('qq'), 'qq')
  assert.equal(platformOfSource('Tieba'), 'tieba')
  assert.equal(platformOfSource('bilibili'), 'bili')
  assert.equal(platformOfSource('bili'), 'bili')
  assert.equal(platformOfSource('rss'), '')
  assert.equal(platformOfSource(''), '')
})

test('账号子主题名：<平台>-<账号id>，非法 id 返回空', () => {
  assert.equal(accountKeyOf('qq', '254203716'), 'qq-254203716')
  assert.equal(accountKeyOf('tieba', '175793986'), 'tieba-175793986')
  assert.equal(accountKeyOf('bili', '325044198144'), 'bili-325044198144')
  assert.equal(accountKeyOf('qq', ''), '')
  assert.equal(accountKeyOf('', '123'), '')
  assert.equal(accountKeyOf('qq', '12/34'), '', '带斜杠的 id 会把路径拼出层级，必须拒')
})

test('主题路径：人 = 父 tree，账号 = 子 tree', () => {
  const base = 'BlackEggAI/zero@main.chat'
  assert.equal(personTopicPath(base, 'owner'), 'BlackEggAI/zero@main.chat/people/owner')
  assert.equal(
    accountTopicPath(base, 'owner', 'qq-254203716'),
    'BlackEggAI/zero@main.chat/people/owner/qq-254203716',
  )
  // 落点末尾的斜杠不该拼出双斜杠。
  assert.equal(personTopicPath(base + '/', 'owner'), 'BlackEggAI/zero@main.chat/people/owner')
  assert.equal(personTopicPath('', 'owner'), '')
  assert.equal(personTopicPath(base, ''), '')
})

test('人档解析：认 frontmatter 显式块，也认老档的正文写法', () => {
  const owner = parsePersonDoc(OWNER_DOC)
  assert.equal(owner.kind, 'human')
  assert.deepEqual(owner.accounts.qq, ['254203716'])
  assert.deepEqual(owner.accounts.tieba, ['175793986'])
  assert.equal(docHasAccount(owner, 'qq', '254203716'), true)
  assert.equal(docHasAccount(owner, 'tieba', '175793986'), true)
  assert.equal(docHasAccount(owner, 'bili', '175793986'), false)

  const bili = parsePersonDoc(BILI_DOC)
  assert.equal(bili.explicit, true)
  assert.deepEqual(bili.accounts.bili, ['325044198144'])
  assert.deepEqual(bili.accounts.qq, ['1590089401'])
})

test('人档解析：群档正文里提到号码不等于它属于谁', () => {
  const group = parsePersonDoc(GROUP_DOC)
  assert.deepEqual(group.accounts.qq, [], '群档没有 kind，正文写法不采信')
  assert.equal(docHasAccount(group, 'qq', '254203716'), false)
})

test('人档解析：显式块存在时，正文写法不再额外加人', () => {
  const doc = parsePersonDoc(`---
kind: human
accounts:
  qq: "111111"
---
- **QQ**：\`222222\`
`)
  assert.deepEqual(doc.accounts.qq, ['111111'])
  assert.equal(docHasAccount(doc, 'qq', '222222'), false)
})

test('人档路径 → slug；群档永远不当人档', () => {
  assert.equal(personSlugFromPath('people/owner.md'), 'owner')
  assert.equal(personSlugFromPath('entities/kevin-liu.md'), 'kevin-liu')
  assert.equal(personSlugFromPath('people/owner/qq-254203716/x.md'), '')
  assert.equal(personSlugFromPath('notes/foo.md'), '')
})

test('grep 输出解析：只取命中文件路径', () => {
  const out = parseGrepPaths('-- people/owner.md --\n  3 > 254203716\n-- entities/kevin-liu.md --\n  9 > x\n')
  assert.deepEqual(out, ['people/owner.md', 'entities/kevin-liu.md'])
  assert.deepEqual(parseGrepPaths('（无命中）'), [])
})

// ── 入站信封 → 谁在说话 ──────────────────────────────────

test('私聊：source + fromId 给出账号与「私聊」', () => {
  const sel = selectInboundAccount({ source: 'qq', fromId: '254203716', chatType: 'private', chatId: '254203716' })
  assert.equal(sel.platform, 'qq')
  assert.equal(sel.key, 'qq-254203716')
  assert.equal(sel.chatLabel, '私聊')
})

test('群聊：记的是发言人，群只出现在来源行里', () => {
  const meta = { source: 'qq', fromId: '254203716', from: '黑蛋', chatType: 'group', chatId: '215902473' }
  const sel = selectInboundAccount(meta)
  assert.equal(sel.key, 'qq-254203716', '落点必须跟着发言人，不是群号')
  assert.equal(sel.chatLabel, '群 215902473')
  const line = inboundSourceLine(sel, meta)
  assert.ok(line.includes('群 215902473'))
  assert.ok(line.includes('qq-254203716'))
})

test('贴吧 / B站：uid / mid 走同一套', () => {
  const t = selectInboundAccount({ source: 'tieba', fromId: '175793986' })
  assert.equal(t.key, 'tieba-175793986')
  const b = selectInboundAccount({ source: 'bilibili', fromId: '325044198144' })
  assert.equal(b.key, 'bili-325044198144')
  // 没有账号 id 就没有落点：不猜。
  assert.equal(selectInboundAccount({ source: 'qq', chatType: 'group', chatId: '215902473' }), null)
  assert.equal(selectInboundAccount({ source: 'rss', fromId: '1' }), null)
})

// ── 账号 → 人（真解析流程，term 用假的）─────────────────

function fakeTerm(docs) {
  return async (_cfg, cmd) => {
    if (cmd.startsWith('grep ')) {
      const id = cmd.split(/\s+/)[1]
      const hits = Object.entries(docs).filter(([, text]) => text.includes(id))
      return hits.map(([path]) => `-- ${path} --\n  1 > ${id}\n`).join('')
    }
    if (cmd.startsWith('read ')) {
      const path = cmd.slice(5).trim().replace(/^BlackEggAI\/zero@main\.chat\//, '')
      return docs[path] || ''
    }
    return ''
  }
}

const DOCS = {
  'entities/owner.md': OWNER_DOC,
  'people/group-215902473.md': GROUP_DOC,
  'entities/kevin-liu.md': `---\nkind: human\nname: Kevin Liu\n---\n\n- **主键**：QQ \`38869312\`\n`,
}

test('私聊对得上 → 认到人，并给出父/子两个主题', async () => {
  resetPersonTopicCache()
  const person = await lookupPersonTopic({}, 'BlackEggAI/zero@main.chat', 'qq', '254203716', {
    termFn: fakeTerm(DOCS),
  })
  assert.ok(person)
  assert.equal(person.slug, 'owner')
  assert.equal(person.name, '主人')
  assert.equal(person.tree, 'BlackEggAI/zero@main.chat/people/owner')
  assert.equal(person.accountTree, 'BlackEggAI/zero@main.chat/people/owner/qq-254203716')
})

test('对不上 → null（不猜、不挂到别人名下）', async () => {
  resetPersonTopicCache()
  // 群档里有 254203716 这个号码，但群档不是人档：不能被认成「那个人」。
  const person = await lookupPersonTopic({}, 'BlackEggAI/zero@main.chat', 'qq', '254203716', {
    termFn: fakeTerm({ 'people/group-215902473.md': GROUP_DOC }),
  })
  assert.equal(person, null)
  // 完全不存在的号。
  resetPersonTopicCache()
  assert.equal(
    await lookupPersonTopic({}, 'BlackEggAI/zero@main.chat', 'qq', '999999', { termFn: fakeTerm(DOCS) }),
    null,
  )
})

test('账号查得到、但平台对不上 → null（同一个号在别的平台不是同一个人）', async () => {
  resetPersonTopicCache()
  const person = await lookupPersonTopic({}, 'BlackEggAI/zero@main.chat', 'tieba', '38869312', {
    termFn: fakeTerm(DOCS),
  })
  assert.equal(person, null, 'Kevin 档里只有 QQ 38869312，贴吧同号不能算他')
})

test('resolvePersonTopic：按账号缓存，miss 也缓存', async () => {
  resetPersonTopicCache()
  let calls = 0
  const inner = fakeTerm(DOCS)
  const termFn = async (cfg, cmd) => {
    calls += 1
    return inner(cfg, cmd)
  }
  const meta = { source: 'qq', fromId: '254203716', chatType: 'private', chatId: '254203716' }
  const cache = new Map()
  const a = await resolvePersonTopic({}, 'BlackEggAI/zero@main.chat', meta, { termFn, cache, now: 1000 })
  const b = await resolvePersonTopic({}, 'BlackEggAI/zero@main.chat', meta, { termFn, cache, now: 2000 })
  assert.equal(a.slug, 'owner')
  assert.equal(b.slug, 'owner')
  const afterFirst = calls
  assert.ok(afterFirst > 0)
  // 第二次没再打服务端。
  assert.equal(calls, afterFirst)
  // 缓存过期后重新解析。
  await resolvePersonTopic({}, 'BlackEggAI/zero@main.chat', meta, { termFn, cache, now: 1000 + 11 * 60 * 1000 })
  assert.ok(calls > afterFirst)
})

// ── 订阅：一人一条 ───────────────────────────────────────

test('订阅：人的父 tree 只建一条，多账号只补账号名', () => {
  const reg = { items: [] }
  ensurePersonSubscription(reg, { slug: 'owner', name: '主人', key: 'qq-254203716', tree: 'X/people/owner' })
  assert.equal(reg.items.length, 1)
  assert.equal(reg.items[0].kind, 'person')
  ensurePersonSubscription(reg, { slug: 'owner', name: '主人', key: 'tieba-175793986', tree: 'X/people/owner' })
  assert.equal(reg.items.length, 1, '一人多账号不该刷成多条')
  assert.deepEqual(reg.items[0].accounts, ['qq-254203716', 'tieba-175793986'])
})

test('订阅：人的条目不会被条数上限挤掉', () => {
  const reg = { items: [] }
  for (let i = 0; i < 25; i++) reg.items.push({ tree: `T/${i}`, kind: 'tree', label: `t${i}` })
  ensurePersonSubscription(reg, { slug: 'owner', name: '主人', key: 'qq-1', tree: 'X/people/owner' })
  assert.ok(reg.items.some((it) => it.tree === 'X/people/owner'))
  assert.ok(reg.items.length <= 20)
})

test('水位行：一人一行 + preview + 完整 SHA 的取增量命令', () => {
  const now = Date.now()
  const sha = 'a'.repeat(40)
  const { lines } = waterLines(
    {
      items: [
        {
          tree: 'X/people/owner',
          kind: 'person',
          label: '主人',
          changedAt: now - 60_000,
          sinceSha: sha,
          preview: '+3 条 · QQ 254203716/贴吧 175793986',
        },
        { tree: 'X/people/kevin', kind: 'person', label: 'Kevin', changedAt: 0 },
      ],
    },
    now,
  )
  assert.equal(lines.filter((l) => l.startsWith('· 主人')).length, 1)
  assert.ok(lines.some((l) => l.includes('+3 条')))
  assert.ok(lines.some((l) => l === `  取增量: since X/people/owner ${sha}`))
  // 无变化的不占行。
  assert.ok(!lines.some((l) => l.includes('Kevin')))
})

test('水位行：SHA 不是完整 40 位就不给命令', () => {
  const now = Date.now()
  const { lines } = waterLines(
    { items: [{ tree: 'X/people/owner', label: '主人', changedAt: now - 60_000, sinceSha: 'abc123' }] },
    now,
  )
  assert.ok(!lines.some((l) => l.startsWith('  取增量: since')))
  assert.ok(lines.some((l) => l.includes('先跑 mem status')))
})

test('水位行：超过保留期不再显示', () => {
  const now = Date.now()
  const { lines, changed } = waterLines(
    { items: [{ tree: 'X', label: 'x', changedAt: now - 31 * 60 * 1000, sinceSha: 'a'.repeat(40) }] },
    now,
  )
  assert.equal(changed, 0)
  assert.equal(lines.length, 0)
})

test('ack：只清变化与 preview，不动基线 / 游标', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'desk-water-'))
  const file = join(dir, 'water.json')
  const baseline = 'a'.repeat(40)
  await writeWaterRegistry(
    {
      items: [
        {
          tree: 'X/people/owner',
          label: '主人',
          baseline,
          seen: 'people/owner/qq-1/2026-11-25/1-1-1.md',
          sinceSha: baseline,
          changedAt: 1,
          preview: '+2 条',
        },
      ],
    },
    file,
  )
  const r = await deskWaterAck(file, 'all')
  assert.equal(r.acked, 1)
  const reg = await readWaterRegistry(file)
  assert.equal(reg.items[0].changedAt, 0)
  assert.equal(reg.items[0].preview, '')
  assert.equal(reg.items[0].baseline, baseline, '基线是「从哪算起」，动了差分就断了')
  assert.ok(reg.items[0].seen, '游标是「报到哪了」，动了已读的会重新变新')
})

// ── 刷新：基线 + 游标（判定走 since，不走车头） ───────────────

const TREE_A = 'BlackEggAI/zero@main.chat/people/owner'
const SHA_A = 'a'.repeat(40)
const STATUS_MOVED = `watched:
  ${TREE_A}  MOVED 37756523 -> 8b717575  (use: since ${TREE_A} ${SHA_A})
`
const statusUnchanged = (sha) => `watched:\n  ${TREE_A}  unchanged (${sha})\n`
const sinceOf = (paths) =>
  `${TREE_A} changes since ${SHA_A.slice(0, 8)} (${paths.length} total):\n` +
  paths.map((p) => `  added     ${p}`).join('\n') +
  '\n'

async function freshWaterFile(items) {
  const dir = mkdtempSync(join(tmpdir(), 'desk-water-'))
  const file = join(dir, 'water.json')
  await writeWaterRegistry({ items }, file)
  return file
}

const itemA = () => ({
  tree: TREE_A,
  kind: 'person',
  label: '主人',
  accounts: ['qq-1'],
  baseline: '',
  seen: '',
  sinceSha: '',
  changedAt: 0,
  lastChecked: 0,
  preview: '',
  enabled: true,
})

const P1 = 'people/owner/qq-1/2026-11-25/120000.1-1-1.md'
const P2 = 'people/owner/qq-1/2026-11-25/123000.2-2-2.md'

test('刷新①：先拿基线，第一次只记游标（历史不当更新报）', async () => {
  const file = await freshWaterFile([itemA()])
  const r = await refreshWater(
    {},
    { file, statusCmd: async () => STATUS_MOVED, sinceCmd: async () => sinceOf([P1]) },
  )
  assert.equal(r.changed, 0, '第一次看到历史不该报')
  assert.equal(r.refreshed, true)
  const reg = await readWaterRegistry(file)
  assert.equal(reg.items[0].baseline, SHA_A, '基线要落进注册表')
  assert.equal(reg.items[0].seen, P1, '游标停在最新那条')
})

test('刷新②：游标之后多一条 → 报一行，preview 只算新出现的', async () => {
  const file = await freshWaterFile([{ ...itemA(), baseline: SHA_A, seen: P1, primed: true }])
  const r = await refreshWater(
    {},
    { file, statusCmd: async () => STATUS_MOVED, sinceCmd: async () => sinceOf([P1, P2]) },
  )
  assert.equal(r.changed, 1)
  assert.ok(r.lines[0].includes('主人'))
  assert.ok(r.lines[0].includes('+1 条'), 'preview 只算 P2 一条，不能把 P1 也算上')
  assert.ok(r.lines.some((l) => l === `  取增量: since ${TREE_A} ${SHA_A}`))
  const reg = await readWaterRegistry(file)
  assert.equal(reg.items[0].seen, P2)
})

test('刷新③：同一条不重复报', async () => {
  const file = await freshWaterFile([{ ...itemA(), baseline: SHA_A, seen: P2, primed: true }])
  const r = await refreshWater(
    {},
    { file, statusCmd: async () => STATUS_MOVED, sinceCmd: async () => sinceOf([P1, P2]) },
  )
  assert.equal(r.changed, 0, '已经报过的那条不能再报一次')
})

test('刷新④：游标丢了（那条被删/历史被重写）只报「有变化」，不猜条数', async () => {
  const file = await freshWaterFile([{ ...itemA(), baseline: SHA_A, seen: 'people/owner/qq-1/gone.md', primed: true }])
  const r = await refreshWater(
    {},
    { file, statusCmd: async () => STATUS_MOVED, sinceCmd: async () => sinceOf([P1, P2]) },
  )
  assert.equal(r.changed, 1)
  assert.ok(!r.lines[0].includes('+'), '猜出来的条数不许写成 +N')
  assert.ok(r.lines[0].includes('看 since'))
  const reg = await readWaterRegistry(file)
  assert.equal(reg.items[0].seen, P2)
})

test('刷新⑤：一个 SHA 都拿不到 → 用 empty 兜底 + 挂订阅，这一轮就开始看', async () => {
  const file = await freshWaterFile([itemA()])
  const asked = []
  const seen = []
  const r = await refreshWater(
    {},
    {
      file,
      statusCmd: async () => 'watched:\n', // 树不在 watched 段里 → 没有 prevFull
      sinceCmd: async (rest) => {
        seen.push(rest)
        return sinceOf([P1])
      },
      remindCmd: async (rest) => {
        asked.push(rest)
        return 'watching ...'
      },
    },
  )
  assert.deepEqual(asked, [TREE_A], '顺手把订阅挂上，为的是以后能拿到完整 SHA')
  assert.deepEqual(seen, [`${TREE_A} empty`], '兜底基线是 empty，不是不跑')
  assert.equal(r.changed, 0, '第一次只记游标')
  assert.equal(r.refreshed, true)
  const reg = await readWaterRegistry(file)
  assert.equal(reg.items[0].baseline, 'empty')
  assert.equal(reg.items[0].seen, P1)
})

test('刷新⑤a：非人主题（手加的树）不用 empty 兜底——大树可能吊死', async () => {
  const file = await freshWaterFile([{ ...itemA(), kind: 'tree' }])
  const seen = []
  await refreshWater(
    {},
    {
      file,
      statusCmd: async () => 'watched:\n',
      sinceCmd: async (rest) => {
        seen.push(rest)
        return sinceOf([P1])
      },
      remindCmd: async () => 'watching ...',
    },
  )
  assert.deepEqual(seen, [], '这棵树没动过就先不跑 since，等 status 给完整 SHA')
  const reg = await readWaterRegistry(file)
  assert.equal(reg.items[0].baseline, '')
  assert.ok(reg.items[0].lastChecked > 0, '标记已挂过订阅')
})

test('刷新⑤b：拿到完整 SHA 就自动换成真基线（不再用 empty 兜底）', async () => {
  const file = await freshWaterFile([{ ...itemA(), baseline: 'empty', seen: P1, primed: true, lastChecked: 1 }])
  const seen = []
  await refreshWater(
    {},
    {
      file,
      statusCmd: async () => STATUS_MOVED,
      sinceCmd: async (rest) => {
        seen.push(rest)
        return sinceOf([P1])
      },
    },
  )
  assert.deepEqual(seen, [`${TREE_A} ${SHA_A}`])
  const reg = await readWaterRegistry(file)
  assert.equal(reg.items[0].baseline, SHA_A)
})

test('刷新⑤c：差分再大也不 reanchor（基线是共用的，替别人已读就是丢别人的事）', async () => {
  const many = Array.from({ length: 2500 }, (_, i) => `people/owner/qq-1/2026-11-25/${i}-x.md`)
  const asked = []
  const file = await freshWaterFile([{ ...itemA(), baseline: SHA_A, seen: many[0], primed: true }])
  const r = await refreshWater(
    {},
    {
      file,
      statusCmd: async () => STATUS_MOVED,
      sinceCmd: async () => sinceOf(many),
      remindCmd: async (rest) => {
        asked.push(rest)
        return 'ok'
      },
    },
  )
  assert.deepEqual(asked.filter((x) => x.includes('--reanchor')), [])
  assert.equal(r.changed, 1, '照样报（只是 preview 数大）')
  const reg = await readWaterRegistry(file)
  assert.equal(reg.items[0].baseline, SHA_A, '基线不动')
  assert.equal(reg.items[0].seen, many[many.length - 1])
})

test('水位行：empty 兜底也给一条能跑的命令', () => {
  const now = Date.now()
  const { lines } = waterLines(
    { items: [{ tree: 'X/people/owner', label: '主人', changedAt: now - 1000, sinceSha: 'empty' }] },
    now,
  )
  assert.ok(lines.some((l) => l === '  取增量: since X/people/owner empty'))
})

test('刷新⑥：status 失败 → 保留上一份桌面，不误报也不清空', async () => {
  const file = await freshWaterFile([{ ...itemA(), baseline: SHA_A, seen: P1, primed: true, changedAt: 5, preview: '+1 条', sinceSha: SHA_A }])
  const r = await refreshWater(
    {},
    {
      file,
      now: 6,
      statusCmd: async () => {
        throw new Error('mem 掉了')
      },
    },
  )
  assert.equal(r.refreshed, false)
  assert.equal(r.changed, 1, '失败不该把已有变化抹掉')
  const reg = await readWaterRegistry(file)
  assert.equal(reg.items[0].changedAt, 5)
})

test('刷新⑦：since 失败只跳过这一棵，不动基线', async () => {
  const file = await freshWaterFile([{ ...itemA(), baseline: SHA_A, seen: P1, primed: true }])
  const r = await refreshWater(
    {},
    {
      file,
      statusCmd: async () => STATUS_MOVED,
      sinceCmd: async () => {
        throw new Error('boom')
      },
    },
  )
  assert.equal(r.changed, 0)
  const reg = await readWaterRegistry(file)
  assert.equal(reg.items[0].baseline, SHA_A)
  assert.equal(reg.items[0].seen, P1)
})

test('刷新⑧：车头没动（脏层里刚写）也能立刻看到——这正是走 since 的原因', async () => {
  // unchanged 的 status：车头没折叠，但 since 已经能看到脏层里的新条目。
  const file = await freshWaterFile([{ ...itemA(), baseline: SHA_A, seen: P1, primed: true }])
  const r = await refreshWater(
    {},
    { file, statusCmd: async () => statusUnchanged('8b717575'), sinceCmd: async () => sinceOf([P1, P2]) },
  )
  assert.equal(r.changed, 1, '等车头的写法在这里会漏报')
})

test('put 返回 → 游标：解析不出地址就返回空串（宁可不吞别人的变化）', () => {
  assert.equal(cursorFromPutOutput('ok people/owner/qq-1/2026-11-25/1-1-1.md (base 8b717575)'), 'people/owner/qq-1/2026-11-25/1-1-1.md')
  assert.equal(cursorFromPutOutput('没有地址的一行'), '')
  assert.equal(cursorFromPutOutput(''), '')
})

test('summarizePaths：只算这几条，按账号分组', () => {
  const s = summarizePaths(['people/owner/qq-1/2026-11-25/1-1-1.md', 'people/owner/tieba-9/2026-11-25/2-2-2.md'])
  assert.equal(s.added, 2)
  assert.deepEqual(s.accounts, { 'qq-1': 1, 'tieba-9': 1 })
  assert.ok(s.newest.endsWith('2-2-2.md'))
})

// ── since 摘要 / preview ─────────────────────────────────

test('since 摘要：按账号子主题分组，最新一条取 added 的最后一条', () => {
  const diff = `X/people changes since 48085c46 (3 total):
  added     people/owner/qq-254203716/2026-11-25/122133.1-75-3060.md
  added     people/owner/tieba-175793986/2026-11-25/122200.5-76-3060.md
  deleted   people/owner/qq-254203716/2026-11-24/090000.1-70-3060.md
`
  const s = parseSinceSummary(diff)
  assert.equal(s.total, 3)
  assert.equal(s.added, 2)
  assert.equal(s.deleted, 1)
  assert.deepEqual(s.accounts, { 'qq-254203716': 2, 'tieba-175793986': 1 })
  assert.ok(s.newest.includes('122200.5-76'))
})

test('preview：增删 + 平台账号 + 最新时间（月-日 时:分）', () => {
  const line = previewLine({
    added: 3,
    deleted: 1,
    accounts: { 'qq-254203716': 2, 'tieba-175793986': 1 },
    newest: 'people/owner/qq-254203716/2026-11-25/122133.1-75-3060.md',
  })
  assert.ok(line.includes('+3 条'))
  assert.ok(line.includes('-1 条'))
  assert.ok(line.includes('QQ 254203716'))
  assert.ok(line.includes('贴吧 175793986'))
  assert.ok(line.includes('最新 11-25 12:21'))
})

test('diff 路径 → 账号名 / 时间', () => {
  assert.equal(accountKeyFromPath('people/owner/qq-254203716/2026-11-25/122133.1-75-3060.md'), 'qq-254203716')
  assert.equal(accountKeyFromPath('people/owner.md'), '')
  assert.equal(accountKeyFromPath('people/group-215902473/2026-11-25/1-1-1.md'), '')
})

// ── 自检 ────────────────────────────────────────────────

test('自检 ①：被外部消息叫醒却没往外发 → 出现；发过就消失', () => {
  const meta = { platform: 'qq', chatLabel: '私聊' }
  let st = evaluateSelfCheck({ round: 0, cond: {} }, { round: 1, external: meta, sent: false, flush: null, plan: [] })
  assert.ok(st.cond.reply)
  assert.ok(st.cond.reply.text.includes('私聊'))
  st = evaluateSelfCheck(st, { round: 2, external: null, sent: true, flush: null, plan: [] })
  assert.equal(st.cond.reply, undefined, '发过了就该消失')
})

test('自检 ①：追超过 3 轮就不再提（沉默也是一种决定）', () => {
  let st = evaluateSelfCheck({ round: 0, cond: {} }, { round: 1, external: { chatLabel: '私聊' }, sent: false })
  for (let r = 2; r <= 6; r++) st = evaluateSelfCheck(st, { round: r, external: null, sent: false })
  assert.equal(st.cond.reply, undefined)
})

test('自检 ②：有实质内容但落盘失败 → 出现；下一次成功就消失', () => {
  let st = evaluateSelfCheck(
    { round: 0, cond: {} },
    { round: 1, substance: true, flush: { ok: false, reason: 'error', detail: '凭证被拒' } },
  )
  assert.ok(st.cond.flush)
  assert.ok(st.cond.flush.text.includes('凭证被拒'))
  st = evaluateSelfCheck(st, { round: 2, substance: true, flush: { ok: true, reason: 'ok' } })
  assert.equal(st.cond.flush, undefined)
})

test('自检 ②：设计内的跳过（dedupe / no-scope）不算漏盘', () => {
  for (const reason of ['dedupe', 'no-scope', 'disabled', 'no-text']) {
    const st = evaluateSelfCheck({ round: 0, cond: {} }, { round: 1, substance: true, flush: { ok: false, reason } })
    assert.equal(st.cond.flush, undefined, `${reason} 不该报`)
  }
})

test('自检 ③：计划还有未完成步骤 → 出现；全部完成就消失', () => {
  let st = evaluateSelfCheck(
    { round: 0, cond: {} },
    { round: 1, plan: [{ title: '第一步', status: 'completed' }, { title: '第二步', status: 'pending' }] },
  )
  assert.ok(st.cond.plan)
  assert.ok(st.cond.plan.text.includes('还有 1 步'))
  assert.ok(st.cond.plan.text.includes('第二步'))
  st = evaluateSelfCheck(st, { round: 2, plan: [{ title: '第二步', status: 'completed' }] })
  assert.equal(st.cond.plan, undefined)
})

test('自检节奏：每 3 轮重提一次，其余轮次桌面不变', () => {
  let st = evaluateSelfCheck({ round: 0, cond: {} }, { round: 1, external: { chatLabel: '私聊' }, sent: false })
  const r1 = renderChecks(st)
  assert.equal(r1.lines.length, 1, '第一次立即提')
  st = r1.state
  // 第 2、3 轮不提。
  for (const r of [2, 3]) {
    st = evaluateSelfCheck(st, { round: r, sent: false })
    const out = renderChecks(st)
    assert.equal(out.lines.length, 0, `第 ${r} 轮不该重复提`)
    st = out.state
  }
  // 第 4 轮再提。
  st = evaluateSelfCheck(st, { round: 4, sent: false })
  const r4 = renderChecks(st)
  assert.equal(r4.lines.length, 1)
})

test('自检：没有任何条件时是空的（不刷屏）', () => {
  const st = evaluateSelfCheck({ round: 0, cond: {} }, { round: 1, sent: true, flush: { ok: true } })
  assert.deepEqual(renderChecks(st).lines, [])
})

test('往外发的识别：qq.mjs / qq_send_ / tieba_reply 都算，读文件不算', () => {
  assert.equal(isOutboundSend('bash', { command: 'node /workspace/bot/qq/qq.mjs --to 254203716 "hi"' }), true)
  assert.equal(isOutboundSend('term', { cmd: 'call v qq_send_private {...}' }), true)
  assert.equal(isOutboundSend('qq_send_group', {}), true)
  assert.equal(isOutboundSend('bash', { command: 'tieba-call.sh tieba_reply {...}' }), true)
  assert.equal(isOutboundSend('bash', { command: 'grep -rn foo .' }), false)
  assert.equal(isOutboundSend('read', { path: '/workspace/x.md' }), false)
})

test('计划步骤解析：- [ ] / - [x] / (pending) 三种写法', () => {
  const steps = parsePlanSteps('- [x] 第一步\n- [ ] 第二步\n3. [ ] 第三步\n- 第四步 (in_progress)\n- 第五步 (completed)')
  assert.deepEqual(
    steps.map((s) => s.status),
    ['completed', 'pending', 'pending', 'in_progress', 'completed'],
  )
})
