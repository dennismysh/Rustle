import { EXAMPLES, FILES } from './examples.js'
import { add, ask, load, names, remove, stop, use } from './engine.js'

const $ = (id) => document.getElementById(id)
const el = (tag, set = {}, ...inside) => {
  const e = Object.assign(document.createElement(tag), set)
  e.append(...inside)
  return e
}
const MOST = 200
const OWN = 'own'
const n = (count, one) => `${count.toLocaleString()} ${one}${count === 1 ? '' : 's'}`

/** What is in both editors, which one is shown, and the mistake in either. */
const texts = { query: '', schema: '' }
let tab = 'query'
let wrong = null
let values = {}
/** The schema as Rustle drafted it, to tell whether someone has changed it since. */
let drafted = null
/** Goes up when the texts change, so that a late answer about older ones is dropped. */
let version = 0
let running = false

// The editor: a text field without colours over a copy of the text that has them.

const WORDS =
  'where|select|with|group|as|sort|desc|asc|take|skip|number|rank|first|distinct|flatten|union|minus|intersect|count|empty|sum|avg|min|max|any|all|scan|then|expand|depth|to|lag|every|from|table|enum|key|many|via|param|fn|let|match|end|metric|asking|visible|ask|loose|test|given|expect|none|some|true|false|this|db|in'
const PARTS = new RegExp(`(//.*)|("[^"\\n]*"?|@[\\w:.+-]+)|\\b(${WORDS})\\b|\\b([A-Z]\\w*)\\b`, 'g')

function paint() {
  const text = texts[tab]
  const bad = wrong?.in === tab ? place(text, wrong) : null
  const out = []
  const put = (part, kind, at) => {
    // The mistake can start in the middle of a part.
    const cut = bad === null ? -1 : bad[0] - at
    const to = bad === null ? 0 : bad[1] - at
    if (cut < 0 || cut >= part.length) return out.push(kind ? el('span', { className: kind }, part) : part)
    const marked = el('mark', {}, part.slice(cut, to))
    out.push(el('span', { className: kind ?? '' }, part.slice(0, cut), marked, part.slice(to)))
  }
  let at = 0
  for (const m of text.matchAll(PARTS)) {
    if (m.index > at) put(text.slice(at, m.index), null, at)
    put(m[0], m[1] ? 'c' : m[2] ? 's' : m[3] ? 'w' : 't', m.index)
    at = m.index + m[0].length
  }
  put(text.slice(at), null, at)
  $('paint').replaceChildren(...out, '\n')
}

/** Where a mistake is: Rustle counts lines, and bytes in a line, both from one. */
function place(text, { line, column }) {
  const lines = text.split('\n')
  const here = lines[line - 1] ?? ''
  const start = lines.slice(0, line - 1).reduce((sum, l) => sum + l.length + 1, 0)
  const before = new TextDecoder().decode(new TextEncoder().encode(here).slice(0, column - 1)).length
  const word = /^(\w+|\S)?/.exec(here.slice(before))[0].length
  return [start + before, start + before + Math.max(word, 1)]
}

function show(which) {
  tab = which
  for (const t of ['query', 'schema']) $(`tab-${t}`).setAttribute('aria-selected', t === which)
  $('text').ariaLabel = which === 'query' ? 'Query' : 'Schema'
  $('text').value = texts[which]
  $('editor').scrollTo(0, 0)
  paint()
}

function write(which, text) {
  texts[which] = text
  if (which === tab) $('text').value = text
  changed()
}

let soon
function changed() {
  version++
  paint()
  save()
  $('rows').classList.add('old')
  clearTimeout(soon)
  soon = setTimeout(check, 200)
}

// Asking Rustle.

async function check() {
  if (running) return
  const v = version
  const said = await ask('check', texts.schema, texts.query)
  if (v === version && said) about(said)
}

/** Shows the type or the mistake. */
function about(said) {
  wrong = said.problem ?? null
  $('type').textContent = said.type ?? ''
  if (said.type) open([...said.asking, ...said.params])
  const box = $('problem')
  box.replaceChildren()
  if (wrong) {
    const where = wrong.line ? `${wrong.in === 'schema' ? 'Schema, line' : 'Line'} ${wrong.line}: ` : ''
    box.append(el('p', {}, el('strong', {}, where), wrong.message))
    if (wrong.help) box.append(el('p', {}, wrong.help))
    if (wrong.fix) box.append(el('button', { onclick: () => fix(wrong) }, label(wrong.fix)))
  }
  paint()
}

// The label of the button that repairs a mistake.
const label = ({ old, new: now }) =>
  !old.trim()
    ? `Add \`${now.trim()}\``
    : !now.trim()
      ? `Remove \`${old.trim()}\``
      : `Write \`${now.trim()}\` instead of \`${old.trim()}\``

function fix({ in: which, fix }) {
  const text = texts[which]
  const [at] = place(text, fix)
  write(which, text.slice(0, at) + fix.new + text.slice(at + fix.old.length))
  show(which)
  run()
}

async function run() {
  if (running) return
  clearTimeout(soon)
  busy(true)
  const v = version
  const { schema, query } = texts
  // This also says which values the query takes.
  const checked = await ask('check', schema, query)
  if (checked) about(checked)
  const given = JSON.stringify(Object.fromEntries(open.names.map((x) => [x, values[x]]).filter((x) => x[1])))
  const start = performance.now()
  const said = checked?.problem ? checked : checked && (await ask('run', schema, query, given, MOST))
  const time = performance.now() - start
  // The answer still belongs on the page if the text has changed since, but looks old.
  if (said) {
    about(said)
    $('rows').classList.toggle('old', v !== version)
    $('rows').replaceChildren()
    $('tests').replaceChildren()
  }
  if (!said) $('say').textContent = 'Stopped.'
  else if (said.problem) $('say').textContent = ''
  else {
    $('rows').append(answer(said))
    const more = said.more ? `the first ${n(said.rows.length, 'row')} of more` : n(said.rows.length, 'row')
    $('say').textContent = `${more[0].toUpperCase()}${more.slice(1)}, in ${time < 1000 ? `${Math.max(1, Math.round(time))} ms` : `${(time / 1000).toFixed(1)} s`}.`
    if (said.tests) tests(await ask('test', schema, query))
  }
  busy(false)
  if (v !== version) check()
}

function busy(is) {
  running = is
  $('run').disabled = is
  $('stop').hidden = !is
}

function tests(said) {
  const one = ({ name, wrong }) =>
    el('li', {}, el('span', { className: wrong ? 'no' : 'ok' }, wrong ? 'Failed ' : 'Passed '), name, ...(wrong ? [el('pre', {}, wrong)] : []))
  $('tests').replaceChildren(...(said?.tests ?? []).map(one))
}

/** The fields for what a query leaves open. */
function open(all) {
  const now = JSON.stringify(all)
  if (open.shown === now) return
  open.shown = now
  open.names = all.map((p) => p.name)
  $('given').replaceChildren(
    ...all.map((p) => {
      const set = (e) => {
        values[p.name] = e.target.value
        $('rows').classList.add('old')
      }
      const field = el('input', { id: `given-${p.name}`, value: values[p.name] ?? '', oninput: set, placeholder: p.needed ? p.type : `${p.type}, optional`.replace('?,', ',') })
      return el('label', {}, p.name, field)
    }),
  )
}
open.names = []

// Showing rows. Numbers become text before the page reads them, because it would round long ones.

const MARK = '\u0001'
const read = (line) => JSON.parse(line.replace(/"(?:[^"\\]|\\.)*"|-?\d[\d.eE+-]*/g, (m) => (m[0] === '"' ? m : `"\\u0001${m}"`)))
const plain = (v) => (typeof v === 'string' && v[0] === MARK ? v.slice(1) : String(v))
const json = (v) => JSON.stringify(v).replace(/"\\u0001([^"]*)"/g, '$1')

function answer({ shape, rows, more }) {
  const many = shape.kind === 'set' || shape.kind === 'list'
  const of = many ? shape.of : shape
  // A row that isn't a record is printed as one with a single field.
  const all = rows.map(read).map((r) => (of.kind === 'record' ? r : Object.values(r)[0]))
  if (!all.length && more) return el('p', { className: 'none' }, 'The first row is too long to show here. Select fewer fields, or fewer rows inside each row.')
  if (!many && of.kind !== 'record') return cell(all[0], of, 'p')
  if (!all.length) return el('p', { className: 'none' }, many ? 'No rows.' : 'none')
  return table(all, of)
}

function table(rows, of) {
  if (of.kind !== 'record') return el('table', {}, el('tbody', {}, ...rows.map((r) => el('tr', {}, cell(r, of, 'td')))))
  const right = (f) => (f.shape.kind === 'number' ? 'n' : '')
  const head = of.fields.map((f) => el('th', { className: right(f), title: f.type, scope: 'col' }, f.name))
  const body = rows.map((r) => el('tr', {}, ...of.fields.map((f) => cell(r && r[f.name], f.shape, 'td'))))
  return el('table', {}, el('thead', {}, el('tr', {}, ...head)), el('tbody', {}, ...body))
}

function cell(v, shape, tag) {
  if (shape.kind === 'json' && v !== null) return el(tag, { className: 'j' }, json(v))
  if (v === null || v === undefined) return el(tag, { className: 'none' }, 'none')
  if (shape.kind === 'record') return el(tag, {}, table([v], shape))
  if (shape.kind === 'set' || shape.kind === 'list') {
    if (!v.length) return el(tag, { className: 'none' }, 'empty')
    if (shape.of.kind === 'record') return el(tag, {}, table(v, shape.of))
    return el(tag, {}, v.map((x) => (x === null ? 'none' : typeof x === 'object' ? json(x) : plain(x))).join(', '))
  }
  return el(tag, { className: shape.kind === 'number' ? 'n' : /^\d{4}-\d\d-\d\d/.test(v) ? 'd' : '' }, Array.isArray(v) ? json(v) : plain(v))
}

// Examples and files.

async function example(id, saved) {
  const e = EXAMPLES.find((e) => e.id === id) ?? EXAMPLES[0]
  const get = async (name) => {
    const r = await fetch(`${e.data}/${name}`)
    if (!r.ok) throw new Error(`can't load ${name}`)
    return r
  }
  const [schema, ...bytes] = await Promise.all([
    get('schema.txt').then((r) => r.text()),
    ...FILES[e.data].map((t) => get(`${t}.csv`).then(async (r) => [`${t}.csv`, new Uint8Array(await r.arrayBuffer())])),
  ])
  use(bytes)
  drafted = null
  values = {}
  $('example').value = e.id
  texts.schema = saved?.schema ?? schema
  texts.query = saved?.query ?? e.query
  begin()
}

function begin() {
  version++
  wrong = null
  listed()
  show('query')
  save()
  return run()
}

function listed() {
  const own = $('example').value === OWN
  const one = (name) =>
    el('span', { className: own ? 'file' : 'file plain' }, name, ...(own ? [el('button', { ariaLabel: `Remove ${name}`, onclick: () => drop(name) }, '×')] : []))
  const more = el('button', { onclick: () => $('pick').click() }, own ? 'Add files' : 'Use your own CSV or JSON files')
  const again = el('button', { onclick: () => draft(true) }, 'Draft the schema again')
  $('files').replaceChildren(...names().map(one), more, ...(own && names().length ? [again] : []))
}

function drop(name) {
  remove(name)
  listed()
  if (names().length) draft()
}

/** What the names of files that can be tables end in. */
const ENDING = /\.(csv|json|jsonl|ndjson)$/i

async function opened(list) {
  const all = [...list].filter((f) => ENDING.test(f.name))
  if (!all.length) {
    $('say').textContent = list.length ? 'Only CSV and JSON files can be opened here. The command line also reads Parquet and databases.' : ''
    return
  }
  if (running) stop()
  if ($('example').value !== OWN) {
    use([])
    texts.schema = ''
    drafted = ''
    values = {}
    $('example').querySelector(`[value=${OWN}]`).hidden = false
    $('example').value = OWN
  }
  for (const f of all) add(f.name.replace(ENDING, (e) => e.toLowerCase()), new Uint8Array(await f.arrayBuffer()))
  listed()
  await draft()
}

/** Writes a schema for the files, unless someone has changed the last one. */
async function draft(anyway) {
  if (!anyway && texts.schema !== drafted) return changed()
  busy(true)
  $('say').textContent = 'Looking through your files…'
  const said = await ask('draft')
  busy(false)
  if (!said?.schema) {
    $('say').textContent = said ? said.problem.message : 'Stopped.'
    return
  }
  const first = !drafted
  texts.schema = drafted = said.schema
  if (first) {
    const table = /^table (\w+)/m.exec(said.schema)[1]
    // A table can be called `where`, which starts something else.
    const name = WORDS.split('|').includes(table) ? `db.${table}` : table
    texts.query = `// Rustle drafted the schema from your files: see the other tab.\n${name}\n`
  }
  return begin()
}

// What someone wrote on an example is still there after a reload. Their own files are not kept anywhere.

const KEPT = 'rustle-playground'
function save() {
  const id = $('example').value
  if (id === OWN) return
  try {
    localStorage.setItem(KEPT, JSON.stringify({ id, ...texts }))
  } catch {}
}
function kept() {
  try {
    return JSON.parse(localStorage.getItem(KEPT))
  } catch {
    return null
  }
}

$('text').oninput = () => {
  texts[tab] = $('text').value
  changed()
}
$('text').onkeydown = (e) => {
  if (e.key === 'Enter' && !e.ctrlKey && !e.metaKey && !e.isComposing) {
    // The next line starts below this one, a step further in after an opening bracket.
    const before = $('text').value.slice(0, $('text').selectionStart)
    const line = before.slice(before.lastIndexOf('\n') + 1)
    const indent = /^ */.exec(line)[0] + (/[{([]\s*$/.test(line) ? '  ' : '')
    if (indent && document.execCommand('insertText', false, `\n${indent}`)) e.preventDefault()
  }
}
addEventListener('keydown', (e) => {
  if (e.key === 'Enter' && (e.ctrlKey || e.metaKey) && !$('run').disabled) {
    e.preventDefault()
    run()
  }
})
$('given').onkeydown = (e) => e.key === 'Enter' && !e.ctrlKey && !e.metaKey && run()
$('tab-query').onclick = () => show('query')
$('tab-schema').onclick = () => show('schema')
$('run').onclick = run
$('stop').onclick = stop
$('example').onchange = (e) => {
  if (running) stop()
  if (e.target.value !== OWN) {
    e.target.querySelector(`[value=${OWN}]`).hidden = true
    example(e.target.value).catch(failed)
  }
}
$('pick').onchange = (e) => {
  opened(e.target.files)
  e.target.value = ''
}
addEventListener('dragover', (e) => {
  e.preventDefault()
  document.body.classList.add('drop')
})
addEventListener('dragleave', (e) => e.relatedTarget || document.body.classList.remove('drop'))
addEventListener('drop', (e) => {
  e.preventDefault()
  document.body.classList.remove('drop')
  if (compiled) opened(e.dataTransfer.files)
})

const failed = (e) => ($('say').textContent = `This page can't start: ${e.message}. Reload it to try again.`)

let compiled = false
$('example').append(...EXAMPLES.map((e) => el('option', { value: e.id }, e.name)), el('option', { value: OWN, hidden: true }, 'Your files'))
const before = kept()
const first = EXAMPLES.find((e) => e.id === before?.id) ?? EXAMPLES[0]
$('example').value = first.id
texts.query = before?.query ?? first.query
show('query')
const mb = (bytes) => (bytes / 1e6).toFixed(1)
load((have, all) => ($('say').textContent = `Loading Rustle: ${mb(have)}${all ? ` of ${mb(all)}` : ''} MB`))
  .then(() => {
    compiled = true
    return example(first.id, before && first.id === before.id ? { query: texts.query, schema: before.schema } : null)
  })
  .catch(failed)
