// Uses the playground the way people do, in a real browser. Needs `playground/build.sh` and Playwright.
import assert from 'node:assert/strict'
import { readFile } from 'node:fs/promises'
import { createServer } from 'node:http'
import { createRequire } from 'node:module'

const { chromium } = createRequire(import.meta.url)('playwright')
const TYPES = { html: 'text/html', js: 'text/javascript', csv: 'text/csv', gz: 'application/octet-stream' }
const server = createServer(async (ask, answer) => {
  const path = ask.url === '/' ? '/index.html' : ask.url
  try {
    const file = await readFile(new URL(`../target/playground${path}`, import.meta.url))
    answer.writeHead(200, { 'content-type': TYPES[path.split('.').pop()] ?? 'text/plain' }).end(file)
  } catch {
    answer.writeHead(404).end()
  }
}).listen(0)
const home = `http://localhost:${server.address().port}/`
const browser = await chromium.launch()
const page = await browser.newPage({ viewport: { width: 1280, height: 800 } })
page.setDefaultTimeout(15_000)
const errors = []
page.on('pageerror', (e) => errors.push(e.message))
const outside = []
page.on('request', (r) => r.url().startsWith(home) || r.url().startsWith('blob:') || outside.push(r.url()))

const text = (id) => page.textContent(id)
const said = (what, id = '#say') => page.waitForFunction(([id, w]) => new RegExp(w).test(document.querySelector(id).textContent), [id, what], { timeout: 15_000 })
const write = async (query, tab = 'query') => {
  await page.click(`#tab-${tab}`)
  await page.fill('#text', query)
}
const run = async (query) => {
  await write(query)
  await page.evaluate(() => (document.querySelector('#say').textContent = '…'))
  await page.keyboard.press('Control+Enter')
}
const own = (...files) => page.setInputFiles('#pick', files.map(([name, t]) => ({ name, mimeType: 'text/csv', buffer: Buffer.from(t) })))

const steps = {
  async 'every example runs'() {
    await page.goto(home)
    await said('8 rows')
    for (const [id, want, where] of [
      ['months', '3 rows'],
      ['mistake', 'may be `none`', '#problem'],
      ['parameters', '12 rows'],
      ['tests', 'Passed each order counts oncePassed no orders yet', '#tests'],
      ['tree', '1 row'],
    ]) {
      await page.selectOption('#example', id)
      await said(want, where)
    }
  },
  async 'a mistake is marked and repaired'() {
    await page.selectOption('#example', 'mistake')
    await said('may be', '#problem')
    assert.equal(await text('mark'), 'customer')
    await page.click('#problem button')
    await said('60 rows')
    assert.match(await page.inputValue('#text'), /customer\?\.city/)
  },
  async 'mistakes and types show while someone types'() {
    await write('orders | count')
    await said('^Int$', '#type')
    await write('// é ü 漢字\n"é" ++ orders | select { idd }')
    await said('.', '#problem')
    await write('/* ')
    await said('.', '#problem')
    await write('orders | select { x: "漢字é", y: idd }')
    await said('idd', '#problem')
    assert.equal(await text('mark'), 'idd')
  },
  async 'a mistake in the schema is found there'() {
    await write('orders | count')
    const before = await page.click('#tab-schema').then(() => page.inputValue('#text'))
    await write(before.replace('Date', 'Dat'), 'schema')
    await said('Schema, line', '#problem')
    assert.equal(await text('mark'), 'Dat')
    await write(before, 'schema')
    await page.waitForFunction(() => !document.querySelector('#problem').textContent)
  },
  async 'parameters have fields'() {
    await page.selectOption('#example', 'parameters')
    await said('12 rows')
    await page.fill('#given-town', 'Boone')
    await page.keyboard.press('Enter')
    await said('3 rows')
    await page.fill('#given-since', 'soon')
    await page.keyboard.press('Enter')
    await said('must be a `Date`, not `soon`', '#problem')
  },
  async 'numbers keep every digit'() {
    await run('12345678901234567890.123456789 + 0.000000001')
    await said('1 row')
    assert.equal(await text('#rows'), '12345678901234567890.123456790')
  },
  async 'a query that breaks the engine does not break the page'() {
    await run(`${'('.repeat(200_000)}1${')'.repeat(200_000)}`)
    await said('nests deeper|bug|deep', '#problem')
    await run('orders | count')
    await said('1 row')
    assert.equal(await text('#rows'), '60')
  },
  async 'a long query can be stopped'() {
    const days = 'every 1.day from @0001-01-01 to @9999-12-31'
    await run(`(${days} as a) as a | where (${days} | where start > a.start | count) > 3 | count`)
    await page.click('#stop')
    await said('Stopped')
    await run('orders | count')
    await said('1 row')
  },
  async 'what someone wrote is there after a reload'() {
    await page.selectOption('#example', 'tests')
    await said('4 rows')
    await run('customers | count')
    await said('1 row')
    await page.reload()
    await said('1 row')
    assert.equal(await page.inputValue('#text'), 'customers | count')
  },
  async 'own files get a schema and can be queried'() {
    await own(['cities.csv', 'id,name\n1,Durham\n2,<b>Boone</b>\n'], ['people (2).CSV', 'id,city,born\n1,1,1990-02-03\n2,,1985-01-01\n'])
    await said('2 rows')
    await page.click('#tab-schema')
    const schema = await page.inputValue('#text')
    assert.match(schema, /city: +cities\?/)
    assert.match(schema, /from "people \(2\)\.csv"/)
    assert.equal(await page.locator('#rows b').count(), 0)
    await run('cities | select { name, n: this.people_2 | count }')
    await said('2 rows')
    await page.evaluate(() => (document.querySelector('#say').textContent = '…'))
    await own(['more.csv', 'id\n1\n2\n3\n'])
    await said('2 rows')
    await run('more | count')
    await said('1 row')
    assert.equal(await text('#rows'), '3')
    await own(['lines.JSONL', '{"id": 1, "city": {"id": 2}}\n'], ['list.json', '[{"id": 1}, {"id": 2}]'])
    await said('1 row')
    await run('lines | select { id, n: city.id.int() ?? 0, all: list | count }')
    await said('1 row')
    assert.equal((await text('#rows')).replace(/\s+/g, ' ').trim().slice(-5).replace(/ /g, ''), '122')
    await own(['notes.txt', 'hello'])
    await said('Only CSV')
  },
  async 'it fits a phone, and has a dark side'() {
    await page.setViewportSize({ width: 375, height: 720 })
    await page.emulateMedia({ colorScheme: 'dark' })
    await page.selectOption('#example', 'orders')
    await said('8 rows')
    assert.ok(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth))
    if (process.env.SHOT) await page.screenshot({ path: process.env.SHOT, fullPage: true })
  },
}

let failed = 0
for (const [name, step] of Object.entries(steps)) {
  try {
    await step()
    console.log(`passed  ${name}`)
  } catch (e) {
    failed++
    console.log(`FAILED  ${name}\n  ${String(e).split('\n').slice(0, 6).join('\n  ')}\n  problem: ${await text('#problem').catch(String)}`)
  }
}
assert.deepEqual(errors, [])
assert.deepEqual(outside, [], 'nothing is loaded from elsewhere')
await browser.close()
server.close()
process.exit(failed ? 1 : 0)
