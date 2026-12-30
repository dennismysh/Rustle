#!/usr/bin/env node
// Does the work of `examples/batch.rs` with the playground's build of Rustle, so that WEB=1 runs a comparison test on
// what people get in their browser. Needs `playground/build.sh` first. It has no EAGER, PARQUET, DATABASE or `why`.
import { existsSync, readFileSync } from 'node:fs'
import { createInterface } from 'node:readline'
import { gunzipSync } from 'node:zlib'

const built = new URL('../../target/playground/', import.meta.url)
const { default: init, Playground } = await import(new URL('rustle.js', built))
await init({ module_or_path: gunzipSync(readFileSync(new URL('rustle.wasm.gz', built))) })

const KINDS = {
  syntax: 'syntax error: ', type: 'type error: ', data: 'bad data: ', overflow: 'overflow: ', limit: 'stopped: ', engine: 'engine error: ', unsupported: 'not supported yet: ',
}
const TABLES = /\btable\s+(\w+)(?:\s+from\s+"([^"]+)")?/g

for await (const line of createInterface({ input: process.stdin })) {
  const { src, data, params, asking = {} } = JSON.parse(line)
  const p = new Playground()
  for (const [, name, from] of src.matchAll(TABLES)) {
    const file = from ?? `${name}.csv`
    if (existsSync(`${data}/${file}`)) p.put(file, readFileSync(`${data}/${file}`))
  }
  const said = JSON.parse(p.run('', src, JSON.stringify({ ...params, ...asking }), 1_000_000))
  p.free()
  const { problem } = said
  if (!problem) console.log(`{"rows": [${said.rows.join(',')}]}`)
  else console.log(JSON.stringify({ error: (KINDS[problem.kind] ?? '') + problem.message }))
}
