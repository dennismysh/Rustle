// Talks to the worker, and starts a new one when a query is stopped or breaks it.

let compiled
let worker
let last = 0
const waiting = new Map()
const files = new Map()

/** Fetches Rustle once. `progress` gets the bytes so far and in all. */
export async function load(progress) {
  const { engine, size } = document.documentElement.dataset
  const answer = await fetch(engine)
  if (!answer.ok) throw new Error(`the server says ${answer.status}`)
  let have = 0
  const count = new TransformStream({
    transform(part, out) {
      progress((have += part.length), Number(size) || 0)
      out.enqueue(part)
    },
  })
  let open = answer.body.pipeThrough(count)
  // Not every server compresses files like this one, so it comes compressed.
  if (engine.endsWith('.gz')) open = open.pipeThrough(new DecompressionStream('gzip'))
  compiled = await WebAssembly.compileStreaming(new Response(open, { headers: { 'content-type': 'application/wasm' } }))
  start()
}

function send(call, ...args) {
  return new Promise((done) => {
    waiting.set(++last, done)
    worker.postMessage({ id: last, call, args })
  })
}

function start() {
  worker = new Worker('worker.js', { type: 'module' })
  worker.onmessage = ({ data }) => {
    const done = waiting.get(data.id)
    waiting.delete(data.id)
    if (data.broken) {
      done?.({ problem: { kind: 'engine', message: broken(data.broken) } })
      stop()
    } else done?.(data.said)
  }
  send('start', compiled)
  for (const [name, bytes] of files) send('put', name, bytes)
}

const broken = (why) =>
  /call stack|recursion/i.test(why)
    ? 'this query nests deeper than a web page allows; the command line has more room'
    : /memory|allocat/i.test(why)
      ? 'this query needs more memory than a web page can have'
      : `Rustle failed on this query, which is a bug (${why})`

/** Ends whatever is running. */
export function stop() {
  worker.terminate()
  for (const done of waiting.values()) done(null)
  waiting.clear()
  start()
}

/** Asks for `check`, `run`, `test` or `draft`. Gives null if it was stopped. */
export const ask = send

export function use(all) {
  for (const name of files.keys()) send('remove', name)
  files.clear()
  for (const [name, bytes] of all) add(name, bytes)
}

export function add(name, bytes) {
  files.set(name, bytes)
  send('put', name, bytes)
}

export function remove(name) {
  files.delete(name)
  send('remove', name)
}

export const names = () => [...files.keys()].sort()
