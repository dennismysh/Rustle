// Rustle in a thread of its own, so that the page stays quick and a long query can be stopped.
import init, { Playground } from './rustle.js'

let rustle
onmessage = async ({ data: { id, call, args } }) => {
  try {
    if (call === 'start') {
      await init({ module_or_path: args[0] })
      rustle = new Playground()
      return postMessage({ id })
    }
    const said = rustle[call](...args)
    postMessage({ id, said: said && JSON.parse(said) })
  } catch (e) {
    // The engine can't go on after this, so the page starts another.
    postMessage({ id, broken: String(e) })
  }
}
