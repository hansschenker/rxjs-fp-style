// Optional comparison with a trusted, locally built checkout of rxjs-fp.
import { deepStrictEqual, equal } from 'node:assert/strict'
import { existsSync } from 'node:fs'
import { createRequire } from 'node:module'
import { resolve } from 'node:path'
import { pathToFileURL } from 'node:url'
import { Observable, map, pipe, take } from 'rxjs'

const checkout = process.argv[2]
const entry = checkout && resolve(checkout, 'dist/index.js')
if (!entry || !existsSync(entry)) {
  console.error('Build rxjs-fp first with npm run build in its checkout.')
  console.error('Then run npm run compare:fp -- ../rxjs-fp from rxjs-fp-style.')
  process.exit(1)
}

equal(createRequire(import.meta.url)('rxjs/package.json').version, '7.8.2')
const fp = await import(pathToFileURL(entry).href)
const native = {
  map, pipe, take,
  /**
   * Wraps the scenario producer in a lazy RxJS source.
   * @param producer - Sends values and returns the source teardown.
   * @returns An Observable that runs the producer for each subscription.
   */
  createObservable: producer => new Observable(producer),
  /**
   * Starts one native RxJS reading through the shared comparison interface.
   * @param source - Pipeline under test.
   * @param observer - Records values and terminal notifications.
   * @returns The subscription whose closed state the scenario checks.
   */
  subscribe: (source, observer) => source.subscribe(observer)
}

/**
 * Checks that constructing the pipeline is lazy and two readers start fresh.
 * @param api - Native adapter or functional implementation under test.
 * @param scenario - Test name, take limit and optional input that triggers an error.
 * @returns The ordered events observed during the first reading.
 */
function trace(api, { name, count, failAt }) {
  const events = []
  const source = api.createObservable(sink => {
    events.push('connect')
    for (const n of [1, 2, 3]) {
      if (sink.closed) break
      events.push('send ' + n)
      sink.next(n)
    }
    if (sink.closed) events.push('stopped early')
    else {
      events.push('source complete')
      sink.complete()
    }
    return () => events.push('teardown')
  })

  // The index makes any state carried over to a second reader visible.
  const transform = api.pipe(
    api.map((n, index) => {
      if (n === failAt) throw new Error('projection failed')
      return n * 10 + index
    }),
    api.take(count)
  )
  const output = transform(source)
  deepStrictEqual(events, [], name + ' must be lazy')

  /**
   * Subscribes once and checks that the synchronous pipeline closes.
   * @returns Only the events added by this subscription.
   */
  function read() {
    const start = events.length
    const subscription = api.subscribe(output, {
      next: value => events.push('next ' + value),
      error: error => events.push('error ' + error.message),
      complete: () => events.push('complete')
    })
    equal(subscription.closed, true, name + ' must finish synchronously')
    return events.slice(start)
  }
  const first = read()
  deepStrictEqual(read(), first, name + ' must start fresh for each reader')
  return first
}

const firstTwo = ['connect', 'send 1', 'next 10', 'send 2', 'next 21']
const cases = [
  { name: 'take(0)', count: 0, expected: ['complete'] },
  { name: 'take(2)', count: 2,
    expected: [...firstTwo, 'complete', 'stopped early', 'teardown'] },
  { name: 'natural completion', count: 4,
    expected: [...firstTwo, 'send 3', 'next 32', 'source complete', 'complete', 'teardown'] },
  { name: 'projection error', count: 4, failAt: 2,
    expected: ['connect', 'send 1', 'next 10', 'send 2', 'error projection failed', 'stopped early', 'teardown'] }
]

for (const example of cases) {
  const reference = trace(native, example)
  deepStrictEqual(reference, example.expected, example.name + ' reference')
  deepStrictEqual(trace(fp, example), reference, example.name + ' comparison')
  console.log(example.name, '·', reference.join(' → '))
}
console.log('Matched RxJS 7.8.2 and rxjs-fp on four synchronous cases, each with two readers.')
