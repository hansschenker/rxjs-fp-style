import { readFileSync, writeFileSync } from 'node:fs'
import { strictEqual } from 'node:assert/strict'
import { recordDisplay } from '../examples/trace.mjs'

const template = readFileSync(new URL('./template.html', import.meta.url), 'utf8')
const target = new URL('../index.html', import.meta.url)
const token = '__TRACES__'
strictEqual(template.split(token).length, 2, 'Expected one trace placeholder')
const traces = { 2: recordDisplay(2), 3: recordDisplay(3) }
const html = template.replace(token, () => JSON.stringify(traces).replaceAll('<', '\\u003c'))

if (process.argv.includes('--check')) {
  strictEqual(readFileSync(target, 'utf8') === html, true, 'Rebuild index.html using npm run generate')
  console.log('Offline lab matches both RxJS traces.')
} else {
  writeFileSync(target, html)
  console.log('Wrote index.html from both RxJS traces.')
}
