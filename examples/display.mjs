import { recordDisplay } from './trace.mjs'

for (const threshold of [2, 3]) {
  console.log('Warning threshold', threshold)
  console.table(recordDisplay(threshold).map(({ commands, ...row }) => ({
    ...row, commands: commands.map(({ kind, value }) => kind + ' ' + value).join(' → ') || '—'
  })))
}
