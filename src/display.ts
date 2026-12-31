import { commandsFrom, type Step } from './policy.js'

export type DisplayCommand =
  | Readonly<{ kind: 'count', value: number }>
  | Readonly<{ kind: 'warning', value: boolean }>

// A newly attached display needs both fields, even when the count is zero.
export function displayStep(threshold: number): Step<number | undefined, number, DisplayCommand> {
  if (!Number.isSafeInteger(threshold) || threshold < 1) {
    throw new RangeError('The threshold must be a positive integer')
  }

  return (previous, count) => {
    if (previous === count) return [count, []]
    const label: DisplayCommand = { kind: 'count', value: count }
    const warning = count >= threshold
    if (previous === undefined || (previous >= threshold) !== warning) {
      return [count, [label, { kind: 'warning', value: warning }]]
    }
    return [count, [label]]
  }
}

export const displayFor = (threshold: number) =>
  commandsFrom(displayStep(threshold))(() => undefined)
