import { commandsFrom, type Step } from './policy.js'

/**
 * A field update for the station display. The count is numeric and the light is on or off.
 */
export type DisplayCommand =
  | Readonly<{ kind: 'count', value: number }>
  | Readonly<{ kind: 'warning', value: boolean }>

/**
 * Decide which display fields to update from the previous count and the new count.
 * An unknown previous count initializes both fields. Later changes update
 * the count first and the warning only when the threshold is crossed.
 *
 * @param threshold - First count that turns the warning light on.
 * @returns A pure step yielding the new count and zero, one or two ordered commands.
 * @throws A `RangeError` at construction if the threshold is not a positive safe integer.
 * @example
 * ```ts
 * const step = displayStep(2)
 * step(1, 2) // [2, [{ kind: 'count', value: 2 }, { kind: 'warning', value: true }]]
 * step(2, 2) // [2, []]
 * ```
 */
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

/**
 * Turn counts into ordered display commands, with fresh memory for each reader.
 * Share the count upstream so a late reader can initialize both fields.
 * Unsubscribing can interrupt a batch between commands.
 *
 * @param threshold - First count that turns the warning light on.
 * @returns An operator from station counts to count and warning commands.
 * @throws A `RangeError` at construction if the threshold is not a positive safe integer.
 * @example
 * ```ts
 * const commands$ = of(1, 2, 3).pipe(displayFor(2))
 * ```
 */
export const displayFor = (threshold: number) =>
  commandsFrom(displayStep(threshold))(() => undefined)
