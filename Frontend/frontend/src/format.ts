const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB', 'PiB']

export function bytes(value: number) {
  let index = 0
  while (value >= 1024 && index < units.length - 1) {
    value /= 1024
    index++
  }
  return value.toFixed(index === 0 ? 0 : 1) + ' ' + units[index]
}

export function remaining(seconds: number) {
  if (seconds < 60) return Math.ceil(seconds) + 's'
  const minutes = Math.ceil(seconds / 60)
  if (minutes < 60) return minutes + 'm'
  return Math.floor(minutes / 60) + 'h ' + (minutes % 60) + 'm'
}
