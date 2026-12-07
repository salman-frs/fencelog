import type { LogRecord } from './binding.js'

export * from './binding.js'

declare module './binding.js' {
  interface Reader extends AsyncIterable<LogRecord> {}
}
