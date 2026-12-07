import { Reader } from './binding.js'

Reader.prototype[Symbol.asyncIterator] = function () {
  return this
}

export * from './binding.js'
