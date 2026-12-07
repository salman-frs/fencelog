import assert from 'node:assert/strict'
import { beforeEach, test } from 'node:test'

import { Log, MAX_RECORD_LEN, Store, type LogRecord, type Reader } from '../index.js'

let log: Log
beforeEach(() => {
  log = new Log(new Store('memory://'), 'orders', { lingerMs: 0 })
})

async function first(reader: Reader): Promise<LogRecord> {
  for await (const record of reader) {
    return record
  }
  assert.fail('the reader ended without a record')
}

test('reads what was appended', async () => {
  const writer = await log.writer()
  const offset = await writer.append(Buffer.from('first order'))

  const record = await first(log.readFrom(offset))

  assert.equal(record.offset, 0)
  assert.equal(record.data.toString(), 'first order')
})

test('concurrent appends get consecutive offsets', async () => {
  const writer = await log.writer()

  const offsets = await Promise.all(
    Array.from({ length: 100 }, (_, i) => writer.append(Buffer.from(`order ${i}`))),
  )

  assert.deepEqual(offsets.toSorted((a, b) => a - b), [...Array(100).keys()])
})

test('a new writer fences the previous one', async () => {
  const previous = await log.writer()
  await previous.append(Buffer.from('first order'))

  const writer = await log.writer()

  assert.ok(writer.epoch > previous.epoch)
  assert.equal(writer.startOffset, 1)
  await assert.rejects(previous.append(Buffer.from('second order')), { code: 'Fenced' })
})

test('reading trimmed records tells where the log starts', async () => {
  const writer = await log.writer()
  for (let i = 0; i < 3; i++) {
    await writer.append(Buffer.from(`order ${i}`))
  }
  await writer.trimBefore(2)

  await assert.rejects(first(log.readFrom(0)), { code: 'Trimmed', trimBefore: 2 })
})

test('oversized records are rejected', async () => {
  const writer = await log.writer()

  await assert.rejects(writer.append(new Uint8Array(MAX_RECORD_LEN + 1)), { code: 'InvalidArg' })
})

test('sweep reports what it deleted', async () => {
  const writer = await log.writer()
  await writer.append(Buffer.from('first order'))

  assert.deepEqual(await log.sweep(), { segments: 0, chunks: 0 })
})

test('invalid configuration is rejected', () => {
  assert.throws(() => new Store('not a url'), { code: 'InvalidArg' })
  assert.throws(() => new Log(new Store('memory://'), 'orders', { lingerMs: -1 }), {
    code: 'InvalidArg',
  })
  assert.throws(() => log.readFrom(-1), { code: 'InvalidArg' })
})
