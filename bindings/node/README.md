# Fencelog for Node.js

Fencelog is an append-only log that lives in your object storage bucket. One writer appends at a time and any number of readers follow it. Once a writer has been replaced, it can never commit again. This package runs the [Rust library](https://github.com/salman-frs/fencelog) as a native addon, with TypeScript types included.

```sh
npm install fencelog
```

```ts
import { Log, Store } from 'fencelog'

const store = new Store('memory://') // or 's3://bucket/prefix', 'gs://bucket', 'az://container'
const log = new Log(store, 'orders')

const writer = await log.writer() // takes over the log from any previous writer
const offset = await writer.append(Buffer.from('first order')) // resolves once the record is stored

for await (const record of log.readFrom(offset)) { // keeps waiting for new records at the end
  console.log(record.data.toString()) // 'first order'
  break
}
```

A store reads its configuration from the `AWS_*`, `GOOGLE_*` and `AZURE_*` environment variables, and the options you pass override them:

```ts
const store = new Store('s3://my-bucket/logs', { aws_region: 'eu-west-1' })
```

Logs that share a store share its connections, so open one store and many logs on it. Appends that run concurrently, for example with `Promise.all`, are committed together in one PUT. Offsets are numbers.

Errors carry a `code`. `Fenced` means that a newer writer has claimed the log. `Unavailable` means that the store kept failing. A reader throws `Trimmed` when its records are gone, and the error's `trimBefore` is the first offset still in the log. The other codes are `Corrupt`, `Contended` and `InvalidArg`.

```ts
try {
  await writer.append(Buffer.from('second order'))
} catch (error) {
  if ((error as { code?: string }).code === 'Fenced') process.exit(1)
  throw error
}
```

The package needs Node.js 22.12 or later, on macOS or Linux with glibc. The [main README](https://github.com/salman-frs/fencelog#readme) explains the guarantees, costs and store permissions, which are the same as in Rust.
