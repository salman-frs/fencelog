# Fencelog for Python

Fencelog is an append-only log that lives in your object storage bucket. One writer appends at a time and any number of readers follow it. Once a writer has been replaced, it can never commit again. This package runs the [Rust library](https://github.com/salman-frs/fencelog) on asyncio.

```sh
pip install fencelog
```

```python
import asyncio

import fencelog


async def main() -> None:
    store = fencelog.Store("memory://")  # or "s3://bucket/prefix", "gs://bucket", "az://container"
    log = fencelog.Log(store, "orders")

    writer = await log.writer()  # takes over the log from any previous writer
    offset = await writer.append(b"first order")  # returns once the record is stored

    async for record in log.read_from(offset):  # keeps waiting for new records at the end
        assert record.data == b"first order"
        break


asyncio.run(main())
```

A store reads its configuration from the `AWS_*`, `GOOGLE_*` and `AZURE_*` environment variables, and the options you pass override them:

```python
store = fencelog.Store("s3://my-bucket/logs", {"aws_region": "eu-west-1"})
```

Logs that share a store share its connections, so open one store and many logs on it. Appends that run concurrently, for example with `asyncio.gather`, are committed together in one PUT.

Errors are subclasses of `fencelog.FencelogError`. `FencedError` means that a newer writer has claimed the log. `UnavailableError` means that the store kept failing. A reader raises `TrimmedError` when its records are gone, and the error's `trim_before` is the first offset still in the log.

The [main README](https://github.com/salman-frs/fencelog#readme) explains the guarantees, costs and store permissions, which are the same as in Rust.
