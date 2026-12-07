import asyncio
import unittest

import fencelog


async def first(reader: fencelog.Reader) -> fencelog.Record:
    async for record in reader:
        return record
    raise AssertionError("the reader ended without a record")


class LogTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.log = fencelog.Log(fencelog.Store("memory://"), "orders", linger=0)

    async def test_reads_what_was_appended(self) -> None:
        writer = await self.log.writer()
        offset = await writer.append(b"first order")

        record = await first(self.log.read_from(offset))

        self.assertEqual((record.offset, record.data), (0, b"first order"))

    async def test_concurrent_appends_get_consecutive_offsets(self) -> None:
        writer = await self.log.writer()

        offsets = await asyncio.gather(*(writer.append(b"order %d" % i) for i in range(100)))

        self.assertEqual(sorted(offsets), list(range(100)))

    async def test_a_new_writer_fences_the_previous_one(self) -> None:
        previous = await self.log.writer()
        await previous.append(b"first order")

        writer = await self.log.writer()

        self.assertGreater(writer.epoch, previous.epoch)
        self.assertEqual(writer.start_offset, 1)
        with self.assertRaises(fencelog.FencedError):
            await previous.append(b"second order")

    async def test_reading_trimmed_records_tells_where_the_log_starts(self) -> None:
        writer = await self.log.writer()
        for i in range(3):
            await writer.append(b"order %d" % i)
        await writer.trim_before(2)

        with self.assertRaises(fencelog.TrimmedError) as raised:
            await first(self.log.read_from(0))

        self.assertEqual(raised.exception.trim_before, 2)
        self.assertIsInstance(raised.exception, fencelog.FencelogError)

    async def test_oversized_records_are_rejected(self) -> None:
        writer = await self.log.writer()

        with self.assertRaises(ValueError):
            await writer.append(bytes(fencelog.MAX_RECORD_LEN + 1))

    async def test_sweep_reports_what_it_deleted(self) -> None:
        writer = await self.log.writer()
        await writer.append(b"first order")

        swept = await self.log.sweep()

        self.assertEqual((swept.segments, swept.chunks), (0, 0))

    def test_invalid_configuration_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            fencelog.Store("not a url")
        with self.assertRaises(ValueError):
            fencelog.Log(fencelog.Store("memory://"), "orders", linger=-1)


if __name__ == "__main__":
    unittest.main()
