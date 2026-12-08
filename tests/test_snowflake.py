import unittest
from unittest.mock import patch
from itertools import repeat
import snowflake.snowflake as library

import app.core.snowflake as snowflake

class FakeClock:
    def __init__(self):
        self.now = 0.0
        self.wall_adjustment = 0.0

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds

    def wall_time(self):
        return 1000.0 + self.now + self.wall_adjustment

class SnowflakeTests(unittest.TestCase):
    def test_retries_after_none(self):
        with (
            patch.object(snowflake, "_generator", iter([None, 123])),
            patch.object(snowflake, "monotonic", return_value=100.0),
            patch.object(snowflake, "sleep") as fake_sleep,
        ):
            result = snowflake.next_snowflake_id()

        self.assertEqual(result, 123)  # 请填写期望结果
        fake_sleep.assert_called_once()
        self.assertFalse(snowflake._lock.locked())

    def test_times_out_after_repeated_none(self):
        clock = FakeClock()

        with (
            patch.object(snowflake, "_generator", repeat(None)),
            patch.object(snowflake, "monotonic", side_effect=clock.monotonic),
            patch.object(snowflake, "sleep", side_effect=clock.sleep),
        ):
            with self.assertRaises(TimeoutError):  # 填写预期的异常类型
                snowflake.next_snowflake_id()

        self.assertGreaterEqual(clock.now, snowflake._WAIT_TIMEOUT_SECONDS)
        self.assertFalse(snowflake._lock.locked())

    def test_recovers_after_sequence_exhaustion(self):
        clock = FakeClock()

        with patch.object(library, "time", side_effect=clock.wall_time):
            generator = library.SnowflakeGenerator(
                1, seq=library.MAX_SEQ - 1, epoch=0,
            )

            previous = next(generator)
            self.assertIsNone(next(generator))

            with (
                patch.object(snowflake, "_generator", generator),
                patch.object(snowflake, "monotonic", side_effect=clock.monotonic),
                patch.object(snowflake, "sleep", side_effect=clock.sleep),
            ):
                result = snowflake.next_snowflake_id()

        decoded = library.Snowflake.parse(result, epoch=0)

        self.assertGreater(result, previous)
        self.assertEqual(decoded.seq, 0)  # 填写新毫秒的序列起点
        self.assertGreaterEqual(clock.now, 0.001)
        self.assertFalse(snowflake._lock.locked())

    def test_recovers_after_short_clock_rollback(self):
        clock = FakeClock()

        with patch.object(library, "time", side_effect=clock.wall_time):
            generator = library.SnowflakeGenerator(1, epoch=0)
            previous = next(generator)

            clock.wall_adjustment = -0.003  # 填写：回拨3ms对应多少秒
            self.assertIsNone(next(generator))

            with (
                patch.object(snowflake, "_generator", generator),
                patch.object(snowflake, "monotonic", side_effect=clock.monotonic),
                patch.object(snowflake, "sleep", side_effect=clock.sleep),
            ):
                result = snowflake.next_snowflake_id()

        self.assertGreater(result, previous)
        self.assertGreaterEqual(clock.now, 0.003)
        self.assertFalse(snowflake._lock.locked())

    def test_times_out_after_long_clock_rollback(self):
        clock = FakeClock()

        with patch.object(library, "time", side_effect=clock.wall_time):
            generator = library.SnowflakeGenerator(1, epoch=0)
            previous = next(generator)

            clock.wall_adjustment = -0.100  # 填写：回拨100ms对应多少秒
            self.assertIsNone(next(generator))

            with (
                patch.object(snowflake, "_generator", generator),
                patch.object(snowflake, "monotonic", side_effect=clock.monotonic),
                patch.object(snowflake, "sleep", side_effect=clock.sleep),
            ):
                with self.assertRaises(TimeoutError):  # 填写预期的异常类型
                    snowflake.next_snowflake_id()

        self.assertGreaterEqual(clock.now, snowflake._WAIT_TIMEOUT_SECONDS)
        self.assertFalse(snowflake._lock.locked())
