/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2026 QuestDB
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 ******************************************************************************/

package io.questdb.test.tools;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlException;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.log.LogLevel;
import io.questdb.log.LogWriter;
import io.questdb.log.LogWriterConfig;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.AsciiCharSequence;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.lifecycle.fakes.CapturingLog;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.ComparisonFailure;
import org.junit.Test;
import org.junit.function.ThrowingRunnable;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public final class TestUtilsTest extends AbstractCairoTest {

    @Test
    public void testAssertAsciiCompliance() {
        TestUtils.assertAsciiCompliance(null);
        TestUtils.assertAsciiCompliance(new Utf8String(new byte[]{'a'}, true));
        TestUtils.assertAsciiCompliance(new Utf8String(new byte[]{'a'}, false));

        Assert.assertThrows(
                AssertionError.class,
                () -> TestUtils.assertAsciiCompliance(new Utf8String(new byte[]{(byte) 0xc3, (byte) 0xa9}, true))
        );
    }

    @Test
    public void testAssertEqualsCharSequence() {
        TestUtils.assertEquals("abc", new StringBuilder("abc"));
        TestUtils.assertEquals("é水🚀", new StringBuilder("é水🚀"));
        TestUtils.assertEquals("", new StringBuilder());
        TestUtils.assertEquals((CharSequence) null, (CharSequence) null);

        Assert.assertThrows(AssertionError.class, () -> TestUtils.assertEquals("abc", new StringBuilder("aBc")));
        Assert.assertThrows(AssertionError.class, () -> TestUtils.assertEquals("é水🚀", new StringBuilder("é水🚁")));
        Assert.assertThrows(AssertionError.class, () -> TestUtils.assertEquals("abc", new StringBuilder("ab")));
        Assert.assertThrows(AssertionError.class, () -> TestUtils.assertEquals((CharSequence) null, new StringBuilder("abc")));
        Assert.assertThrows(AssertionError.class, () -> TestUtils.assertEquals("abc", (CharSequence) null));
        Assert.assertThrows(AssertionError.class, () -> TestUtils.assertEquals((CharSequence) null, new StringBuilder()));
        Assert.assertThrows(AssertionError.class, () -> TestUtils.assertEquals("", (CharSequence) null));
    }

    @Test
    public void testAssertEqualsOfCursorsChecksAsciiFlagOfVarchar() {
        final byte[] nonAscii = {(byte) 0xc3, (byte) 0xa9};
        final GenericRecordMetadata varchar = new GenericRecordMetadata();
        varchar.add(new TableColumnMetadata("v", ColumnType.VARCHAR));
        final GenericRecordMetadata string = new GenericRecordMetadata();
        string.add(new TableColumnMetadata("v", ColumnType.STRING));

        // equal bytes, flagged right on both sides
        TestUtils.assertEquals(varcharCursor(nonAscii, false), varchar, varcharCursor(nonAscii, false), varchar, false);
        // equal bytes, the expected side or the actual side flagged ASCII
        assertAsciiFlagRejected(varcharCursor(nonAscii, true), varchar, varcharCursor(nonAscii, false), varchar, false);
        assertAsciiFlagRejected(varcharCursor(nonAscii, false), varchar, varcharCursor(nonAscii, true), varchar, false);
        // against a STRING column, on either side
        assertAsciiFlagRejected(varcharCursor(nonAscii, true), varchar, stringCursor(), string, true);
        assertAsciiFlagRejected(stringCursor(), string, varcharCursor(nonAscii, true), varchar, true);
        TestUtils.assertEquals(varcharCursor(nonAscii, false), varchar, stringCursor(), string, true);
    }

    @Test
    public void testAssertEqualsExactOrderChecksAsciiFlagOfVarchar() {
        final byte[] nonAscii = {(byte) 0xc3, (byte) 0xa9};
        final GenericRecordMetadata varchar = new GenericRecordMetadata();
        varchar.add(new TableColumnMetadata("v", ColumnType.VARCHAR));
        final GenericRecordMetadata string = new GenericRecordMetadata();
        string.add(new TableColumnMetadata("v", ColumnType.STRING));

        TestUtils.assertEqualsExactOrder(varcharCursor(nonAscii, false), varchar, varcharCursor(nonAscii, false), varchar, false);
        // the expected side or the actual side flagged ASCII, against VARCHAR or STRING
        assertExactOrderAsciiFlagRejected(varcharCursor(nonAscii, true), varchar, varcharCursor(nonAscii, false), varchar, false);
        assertExactOrderAsciiFlagRejected(varcharCursor(nonAscii, false), varchar, varcharCursor(nonAscii, true), varchar, false);
        assertExactOrderAsciiFlagRejected(varcharCursor(nonAscii, true), varchar, stringCursor(), string, true);
        assertExactOrderAsciiFlagRejected(stringCursor(), string, varcharCursor(nonAscii, true), varchar, true);
    }

    @Test
    public void testAssertEqualsOfTimestampedCursorsChecksAsciiFlagOfVarchar() {
        final Utf8String nonAscii = new Utf8String(new byte[]{(byte) 0xc3, (byte) 0xa9}, false);
        final Utf8String nonAsciiFlaggedAscii = new Utf8String(new byte[]{(byte) 0xc3, (byte) 0xa9}, true);
        final Utf8String ascii = new Utf8String(new byte[]{'a'}, true);
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
        metadata.add(new TableColumnMetadata("v", ColumnType.VARCHAR));
        metadata.setTimestampIndex(0);

        // the comparison forgives another order of rows of one timestamp, not a wrong flag
        TestUtils.assertEquals(timestampedCursor(nonAscii), metadata, timestampedCursor(nonAscii), metadata, false);
        assertAsciiFlagRejected(timestampedCursor(nonAscii), metadata, timestampedCursor(nonAsciiFlaggedAscii), metadata, false);
        assertAsciiFlagRejected(timestampedCursor(nonAsciiFlaggedAscii), metadata, timestampedCursor(nonAscii), metadata, false);
        // two rows of one timestamp in another order: the comparison stashes them
        TestUtils.assertEquals(timestampedCursor(nonAscii, ascii), metadata, timestampedCursor(ascii, nonAscii), metadata, false);
        assertAsciiFlagRejected(timestampedCursor(nonAscii, ascii), metadata, timestampedCursor(ascii, nonAsciiFlaggedAscii), metadata, false);
        assertAsciiFlagRejected(timestampedCursor(nonAsciiFlaggedAscii, ascii), metadata, timestampedCursor(ascii, nonAscii), metadata, false);
    }

    @Test
    public void testAssertEventuallyRethrowsLastFailureWhenTimeIsUp() {
        // the first retry comes 10ms after the first attempt, well inside the 1s budget
        final int[] attempts = {0};
        final AssertionError error = Assert.assertThrows(
                AssertionError.class,
                () -> TestUtils.assertEventually(() -> {
                    throw new AssertionError("attempt " + ++attempts[0]);
                }, 1, Set.of(AssertionError.class))
        );
        Assert.assertTrue("attempts: " + attempts[0], attempts[0] > 1);
        Assert.assertEquals("attempt " + attempts[0], error.getMessage());
    }

    @Test
    public void testAssertEventuallyRethrowsUnlistedFailureAtOnce() {
        // an AssertionError retries only when the caller lists it
        final int[] attempts = {0};
        final AssertionError error = Assert.assertThrows(
                AssertionError.class,
                () -> TestUtils.assertEventually(() -> {
                    attempts[0]++;
                    throw new AssertionError("unlisted error");
                }, 5, Set.of(SqlException.class))
        );
        Assert.assertEquals("unlisted error", error.getMessage());
        Assert.assertEquals(1, attempts[0]);

        attempts[0] = 0;
        final IllegalStateException exception = Assert.assertThrows(
                IllegalStateException.class,
                () -> TestUtils.assertEventually(() -> {
                    attempts[0]++;
                    throw new IllegalStateException("unlisted exception");
                }, 5, Set.of(AssertionError.class, SqlException.class))
        );
        Assert.assertEquals("unlisted exception", exception.getMessage());
        Assert.assertEquals(1, attempts[0]);
    }

    @Test
    public void testAssertEventuallyRetriesListedTypes() throws Exception {
        // AssertionError is an Error, not an Exception, and a listed one retries all the same.
        // So does a subclass of a listed type: Assert.assertEquals() fails two strings with a
        // ComparisonFailure.
        final int[] attempts = {0};
        TestUtils.assertEventually(() -> {
            switch (++attempts[0]) {
                case 1 -> throw new AssertionError("not yet");
                case 2 -> throw new ComparisonFailure("not yet", "finished", "running");
                case 3 -> throw SqlException.$(0, "not yet");
                default -> {
                }
            }
        }, 5, Set.of(AssertionError.class, SqlException.class));
        Assert.assertEquals(4, attempts[0]);
    }

    @Test
    public void testAssertEventuallyWithTypesRetriesAssertionError() throws Exception {
        // the overload without a timeout retries AssertionError on top of the types the caller
        // lists, and leaves the caller's set as it was
        final Set<Class<?>> types = new HashSet<>(Set.of(SqlException.class));
        final int[] attempts = {0};
        TestUtils.assertEventually(() -> {
            switch (++attempts[0]) {
                case 1 -> throw new AssertionError("not yet");
                case 2 -> throw SqlException.$(0, "not yet");
                default -> {
                }
            }
        }, types);
        Assert.assertEquals(3, attempts[0]);
        Assert.assertEquals(Set.of(SqlException.class), types);

        // so a set the caller cannot modify works as well
        attempts[0] = 0;
        TestUtils.assertEventually(() -> {
            if (++attempts[0] == 1) {
                throw new AssertionError("not yet");
            }
        }, Set.of(SqlException.class));
        Assert.assertEquals(2, attempts[0]);
    }

    @Test
    public void testAssertPtrCompliance() throws Exception {
        assertMemoryLeak(() -> {
            TestUtils.assertPtrCompliance(null);
            // on-heap: ptr() is -1, nothing to check
            TestUtils.assertPtrCompliance(new Utf8String("abc"));

            final int size = 4;
            // one spare byte in front, so a sequence can point one byte before its content
            final long mem = Unsafe.malloc(size + 1, MemoryTag.NATIVE_DEFAULT);
            try {
                for (int i = 0; i <= size; i++) {
                    Unsafe.putByte(mem + i, (byte) ('a' + i));
                }
                final long lo = mem + 1;
                TestUtils.assertPtrCompliance(new DirectUtf8String().of(lo, lo + size));
                // empty: no byte to check, whatever the address
                TestUtils.assertPtrCompliance(new FixedPtrUtf8Sequence(0, lo, 0));

                // the bug class: ptr() lands before the content, e.g. on a header
                AssertionError e = Assert.assertThrows(
                        AssertionError.class,
                        () -> TestUtils.assertPtrCompliance(new FixedPtrUtf8Sequence(mem, lo, size))
                );
                TestUtils.assertContains(e.getMessage(), "ptr() does not address the bytes of the sequence");
                TestUtils.assertContains(e.getMessage(), "index=0, size=4");

                // the content matches up to the last byte only
                Unsafe.putByte(mem, (byte) 'b');
                Unsafe.putByte(mem + 1, (byte) 'b');
                Unsafe.putByte(mem + 2, (byte) 'b');
                Unsafe.putByte(mem + 3, (byte) 'b');
                e = Assert.assertThrows(
                        AssertionError.class,
                        () -> TestUtils.assertPtrCompliance(new FixedPtrUtf8Sequence(mem, lo, size))
                );
                TestUtils.assertContains(e.getMessage(), "index=3, size=4");

                // a coloured or zero pointer is not an address, the check must not dereference it
                e = Assert.assertThrows(
                        AssertionError.class,
                        () -> TestUtils.assertPtrCompliance(new FixedPtrUtf8Sequence(lo | Long.MIN_VALUE, lo, size))
                );
                TestUtils.assertContains(e.getMessage(), "ptr() is not an address");
                e = Assert.assertThrows(
                        AssertionError.class,
                        () -> TestUtils.assertPtrCompliance(new FixedPtrUtf8Sequence(0, lo, size))
                );
                TestUtils.assertContains(e.getMessage(), "ptr=0, size=4");
            } finally {
                Unsafe.free(mem, size + 1, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testAssertReverseLinesEqual() {
        Assert.assertThrows(AssertionError.class, () -> {
            TestUtils.assertReverseLinesEqual(null, "123\n456\n789\n", "123\n456\n789\n");
            TestUtils.assertReverseLinesEqual(null, "1234\n56\n789\n", "789\n456\n123\n");
        });
        TestUtils.assertReverseLinesEqual(null, "123\n456\n789\n", "789\n456\n123\n");
        TestUtils.assertReverseLinesEqual(null, "1234\n56\n789\n", "789\n56\n1234\n");
        TestUtils.assertReverseLinesEqual(null, "1234\n", "1234\n");
    }

    @Test
    public void testAssertSqlCursorsKeepsAssertionWhenLoggingFails() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE expected (v INT)");
            execute("INSERT INTO expected VALUES (1)");
            execute("CREATE TABLE actual (v INT)");
            execute("INSERT INTO actual VALUES (2)");
            assertLoggingFailureSuppressed(() -> TestUtils.assertSqlCursors(engine, sqlExecutionContext, "expected", "actual", new CapturingLog()));
            assertLoggingFailureSuppressed(() -> TestUtils.assertSqlCursors(node1, nodes, "expected", "actual", new CapturingLog(), false));
        });
    }

    @Test
    public void testAssertSqlCursorsLogsNonAsciiText() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE expected (\"é水🚀\" SYMBOL, s STRING, v VARCHAR)");
            execute("INSERT INTO expected VALUES ('é水🚀', 'Ê»é', 'ʻ🚀')");
            execute("CREATE TABLE actual (\"é水🚀\" SYMBOL, s STRING, v VARCHAR)");
            execute("INSERT INTO actual VALUES ('x', 'Ê»é', 'ʻ🚀')");
            final StringSink logged = captureLog(log -> {
                final ComparisonFailure failure = Assert.assertThrows(
                        ComparisonFailure.class,
                        () -> TestUtils.assertSqlCursors(engine, sqlExecutionContext, "expected", "actual", log)
                );
                Assert.assertEquals(
                        "Row 1 column é水🚀[SYMBOL] expected:<[é水🚀]\tÊ»é\tʻ🚀> but was:<[x]\tÊ»é\tʻ🚀>",
                        failure.getMessage()
                );
                Assert.assertEquals(0, failure.getSuppressed().length);
            });
            TestUtils.assertContains(logged, "expected:<é水🚀\ts\tv");
            TestUtils.assertContains(logged, "é水🚀\tÊ»é\tʻ🚀");
            TestUtils.assertContains(logged, "but was:<é水🚀\ts\tv");
            TestUtils.assertContains(logged, "x\tÊ»é\tʻ🚀");
        });
    }

    @Test
    public void testCursorPrinterLogsNonAsciiHeader() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (\"é水🚀\" SYMBOL, s STRING, v VARCHAR)");
            execute("INSERT INTO t VALUES ('é水🚀', 'Ê»é', 'ʻ🚀')");
            final StringSink logged = captureLog(log -> {
                try (
                        RecordCursorFactory factory = select("t");
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    CursorPrinter.println(cursor, factory.getMetadata(), true, log);
                }
            });
            TestUtils.assertEquals("é水🚀\ts\tv" + Misc.EOL + "é水🚀\tÊ»é\tʻ🚀" + Misc.EOL, logged);
        });
    }

    @Test
    public void testGenerateRandomCountsTheRndsItSeedsForEachNest() {
        // generateRandom(Log) counts the Rnds it seeds from the clock or from -Dfuzz.s0 and
        // -Dfuzz.s1 for the nest of the class that calls it: a lambda or a class nested in this
        // one counts for this one, and a Rnd that TestUtils seeds for its own use counts for
        // TestUtils. A Rnd of the caller's seeds replays as it is and does not count, nor does a
        // Rnd an invalid override keeps from being made.
        final long count = TestUtils.getGeneratedRandomCount(TestUtilsTest.class);
        final long testUtilsCount = TestUtils.getGeneratedRandomCount(TestUtils.class);
        TestUtils.generateRandom(null);
        Assert.assertEquals(count + 1, TestUtils.getGeneratedRandomCount(TestUtilsTest.class));
        final Runnable seedInLambda = () -> TestUtils.generateRandom(null);
        seedInLambda.run();
        Assert.assertEquals(count + 2, TestUtils.getGeneratedRandomCount(TestUtilsTest.class));
        class Nested {
            void seed() {
                TestUtils.generateRandom(null);
            }
        }
        new Nested().seed();
        Assert.assertEquals(count + 3, TestUtils.getGeneratedRandomCount(TestUtilsTest.class));
        Assert.assertEquals(count + 3, TestUtils.getGeneratedRandomCount(Nested.class));

        TestUtils.isWal();
        Assert.assertEquals(testUtilsCount + 1, TestUtils.getGeneratedRandomCount(TestUtils.class));
        Assert.assertEquals(count + 3, TestUtils.getGeneratedRandomCount(TestUtilsTest.class));

        TestUtils.generateRandom(null, 42, 4_242);
        Assert.assertEquals(count + 3, TestUtils.getGeneratedRandomCount(TestUtilsTest.class));

        final String s0 = System.getProperty("fuzz.s0");
        System.setProperty("fuzz.s0", "not a seed");
        try {
            final IllegalArgumentException e = Assert.assertThrows(
                    IllegalArgumentException.class,
                    () -> TestUtils.generateRandom(null)
            );
            Assert.assertEquals("invalid seed override [fuzz.s0=not a seed]", e.getMessage());
        } finally {
            if (s0 != null) {
                System.setProperty("fuzz.s0", s0);
            } else {
                System.clearProperty("fuzz.s0");
            }
        }
        Assert.assertEquals(count + 3, TestUtils.getGeneratedRandomCount(TestUtilsTest.class));

        TestUtils.generateRandom(null);
        Assert.assertEquals(count + 4, TestUtils.getGeneratedRandomCount(TestUtilsTest.class));
    }

    @Test
    public void testGenerateRandomMixesClockReadings() {
        // Without its override, a seed of generateRandom() is a clock reading mixed by mixSeed(): s0 reads
        // System.nanoTime(), s1 System.currentTimeMillis(). The override of the other seed holds it at 1. Each step
        // of Rnd maps its state one to one, so the same state after the warm-up means the same seeds.
        final Rnd expected = new Rnd();
        withSeedOverrides(null, "1", () -> {
            final long nanosBefore = System.nanoTime();
            final Rnd actual = TestUtils.generateRandom(null);
            final long nanosAfter = System.nanoTime();
            for (long nanos = nanosBefore; nanos <= nanosAfter; nanos++) {
                warmUp(expected, TestUtils.mixSeed(nanos), 1);
                if (expected.getSeed0() == actual.getSeed0() && expected.getSeed1() == actual.getSeed1()) {
                    return;
                }
            }
            Assert.fail("s0 is not a mixed System.nanoTime() reading");
        });
        withSeedOverrides("1", null, () -> {
            final long millisBefore = System.currentTimeMillis();
            final Rnd actual = TestUtils.generateRandom(null);
            final long millisAfter = System.currentTimeMillis();
            for (long millis = millisBefore; millis <= millisAfter; millis++) {
                warmUp(expected, 1, TestUtils.mixSeed(millis));
                if (expected.getSeed0() == actual.getSeed0() && expected.getSeed1() == actual.getSeed1()) {
                    return;
                }
            }
            Assert.fail("s1 is not a mixed System.currentTimeMillis() reading");
        });
    }

    @Test
    public void testGenerateRandomUsesSeedOverridesAsTheyAre() {
        // -Dfuzz.s0 and -Dfuzz.s1 set to the seeds that generateRandom() printed reproduce the run, so
        // generateRandom() does not mix them; mixed seeds use all 64 bits, the sign bit too
        withSeedOverrides("-9223372036854775808", "9223372036854775807", () -> {
            final Rnd expected = TestUtils.generateRandom(null, Long.MIN_VALUE, Long.MAX_VALUE);
            final Rnd actual = TestUtils.generateRandom(null);
            Assert.assertEquals(expected.getSeed0(), actual.getSeed0());
            Assert.assertEquals(expected.getSeed1(), actual.getSeed1());
        });
    }

    @Test
    public void testJoinThreadsInterruptsTimedOutWorker() throws Exception {
        final CountDownLatch started = new CountDownLatch(1);
        final AtomicBoolean interrupted = new AtomicBoolean();
        final Thread worker = new Thread(() -> {
            started.countDown();
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException e) {
                interrupted.set(true);
                Thread.currentThread().interrupt();
            }
        }, "timed-out-test-worker");
        worker.setDaemon(true);
        worker.start();
        Assert.assertTrue(started.await(5, TimeUnit.SECONDS));

        final AssertionError error = Assert.assertThrows(
                AssertionError.class,
                () -> TestUtils.joinThreads(50, worker)
        );
        Assert.assertTrue(error.getMessage().contains("did not finish within"));
        Assert.assertTrue(interrupted.get());
        Assert.assertFalse(worker.isAlive());
    }

    @Test
    public void testMixSeedDecorrelatesCloseReadings() {
        // Tests that start close together read close clock values. Rnd carries the bits of its seeds into the high
        // bits of its values slowly: seeded with the raw readings below, about 4 in 5 of the Rnds choose true first,
        // so most of the tests would make the same random choice. Mixed, the readings make independent choices.
        assertFairFirstChoices(1_000, 0); // calls 1 microsecond apart, in one millisecond
        assertFairFirstChoices(37_000_000, 37); // tests 37 milliseconds apart
    }

    @Test
    public void testMixSeedIsSplitMix64() {
        // mixSeed(x) is the first value of SplitMix64 seeded with x, which java.util.SplittableRandom implements
        final long[] values = {
                0,
                1,
                -1,
                Long.MIN_VALUE,
                Long.MIN_VALUE + 1,
                Long.MAX_VALUE,
                Long.MAX_VALUE - 1,
                // a System.nanoTime() reading
                8_057_884_243_203_250L,
                // a System.currentTimeMillis() reading
                1_795_817_470_513L
        };
        for (long value : values) {
            Assert.assertEquals("value: " + value, new SplittableRandom(value).nextLong(), TestUtils.mixSeed(value));
        }
        // the first values of the reference SplitMix64 seeded with 0
        Assert.assertEquals(0xe220a8397b1dcdafL, TestUtils.mixSeed(0));
        Assert.assertEquals(0x6e789e6aa1b965f4L, TestUtils.mixSeed(0x9e3779b97f4a7c15L));
        Assert.assertEquals(0x06c45d188009454fL, TestUtils.mixSeed(2 * 0x9e3779b97f4a7c15L));
    }

    @Test
    public void testOrderTolerantRecordComparison() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x (x long, ts timestamp) timestamp(ts) partition by day");
            execute("create table y (x long, ts timestamp) timestamp(ts) partition by day");

            execute("insert into x values (1, '2022-02-24T00:00:01.000000Z')");
            execute("insert into x values (2, '2022-02-24T00:00:01.000000Z')");
            execute("insert into x values (3, '2022-02-24T00:00:02.000000Z')");

            execute("insert into y values (2, '2022-02-24T00:00:01.000000Z')");
            execute("insert into y values (1, '2022-02-24T00:00:01.000000Z')");
            execute("insert into y values (3, '2022-02-24T00:00:02.000000Z')");

            HashMap<String, Integer> mapX = new HashMap<>();
            HashMap<String, Integer> mapY = new HashMap<>();

            addAllRecordsToMap("x", mapX);
            addAllRecordsToMap("y", mapY);

            Assert.assertEquals(mapX, mapY);

            execute("insert into y values (2, '2022-02-24T00:00:01.000000Z')");

            // now the maps should be different since we've added an extra record

            mapY.clear();
            addAllRecordsToMap("y", mapY);

            Assert.assertNotEquals(mapX, mapY);
        });
    }

    @Test
    public void testWorkerPoolModeSeededSelectionIsStable() {
        final Rnd expected = new Rnd(123, 456);
        final Rnd actual = new Rnd(123, 456);
        for (int i = 0; i < 100; i++) {
            Assert.assertSame(
                    expected.nextBoolean() ? WorkerPoolMode.FIBER_HOST : WorkerPoolMode.LEGACY,
                    TestUtils.getWorkerPoolMode(actual)
            );
        }
    }

    @Test
    public void testWorkerPoolModeSelectsBothModes() {
        final Rnd rnd = new Rnd(123, 456);
        boolean hasFiberHost = false;
        boolean hasLegacy = false;
        for (int i = 0; i < 100 && !(hasFiberHost && hasLegacy); i++) {
            switch (TestUtils.getWorkerPoolMode(rnd)) {
                case FIBER_HOST -> hasFiberHost = true;
                case LEGACY -> hasLegacy = true;
            }
        }
        Assert.assertTrue(hasFiberHost);
        Assert.assertTrue(hasLegacy);
    }

    @Test
    public void testRunConcurrentlyRethrowsWorkerFailure() {
        final AssertionError error = Assert.assertThrows(
                AssertionError.class,
                () -> TestUtils.runConcurrently(2, worker -> {
                    if (worker == 1) {
                        throw new IllegalStateException("worker failure");
                    }
                })
        );
        Assert.assertTrue(error.getCause() instanceof IllegalStateException);
        Assert.assertEquals("worker failure", error.getCause().getMessage());
    }

    private static void assertAsciiFlagRejected(
            RecordCursor expected,
            RecordMetadata expectedMetadata,
            RecordCursor actual,
            RecordMetadata actualMetadata,
            boolean genericStringMatch
    ) {
        try {
            TestUtils.assertEquals(expected, expectedMetadata, actual, actualMetadata, genericStringMatch);
        } catch (AssertionError e) {
            TestUtils.assertContains(e.getMessage(), "ascii flag set to 'true' for non-ASCII value 'é'");
            return;
        }
        Assert.fail("a non-ASCII value flagged ASCII must fail the comparison");
    }

    private static void assertExactOrderAsciiFlagRejected(
            RecordCursor expected,
            RecordMetadata expectedMetadata,
            RecordCursor actual,
            RecordMetadata actualMetadata,
            boolean genericStringMatch
    ) {
        try {
            TestUtils.assertEqualsExactOrder(expected, expectedMetadata, actual, actualMetadata, genericStringMatch);
        } catch (AssertionError e) {
            TestUtils.assertContains(e.getMessage(), "ascii flag set to 'true' for non-ASCII value 'é'");
            return;
        }
        Assert.fail("a non-ASCII value flagged ASCII must fail the comparison");
    }

    private static void assertLoggingFailureSuppressed(ThrowingRunnable assertion) {
        final ComparisonFailure failure = Assert.assertThrows(ComparisonFailure.class, assertion);
        Assert.assertEquals("Row 1 column v[INT] expected:<[1]> but was:<[2]>", failure.getMessage());
        Assert.assertEquals(1, failure.getSuppressed().length);
        Assert.assertEquals(UnsupportedOperationException.class, failure.getSuppressed()[0].getClass());
    }

    private static StringSink captureLog(LogConsumer code) throws Exception {
        final StringSink logged = new StringSink();
        try (LogFactory factory = new LogFactory()) {
            factory.add(new LogWriterConfig(LogLevel.ALL, (ring, sequence, level) -> new LogWriter() {
                @Override
                public void bindProperties(LogFactory factory) {
                }

                @Override
                public boolean run(@NotNull WorkerContext workerContext) {
                    return sequence.consumeAll(ring, record -> logged.put(record.toString()));
                }
            }));
            factory.bind();
            code.accept(factory.create("cursors"));
            factory.flushJobs();
        }
        return logged;
    }

    // one row of the STRING "é"
    private static RecordCursor stringCursor() {
        return new SingleRowCursor(new Record() {
            @Override
            public CharSequence getStrA(int col) {
                return "é";
            }
        });
    }

    // rows of the timestamp 1 and the VARCHAR values, one row per value
    private static RecordCursor timestampedCursor(Utf8String... values) {
        return new TimestampedRowsCursor(values);
    }

    // one row of a VARCHAR of the bytes, flagged as told
    private static RecordCursor varcharCursor(byte[] bytes, boolean isAscii) {
        final Utf8String value = new Utf8String(bytes, isAscii);
        return new SingleRowCursor(new Record() {
            @Override
            public Utf8Sequence getVarcharA(int col) {
                return value;
            }
        });
    }

    private static void addAllRecordsToMap(String query, Map<String, Integer> map) throws SqlException {
        try (
                RecordCursorFactory factory = select(query);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            TestUtils.addAllRecordsToMap(sink, cursor, factory.getMetadata(), map);
        }
    }

    // Asserts that Rnds seeded and warmed up as generateRandom() does it, with 1000 mixed readings of each clock a step
    // apart, choose true first about half the time: a fair coin makes 500 +/- 47 (3 standard deviations) true
    // choices of 1000.
    private static void assertFairFirstChoices(long nanosStep, long millisStep) {
        final long nanos = 8_057_884_243_203_250L;
        final long millis = 1_795_817_470_513L;
        final Rnd rnd = new Rnd();
        int trueCount = 0;
        for (int i = 0; i < 1_000; i++) {
            warmUp(rnd, TestUtils.mixSeed(nanos + i * nanosStep), TestUtils.mixSeed(millis + i * millisStep));
            if (rnd.nextBoolean()) {
                trueCount++;
            }
        }
        Assert.assertTrue("true choices: " + trueCount, trueCount >= 453 && trueCount <= 547);
    }

    private static void setSystemProperty(String name, String value) {
        if (value != null) {
            System.setProperty(name, value);
        } else {
            System.clearProperty(name);
        }
    }

    // seeds rnd and draws the values that generateRandom() draws before it returns its Rnd
    private static void warmUp(Rnd rnd, long s0, long s1) {
        rnd.reset(s0, s1);
        rnd.nextBoolean();
        rnd.nextBoolean();
    }

    // runs code with -Dfuzz.s0 and -Dfuzz.s1 set to s0 and s1, or cleared where null
    private static void withSeedOverrides(String s0, String s1, Runnable code) {
        final String oldS0 = System.getProperty("fuzz.s0");
        final String oldS1 = System.getProperty("fuzz.s1");
        try {
            setSystemProperty("fuzz.s0", s0);
            setSystemProperty("fuzz.s1", s1);
            code.run();
        } finally {
            setSystemProperty("fuzz.s0", oldS0);
            setSystemProperty("fuzz.s1", oldS1);
        }
    }

    // Reads its bytes from lo but reports ptr as its address, to model a sequence that breaks the ptr() contract.
    private static final class FixedPtrUtf8Sequence implements Utf8Sequence {
        private final AsciiCharSequence asciiCharSequence = new AsciiCharSequence();
        private final long lo;
        private final long ptr;
        private final int size;

        private FixedPtrUtf8Sequence(long ptr, long lo, int size) {
            this.ptr = ptr;
            this.lo = lo;
            this.size = size;
        }

        @Override
        public @NotNull CharSequence asAsciiCharSequence() {
            return asciiCharSequence.of(this);
        }

        @Override
        public byte byteAt(int index) {
            return Unsafe.getByte(lo + index);
        }

        @Override
        public long ptr() {
            return ptr;
        }

        @Override
        public int size() {
            return size;
        }
    }

    @FunctionalInterface
    private interface LogConsumer {
        void accept(Log log) throws Exception;
    }

    private static class SingleRowCursor implements RecordCursor {
        private final Record record;
        private boolean hasNext = true;

        private SingleRowCursor(Record record) {
            this.record = record;
        }

        @Override
        public void close() {
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public Record getRecordB() {
            return record;
        }

        @Override
        public boolean hasNext() {
            final boolean result = hasNext;
            hasNext = false;
            return result;
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public void recordAt(Record record, long atRowId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long size() {
            return 1;
        }

        @Override
        public void toTop() {
            hasNext = true;
        }
    }

    private static class TimestampedRowsCursor implements RecordCursor {
        private final Utf8String[] values;
        private int row = -1;
        private final Record record = new Record() {
            @Override
            public long getTimestamp(int col) {
                return 1;
            }

            @Override
            public Utf8Sequence getVarcharA(int col) {
                return values[row];
            }
        };

        private TimestampedRowsCursor(Utf8String[] values) {
            this.values = values;
        }

        @Override
        public void close() {
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public Record getRecordB() {
            return record;
        }

        @Override
        public boolean hasNext() {
            return ++row < values.length;
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public void recordAt(Record record, long atRowId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long size() {
            return values.length;
        }

        @Override
        public void toTop() {
            row = -1;
        }
    }
}
