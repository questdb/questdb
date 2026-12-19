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

package io.questdb.test.griffin.engine.groupby;

import io.questdb.cairo.TimestampDriver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.groupby.TimestampSampler;
import io.questdb.griffin.engine.groupby.TimestampSamplerFactory;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.CommonUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.TestTimestampType;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;

@RunWith(Parameterized.class)
public class TimestampSamplerFactoryTest {
    private final TestTimestampType timestampType;

    public TimestampSamplerFactoryTest(TestTimestampType timestampType) {
        this.timestampType = timestampType;
    }

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> testParams() {
        return Arrays.asList(new Object[][]{
                {TestTimestampType.MICRO}, {TestTimestampType.NANO}
        });
    }

    @Test
    public void testBucketBeyondLong() throws SqlException {
        final TimestampDriver driver = timestampType.getDriver();
        for (char unit : new char[]{'U', 'T', 's', 'm', 'h', 'd', 'w'}) {
            final long unitSize = driver.from(1, unit);
            if (unitSize == 1) {
                continue;
            }
            final long maxInterval = Long.MAX_VALUE / unitSize;
            Assert.assertNotNull(TimestampSamplerFactory.getInstance(driver, maxInterval, unit, 7));
            try {
                TimestampSamplerFactory.getInstance(driver, maxInterval + 1, unit, 7);
                Assert.fail();
            } catch (SqlException e) {
                Assert.assertEquals(7, e.getPosition());
                TestUtils.assertEquals("invalid sample value [value=" + (maxInterval + 1) + "]", e.getFlyweightMessage());
            }
        }
    }

    @Test
    public void testValidationMatchesSamplerConstruction() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final TimestampDriver driver = timestampType.getDriver();
            final LongList strides = new LongList();
            for (long stride : new long[]{Numbers.LONG_NULL, Long.MIN_VALUE + 1, Integer.MIN_VALUE - 1L, Integer.MIN_VALUE, -1_000, -1, 0, 1,
                    2, 3, 7, 12, 999, 1_000, 1_001, Integer.MAX_VALUE - 1, Integer.MAX_VALUE, Integer.MAX_VALUE + 1L, Long.MAX_VALUE - 1, Long.MAX_VALUE}) {
                strides.add(stride);
            }
            for (char unit : new char[]{'U', 'T', 's', 'm', 'h', 'd', 'w'}) {
                final long maxInterval = Long.MAX_VALUE / driver.from(1, unit);
                strides.add(maxInterval, maxInterval + 1, -maxInterval, -maxInterval - 1);
            }
            int validCount = 0;
            int invalidCount = 0;
            for (char unit : new char[]{'n', 'U', 'T', 's', 'm', 'h', 'd', 'w', 'M', 'y', 'x', 'D', 'Y', 'N', 'u', ' '}) {
                for (int i = 0, n = strides.size(); i < n; i++) {
                    final long stride = strides.getQuick(i);
                    final String label = "unit=" + unit + ", stride=" + stride;
                    final String expected = samplerError(() -> TimestampSamplerFactory.getSampleByInstance(driver, stride, unit, 7));
                    Assert.assertEquals(label, expected, samplerError(() -> {
                        TimestampSamplerFactory.validateSampleByInstance(driver, stride, unit, 7);
                        return null;
                    }));
                    if (stride > 0) {
                        Assert.assertEquals(label, samplerError(() -> TimestampSamplerFactory.getInstance(driver, stride, unit, 11)), samplerError(() -> {
                            driver.validateTimestampSampler(stride, unit, 11);
                            return null;
                        }));
                    }
                    if (expected == null) {
                        validCount++;
                    } else {
                        invalidCount++;
                    }
                }
            }
            Assert.assertTrue(validCount > 100);
            Assert.assertTrue(invalidCount > 100);
        });
    }

    @Test
    public void testFindIntervalEndIndex() throws SqlException {
        // Valid cases - positive values
        Assert.assertEquals(1, CommonUtils.findIntervalEndIndex("5s", 0));
        Assert.assertEquals(2, CommonUtils.findIntervalEndIndex("10m", 0));
        Assert.assertEquals(3, CommonUtils.findIntervalEndIndex("100h", 0));

        // Valid cases - zero values with unit
        Assert.assertEquals(1, CommonUtils.findIntervalEndIndex("0s", 0));
        Assert.assertEquals(2, CommonUtils.findIntervalEndIndex("00m", 0));

        // Valid cases - unitless zero (returns -1 sentinel)
        Assert.assertEquals(-1, CommonUtils.findIntervalEndIndex("0", 0));
        Assert.assertEquals(-1, CommonUtils.findIntervalEndIndex("+0", 0));
        Assert.assertEquals(-1, CommonUtils.findIntervalEndIndex("-0", 0));

        // Valid cases - negative values
        Assert.assertEquals(2, CommonUtils.findIntervalEndIndex("-5s", 0));
        Assert.assertEquals(3, CommonUtils.findIntervalEndIndex("-10m", 0));
        Assert.assertEquals(4, CommonUtils.findIntervalEndIndex("-100h", 0));
        Assert.assertEquals(2, CommonUtils.findIntervalEndIndex("-0s", 0));

        // Valid cases - explicit positive sign
        Assert.assertEquals(2, CommonUtils.findIntervalEndIndex("+5s", 0));
        Assert.assertEquals(3, CommonUtils.findIntervalEndIndex("+10m", 0));

        // Error cases - missing units on non-zero values
        assertFindIntervalEndIndexFailure(1, "missing interval", null, 1);
        assertFindIntervalEndIndexFailure(42, "expected interval qualifier", "", 42);
        assertFindIntervalEndIndexFailure(1001, "expected interval qualifier", "1", 1000);
        assertFindIntervalEndIndexFailure(1002, "expected interval qualifier", "45", 1000);
        assertFindIntervalEndIndexFailure(1002, "expected interval qualifier", "-1", 1000);
        assertFindIntervalEndIndexFailure(1003, "expected interval qualifier", "-45", 1000);
        assertFindIntervalEndIndexFailure(1002, "expected interval qualifier", "+1", 1000);
        assertFindIntervalEndIndexFailure(1003, "expected interval qualifier", "+45", 1000);
        // multi-zero without unit still requires a qualifier
        assertFindIntervalEndIndexFailure(1002, "expected interval qualifier", "00", 1000);
        // other error cases
        assertFindIntervalEndIndexFailure(50, "expected single letter qualifier", "1bar", 49);
        assertFindIntervalEndIndexFailure(51, "expected single letter qualifier", "-1bar", 49);
        assertFindIntervalEndIndexFailure(100, "expected interval qualifier", "-", 100);
        assertFindIntervalEndIndexFailure(100, "expected interval qualifier", "+", 100);
        assertFindIntervalEndIndexFailure(100, "expected numeric value", "s", 100);
        assertFindIntervalEndIndexFailure(100, "expected numeric value", "-s", 100);
    }

    @Test
    public void testFindPositiveIntervalEndIndex() throws SqlException {
        assertFindPositiveIntervalEndIndexFailure(1, "missing interval", null, 1);
        assertFindPositiveIntervalEndIndexFailure(1_002, "expected interval qualifier", "45", 1000);
        assertFindPositiveIntervalEndIndexFailure(42, "expected interval qualifier", "", 42);
        assertFindPositiveIntervalEndIndexFailure(50, "expected single letter qualifier", "1bar", 49);
        assertFindPositiveIntervalEndIndexFailure(100, "negative interval is not allowed", "-", 100);

        Assert.assertEquals(0, CommonUtils.findPositiveIntervalEndIndex("m", 11, "sample"));
    }

    @Test
    public void testIntervalBeyondIntForIntSamplers() throws SqlException {
        final TimestampDriver driver = timestampType.getDriver();
        for (char unit : new char[]{'M', 'y'}) {
            Assert.assertNotNull(TimestampSamplerFactory.getInstance(driver, Integer.MAX_VALUE, unit, 7));
            try {
                TimestampSamplerFactory.getInstance(driver, Integer.MAX_VALUE + 1L, unit, 7);
                Assert.fail();
            } catch (SqlException e) {
                Assert.assertEquals(7, e.getPosition());
                TestUtils.assertEquals("invalid sample value [value=2147483648]", e.getFlyweightMessage());
            }
        }
        Assert.assertNotNull(TimestampSamplerFactory.getInstance(driver, Integer.MAX_VALUE + 1L, 's', 7));
    }

    @Test
    public void testLongQualifier() {
        try {
            TimestampSamplerFactory.getInstance(timestampType.getDriver(), "1sa", 130);
            Assert.fail();
        } catch (SqlException e) {
            Assert.assertEquals(131, e.getPosition());
            TestUtils.assertContains(e.getFlyweightMessage(), "expected single letter qualifier");
        }
    }

    @Test
    public void testMicros() throws NumericException, SqlException {
        final StringSink sink = new StringSink();
        final TimestampDriver driver = timestampType.getDriver();
        final long ts = driver.parseFloorLiteral("2022-04-23T10:33:00.123456Z");
        final Rnd rand = new Rnd();
        for (int j = 0; j < 1000; j++) {
            final int k = rand.nextInt(1001);
            final TimestampSampler sampler = createTimestampSampler(k, 'U', sink);
            final long bucketSize = driver.fromMicros(k == 0 ? 1 : k);
            final long expectedTs = ts - ts % bucketSize;
            for (int i = 0; i < bucketSize; i += 4) {
                long actualTs = sampler.round(expectedTs + i);
                if (expectedTs != actualTs) {
                    Assert.fail(String.format(
                                    "Failed at: %s, i: %d. Expected: %s, actual: %s",
                                    sink, i, driver.toMSecString(expectedTs), driver.toMSecString(actualTs)
                            )
                    );
                }
            }
        }
    }

    @Test
    public void testMillis() throws NumericException, SqlException {
        final StringSink sink = new StringSink();
        final TimestampDriver driver = timestampType.getDriver();
        final long ts = driver.parseFloorLiteral("2022-04-23T10:33:00.123456Z");
        for (int k = 0; k < 101; k++) {
            final TimestampSampler sampler = createTimestampSampler(k, 'T', sink);
            final long bucketSize = driver.fromMillis(k == 0 ? 1 : k);
            final long expectedTs = ts - ts % bucketSize;
            for (int i = 0; i < bucketSize; i += 40) {
                long actualTs = sampler.round(expectedTs + i);
                if (expectedTs != actualTs) {
                    Assert.fail(String.format(
                                    "Failed at: %s, i: %d. Expected: %s, actual: %s",
                                    sink, i, driver.toMSecString(expectedTs), driver.toMSecString(actualTs)
                            )
                    );
                }
            }
        }
    }

    @Test
    public void testMinutes() throws NumericException, SqlException {
        final StringSink sink = new StringSink();
        final TimestampDriver driver = timestampType.getDriver();
        final long ts = driver.parseFloorLiteral("2022-04-23T10:33:00.123456Z");
        for (int k = 0; k < 61; k++) {
            final TimestampSampler sampler = createTimestampSampler(k, 'm', sink);
            final long bucketSize = driver.fromMinutes(k == 0 ? 1 : k);
            final long expectedTs = ts - ts % bucketSize;
            for (int i = 0; i < (int) (bucketSize / driver.fromSeconds(1)); i += 4) {
                long actualTs = sampler.round(expectedTs + driver.fromSeconds(i));
                if (expectedTs != actualTs) {
                    Assert.fail(String.format(
                                    "Failed at: %s, i: %d. Expected: %s, actual: %s",
                                    sink, i, driver.toMSecString(expectedTs), driver.toMSecString(actualTs)
                            )
                    );
                }
            }
        }
    }

    @Test
    public void testMissingInterval() {
        assertFailure(92, "missing interval", null, 92);
    }

    @Test
    public void testNegativeInterval() {
        assertFailure(110, "negative interval is not allowed", "-1m", 110);
    }

    @Test
    public void testNoQualifier() {
        assertFailure(100, "expected interval qualifier", "45", 98);
    }

    @Test
    public void testParseInterval() throws SqlException {
        // Positive values
        Assert.assertEquals(1, CommonUtils.parseInterval("1m", 1, 0));
        Assert.assertEquals(10, CommonUtils.parseInterval("10s", 2, 0));
        Assert.assertEquals(100, CommonUtils.parseInterval("100h", 3, 0));

        // Zero values
        Assert.assertEquals(0, CommonUtils.parseInterval("0s", 1, 0));
        Assert.assertEquals(0, CommonUtils.parseInterval("00m", 2, 0));

        // Negative values
        Assert.assertEquals(-5, CommonUtils.parseInterval("-5s", 2, 0));
        Assert.assertEquals(-10, CommonUtils.parseInterval("-10m", 3, 0));
        Assert.assertEquals(-100, CommonUtils.parseInterval("-100h", 4, 0));
        Assert.assertEquals(0, CommonUtils.parseInterval("-0s", 2, 0));

        // Explicit positive sign
        Assert.assertEquals(5, CommonUtils.parseInterval("+5s", 2, 0));
        Assert.assertEquals(10, CommonUtils.parseInterval("+10m", 3, 0));

        // Error case - invalid numeric
        try {
            CommonUtils.parseInterval("xm", 1, 0);
            Assert.fail();
        } catch (SqlException e) {
            Assert.assertEquals(0, e.getPosition());
            TestUtils.assertContains(e.getFlyweightMessage(), "invalid interval value");
        }
    }

    @Test
    public void testParsePositiveInterval() throws SqlException {
        Assert.assertEquals(1, CommonUtils.parsePositiveInterval("1m", 1, 0, "sample", Numbers.INT_NULL, ' '));

        try {
            CommonUtils.parsePositiveInterval("0m", 1, 0, "sample", Numbers.INT_NULL, ' ');
        } catch (SqlException e) {
            Assert.assertEquals(0, e.getPosition());
            TestUtils.assertContains(e.getFlyweightMessage(), "zero is not a valid sample value");
        }

        try {
            CommonUtils.parsePositiveInterval("fm", 1, 0, "sample", Numbers.INT_NULL, ' ');
        } catch (SqlException e) {
            Assert.assertEquals(0, e.getPosition());
            TestUtils.assertContains(e.getFlyweightMessage(), "invalid sample value");
        }
    }

    @Test
    public void testSeconds() throws NumericException, SqlException {
        final StringSink sink = new StringSink();
        final TimestampDriver driver = timestampType.getDriver();
        final long ts = driver.parseFloorLiteral("2022-04-23T10:33:00.123456Z");
        for (int k = 0; k < 61; k++) {
            final TimestampSampler sampler = createTimestampSampler(k, 's', sink);
            final long bucketSize = driver.fromSeconds(k == 0 ? 1 : k);
            final long expectedTs = ts - ts % bucketSize;
            for (int i = 0; i < (int) (bucketSize / driver.fromSeconds(1)); i++) {
                long actualTs = sampler.round(expectedTs + driver.fromSeconds(i));
                if (expectedTs != actualTs) {
                    Assert.fail(String.format(
                            "Failed at: %s, i: %d. Expected: %s, actual: %s",
                            sink, i, driver.toMSecString(expectedTs), driver.toMSecString(actualTs)
                    ));
                }
            }
        }
    }

    @Test
    public void testSecondsZero() {
        assertFailure(120, "zero is not a valid sample value", "0s", 120);
    }

    @Test
    public void testUnderscoreSeparatedInterval() throws SqlException {
        final TimestampDriver driver = timestampType.getDriver();
        Assert.assertEquals(5, CommonUtils.findPositiveIntervalEndIndex("1_200s", 0, "sample"));
        Assert.assertEquals(6, CommonUtils.findIntervalEndIndex("-1_200s", 0));
        Assert.assertEquals(-1_200, CommonUtils.parseInterval("-1_200s", 6, 0));
        final TimestampSampler underscored = TimestampSamplerFactory.getInstance(driver, "1_200s", 0);
        final TimestampSampler plain = TimestampSamplerFactory.getInstance(driver, "1200s", 0);
        final long ts = driver.fromSeconds(86_400 + 3_601);
        Assert.assertEquals(plain.round(ts), underscored.round(ts));
        Assert.assertEquals(plain.nextTimestamp(ts), underscored.nextTimestamp(ts));
        assertFailure(10, "invalid sample value", "5_s", 10);
        assertFailure(10, "invalid sample value", "1__0s", 10);
        assertFailure(10, "expected single letter qualifier", "_5s", 10);
    }

    @Test
    public void testUnsupportedQualifier() {
        assertFailure(130, "unsupported interval qualifier", "K", 130);
    }

    @Test
    public void testUnsupportedQualifier2() {
        assertFailure(132, "unsupported interval qualifier", "21K", 130);
    }

    private static void assertFindIntervalEndIndexFailure(int expectedPosition, CharSequence expectedMessage, CharSequence interval, int position) {
        try {
            CommonUtils.findIntervalEndIndex(interval, position);
            Assert.fail();
        } catch (SqlException e) {
            Assert.assertEquals(expectedPosition, e.getPosition());
            TestUtils.assertContains(e.getFlyweightMessage(), expectedMessage);
        }
    }

    private static void assertFindPositiveIntervalEndIndexFailure(int expectedPosition, CharSequence expectedMessage, CharSequence sampleBy, int position) {
        try {
            CommonUtils.findPositiveIntervalEndIndex(sampleBy, position, "sample");
            Assert.fail();
        } catch (SqlException e) {
            Assert.assertEquals(expectedPosition, e.getPosition());
            TestUtils.assertContains(e.getFlyweightMessage(), expectedMessage);
        }
    }

    private void assertFailure(int expectedPosition, CharSequence expectedMessage, CharSequence sampleBy, int position) {
        try {
            final TimestampDriver driver = timestampType.getDriver();
            TimestampSamplerFactory.getInstance(driver, sampleBy, position);
            Assert.fail();
        } catch (SqlException e) {
            Assert.assertEquals(expectedPosition, e.getPosition());
            TestUtils.assertContains(e.getFlyweightMessage(), expectedMessage);
        }
    }

    private TimestampSampler createTimestampSampler(int bucketSize, char units, StringSink sink) throws SqlException {
        sink.clear();
        if (bucketSize > 0) {
            sink.put(bucketSize);
        }
        sink.put(units);
        final TimestampDriver driver = timestampType.getDriver();
        final TimestampSampler sampler = TimestampSamplerFactory.getInstance(driver, sink, 120);
        Assert.assertNotNull(sampler);
        return sampler;
    }

    private static String samplerError(SamplerSupplier supplier) {
        try {
            supplier.get();
            return null;
        } catch (SqlException e) {
            return e.getPosition() + ": " + e.getFlyweightMessage();
        }
    }

    @FunctionalInterface
    private interface SamplerSupplier {
        TimestampSampler get() throws SqlException;
    }
}
