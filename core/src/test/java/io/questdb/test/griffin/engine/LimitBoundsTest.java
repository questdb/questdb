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

package io.questdb.test.griffin.engine;

import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.std.Numbers;
import org.junit.Assert;
import org.junit.Test;

public class LimitBoundsTest {
    private static final long NULL = Numbers.LONG_NULL;

    @Test
    public void testReleaseStartedBoundsAfterInitFailure() throws Exception {
        final Bound lo = new Bound(2);
        final Bound hi = new Bound(5);
        try (LimitBounds bounds = new LimitBounds(lo, hi, 7)) {
            lo.failInit = true;
            Assert.assertSame(lo.initError, Assert.assertThrows(RuntimeException.class, () -> bounds.initFunctions(null, null)));
            Assert.assertEquals(1, lo.closed);
            Assert.assertEquals(0, hi.closed);

            lo.failInit = false;
            lo.failClose = true;
            hi.failInit = true;
            final Throwable error = Assert.assertThrows(RuntimeException.class, () -> bounds.initFunctions(null, null));
            Assert.assertSame(hi.initError, error);
            Assert.assertArrayEquals(new Throwable[]{lo.closeError}, error.getSuppressed());
            Assert.assertEquals(2, lo.closed);
            Assert.assertEquals(1, hi.closed);

            hi.failInit = false;
            lo.failClose = false;
            bounds.initFunctions(null, null);
            Assert.assertEquals(2, lo.closed);
            bounds.evaluate();
            Assert.assertEquals(2, bounds.getValues().getLo());
            Assert.assertEquals(5, bounds.getValues().getHi());
            Assert.assertEquals(3, lo.closed);
            Assert.assertEquals(2, hi.closed);
            // evaluate released the functions
            Assert.assertNull(bounds.release(null));
            Assert.assertEquals(3, lo.closed);
        }
    }

    @Test
    public void testReadThatFailsLeavesBoundsToRelease() throws Exception {
        final Bound lo = new Bound(2);
        final Bound hi = new Bound(5);
        try (LimitBounds bounds = new LimitBounds(lo, hi, 7, true)) {
            Assert.assertTrue(bounds.isWaiting());
            bounds.initFunctions(null, null);
            hi.failRead = true;
            Assert.assertSame(hi.readError, Assert.assertThrows(RuntimeException.class, bounds::evaluate));
            // a read that fails, as one that waits does, leaves both functions initialized: the read can run again
            Assert.assertEquals(0, lo.closed);
            Assert.assertEquals(0, hi.closed);
            hi.failRead = false;
            bounds.evaluate();
            Assert.assertEquals(5, bounds.getValues().getHi());
            Assert.assertEquals(1, lo.closed);
            Assert.assertEquals(1, hi.closed);

            bounds.initFunctions(null, null);
            hi.failRead = true;
            Assert.assertThrows(RuntimeException.class, bounds::evaluate);
            // the consumer that abandons the read releases them, once
            Assert.assertNull(bounds.release(null));
            Assert.assertNull(bounds.release(null));
            Assert.assertEquals(2, lo.closed);
            Assert.assertEquals(2, hi.closed);
        }
        Assert.assertFalse(new LimitBounds(new Bound(1), null, 0).isWaiting());
    }

    @Test
    public void testIsWithoutOffset() {
        Assert.assertTrue(LimitBounds.isWithoutOffset(5, 0));
        Assert.assertTrue(LimitBounds.isWithoutOffset(0, 5));
        Assert.assertTrue(LimitBounds.isWithoutOffset(-3, 0));
        Assert.assertTrue(LimitBounds.isWithoutOffset(0, 0));
        Assert.assertFalse(LimitBounds.isWithoutOffset(2, 5));
        Assert.assertFalse(LimitBounds.isWithoutOffset(-5, -2));
        Assert.assertFalse(LimitBounds.isWithoutOffset(2, -1));
        Assert.assertFalse(LimitBounds.isWithoutOffset(0, -3));
        Assert.assertFalse(LimitBounds.isWithoutOffset(NULL, 0));
        Assert.assertFalse(LimitBounds.isWithoutOffset(0, NULL));
        Assert.assertFalse(LimitBounds.isWithoutOffset(-3, NULL));
        Assert.assertFalse(LimitBounds.isWithoutOffset(NULL, NULL));
        Assert.assertTrue(LimitBounds.isWithoutOffset(Long.MIN_VALUE + 1, 0));
        Assert.assertTrue(LimitBounds.isWithoutOffset(Long.MAX_VALUE, 0));
    }

    @Test
    public void testLastRowCount() throws SqlException {
        assertLastRowCount(5, -5, 0, false);
        assertLastRowCount(-1, 5, 0, false);
        assertLastRowCount(-1, 0, 0, false);
        assertLastRowCount(-1, NULL, 0, false);
        assertLastRowCount(Long.MAX_VALUE, Long.MIN_VALUE + 1, 0, false);
        assertLastRowCount(5, -5, -2, true);
        assertLastRowCount(5, -2, -5, true);
        assertLastRowCount(3, -3, 0, true);
        assertLastRowCount(-1, 2, -1, true);
        assertLastRowCount(-1, NULL, -3, true);
        assertLastRowCount(-1, -3, NULL, true);
        assertLastRowCount(-1, NULL, NULL, true);
    }

    @Test
    public void testLoOf() {
        Assert.assertEquals(0, LimitBounds.loOf(NULL, 5));
        Assert.assertEquals(0, LimitBounds.loOf(NULL, -5));
        Assert.assertEquals(0, LimitBounds.loOf(NULL, 0));
        Assert.assertEquals(NULL, LimitBounds.loOf(NULL, NULL));
        Assert.assertEquals(3, LimitBounds.loOf(3, NULL));
        Assert.assertEquals(-1, LimitBounds.loOf(-1, 5));
    }

    @Test
    public void testRowBoundIsTheMostRowsOfAnyInput() throws SqlException {
        final LimitBounds.Values values = new LimitBounds.Values();
        for (long lo = -5; lo <= 5; lo++) {
            for (long hi = -5; hi <= 5; hi++) {
                if (lo < 0 && hi > 0) {
                    continue;
                }
                values.of(lo, hi, true, 0);
                for (long inputBound = 0; inputBound < 14; inputBound++) {
                    long expected = 0;
                    for (long rows = 0; rows <= inputBound; rows++) {
                        final long first = values.getLo() < 0 ? Math.max(rows + values.getLo(), 0) : values.getLo();
                        final long end = values.getLo() < 0 || values.getHi() < 0 ? rows + values.getHi() : Math.min(values.getHi(), rows);
                        expected = Math.max(expected, end - first);
                    }
                    Assert.assertEquals("LIMIT " + lo + ", " + hi + " of " + inputBound, expected, values.getRowBound(inputBound));
                }
            }
        }
        // an input of any number of rows
        assertRowBound(5, 5, 0, -1);
        assertRowBound(3, 2, 5, -1);
        assertRowBound(3, -5, -2, -1);
        assertRowBound(0, 5, 5, -1);
        assertRowBound(-1, 2, -1, -1);
        assertRowBound(0, NULL, NULL, -1);
        assertRowBound(7, -3, NULL, 10);
        assertRowBound(Long.MAX_VALUE - 1, 1, Long.MAX_VALUE, -1);
        assertRowBound(0, Long.MAX_VALUE, Long.MIN_VALUE + 1, 10);
        assertRowBound(0, Long.MAX_VALUE, -1, Long.MAX_VALUE);
    }

    private static void assertLastRowCount(long expected, long lo, long hi, boolean hasHi) throws SqlException {
        final LimitBounds.Values values = new LimitBounds.Values();
        values.of(lo, hi, hasHi, 0);
        Assert.assertEquals("LIMIT " + lo + (hasHi ? ", " + hi : ""), expected, values.getLastRowCount());
    }

    private static void assertRowBound(long expected, long lo, long hi, long inputBound) throws SqlException {
        final LimitBounds.Values values = new LimitBounds.Values();
        values.of(lo, hi, true, 0);
        Assert.assertEquals("LIMIT " + lo + ", " + hi + " of " + inputBound, expected, values.getRowBound(inputBound));
    }

    private static class Bound extends LongConstant {
        private final RuntimeException closeError = new RuntimeException("bound close");
        private final RuntimeException initError = new RuntimeException("bound init");
        private final RuntimeException readError = new RuntimeException("bound read");
        private int closed;
        private boolean failClose;
        private boolean failInit;
        private boolean failRead;

        private Bound(long value) {
            super(value);
        }

        @Override
        public void cursorClosed() {
            closed++;
            if (failClose) {
                throw closeError;
            }
        }

        @Override
        public long getLong(Record rec) {
            if (failRead) {
                throw readError;
            }
            return super.getLong(rec);
        }

        @Override
        public void init(SymbolTableSource source, SqlExecutionContext context) {
            if (failInit) {
                throw initError;
            }
        }
    }
}
