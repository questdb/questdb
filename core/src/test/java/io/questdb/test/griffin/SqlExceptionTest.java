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

package io.questdb.test.griffin;

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlTimeoutException;
import io.questdb.std.str.Sinkable;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.lang.reflect.Method;

public class SqlExceptionTest extends AbstractCairoTest {
    @Test
    public void testDuplicateColumn() {
        TestUtils.assertEquals(
                "[17] Duplicate column [name=COL-0]",
                SqlException.duplicateColumn(17, "COL-0").getMessage()
        );

        TestUtils.assertEquals(
                "[2022] Duplicate column [name=我们是最棒的]",
                SqlException.duplicateColumn(2022, "我们是最棒的").getMessage()
        );
    }

    @Test
    public void testParserErr() {
        TestUtils.assertEquals(
                "[17] found [tok=')', len=1] expected ',', or 'colName'",
                SqlException.parserErr(17, ")", "expected ',', or 'colName'").getMessage()
        );

        TestUtils.assertEquals(
                "[17] expected ',', or 'colName'",
                SqlException.parserErr(17, null, "expected ',', or 'colName'").getMessage()
        );
    }

    @Test
    public void testSinkable() {
        sink.clear();
        sink.put((Sinkable) SqlException.$(123, "hello"));
        TestUtils.assertEquals("[123]: hello", sink);
    }

    @Test
    public void testTableBusyFlagDoesNotChangeSqlError() {
        final SqlException exception = SqlException.$(17, "pool unavailable").setTableBusy(true);
        Assert.assertTrue(exception.isTableBusy());
        Assert.assertEquals(0, exception.getErrorCode());
        Assert.assertEquals(17, exception.getPosition());
        TestUtils.assertEquals("[17] pool unavailable", exception.getMessage());
        TestUtils.assertEquals("[17]: pool unavailable", exception);

        exception.setTableBusy(false);
        Assert.assertFalse(exception.isTableBusy());
    }

    @Test
    public void testTableBusyFlagIsNotInferredFromMessage() {
        // Matching error text alone must not classify a fresh exception as transient.
        final SqlException other = SqlException.$(23, "[-1]: table busy [reason=pool size exceeded]");
        Assert.assertFalse(other.isTableBusy());
        Assert.assertEquals(23, other.getPosition());
    }

    @Test
    public void testTableBusyFlagResetsOnFlyweightReuse() throws Exception {
        // -ea makes position() allocate fresh exceptions. Load just SqlException without assertions
        // to verify that its production flyweight clears the flag before the next throw.
        final Class<?> exceptionClass = TestUtils.loadSqlExceptionWithAssertionsDisabled();
        Assert.assertFalse(exceptionClass.desiredAssertionStatus());
        final Method position = exceptionClass.getMethod("position", int.class);
        final Method isTableBusy = exceptionClass.getMethod("isTableBusy");
        final Object busy = position.invoke(null, 17);
        exceptionClass.getMethod("setTableBusy", boolean.class).invoke(busy, true);
        Assert.assertEquals(true, isTableBusy.invoke(busy));

        final Object other = position.invoke(null, 23);
        Assert.assertSame(busy, other);
        Assert.assertEquals(false, isTableBusy.invoke(other));
    }

    @Test
    public void testTableLockedFlagDoesNotChangeSqlError() {
        final SqlException exception = SqlException.$(17, "table is locked: x").setTableLocked(true);
        Assert.assertTrue(exception.isTableLocked());
        Assert.assertFalse(exception.isTableBusy());
        Assert.assertEquals(0, exception.getErrorCode());
        Assert.assertEquals(17, exception.getPosition());
        TestUtils.assertEquals("[17] table is locked: x", exception.getMessage());
        TestUtils.assertEquals("[17]: table is locked: x", exception);

        exception.setTableLocked(false);
        Assert.assertFalse(exception.isTableLocked());
    }

    @Test
    public void testTableLockedFlagResetsOnFlyweightReuse() throws Exception {
        // -ea makes position() allocate fresh exceptions. Load just SqlException without assertions
        // to verify that its production flyweight clears the flag before the next throw.
        final Class<?> exceptionClass = TestUtils.loadSqlExceptionWithAssertionsDisabled();
        Assert.assertFalse(exceptionClass.desiredAssertionStatus());
        final Method position = exceptionClass.getMethod("position", int.class);
        final Method isTableLocked = exceptionClass.getMethod("isTableLocked");
        final Object locked = position.invoke(null, 17);
        exceptionClass.getMethod("setTableLocked", boolean.class).invoke(locked, true);
        Assert.assertEquals(true, isTableLocked.invoke(locked));

        final Object other = position.invoke(null, 23);
        Assert.assertSame(locked, other);
        Assert.assertEquals(false, isTableLocked.invoke(other));
    }

    @Test
    public void testTickEvalLimitFlagDoesNotChangeSqlError() {
        final SqlException exception = SqlException.$(17, "Date range expansion produces too many intervals (max 1024)").setTickEvalLimit(true);
        Assert.assertTrue(exception.isTickEvalLimit());
        Assert.assertFalse(exception.isWalRecoverable());
        Assert.assertFalse(exception.isTableBusy());
        Assert.assertFalse(exception.isTableLocked());
        Assert.assertEquals(0, exception.getErrorCode());
        Assert.assertEquals(17, exception.getPosition());
        TestUtils.assertEquals("[17] Date range expansion produces too many intervals (max 1024)", exception.getMessage());
        TestUtils.assertEquals("[17]: Date range expansion produces too many intervals (max 1024)", exception);

        exception.setTickEvalLimit(false);
        Assert.assertFalse(exception.isTickEvalLimit());
    }

    @Test
    public void testTickEvalLimitFlagIsNotInferredFromMessage() {
        // Matching error text alone must not classify a fresh exception as a TICK limit error.
        final SqlException other = SqlException.$(23, "Date range expansion produces too many intervals (max 1024)");
        Assert.assertFalse(other.isTickEvalLimit());
        Assert.assertEquals(23, other.getPosition());
    }

    @Test
    public void testTickEvalLimitFlagResetsOnFlyweightReuse() throws Exception {
        // -ea makes position() allocate fresh exceptions. Load just SqlException without assertions
        // to verify that its production flyweight clears the flag before the next throw.
        final Class<?> exceptionClass = TestUtils.loadSqlExceptionWithAssertionsDisabled();
        Assert.assertFalse(exceptionClass.desiredAssertionStatus());
        final Method position = exceptionClass.getMethod("position", int.class);
        final Method isTickEvalLimit = exceptionClass.getMethod("isTickEvalLimit");
        final Object limited = position.invoke(null, 17);
        exceptionClass.getMethod("setTickEvalLimit", boolean.class).invoke(limited, true);
        Assert.assertEquals(true, isTickEvalLimit.invoke(limited));

        final Object other = position.invoke(null, 23);
        Assert.assertSame(limited, other);
        Assert.assertEquals(false, isTickEvalLimit.invoke(other));
    }

    @Test
    public void testTimeoutResetsOnFlyweightReuse() {
        final SqlTimeoutException first = SqlTimeoutException.timeout("first timeout");
        first.setPosition(5);
        first.setTableBusy(true);
        first.setTickEvalLimit(true);

        final SqlTimeoutException second = SqlTimeoutException.timeout("second timeout");
        Assert.assertSame(first, second);
        TestUtils.assertEquals("[0] second timeout", second.getMessage());
        Assert.assertFalse(second.isTableBusy());
        Assert.assertFalse(second.isTickEvalLimit());
    }

    @Test
    public void testSetWalRecoverableMarksFlyweightInPlaceAndResets() throws Exception {
        final SqlException exception = SqlException.$(17, "Interval expansion exceeds maximum leaf count (max 16)").setTickEvalLimit(true);
        Assert.assertFalse(exception.isWalRecoverable());
        Assert.assertSame(exception, exception.setWalRecoverable());
        Assert.assertTrue(exception.isWalRecoverable());
        Assert.assertTrue(exception.isTickEvalLimit());
        Assert.assertEquals(17, exception.getPosition());
        TestUtils.assertEquals("[17] Interval expansion exceeds maximum leaf count (max 16)", exception.getMessage());
        // Idempotent when already marked WAL-recoverable.
        Assert.assertSame(exception, exception.setWalRecoverable());
        Assert.assertTrue(exception.isWalRecoverable());

        // Overwriting a distinct sentinel error code triggers the assertion guard.
        final SqlException missing = SqlException.tableDoesNotExist(5, "t");
        try {
            missing.setWalRecoverable();
            Assert.fail("expected AssertionError when overwriting non-zero error code");
        } catch (AssertionError expected) {
            Assert.assertTrue(missing.isTableDoesNotExist());
        }

        // Under -da, position() reuses the flyweight and resets error back to 0.
        final Class<?> exceptionClass = TestUtils.loadSqlExceptionWithAssertionsDisabled();
        Assert.assertFalse(exceptionClass.desiredAssertionStatus());
        final Method position = exceptionClass.getMethod("position", int.class);
        final Method isWalRecoverable = exceptionClass.getMethod("isWalRecoverable");
        final Object recoverable = position.invoke(null, 17);
        exceptionClass.getMethod("setWalRecoverable").invoke(recoverable);
        Assert.assertEquals(true, isWalRecoverable.invoke(recoverable));

        final Object next = position.invoke(null, 23);
        Assert.assertSame(recoverable, next);
        Assert.assertEquals(false, isWalRecoverable.invoke(next));
    }

    @Test
    public void testUnsupportedCast() {
        TestUtils.assertEquals("[10]: unsupported cast [column=columnName, from=SYMBOL, to=BINARY]",
                SqlException.unsupportedCast(10, "columnName", ColumnType.SYMBOL, ColumnType.BINARY));
    }

}