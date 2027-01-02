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

package io.questdb.test.cairo;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cutlass.http.HttpException;
import io.questdb.cutlass.http.ex.NotEnoughLinesException;
import io.questdb.cutlass.http.processors.RejectProcessorImpl;
import io.questdb.cutlass.line.tcp.LineProtocolException;
import io.questdb.cutlass.qwp.protocol.QwpParseException;
import io.questdb.cutlass.text.TextException;
import io.questdb.cutlass.text.TextImportException;
import io.questdb.griffin.SqlException;
import io.questdb.network.TlsSessionInitFailedException;
import io.questdb.std.Misc;
import io.questdb.std.NumericException;
import io.questdb.std.Trimmable;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.test.AbstractTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.Closeable;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.function.Function;

public class CairoExceptionTest extends AbstractTest {

    // clear(errno) must fully reset CairoException state. The base instance() now allocates a fresh
    // object every call, but clear() is shared with subclasses that recycle a pooled flyweight (e.g.
    // LineProtocolException via ThreadLocal), so a write-once cancellation/preferences-out-of-date
    // flag must not survive a reset and leak onto the next exception built on the same flyweight.
    // These guards set a flag, invoke clear() directly, and assert the flag is back to false.
    @Test
    public void testClearResetsStickyCancellationFlag() throws Exception {
        CairoException ex = CairoException.queryCancelled();
        Assert.assertTrue(ex.isCancellation());
        Assert.assertTrue(ex.isInterruption());
        invokeClear(ex);
        Assert.assertFalse("clear() must reset the sticky cancellation flag", ex.isCancellation());
        Assert.assertFalse(ex.isInterruption());
    }

    @Test
    public void testClearResetsStickyPreferencesOutOfDateFlag() throws Exception {
        CairoException ex = CairoException.preferencesOutOfDate(1, 2);
        Assert.assertTrue(ex.isPreferencesOutOfDateError());
        invokeClear(ex);
        Assert.assertFalse("clear() must reset the sticky preferences-out-of-date flag", ex.isPreferencesOutOfDateError());
    }

    // readOnlyAccess() sets BOTH the authorization flag and the read-only-refusal marker in lockstep.
    // The QWP NACK classifier keys on isReadOnlyAccessRefusal() to route a TRANSIENT demote refusal
    // into the reconnect-eligible role-change close instead of a terminal ACL NACK. If clear() failed
    // to reset the marker on a recycled flyweight (e.g. LineProtocolException via ThreadLocal), the
    // NEXT exception built on that flyweight would inherit a stale marker and a genuine ACL denial
    // would be silently misrouted into a reconnect-eligible close. This extends the sticky-flag guard
    // pattern to the read-only-refusal marker (and the authorization flag set alongside it).
    @Test
    public void testClearResetsStickyReadOnlyAccessRefusalFlag() throws Exception {
        CairoException ex = CairoException.readOnlyAccess();
        Assert.assertTrue(ex.isReadOnlyAccessRefusal());
        Assert.assertTrue("readOnlyAccess() implies the authorization flag", ex.isAuthorizationError());
        invokeClear(ex);
        Assert.assertFalse("clear() must reset the sticky read-only-access-refusal marker", ex.isReadOnlyAccessRefusal());
        Assert.assertFalse("clear() must reset the authorization flag set alongside it", ex.isAuthorizationError());
    }

    @Test
    public void testClearResetsStickySchemaMismatchFlag() throws Exception {
        CairoException ex = CairoException.schemaMismatch().put("type coercion from VARCHAR to IPV4 is not supported");
        Assert.assertTrue(ex.isSchemaMismatch());
        invokeClear(ex);
        Assert.assertFalse("clear() must reset the sticky schema-mismatch marker", ex.isSchemaMismatch());
    }

    @Test
    public void testRethrowCleanupFailureUsesCairoBoundaryAndPreservesUncheckedIdentity() {
        CairoException.rethrowCleanupFailure(null);

        final RuntimeException runtimeException = new RuntimeException("runtime");
        Assert.assertSame(
                runtimeException,
                Assert.assertThrows(RuntimeException.class, () -> CairoException.rethrowCleanupFailure(runtimeException))
        );

        final Error error = new AssertionError("error");
        Assert.assertSame(
                error,
                Assert.assertThrows(Error.class, () -> CairoException.rethrowCleanupFailure(error))
        );

        final Exception checked = new Exception("checked");
        final Throwable cleanupFailure = Misc.freeBestEffort(null, (Closeable) () -> sneakyThrow(checked));
        Assert.assertSame(checked, cleanupFailure);
        final CairoException wrapper = Assert.assertThrows(
                CairoException.class,
                () -> CairoException.rethrowCleanupFailure(cleanupFailure)
        );
        Assert.assertSame(checked, wrapper.getCause());
        Assert.assertEquals(0, wrapper.getSuppressed().length);
    }

    @Test
    public void testSchemaMismatchIsNonCriticalAndNotAuthorization() {
        CairoException ex = CairoException.schemaMismatch();
        Assert.assertTrue(ex.isSchemaMismatch());
        Assert.assertFalse("schema mismatch must be non-critical", ex.isCritical());
        Assert.assertFalse("schema mismatch must not be an authorization error", ex.isAuthorizationError());
    }

    @Test
    public void testMalformedUtf8PreservesOffendingBytes() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            // Non-direct Utf8Sequence (heap)
            CairoException heapEx = CairoException.malformedUtf8(new Utf8String(new byte[]{'1', (byte) 0xC3}, false));
            Assert.assertTrue(heapEx.isMalformedUtf8());
            Assert.assertFalse(heapEx.isCritical());
            TestUtils.assertEquals("invalid UTF8 in value for 1\\xC3", heapEx.getFlyweightMessage());

            // UTF-8 encoded surrogate
            CairoException surrogateEx = CairoException.malformedUtf8(
                    new Utf8String(new byte[]{(byte) 0xED, (byte) 0xA0, (byte) 0x80}, false)
            );
            Assert.assertTrue(surrogateEx.isMalformedUtf8());
            TestUtils.assertEquals("invalid UTF8 in value for \\xED\\xA0\\x80", surrogateEx.getFlyweightMessage());

            // Unconditional control-character escaping distinguishes putSafe/malformedUtf8 from put(Utf8Sequence)
            Utf8String validWithControls = new Utf8String("a\nb\rc\0\u007Fd".getBytes(StandardCharsets.UTF_8), true);
            TestUtils.assertEquals(
                    "invalid UTF8 in value for a\\x0Ab\\x0Dc\\x00\\x7Fd",
                    CairoException.malformedUtf8(validWithControls).getFlyweightMessage()
            );
            TestUtils.assertEquals(
                    "s:a\\x0Ab\\x0Dc\\x00\\x7Fd",
                    CairoException.nonCritical().put("s:").putSafe(validWithControls).getFlyweightMessage()
            );
            TestUtils.assertEquals(
                    "p:a\nb\rc\0\u007Fd",
                    CairoException.nonCritical().put("p:").put(validWithControls).getFlyweightMessage()
            );

            // DirectUtf8Sequence and putSafe(lo, hi) for both malformed and control-char inputs
            try (DirectUtf8Sink direct = new DirectUtf8Sink(16)) {
                direct.putAny((byte) 0xFF);
                direct.putAny((byte) 0xFE);
                direct.putAscii('~');
                direct.putAscii('1');

                CairoException directEx = CairoException.malformedUtf8(direct);
                Assert.assertTrue(directEx.isMalformedUtf8());
                TestUtils.assertEquals("invalid UTF8 in value for \\xFF\\xFE~1", directEx.getFlyweightMessage());

                CairoException ptrEx = CairoException.nonCritical().put("bad=").putSafe(direct.lo(), direct.hi());
                TestUtils.assertEquals("bad=\\xFF\\xFE~1", ptrEx.getFlyweightMessage());

                direct.clear();
                direct.put(validWithControls);
                TestUtils.assertEquals(
                        "ctrl=a\\x0Ab\\x0Dc\\x00\\x7Fd",
                        CairoException.nonCritical().put("ctrl=").putSafe(direct.lo(), direct.hi()).getFlyweightMessage()
                );
            }

            // Fiber-local Utf8StringSink aliasing guard
            Utf8StringSink tlSink = Misc.getThreadLocalUtf8Sink();
            tlSink.putAny((byte) 0xC0);
            tlSink.putAny((byte) 0x80);
            CairoException tlEx = CairoException.malformedUtf8(tlSink);
            Assert.assertTrue(tlEx.isMalformedUtf8());
            TestUtils.assertEquals("invalid UTF8 in value for \\xC0\\x80", tlEx.getFlyweightMessage());

            // putSafe(null) does nothing
            CairoException nullEx = CairoException.nonCritical().put("keep").putSafe((Utf8Sequence) null);
            TestUtils.assertEquals("keep", nullEx.getFlyweightMessage());
        });
    }

    // A backfill row past a materialized view's frozen zone is refused until the boundary moves past it, which needs no
    // user action: the refusal carries a marker of its own, which the protocols answer as one the client retries, and
    // not the schema-mismatch marker of a refusal that repeats at every replay.
    @Test
    public void testManagedZoneRefusalIsNonCriticalAndNotSchemaMismatch() {
        final CairoException ex = CairoException.managedZoneRefusal();
        Assert.assertTrue(ex.isManagedZoneRefusal());
        Assert.assertFalse("a managed-zone refusal must not be a schema mismatch", ex.isSchemaMismatch());
        Assert.assertFalse("a managed-zone refusal must be non-critical", ex.isCritical());
        Assert.assertEquals(CairoException.NON_CRITICAL, ex.getErrno());
        Assert.assertFalse(ex.isAuthorizationError());
        Assert.assertFalse(ex.isMalformedUtf8());
        Assert.assertFalse(CairoException.schemaMismatch().isManagedZoneRefusal());
        Assert.assertFalse(CairoException.nonCritical().isManagedZoneRefusal());
    }

    @Test
    public void testMarkerFlagsAreIndependent() throws Exception {
        CairoException ex = CairoException.schemaMismatch();
        ex.setOutOfMemory(true);
        ex.setCacheable(true);
        Assert.assertTrue(ex.isSchemaMismatch());
        Assert.assertTrue(ex.isOutOfMemory());
        Assert.assertTrue(ex.isCacheable());
        Assert.assertFalse(ex.isCancellation());
        Assert.assertFalse(ex.isAuthorizationError());
        Assert.assertFalse(ex.isManagedZoneRefusal());

        ex.setCacheable(false);
        Assert.assertFalse(ex.isCacheable());
        Assert.assertTrue(ex.isOutOfMemory());
        Assert.assertTrue(ex.isSchemaMismatch());

        // clearing OOM alone must leave schema-mismatch set: proves distinct bits
        ex.setOutOfMemory(false);
        Assert.assertFalse(ex.isOutOfMemory());
        Assert.assertTrue(ex.isSchemaMismatch());

        // the managed-zone marker is a bit of its own too
        final CairoException managedZoneRefusal = CairoException.managedZoneRefusal();
        managedZoneRefusal.setOutOfMemory(true);
        managedZoneRefusal.setCacheable(true);
        Assert.assertTrue(managedZoneRefusal.isManagedZoneRefusal());
        Assert.assertTrue(managedZoneRefusal.isOutOfMemory());
        Assert.assertTrue(managedZoneRefusal.isCacheable());
        Assert.assertFalse(managedZoneRefusal.isSchemaMismatch());
        managedZoneRefusal.setOutOfMemory(false);
        managedZoneRefusal.setCacheable(false);
        Assert.assertTrue(managedZoneRefusal.isManagedZoneRefusal());
        Assert.assertFalse(managedZoneRefusal.isOutOfMemory());
        Assert.assertFalse(managedZoneRefusal.isCacheable());

        invokeClear(ex);
        Assert.assertFalse(ex.isSchemaMismatch());
        Assert.assertFalse(ex.isOutOfMemory());
        Assert.assertFalse(ex.isCacheable());
    }

    @Test
    public void testMatViewDoesNotExistIsNotCritical() {
        Assert.assertFalse(CairoException.matViewDoesNotExist("foo").isCritical());
    }

    @Test
    public void testPooledExceptionSinksTrimOversizedBuffersOnReuse() throws Exception {
        final String oversized = "x".repeat(Trimmable.MAX_RETAINED_CAPACITY + 256);

        // HttpException
        HttpException httpEx = HttpException.instance(oversized);
        Assert.assertTrue(((StringSink) httpEx.getFlyweightMessage()).capacity() > Trimmable.MAX_RETAINED_CAPACITY);
        HttpException httpReused = HttpException.instance("small");
        Assert.assertSame(httpEx, httpReused);
        Assert.assertTrue(((StringSink) httpReused.getFlyweightMessage()).capacity() <= Trimmable.MAX_RETAINED_CAPACITY);
        TestUtils.assertEquals("small", httpReused.getFlyweightMessage());

        // NotEnoughLinesException
        NotEnoughLinesException nle = NotEnoughLinesException.$(oversized);
        Assert.assertTrue(((StringSink) nle.getFlyweightMessage()).capacity() > Trimmable.MAX_RETAINED_CAPACITY);
        NotEnoughLinesException nleReused = NotEnoughLinesException.$("small");
        Assert.assertSame(nle, nleReused);
        Assert.assertTrue(((StringSink) nleReused.getFlyweightMessage()).capacity() <= Trimmable.MAX_RETAINED_CAPACITY);

        // TextException
        TextException te = TextException.$(oversized);
        Assert.assertTrue(((StringSink) te.getFlyweightMessage()).capacity() > Trimmable.MAX_RETAINED_CAPACITY);
        TextException teReused = TextException.$("small");
        Assert.assertSame(te, teReused);
        Assert.assertTrue(((StringSink) teReused.getFlyweightMessage()).capacity() <= Trimmable.MAX_RETAINED_CAPACITY);

        // TextImportException
        TextImportException tie = TextImportException.instance((byte) 1, oversized);
        Assert.assertTrue(((StringSink) tie.getFlyweightMessage()).capacity() > Trimmable.MAX_RETAINED_CAPACITY);
        TextImportException tieReused = TextImportException.instance((byte) 1, "small");
        Assert.assertSame(tie, tieReused);
        Assert.assertTrue(((StringSink) tieReused.getFlyweightMessage()).capacity() <= Trimmable.MAX_RETAINED_CAPACITY);

        // TlsSessionInitFailedException
        TlsSessionInitFailedException tlsEx = TlsSessionInitFailedException.instance(oversized);
        Assert.assertTrue(((StringSink) tlsEx.getFlyweightMessage()).capacity() > Trimmable.MAX_RETAINED_CAPACITY);
        TlsSessionInitFailedException tlsReused = TlsSessionInitFailedException.instance("small");
        Assert.assertSame(tlsEx, tlsReused);
        Assert.assertTrue(((StringSink) tlsReused.getFlyweightMessage()).capacity() <= Trimmable.MAX_RETAINED_CAPACITY);

        // SqlException (exercises both message and tableName trimming on reuse)
        SqlException.setFlyweightReusedForTesting(true);
        try {
            SqlException sqlEx = SqlException.tableDoesNotExist(0, oversized);
            Assert.assertTrue(((StringSink) sqlEx.getFlyweightMessage()).capacity() > Trimmable.MAX_RETAINED_CAPACITY);
            Assert.assertTrue(((StringSink) sqlEx.getTableName()).capacity() > Trimmable.MAX_RETAINED_CAPACITY);
            SqlException sqlReused = SqlException.tableDoesNotExist(0, "t");
            Assert.assertSame(sqlEx, sqlReused);
            Assert.assertTrue(((StringSink) sqlReused.getFlyweightMessage()).capacity() <= Trimmable.MAX_RETAINED_CAPACITY);
            Assert.assertTrue(((StringSink) sqlReused.getTableName()).capacity() <= Trimmable.MAX_RETAINED_CAPACITY);
        } finally {
            SqlException.setFlyweightReusedForTesting(false);
        }

        // CairoException.clear() trims message
        CairoException cairoEx = CairoException.nonCritical().put(oversized);
        Assert.assertTrue(((StringSink) cairoEx.getFlyweightMessage()).capacity() > Trimmable.MAX_RETAINED_CAPACITY);
        invokeClear(cairoEx);
        Assert.assertTrue(((StringSink) cairoEx.getFlyweightMessage()).capacity() <= Trimmable.MAX_RETAINED_CAPACITY);
    }

    @Test
    public void testPutUtf8SequencePreservesMalformedBytesAcrossExceptions() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final Utf8String valid = new Utf8String("ok\n\t€\uD83D\uDE80".getBytes(StandardCharsets.UTF_8), false);
            final Utf8String malformedHeap = new Utf8String(new byte[]{'a', (byte) 0xFF, (byte) 0xFE, '~', '1'}, false);

            try (DirectUtf8Sink malformedDirect = new DirectUtf8Sink(8)) {
                malformedDirect.putAscii('1');
                malformedDirect.putAny((byte) 0xC3);

                assertExceptionPutUtf8Sequence(valid, malformedHeap, malformedDirect, us -> CairoException.nonCritical().put("p:").put(us).getFlyweightMessage());
                assertExceptionPutUtf8Sequence(valid, malformedHeap, malformedDirect, us -> HttpException.instance("p:").put(us).getFlyweightMessage());
                assertExceptionPutUtf8Sequence(valid, malformedHeap, malformedDirect, us -> NotEnoughLinesException.$("p:").put(us).getFlyweightMessage());
                assertExceptionPutUtf8Sequence(valid, malformedHeap, malformedDirect, us -> ImplicitCastException.instance().put("p:").put(us).getFlyweightMessage());
                assertExceptionPutUtf8Sequence(valid, malformedHeap, malformedDirect, us -> {
                    CharSequence msg = LineProtocolException.malformedUtf8("t", "p:").put(us).getFlyweightMessage();
                    return msg.subSequence("table: t; ".length(), msg.length());
                });
                assertExceptionPutUtf8Sequence(valid, malformedHeap, malformedDirect, us -> NumericException.instance().put("p:").put(us).getFlyweightMessage());
                assertExceptionPutUtf8Sequence(valid, malformedHeap, malformedDirect, us -> QwpParseException.create(QwpParseException.ErrorCode.INVALID_UTF8, "p:").put(us).getFlyweightMessage());
                assertExceptionPutUtf8Sequence(valid, malformedHeap, malformedDirect, us -> SqlException.$(0, "p:").put(us).getFlyweightMessage());
                assertExceptionPutUtf8Sequence(valid, malformedHeap, malformedDirect, us -> {
                    final String prefix = "cached query plan cannot be used because table schema has changed [table=";
                    CharSequence msg = TableReferenceOutOfDateException.of(us).getFlyweightMessage();
                    Assert.assertTrue(msg.toString().startsWith(prefix));
                    Assert.assertEquals(']', msg.charAt(msg.length() - 1));
                    return "p:" + msg.subSequence(prefix.length(), msg.length() - 1);
                });
                assertExceptionPutUtf8Sequence(valid, malformedHeap, malformedDirect, us -> TextException.$("p:").put(us).getFlyweightMessage());
                assertExceptionPutUtf8Sequence(valid, malformedHeap, malformedDirect, us -> TextImportException.instance((byte) 0, "p:").put(us).getFlyweightMessage());
                assertExceptionPutUtf8Sequence(valid, malformedHeap, malformedDirect, us -> TlsSessionInitFailedException.instance("p:").put(us).getFlyweightMessage());

                // LineProtocolException structured factories and covariant putSafe overloads
                LineProtocolException lpeValue = LineProtocolException.valueError("t", ColumnType.STRING, malformedHeap, malformedDirect);
                TestUtils.assertEquals(
                        "table: t, column: 1\\xC3; value error: a\\xFF\\xFE~1 cannot be converted to column type: STRING",
                        lpeValue.getFlyweightMessage()
                );
                LineProtocolException lpePrecision = LineProtocolException.precisionLossError("t", malformedDirect, malformedHeap, ColumnType.DOUBLE);
                TestUtils.assertEquals(
                        "table: t, column: 1\\xC3; value error: converting a\\xFF\\xFE~1 to DOUBLE will result in loss of precision",
                        lpePrecision.getFlyweightMessage()
                );
                LineProtocolException lpeSafe = LineProtocolException.malformedUtf8("t", "v=")
                        .putSafe(valid)
                        .put('|')
                        .putSafe(malformedDirect.lo(), malformedDirect.hi());
                TestUtils.assertEquals(
                        "table: t; v=ok\\x0A\\x09€\uD83D\uDE80|1\\xC3",
                        lpeSafe.getFlyweightMessage()
                );

                // RejectProcessorImpl logs malformed Utf8StringSink and non-ASCII CharSequence messages via $safe
                RejectProcessorImpl rejectProcessor = new RejectProcessorImpl(null);
                rejectProcessor.getMessageSink().put(malformedHeap);
                rejectProcessor.reject(400);
                rejectProcessor.clear();
                rejectProcessor.reject(403, "entity is disabled [name=caf\u00e9]");
                Assert.assertEquals("entity is disabled [name=caf\u00e9]", rejectProcessor.getMessageSink().toString());

                // NotEnoughLinesException shares HttpException.message with no shadowed field
                NotEnoughLinesException nle = NotEnoughLinesException.$("hdr:")
                        .put("s")
                        .put(':')
                        .put(7)
                        .put(':')
                        .put(99L)
                        .put(':');
                HttpException asHttp = nle;
                asHttp.put(malformedHeap);
                TestUtils.assertEquals("hdr:s:7:99:a\\xFF\\xFE~1", nle.getFlyweightMessage());
                Assert.assertEquals("hdr:s:7:99:a\\xFF\\xFE~1", nle.getMessage());
                TestUtils.assertEquals("hdr:s:7:99:a\\xFF\\xFE~1", asHttp.getFlyweightMessage());
                final StringSink sinkOut = new StringSink();
                nle.toSink(sinkOut);
                TestUtils.assertEquals("hdr:s:7:99:a\\xFF\\xFE~1", sinkOut);
            }
        });
    }

    @Test
    public void testQueryInterruptionReasons() {
        Assert.assertEquals(
                SqlExecutionCircuitBreaker.STATE_CANCELLED,
                CairoException.queryCancelled().getInterruptionReason()
        );
        Assert.assertEquals(
                SqlExecutionCircuitBreaker.STATE_BROKEN_CONNECTION,
                CairoException.queryDisconnected(42).getInterruptionReason()
        );
        Assert.assertEquals(
                SqlExecutionCircuitBreaker.STATE_TIMEOUT,
                CairoException.queryTimedOut().getInterruptionReason()
        );
        Assert.assertEquals(
                SqlExecutionCircuitBreaker.STATE_OK,
                CairoException.nonCritical().getInterruptionReason()
        );
    }

    @Test
    public void testTableDoesNotExistIsNotCritical() {
        Assert.assertFalse(CairoException.tableDoesNotExist("foo").isCritical());
    }

    @Test
    public void testTableDroppedIsNotCriticial() {
        Assert.assertFalse(CairoException.tableDropped(new TableToken("x", "x", null, 123, false, false, false)).isCritical());
    }

    @Test
    public void testTableSuspendedByNameIsNotCritical() {
        final CairoException ex = CairoException.tableSuspended("foo");
        Assert.assertFalse(ex.isCritical());
        Assert.assertTrue(ex.isTableSuspended());
        Assert.assertEquals("table is suspended [tableName=foo]", ex.getFlyweightMessage().toString());
    }

    private static void assertExceptionPutUtf8Sequence(
            Utf8String valid,
            Utf8String malformedHeap,
            DirectUtf8Sink malformedDirect,
            Function<Utf8Sequence, CharSequence> formatter
    ) {
        TestUtils.assertEquals("p:ok\n\t€\uD83D\uDE80", formatter.apply(valid));
        TestUtils.assertEquals("p:", formatter.apply(null));
        TestUtils.assertEquals("p:a\\xFF\\xFE~1", formatter.apply(malformedHeap));
        TestUtils.assertEquals("p:1\\xC3", formatter.apply(malformedDirect));
    }

    private static void invokeClear(CairoException ex) throws Exception {
        Method clear = CairoException.class.getDeclaredMethod("clear", int.class);
        clear.setAccessible(true);
        clear.invoke(ex, CairoException.NON_CRITICAL);
    }

    @SuppressWarnings("unchecked")
    private static <T extends Throwable> void sneakyThrow(Throwable failure) throws T {
        throw (T) failure;
    }
}
