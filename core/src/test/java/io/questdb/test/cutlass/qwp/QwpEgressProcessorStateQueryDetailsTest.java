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

package io.questdb.test.cutlass.qwp;

import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cutlass.qwp.codec.QwpEgressFrameWriter;
import io.questdb.cutlass.qwp.codec.QwpEgressMsgKind;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.protocol.QwpParseException;
import io.questdb.cutlass.qwp.protocol.QwpVarint;
import io.questdb.cutlass.qwp.server.egress.QwpEgressProcessorState;
import io.questdb.cutlass.qwp.server.egress.QwpEgressUpgradeProcessor;
import io.questdb.griffin.CompiledQuery;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.NanosecondClock;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;

/**
 * Unit coverage of the per-query details {@link QwpEgressProcessorState} keeps
 * for the {@code QUERY_REQUEST} query-details flags: the durations
 * {@code QUERY_FLAG_STATS} reports, measured against a clock the test sets by
 * hand, the result-set size {@code QUERY_FLAG_COUNT_ROWS} reports, and the
 * designated timestamp {@code QUERY_FLAG_DESIGNATED_TIMESTAMP} reports. The
 * wire behaviour is covered by {@link QwpEgressQueryDetailsWireTest}.
 */
public class QwpEgressProcessorStateQueryDetailsTest extends AbstractCairoTest {

    private final ManualClock clock = new ManualClock();

    @Test
    public void testBeginQueryDropsPreviousDetails() {
        try (QwpEgressProcessorState state = new QwpEgressProcessorState(configuration, clock)) {
            clock.ticks = 1_000;
            state.beginQuery();
            state.setQueryDetails(allDetailFlags(), 10);
            state.addQueryCompileNanos(7);
            state.setQueryJitCompiled(true);
            state.setQueryDesignatedTimestamp(2);
            state.onRowWindowRowsSkipped(3);
            state.onRowWindowRowsAppended(4);
            state.parkSqlExecutionOwner();
            clock.ticks = 1_100;
            state.resumeSqlExecutionOwner();
            state.computeQueryRowCount(true, null);
            Assert.assertEquals(7, state.getQueryRowCount());
            Assert.assertEquals(100, state.getQueryClientWaitNanos());
            Assert.assertTrue(state.isDesignatedTimestampRequested());
            Assert.assertEquals(2, state.getQueryDesignatedTimestamp());
            Assert.assertTrue(state.isBinaryValueOmissionRequested());
            Assert.assertTrue(state.isServiceAccountRequested());

            clock.ticks = 5_000;
            state.beginQuery();
            assertNoDetails(state);
            clock.ticks = 5_250;
            Assert.assertEquals("the clock restarts with the new query", 250, state.getQueryElapsedNanos());
        }
    }

    @Test
    public void testBeginQueryDropsWaitOfQueryParkedAtItsEnd() {
        // A query can end while parked: a disconnect, or a cancel of a stream
        // waiting for credit. The next query must not inherit the open interval.
        try (QwpEgressProcessorState state = new QwpEgressProcessorState(configuration, clock)) {
            state.beginQuery();
            state.setQueryDetails(QwpEgressMsgKind.QUERY_FLAG_STATS, Long.MAX_VALUE);
            clock.ticks = 10;
            state.parkSqlExecutionOwner();

            clock.ticks = 500;
            state.beginQuery();
            clock.ticks = 600;
            state.resumeSqlExecutionOwner();
            Assert.assertEquals(0, state.getQueryClientWaitNanos());
        }
    }

    @Test
    public void testClearDropsDetails() {
        try (QwpEgressProcessorState state = new QwpEgressProcessorState(configuration, clock)) {
            state.beginQuery();
            state.setQueryDetails(allDetailFlags(), 10);
            state.addQueryCompileNanos(7);
            state.setQueryJitCompiled(true);
            state.setQueryDesignatedTimestamp(0);
            state.onRowWindowRowsSkipped(3);
            state.onRowWindowRowsAppended(4);
            state.computeQueryRowCount(true, null);
            state.parkSqlExecutionOwner();

            state.clear();
            assertNoDetails(state);
        }
    }

    @Test
    public void testClientWaitAddsUpParkedIntervals() {
        try (QwpEgressProcessorState state = new QwpEgressProcessorState(configuration, clock)) {
            clock.ticks = 100;
            state.beginQuery();
            // resuming a query that never parked waits for nothing
            clock.ticks = 105;
            state.resumeSqlExecutionOwner();
            Assert.assertEquals(0, state.getQueryClientWaitNanos());

            clock.ticks = 110;
            state.parkSqlExecutionOwner();
            clock.ticks = 140;
            state.resumeSqlExecutionOwner();
            Assert.assertEquals(30, state.getQueryClientWaitNanos());

            // a second park while parked keeps the first start: a socket park
            // can follow a credit park before the query resumes
            clock.ticks = 150;
            state.parkSqlExecutionOwner();
            clock.ticks = 160;
            state.parkSqlExecutionOwner();
            clock.ticks = 200;
            state.resumeSqlExecutionOwner();
            Assert.assertEquals(30 + 50, state.getQueryClientWaitNanos());

            // resuming twice counts the interval once
            clock.ticks = 300;
            state.resumeSqlExecutionOwner();
            Assert.assertEquals(80, state.getQueryClientWaitNanos());
            Assert.assertEquals(200, state.getQueryElapsedNanos());
        }
    }

    @Test
    public void testCompileNanosAddUpRecompilations() {
        try (QwpEgressProcessorState state = new QwpEgressProcessorState(configuration, clock)) {
            state.beginQuery();
            Assert.assertEquals(0, state.getQueryCompileNanos());
            state.addQueryCompileNanos(1_500);
            state.addQueryCompileNanos(2_500);
            Assert.assertEquals(4_000, state.getQueryCompileNanos());
        }
    }

    @Test
    public void testFlagPredicates() {
        try (QwpEgressProcessorState state = new QwpEgressProcessorState(configuration, clock)) {
            state.beginQuery();
            final int[] flags = {
                    QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION,
                    QwpEgressMsgKind.QUERY_FLAG_STATS,
                    QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS,
                    QwpEgressMsgKind.QUERY_FLAG_DESIGNATED_TIMESTAMP,
                    QwpEgressMsgKind.QUERY_FLAG_OMIT_BINARY_VALUES,
                    QwpEgressMsgKind.QUERY_FLAG_SERVICE_ACCOUNT
            };
            for (int set : flags) {
                state.setQueryDetails(set | QwpEgressMsgKind.QUERY_FLAG_RESET_DICT, Long.MAX_VALUE);
                Assert.assertEquals(set == QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION, state.isErrorPositionRequested());
                Assert.assertEquals(set == QwpEgressMsgKind.QUERY_FLAG_STATS, state.isStatsRequested());
                Assert.assertEquals(set == QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS, state.isRowCountRequested());
                Assert.assertEquals(set == QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS, state.isRowCountPending());
                Assert.assertEquals(set == QwpEgressMsgKind.QUERY_FLAG_DESIGNATED_TIMESTAMP, state.isDesignatedTimestampRequested());
                Assert.assertEquals(set == QwpEgressMsgKind.QUERY_FLAG_OMIT_BINARY_VALUES, state.isBinaryValueOmissionRequested());
                Assert.assertEquals(set == QwpEgressMsgKind.QUERY_FLAG_SERVICE_ACCOUNT, state.isServiceAccountRequested());
            }
            // the row-window bits, the timeout bit and a bit that no flag
            // uses request none of the details
            state.setQueryDetails(QwpEgressMsgKind.QUERY_FLAG_SKIP_ROWS | QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS
                    | QwpEgressMsgKind.QUERY_FLAG_TIMEOUT | (1 << 30), 5);
            Assert.assertFalse(state.isErrorPositionRequested());
            Assert.assertFalse(state.isStatsRequested());
            Assert.assertFalse(state.isRowCountRequested());
            Assert.assertFalse(state.isDesignatedTimestampRequested());
            Assert.assertFalse(state.isBinaryValueOmissionRequested());
            Assert.assertFalse(state.isServiceAccountRequested());
            Assert.assertEquals(5, state.getRowWindowRemaining());
        }
    }

    @Test
    public void testOneArgConstructorTimesWithConfigurationClock() {
        // the state a test builds without a clock times with the configuration's
        setCurrentMicros(1_000);
        try (QwpEgressProcessorState state = new QwpEgressProcessorState(configuration)) {
            state.beginQuery();
            setCurrentMicros(1_250);
            Assert.assertEquals(250_000, state.getQueryElapsedNanos());
        }
    }

    @Test
    public void testResultEndFitsItsReservation() throws Exception {
        assertMemoryLeak(() -> {
            // The space streamResults keeps for RESULT_END behind the last batch, from
            // the spec: WebSocket header (at most 10) + QWP header (12) + msg_kind (1)
            // + request_id (8) + final_seq and total_rows varints (at most 10 each),
            // plus a row_count varint (10), the statistics block of four varints
            // and a flags byte (41) and the designated_timestamp i32 (4) when the
            // request asks for them.
            Assert.assertEquals(51, QwpEgressUpgradeProcessor.resultEndWorstCase(false, false, false, 0));
            Assert.assertEquals(61, QwpEgressUpgradeProcessor.resultEndWorstCase(true, false, false, 0));
            Assert.assertEquals(92, QwpEgressUpgradeProcessor.resultEndWorstCase(false, true, false, 0));
            Assert.assertEquals(102, QwpEgressUpgradeProcessor.resultEndWorstCase(true, true, false, 0));
            Assert.assertEquals(55, QwpEgressUpgradeProcessor.resultEndWorstCase(false, false, true, 0));
            Assert.assertEquals(65, QwpEgressUpgradeProcessor.resultEndWorstCase(true, false, true, 0));
            Assert.assertEquals(96, QwpEgressUpgradeProcessor.resultEndWorstCase(false, true, true, 0));
            Assert.assertEquals(106, QwpEgressUpgradeProcessor.resultEndWorstCase(true, true, true, 0));
            // the service_account trailer adds its own bytes
            Assert.assertEquals(52, QwpEgressUpgradeProcessor.resultEndWorstCase(false, false, false, 1));
            Assert.assertEquals(406, QwpEgressUpgradeProcessor.resultEndWorstCase(true, true, true, 300));

            // The longest RESULT_END the writer composes, every value at the widest a
            // long takes (9 varint bytes), fits the reservation.
            final int bufSize = 256;
            final long buf = Unsafe.malloc(bufSize, MemoryTag.NATIVE_DEFAULT);
            try {
                for (int details = 0; details < 8; details++) {
                    final boolean isRowCountRequested = (details & 1) != 0;
                    final boolean isStatsRequested = (details & 2) != 0;
                    final boolean isDesignatedTimestampRequested = (details & 4) != 0;
                    try (QwpEgressProcessorState state = new QwpEgressProcessorState(configuration, clock)) {
                        clock.ticks = 0;
                        clock.step = 0;
                        state.beginQuery();
                        state.setQueryDetails(
                                (isRowCountRequested ? QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS : 0)
                                        | (isStatsRequested ? QwpEgressMsgKind.QUERY_FLAG_STATS : 0)
                                        | (isDesignatedTimestampRequested ? QwpEgressMsgKind.QUERY_FLAG_DESIGNATED_TIMESTAMP : 0)
                                        | QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS,
                                1
                        );
                        // the widest index a result has: its last column
                        state.setQueryDesignatedTimestamp(QwpConstants.MAX_COLUMNS_PER_TABLE - 1);
                        state.addQueryCompileNanos(Long.MAX_VALUE);
                        state.parkSqlExecutionOwner();
                        clock.ticks = Long.MAX_VALUE;
                        state.resumeSqlExecutionOwner();
                        state.beginStreaming(1, null, new CountingCursor(Long.MAX_VALUE, 0), 1, 0, null, CompiledQuery.SELECT, false);
                        clock.ticks = 0;
                        clock.step = Long.MAX_VALUE;
                        state.computeQueryRowCount(false, null);
                        clock.step = 0;
                        clock.ticks = Long.MAX_VALUE;
                        state.endStreaming();
                        Assert.assertEquals(Long.MAX_VALUE, state.getQueryRowCount());
                        Assert.assertEquals(Long.MAX_VALUE, state.getQueryCompileNanos());
                        Assert.assertEquals(Long.MAX_VALUE, state.getQueryElapsedNanos());
                        Assert.assertEquals(Long.MAX_VALUE, state.getQueryCountNanos());
                        Assert.assertEquals(Long.MAX_VALUE, state.getQueryClientWaitNanos());

                        final long qwpStart = buf + QwpEgressFrameWriter.WS_HEADER_RESERVATION;
                        final long bodyStart = QwpEgressFrameWriter.writeMessageHeader(qwpStart, QwpConstants.VERSION, (byte) 0, 0, 0);
                        final long bodyEnd = QwpEgressUpgradeProcessor.writeResultEndBody(
                                bodyStart, state, Long.MAX_VALUE, Long.MAX_VALUE, Long.MAX_VALUE
                        );
                        final String msg = "rowCount=" + isRowCountRequested + ", stats=" + isStatsRequested
                                + ", designatedTimestamp=" + isDesignatedTimestampRequested;
                        Assert.assertEquals(
                                msg,
                                QwpEgressFrameWriter.WS_HEADER_RESERVATION + QwpConstants.HEADER_SIZE + 1 + 8 + 9 + 9
                                        + (isRowCountRequested ? 9 : 0) + (isStatsRequested ? 4 * 9 + 1 : 0)
                                        + (isDesignatedTimestampRequested ? 4 : 0),
                                bodyEnd - buf
                        );
                        Assert.assertTrue(
                                msg,
                                bodyEnd - buf <= QwpEgressUpgradeProcessor.resultEndWorstCase(
                                        isRowCountRequested, isStatsRequested, isDesignatedTimestampRequested, 0
                                )
                        );
                        if (isDesignatedTimestampRequested) {
                            // the last trailer, as a little-endian i32
                            Assert.assertEquals(msg, QwpConstants.MAX_COLUMNS_PER_TABLE - 1, Unsafe.getInt(bodyEnd - Integer.BYTES));
                        }
                    }
                }
            } finally {
                Unsafe.free(buf, bufSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    /**
     * The {@code service_account} trailer of {@code QUERY_FLAG_SERVICE_ACCOUNT}
     * ends RESULT_END, behind the trailers of the other flags: the UTF-8 length
     * of the account the connection runs as, as a varint, and its UTF-8 bytes.
     * A connection that runs as its principal reports an empty name, and a
     * request without the flag gets no trailer.
     */
    @Test
    public void testServiceAccountTrailerEndsResultEnd() throws Exception {
        assertMemoryLeak(() -> {
            // null: the principal; a name of 2-, 3- and 4-byte UTF-8 characters; a
            // name of 200 bytes, whose length takes a 2-byte varint
            final String[] accounts = {null, "sa", "s\u00e9rvice_\u20ac_\uD834\uDD1E", "n".repeat(200)};
            final int bufSize = 512;
            final long buf = Unsafe.malloc(bufSize, MemoryTag.NATIVE_DEFAULT);
            try {
                for (String account : accounts) {
                    final byte[] utf8 = account != null ? account.getBytes(StandardCharsets.UTF_8) : new byte[0];
                    final int trailerSize = QwpVarint.encodedLength(utf8.length) + utf8.length;
                    Assert.assertEquals(account, trailerSize, QwpEgressFrameWriter.serviceAccountSize(account));
                    for (int details = 0; details < 4; details++) {
                        final boolean isServiceAccountRequested = (details & 1) != 0;
                        final boolean isDesignatedTimestampRequested = (details & 2) != 0;
                        try (QwpEgressProcessorState state = new QwpEgressProcessorState(configuration, clock)) {
                            state.of(-1, new AllowAllSecurityContext() {
                                @Override
                                public CharSequence getAssumedServiceAccount() {
                                    return account;
                                }
                            });
                            state.beginQuery();
                            state.setQueryDetails(
                                    (isServiceAccountRequested ? QwpEgressMsgKind.QUERY_FLAG_SERVICE_ACCOUNT : 0)
                                            | (isDesignatedTimestampRequested ? QwpEgressMsgKind.QUERY_FLAG_DESIGNATED_TIMESTAMP : 0),
                                    Long.MAX_VALUE
                            );
                            // nothing recorded: the account the connection runs as
                            Assert.assertEquals(account, state.getQueryServiceAccount());
                            state.setQueryDesignatedTimestamp(3);

                            final long qwpStart = buf + QwpEgressFrameWriter.WS_HEADER_RESERVATION;
                            final long bodyStart = QwpEgressFrameWriter.writeMessageHeader(qwpStart, QwpConstants.VERSION, (byte) 0, 0, 0);
                            final long bodyEnd = QwpEgressUpgradeProcessor.writeResultEndBody(bodyStart, state, 7, 1, 2);
                            final String msg = "account=" + account + ", serviceAccount=" + isServiceAccountRequested
                                    + ", designatedTimestamp=" + isDesignatedTimestampRequested;
                            // msg_kind, request_id, then final_seq and total_rows of a byte each
                            long p = bodyStart + 1 + 8 + 1 + 1;
                            if (isDesignatedTimestampRequested) {
                                Assert.assertEquals(msg, 3, Unsafe.getInt(p));
                                p += Integer.BYTES;
                            }
                            if (isServiceAccountRequested) {
                                final QwpVarint.DecodeResult length = new QwpVarint.DecodeResult();
                                QwpVarint.decode(p, bodyEnd, length);
                                Assert.assertEquals(msg, utf8.length, length.value);
                                p += length.bytesRead;
                                for (byte b : utf8) {
                                    Assert.assertEquals(msg, b, Unsafe.getByte(p++));
                                }
                            }
                            Assert.assertEquals(msg, p, bodyEnd);
                            Assert.assertTrue(msg, bodyEnd - buf <= QwpEgressUpgradeProcessor.resultEndWorstCase(
                                    false, false, isDesignatedTimestampRequested, isServiceAccountRequested ? trailerSize : 0
                            ));
                        }
                    }
                }
            } finally {
                Unsafe.free(buf, bufSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    /**
     * A lone surrogate, which a valid UTF-16 name does not hold, takes the three
     * bytes the writer of the error message also gives it, so the trailer's
     * length matches its bytes.
     */
    @Test
    public void testServiceAccountTrailerOfLoneSurrogates() throws Exception {
        assertMemoryLeak(() -> {
            // {name, its bytes}: a high surrogate at the end, one followed by
            // another char, and a low surrogate
            final Object[][] cases = {
                    {"a\uD800", new byte[]{'a', (byte) 0xED, (byte) 0xA0, (byte) 0x80}},
                    {"\uD800x", new byte[]{(byte) 0xED, (byte) 0xA0, (byte) 0x80, 'x'}},
                    {"\uDC00", new byte[]{(byte) 0xED, (byte) 0xB0, (byte) 0x80}},
            };
            final int bufSize = 16;
            final long buf = Unsafe.malloc(bufSize, MemoryTag.NATIVE_DEFAULT);
            try {
                for (Object[] c : cases) {
                    final String name = (String) c[0];
                    final byte[] expected = (byte[]) c[1];
                    Assert.assertEquals(name, 1 + expected.length, QwpEgressFrameWriter.serviceAccountSize(name));
                    final long end = QwpEgressFrameWriter.writeServiceAccount(buf, name);
                    Assert.assertEquals(name, 1 + expected.length, end - buf);
                    Assert.assertEquals(name, expected.length, Unsafe.getByte(buf));
                    for (int i = 0; i < expected.length; i++) {
                        Assert.assertEquals(name + " byte " + i, expected[i], Unsafe.getByte(buf + 1 + i));
                    }
                }
            } finally {
                Unsafe.free(buf, bufSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    /**
     * The {@code service_account} trailer reports the account the request
     * recorded it runs as, not the one its security context runs as when the
     * trailer goes out: a context can drop the account by itself while the
     * query runs, as Enterprise's does when the node switches role. The next
     * request reports the account the connection runs as until it records its
     * own.
     */
    @Test
    public void testServiceAccountTrailerReportsTheAccountTheQueryRanAs() throws Exception {
        assertMemoryLeak(() -> {
            final String[] assumed = {"sa"};
            final int bufSize = 64;
            final long buf = Unsafe.malloc(bufSize, MemoryTag.NATIVE_DEFAULT);
            try (QwpEgressProcessorState state = new QwpEgressProcessorState(configuration, clock)) {
                state.of(-1, new AllowAllSecurityContext() {
                    @Override
                    public CharSequence getAssumedServiceAccount() {
                        return assumed[0];
                    }
                });
                state.beginQuery();
                state.setQueryDetails(QwpEgressMsgKind.QUERY_FLAG_SERVICE_ACCOUNT, Long.MAX_VALUE);
                state.recordQueryServiceAccount();
                // the context drops the account while the query runs
                assumed[0] = null;
                Assert.assertEquals("sa", writeResultEndServiceAccount(state, buf));

                state.beginQuery();
                state.setQueryDetails(QwpEgressMsgKind.QUERY_FLAG_SERVICE_ACCOUNT, Long.MAX_VALUE);
                Assert.assertEquals("", writeResultEndServiceAccount(state, buf));
                assumed[0] = "sb";
                Assert.assertEquals("sb", writeResultEndServiceAccount(state, buf));
                state.recordQueryServiceAccount();
                assumed[0] = "sc";
                Assert.assertEquals("sb", writeResultEndServiceAccount(state, buf));
            } finally {
                Unsafe.free(buf, bufSize, MemoryTag.NATIVE_DEFAULT);
            }
        });
    }

    @Test
    public void testRowCountOfDrainedCursorIsSkippedPlusStreamed() {
        try (QwpEgressProcessorState state = new QwpEgressProcessorState(configuration, clock)) {
            state.beginQuery();
            state.setQueryDetails(QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS, Long.MAX_VALUE);
            state.onRowWindowRowsSkipped(3);
            state.onRowWindowRowsAppended(16_384);
            state.onRowWindowRowsAppended(5);
            Assert.assertTrue(state.isRowCountPending());
            clock.ticks = 42;
            clock.step = 9;
            // the drained cursor is not consulted: there is none on state
            state.computeQueryRowCount(true, null);
            Assert.assertEquals(3 + 16_384 + 5, state.getQueryRowCount());
            // nothing was left to count, so no count time, as on /exec
            Assert.assertEquals(0, state.getQueryCountNanos());
            Assert.assertFalse(state.isRowCountPending());
        }
    }

    @Test
    public void testRowCountOfEmptyResult() {
        try (QwpEgressProcessorState state = new QwpEgressProcessorState(configuration, clock)) {
            state.beginQuery();
            state.setQueryDetails(QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS, Long.MAX_VALUE);
            state.onRowWindowRowsAppended(0);
            state.computeQueryRowCount(true, null);
            Assert.assertEquals(0, state.getQueryRowCount());
        }
    }

    @Test
    public void testRowCountWhenWindowEndsBeforeCursorOfKnownSize() {
        try (QwpEgressProcessorState state = new QwpEgressProcessorState(configuration, clock)) {
            state.beginQuery();
            state.setQueryDetails(QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS, 2);
            final CountingCursor cursor = new CountingCursor(1_000, 997);
            state.beginStreaming(1, null, cursor, 1, 0, null, CompiledQuery.SELECT, false);
            state.onRowWindowRowsSkipped(1);
            state.onRowWindowRowsAppended(2);
            Assert.assertEquals(0, state.getRowWindowRemaining());
            clock.ticks = 1_000;
            clock.step = 40;
            state.computeQueryRowCount(false, null);
            // a cursor that knows its size is not read to the end
            Assert.assertEquals(1_000, state.getQueryRowCount());
            Assert.assertEquals(0, cursor.hasNextCalls);
            // asking the cursor for its size counts the rows past the window
            Assert.assertEquals(40, state.getQueryCountNanos());
            state.endStreaming();
            Assert.assertTrue(cursor.isClosed);
            Assert.assertEquals("the count outlives the cursor", 1_000, state.getQueryRowCount());
        }
    }

    @Test
    public void testRowCountWhenWindowEndsBeforeCursorOfUnknownSize() {
        try (QwpEgressProcessorState state = new QwpEgressProcessorState(configuration, clock)) {
            state.beginQuery();
            state.setQueryDetails(QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS, 2);
            final CountingCursor cursor = new CountingCursor(-1, 997);
            state.beginStreaming(1, null, cursor, 1, 0, null, CompiledQuery.SELECT, false);
            state.onRowWindowRowsSkipped(1);
            state.onRowWindowRowsAppended(2);
            clock.ticks = 1_000;
            clock.step = 250;
            state.computeQueryRowCount(false, null);
            Assert.assertEquals(1 + 2 + 997, state.getQueryRowCount());
            Assert.assertEquals("calculateSize() reads the rest of the cursor", 998, cursor.hasNextCalls);
            Assert.assertEquals(250, state.getQueryCountNanos());
            state.endStreaming();
        }
    }

    @Test
    public void testRowWindowNarrowsWithAppendedRows() {
        try (QwpEgressProcessorState state = new QwpEgressProcessorState(configuration, clock)) {
            state.beginQuery();
            Assert.assertEquals("no window until the request decodes", Long.MAX_VALUE, state.getRowWindowRemaining());
            state.setQueryDetails(QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS, 10);
            state.onRowWindowRowsAppended(4);
            Assert.assertEquals(6, state.getRowWindowRemaining());
            state.onRowWindowRowsAppended(0);
            Assert.assertEquals(6, state.getRowWindowRemaining());
            state.onRowWindowRowsAppended(6);
            Assert.assertEquals(0, state.getRowWindowRemaining());
        }
    }

    private static int allDetailFlags() {
        return QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION | QwpEgressMsgKind.QUERY_FLAG_STATS
                | QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS | QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS
                | QwpEgressMsgKind.QUERY_FLAG_DESIGNATED_TIMESTAMP | QwpEgressMsgKind.QUERY_FLAG_OMIT_BINARY_VALUES
                | QwpEgressMsgKind.QUERY_FLAG_SERVICE_ACCOUNT;
    }

    private static void assertNoDetails(QwpEgressProcessorState state) {
        Assert.assertFalse(state.isErrorPositionRequested());
        Assert.assertFalse(state.isStatsRequested());
        Assert.assertFalse(state.isRowCountRequested());
        Assert.assertFalse(state.isRowCountPending());
        Assert.assertFalse(state.isDesignatedTimestampRequested());
        Assert.assertEquals(QwpEgressMsgKind.NO_DESIGNATED_TIMESTAMP, state.getQueryDesignatedTimestamp());
        Assert.assertFalse(state.isBinaryValueOmissionRequested());
        Assert.assertFalse(state.isServiceAccountRequested());
        Assert.assertFalse(state.isQueryJitCompiled());
        Assert.assertEquals(0, state.getQueryCompileNanos());
        Assert.assertEquals(0, state.getQueryCountNanos());
        Assert.assertEquals(0, state.getQueryClientWaitNanos());
        Assert.assertEquals(-1, state.getQueryRowCount());
        Assert.assertEquals(Long.MAX_VALUE, state.getRowWindowRemaining());
    }

    // Writes the RESULT_END of a request whose only trailer is service_account into
    // buf, and returns the account the trailer reports.
    private static String writeResultEndServiceAccount(QwpEgressProcessorState state, long buf) throws QwpParseException {
        final long qwpStart = buf + QwpEgressFrameWriter.WS_HEADER_RESERVATION;
        final long bodyStart = QwpEgressFrameWriter.writeMessageHeader(qwpStart, QwpConstants.VERSION, (byte) 0, 0, 0);
        final long bodyEnd = QwpEgressUpgradeProcessor.writeResultEndBody(bodyStart, state, 7, 1, 2);
        // msg_kind, request_id, then final_seq and total_rows of a byte each
        long p = bodyStart + 1 + 8 + 1 + 1;
        final QwpVarint.DecodeResult length = new QwpVarint.DecodeResult();
        QwpVarint.decode(p, bodyEnd, length);
        p += length.bytesRead;
        Assert.assertEquals("bytes after service_account", bodyEnd, p + length.value);
        final byte[] utf8 = new byte[(int) length.value];
        for (int i = 0; i < utf8.length; i++) {
            utf8[i] = Unsafe.getByte(p + i);
        }
        return new String(utf8, StandardCharsets.UTF_8);
    }

    /**
     * A cursor with {@code rows} rows left after the window and a fixed
     * {@code size()}, counting how often it is read.
     */
    private static final class CountingCursor implements RecordCursor {
        private final long size;
        private long rows;
        private int hasNextCalls;
        private boolean isClosed;

        private CountingCursor(long size, long rows) {
            this.size = size;
            this.rows = rows;
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
            while (hasNext()) {
                counter.inc();
            }
        }

        @Override
        public void close() {
            isClosed = true;
        }

        @Override
        public Record getRecord() {
            return null;
        }

        @Override
        public Record getRecordB() {
            return null;
        }

        @Override
        public boolean hasNext() {
            hasNextCalls++;
            if (rows > 0) {
                rows--;
                return true;
            }
            return false;
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public void recordAt(Record record, long atRowId) {
        }

        @Override
        public long size() {
            return size;
        }

        @Override
        public void toTop() {
        }
    }

    /**
     * A clock that reads {@code ticks}, then moves it on by {@code step}.
     */
    private static final class ManualClock implements NanosecondClock {
        private long step;
        private long ticks;

        @Override
        public long getTicks() {
            final long now = ticks;
            ticks += step;
            return now;
        }
    }
}
