package io.questdb.test.cairo.mv;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.file.AppendableBlock;
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.file.BlockFileWriter;
import io.questdb.cairo.mv.MatViewColumnMapping;
import io.questdb.cairo.mv.MatViewDefinition;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.cairo.mv.MatViewStateReader;
import io.questdb.cairo.mv.MatViewStateStore;
import io.questdb.cairo.mv.NoOpMatViewStateStore;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.TableRecordMetadata;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.SqlException;
import io.questdb.std.FilesFacade;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.TestTimestampType;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.junit.Assert.*;

@RunWith(Parameterized.class)
public class MatViewStateTest extends AbstractCairoTest {
    private final TestTimestampType timestampType;

    public MatViewStateTest(TestTimestampType timestampType) {
        this.timestampType = timestampType;
    }

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> testParams() {
        return Arrays.asList(new Object[][]{
                {TestTimestampType.MICRO}, {TestTimestampType.NANO}
        });
    }

    @Test
    public void testAcceptedBackfillFrontierConcurrentAdvance() throws Exception {
        // Commit threads raise the accepted-backfill frontier at once: the CAS max keeps the highest anchor any of them
        // recorded, whichever thread wins each round.
        final MatViewState state = new MatViewState(new MatViewDefinition(), null);
        final int threadCount = 4;
        final int advanceCount = 100_000;
        final CyclicBarrier start = new CyclicBarrier(threadCount);
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final ObjList<Thread> threads = new ObjList<>();
        for (int t = 0; t < threadCount; t++) {
            final int threadId = t;
            final Thread thread = new Thread(() -> {
                try {
                    start.await();
                    // interleaved, ascending anchors: the threads keep overtaking each other
                    for (int i = 0; i < advanceCount; i++) {
                        state.advanceAcceptedBackfillFrontier((long) i * threadCount + threadId);
                    }
                } catch (Throwable th) {
                    failure.compareAndSet(null, th);
                }
            });
            threads.add(thread);
            thread.start();
        }
        for (int t = 0; t < threadCount; t++) {
            threads.getQuick(t).join();
        }
        assertNull(failure.get());
        assertEquals((long) advanceCount * threadCount - 1, state.getAcceptedBackfillFrontier());
    }

    @Test
    public void testAcceptedBackfillFrontierIsMonotonic() throws Exception {
        // The commit-time check raises the accepted-backfill frontier as a CAS max that a lower anchor never lowers.
        // It lives in memory only: a state loaded from a state file that holds a backfill frontier starts without it.
        assertMemoryLeak(() -> {
            final MatViewState state = new MatViewState(new MatViewDefinition(), null);
            assertEquals(Long.MIN_VALUE, state.getAcceptedBackfillFrontier());
            state.advanceAcceptedBackfillFrontier(5);
            assertEquals(5, state.getAcceptedBackfillFrontier());
            state.advanceAcceptedBackfillFrontier(3);
            assertEquals(5, state.getAcceptedBackfillFrontier());
            state.advanceAcceptedBackfillFrontier(7);
            assertEquals(7, state.getAcceptedBackfillFrontier());
            // the persisted backfill frontier is a separate value
            assertEquals(Long.MIN_VALUE, state.getBackfillFrontier());

            execute("create table base_tok (ts timestamp) timestamp(ts) partition by DAY WAL");
            final TableToken token = engine.verifyTableName("base_tok");
            try (Path path = new Path(); BlockFileWriter writer = new BlockFileWriter(configuration.getFilesFacade(), configuration.getCommitMode())) {
                path.of(configuration.getDbRoot()).concat("mv_state_with_frontier").$();
                configuration.getFilesFacade().touch(path.$());
                writer.of(path.$());
                MatViewState.append(1_000L, 7L, false, null, Numbers.LONG_NULL, null, -1, 1_234L, 1_000L, 1, writer);
                final MatViewStateReader stateReader = new MatViewStateReader();
                try (BlockFileReader reader = new BlockFileReader(configuration)) {
                    reader.of(path.$());
                    stateReader.of(reader, token);
                }
                final MatViewState loaded = new MatViewState(new MatViewDefinition(), null);
                loaded.initFromReader(stateReader);
                assertEquals(1_234L, loaded.getBackfillFrontier());
                assertEquals(Long.MIN_VALUE, loaded.getAcceptedBackfillFrontier());
                assertEquals(Numbers.LONG_NULL, loaded.getRunningRefreshFrozenBoundaryFloor());
            }
        });
    }

    @Test
    public void testBackfillBucketEndRoundTrip() throws Exception {
        // The frozen-zone block ends with the applied backfill bucket end, which earlier builds did not write. A file
        // with the field loads it; a reused reader resets it for a file whose frozen-zone block ends before it, and
        // reads the floor's limit only from a block that holds it (a block's length counts its 8-byte header).
        assertMemoryLeak(() -> {
            execute("create table base_tok (ts timestamp) timestamp(ts) partition by DAY WAL");
            final TableToken token = engine.verifyTableName("base_tok");
            final FilesFacade ff = configuration.getFilesFacade();
            final int commitMode = configuration.getCommitMode();
            try (Path path = new Path(); BlockFileReader br = new BlockFileReader(configuration)) {
                path.of(configuration.getDbRoot());
                final int rootLen = path.size();
                final MatViewStateReader reader = new MatViewStateReader();

                writeStateFile(ff, commitMode, path.trimTo(rootLen).concat("mv_bucket_end").$(), writer ->
                        MatViewState.append(1_000L, 7L, false, null, 50L, null, -1, 1_234L, 1_000L, 1, 5_678L, 3, null, writer)
                );
                br.of(path.$());
                reader.of(br, token);
                assertEquals(5_678L, reader.getBackfillBucketEnd());
                assertEquals(1_234L, reader.getBackfillFrontier());
                assertEquals(1, reader.getFrozenBoundaryLimitHoursOrMonths());
                assertEquals(3, reader.getBaseTableId());
                final MatViewState loaded = new MatViewState(new MatViewDefinition(), null);
                loaded.initFromReader(reader);
                assertEquals(5_678L, loaded.getBackfillBucketEnd());
                assertEquals(5_678L, loaded.getPersistedBackfillBucketEnd());
                assertEquals(Long.MIN_VALUE, loaded.getAcceptedBackfillBucketEnd());
                // the reader-based append carries the field
                writeStateFile(ff, commitMode, path.trimTo(rootLen).concat("mv_bucket_end_copy").$(), writer -> MatViewState.append(reader, writer));
                br.of(path.$());
                assertEquals(5_678L, new MatViewStateReader().of(br, token).getBackfillBucketEnd());

                // the overloads without the field write none
                writeStateFile(ff, commitMode, path.trimTo(rootLen).concat("mv_no_bucket_end").$(), writer ->
                        MatViewState.append(1_000L, 7L, false, null, 50L, null, -1, 1_234L, 1_000L, 1, writer)
                );
                br.of(path.$());
                reader.of(br, token);
                assertEquals(Long.MIN_VALUE, reader.getBackfillBucketEnd());
                assertEquals(1_234L, reader.getBackfillFrontier());

                // a frozen-zone block of an earlier build: frontier, floor and the floor's limit
                writeStateFile(ff, commitMode, path.trimTo(rootLen).concat("mv_three_fields").$(), writer -> {
                    appendFirstBlock(writer);
                    final AppendableBlock block = writer.append();
                    block.putLong(2_222L);
                    block.putLong(1_111L);
                    block.putInt(24);
                    block.commit(MatViewState.MAT_VIEW_STATE_FORMAT_EXTRA_FROZEN_MSG_TYPE);
                    writer.commit();
                });
                br.of(path.$());
                reader.of(br, token);
                assertEquals(2_222L, reader.getBackfillFrontier());
                assertEquals(1_111L, reader.getFrozenBoundaryFloor());
                assertEquals(24, reader.getFrozenBoundaryLimitHoursOrMonths());
                assertEquals(Long.MIN_VALUE, reader.getBackfillBucketEnd());
                reader.ofFrozenZoneOverlay(br);
                assertEquals(Long.MIN_VALUE, reader.getBackfillBucketEnd());

                // a frozen-zone block of the earliest build: frontier and floor only
                writeStateFile(ff, commitMode, path.trimTo(rootLen).concat("mv_two_fields").$(), writer -> {
                    appendFirstBlock(writer);
                    final AppendableBlock block = writer.append();
                    block.putLong(3_333L);
                    block.putLong(1_111L);
                    block.commit(MatViewState.MAT_VIEW_STATE_FORMAT_EXTRA_FROZEN_MSG_TYPE);
                    appendBaseTableBlock(writer);
                    writer.commit();
                });
                br.of(path.$());
                reader.of(br, token);
                assertEquals(3_333L, reader.getBackfillFrontier());
                assertEquals(0, reader.getFrozenBoundaryLimitHoursOrMonths());
                assertEquals(Long.MIN_VALUE, reader.getBackfillBucketEnd());
                assertEquals(9, reader.getBaseTableId());

                // the overlay reads the field from a file that holds it, and resets it for a file without the block
                br.of(path.trimTo(rootLen).concat("mv_bucket_end").$());
                reader.ofFrozenZoneOverlay(br);
                assertEquals(5_678L, reader.getBackfillBucketEnd());
                writeStateFile(ff, commitMode, path.trimTo(rootLen).concat("mv_no_frozen_block").$(), writer -> {
                    appendFirstBlock(writer);
                    writer.commit();
                });
                br.of(path.$());
                reader.ofFrozenZoneOverlay(br);
                assertEquals(Long.MIN_VALUE, reader.getBackfillBucketEnd());
                assertEquals(Long.MIN_VALUE, reader.getBackfillFrontier());

                // clear() resets it too
                br.of(path.trimTo(rootLen).concat("mv_bucket_end").$());
                reader.of(br, token);
                reader.clear();
                assertEquals(Long.MIN_VALUE, reader.getBackfillBucketEnd());
            }
        });
    }

    @Test
    public void testHasTruncateKeptIntervalsRoundTrip() throws Exception {
        // The intervals block ends with hasTruncateKeptIntervals, which earlier builds did not write.
        // A file with the flag loads it; a legacy block without it defaults to false; reader-based append preserves
        // it; clear() resets it; and initFromReader clears it when intervals are empty.
        assertMemoryLeak(() -> {
            execute("create table base_tok (ts timestamp) timestamp(ts) partition by DAY WAL");
            final TableToken token = engine.verifyTableName("base_tok");
            final FilesFacade ff = configuration.getFilesFacade();
            final int commitMode = configuration.getCommitMode();
            final LongList intervals = new LongList();
            intervals.add(100L, 200L);
            try (Path path = new Path(); BlockFileReader br = new BlockFileReader(configuration)) {
                path.of(configuration.getDbRoot());
                final int rootLen = path.size();
                final MatViewStateReader reader = new MatViewStateReader();

                writeStateFile(ff, commitMode, path.trimTo(rootLen).concat("mv_trunc_kept_true").$(), writer ->
                        MatViewState.append(1_000L, 7L, false, null, 50L, intervals, 9L, Long.MIN_VALUE, Numbers.LONG_NULL, 0, Long.MIN_VALUE, 3, null, true, writer)
                );
                br.of(path.$());
                reader.of(br, token);
                assertTrue(reader.hasTruncateKeptIntervals());
                final MatViewState loadedTrue = new MatViewState(new MatViewDefinition(), null);
                loadedTrue.initFromReader(reader);
                assertTrue(loadedTrue.hasTruncateKeptIntervals());

                // reader-based append preserves the flag
                writeStateFile(ff, commitMode, path.trimTo(rootLen).concat("mv_trunc_kept_copy").$(), writer -> MatViewState.append(reader, writer));
                br.of(path.$());
                assertTrue(new MatViewStateReader().of(br, token).hasTruncateKeptIntervals());

                // flag false round-trips as false even with non-empty intervals
                writeStateFile(ff, commitMode, path.trimTo(rootLen).concat("mv_trunc_kept_false").$(), writer ->
                        MatViewState.append(1_000L, 7L, false, null, 50L, intervals, 9L, Long.MIN_VALUE, Numbers.LONG_NULL, 0, Long.MIN_VALUE, 3, null, false, writer)
                );
                br.of(path.$());
                reader.of(br, token);
                assertFalse(reader.hasTruncateKeptIntervals());
                final MatViewState loadedFalse = new MatViewState(new MatViewDefinition(), null);
                loadedFalse.initFromReader(reader);
                assertFalse(loadedFalse.hasTruncateKeptIntervals());

                // empty intervals never leave hasTruncateKeptIntervals true on MatViewState
                writeStateFile(ff, commitMode, path.trimTo(rootLen).concat("mv_trunc_kept_empty").$(), writer ->
                        MatViewState.append(1_000L, 7L, false, null, 50L, null, -1L, Long.MIN_VALUE, Numbers.LONG_NULL, 0, Long.MIN_VALUE, 3, null, true, writer)
                );
                br.of(path.$());
                reader.of(br, token);
                assertTrue(reader.hasTruncateKeptIntervals());
                final MatViewState loadedEmpty = new MatViewState(new MatViewDefinition(), null);
                loadedEmpty.initFromReader(reader);
                assertFalse(loadedEmpty.hasTruncateKeptIntervals());

                // 3-arg appendRefreshIntervals defaults hasTruncateKeptIntervals to false
                writeStateFile(ff, commitMode, path.trimTo(rootLen).concat("mv_trunc_kept_3arg").$(), writer -> {
                    appendFirstBlock(writer);
                    final AppendableBlock block = writer.append();
                    MatViewState.appendRefreshIntervals(intervals, 9L, block);
                    block.commit(MatViewState.MAT_VIEW_STATE_FORMAT_EXTRA_INTERVALS_MSG_TYPE);
                    writer.commit();
                });
                br.of(path.$());
                reader.of(br, token);
                assertFalse(reader.hasTruncateKeptIntervals());
                assertEquals(2, reader.getRefreshIntervals().size());

                // legacy intervals block without the trailing flag defaults to false
                writeStateFile(ff, commitMode, path.trimTo(rootLen).concat("mv_trunc_kept_legacy").$(), writer -> {
                    appendFirstBlock(writer);
                    final AppendableBlock block = writer.append();
                    block.putLong(9L);
                    block.putInt(2);
                    block.putLong(100L);
                    block.putLong(200L);
                    block.commit(MatViewState.MAT_VIEW_STATE_FORMAT_EXTRA_INTERVALS_MSG_TYPE);
                    writer.commit();
                });
                br.of(path.$());
                reader.of(br, token);
                assertFalse(reader.hasTruncateKeptIntervals());
                assertEquals(2, reader.getRefreshIntervals().size());

                // clear() resets the flag
                br.of(path.trimTo(rootLen).concat("mv_trunc_kept_true").$());
                reader.of(br, token);
                assertTrue(reader.hasTruncateKeptIntervals());
                reader.clear();
                assertFalse(reader.hasTruncateKeptIntervals());
            }
        });
    }

    @Test
    public void testBackfillBucketEndsAreMonotonic() {
        final MatViewState state = new MatViewState(new MatViewDefinition(), null);
        assertEquals(Long.MIN_VALUE, state.getAcceptedBackfillBucketEnd());
        assertEquals(Long.MIN_VALUE, state.getBackfillBucketEnd());
        state.advanceAcceptedBackfillBucketEnd(5);
        state.advanceAcceptedBackfillBucketEnd(3);
        assertEquals(5, state.getAcceptedBackfillBucketEnd());
        state.advanceAcceptedBackfillBucketEnd(7);
        assertEquals(7, state.getAcceptedBackfillBucketEnd());
        state.advanceBackfillBucketEnd(4);
        state.advanceBackfillBucketEnd(2);
        assertEquals(4, state.getBackfillBucketEnd());
        // the two values and the frontier anchors are separate
        assertEquals(7, state.getAcceptedBackfillBucketEnd());
        assertEquals(Long.MIN_VALUE, state.getAcceptedBackfillFrontier());
        assertEquals(Long.MIN_VALUE, state.getBackfillFrontier());
        assertEquals(Long.MIN_VALUE, state.getPersistedBackfillBucketEnd());
        state.setPersistedBackfillBucketEnd(4);
        assertEquals(4, state.getPersistedBackfillBucketEnd());
    }

    @Test
    public void testBackfillOpeningIsDefinitionAloneWithoutRecords() throws Exception {
        // With no SET REFRESH LIMIT on its way, the view's own REFRESH LIMIT decides: a limit in hours and one in
        // months, which the definition keeps negative, both open backfill. A pending record at or below the applied one
        // waits for nothing.
        assertMemoryLeak(() -> {
            final TableToken viewToken = createViewWithoutRefresh();
            final MatViewDefinition definition = engine.getDependentViewGraph().getViewDefinition(viewToken);
            assertNotNull(definition);
            assertEquals(0, definition.getRefreshLimitHoursOrMonths());
            final MatViewState state = new MatViewState(definition, null);
            assertFalse(state.isBackfillOpening());
            state.setViewDefinition(definition.updateRefreshLimit(1));
            assertTrue(state.isBackfillOpening());
            state.setViewDefinition(definition.updateRefreshLimit(-2));
            assertTrue(state.isBackfillOpening());
            state.setViewDefinition(definition);
            assertFalse(state.isBackfillOpening());
            state.recordWalAppliedSeqTxn(9);
            assertFalse(state.isBackfillOpening());
            state.recordPendingRefreshLimitSeqTxn(3);
            assertFalse(state.isBackfillOpening());
            state.recordPendingRefreshLimitSeqTxn(9);
            assertFalse(state.isBackfillOpening());
            state.recordPendingRefreshLimitSeqTxn(10);
            assertTrue(state.isBackfillOpening());
        });
    }

    @Test
    public void testColumnMappingSummaryCasTransitions() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE v (ts #TIMESTAMP, a INT, b INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken viewToken = engine.verifyTableName("v");
            try (
                    RecordCursorFactory q1 = select("SELECT timestamp_sequence('2024-01-01', 3_600_000_000) AS ts, 1 AS a, 2 AS b FROM long_sequence(1)");
                    RecordCursorFactory q2 = select("SELECT timestamp_sequence('2024-01-01', 3_600_000_000) AS ts, 1 AS a, 2 AS b, 3 AS extra_q FROM long_sequence(1)");
                    WalWriter walWriter = engine.getWalWriter(viewToken)
            ) {
                final TableRecordMetadata viewMeta = walWriter.getMetadata();
                final MatViewColumnMapping.Summary s1 = MatViewColumnMapping.summarize(q1.getMetadata(), viewMeta, false);
                final MatViewColumnMapping.Summary s2 = MatViewColumnMapping.summarize(q2.getMetadata(), viewMeta, false);

                // 1. Initial state and all 9 (D, V) quadrants for updateColumnMappingSummary
                final MatViewState state = new MatViewState(new MatViewDefinition(), null);
                assertNull(state.getColumnMappingSummary());
                // Boundary -1, 0
                assertTrue(state.updateColumnMappingSummary(s1, -1, 0));
                assertSame(s1, state.getColumnMappingSummary());
                // Advance to (D=5, V=5)
                assertTrue(state.updateColumnMappingSummary(s1, 5, 5));
                assertSame(s1, state.getColumnMappingSummary());
                // D < cur.D: rejected regardless of V (<, ==, >)
                assertFalse(state.updateColumnMappingSummary(s2, 4, 4));
                assertFalse(state.updateColumnMappingSummary(s2, 4, 5));
                assertFalse(state.updateColumnMappingSummary(s2, 4, 6));
                // D == cur.D, V < cur.V: rejected
                assertFalse(state.updateColumnMappingSummary(s2, 5, 4));
                // D > cur.D, V < cur.V: rejected
                assertFalse(state.updateColumnMappingSummary(s2, 6, 4));
                assertSame(s1, state.getColumnMappingSummary());
                // D == cur.D, V == cur.V: accepted
                assertTrue(state.updateColumnMappingSummary(s2, 5, 5));
                assertSame(s2, state.getColumnMappingSummary());
                // D == cur.D, V > cur.V: accepted
                assertTrue(state.updateColumnMappingSummary(s1, 5, 6));
                assertSame(s1, state.getColumnMappingSummary());
                // D > cur.D, V == cur.V: accepted
                assertTrue(state.updateColumnMappingSummary(s2, 6, 6));
                assertSame(s2, state.getColumnMappingSummary());
                // D > cur.D, V > cur.V: accepted (including Long.MAX_VALUE)
                assertTrue(state.updateColumnMappingSummary(s1, Long.MAX_VALUE, Long.MAX_VALUE));
                assertSame(s1, state.getColumnMappingSummary());

                // 2. publishAlterColumnMappingSummary: PUBLISHED, RETRY_STRUCTURE, SUPERSEDED (older D, compiled D, skipped D)
                final MatViewState alterState = new MatViewState(new MatViewDefinition(), null);
                assertEquals(MatViewState.ALTER_MAPPING_PUBLISHED, alterState.publishAlterColumnMappingSummary(s1, 10, 1));
                assertSame(s1, alterState.getColumnMappingSummary());
                // Same D, not compiled, same V -> PUBLISHED
                assertEquals(MatViewState.ALTER_MAPPING_PUBLISHED, alterState.publishAlterColumnMappingSummary(s2, 10, 1));
                assertSame(s2, alterState.getColumnMappingSummary());
                // Older D -> SUPERSEDED
                assertEquals(MatViewState.ALTER_MAPPING_SUPERSEDED, alterState.publishAlterColumnMappingSummary(s1, 9, 2));
                // Newer D, older V -> RETRY_STRUCTURE
                assertEquals(MatViewState.ALTER_MAPPING_RETRY_STRUCTURE, alterState.publishAlterColumnMappingSummary(s1, 11, 0));
                // Compile D=10 -> isCompiled=true -> delayed ALTER for D=10 is SUPERSEDED
                assertTrue(alterState.updateColumnMappingSummary(s1, 10, 1));
                assertEquals(MatViewState.ALTER_MAPPING_SUPERSEDED, alterState.publishAlterColumnMappingSummary(s2, 10, 1));
                assertSame(s1, alterState.getColumnMappingSummary());

                // 3. clearColumnMappingSummaryForAlterFallback: accepted vs superseded (older D, compiled D, skipped D)
                alterState.clearColumnMappingSummaryForAlterFallback(10); // compiled D -> ignored
                assertSame(s1, alterState.getColumnMappingSummary());
                alterState.clearColumnMappingSummaryForAlterFallback(9); // older D -> ignored
                assertSame(s1, alterState.getColumnMappingSummary());
                alterState.clearColumnMappingSummaryForAlterFallback(11); // newer D -> clears to null
                assertNull(alterState.getColumnMappingSummary());
                // Same D, not compiled -> accepted and clears to null
                assertEquals(MatViewState.ALTER_MAPPING_PUBLISHED, alterState.publishAlterColumnMappingSummary(s2, 12, 1));
                assertSame(s2, alterState.getColumnMappingSummary());
                alterState.clearColumnMappingSummaryForAlterFallback(12);
                assertNull(alterState.getColumnMappingSummary());

                // 4. recordAppliedColumnMappingDefinition: cur.D < applied vs cur.D >= applied vs duplicate applied
                final MatViewState wfState = new MatViewState(new MatViewDefinition(), null);
                assertTrue(wfState.updateColumnMappingSummary(s1, -1, 0));
                // cur.D (-1) < applied (5) -> clears summary, advances D=5, applied=5, isCompiled=false
                wfState.recordAppliedColumnMappingDefinition(5);
                assertNull(wfState.getColumnMappingSummary());
                // Duplicate / older applied (5, 4) -> no-op
                assertEquals(MatViewState.ALTER_MAPPING_PUBLISHED, wfState.publishAlterColumnMappingSummary(s2, 5, 0));
                wfState.recordAppliedColumnMappingDefinition(5);
                wfState.recordAppliedColumnMappingDefinition(4);
                assertSame(s2, wfState.getColumnMappingSummary());
                // cur.D (8) >= applied (7) -> preserves summary and D=8 while advancing applied=7
                assertEquals(MatViewState.ALTER_MAPPING_PUBLISHED, wfState.publishAlterColumnMappingSummary(s1, 8, 0));
                wfState.recordAppliedColumnMappingDefinition(7);
                assertSame(s1, wfState.getColumnMappingSummary());

                // 5. recordSkippedColumnMappingDefinition: publish-before-skip AND skip-before-publish
                // Publish-before-skip: cur.D=8 > applied=7 and 8 <= skipped=9 -> clears and reverts D=7
                wfState.recordSkippedColumnMappingDefinition(9);
                assertNull(wfState.getColumnMappingSummary());
                // Duplicate/lower skipped (9, 8) -> no-op
                wfState.recordSkippedColumnMappingDefinition(9);
                wfState.recordSkippedColumnMappingDefinition(8);
                // Late ALTER for skipped D=8 -> SUPERSEDED; fallback for skipped D=8 -> ignored
                assertEquals(MatViewState.ALTER_MAPPING_SUPERSEDED, wfState.publishAlterColumnMappingSummary(s2, 8, 0));
                wfState.clearColumnMappingSummaryForAlterFallback(8);
                // Refresh for skipped D=8 -> rejected; refresh for applied D=7 -> accepted!
                assertFalse(wfState.updateColumnMappingSummary(s2, 8, 0));
                assertTrue(wfState.updateColumnMappingSummary(s2, 7, 0));
                assertSame(s2, wfState.getColumnMappingSummary());
                // Skip-before-publish: advance skipped to 12 while cur.D=7 (== applied) -> preserves s2
                wfState.recordSkippedColumnMappingDefinition(12);
                assertSame(s2, wfState.getColumnMappingSummary());
                // Late ALTER for D=10 (7 < 10 <= 12) -> SUPERSEDED; D=13 (> 12) -> PUBLISHED
                assertEquals(MatViewState.ALTER_MAPPING_SUPERSEDED, wfState.publishAlterColumnMappingSummary(s1, 10, 0));
                assertSame(s2, wfState.getColumnMappingSummary());
                assertEquals(MatViewState.ALTER_MAPPING_PUBLISHED, wfState.publishAlterColumnMappingSummary(s1, 15, 0));
                assertSame(s1, wfState.getColumnMappingSummary());
                // Skip up to 13 while cur.D=15 (> applied=7 and > 13) -> preserves s1 and advances skipped=13
                wfState.recordSkippedColumnMappingDefinition(13);
                assertSame(s1, wfState.getColumnMappingSummary());
                assertEquals(MatViewState.ALTER_MAPPING_SUPERSEDED, wfState.publishAlterColumnMappingSummary(s2, 13, 0));

                // 6. ADD COLUMN (normal, Cross Case A, stale V) and DROP COLUMN (normal, stale V)
                final MatViewState ddlState = new MatViewState(new MatViewDefinition(), null);
                assertTrue(ddlState.updateColumnMappingSummary(s1, 5, 1));
                // Stale newStructureVersion <= cur.V -> ignored
                ddlState.updateColumnMappingSummaryOnAddColumn(s1, 5, viewMeta, "y", 1);
                assertSame(s1, ddlState.getColumnMappingSummary());
                // Normal ADD COLUMN at V=2, D=5
                ddlState.updateColumnMappingSummaryOnAddColumn(s1, 5, viewMeta, "y", 2);
                assertNotNull(ddlState.getColumnMappingSummary());
                assertEquals("y", ddlState.getColumnMappingSummary().getUnmappedViewColumns());
                assertEquals("", ddlState.getColumnMappingSummary().getIgnoredQueryColumns());
                // Cross Case A: ALTER ... AS advances D to 10 with s2 (has extra_q), then ADD COLUMN compiled at D=5 arrives at V=3
                assertEquals(MatViewState.ALTER_MAPPING_PUBLISHED, ddlState.publishAlterColumnMappingSummary(s2, 10, 2));
                ddlState.updateColumnMappingSummaryOnAddColumn(s1, 5, viewMeta, "z", 3);
                assertNotNull(ddlState.getColumnMappingSummary());
                assertEquals("z", ddlState.getColumnMappingSummary().getUnmappedViewColumns());
                assertEquals("extra_q", ddlState.getColumnMappingSummary().getIgnoredQueryColumns());
                // DROP COLUMN: stale V <= 3 ignored
                ddlState.updateColumnMappingSummaryOnDropColumn(viewMeta, "b", 3);
                assertEquals("extra_q", ddlState.getColumnMappingSummary().getIgnoredQueryColumns());
                // DROP COLUMN at V=4 transforms cur.summary preserving D=10
                ddlState.updateColumnMappingSummaryOnDropColumn(viewMeta, "b", 4);
                assertEquals("", ddlState.getColumnMappingSummary().getUnmappedViewColumns());
                assertEquals("b,extra_q", ddlState.getColumnMappingSummary().getIgnoredQueryColumns());

                // 7. Promote rehydration constructor seeding from viewDefinition.getSqlDefinitionSeqTxn()
                final MatViewDefinition def = new MatViewDefinition();
                def.init(
                        MatViewDefinition.REFRESH_TYPE_IMMEDIATE,
                        false,
                        timestampType.getTimestampType(),
                        viewToken,
                        "SELECT ts, a, b FROM v SAMPLE BY 1h",
                        "v",
                        1,
                        'h',
                        null,
                        null,
                        0,
                        0,
                        (char) 0,
                        Numbers.LONG_NULL,
                        null,
                        0,
                        (char) 0,
                        0,
                        (char) 0,
                        false
                );
                final MatViewDefinition updatedDef = def.updateSql("v", "SELECT ts, a, b FROM v SAMPLE BY 1h", timestampType.getTimestampType(), 5);
                assertEquals(5, updatedDef.getSqlDefinitionSeqTxn());
                final MatViewState promoted = new MatViewState(updatedDef, null);
                assertNull(promoted.getColumnMappingSummary());
                // Skipping WAL transactions past 5 must NOT mark the already-applied definition 5 as skipped
                promoted.recordSkippedColumnMappingDefinition(10);
                assertTrue(promoted.updateColumnMappingSummary(s1, 5, 0));
                assertSame(s1, promoted.getColumnMappingSummary());
                // Older definition 4 is rejected; skipped definition 8 is rejected; newer definition 11 is accepted
                assertFalse(promoted.updateColumnMappingSummary(s2, 4, 0));
                assertFalse(promoted.updateColumnMappingSummary(s2, 8, 0));
                assertTrue(promoted.updateColumnMappingSummary(s2, 11, 0));
                assertSame(s2, promoted.getColumnMappingSummary());
            }
        });
    }

    @Test
    public void testColumnMappingSummaryConcurrentCasContention() throws Exception {
        assertMemoryLeak(() -> {
            executeWithRewriteTimestamp("CREATE TABLE v_cas (ts #TIMESTAMP, a INT, b INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            final TableToken viewToken = engine.verifyTableName("v_cas");
            try (
                    RecordCursorFactory q1 = select("SELECT timestamp_sequence('2024-01-01', 3_600_000_000) AS ts, 1 AS a, 2 AS b FROM long_sequence(1)");
                    WalWriter walWriter = engine.getWalWriter(viewToken)
            ) {
                final TableRecordMetadata viewMeta = walWriter.getMetadata();
                final MatViewColumnMapping.Summary s1 = MatViewColumnMapping.summarize(q1.getMetadata(), viewMeta, false);
                final MatViewState state = new MatViewState(new MatViewDefinition(), null);

                final int threadCount = 4;
                final int iterations = 20_000;
                final CyclicBarrier start = new CyclicBarrier(threadCount);
                final AtomicReference<Throwable> failure = new AtomicReference<>();
                final ObjList<Thread> threads = new ObjList<>();
                for (int t = 0; t < threadCount; t++) {
                    final int tid = t;
                    final Thread thread = new Thread(() -> {
                        try {
                            start.await();
                            for (int i = 1; i <= iterations; i++) {
                                final long seq = (long) i * threadCount + tid;
                                switch ((i + tid) % 7) {
                                    case 0 -> state.updateColumnMappingSummary(s1, seq, seq);
                                    case 1 -> state.publishAlterColumnMappingSummary(s1, seq + 1, seq);
                                    case 2 -> state.clearColumnMappingSummaryForAlterFallback(seq + 1);
                                    case 3 -> state.recordAppliedColumnMappingDefinition(seq);
                                    case 4 -> state.recordSkippedColumnMappingDefinition(seq);
                                    case 5 ->
                                            state.updateColumnMappingSummaryOnAddColumn(s1, seq, viewMeta, "y", seq + 1);
                                    default -> state.updateColumnMappingSummaryOnDropColumn(viewMeta, "b", seq + 1);
                                }
                            }
                        } catch (Throwable th) {
                            failure.compareAndSet(null, th);
                        }
                    });
                    threads.add(thread);
                    thread.start();
                }
                for (int t = 0; t < threadCount; t++) {
                    threads.getQuick(t).join();
                }
                assertNull(failure.get());
                // Final advance at highest version succeeds cleanly
                final long maxVersion = (long) (iterations + 2) * threadCount;
                assertTrue(state.updateColumnMappingSummary(s1, maxVersion, maxVersion));
                assertSame(s1, state.getColumnMappingSummary());
            }
        });
    }

    @Test
    public void testCopyRefreshIntervalsWithoutLatch() throws Exception {
        // A reader without the latch gets the cache as one of the latch holder's changes left it, never a part of one.
        final MatViewState state = new MatViewState(new MatViewDefinition(), null);
        final int copyCount = 20_000;
        final AtomicBoolean isDone = new AtomicBoolean();
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final CyclicBarrier start = new CyclicBarrier(2);
        final Thread latchHolder = new Thread(() -> {
            try {
                final LongList intervals = new LongList();
                start.await();
                for (int i = 1; !isDone.get(); i++) {
                    // the size gives the only value a list of this size holds
                    intervals.clear();
                    final int size = 2 * (i % 100 + 1);
                    for (int j = 0; j < size; j++) {
                        intervals.add(size);
                    }
                    state.setRefreshIntervals(intervals);
                    if (i % 7 == 0) {
                        state.clearRefreshIntervals();
                    }
                }
            } catch (Throwable th) {
                failure.set(th);
            }
        });
        latchHolder.start();
        try {
            final LongList copy = new LongList();
            copy.add(42);
            start.await();
            for (int i = 0; i < copyCount; i++) {
                state.copyRefreshIntervals(copy);
                for (int j = 0, n = copy.size(); j < n; j++) {
                    assertEquals(n, copy.getQuick(j));
                }
            }
        } finally {
            isDone.set(true);
            latchHolder.join();
        }
        assertNull(failure.get());
    }

    @Test
    public void testMatViewDefinitionSqlDefinitionSeqTxnPreserved() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken viewToken = createViewWithoutRefresh();
            final MatViewDefinition baseDef = engine.getDependentViewGraph().getViewDefinition(viewToken);
            assertNotNull(baseDef);
            assertEquals(-1, baseDef.getSqlDefinitionSeqTxn());

            final MatViewDefinition afterSql = baseDef.updateSql("base_price", baseDef.getMatViewSql(), timestampType.getTimestampType(), 42);
            assertEquals(42, afterSql.getSqlDefinitionSeqTxn());
            assertEquals(42, afterSql.updateRefreshLimit(24).getSqlDefinitionSeqTxn());
            assertEquals(42, afterSql.updateRefreshParams(MatViewDefinition.REFRESH_TYPE_MANUAL, 0, (char) 0, Numbers.LONG_NULL, null, 0, (char) 0, 0, (char) 0).getSqlDefinitionSeqTxn());
            assertEquals(42, afterSql.updateTimer(1, 'h', 0).getSqlDefinitionSeqTxn());

            afterSql.clear();
            assertEquals(-1, afterSql.getSqlDefinitionSeqTxn());
        });
    }

    @Test
    public void testMatViewNoStateFile() throws Exception {
        assertMemoryLeak(() -> {
            final TableToken tableToken = createViewWithoutRefresh();
            try (Path path = new Path()) {
                path.of(configuration.getDbRoot()).concat(tableToken).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$();
                assertFalse(configuration.getFilesFacade().exists(path.$()));
                assertListedWithoutState();
            }
        });
    }

    @Test
    public void testMatViewStateFileWithoutCommittedBlock() throws Exception {
        // A view's first state write creates _mv.s, extends it to a page, and only then commits its first block.
        // materialized_views() lists the view as it does with no state file while the file is empty and while its
        // version is 0, and still leaves the view out when the file is cut inside its header, which no writer does.
        // The view's first refresh then writes its state over the uncommitted file.
        assertMemoryLeak(() -> {
            final TableToken tableToken = createViewWithoutRefresh();
            final FilesFacade ff = configuration.getFilesFacade();
            try (Path path = new Path()) {
                path.of(configuration.getDbRoot()).concat(tableToken).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$();

                // the writer created the file
                assertTrue(ff.touch(path.$()));
                assertEquals(0, ff.length(path.$()));
                assertListedWithoutState();

                // damaged: shorter than the header
                final long fd = ff.openRW(path.$(), CairoConfiguration.O_NONE);
                assertTrue(fd > -1);
                try {
                    assertTrue(ff.truncate(fd, 8));
                } finally {
                    ff.close(fd);
                }
                assertQuery("select view_name from materialized_views()")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("view_name\n");

                // the writer created the file, extended it and has not committed yet
                assertTrue(ff.removeQuiet(path.$()));
                try (BlockFileWriter writer = new BlockFileWriter(ff, configuration.getCommitMode())) {
                    writer.of(path.$());
                    assertEquals(ff.getPageSize(), ff.length(path.$()));
                    assertEquals(0, writer.getVersionVolatile());
                    assertListedWithoutState();
                }
                assertEquals(ff.getPageSize(), ff.length(path.$()));
                assertListedWithoutState();

                setCurrentMicros(parseFloorPartialTimestamp("2024-09-10T10:00:00.000000Z"));
                execute("insert into base_price values ('a', 1.0, '2024-09-10T09:00')");
                drainWalAndMatViewQueues();
                assertQuery("select view_name, view_status, last_refresh_finish_timestamp, refresh_base_table_txn, base_table_txn from materialized_views()")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                view_name\tview_status\tlast_refresh_finish_timestamp\trefresh_base_table_txn\tbase_table_txn
                                price_1h\tvalid\t2024-09-10T10:00:00.000000Z\t1\t1
                                """);
            }
        });
    }

    @Test
    public void testMatViewStateMaintenance() throws Exception {
        final int iterations = 13;
        AtomicBoolean fail = new AtomicBoolean(false);
        FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                if (Utf8s.containsAscii(name, "_event.i")) {
                    if (fail.get()) {
                        return -1;
                    }
                }
                return super.openRO(name);
            }
        };

        assertMemoryLeak(ff, () -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym string, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            final String viewSql = "select sym0, last(price0) price, ts0 " +
                    "from (select ts as ts0, sym as sym0, price as price0 from base_price) " +
                    "sample by 1h";

            execute("create materialized view price_1h as (" + viewSql + ") partition by DAY");
            drainWalQueue();
            TableToken tableToken = engine.verifyTableName("price_1h");
            Rnd rnd = new Rnd();
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                for (int i = 0; i < iterations; i++) {
                    boolean invalidate = rnd.nextBoolean();
                    if (invalidate) {
                        walWriter.resetMatViewState(i, i, true, "Invalidating " + i, Numbers.LONG_NULL, null, -1);
                        assertState(tableToken, i, i, true, "Invalidating " + i, Numbers.LONG_NULL, null, -1);
                    }
                    TableWriter.Row row = walWriter.newRow(0);
                    row.putStr(0, "ABC");
                    row.putDouble(1, rnd.nextDouble());
                    row.append();
                    walWriter.commitMatView(i, i, i, 0, 1);
                }
                assertState(tableToken, iterations - 1, iterations - 1, false, null, iterations - 1, null, -1);

                fail.set(true);
                // all subsequent state updates should fail
                for (int i = 10; i < 2 * iterations; i++) {
                    TableWriter.Row row = walWriter.newRow(0);
                    row.putStr(0, "ABC");
                    row.putDouble(1, rnd.nextDouble());
                    row.append();
                    walWriter.commitMatView(i, i, i, 0, 1);
                    drainWalQueue();
                    assertState(tableToken, iterations - 1, iterations - 1, false, null, iterations - 1, null, -1);
                }

                walWriter.resetMatViewState(42, 42, true, "missed invalidation", Numbers.LONG_NULL, null, -1);
                drainWalQueue();
                assertState(tableToken, iterations - 1, iterations - 1, false, null, iterations - 1, null, -1);
            }
        });
    }

    @Test
    public void testMatViewStateResetRefreshIntervals() throws Exception {
        assertMemoryLeak(ff, () -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym string, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            final String viewSql = "select sym0, last(price0) price, ts0 " +
                    "from (select ts as ts0, sym as sym0, price as price0 from base_price) " +
                    "sample by 1h";

            execute("create materialized view price_1h as (" + viewSql + ") partition by DAY");
            drainWalQueue();
            int iterations = 10;
            TableToken tableToken = engine.verifyTableName("price_1h");
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                final LongList intervals = new LongList();
                for (int i = 0; i < iterations; i++) {
                    intervals.add((long) i, i);
                    walWriter.resetMatViewState(i, i, false, null, i, intervals, i);
                    assertState(tableToken, i, i, false, null, i, intervals, i);
                }
            }
        });
    }

    @Test
    public void testMatViewTransactionBlockStateMaintenance() throws Exception {
        assertMemoryLeak(ff, () -> {
            executeWithRewriteTimestamp(
                    "create table base_price (" +
                            "  sym string, price double, ts #TIMESTAMP" +
                            ") timestamp(ts) partition by DAY WAL"
            );

            final String viewSql = "select sym0, last(price0) price, ts0 " +
                    "from (select ts as ts0, sym as sym0, price as price0 from base_price) " +
                    "sample by 1h";

            execute("create materialized view price_1h as (" + viewSql + ") partition by DAY");
            // the plain DATA commits below are backfills, which a view takes into the frozen zone of its REFRESH LIMIT
            execute("alter materialized view price_1h set refresh limit 1 hour");
            drainWalQueue();
            int iterations = 10;
            TableToken tableToken = engine.verifyTableName("price_1h");
            try (WalWriter walWriter = engine.getWalWriter(tableToken)) {
                for (int i = 0; i < iterations; i++) {
                    TableWriter.Row row = walWriter.newRow(0);
                    row.putStr(0, "ABC");
                    row.putDouble(1, 0.0);
                    row.append();
                    if (i % 2 == 0) {
                        walWriter.commitMatView(i, i, i, 0, 1);
                    } else {
                        walWriter.commit();
                    }
                }
                // lastTxn = iterations - 1
                long lastMatViewTxn = (iterations - 1) - 1;
                long lastPeriodHi = (iterations - 1) - 1;
                assertState(tableToken, lastMatViewTxn, lastMatViewTxn, false, null, lastPeriodHi, null, -1);
            }
        });
    }

    @Test
    public void testRefreshLimitPendingFollowsSequencingAndApply() {
        // A SET REFRESH LIMIT to a non-zero limit counts from its write to the view's WAL on, then by the seqTxn it
        // records, until the view's WAL apply passes that seqTxn. Both records only grow. The view's own definition has
        // no limit.
        final MatViewState state = new MatViewState(new MatViewDefinition(), null);
        assertFalse(state.isBackfillOpening());
        assertEquals(-1, state.getPendingRefreshLimitSeqTxnForTesting());
        assertEquals(-1, state.getWalAppliedSeqTxnForTesting());
        state.beginRefreshLimitSequencing();
        assertTrue(state.isBackfillOpening());
        // a statement whose ALTER the view's WAL did not sequence records nothing
        state.endRefreshLimitSequencing(-1);
        assertFalse(state.isBackfillOpening());
        assertEquals(-1, state.getPendingRefreshLimitSeqTxnForTesting());

        state.beginRefreshLimitSequencing();
        state.endRefreshLimitSequencing(5);
        assertEquals(5, state.getPendingRefreshLimitSeqTxnForTesting());
        assertTrue(state.isBackfillOpening());
        state.recordWalAppliedSeqTxn(4);
        assertTrue(state.isBackfillOpening());
        state.recordWalAppliedSeqTxn(5);
        assertFalse(state.isBackfillOpening());
        // a record at or below the applied one is passed already, and does not lower the pending one
        state.recordPendingRefreshLimitSeqTxn(3);
        assertFalse(state.isBackfillOpening());
        assertEquals(5, state.getPendingRefreshLimitSeqTxnForTesting());
        state.recordPendingRefreshLimitSeqTxn(7);
        assertTrue(state.isBackfillOpening());
        state.recordWalAppliedSeqTxn(7);
        assertFalse(state.isBackfillOpening());
        // a lower applied record would make 7 pending again
        state.recordWalAppliedSeqTxn(2);
        assertFalse(state.isBackfillOpening());
        assertEquals(7, state.getWalAppliedSeqTxnForTesting());
        assertEquals(7, state.getPendingRefreshLimitSeqTxnForTesting());
    }

    @Test
    public void testRefreshLimitPendingWithOverlappingStatements() {
        // Two SET REFRESH LIMIT statements overlap. The apply of the first one's ALTER leaves the view's limit pending
        // while the second statement is in flight, and the second one's ALTER keeps it pending until it applies.
        final MatViewState state = new MatViewState(new MatViewDefinition(), null);
        state.beginRefreshLimitSequencing();
        state.beginRefreshLimitSequencing();
        state.endRefreshLimitSequencing(5);
        state.recordWalAppliedSeqTxn(5);
        assertTrue(state.isBackfillOpening());
        state.endRefreshLimitSequencing(6);
        assertTrue(state.isBackfillOpening());
        state.recordWalAppliedSeqTxn(6);
        assertFalse(state.isBackfillOpening());
    }

    @Test
    public void testRunningRefreshBelow() {
        final MatViewState state = new MatViewState(new MatViewDefinition(), null);
        assertFalse("no latch holder", state.hasRunningRefreshBelow(Long.MAX_VALUE));
        assertTrue(state.tryLock());
        assertTrue("a holder without a range", state.hasRunningRefreshBelow(Long.MIN_VALUE));
        state.setRunningRefreshLo(100);
        assertFalse(state.hasRunningRefreshBelow(99));
        assertFalse("the end is exclusive", state.hasRunningRefreshBelow(100));
        assertTrue(state.hasRunningRefreshBelow(101));
        state.unlock();
        assertFalse(state.hasRunningRefreshBelow(101));
        assertTrue(state.tryLock());
        assertTrue("the next holder starts without a range", state.hasRunningRefreshBelow(99));
        state.unlock();
    }

    @Test
    public void testRunningRefreshFloorLifetime() {
        // A refresh publishes its floor under the latch, and the release of the latch clears it, whoever holds it.
        final MatViewState state = new MatViewState(new MatViewDefinition(), null);
        assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
        assertTrue(state.tryLock());
        state.setRunningRefreshFrozenBoundaryFloor(42);
        assertEquals(42, state.getRunningRefreshFrozenBoundaryFloor());
        state.unlock();
        assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
        // only the latch holder publishes
        boolean isRefused = false;
        try {
            state.setRunningRefreshFrozenBoundaryFloor(42);
        } catch (AssertionError expected) {
            isRefused = true;
        }
        assertTrue("expected the latch assertion", isRefused);
        assertEquals(Numbers.LONG_NULL, state.getRunningRefreshFrozenBoundaryFloor());
    }

    @Test
    public void testReusedReaderResetsStaleStateWhenLaterBlocksAbsent() throws Exception {
        // A reused MatViewStateReader must not carry the later-block fields (lastPeriodHi,
        // refreshIntervalsBaseTxn, refreshIntervals) from a previously-read view into a state file that
        // lacks those blocks. Pre-intervals-block _mv files (written before the intervals block was added)
        // exist on upgraded deployments and load via the of(BlockFileReader) fallback/checkpoint path, which
        // sets those fields only from the later blocks. Without a reset, a stale refreshIntervalsBaseTxn
        // carried over here corrupts the loaded view's refresh baseline (the next incremental refresh skips
        // the gap between the real and stale watermark). of(BlockFileReader) must reset first, the way its
        // of(MatViewDataInfo) / of(MatViewInvalidationInfo) siblings already fully repopulate.
        assertMemoryLeak(() -> {
            execute("create table base_tok (ts timestamp) timestamp(ts) partition by DAY WAL");
            final TableToken token = engine.verifyTableName("base_tok");
            final FilesFacade ff = configuration.getFilesFacade();
            final int commitMode = configuration.getCommitMode();

            try (Path path = new Path()) {
                path.of(configuration.getDbRoot());
                final int rootLen = path.size();

                // File A -- a full state with a period hi and tracked intervals (all blocks present).
                final LongList intervals = new LongList();
                intervals.add(100L, 200L);
                path.trimTo(rootLen).concat("mv_full_state").$();
                ff.touch(path.$());
                try (BlockFileWriter writer = new BlockFileWriter(ff, commitMode)) {
                    writer.of(path.$());
                    MatViewState.append(1_000L, 7L, false, null, 50L, intervals, 5L, Long.MIN_VALUE, Numbers.LONG_NULL, 48, writer);
                }

                // File B -- a legacy state with ONLY the first block (no ts/period/intervals blocks).
                path.trimTo(rootLen).concat("mv_legacy_state").$();
                ff.touch(path.$());
                try (BlockFileWriter writer = new BlockFileWriter(ff, commitMode)) {
                    writer.of(path.$());
                    final AppendableBlock block = writer.append();
                    MatViewState.appendState(10L, false, null, block);
                    block.commit(MatViewState.MAT_VIEW_STATE_FORMAT_MSG_TYPE);
                    writer.commit();
                }

                final MatViewStateReader reader = new MatViewStateReader();

                // Prime the reader from the full file: it now holds positive later-block fields.
                try (BlockFileReader br = new BlockFileReader(configuration)) {
                    path.trimTo(rootLen).concat("mv_full_state").$();
                    br.of(path.$());
                    reader.of(br, token);
                }
                assertEquals(5L, reader.getRefreshIntervalsBaseTxn());
                assertEquals(50L, reader.getLastPeriodHi());
                assertEquals(48, reader.getFrozenBoundaryLimitHoursOrMonths());

                // Read the legacy file with the SAME reader: the absent blocks' fields must reset, not carry.
                try (BlockFileReader br = new BlockFileReader(configuration)) {
                    path.trimTo(rootLen).concat("mv_legacy_state").$();
                    br.of(path.$());
                    reader.of(br, token);
                }
                assertEquals("lastRefreshBaseTxn must come from the first block", 10L, reader.getLastRefreshBaseTxn());
                assertEquals("refreshIntervalsBaseTxn must reset when the intervals block is absent",
                        -1L, reader.getRefreshIntervalsBaseTxn());
                assertEquals("lastPeriodHi must reset when the period block is absent",
                        Numbers.LONG_NULL, reader.getLastPeriodHi());
                assertEquals("frozen boundary limit must reset when the frozen block is absent",
                        0, reader.getFrozenBoundaryLimitHoursOrMonths());
                assertTrue("refreshIntervals must reset when the intervals block is absent",
                        reader.getRefreshIntervals() == null || reader.getRefreshIntervals().size() == 0);
            }
        });
    }

    @Test
    public void testDeferredRefreshWalConcurrentRequestAndRecordHasNoLostWakeup() throws Exception {
        final int rounds = 200;
        final CyclicBarrier start = new CyclicBarrier(3);
        final CyclicBarrier end = new CyclicBarrier(3);
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final AtomicBoolean requested = new AtomicBoolean();
        final AtomicBoolean claimed = new AtomicBoolean();
        final AtomicReference<MatViewState> stateRef = new AtomicReference<>();
        final AtomicInteger casWins = new AtomicInteger();
        final AtomicInteger claimWins = new AtomicInteger();
        final MatViewDefinition def0 = new MatViewDefinition();
        final MatViewDefinition def1 = new MatViewDefinition();
        final MatViewDefinition def2 = new MatViewDefinition();

        final Thread refresher = new Thread(() -> {
            try {
                for (int r = 0; r < rounds; r++) {
                    start.await();
                    final MatViewState s = stateRef.get();
                    requested.set(s.requestDeferredRefreshWal(10));
                    if (s.compareAndSetViewDefinition(def0, def1)) {
                        casWins.incrementAndGet();
                    }
                    end.await();
                    // Second barrier: both threads race claimDeferredRefreshWal() on a fresh state.
                    start.await();
                    if (stateRef.get().claimDeferredRefreshWal()) {
                        claimWins.incrementAndGet();
                    }
                    end.await();
                }
            } catch (Throwable th) {
                failure.compareAndSet(null, th);
            }
        });
        final Thread applier = new Thread(() -> {
            try {
                for (int r = 0; r < rounds; r++) {
                    start.await();
                    final MatViewState s = stateRef.get();
                    s.recordWalAppliedSeqTxn(10);
                    claimed.set(s.claimDeferredRefreshWal());
                    if (s.compareAndSetViewDefinition(def0, def2)) {
                        casWins.incrementAndGet();
                    }
                    end.await();
                    start.await();
                    if (stateRef.get().claimDeferredRefreshWal()) {
                        claimWins.incrementAndGet();
                    }
                    end.await();
                }
            } catch (Throwable th) {
                failure.compareAndSet(null, th);
            }
        });

        refresher.start();
        applier.start();
        for (int r = 0; r < rounds; r++) {
            final MatViewState s = new MatViewState(def0, null);
            s.recordPendingRefreshWalSeqTxn(10);
            stateRef.set(s);
            casWins.set(0);
            start.await();
            end.await();
            assertNull(failure.get());
            // Either refresher saw walApplied >= 10 (requested == false) and reconciles immediately,
            // or applier saw hasDeferredRefreshWal == true (claimed == true) and wakes the refresher.
            assertTrue("lost wakeup at round " + r, !requested.get() || claimed.get());
            assertEquals("exactly one CAS winner at round " + r, 1, casWins.get());

            final MatViewState s2 = new MatViewState(def0, null);
            s2.recordPendingRefreshWalSeqTxn(10);
            assertTrue(s2.requestDeferredRefreshWal(10));
            s2.recordWalAppliedSeqTxn(10);
            stateRef.set(s2);
            claimWins.set(0);
            start.await();
            end.await();
            assertNull(failure.get());
            assertEquals("exactly one claim winner at round " + r, 1, claimWins.get());
        }
        refresher.join();
        applier.join();
        assertNull(failure.get());
    }

    @Test
    public void testPendingRefreshWalSeqTxnAndViewDefinitionCasLifecycle() {
        final MatViewDefinition def0 = new MatViewDefinition();
        final MatViewDefinition def1 = new MatViewDefinition();
        final MatViewDefinition def2 = new MatViewDefinition();
        final MatViewState state = new MatViewState(def0, null);

        assertEquals(-1, state.getPendingRefreshWalSeqTxn());
        assertEquals(-1, state.getWalAppliedSeqTxn());
        assertFalse(state.hasDeferredRefreshWalForTesting());
        assertFalse(state.claimDeferredRefreshWal());
        state.clearDeferredRefreshWal();

        // Monotonic pendingRefreshWalSeqTxn and CAS clear.
        state.recordPendingRefreshWalSeqTxn(5);
        assertEquals(5, state.getPendingRefreshWalSeqTxn());
        state.recordPendingRefreshWalSeqTxn(3);
        assertEquals(5, state.getPendingRefreshWalSeqTxn());
        state.recordPendingRefreshWalSeqTxn(7);
        assertEquals(7, state.getPendingRefreshWalSeqTxn());

        // Wait-log deduplication per barrier seqTxn.
        assertTrue(state.claimRefreshWalWaitLog(5));
        assertFalse(state.claimRefreshWalWaitLog(5));
        assertTrue(state.claimRefreshWalWaitLog(7));
        assertFalse(state.claimRefreshWalWaitLog(7));

        // Request/claim/clear deferred refresh WAL handshake.
        assertFalse(state.requestDeferredRefreshWal(5)); // target != pending (7)
        assertTrue(state.requestDeferredRefreshWal(7));
        assertTrue(state.hasDeferredRefreshWalForTesting());
        // Cannot claim while walApplied < pending.
        state.recordWalAppliedSeqTxn(6);
        assertEquals(6, state.getWalAppliedSeqTxn());
        assertFalse(state.claimDeferredRefreshWal());
        assertTrue(state.hasDeferredRefreshWalForTesting());
        // clearDeferredRefreshWal clears it.
        state.clearDeferredRefreshWal();
        assertFalse(state.hasDeferredRefreshWalForTesting());
        // Re-request, advance walApplied to target, then claim succeeds once.
        assertTrue(state.requestDeferredRefreshWal(7));
        state.recordWalAppliedSeqTxn(7);
        assertEquals(7, state.getWalAppliedSeqTxn());
        assertFalse(state.requestDeferredRefreshWal(7)); // already applied
        assertTrue(state.claimDeferredRefreshWal());
        assertFalse(state.hasDeferredRefreshWalForTesting());
        assertFalse(state.claimDeferredRefreshWal());

        // Request and clear barrier to -1 -> claim succeeds when pending < 0.
        state.recordPendingRefreshWalSeqTxn(9);
        assertTrue(state.requestDeferredRefreshWal(9));
        assertFalse(state.clearPendingRefreshWalSeqTxn(7));
        assertTrue(state.clearPendingRefreshWalSeqTxn(9));
        assertEquals(-1, state.getPendingRefreshWalSeqTxn());
        assertTrue(state.claimDeferredRefreshWal());
        assertFalse(state.hasDeferredRefreshWalForTesting());

        // compareAndSetViewDefinition and default MatViewStateStore.syncViewDefinition.
        assertFalse(state.compareAndSetViewDefinition(def1, def2));
        assertSame(def0, state.getViewDefinition());
        assertTrue(state.compareAndSetViewDefinition(def0, def1));
        assertSame(def1, state.getViewDefinition());

        final AtomicInteger updateCalls = new AtomicInteger();
        final MatViewStateStore customStore = new MatViewStateStore() {
            @Override
            public MatViewState addViewState(MatViewDefinition viewDefinition) {
                return null;
            }

            @Override
            public void clear() {
            }

            @Override
            public void close() {
            }

            @Override
            public void createViewState(MatViewDefinition viewDefinition) {
            }

            @Override
            public void enqueueAddRefreshRange(TableToken matViewToken, TableToken baseTableToken, long rangeFrom, long rangeTo, long baseTableTxn) {
            }

            @Override
            public void enqueueFullRefresh(TableToken matViewToken) {
            }

            @Override
            public void enqueueFullRefresh(TableToken matViewToken, @Nullable Object fullRefreshOwner) {
            }

            @Override
            public void enqueueIncrementalRefresh(TableToken matViewToken) {
            }

            @Override
            public void enqueueInvalidate(TableToken matViewToken, String invalidationReason) {
            }

            @Override
            public void enqueueInvalidate(TableToken matViewToken, String invalidationReason, @Nullable TableToken invalidationBaseTableToken, long invalidationBaseTxn, boolean isInvalidationForced) {
            }

            @Override
            public void enqueueInvalidateDependentViews(TableToken baseTableToken, String invalidationReason) {
            }

            @Override
            public void enqueueRangeRefresh(TableToken matViewToken, long rangeFrom, long rangeTo) {
            }

            @Override
            public void enqueueUpdateRefreshIntervals(TableToken matViewToken) {
            }

            @Override
            public long getLastBaseTableTruncateTxn(TableToken baseTableToken) {
                return -1;
            }

            @Override
            public @Nullable MatViewState getViewState(TableToken matViewToken) {
                return null;
            }

            @Override
            public boolean isRefreshQueueEmpty() {
                return true;
            }

            @Override
            public void notifyBaseInvalidated(TableToken baseTableToken) {
            }

            @Override
            public void notifyBaseRefreshed(io.questdb.cairo.mv.MatViewRefreshTask task, long seqTxn) {
            }

            @Override
            public void notifyBaseTableCommit(io.questdb.cairo.mv.MatViewRefreshTask task, long seqTxn) {
            }

            @Override
            public void notifyBaseTableTruncate(TableToken baseTableToken, long seqTxn) {
            }

            @Override
            public void notifyRefreshRetry(TableToken matViewToken, long retryAfterMicros) {
            }

            @Override
            public void reenqueueFailedPendingTasks() {
            }

            @Override
            public void reenqueuePendingOnResume(TableToken matViewToken) {
            }

            @Override
            public void reenqueueRefreshTask(io.questdb.cairo.mv.MatViewRefreshTask task) {
            }

            @Override
            public void removeViewState(TableToken matViewToken) {
            }

            @Override
            public void requestPendingFullRefreshReenqueue(MatViewState viewState) {
            }

            @Override
            public void requestPendingIncrementalRefreshReenqueue(MatViewState viewState) {
            }

            @Override
            public void requestPendingInvalidationReenqueue(MatViewState viewState) {
            }

            @Override
            public boolean tryDequeueRefreshTask(io.questdb.cairo.mv.MatViewRefreshTask task) {
                return false;
            }

            @Override
            public void updateViewDefinition(TableToken matViewToken, MatViewDefinition newDefinition) {
                updateCalls.incrementAndGet();
            }
        };
        final TableToken dummyToken = new TableToken("mv", "mv~1", null, 1, true, false, false);
        // CAS mismatch does not call updateViewDefinition.
        customStore.syncViewDefinition(dummyToken, state, def0, def2);
        assertEquals(0, updateCalls.get());
        assertSame(def1, state.getViewDefinition());
        // CAS match updates definition and calls updateViewDefinition.
        customStore.syncViewDefinition(dummyToken, state, def1, def2);
        assertEquals(1, updateCalls.get());
        assertSame(def2, state.getViewDefinition());
        // NoOpMatViewStateStore.syncViewDefinition is a no-op.
        NoOpMatViewStateStore.INSTANCE.syncViewDefinition(dummyToken, state, def2, def0);
        assertSame(def2, state.getViewDefinition());
    }

    private static void assertState(
            TableToken viewToken,
            long lastRefreshBaseTxn,
            long lastRefreshTimestamp,
            boolean invalid,
            String invalidationReason,
            long lastPeriodHi,
            @Nullable LongList refreshIntervals,
            long refreshIntervalsBaseTxn
    ) {
        drainWalQueue();
        try (Path path = new Path(); BlockFileReader reader = new BlockFileReader(configuration)) {
            reader.of(path.of(configuration.getDbRoot()).concat(viewToken).concat(MatViewState.MAT_VIEW_STATE_FILE_NAME).$());
            final MatViewStateReader viewState = new MatViewStateReader().of(reader, viewToken);
            assertEquals(invalid, viewState.isInvalid());
            assertEquals(lastRefreshBaseTxn, viewState.getLastRefreshBaseTxn());
            assertEquals(lastRefreshTimestamp, viewState.getLastRefreshTimestampUs());
            TestUtils.assertEquals(invalidationReason, viewState.getInvalidationReason());
            assertEquals(lastPeriodHi, viewState.getLastPeriodHi());
            if (refreshIntervals != null) {
                TestUtils.assertEquals(refreshIntervals, viewState.getRefreshIntervals());
            } else {
                assertTrue(viewState.getRefreshIntervals() == null || viewState.getRefreshIntervals().size() == 0);
            }
            assertEquals(refreshIntervalsBaseTxn, viewState.getRefreshIntervalsBaseTxn());
        }
    }

    private static void appendBaseTableBlock(BlockFileWriter writer) {
        final AppendableBlock block = writer.append();
        MatViewState.appendBaseTable(9, null, block);
        block.commit(MatViewState.MAT_VIEW_STATE_FORMAT_EXTRA_BASE_TABLE_MSG_TYPE);
    }

    private static void appendFirstBlock(BlockFileWriter writer) {
        final AppendableBlock block = writer.append();
        MatViewState.appendState(10L, false, null, block);
        block.commit(MatViewState.MAT_VIEW_STATE_FORMAT_MSG_TYPE);
    }

    private static void writeStateFile(FilesFacade ff, int commitMode, LPSZ path, Consumer<BlockFileWriter> body) {
        ff.touch(path);
        try (BlockFileWriter writer = new BlockFileWriter(ff, commitMode)) {
            writer.of(path);
            body.accept(writer);
        }
    }

    // The row of createViewWithoutRefresh()'s view, which has no refresh state: as with no state file.
    private void assertListedWithoutState() throws Exception {
        final long coldStart = timestampType.getDriver().fromMicros(MatViewState.COLD_START_GAP_THRESHOLD_MICROS);
        assertQuery("select * from materialized_views()")
                .noLeakCheck()
                .noRandomAccess()
                .returns("view_name\trefresh_type\tbase_table_name\tlast_refresh_start_timestamp\tlast_refresh_finish_timestamp\tview_sql\tview_table_dir_name\tinvalidation_reason\tview_status\trefresh_period_hi\trefresh_base_table_txn\tbase_table_txn\trefresh_limit\trefresh_limit_unit\ttimer_time_zone\ttimer_start\ttimer_interval\ttimer_interval_unit\tperiod_length\tperiod_length_unit\tperiod_delay\tperiod_delay_unit\trefresh_avg_commit_nanos\trefresh_avg_scan_sample_nanos\trefresh_avg_scan_range_ts_units\trefresh_gap_threshold_ts_units\ttimers_registered\texpire_clause\texpire_cleanup_every\texpire_enforcement\tbackfill_max_ts\tlast_refresh_error\tunmapped_view_columns\tignored_query_columns\n" +
                        "price_1h\timmediate\tbase_price\t\t\tselect sym0, last(price0) price, ts0 from (select ts as ts0, sym as sym0, price as price0 from base_price) sample by 1h\tprice_1h~2\t\tvalid\t\t-1\t0\t0\t\t\t\t0\t\t0\t\t0\t\t0\t0\t0\t" + coldStart + "\t0\t\t\t\t\t\t\t\n");
    }

    // Creates an IMMEDIATE view and applies the WAL only: its first refresh, queued at CREATE, has not run, so the
    // view has no state file.
    private TableToken createViewWithoutRefresh() throws SqlException {
        executeWithRewriteTimestamp(
                "create table base_price (" +
                        "  sym string, price double, ts #TIMESTAMP" +
                        ") timestamp(ts) partition by DAY WAL"
        );

        final String viewSql = "select sym0, last(price0) price, ts0 " +
                "from (select ts as ts0, sym as sym0, price as price0 from base_price) " +
                "sample by 1h";

        execute("create materialized view price_1h as (" + viewSql + ") partition by DAY");
        drainWalQueue();
        return engine.verifyTableName("price_1h");
    }

    private void executeWithRewriteTimestamp(CharSequence sqlText) throws SqlException {
        sqlText = sqlText.toString().replaceAll("#TIMESTAMP", timestampType.getTypeName());
        engine.execute(sqlText, sqlExecutionContext);
    }
}
