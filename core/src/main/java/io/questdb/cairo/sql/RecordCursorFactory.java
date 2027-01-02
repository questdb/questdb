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

package io.questdb.cairo.sql;

import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.Plannable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.ConcurrentTimeFrameCursor;
import io.questdb.griffin.engine.table.PushdownFilterCondition;
import io.questdb.mp.SCSequence;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.Sinkable;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.io.Closeable;

/**
 * Factory for creating a SQL execution plan.
 * Queries may be executed more than once without changing execution plan.
 * <p>
 * Interfaces which extend Closeable are not optionally-closeable.
 * close() method must be called after other calls are complete.
 * <p>
 * Example:
 * <pre>
 * final SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1);
 * try (SqlCompiler compiler = new SqlCompiler(engine)) {
 *     try (RecordCursorFactory factory = compiler.compile("abc", ctx).getRecordCursorFactory()) {
 *         try (RecordCursor cursor = factory.getCursor(ctx)) {
 *             final Record record = cursor.getRecord();
 *             while (cursor.hasNext()) {
 *                 // access 'record' instance for field values
 *             }
 *         }
 *     }
 * }
 * </pre>
 */
public interface RecordCursorFactory extends Closeable, Sinkable, Plannable {

    int SCAN_DIRECTION_BACKWARD = 2;
    int SCAN_DIRECTION_FORWARD = 1;
    int SCAN_DIRECTION_OTHER = 0;

    static boolean areFunctionsStableWithinExecution(@Nullable ObjList<? extends Function> functions) {
        if (functions != null) {
            for (int i = 0, n = functions.size(); i < n; i++) {
                final Function f = functions.getQuick(i);
                if (f != null && !f.isStableWithinExecution()) {
                    return false;
                }
            }
        }
        return true;
    }

    static boolean isFunctionStableWithinExecution(@Nullable Function function) {
        return function == null || function.isStableWithinExecution();
    }

    /**
     * Changes the page frame sizes for this factory.
     *
     * @param minRows minimum rows per page frame
     * @param maxRows maximum rows per page frame
     */
    default void changePageFrameSizes(int minRows, int maxRows) {
    }

    @Override
    default void close() {
    }

    default SingleSymbolFilter convertToSampleByIndexPageFrameCursorFactory() {
        return null;
    }

    default PageFrameSequence<?> execute(SqlExecutionContext executionContext, SCSequence collectSubSeq, int order) throws SqlException {
        return null;
    }

    /**
     * True if record cursor factory followed order by advice and doesn't require sorting.
     *
     * @return true if record cursor factory followed order by advice and doesn't require sorting
     */
    default boolean followedOrderByAdvice() {
        return false;
    }

    /**
     * Factories, such as union all do not conform to the assumption
     * that key read from symbol column map to symbol values unambiguously.
     * In that if you read key 1 at row 10, it might map to 'AAA' and if you read
     * key 1 at row 100 it might map to 'BBB'.
     * Such factories cannot be used in multithreaded execution and cannot be tested
     * via `testSymbolAPI()` call.
     *
     * @return true if the factory uses fragmented symbol tables and can't be used
     * in multithreaded execution
     */
    default boolean fragmentedSymbolTables() {
        return false;
    }

    /**
     * Returns the atom holding this factory's shared, per-worker execution state, if any.
     * Parallel factories keep the atom on the factory, so it outlives the cursor and stays
     * observable after the frame sequence has been awaited. Tests use it to assert that a
     * reduce phase released everything it acquired.
     *
     * @return the atom, or null if the factory drives no parallel execution state
     */
    @TestOnly
    default @Nullable StatefulAtom getAtom() {
        return null;
    }

    /**
     * Returns the base column name at the given index.
     *
     * @param idx the column index
     * @return the column name
     */
    default String getBaseColumnName(int idx) {
        return getBaseFactory().getMetadata().getColumnName(idx);
    }

    /**
     * Returns the base factory, if any.
     *
     * @return the base factory, or null if none
     */
    default RecordCursorFactory getBaseFactory() {
        return null;
    }

    /**
     * Returns the master child factory along which the LIMIT of the legacy planner may walk to a scan that reads a
     * negative LIMIT from its tail, or null when this factory takes no part in that. Only the legacy planner asks a
     * factory, and this goes with the io.questdb.legacy package; the cursors of the new planner answer it through
     * {@link RecordCursor#expectLastRows(long)} and {@link RecordCursor#remainingMasterRowCount()}.
     */
    default @Nullable RecordCursorFactory getTailWindowBase() {
        return null;
    }

    default IntList getColumnCrossIndex() {
        return null;
    }

    /**
     * Creates an instance of RecordCursor. Factories will typically reuse cursor instances.
     * The calling code must not hold on to copies of the cursor.
     * <p>
     * The new cursor will have refreshed its view of the data. If new data was added to table(s)
     * the cursor will pick it up.
     *
     * @param executionContext name of a SQL execution context
     * @return instance of cursor
     * @throws SqlException when cursor cannot be produced due a deferred SQL syntax error
     */
    default RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        throw new UnsupportedOperationException();
    }

    @Nullable
    default Function getFilter() {
        return null;
    }

    /**
     * Metadata of the SQL result. It includes column names, indexes and types.
     *
     * @return metadata
     */
    RecordMetadata getMetadata();

    default PageFrameCursor getPageFrameCursor(SqlExecutionContext executionContext, int order) throws SqlException {
        return null;
    }

    /**
     * Returns the direction of scanning used in this factory:
     * - {@link #SCAN_DIRECTION_FORWARD}, {@link #SCAN_DIRECTION_BACKWARD} - for regular data/interval frame scans
     * - {@link #SCAN_DIRECTION_OTHER} - for some index scans, e.g. cursor-order index lookup with multiple values
     * where order is 'random'.<br>
     * Note: tables with designated timestamp keep rows in timestamp order, so:
     * - forward scan produces rows in ascending ts order
     * - backward scan produces rows in descending ts order
     *
     * @return the scan direction
     */
    default int getScanDirection() {
        return SCAN_DIRECTION_FORWARD;
    }

    /**
     * Returns the index of the column whose values never decrease along the rows of a
     * {@link #SCAN_DIRECTION_FORWARD} scan, and never increase along those of a
     * {@link #SCAN_DIRECTION_BACKWARD} one, see {@link #getScanDirection()}; -1 when no column follows the scan.
     */
    default int getOrderedColumnIndex() {
        return -1;
    }

    /**
     * Returns an independent cursor for the given consumer ID. Idempotent —
     * same sharedId always returns the same cursor instance. A consumer can
     * open before the primary cursor, as on the build side of a hash join: the
     * factory then opens the primary cursor, so the shared cursor's symbol
     * tables are valid when it returns, and {@link #getCursor} hands that
     * primary over. Closing a shared cursor closes a primary the factory has
     * not handed over.
     * <p>
     * The cursor reads the state that the primary cursor of this factory builds. Do not
     * read its rows, nor a size that it computes by reading rows, before
     * {@link #getCursor(SqlExecutionContext)} of this factory has returned in the same
     * execution.
     *
     * @param executionContext SQL execution context
     * @param sharedId         unique consumer identifier (0-based)
     * @return cursor for the given consumer
     */
    default RecordCursor getSharedCursor(SqlExecutionContext executionContext, int sharedId) throws SqlException {
        throw new UnsupportedOperationException();
    }

    /**
     * If factory operates on table directly returns table's token, null otherwise.
     * When this method returns a table token, it also means that the factory doesn't
     * remap column names via aliases.
     *
     * @return table token of table used by this factory
     */
    default TableToken getTableToken() {
        return null;
    }

    /**
     * Returns time frame cursor or null if time frames aren't supported by the factory.
     *
     * @param executionContext the SQL execution context
     * @return the time frame cursor, or null if not supported
     * @throws SqlException if an error occurs
     */
    default TimeFrameCursor getTimeFrameCursor(SqlExecutionContext executionContext) throws SqlException {
        return null;
    }

    /**
     * Returns true if this factory handles {@code limit(M, N)} clause.
     * If true, then a separate limit cursor factory is not needed (and could actually cause problem
     * by re-applying limit logic).
     *
     * @return true if limit is implemented
     */
    default boolean implementsLimit() {
        return false;
    }

    /**
     * Returns true when every cursor of this factory returns no rows, whatever the execution context, so a planner may
     * treat the rows the factory returns as known to be none when the query compiles. The default is {@code false}:
     * a factory that does not override it may return rows.
     *
     * @return true if the factory's cursors never return a row
     */
    default boolean isEmpty() {
        return false;
    }

    /**
     * Returns true unless this factory can PROVE its result is stable across two cursor opens.
     * The contract is fail-safe: the default is {@code true} ("assume unstable") and a factory
     * asserts determinism by overriding this to return {@code false} only when every value source
     * it evaluates (projected/aggregate functions, retained filter, interval model, row cursor,
     * child factories) is itself deterministic. A factory that does not override merely loses
     * determinism-dependent optimizations; it can never cause wrong results.
     * <p>
     * Compile-time consumers (for example scalar-subquery timestamp bounds in
     * {@code IntervalExtractor}) use this to avoid pruning optimizations that would re-open the
     * cursor and observe a different value (for example {@code rnd_*} or {@code systimestamp()}).
     * Returning {@code false} for a factory whose value is genuinely unstable across opens leads
     * to silently dropped rows, which is why unknown shapes must report {@code true}.
     *
     * @return true if two cursor opens can yield different values or stability cannot be proven
     */
    default boolean isNonDeterministic() {
        return true;
    }

    /**
     * Returns true if the factory stands for nothing more but a projection, so that
     * the above factory (e.g. a parallel GROUP BY one) can steal the projection.
     * <p>
     * Projection consist of cross-indexes and metadata columns.
     *
     * @return true if the factory stands for nothing more but a projection
     * @see #getColumnCrossIndex()
     * @see #getBaseColumnName(int)
     */
    default boolean isProjection() {
        return false;
    }

    /**
     * Returns true if {@code toTop()} on this factory's cursor reruns a stream GROUP BY. A factory
     * with an input that {@link #getBaseFactory()} does not expose must combine its inputs.
     */
    default boolean isRewindRecomputing() {
        if (recordCursorSupportsRandomAccess()) {
            return false;
        }
        final RecordCursorFactory base = getBaseFactory();
        return base != null && base.isRewindRecomputing();
    }

    /**
     * Returns true if rewinding an already-open cursor via {@link RecordCursor#toTop()} yields
     * the same rows and column values on every pass within the current execution.
     * <p>
     * Unlike {@link #isLegacyStableWithinExecution()}, which governs separate {@link #getCursor} opens, this property
     * assumes a single already-open cursor: factories backed by an open file descriptor such as {@code read_parquet()}
     * remain rewind-stable even though a second {@code getCursor} open could observe external file changes.
     * <p>
     * Fail-safe: a factory that does not override this reports {@code !isNonDeterministic()}, so an unknown shape
     * never enables an optimization that rewinds it.
     * <p>
     * The new planner asks only the factory of a table function, see
     * {@link io.questdb.griffin.plan.logical.FunctionSourcePlan#isStableAcrossRewinds()}, and derives the fact of
     * every other operator from the bound plan; the legacy planner asks every factory.
     */
    default boolean isStableAcrossRewinds() {
        return !isNonDeterministic();
    }

    /**
     * Returns true if every cursor open within one execution yields the same rows. Only the legacy planner asks a
     * factory, and this goes with the io.questdb.legacy package; the new planner derives the fact from the bound plan.
     */
    default boolean isLegacyStableWithinExecution() {
        return !isNonDeterministic();
    }

    /**
     * Returns {@code true} if this factory blocks direct scan-limit pushdown or
     * O(1) size/skip negative-limit evaluation (for example, an INNER hash join,
     * a LEFT hash/nested-loop join, an UNNEST, or a post-join filter), making
     * two-phase tail-windowing worthwhile when combined with a join.
     *
     * @return {@code true} if this operator benefits from tail-windowing
     */
    default boolean isTailWindowBlocking() {
        return false;
    }

    /**
     * Returns true if this factory reads data from outside the database, i.e. from a source whose
     * contents QuestDB neither owns nor tracks transactionally (currently {@code read_parquet()}).
     * <p>
     * <b>Polarity matters, and it is the opposite of {@link #isNonDeterministic()}.</b> This
     * property is <i>fail-open</i>: the default is {@code false}, meaning "not external unless a
     * factory says so". It exists to answer a question of <i>semantic legality</i> (may this query
     * be persisted as a materialized view?), where a wrong {@code true} rejects SQL that users
     * already run successfully and permanently invalidates deployed views.
     * {@link #isNonDeterministic()} answers a question of <i>optimizer safety</i> (may we prune?),
     * where a wrong {@code true} merely forgoes an optimization. Those two questions have opposite
     * safe defaults, so they must never share a property: consulting the fail-safe determinism
     * flag from a rejection gate makes every factory that simply never overrode it illegal by
     * accident.
     * <p>
     * Delegates to the base factory so wrapping factories (projection, filter, sort, limit,
     * group-by, set operations) report their underlying scan.
     *
     * @return true if this factory, or any factory beneath it, reads an external data source
     */
    default boolean usesExternalDataSource() {
        final RecordCursorFactory base = getBaseFactory();
        return base != null && base.usesExternalDataSource();
    }

    /**
     * Returns true if this factory may read a Parquet-format partition storing a column whose
     * type was later changed by {@code ALTER COLUMN TYPE} (decoded in its source type and
     * converted lazily, so raw-address readers would misread it). Delegates to the base
     * factory so wrapping factories report their underlying scan.
     */
    default boolean hasParquetConvertedColumns(SqlExecutionContext executionContext) {
        final RecordCursorFactory base = getBaseFactory();
        return base != null && base.hasParquetConvertedColumns(executionContext);
    }

    /**
     * Returns true when the column that this factory's metadata marks as its timestamp is guaranteed
     * never to hold NULL (for example a table's designated timestamp, a SAMPLE BY bucket, a series,
     * or an explicit TIMESTAMP declaration), rather than a nullable timestamp column promoted to the
     * metadata's timestamp index solely by {@code ORDER BY}.
     */
    default boolean hasNonNullTimestamp() {
        return getMetadata().getTimestampIndex() >= 0;
    }

    /**
     * Returns true when the column that this factory's metadata marks as its timestamp holds, in every row, the
     * designated timestamp of the table row that the factory read, unchanged, and the rows follow the direction that
     * {@link #getScanDirection()} reports: ascending for {@link #SCAN_DIRECTION_FORWARD}, descending for
     * {@link #SCAN_DIRECTION_BACKWARD} ({@link #SCAN_DIRECTION_OTHER} promises no order). A table rejects NULL in its
     * designated timestamp, so that column holds no NULL. Table scans and their row and index filters, LIMIT, sorts
     * whose first key is that column, and projections and views that keep it answer true. A Parquet export of a
     * lazily type-converted column streams such a plan and writes that column as the file's designated timestamp.
     * <p>
     * Fail-safe: a factory that cannot prove both facts answers false, the default, and such an export goes through a
     * temp table.
     */
    default boolean hasTableScanTimestamp() {
        return false;
    }

    default boolean mayHaveParquetPartitions(SqlExecutionContext executionContext) {
        return false;
    }

    /**
     * Returns a new time frame cursor instance or null if time frames aren't supported by the factory.
     * The returned instance can be used by a worker thread, i.e. the underlying interaction with
     * table reader is synchronized between the time frame instances returned by this method.
     * <p>
     * Unlike with {@link #getTimeFrameCursor(SqlExecutionContext)}, the returned cursor has to be
     * initialized before usage.
     *
     * @return a new concurrent time frame cursor, or null if not supported
     */
    default ConcurrentTimeFrameCursor newTimeFrameCursor() {
        return null;
    }

    /**
     * Returns true when factory's record cursor supports optimized top K (ORDER BY + LIMIT N) loop
     * for the given LONG or TIMESTAMP column.
     *
     * @param columnIndex index of the column to check
     * @return true if the factory supports the fast path for the column
     */
    default boolean recordCursorSupportsLongTopK(int columnIndex) {
        return false;
    }

    /**
     * Returns true if the record cursor supports random access.
     *
     * @return true if random access is supported
     */
    boolean recordCursorSupportsRandomAccess();

    default void revertFromSampleByIndexPageFrameCursorFactory() {
    }

    default void setPushdownFilterCondition(ObjList<PushdownFilterCondition> pushdownFilterConditions) {
    }

    /**
     * Returns true if {@link #newTimeFrameCursor()} returns a cursor that parallel WINDOW and HORIZON
     * JOINs can read: one whose records and timestamps come from the frames of
     * {@link #getPageFrameCursor}. Implies {@link #supportsTimeFrameCursor()}.
     *
     * @return true if the factory supports concurrent time frames
     */
    default boolean supportsConcurrentTimeFrameCursor() {
        return supportsTimeFrameCursor();
    }

    default boolean supportsConcurrentExecutions() {
        return false;
    }

    /**
     * Returns true if the factory supports page frame cursor.
     *
     * @return true if page frame cursor is supported
     */
    default boolean supportsPageFrameCursor() {
        return false;
    }

    /**
     * Returns {@code true} if {@link #getPageFrameCursor(SqlExecutionContext, int)}
     * supports reversing this factory's natural scan order (for example,
     * {@code ORDER_DESC} for a forward scan or {@code ORDER_ASC} for a backward
     * scan) without assertions or silent forward fallback.
     * <p>
     * Fail-safe: defaults to {@code false} so factories that only support forward
     * page frames (such as {@code read_parquet()}, deferred single-symbol filters,
     * or multi-key covering index merges) are excluded from tail-windowing.
     *
     * @return {@code true} if reverse-order page frames are supported
     */
    default boolean supportsReversePageFrameCursor() {
        return false;
    }

    /**
     * Returns true if {@link #getPageFrameCursor(SqlExecutionContext, int)} produces the exact
     * same rows as {@link #getCursor(SqlExecutionContext)} in both
     * {@link PartitionFrameCursorFactory#ORDER_ASC} and
     * {@link PartitionFrameCursorFactory#ORDER_DESC}, with no row-level filter or index lookup
     * omitted. Used by {@code LimitRecordCursorFactory} to serve negative limits by scanning
     * page frames from the end when {@code base.size()} is unknown.
     */
    default boolean supportsReversePageFrameScan() {
        return false;
    }

    /**
     * Returns true when this factory's page-frame cursor ({@link #getPageFrameCursor})
     * yields frames whose column page addresses are fully materialized — a raw
     * page-frame consumer that reads {@code frame.getPageAddress(col)} directly (the
     * parquet {@code /exp} / {@code COPY} DIRECT_PAGE_FRAME export, QWP egress) sees
     * real data.
     * <p>
     * The covering-index single-key scan ({@code sym = 'x'}) instead produces
     * METADATA-ONLY frames: the covered columns are decoded lazily on the async reduce
     * workers (via {@code PageFrameMemoryPool#patchCoveredFrameMemory}) and the raw
     * frame addresses are placeholders, so a direct reader would export all-null
     * covered columns. Such factories return false, and those consumers route them
     * through the row-wise cursor path, which reads the covered columns the same way
     * the serial query path does. Delegates to the base factory so a wrapper over a
     * metadata-only scan reports the same.
     *
     * @return true if raw page-frame addresses are directly readable
     */
    default boolean producesMaterializedPageFrames() {
        final RecordCursorFactory base = getBaseFactory();
        return base == null || base.producesMaterializedPageFrames();
    }

    /**
     * Returns true if this factory supports multiple independent cursors
     * over the same materialized data. When true,
     * {@link #getSharedCursor(SqlExecutionContext, int)} can be called with
     * different consumer IDs to obtain independent cursors.
     */
    default boolean supportsSharedCursors() {
        return false;
    }

    /**
     * Time frames are supported only for full table scan cursors, i.e. "x" queries.
     *
     * @return true if the factory supports time frames
     * and {@link #getTimeFrameCursor(SqlExecutionContext)} can be safely called;
     * {@link #supportsConcurrentTimeFrameCursor()} governs {@link #newTimeFrameCursor()}.
     */
    default boolean supportsTimeFrameCursor() {
        return false;
    }

    /**
     * Returns true if the factory supports UPDATE row ID for the given table.
     *
     * @param tableName the table token
     * @return true if UPDATE row ID is supported
     */
    default boolean supportsUpdateRowId(TableToken tableName) {
        return false;
    }

    /**
     * Adds description of this factory to EXPLAIN output.
     */
    @Override
    default void toPlan(PlanSink sink) {
        sink.type(getClass().getName());
    }

    default void toSink(@NotNull CharSink<?> sink) {
        throw new UnsupportedOperationException("Unsupported for: " + getClass());
    }

    /**
     * @return true if the factory uses a {@link io.questdb.jit.CompiledFilter}.
     */
    default boolean usesCompiledFilter() {
        return false;
    }

    /**
     * Returns true if the factory uses index-based access.
     *
     * @return true if the factory uses index-based access
     */
    default boolean usesIndex() {
        return false;
    }
}
