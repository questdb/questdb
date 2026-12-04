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

import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.async.PageFrameSequence;
import io.questdb.cairo.vm.api.MemoryCARW;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.Plannable;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.ConcurrentTimeFrameCursor;
import io.questdb.griffin.engine.table.PushdownFilterExtractor;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.jit.CompiledFilter;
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

    /**
     * Returns true if this factory may be peeled by the parallel top-K gate, so the
     * page-frame leaf below it can be wrapped by {@code AsyncTopKRecordCursorFactory}
     * and this factory rebuilt over that top-K.
     * <p>
     * Implementations that return {@code true} must also override
     * {@link #translateOrderByColumnToBase(int)} to map ORDER BY indices into the
     * base metadata, and {@link #rewrapOverTopK(RecordCursorFactory, RecordMetadata)}
     * to reconstruct the wrapper over the new top-K factory. The default returns
     * {@code false}, which keeps non-projecting factories and projecting factories
     * that cannot safely splice a top-K below themselves (e.g.
     * {@code ExtraNullColumnCursorFactory}, whose null-column splice has no base
     * counterpart) on the generic Sort light path.
     *
     * @return true if the factory participates in parallel top-K peeling
     */
    default boolean canPeelForTopK() {
        return false;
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

    /**
     * A plan-time upper bound on the number of rows this factory's cursor returns, or -1 when the
     * factory cannot tell. It must be cheap: it may read table metadata, partition row counts, the
     * timestamps that bound an interval inside the partitions it touches and index metadata, but it
     * must not open a record cursor or read column data beyond that. The planner uses it to choose
     * between algorithms that return the same rows, so a wrong answer costs speed, never results.
     * <p>
     * The default answers -1. A factory that only drops rows by a predicate it cannot size keeps
     * the default; the planner then asks its base factory, whose bound is still a bound.
     * <p>
     * A plan cached with the factory keeps the choice made from this estimate until the query is
     * compiled again, however the table grows. Rows a live view holds in memory are not counted.
     *
     * @param executionContext the SQL execution context the query is compiled in
     * @return an upper bound on the row count, or -1 when unknown
     */
    default long estimateRowCountUpperBound(SqlExecutionContext executionContext) {
        return -1;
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

    // to be used in combination with compiled filter
    @Nullable
    default ObjList<Function> getBindVarFunctions() {
        return null;
    }

    // to be used in combination with compiled filter
    @Nullable
    default MemoryCARW getBindVarMemory() {
        return null;
    }

    default IntList getColumnCrossIndex() {
        return null;
    }

    @Nullable
    default CompiledFilter getCompiledFilter() {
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
     * Returns the scan direction of the rows this factory delivers THROUGH
     * {@link #getPageFrameCursor(SqlExecutionContext, int)}, using the same constants as
     * {@link #getScanDirection()}.
     * <p>
     * The two answers coincide for almost every factory, which is why the default simply
     * forwards. They diverge only for a factory that picks between several delegates at open
     * time and cannot offer all of them as page frames: {@link #getScanDirection()} must stay
     * conservative across EVERY delegate it could open, because a record-cursor consumer may
     * receive any of them, whereas a page-frame consumer can only ever receive one of the
     * subset that has frames to give. Answering the conservative direction to a page-frame
     * consumer refuses queries that the delegate making it conservative could not execute.
     * <p>
     * Ask this, not {@link #getScanDirection()}, whenever the caller is about to consume page
     * frames. Ask {@link #getScanDirection()} everywhere else.
     *
     * @return the scan direction of this factory's page frames
     */
    default int getPageFrameScanDirection() {
        return getScanDirection();
    }

    /**
     * Returns the direction of scanning used in this factory:
     * - {@link #SCAN_DIRECTION_FORWARD}, {@link #SCAN_DIRECTION_BACKWARD} - for regular data/interval frame scans
     * - {@link #SCAN_DIRECTION_OTHER} - for some index scans, e.g. cursor-order index lookup with multiple values
     * where order is 'random'.<br>
     * Note: tables with designated timestamp keep rows in timestamp order, so:
     * - forward scan produces rows in ascending ts order
     * - backward scan produces rows in descending ts order
     * <p>
     * This method is deliberately abstract. {@link #SCAN_DIRECTION_FORWARD} is a positive claim that
     * consumers act on - ORDER BY elision, window-order dismissal, ASOF/LT join eligibility, CTAS
     * designated-timestamp inheritance and COPY export partitioning all read it. A default would let a
     * factory make that claim by omission, so every implementation must state its answer explicitly.
     *
     * @return the scan direction
     */
    int getScanDirection();

    /**
     * Asks this factory to stop guaranteeing designated-timestamp order, in exchange
     * for whatever that guarantee costs it. Returns true if it did.
     * <p>
     * A multi-key covering scan pays heavily for the guarantee: it k-way merges its
     * per-key cursors by row id, and the merged frames interleave keys so they carry
     * no resolved symbol key, which makes the async worker arm skip them and decode
     * every row on the cursor thread.
     * <p>
     * Only a CONSUMER may call this, and only one that (a) consumes its base to
     * exhaustion, so no early-exit-on-ordered-stream is given up, and (b) does not
     * depend on row order for its results. A parallel GROUP BY / SAMPLE BY with no
     * order-sensitive aggregate satisfies both. A LIMIT over an ordered scan does
     * NOT -- it relies on the ordered stream to stop early, and losing that is
     * O(limit) -> O(n log n).
     * <p>
     * After a successful call {@link #getScanDirection()} reports
     * {@link #SCAN_DIRECTION_OTHER}, so anything above that trusts scan direction
     * still sees the truth.
     * <p>
     * {@code groupByKeyColumns} carries the consumer's grouping columns, or null when it
     * does not group (a not-keyed aggregate) or cannot describe them. A base may accept an
     * order-sensitive consumer when the grouping is provably confined to one of its
     * ordered runs -- a covering scan grouped by its own index column, where every group
     * draws from one key's ascending posting list. The filter is shared scratch state:
     * read it during the call, never retain it.
     * <p>
     * {@code framePassesPerFrame} is how many separate passes the consumer makes over EACH page
     * frame it is handed -- 1 for a consumer that reads a frame once and updates every aggregate
     * as it goes, N for one that dispatches N independent passes over the same frame. It is a
     * structural property of the consumer, readable off its own dispatch loop, and it is passed
     * because it is the base's per-frame cost MULTIPLIER: a base that trades fewer rows per frame
     * for more frames pays this consumer's per-frame cost once per pass, so the density at which
     * that trade stops paying scales with it. A consumer that does not know may pass 1, which is
     * the value that makes a base most willing to accept -- so a base must not treat it as a
     * safety input. It is a performance hint and nothing else; no correctness property may rest
     * on it.
     */
    default boolean tryDisableTimestampOrdering(
            boolean hasOrderSensitiveAggregates,
            @Nullable ListColumnFilter groupByKeyColumns,
            int framePassesPerFrame
    ) {
        return false;
    }

    /**
     * Returns an independent cursor for the given consumer ID. Idempotent —
     * same sharedId always returns the same cursor instance.
     *
     * @param executionContext SQL execution context
     * @param sharedId         unique consumer identifier (0-based)
     * @return cursor for the given consumer
     */
    default RecordCursor getSharedCursor(SqlExecutionContext executionContext, int sharedId) throws SqlException {
        throw new UnsupportedOperationException();
    }

    /**
     * Returns the original filter expression that can be stolen by parent factories.
     * When {@link #supportsFilterStealing()} returns true, this method should return
     * the original expression of the stolen filter.
     *
     * @return the original filter expression that can be stolen, or null if
     * filter stealing is not supported
     */
    default ExpressionNode getStealFilterExpr() {
        return null;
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
     * Closes everything but base factory and filter.
     */
    default void halfClose() {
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
     * Returns true unless this factory can PROVE its result is stable across two cursor opens.
     * The contract is fail-safe: the default is {@code true} ("assume unstable") and a factory
     * asserts determinism by overriding this to return {@code false} only when every value source
     * it evaluates (projected/aggregate functions, retained filter, interval model, row cursor,
     * child factories) is itself deterministic. A factory that does not override merely loses
     * determinism-dependent optimizations; it can never cause wrong results.
     * <p>
     * Compile-time consumers (for example scalar-subquery timestamp bounds in
     * {@code WhereClauseParser}) use this to avoid pruning optimizations that would re-open the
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
     * Returns true if this factory is guaranteed to produce the same result for every cursor
     * open within a single query execution (same {@code SqlExecutionContext}). This is a weaker
     * property than {@code !isNonDeterministic()}: a factory projecting {@code now()} or a bind
     * variable is non-deterministic across executions, yet stable within one, because those
     * functions re-initialize to the same execution-scoped snapshot on every open.
     * <p>
     * Fail-safe like {@link #isNonDeterministic()}: the default claims stability only for
     * provably deterministic factories, so unknown shapes never enable stability-dependent
     * optimizations (for example scalar-subquery timestamp pruning in {@code WhereClauseParser}).
     * Overriding factories must prove that every value source they evaluate is itself stable
     * within the execution.
     *
     * @return true if every cursor open within one execution yields the same result
     */
    default boolean isStableWithinExecution() {
        return !isNonDeterministic();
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

    /**
     * Re-wraps a freshly-built top-K factory so this factory's output shape is preserved.
     * Default is a pass-through — factories that do not project simply return the top-K.
     * Projection wrappers override to re-create themselves over the new base.
     * <p>
     * Ownership: after this call the caller must not close the original wrapper; its
     * state has either transferred to the returned factory or been dropped on the floor,
     * matching the AsOf/LatestBy peel precedent.
     *
     * @param topK            newly-built top-K factory over the page-frame leaf
     * @param orderedMetadata projected output metadata for the re-wrapped factory
     * @return re-wrapped factory, or {@code topK} unchanged for non-projecting factories
     */
    default RecordCursorFactory rewrapOverTopK(RecordCursorFactory topK, RecordMetadata orderedMetadata) {
        return topK;
    }

    default void setPushdownFilterCondition(ObjList<PushdownFilterExtractor.PushdownFilterCondition> pushdownFilterConditions) {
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

    /**
     * Returns true if the factory stands for nothing more but a filter, so that
     * the above factory (e.g. a parallel GROUP BY one) can steal the filter.
     *
     * @return true if filter stealing is supported
     */
    default boolean supportsFilterStealing() {
        return false;
    }

    /**
     * Whether {@link #getPageFrameCursor} returns an index-gather cursor
     * ({@code IndexGatherPageFrameCursor}): page frames that hold every row of the scan, and tasks
     * that read the rows a symbol list selects through a posting index. Only a consumer that reads
     * rows through those tasks may open it; see {@code IndexGatherRecordCursorFactory}.
     */
    default boolean supportsIndexGatherFrames() {
        return false;
    }

    /**
     * Rows under which a parallel consumer of this factory's page frames reduces them all on the
     * query's thread instead of dispatching them to the workers. The consumer decides it each time
     * it opens, from the rows of the frames it has just built, so a cached plan follows the data.
     * 0, the default, always dispatches.
     */
    default long getLocalReduceMaxRows(SqlExecutionContext executionContext) {
        return 0;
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
     * Translates an ORDER BY column index expressed in this factory's output metadata
     * to the corresponding column index in the base (page-frame) metadata.
     * <p>
     * Returns the input unchanged for factories that do not re-arrange or hide base
     * columns. Returns a negative value if the projected column cannot be resolved
     * to a base column (for example, a computed {@code VirtualRecord} column); the
     * caller must fall back to the generic sort path in that case.
     *
     * @param projectedIndex column index in this factory's output metadata
     * @return column index in the base metadata, or a negative value if unresolvable
     */
    default int translateOrderByColumnToBase(int projectedIndex) {
        return projectedIndex;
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
