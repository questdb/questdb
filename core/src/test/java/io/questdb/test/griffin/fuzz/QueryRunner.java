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

package io.questdb.test.griffin.fuzz;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cutlass.parquet.HybridColumnMaterializer;
import io.questdb.cutlass.parquet.ParquetExportMode;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.EmptyTableRecordCursorFactory;
import io.questdb.griffin.engine.LimitRecordCursorFactory;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.griffin.engine.functions.test.TestFaultFunctionFactory;
import io.questdb.griffin.engine.groupby.CountRecordCursorFactory;
import io.questdb.griffin.engine.groupby.GroupByNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.groupby.GroupByRecordCursorFactory;
import io.questdb.griffin.engine.groupby.GroupingSetsRecordCursorFactory;
import io.questdb.griffin.engine.groupby.StreamGroupByRecordCursorFactory;
import io.questdb.griffin.engine.join.AsyncWindowJoinFastRecordCursorFactory;
import io.questdb.griffin.engine.join.AsyncWindowJoinRecordCursorFactory;
import io.questdb.griffin.engine.orderby.EncodedSortLightRecordCursorFactory;
import io.questdb.griffin.engine.orderby.EncodedSortLimitedLightRecordCursorFactory;
import io.questdb.griffin.engine.orderby.EncodedSortRecordCursorFactory;
import io.questdb.griffin.engine.orderby.LimitedSizeSortedLightRecordCursorFactory;
import io.questdb.griffin.engine.orderby.LongTopKRecordCursorFactory;
import io.questdb.griffin.engine.orderby.SortKeyMaterializingRecordCursorFactory;
import io.questdb.griffin.engine.orderby.SortedLightRecordCursorFactory;
import io.questdb.griffin.engine.orderby.SortedRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncGroupByNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncGroupByRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHashJoinGroupByRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncStreamGroupByRecordCursorFactory;
import io.questdb.griffin.engine.table.FilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.HashJoinGroupByBuildChoiceRecordCursorFactory;
import io.questdb.griffin.engine.table.HorizonJoinNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.table.MultiHorizonJoinNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.table.SelectedRecordCursorFactory;
import io.questdb.griffin.engine.table.VirtualRecordCursorFactory;
import io.questdb.std.Chars;
import io.questdb.std.Files;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.NumericException;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.StringSink;
import io.questdb.test.cairo.Overrides;
import io.questdb.test.cairo.fuzz.FailureFileFacade;
import io.questdb.test.griffin.fuzz.FuzzTableFactory.ParquetMode;
import org.jetbrains.annotations.Nullable;

import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Runs one generated query, materializes every value, and decides whether
 * a thrown exception is acceptable. The oracle is crash-only:
 * <ul>
 *   <li>{@link SqlException} &rarr; accepted (parser, compiler and
 *       type-system errors such as "cannot compare X with Y");</li>
 *   <li>{@link ImplicitCastException} &rarr; accepted (runtime cast
 *       failures for out-of-range literals, including a value that does not
 *       fit the target DECIMAL);</li>
 *   <li>a {@link CairoException} reporting a decimal {@code sum} / {@code avg}
 *       overflow ("... aggregation failed: an overflow occurred") &rarr;
 *       accepted. A high-precision DECIMAL (Decimal256-backed) sum can exceed
 *       Decimal256's 256-bit capacity; that is a genuine, data-dependent
 *       arithmetic limit, not an internal error. See
 *       {@link #isDecimalAggregationOverflow};</li>
 *   <li>anything else, including a bare {@link NumericException} and any
 *       other {@link CairoException} &rarr; reported as a failure. Queries
 *       generated by this fuzzer should never leak either; if one escapes,
 *       the engine is surfacing an internal error through the query API.
 *       See {@link #isAcceptedSkip}.</li>
 * </ul>
 * "Materialize every value" means we call a per-column accessor for every
 * row via {@link CursorPrinter#printColumn}, which exercises the type's
 * read path end to end.
 * <p>
 * Differential modes:
 * <ul>
 *   <li>{@code diffJit} runs the same SQL on the primary table twice
 *       &mdash; once with {@link SqlJitMode#JIT_MODE_ENABLED}, once with
 *       {@link SqlJitMode#JIT_MODE_DISABLED} &mdash; and compares the
 *       two materializations. Catches JIT vs. Java-filter divergences.</li>
 *   <li>{@code diffShadow} rewrites the SQL to read from the shadow
 *       sibling (same data, independently random parquet/index settings)
 *       and compares the two materializations at JIT-off. Catches
 *       silent storage divergences across native/parquet partitions and
 *       across indexed/non-indexed symbol columns.</li>
 *   <li>{@code diffFused} runs a {@link QueryShape#HASH_JOIN_GROUP_BY} query
 *       on the primary at JIT-off a second time with the fused hash join
 *       GROUP BY disabled and compares it with the pivot, which may use the
 *       fused plan. Catches a fused planner that accepts a query it cannot
 *       answer, or a fused operator that answers it wrong: either returns the
 *       same wrong rows on every other axis, because every other axis runs
 *       the fused plan on both sides.</li>
 *   <li>A query that carries a {@link GeneratedQuery#fencedSql()} runs it on
 *       the primary at JIT-off and compares it with the pivot. The fenced
 *       form keeps its filters above a set operation, or above an outer join
 *       it would otherwise reduce, so this catches a filter the planner pushed
 *       into the set's branches where it means something else than over the
 *       column the set returns, or below the join onto rows the join never
 *       pairs: every other axis runs the pushed plan on both sides.</li>
 *   <li>the map page axis, on when the runner gets the engine's
 *       {@link Overrides}, runs every query on the primary at JIT-off once
 *       more, and an equi-join GROUP BY query several more times, with
 *       {@code cairo.sql.small.map.page.size} cut to a few hundred bytes at
 *       most, and compares each run with the pivot. When the pivot
 *       used the fused hash join GROUP BY, it also reruns the fused axis's
 *       ordinary run with the small page and compares the two ordinary runs.
 *       The fuzz tables hold at most 150 rows, so with the default page no
 *       map ever grows; with a small one the maps grow while operators hold
 *       cursors and flyweights into them. Catches an operator that keeps an
 *       address into a map across a call that can grow it, such as the RIGHT
 *       and FULL hash joins that iterated a stale map cursor over their
 *       unmatched build rows after the probe grew the key map.</li>
 *   <li>the reference axis runs a query's {@link GeneratedQuery#referenceSql()}, an
 *       independent rewrite that must return the same rows, on the primary at JIT-off and
 *       compares it with the pivot. {@code GroupingSetsClause} writes one for every grouping
 *       sets query: the UNION ALL of one plain GROUP BY per grouping set. The axis compares only
 *       when both queries run: the rewrite exists to check the rows grouping sets return, not
 *       which queries they accept. Catches wrong subtotals, a lost or duplicated grouping set and
 *       a wrong GROUPING_ID, which every other axis would reproduce on both of its sides.
 *       {@code HorizonJoinClause} writes one for a keyed HORIZON JOIN that repeats its key: the
 *       same query with the single key. Catches keys that the code generator encodes wrongly
 *       when one column sits at two key positions. {@code GroupByClause} and
 *       {@code SampleByClause} write one for a query with HAVING: its grouping as a derived
 *       table that an outer WHERE filters. Catches
 *       a HAVING condition that reads the wrong aggregate or key, that filter pushdown moves
 *       below the aggregation when it reads an aggregate, or that does not compile while its
 *       rewrite runs.</li>
 *   <li>the spelling axis runs a query's {@link GeneratedQuery#spellingSql()}, the same query
 *       with {@code CASE WHEN x = 1}, {@code extract('day', ts)} and {@code ::TYPE} in place of
 *       {@code CASE x WHEN 1}, {@code extract(day FROM ts)} and {@code cast(x AS TYPE)}, on the
 *       primary at JIT-off and compares it with the pivot. Unlike the reference axis it also
 *       fails when only one of the two compiles: the parser must read both spellings the same
 *       way, so a keyword form it rejects is a parser bug, not a rejected query. Catches CASE
 *       parsing bugs such as FROM in {@code extract(day FROM ts)} read as a CASE keyword, which
 *       the crash-only oracle would take for an ordinary SqlException.</li>
 * </ul>
 * The two modes share a pivot: {@code primary @ JIT-off}. With both
 * enabled, three runs per query are required (primary @ JIT-on,
 * primary @ JIT-off, shadow @ JIT-off); the JIT diff compares the first
 * two, the storage diff compares the second and third. Either divergence
 * fails the query, and the failure message names the axis.
 * <p>
 * Row-set comparison is a multiset comparison of row hashes (see
 * {@link RowSetDigest}) so parallel iteration order does not produce false
 * positives. {@code deterministic=false}
 * queries (LIMIT over parallel GROUP BY / hash join etc.) compare row
 * counts only.
 * <p>
 * Independently of the diff axes, every materialization is also checked
 * for per-cursor self-consistency: after the first pass the cursor is
 * rewound with {@link RecordCursor#toTop()} and re-iterated, and the
 * second pass must reproduce the first (same multiset for a deterministic
 * query, same row count otherwise); {@code toTop()} must leave
 * {@code preComputedStateSize()} unchanged; and {@code size()} / {@code
 * calculateSize()} must agree with the materialized row count.
 * {@code toTop()} may re-execute, as Async Stream Group By does, but must
 * reproduce the first pass exactly, floating-point values included, so these
 * properties hold for every cursor regardless of access path -- a violation
 * is always a real bug, never a benign artifact,
 * so unlike the diff axes this check has no skip valves. It runs on every
 * pass (primary, shadow, JIT-on/off, bind), so each distinct factory shape
 * gets exercised.
 * <p>
 * Two storage-diff escape valves keep the oracle focused on data
 * correctness rather than planner artifacts:
 * <ul>
 *   <li>If both sides throw the same allowlisted exception class (even
 *       with different messages), the query was rejected by both paths
 *       and treated as skip. Index/parquet differences can change which
 *       sub-expression the compiler reports first.</li>
 *   <li>If exactly one side throws a known planner-sensitivity error
 *       (currently the time-series-join ASC-timestamp check), the diff
 *       is treated as skip. That check inspects cursor metadata that
 *       legitimately differs between an indexed-symbol lookup (loses
 *       TS-ASC) and a full scan (preserves it).</li>
 * </ul>
 */
public class QueryRunner {
    // Page sizes the map page axis tries on an equi-join GROUP BY query, against one on any other
    // query. A RIGHT or FULL hash join grows its key map on the probe only when the build left the
    // heap all but full, which happens at one build key count per doubling of the heap, so a page
    // size catches it on roughly one build of N keys in N. Each page size moves those counts.
    static final int MAP_PAGE_VARIANTS_HASH_JOIN = 12;
    // FP-column mask of an Outcome that never produced a projection (it threw).
    // reconcilePair only consults the masks when both sides succeeded, so this
    // is never read; it keeps the record's accessor total.
    private static final boolean[] EMPTY_FP_MASK = new boolean[0];
    // Fault-injection tuning. The malloc fault arms the RSS limit at the
    // post-compile usage plus a small random slack so the next native heap
    // allocation in the cursor-construction/iteration phase trips the real
    // out-of-memory path (see runRawMallocFault for why arming waits until
    // after compile); the file fault fails one of the first N filesystem ops;
    // and the per-query leak slack absorbs pooled growth that survives a
    // releaseInactive() drain (the compiler cache is excluded separately, see
    // stableMemUsed). The slack stays small: arming after compile already skips
    // the parser/compiler allocations, so a wide slack would only let the
    // cursor phase's own allocations slip under the limit and no-op the fault.
    private static final long FAULT_MALLOC_SLACK_MIN = 0;
    private static final int FAULT_MALLOC_SLACK_RANGE = 4 * 1024;
    private static final int FAULT_MAX_FILE_OPS = 48;
    private static final int FAULT_MAX_FN_CALLS = 40;
    private static final long FAULT_MEM_LEAK_SLACK = 256 * 1024;
    // The map page axis draws its page size from [MAP_PAGE_SIZE_MIN, MAP_PAGE_SIZE_MIN +
    // MAP_PAGE_SIZE_RANGE). A map whose heap grows by doubling ends a build exactly full at one
    // entry count per doubling, and the page size decides which counts those are, so a spread of
    // page sizes, most of them not a power of two, varies the counts across queries. A page that
    // is not a multiple of 8 also leaves OrderedMap's 8-byte aligned append position past the end
    // of a small heap, so the next lookup grows the map whatever the entry count.
    private static final int MAP_PAGE_SIZE_MIN = 8;
    private static final int MAP_PAGE_SIZE_RANGE = 505;
    // A map page that cannot hold one entry fails the query with a configuration error. The axis
    // doubles the page up to this many times, so it runs with a page just above the entry size.
    private static final int MAP_PAGE_MAX_DOUBLINGS = 10;
    private final boolean diffFused;
    private final boolean diffJit;
    private final boolean diffShadow;
    private final boolean diffStream;
    private final CairoEngine engine;
    private final SqlExecutionContext executionContext;
    // The columns of the cursor that checkExportedSymbolKeys() reads the keys of
    private final IntList exportedSymbolColumns = new IntList();
    // Per entry of exportedSymbolColumns: the table symbol map through which the export resolves the column's keys
    private final ObjList<SymbolMapReader> exportedSymbolMaps = new ObjList<>();
    // The engine's FilesFacade when it is a FailureFileFacade, which enables FILE
    // faults; null otherwise (then FILE is dropped from faultTypes).
    private final FailureFileFacade failureFf;
    // Fault kinds available this run; FILE is present only when failureFf != null.
    private final FaultType[] faultTypes;
    // Per-type count of faults armed on a query, indexed by FaultType.ordinal().
    // A fault that arms but is never reached (the query did fewer ops than the
    // random trigger point, or allocated less than the malloc slack) is a no-op;
    // the armed-vs-fired ratio measures how often each fault kind actually bites.
    private final int[] faultsArmedByType = new int[FaultType.values().length];
    // Count of injected faults that actually fired (vs armed but not reached).
    // Successful runs, on any axis, whose plan picks the build of an INNER fused hash join GROUP BY
    // per execution. It shows that the generator's interval conjuncts reach that plan.
    private int buildChoiceRuns;
    private int faultsFired;
    // Per-type count of faults that actually fired, indexed by FaultType.ordinal().
    private final int[] faultsFiredByType = new int[FaultType.values().length];
    // Null disables the map page axis.
    private final Overrides mapPageOverrides;
    // Comparisons the map page axis ran: one per page size it tried on a differential query, and
    // as many again on a query whose pivot used the fused hash join GROUP BY.
    private int mapPageAxisRuns;
    // Queries on which the fused axis compared two runs, those among them whose pivot compiled
    // and ran, and those whose pivot used the fused hash join GROUP BY. Only the last compare two
    // different plans, so they are what keeps the axis from going vacuous.
    private int fusedAxisCompletedRuns;
    private int fusedAxisRuns;
    private int fusedAxisSelected;
    private int streamAxisRuns;
    private final TextPlanSink planSink = new TextPlanSink();
    private final boolean primaryHasAnyParquet;
    private final Pattern[] primaryPatterns;
    // Comparisons the reference axis ran per query shape, i.e. queries whose rewrite and pivot both ran.
    private final int[] referenceAxisRuns = new int[QueryShape.values().length];
    // Comparisons the spelling axis ran in which both spellings ran.
    private int spellingAxisRuns;
    // Worker-thread name prefix of the query pool, used to scope a parallel FILE
    // fault to the query execution (test thread + query workers). See runFault.
    private final String queryWorkerNamePrefix;
    private final LongList retainedRowsAtRuns = new LongList();
    private final RowSetDigest rowsA = new RowSetDigest();
    private final RowSetDigest rowsB = new RowSetDigest();
    private final RowSetDigest rowsC = new RowSetDigest();
    private final RowSetDigest rowsD = new RowSetDigest();
    private final RowSetDigest rowsE = new RowSetDigest();
    private final RowSetDigest rowsF = new RowSetDigest();
    private final RowSetDigest rowsG = new RowSetDigest();
    // Scratch rows for the serial WINDOW JOIN run that places a decimal overflow
    // inside or past a LIMIT, see isCleanWithSerialWindowJoin().
    private final RowSetDigest rowsSerial = new RowSetDigest();
    // Scratch rows for the toTop() re-iteration pass; compared against the
    // first pass to confirm the cursor reproduces its result set on rewind.
    private final RowSetDigest rowsToTop = new RowSetDigest();
    private final boolean shadowHasAnyParquet;
    private final String[] shadowReplacements;
    private final boolean verifyCursor;

    public QueryRunner(
            CairoEngine engine,
            SqlExecutionContext executionContext,
            boolean diffJit,
            boolean diffShadow,
            boolean diffFused,
            boolean diffStream,
            Overrides mapPageOverrides,
            boolean verifyCursor,
            ObjList<FuzzTable> tables,
            String queryWorkerNamePrefix
    ) {
        this.engine = engine;
        this.executionContext = executionContext;
        this.diffFused = diffFused;
        this.mapPageOverrides = mapPageOverrides;
        this.diffJit = diffJit;
        this.diffShadow = diffShadow;
        this.diffStream = diffStream;
        this.verifyCursor = verifyCursor;
        this.queryWorkerNamePrefix = queryWorkerNamePrefix;
        this.failureFf = engine.getConfiguration().getFilesFacade() instanceof FailureFileFacade ff ? ff : null;
        this.faultTypes = failureFf != null
                ? new FaultType[]{FaultType.FILE, FaultType.FUNCTION, FaultType.MALLOC}
                : new FaultType[]{FaultType.FUNCTION, FaultType.MALLOC};
        if (diffShadow) {
            int n = tables.size();
            primaryPatterns = new Pattern[n];
            shadowReplacements = new String[n];
            boolean primaryParquet = false;
            boolean shadowParquet = false;
            for (int i = 0; i < n; i++) {
                FuzzTable t = tables.getQuick(i);
                FuzzTable shadow = t.getShadow();
                if (shadow == null) {
                    throw new IllegalArgumentException("diffShadow requires every table to have a shadow sibling: " + t.getName());
                }
                primaryPatterns[i] = Pattern.compile("\\b" + Pattern.quote(t.getName()) + "\\b");
                shadowReplacements[i] = Matcher.quoteReplacement(shadow.getName());
                primaryParquet |= t.getParquetMode() != ParquetMode.NONE;
                shadowParquet |= shadow.getParquetMode() != ParquetMode.NONE;
            }
            primaryHasAnyParquet = primaryParquet;
            shadowHasAnyParquet = shadowParquet;
        } else {
            primaryPatterns = null;
            shadowReplacements = null;
            primaryHasAnyParquet = false;
            shadowHasAnyParquet = false;
        }
    }

    /**
     * Picks a fault kind for an injected query, uniformly among the kinds available
     * this run (see {@link #faultTypes}). Called before query generation so a
     * {@link FaultType#FUNCTION} pick can ask the generator to emit the fault
     * function; draws once from {@code rnd} so replay reproduces the choice.
     */
    public FaultType chooseFaultType(Rnd rnd) {
        return faultTypes[rnd.nextInt(faultTypes.length)];
    }

    public int getFaultsArmed(FaultType type) {
        return faultsArmedByType[type.ordinal()];
    }

    public int getFaultsFired() {
        return faultsFired;
    }

    public int getFaultsFired(FaultType type) {
        return faultsFiredByType[type.ordinal()];
    }

    public int getBuildChoiceRuns() {
        return buildChoiceRuns;
    }

    /**
     * Queries on which the fused axis ran and the pivot, the run with the fused hash join GROUP BY
     * enabled, returned rows rather than an error. A generated query that fails to compile fails
     * in both plans alike, so it says nothing about whether the planner still selects the fused
     * plan; a fused plan that fails where the ordinary one does not is a divergence instead.
     */
    public int getFusedAxisCompletedRuns() {
        return fusedAxisCompletedRuns;
    }

    /**
     * Queries on which the fused axis ran: a {@link QueryShape#HASH_JOIN_GROUP_BY} query, with
     * the axis enabled and the fused hash join GROUP BY available to the pivot.
     */
    public int getFusedAxisRuns() {
        return fusedAxisRuns;
    }

    /**
     * Queries on which the fused axis compared the fused plan against the ordinary plan: the
     * pivot compiled to the fused hash join GROUP BY and the second run to the ordinary plan.
     */
    public int getFusedAxisSelected() {
        return fusedAxisSelected;
    }

    public int getStreamAxisRuns() {
        return streamAxisRuns;
    }

    /**
     * Comparisons the map page axis ran, against the pivot and, for a query whose pivot used the
     * fused hash join GROUP BY, against the fused axis's ordinary run.
     */
    public int getMapPageAxisRuns() {
        return mapPageAxisRuns;
    }

    /**
     * Comparisons the reference axis ran for the shape: queries with a reference rewrite whose
     * pivot and rewrite both ran to completion.
     */
    public int getReferenceAxisRuns(QueryShape shape) {
        return referenceAxisRuns[shape.ordinal()];
    }

    /**
     * Comparisons the spelling axis ran in which both spellings compiled and ran to completion.
     */
    public int getSpellingAxisRuns() {
        return spellingAxisRuns;
    }

    /**
     * The rows that results of earlier runs of the last query held when each run of it started.
     */
    LongList getRetainedRowsAtRuns() {
        return retainedRowsAtRuns;
    }

    /**
     * Reports whether {@code type} can be armed at all this run. FILE needs the engine's FilesFacade
     * to be a {@link FailureFileFacade}; without it the constructor drops FILE from {@link #faultTypes}
     * and the fuzzer never arms one. That disarm reads as "armed 0, fired 0", so no fire-count floor
     * can see it - only this check can.
     */
    public boolean isFaultTypeAvailable(FaultType type) {
        for (int i = 0, n = faultTypes.length; i < n; i++) {
            if (faultTypes[i] == type) {
                return true;
            }
        }
        return false;
    }

    public Result run(GeneratedQuery query) {
        retainedRowsAtRuns.clear();
        // A per-cursor self-consistency violation detected by any runOnce pass
        // surfaces as a CursorCheckException so it can short-circuit the
        // per-axis reconciliation in runQuery; catch it here and report it as a
        // fuzz failure like any other.
        try {
            return runQuery(query);
        } catch (CursorCheckException e) {
            // A re-pass that surfaced a per-row runtime error the first pass did
            // not is accepted parallel LIMIT non-determinism, not a cursor-reuse
            // defect; report it as a skip. See CursorCheckException.
            if (e.tolerated) {
                return Result.skipped(e.getMessage());
            }
            return Result.failed(query.sql(), e);
        } finally {
            // drop the arrays of a large result before the next query
            rowsA.clear();
            rowsB.clear();
            rowsC.clear();
            rowsD.clear();
            rowsE.clear();
            rowsF.clear();
            rowsG.clear();
            rowsSerial.clear();
            rowsToTop.clear();
        }
    }

    /**
     * Runs one query with a fault injected, applying a crash-and-recover oracle
     * instead of the differential one (a faulting query is not comparable). The
     * fault is armed at a random trigger point, the query runs once, and then:
     * <ol>
     *   <li>a fired fault must not be swallowed -- the query must throw (except a
     *       FILE op failure, which the engine may legitimately handle);</li>
     *   <li>after the cursor closes, native memory and open file descriptors must
     *       return to their pre-fault baseline (a drained-pool delta), proving the
     *       factory freed its resources on the error path;</li>
     *   <li>with the fault removed, the same query must run cleanly.</li>
     * </ol>
     * A query that throws without the fault firing is a benign skip when the error
     * is user-facing, or a failure otherwise. {@code rnd} supplies the trigger
     * point so replay reproduces the run.
     * <p>
     * {@code parallel} reports whether the query runs with parallel SQL execution
     * enabled (all fault types do when the parallel-fault knob is on). For a FILE
     * fault it also selects the query-execution scope so the fault can fire on a
     * reduce worker. It relaxes oracle 1 for a query that terminates early: under
     * the eager parallel reduce, a fired
     * {@code test_fault()} can land on a page frame whose rows the query never
     * reads, so its throw is discarded on a worker and the query still returns a
     * result. Whether the throw propagates or gets discarded depends on worker
     * timing, so both outcomes must reach the same verdict for replay to be
     * stable; the relaxed oracle lets the discarded case fall through to the same
     * leak / fd / recovery checks the propagating case runs. The early termination
     * can be a row limit the optimiser pushes into the scan (an explicit
     * {@code LIMIT}, notably the implicit {@code LIMIT 1} of {@code SELECT max(ts)
     * ...} and its min/first/last siblings over the designated timestamp; see
     * {@link #planHasPushedLimit}), an early-exit non-keyed group by such as
     * {@code count_distinct} over a constant or a fully-enumerated symbol, which
     * stops at the first matching row (see {@link #factoryHasEarlyExitGroupBy}), or
     * a streaming consumer (a window function or a bare projection) under a
     * {@code LIMIT} that stops pulling once the limit is met. The last case is
     * tolerated only when the spine carries no blocking aggregation: a
     * {@code LIMIT} over {@code count()}/{@code sum()}/{@code GROUP BY} does not
     * stop the scan, so a fault fired there must surface (see
     * {@link #factoryHasBlockingAggregation}).
     */
    public Result runFault(GeneratedQuery query, FaultType type, Rnd rnd, boolean parallel) {
        String sql = query.sql();
        faultsArmedByType[type.ordinal()]++;
        // Drain pooled readers/writers so the post-fault delta reflects this query
        // alone, not state a pool legitimately retains across queries.
        engine.releaseInactive();
        long memBefore = stableMemUsed();
        long fdBefore = Files.getOpenFileCount();

        int fileFailBaseline = failureFf != null ? failureFf.failureGenerated() : 0;
        // Saved unconditionally for MALLOC: the limit is armed inside
        // runRawMallocFault after compile, so restore the prior value here
        // whether or not the run reached the arming point.
        long savedRssLimit = Unsafe.getRssMemLimit();
        // Drawn here (not inside runRawMallocFault) so a MALLOC query draws
        // exactly one rnd op whether or not it compiles, matching the FILE /
        // FUNCTION arming draws and keeping the seeded stream replay-stable.
        long mallocSlack = 0;
        switch (type) {
            // One rnd draw whether serial or parallel, keeping the seeded stream
            // replay-stable. Parallel scopes the fault to the query execution so it
            // can also fire on a reduce worker; serial keeps the single-thread scope.
            case FILE -> {
                int failAfter = 1 + rnd.nextInt(FAULT_MAX_FILE_OPS);
                if (parallel) {
                    failureFf.setToFailAfterOnQueryThreads(failAfter, queryWorkerNamePrefix);
                } else {
                    failureFf.setToFailAfterOnCurrentThread(failAfter);
                }
            }
            case MALLOC -> mallocSlack = FAULT_MALLOC_SLACK_MIN + rnd.nextInt(FAULT_MALLOC_SLACK_RANGE);
            case FUNCTION -> TestFaultFunctionFactory.armToFailAfter(rnd.nextInt(FAULT_MAX_FN_CALLS));
        }
        Outcome outcome;
        // Read the file-failure count and contamination before disarming:
        // clearFailures() resets them.
        int fileFiredAfter = fileFailBaseline;
        String contaminatingThread = null;
        try {
            outcome = type == FaultType.MALLOC ? runRawMallocFault(sql, rowsA, mallocSlack) : runRaw(sql, rowsA);
            if (failureFf != null) {
                fileFiredAfter = failureFf.failureGenerated();
                contaminatingThread = failureFf.contaminatingThreadName();
            }
        } finally {
            switch (type) {
                case FILE -> failureFf.clearFailures();
                case MALLOC -> Unsafe.setRssMemLimit(savedRssLimit);
                case FUNCTION -> TestFaultFunctionFactory.disarm();
            }
        }
        boolean faultFired = switch (type) {
            case FILE -> fileFiredAfter > fileFailBaseline;
            case MALLOC -> outcome.failure instanceof CairoException ce && ce.isOutOfMemory();
            case FUNCTION -> TestFaultFunctionFactory.faultsTriggered() > 0;
        };
        if (faultFired) {
            faultsFired++;
            faultsFiredByType[type.ordinal()]++;
        }
        // Premise check: a background thread touching the armed facade means a job
        // leaked into the quiesced query phase, shifting the trigger point and
        // polluting the leak oracle. Report it rather than misattribute the result.
        if (contaminatingThread != null) {
            return Result.failed(sql, new AssertionError(
                    "fault " + type + " contaminated by background thread " + contaminatingThread + ": " + sql));
        }
        // Oracle 1: the fault must not be swallowed. A FILE op failure may be
        // handled gracefully (a non-fatal -1 return), so only the deterministic
        // throws (MALLOC OOM, FUNCTION throw) are required to surface.
        if (outcome.failure == null) {
            // Under parallel execution a fired FUNCTION fault can land on a page
            // frame whose rows the query never reads: the eager reduce throws on a
            // worker, but the frame's result is discarded and the query completes.
            // That is legitimate early-termination, not a swallowed error, so let it
            // fall through to the leak / fd / recovery checks below (which the
            // propagating case runs too, keeping the verdict timing-independent).
            // Three shapes reach an early termination the eager reduce outruns:
            //   - a row-limit cutoff the optimiser pushes into the page-frame scan:
            //     an explicit LIMIT pushed into the async filter, or the implicit
            //     LIMIT 1 of the min/max/first/last(designated timestamp) rewrite,
            //     which leaves no "limit" keyword in the SQL. Both render the
            //     "limit: N" scan marker (see planHasPushedLimit);
            //   - an early-exit non-keyed group by: count_distinct over a constant
            //     or a fully-enumerated symbol stops at the first matching row once
            //     the aggregate is final (see factoryHasEarlyExitGroupBy);
            //   - a streaming consumer (a window function or a bare projection)
            //     under a LIMIT: the consumer stops pulling after the LIMIT is met,
            //     so a fault on a frame the eager reduce filtered past the cutoff is
            //     discarded -- the same early termination a pushed LIMIT gives, but
            //     the window/projection between the scan and the LIMIT stops the
            //     optimiser pushing the "limit: N" marker into the async filter.
            // The SQL-text LIMIT match alone is too coarse: a LIMIT over a blocking
            // aggregate (count()/sum()/avg()/GROUP BY ... LIMIT N) does not stop the
            // scan -- the aggregate drains every frame before the LIMIT can apply --
            // so a fault that fires there must surface and must not be tolerated.
            // factoryHasBlockingAggregation gates the text arm out for exactly those.
            boolean discardedEarly = parallel
                    && (outcome.hasPushedLimit
                    || outcome.hasEarlyExitGroupBy
                    || (Chars.containsLowerCase(sql, "limit") && !outcome.hasBlockingAggregation));
            if (faultFired && type != FaultType.FILE && !discardedEarly) {
                return Result.failed(sql, new AssertionError(
                        "fault " + type + " fired but the query returned a result (swallowed): " + sql));
            }
        } else if (!faultFired) {
            // The query threw, but not because of our fault: a user-facing error is
            // a legitimate skip, anything else is a real crash surfaced incidentally.
            if (isAcceptedSkip(outcome.failure)) {
                return Result.skipped("fault " + type + " not reached, query rejected: " + outcome.exceptionClass);
            }
            return Result.failed(sql, outcome.failure);
        }
        // Oracle 2: the factory must have freed its resources on the error path.
        engine.releaseInactive();
        long memLeak = stableMemUsed() - memBefore;
        if (memLeak > FAULT_MEM_LEAK_SLACK) {
            return Result.failed(sql, new AssertionError(
                    "fault " + type + " leaked " + memLeak + " bytes of native memory: " + sql));
        }
        long fdLeak = Files.getOpenFileCount() - fdBefore;
        if (fdLeak > 0) {
            return Result.failed(sql, new AssertionError(
                    "fault " + type + " leaked " + fdLeak + " file descriptor(s): " + sql));
        }
        // Oracle 3: with the fault removed, the same query must run cleanly.
        Outcome recovery = runRaw(sql, rowsB);
        if (recovery.failure != null && !isAcceptedSkip(recovery.failure)) {
            return Result.failed(sql, new AssertionError(
                    "query did not recover after " + type + " fault: "
                            + recovery.exceptionClass + ": " + recovery.exceptionMessage, recovery.failure));
        }
        return Result.ok();
    }

    /**
     * Test hook: {@link #setUpExportedSymbolKeyCheck} calls it with the SYMBOL columns that a query's export keeps and
     * the maps through which {@link #checkExportedSymbolKeys} resolves their keys. Does nothing; a test overrides it to
     * replace a map, so that the check meets a wrong map, which only a broken export picks.
     */
    void onExportedSymbolMapsCollected(IntList columns, ObjList<SymbolMapReader> symbolMaps) {
    }

    /**
     * Test hook: {@link #runOnce} opens the cursor of each differential run through it. Returns the factory's cursor;
     * a test overrides it to wrap the cursor, so that a re-pass of the cursor checks meets an error the first pass did
     * not.
     */
    RecordCursor openCursor(RecordCursorFactory factory) throws SqlException {
        return factory.getCursor(executionContext);
    }

    // The rows that a factory aggregating its whole input yields when that input holds none: one for a
    // non-keyed aggregate, a non-keyed HORIZON JOIN included, and one per set that rolls every key up
    // for GROUPING SETS, ROLLUP and CUBE. -1 for any other factory.
    private static int aggregateRowsOverNoRows(RecordCursorFactory f) {
        if (f instanceof CountRecordCursorFactory || f instanceof GroupByNotKeyedRecordCursorFactory
                || f instanceof HorizonJoinNotKeyedRecordCursorFactory || f instanceof MultiHorizonJoinNotKeyedRecordCursorFactory) {
            return 1;
        }
        if (f instanceof GroupingSetsRecordCursorFactory groupingSets) {
            return groupingSets.getGrandTotalSetCount();
        }
        return -1;
    }

    /**
     * Builds the per-output-column FLOAT/DOUBLE mask for a projection. Cell
     * {@code i} of a materialized row is FP-typed iff {@code mask[i]} is true;
     * only those cells get the floating-point reduction-order tolerance, so an
     * exact (integer / non-FP) column always compares bit for bit.
     */
    private static boolean[] buildFpColumnMask(RecordMetadata metadata, int columnCount) {
        boolean[] mask = new boolean[columnCount];
        for (int i = 0; i < columnCount; i++) {
            int type = metadata.getColumnType(i);
            mask[i] = type == ColumnType.FLOAT || type == ColumnType.DOUBLE;
        }
        return mask;
    }

    /**
     * Formats a per-cursor-check failure message: the reason, the SQL, and the
     * first-pass row dump. When {@code secondPass} is non-null (the toTop
     * re-iteration diff) it is appended as a second dump so the divergence is
     * visible; the {@code size()} / {@code calculateSize()} checks pass null
     * since they compare a count against a single materialization.
     */
    private static String cursorFailureMessage(String reason, String sql, RowSetDigest firstPass, int firstRowsRead,
                                               RowSetDigest secondPass, int secondRowsRead) {
        final StringSink sink = new StringSink();
        sink.put(reason).put(":\n").put("  sql: ").put(sql).put('\n');
        if (secondPass != null) {
            RowSetDigest.appendDiff(sink, firstPass, "first pass", secondPass, "second pass");
        }
        sink.put("  first pass (").put(firstRowsRead).put(" rows):\n").put(firstPass);
        if (secondPass != null) {
            sink.put("  second pass (").put(secondRowsRead).put(" rows):\n").put(secondPass);
        }
        return sink.toString();
    }

    /**
     * Per-column AND of the two compared projections' FP masks. A cell only earns
     * the floating-point reduction-order tolerance when BOTH sides type its column
     * as FLOAT/DOUBLE.
     * <p>
     * The two sides usually share a projection, but the bind axis does not
     * guarantee it: bind values are bound as STRINGs, so the bind form's overload
     * resolution can type a projection column differently from the literal form's
     * -- that asymmetry is the whole premise of the axis. Taking the mask from one
     * side would then let an integer column inherit the FP tolerance, which at
     * magnitude 2^17 and above is wide enough to swallow a one-unit divergence: the
     * exact class of bug the bind axis exists to surface.
     * <p>
     * Where the two masks disagree the intersection compares the cell exactly, so
     * the type divergence itself surfaces as a divergence rather than a skip.
     */
    static boolean[] intersectFpColumnMasks(boolean[] a, boolean[] b) {
        int n = Math.min(a.length, b.length);
        boolean[] mask = new boolean[n];
        for (int i = 0; i < n; i++) {
            mask[i] = a[i] && b[i];
        }
        return mask;
    }

    /**
     * The errors a generated query may legitimately raise. A bare
     * {@link NumericException} is not among them: every decimal operation the
     * generator can emit reports its arithmetic limits as a typed error
     * instead. A cast to DECIMAL rewraps the parser's or the rescaler's
     * failure as an {@link ImplicitCastException}, {@code sum} / {@code avg}
     * raise the {@link CairoException} {@link #isDecimalAggregationOverflow}
     * matches, and a comparison aligns scales without throwing. So a
     * {@code NumericException} that escapes means an operator leaked an
     * internal arithmetic error through the query API.
     */
    private static boolean isAcceptedSkip(Throwable t) {
        return t instanceof SqlException
                || t instanceof ImplicitCastException
                || isDecimalAggregationOverflow(t);
    }

    /**
     * A high-precision DECIMAL (Decimal256-backed, precision &gt; 38) {@code sum}
     * or {@code avg} can legitimately overflow: summing values near the
     * DECIMAL(76) maximum exceeds Decimal256's 256-bit capacity. The result is
     * genuinely unrepresentable -- the non-window group-by {@code avg} /
     * {@code sum} produces the identical overflow on the same data, and
     * {@code WindowDecimalFunctionTest} pins it as the expected behaviour. This
     * is a data-dependent arithmetic limit, not an internal engine error, so the
     * oracle skips it rather than reporting it as a failure. It is the only
     * overflow {@link #isAcceptedSkip} tolerates.
     * <p>
     * The decimal sum/avg factories report this through two distinct
     * {@link CairoException} message shapes, both of which carry the word
     * "overflow":
     * <ul>
     *     <li>the explicit overflow-flag path emits
     *     {@code "... aggregation failed: an overflow occurred"} after
     *     {@code Decimal256.hasOverflowed()} trips;</li>
     *     <li>a wrapping path catches a {@link Decimal256}
     *     {@link NumericException} from {@code uncheckedAdd}/{@code divide} and
     *     concatenates its flyweight message, which begins {@code "Overflow in
     *     ..."} (addition, division, multiplication, or scale adjustment).</li>
     * </ul>
     * The match therefore requires <em>both</em> "aggregation failed" and
     * "overflow" (case-insensitive). A bare "aggregation failed" check would also
     * swallow a future non-overflow {@code NumericException} that the wrapping
     * path concatenates verbatim -- a division-by-zero, an invalid scale, or any
     * genuine engine bug -- silently turning a possible wrong result into an
     * accepted skip. Demanding "overflow" reports those as failures instead.
     */
    private static boolean isDecimalAggregationOverflow(Throwable t) {
        if (!(t instanceof CairoException ce)) {
            return false;
        }
        final CharSequence msg = ce.getFlyweightMessage();
        return Chars.contains(msg, "aggregation failed") && Chars.containsLowerCase(msg, "overflow");
    }

    /**
     * Whether the two runs that the axis {@code diffName} compares can fold the same WHERE
     * differently. A contradiction on an indexed SYMBOL ('sym = 5 AND sym = 42') folds only where
     * the column is indexed, which the storage axis's primary and shadow choose independently, and
     * a literal folds where its bind variable stays opaque. Every other axis runs the query, or on
     * the spelling axis its plain spelling, on the same tables, so both of its runs fold alike.
     */
    private static boolean isFoldAsymmetricAxis(String diffName) {
        return diffName.startsWith("storage") || diffName.startsWith("bind variable");
    }

    /**
     * One outcome threw an allowlisted cast error, the other succeeded.
     * Without checking row count or access path. Caller restricts when to apply
     * this -- see the bind-axis use site for rationale.
     */
    private static boolean isFoldOrderAsymmetry(Outcome a, Outcome b) {
        Outcome erroring = a.failure != null ? a : b;
        Outcome succeeding = a.failure != null ? b : a;
        if (erroring.failure == null || succeeding.failure != null) {
            return false;
        }
        return erroring.failure instanceof ImplicitCastException;
    }

    /**
     * Erroring side threw a per-row runtime cast error on a non-fused plan while the
     * succeeding side ran a fused INNER hash join GROUP BY whose chosen build was empty.
     * {@code AsyncHashJoinGroupByRecordCursor} skips probing when an INNER build produces
     * zero rows ({@code !atom.isProbeNeeded()}), so a probe-side filter that throws
     * {@link ImplicitCastException} never runs on the fused plan, whereas the ordinary plan
     * still scans that input and throws. Requiring {@code !erroring.hasFusedHashJoin} keeps
     * two fused runs (for example JIT on vs. JIT off) from hiding a build-side divergence.
     */
    private static boolean isFusedEmptyInnerBuildAsymmetry(Outcome erroring, Outcome succeeding) {
        if (succeeding.failure != null || !succeeding.hasFusedEmptyInnerBuild || erroring.hasFusedHashJoin) {
            return false;
        }
        return erroring.failure instanceof ImplicitCastException;
    }

    /**
     * Whether a reference rewrite of the shape moves a HAVING clause to a WHERE clause over a derived table.
     */
    private static boolean isHavingShape(QueryShape shape) {
        return shape == QueryShape.GROUP_BY || shape == QueryShape.SAMPLE_BY;
    }

    /**
     * Erroring side threw a per-row runtime cast error, succeeding side
     * reached the index-driven access path. An index probe filters rows out
     * before they reach the residual filter, so a row that would have
     * triggered the cast on the full-scan side never makes it to the
     * comparator on the indexed side. The asymmetry is a planner choice driven
     * by the table's index configuration, not a data divergence.
     */
    private static boolean isIndexFilteredAsymmetry(Outcome erroring, Outcome succeeding) {
        if (succeeding.failure != null || !succeeding.hasIndex) {
            return false;
        }
        return erroring.failure instanceof ImplicitCastException;
    }

    /**
     * Erroring side threw a per-row runtime cast error, succeeding side ran
     * against tables with parquet partitions. Parquet pushdown evaluates
     * predicates against row-group statistics and column dictionaries before
     * materializing rows, so an out-of-range cast that the full-scan side
     * would hit may simply not be reached on the parquet side. The asymmetry
     * is a planner choice driven by the table's storage format, not a data
     * divergence.
     */
    private static boolean isParquetFilteredAsymmetry(Outcome erroring, Outcome succeeding) {
        if (succeeding.failure != null || !succeeding.usesParquet) {
            return false;
        }
        return erroring.failure instanceof ImplicitCastException;
    }

    /**
     * The per-row runtime error a query can raise mid-scan from a page frame past
     * a LIMIT. A parallel cursor reduces whole page frames eagerly on worker
     * threads, and a reduce error stops its frame sequence, so the cursor throws
     * it even while it waits for an earlier frame (see
     * {@code PageFrameSequence.nextReduced()}). Whether a LIMIT query surfaces such
     * an error therefore depends on how far the workers reduced before the LIMIT
     * stopped the sequence, and differs between cursor passes. Two errors have
     * this shape:
     * <ul>
     *   <li>an out-of-range cast ({@link ImplicitCastException}) in a filter
     *       expression. The differential oracle tolerates the same
     *       access-path-dependent error (see {@link #isIndexFilteredAsymmetry} /
     *       {@link #isParquetFilteredAsymmetry});</li>
     *   <li>a decimal aggregation overflow that a worker raises while it reduces
     *       a frame ({@link #isReduceTimeDecimalOverflow}), when
     *       {@code isLimitOverAsyncWindowJoin}: the plan streams a LIMIT over an
     *       async WINDOW JOIN (see {@link #factoryHasLimitOverAsyncWindowJoin}),
     *       whose workers compute every master row's aggregates as they reduce
     *       its frame. Each output row has its own aggregate, so an overflow
     *       belongs to one row past the cutoff, just like a cast error. An
     *       overflow the cursor raises when it reads a row comes from a row the
     *       LIMIT returns, so it never qualifies.</li>
     * </ul>
     * The cursor self-checks tolerate these, and only these, as a re-pass throw
     * after a clean first pass.
     * <p>
     * Deliberately narrower than {@link #isAcceptedSkip}: a {@link SqlException}
     * is raised at compile time and cannot fire mid-iteration, and any other
     * decimal aggregation overflow rides an aggregate accumulator that every pass
     * fills alike: a GROUP BY, SAMPLE BY or HORIZON JOIN drains its input before a
     * LIMIT applies, and a window function feeds its frame in row order from the
     * rows it reads. A divergence between cursor passes there is a real defect --
     * it is how the sliding-frame decimal {@code sum} bug was caught -- not
     * reduction-order noise.
     */
    static boolean isPerRowRuntimeError(Throwable t, boolean isLimitOverAsyncWindowJoin) {
        return t instanceof ImplicitCastException || (isLimitOverAsyncWindowJoin && isReduceTimeDecimalOverflow(t));
    }

    /**
     * One side threw a known planner-sensitivity error. These are structural
     * compile-time checks whose outcome depends on the access path the
     * planner picks, which in turn depends on index/parquet configuration
     * or whether a sub-expression survives constant folding.
     * <ul>
     *   <li>"doesn't have ASC timestamp order" - time-series-join check that
     *       inspects cursor metadata; an indexed-symbol lookup loses TS-ASC
     *       where a full scan preserves it, so primary and shadow legitimately
     *       differ.</li>
     *   <li>"RANGE is supported only for queries ordered by designated
     *       timestamp" - the window-function variant of the same check. A
     *       RANGE-framed window ordered by the designated timestamp needs its
     *       base to deliver rows in timestamp order. A full scan does so
     *       naturally and the window dismisses its order, but an indexed-symbol
     *       predicate routes through {@code FilterOnExcludedValues} with a
     *       per-key sequential cursor that reports {@code SCAN_DIRECTION_OTHER},
     *       so the window rejects the RANGE frame at compile time. The primary
     *       (no index) compiles and returns rows. Planner choice driven by the
     *       access path's ordering guarantee, not a data divergence.</li>
     *   <li>"left/right side of splice join doesn't support random access" -
     *       SPLICE JOIN requires both inputs to support random access. When
     *       the filtered SYMBOL column on either side carries a POSTING (or
     *       bitmap) index, the planner picks an index-driven scan that does
     *       not support random access and the join is rejected at compile
     *       time; the same logical query against a non-indexed sibling
     *       full-scans and compiles fine. Same planner-sensitivity shape as
     *       the ASC-timestamp check above.</li>
     *   <li>"left/right-hand side of HORIZON JOIN can only be a table with an
     *       optional filter" - HORIZON JOIN's single-threaded path (taken when
     *       parallel HORIZON JOIN is off, or when the aggregate/key functions
     *       are not parallelism-safe) needs the master to support random access
     *       (to revisit rows in sorted order) and the slave to support time
     *       frames. When the filtered SYMBOL column on the master carries a
     *       POSTING index whose covering set serves the whole filter, the
     *       planner routes it through a covering-index access path that does not
     *       support random access, and the LHS is rejected at compile time; the
     *       same query against a non-indexed sibling full-scans, supports random
     *       access, and compiles. The RHS check is the slave-side analogue. Same
     *       planner-sensitivity shape as the SPLICE check above.</li>
     *   <li>"right side column ... is of unsupported type" - ASOF JOIN
     *       falls back to {@code createFullFatJoin} when the slave factory
     *       does not support random access (e.g. shadow's slave becomes a
     *       {@code CoveringIndexRecordCursorFactory} once a {@code sym}
     *       predicate propagates onto an indexed slave). The full-fat path
     *       materialises non-key slave columns into a map value, and the
     *       map rejects variable-length slave columns (STRING, VARCHAR,
     *       BINARY, arrays). The primary, with no slave index, keeps a
     *       page-frame scan that supports random access and takes the
     *       light path, which has no such type restriction. Same
     *       planner-sensitivity shape as the SPLICE check above.</li>
     *   <li>"column must appear in GROUP BY clause" - the literal form
     *       constant-folds a sub-expression so its repeated occurrence in
     *       projection and GROUP BY becomes the same constant; the bind
     *       form keeps the bind variable opaque and the planner's
     *       expression-equivalence check rejects the GROUP BY because
     *       it cannot see the two occurrences as the same expression.</li>
     *   <li>"constant expected" - a GROUP BY / SAMPLE BY position that
     *       requires a compile-time constant accepts the literal but
     *       rejects the bind variable, since {@code :bN} is not foldable
     *       at compile time.</li>
     *   <li>"there is no matching function" - the literal form types its
     *       constant at compile time (e.g. {@code count_distinct(true)}
     *       resolves to BOOLEAN, for which no overload exists), while the
     *       bind form's value is supplied through {@code setStr} so the
     *       function lookup picks the STRING overload instead. The
     *       function-lookup table is a planner-controlled choice driven by
     *       compile-time vs. bind-time type information, not a data
     *       divergence.</li>
     *   <li>"there is no matching operator" - same shape as the function
     *       case but for operator overload resolution, in either direction.
     *       Either the literal narrows to a type with no overload while the
     *       bind path picks a STRING overload via {@code setStr}, or the
     *       literal folds an entire subtree to a constant (e.g. a
     *       {@code true != true} contradiction collapsing the whole WHERE
     *       to FALSE) and never type-checks an unsupported sibling like
     *       {@code IN} over BOOLEAN, while the bind form keeps the subtree
     *       opaque and the type-check fires. Compile-time vs. bind-time
     *       type resolution, not a data divergence.</li>
     *   <li>"cannot compare" - the {@code IN} and comparison factories reject
     *       mismatched operand types at compile time. For example {@code someInt
     *       IN (someDoubleExpr)} resolves the cheaper INT-to-LONG widening and
     *       lands in {@code InLongFunctionFactory}, which admits only
     *       integral/string list elements and rejects the DOUBLE one with
     *       "cannot compare LONG with type DOUBLE" -- whereas the sibling
     *       {@code =} operator widens both sides and compiles. Same fold-order
     *       shape as the "there is no matching operator" case: the literal form
     *       folds an enclosing contradiction (e.g. {@code false != false}) to
     *       FALSE, collapses the whole WHERE, and never type-checks the {@code
     *       IN} subtree, while the bind form keeps the predicate opaque so the
     *       type-check fires. Compile-time-vs-fold-order, not a data
     *       divergence.</li>
     *   <li>"decimal places but scale is limited to" - {@code FunctionParser}
     *       routes a literal {@code DOUBLE/FLOAT::DECIMAL(p,s)} through
     *       {@code DecimalUtil.parseDecimalConstant} with the strict {@code
     *       DecimalParser.parse(..., lossy=false)} so that an over-scaled
     *       constant is rejected at compile time to avoid silent precision
     *       loss. The bind form runs the value through
     *       {@code CastDoubleToDecimalFunctionFactory} which calls {@code
     *       Numbers.doubleToDecimal(d, ..., lossy=true)} and silently
     *       truncates excess decimal places. Same SQL, different policies on
     *       the literal vs. runtime path; not a data divergence.</li>
     * </ul>
     */
    private static boolean isPlannerSensitivityAsymmetry(Outcome o) {
        if (!(o.failure instanceof SqlException)) {
            return false;
        }
        return o.exceptionMessage.contains("doesn't have ASC timestamp order")
                || o.exceptionMessage.contains("RANGE is supported only for queries ordered by designated timestamp")
                || o.exceptionMessage.contains("side of splice join doesn't support random access")
                || o.exceptionMessage.contains("of HORIZON JOIN can only be a table with an optional filter")
                || o.exceptionMessage.contains("column must appear in GROUP BY clause")
                || o.exceptionMessage.contains("constant expected")
                || o.exceptionMessage.contains("there is no matching function")
                || o.exceptionMessage.contains("there is no matching operator")
                || o.exceptionMessage.contains("cannot compare")
                || o.exceptionMessage.contains("decimal places but scale is limited to")
                || (o.exceptionMessage.contains("right side column") && o.exceptionMessage.contains("is of unsupported type"));
    }

    /**
     * A decimal aggregation overflow of an addition: the accumulator a worker fills
     * while it reduces a frame, which may hold rows past a LIMIT, adds each row's
     * value. The aggregate's getter raises the rest, "an overflow occurred" or an
     * overflow of its division or scale adjustment, only when the cursor reads the row.
     */
    private static boolean isReduceTimeDecimalOverflow(Throwable t) {
        return isDecimalAggregationOverflow(t)
                && Chars.contains(((CairoException) t).getFlyweightMessage(), "Overflow in addition");
    }

    // A single-input operator that passes each row of its base on, or drops it.
    private static boolean isRowByRowWrapper(RecordCursorFactory f) {
        return f instanceof QueryProgress || f instanceof SelectedRecordCursorFactory
                || f instanceof VirtualRecordCursorFactory || f instanceof FilteredRecordCursorFactory;
    }

    /**
     * Erroring side failed to compile, succeeding side returned what an {@code Empty table} yields:
     * no rows from a plan that holds one, or the rows an aggregate of one yields, see
     * {@link #factoryAggregateRowsOverEmptyTable}. Caller restricts it to the axes
     * {@link #isFoldAsymmetricAxis} names.
     */
    private static boolean isSkippedFilterAsymmetry(Outcome erroring, Outcome succeeding) {
        if (succeeding.failure != null || !(erroring.failure instanceof SqlException)) {
            return false;
        }
        return succeeding.rowsRead == 0
                ? succeeding.hasEmptyTable
                : succeeding.rowsRead == succeeding.aggregateRowsOverEmptyTable;
    }

    // A sort, or the operator that materializes a sort's keys: a single-input operator that passes on
    // the rows of its base reordered, or only the first of them.
    private static boolean isSort(RecordCursorFactory f) {
        return f instanceof EncodedSortLightRecordCursorFactory || f instanceof EncodedSortLimitedLightRecordCursorFactory
                || f instanceof EncodedSortRecordCursorFactory || f instanceof LimitedSizeSortedLightRecordCursorFactory
                || f instanceof LongTopKRecordCursorFactory || f instanceof SortKeyMaterializingRecordCursorFactory
                || f instanceof SortedLightRecordCursorFactory || f instanceof SortedRecordCursorFactory;
    }

    private static boolean isUnsatisfiableShortCircuitAsymmetry(Outcome erroring, Outcome succeeding) {
        if (succeeding.failure != null || succeeding.rowsRead != 0) {
            return false;
        }
        return erroring.failure instanceof ImplicitCastException;
    }

    /**
     * Erroring side overflowed a per-row WINDOW JOIN aggregate past its LIMIT, the
     * other side returned its rows. Only the erroring side's workers reduced the
     * overflowing row's frame; see {@link #isPerRowRuntimeError} and
     * {@link #isCleanWithSerialWindowJoin}.
     */
    private static boolean isWindowJoinLimitOverflowAsymmetry(Outcome erroring, Outcome succeeding) {
        return succeeding.failure == null && erroring.isOverflowPastLimit;
    }

    /**
     * Picks the SYMBOL columns that a CURSOR_BASED Parquet export of the cursor keeps as SYMBOL the way the export
     * does: a {@link HybridColumnMaterializer} sets up on the fresh cursor, before its first row. Replaces the contents
     * of {@code columns} with the kept columns and the contents of {@code symbolMaps} with the table symbol map through
     * which the export resolves the keys of each. The maps belong to the readers of the cursor, so they stay valid while
     * the cursor is open.
     */
    static void collectExportedSymbolMaps(RecordCursor cursor, RecordMetadata metadata, IntList columns, ObjList<SymbolMapReader> symbolMaps) {
        columns.clear();
        symbolMaps.clear();
        try (HybridColumnMaterializer materializer = new HybridColumnMaterializer()) {
            materializer.setUp(metadata, cursor);
            for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                final SymbolMapReader symbolMap = materializer.getCursorSymbolMap(i);
                if (symbolMap != null) {
                    columns.add(i);
                    symbolMaps.add(symbolMap);
                }
            }
        }
    }

    /**
     * Returns the first violation of the contract a CURSOR_BASED Parquet export relies on for every SYMBOL column it
     * keeps as SYMBOL, as {@code [column=..., row=..., key=..., symbol=..., resolved=...]}, or null when every row keeps
     * it: the export writes the column's keys, which the encoder resolves through the table symbol map the export
     * picked for the column, so each row's key must resolve through that map to the row's symbol, and a key below zero
     * must go with a NULL symbol. {@code symbolMaps} holds the map of each of {@code columns}, as
     * {@link #collectExportedSymbolMaps} picks them. Reads the cursor from the top and leaves it exhausted.
     */
    static @Nullable String findExportedSymbolKeyViolation(RecordCursor cursor, RecordMetadata metadata, IntList columns, ObjList<SymbolMapReader> symbolMaps) {
        cursor.toTop();
        final Record record = cursor.getRecord();
        for (int row = 0; cursor.hasNext(); row++) {
            for (int k = 0, n = columns.size(); k < n; k++) {
                final int column = columns.getQuick(k);
                final int key = record.getInt(column);
                final CharSequence symbol = record.getSymA(column);
                final CharSequence resolved = key < 0 ? null : symbolMaps.getQuick(k).valueOf(key);
                // A key the map does not hold resolves to null, and the encoder rejects it.
                if (key < 0 ? symbol != null : resolved == null || !Chars.equalsNc(resolved, symbol)) {
                    return "[column=" + metadata.getColumnName(column) + ", row=" + row + ", key=" + key
                            + ", symbol=" + symbol + ", resolved=" + resolved + "]";
                }
            }
        }
        return null;
    }

    /**
     * Returns the first row of the cursor whose timestamp breaks the contract that a CURSOR_BASED Parquet export of a
     * lazily type-converted column relies on for a plan whose timestamp {@link #streamedTimestampDirection} streams:
     * the export writes that timestamp as the file's designated timestamp, which holds no NULL and ascends for a
     * forward plan and descends for a backward one. Returns -1 when every row keeps it. Reads the cursor from the top
     * and leaves it exhausted.
     */
    static long findStreamedTimestampViolation(RecordCursor cursor, int timestampIndex, int direction) {
        cursor.toTop();
        final Record record = cursor.getRecord();
        long previous = Numbers.LONG_NULL;
        for (long row = 0; cursor.hasNext(); row++) {
            final long timestamp = record.getTimestamp(timestampIndex);
            if (timestamp == Numbers.LONG_NULL) {
                return row;
            }
            if (row > 0 && (direction == RecordCursorFactory.SCAN_DIRECTION_FORWARD ? timestamp < previous : timestamp > previous)) {
                return row;
            }
            previous = timestamp;
        }
        return -1;
    }

    /**
     * Returns the direction, forward or backward, in which a CURSOR_BASED Parquet export of a lazily type-converted
     * column writes the plan's timestamp as the file's designated timestamp, or {@code SCAN_DIRECTION_OTHER} when the
     * plan has no timestamp or the export does not stream it.
     */
    static int streamedTimestampDirection(RecordCursorFactory factory) {
        return factory.getMetadata().getTimestampIndex() > -1 && ParquetExportMode.hasStreamableTimestamp(factory)
                ? factory.getScanDirection()
                : RecordCursorFactory.SCAN_DIRECTION_OTHER;
    }

    /**
     * Iterates {@code cursor} to exhaustion into {@code rows}, each FLOAT/DOUBLE cell as its value
     * and each other cell as {@link CursorPrinter#printColumn} prints it, and returns the row count.
     * Shared by the first pass and the {@link #checkToTop} re-iteration so both materialize
     * identically.
     */
    private static int materialize(RecordCursor cursor, RecordMetadata metadata, int columnCount, RowSetDigest rows) {
        rows.of(buildFpColumnMask(metadata, columnCount));
        Record record = cursor.getRecord();
        final StringSink cell = new StringSink();
        int rowsRead = 0;
        while (cursor.hasNext()) {
            for (int i = 0; i < columnCount; i++) {
                switch (metadata.getColumnType(i)) {
                    case ColumnType.DOUBLE -> rows.addDouble(record.getDouble(i));
                    case ColumnType.FLOAT -> rows.addFloat(record.getFloat(i));
                    default -> {
                        cell.clear();
                        CursorPrinter.printColumn(record, metadata, i, cell, false);
                        rows.addCell(cell);
                    }
                }
            }
            rows.endRow();
            rowsRead++;
        }
        return rowsRead;
    }

    /**
     * Detects whether a rendered plan uses an index-driven access path.
     * Markers come from the {@code sink.type(...)} calls in QuestDB's
     * cursor factories: "Index forward scan" / "Index backward scan",
     * "Async index backward scan", "AsOf Join Indexed Scan",
     * "LatestByAllIndexed" for the bitmap index, plus
     * "PostingIndex" (distinct-key enumeration) and "CoveringIndex"
     * (covering reads) for the posting index. These are the operators
     * that probe an index instead of scanning every page frame
     * row, so a per-row cast error on an out-of-range value may
     * legitimately not surface here even though the equivalent
     * full-scan path on a sibling table throws.
     */
    private static boolean planUsesIndex(CharSequence plan) {
        int n = plan.length();
        return Chars.indexOf(plan, 0, n, "Index ") >= 0
                || Chars.indexOf(plan, 0, n, "Indexed") >= 0
                || Chars.indexOf(plan, 0, n, "Async index") >= 0
                || Chars.indexOf(plan, 0, n, "PostingIndex") >= 0
                || Chars.indexOf(plan, 0, n, "CoveringIndex") >= 0;
    }

    /**
     * Detects whether a rendered plan uses the fused hash join GROUP BY. The substring matches
     * both type names the operator prints: {@code Async Hash Join Group By}, and
     * {@code Async JIT Hash Join Group By} for a compiled probe filter.
     */
    static boolean isFusedHashJoinPlan(CharSequence plan) {
        return Chars.indexOf(plan, 0, plan.length(), "Hash Join Group By") >= 0;
    }

    // The SplitMix64 finalizer over the SQL text's hash and the salt, so that neighbouring salts
    // land on unrelated page sizes.
    private static long mapPageSize(String sql, int salt) {
        long h = sql.hashCode() * 0x9E3779B97F4A7C15L + salt;
        h = (h ^ (h >>> 30)) * 0xBF58476D1CE4E5B9L;
        h = (h ^ (h >>> 27)) * 0x94D049BB133111EBL;
        h ^= h >>> 31;
        return MAP_PAGE_SIZE_MIN + Math.floorMod(h, MAP_PAGE_SIZE_RANGE);
    }

    // OrderedMap rejects a page that cannot hold a single entry when the operator builds it.
    private static boolean isMapPageTooSmall(Outcome outcome) {
        return outcome.failure != null && outcome.exceptionMessage.contains("page size is too small to fit a single key");
    }

    // HashJoinGroupByClause spells the join out in upper case.
    private static boolean isFullJoin(GeneratedQuery query) {
        return query.shape() == QueryShape.HASH_JOIN_GROUP_BY && query.sql().contains(" FULL JOIN ");
    }

    /**
     * Detects whether a rendered plan pushes a row limit down into the page-frame
     * scan, letting it terminate before every frame is consumed. The marker is the
     * {@code limit: N} attribute emitted by {@code AsyncFilteredRecordCursorFactory}
     * / {@code AsyncJitFilteredRecordCursorFactory} when a {@code LIMIT} is pushed
     * into the async filter (those two factories are the only ones that render it).
     * <p>
     * The optimiser introduces this limit not only for an explicit {@code LIMIT}
     * but also implicitly: {@code TimestampEndpointLimit.limitEndpointInputs}
     * rewrites a lone {@code min} / {@code max} / {@code first} / {@code last} over
     * the designated timestamp (e.g. {@code SELECT max(ts) FROM t WHERE ...}) into
     * an {@code ORDER BY ts [DESC] LIMIT 1} scan, whose SQL text carries no
     * {@code limit} keyword. Either way the pushed limit gives the same legitimate
     * early termination the swallow oracle must tolerate: under the eager parallel
     * reduce a fired fault can land on a frame past the cutoff and be discarded.
     */
    static boolean planHasPushedLimit(CharSequence plan) {
        return Chars.indexOf(plan, 0, plan.length(), "limit: ") >= 0;
    }

    /**
     * Returns how many rows an aggregate of an {@code Empty table} yields on the consumption spine of
     * {@code factory} (the root and its base-factory chain), or -1 when the spine holds none. The
     * topmost aggregate on the spine that yields rows from no input decides the count: a non-keyed
     * aggregate or HORIZON JOIN yields one row, and GROUPING SETS, ROLLUP or CUBE one per set that
     * rolls every key up, which holds only while the Empty table's no rows reach it, so no other
     * aggregate may sit below it. Below the topmost aggregate, the chain holds only aggregates, such
     * as the keyed GROUP BY that {@code count_distinct()} counts or the keyed Stream Group By of a
     * SAMPLE BY, sorts, and single-input operators that pass on or drop rows, down to the Empty table
     * that ends it. The serial aggregates are the only ones the code generator builds over an Empty
     * table, which has no page frames; any other factory below the aggregate, such as a WINDOW JOIN
     * with rows of its own, fails the match.
     */
    static int factoryAggregateRowsOverEmptyTable(RecordCursorFactory factory) {
        int aggregateRows = -1;
        boolean isEmptyInputRequired = false;
        for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
            if (f instanceof EmptyTableRecordCursorFactory) {
                return aggregateRows;
            }
            final int rows = aggregateRowsOverNoRows(f);
            if (rows > -1) {
                if (aggregateRows == -1) {
                    aggregateRows = rows;
                    isEmptyInputRequired = f instanceof GroupingSetsRecordCursorFactory;
                } else if (isEmptyInputRequired) {
                    return -1;
                }
            } else if (aggregateRows > -1 && !(f instanceof GroupByRecordCursorFactory || f instanceof StreamGroupByRecordCursorFactory
                    || f instanceof LimitRecordCursorFactory || isRowByRowWrapper(f) || isSort(f))) {
                return -1;
            }
        }
        return -1;
    }

    /**
     * Detects whether the consumption spine of {@code factory} (the root and its
     * base-factory chain) contains a blocking aggregation -- a {@code count(*)},
     * keyed or non-keyed {@code GROUP BY} (serial or async, the fused hash join
     * GROUP BY included) -- that drains every
     * base row before, or while, producing its output. A downstream {@code LIMIT}
     * over such an operator does not stop the scan: the aggregate must consume the
     * whole input before the {@code LIMIT} can apply, so a fault that fires on any
     * frame is pulled by the aggregate and must surface. This gates the swallow
     * oracle's SQL-text {@code LIMIT} arm: that arm tolerates a swallowed fault for
     * a streaming consumer (a window function or bare projection) the {@code LIMIT}
     * legitimately stops early, but must not tolerate one for a blocking aggregate.
     * <p>
     * The early-exit non-keyed group by (count_distinct over a constant; see
     * {@link #factoryHasEarlyExitGroupBy}) is deliberately not treated as blocking:
     * it stops at the first matching row, so its early termination is legitimate.
     * <p>
     * The check errs toward not blocking: an aggregation factory it fails to name
     * leaves the text arm tolerating that shape, which is the original (over-
     * tolerant) behaviour -- a missed swallow, never a false failure on a query
     * that legitimately discarded a fault.
     */
    static boolean factoryHasBlockingAggregation(RecordCursorFactory factory) {
        while (factory != null) {
            if (factory instanceof GroupByNotKeyedRecordCursorFactory groupBy) {
                if (!groupBy.isEarlyExitSupported()) {
                    return true;
                }
            } else if (factory instanceof CountRecordCursorFactory
                    || factory instanceof AsyncGroupByNotKeyedRecordCursorFactory
                    || factory instanceof AsyncGroupByRecordCursorFactory
                    || factory instanceof AsyncHashJoinGroupByRecordCursorFactory
                    || factory instanceof GroupByRecordCursorFactory) {
                return true;
            }
            factory = factory.getBaseFactory();
        }
        return false;
    }

    /**
     * Detects whether the consumption spine of {@code factory} (the root and its
     * base-factory chain) ends in an early-exit non-keyed group by, i.e. one that
     * stops scanning as soon as the aggregate value is final. The optimiser
     * routes {@code count_distinct} over a constant or a fully-enumerated symbol
     * column to {@code GroupByNotKeyedRecordCursorFactory}'s early-exit cursor.
     * <p>
     * Like a pushed limit (see {@link #planHasPushedLimit}), this is a legitimate
     * early termination the swallow oracle must tolerate: the early-exit consumer
     * stops after the first matching row, but the eager parallel reduce beneath it
     * keeps filtering later frames, so a fired {@code test_fault()} can land on a
     * frame whose result the consumer never reads and is discarded on a worker.
     * <p>
     * The check is deliberately narrow to avoid masking a real swallow (a false
     * negative). It matches only {@link GroupByNotKeyedRecordCursorFactory} with
     * its early-exit cursor, and only on the base-factory chain (the top-level
     * consumption spine), not anywhere in the plan as the limit check does, so
     * an early exit buried in a fully-drained subquery is not tolerated. It cannot
     * hide an error on a frame the query actually reads: had the fault landed on a
     * consumed frame the reduce error would surface when the group by pulls it, so
     * {@code outcome.failure} would be non-null and the swallow branch never runs.
     * The fuzzer only injects {@code test_fault()} into the scan a non-keyed group
     * by consumes (a count_distinct query is single-source; see GroupByClause), so
     * a detected early exit always governs the fault-bearing frames.
     */
    static boolean factoryHasEarlyExitGroupBy(RecordCursorFactory factory) {
        while (factory != null) {
            if (factory instanceof GroupByNotKeyedRecordCursorFactory groupBy && groupBy.isEarlyExitSupported()) {
                return true;
            }
            factory = factory.getBaseFactory();
        }
        return false;
    }

    static boolean factoryHasFusedHashJoin(RecordCursorFactory factory) {
        for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
            if (f instanceof AsyncHashJoinGroupByRecordCursorFactory
                    || f instanceof HashJoinGroupByBuildChoiceRecordCursorFactory) {
                return true;
            }
        }
        return false;
    }

    /**
     * Detects a LIMIT that stops reading an async WINDOW JOIN early, whose workers
     * can still reduce frames past the cutoff; see {@link #isPerRowRuntimeError}.
     * The serial WINDOW JOIN computes a row's aggregates only when the cursor reads
     * it, so it never reaches a row past the LIMIT.
     * <p>
     * shortcut: a negative LIMIT also matches, though it reads the join to the end on every pass;
     * {@link LimitRecordCursorFactory} does not expose its bounds, and WindowJoinClause emits
     * positive limits only. Check the bounds if the generator starts emitting negative ones.
     */
    static boolean factoryHasLimitOverAsyncWindowJoin(RecordCursorFactory factory) {
        return factoryHasLimitOver(factory, f -> f instanceof AsyncWindowJoinRecordCursorFactory
                || f instanceof AsyncWindowJoinFastRecordCursorFactory);
    }

    static boolean factoryHasLimitOverStream(RecordCursorFactory factory) {
        return factoryHasLimitOver(factory, f -> f instanceof StreamGroupByRecordCursorFactory
                || f instanceof AsyncStreamGroupByRecordCursorFactory);
    }

    /**
     * Detects whether the executed fused hash join GROUP BY factory on the spine skipped probing
     * because its INNER join build was empty. Must run while the cursor is still open, before
     * {@code cursor.close()} clears the atom's frozen build.
     */
    static boolean factorySkippedFusedProbe(RecordCursorFactory factory) {
        for (RecordCursorFactory f = factory; f != null; ) {
            if (f instanceof HashJoinGroupByBuildChoiceRecordCursorFactory choice) {
                f = choice.isAlternateChosen() ? choice.getAlternate() : choice.getPrimary();
            } else if (f instanceof AsyncHashJoinGroupByRecordCursorFactory fused) {
                return fused.getAtom().isProbeSkipped();
            } else {
                f = f.getBaseFactory();
            }
        }
        return false;
    }

    /**
     * Detects whether the consumption spine of {@code factory} streams a LIMIT
     * down to an operator that {@code isTarget} matches: walking the
     * base-factory chain from the root meets a {@link LimitRecordCursorFactory} and
     * then the target, with only row-by-row wrappers in between. Any other factory
     * on the way, such as a sort, may drain the target before the LIMIT applies.
     */
    private static boolean factoryHasLimitOver(RecordCursorFactory factory, Predicate<RecordCursorFactory> isTarget) {
        boolean hasLimit = false;
        for (RecordCursorFactory f = factory; f != null; f = f.getBaseFactory()) {
            if (isTarget.test(f)) {
                return hasLimit;
            }
            if (f instanceof LimitRecordCursorFactory) {
                hasLimit = true;
            } else if (!isRowByRowWrapper(f)) {
                return false;
            }
        }
        return false;
    }

    private static void renderOutcome(StringSink sink, Outcome outcome, RowSetDigest rows) {
        if (outcome.failure == null) {
            sink.put("ok, ").put(outcome.rowsRead).put(" rows:\n").put(rows);
        } else {
            sink.put(outcome.exceptionClass).put(": ").put(outcome.exceptionMessage);
        }
    }

    /**
     * Native memory in use excluding the SQL compiler pool, which legitimately
     * caches compiled factories across queries -- the same exemption the
     * assertMemoryLeak battery makes. Used as the fault oracle's leak baseline.
     */
    private static long stableMemUsed() {
        return Unsafe.getMemUsed() - Unsafe.getMemUsedByTag(MemoryTag.NATIVE_SQL_COMPILER);
    }

    private static Result toResult(String sql, Outcome outcome) {
        if (outcome.failure == null) {
            return Result.ok();
        }
        if (isAcceptedSkip(outcome.failure)) {
            return Result.skipped(outcome.exceptionClass + ": " + outcome.exceptionMessage);
        }
        return Result.failed(sql, outcome.failure);
    }

    /**
     * Cross-checks {@link RecordCursor#size()} and {@code calculateSize()} against
     * the materialized row count, mirroring the {@code calculateSize()} pass the
     * assertQuery battery runs. {@code size()}, when it reports a known value
     * (>= 0), must equal the count; {@code calculateSize()} from the top must
     * count exactly that many rows and leave {@link RecordCursor#hasNext()} false.
     * These hold for every cursor, so a violation is always a real bug -- never a
     * benign access-path artifact -- and throws {@link CursorCheckException}.
     * Leaves the cursor exhausted. Call after the first pass has set
     * {@code firstRowsRead}.
     */
    private void checkCalculateSize(String sql, RecordCursor cursor, RowSetDigest firstPass, int firstRowsRead,
                                    boolean isLimitOverAsyncWindowJoin) {
        long declaredSize = cursor.size();
        if (declaredSize >= 0 && declaredSize != firstRowsRead) {
            throw new CursorCheckException(cursorFailureMessage(
                    "size() reported " + declaredSize + " but the cursor materialized " + firstRowsRead + " rows",
                    sql, firstPass, firstRowsRead, null, -1), null);
        }
        RecordCursor.Counter counter = new RecordCursor.Counter();
        long calculated;
        try {
            cursor.toTop();
            cursor.calculateSize(executionContext.getCircuitBreaker(), counter);
            calculated = counter.get();
        } catch (Exception e) {
            // The first pass materialized cleanly, so a throw out of toTop() /
            // calculateSize() is normally a defect. A per-row runtime error
            // is the same parallel LIMIT non-determinism checkToTop
            // tolerates: the eager frame reduce surfaces an error from a frame past
            // the LIMIT cutoff on this recompute but not on the first pass. Report
            // it as a tolerated skip (see isPerRowRuntimeError). Any other throw is
            // a real defect; Errors (OOME, etc.) still propagate as in runOnce.
            if (isPerRowRuntimeError(e, isLimitOverAsyncWindowJoin)) {
                throw new CursorCheckException("calculateSize() surfaced " + e.getClass().getSimpleName()
                        + " absent on the first pass (parallel LIMIT non-determinism)", e, true);
            }
            throw new CursorCheckException("calculateSize() threw after a clean first pass:\n  sql: " + sql, e);
        }
        if (cursor.hasNext()) {
            throw new CursorCheckException(cursorFailureMessage(
                    "hasNext() returned true after calculateSize() exhausted the cursor",
                    sql, firstPass, firstRowsRead, null, -1), null);
        }
        if (calculated != firstRowsRead) {
            throw new CursorCheckException(cursorFailureMessage(
                    "calculateSize() counted " + calculated + " but the cursor materialized " + firstRowsRead + " rows",
                    sql, firstPass, firstRowsRead, null, -1), null);
        }
    }

    /**
     * Verifies the contract of {@link #findExportedSymbolKeyViolation} for every SYMBOL column that a CURSOR_BASED
     * Parquet export keeps as SYMBOL: each row's key must resolve to the row's symbol through the table symbol map the
     * export picked for the column, which {@link #setUpExportedSymbolKeyCheck} read before the first row, and a key
     * below zero must go with a NULL symbol. A violation is a real bug, either in the cursor or in the pick, and
     * throws {@link CursorCheckException}. Leaves the cursor exhausted.
     */
    private void checkExportedSymbolKeys(String sql, RecordCursor cursor, RecordMetadata metadata, boolean isLimitOverAsyncWindowJoin) {
        if (exportedSymbolColumns.size() == 0) {
            return;
        }
        final String violation;
        try {
            violation = findExportedSymbolKeyViolation(cursor, metadata, exportedSymbolColumns, exportedSymbolMaps);
        } catch (Exception e) {
            // A per-row runtime error past a parallel cursor's LIMIT cutoff can surface on one pass and
            // not another, as checkToTop() describes. Any other throw is a defect.
            if (isPerRowRuntimeError(e, isLimitOverAsyncWindowJoin)) {
                throw new CursorCheckException("exported symbol key re-pass surfaced " + e.getClass().getSimpleName()
                        + " absent on the first pass (parallel LIMIT non-determinism)", e, true);
            }
            throw new CursorCheckException("exported symbol key re-pass threw after a clean first pass:\n  sql: " + sql, e);
        }
        if (violation != null) {
            throw new CursorCheckException("the key of an exported SYMBOL column does not resolve to its symbol " + violation + "\n  sql: " + sql, null);
        }
    }

    /**
     * Verifies, for a plan whose timestamp {@link #streamedTimestampDirection} streams, the contract of
     * {@link #findStreamedTimestampViolation}. A violation is a real bug, in a
     * {@link RecordCursorFactory#hasTableScanTimestamp()} answer or in the plan's rows, and throws
     * {@link CursorCheckException}. Leaves the cursor exhausted.
     */
    private void checkStreamedTimestamp(String sql, RecordCursorFactory factory, RecordCursor cursor, int direction) {
        if (direction == RecordCursorFactory.SCAN_DIRECTION_OTHER) {
            return;
        }
        final long row;
        try {
            row = findStreamedTimestampViolation(cursor, factory.getMetadata().getTimestampIndex(), direction);
        } catch (Exception e) {
            // A per-row runtime error past a parallel cursor's LIMIT cutoff can surface on one pass and
            // not another, as checkToTop() describes. Any other throw is a defect. No WINDOW JOIN streams
            // a table-scan timestamp, so its overflow past a LIMIT never reaches this check.
            if (isPerRowRuntimeError(e, false)) {
                throw new CursorCheckException("streamed timestamp re-pass surfaced " + e.getClass().getSimpleName()
                        + " absent on the first pass (parallel LIMIT non-determinism)", e, true);
            }
            throw new CursorCheckException("streamed timestamp re-pass threw after a clean first pass:\n  sql: " + sql, e);
        }
        if (row > -1) {
            planSink.of(factory, executionContext);
            throw new CursorCheckException(
                    "the timestamp that a Parquet export streams as the designated timestamp is NULL or out of the plan's order"
                            + " [direction=" + direction + ", row=" + row + "]\n  sql: " + sql + "\n  plan:\n" + planSink.getSink(),
                    null
            );
        }
    }

    /**
     * Verifies two {@link RecordCursor#toTop()} invariants on a cursor the first
     * pass has fully materialized. First, {@code toTop()} must preserve precomputed
     * state, so {@link RecordCursor#preComputedStateSize()} must read the same value
     * across the rewind (the invariant the assertQuery battery checks). Second,
     * re-iterating must reproduce the first pass: {@code toTop()} may re-execute the
     * query, as Async Stream Group By does, but must yield the same rows with the same
     * values, floating-point ones included, so the check has no tolerance -- the same
     * multiset for a deterministic query (iteration order can legitimately vary for
     * hash/parallel cursors, so a strict order check would false-positive), or at least the same
     * row count for a non-deterministic one (LIMIT without a fully disambiguating
     * ORDER BY). A violation is always a real bug and throws
     * {@link CursorCheckException}. Leaves the cursor exhausted.
     */
    private void checkToTop(String sql, RecordCursor cursor, RecordMetadata metadata, int columnCount,
                            RowSetDigest firstPass, int firstRowsRead, boolean deterministic, boolean isLimitOverAsyncWindowJoin) {
        // The first pass has fully iterated the cursor, so any lazily built state
        // is in place; toTop() must rewind without discarding it.
        long stateBefore = cursor.preComputedStateSize();
        rowsToTop.clear();
        int secondRowsRead;
        long stateAfter;
        try {
            cursor.toTop();
            stateAfter = cursor.preComputedStateSize();
            secondRowsRead = materialize(cursor, metadata, columnCount, rowsToTop);
        } catch (Exception e) {
            // The first pass materialized cleanly, so a throw while rewinding and
            // re-reading is normally a defect (e.g. a cursor that cannot
            // re-iterate). The one exception is a per-row runtime error: a
            // parallel cursor reduces whole page frames eagerly, so under a LIMIT
            // such an error in a frame past the cutoff can surface on this pass but
            // not on the first, depending on which frames the reducer evaluated
            // before the LIMIT cancelled the sequence. Report it as a tolerated
            // skip (see isPerRowRuntimeError for which errors qualify). Any other
            // throw is a real re-iteration defect; Errors (OOME, etc.) still
            // propagate.
            if (isPerRowRuntimeError(e, isLimitOverAsyncWindowJoin)) {
                throw new CursorCheckException("toTop re-iteration surfaced " + e.getClass().getSimpleName()
                        + " absent on the first pass (parallel LIMIT non-determinism)", e, true);
            }
            throw new CursorCheckException("cursor re-iteration threw after a clean first pass:\n  sql: " + sql, e);
        }
        if (stateBefore != stateAfter) {
            throw new CursorCheckException(cursorFailureMessage(
                    "toTop() changed preComputedStateSize from " + stateBefore + " to " + stateAfter,
                    sql, firstPass, firstRowsRead, null, -1), null);
        }
        if (deterministic) {
            if (!RowSetDigest.rowsetEquals(firstPass, rowsToTop)) {
                throw new CursorCheckException(cursorFailureMessage(
                        "toTop re-iteration changed the row set", sql, firstPass, firstRowsRead, rowsToTop, secondRowsRead), null);
            }
        } else if (firstRowsRead != secondRowsRead) {
            throw new CursorCheckException(cursorFailureMessage(
                    "toTop re-iteration changed the row count", sql, firstPass, firstRowsRead, rowsToTop, secondRowsRead), null);
        }
        rowsToTop.clear();
    }

    private AssertionError divergence(String diffName, Outcome a, Outcome b,
                                      RowSetDigest rowsA, RowSetDigest rowsB,
                                      String labelA, String labelB) {
        final StringSink sink = new StringSink();
        sink.put(diffName).put(":\n");
        if (a.failure == null && b.failure == null) {
            RowSetDigest.appendDiff(sink, rowsA, labelA, rowsB, labelB, intersectFpColumnMasks(a.fpColumnMask, b.fpColumnMask));
        }
        sink.put("  ").put(labelA).put(": ");
        renderOutcome(sink, a, rowsA);
        sink.put("\n  ").put(labelB).put(": ");
        renderOutcome(sink, b, rowsB);
        final String msg = sink.toString();
        Throwable cause = a.failure != null ? a.failure : b.failure;
        return cause == null ? new AssertionError(msg) : new AssertionError(msg, cause);
    }

    /**
     * Compares one outcome pair. Used for both the JIT axis (primary @ on vs
     * primary @ off) and the storage axis (primary vs shadow). The {@code
     * diffName} and {@code labelA}/{@code labelB} parameters only affect the
     * failure message; the comparison logic itself is identical -- both axes
     * must produce the same row multiset on a deterministic query, the same
     * row count on a non-deterministic query, and the same exception class
     * (modulo per-row message variance on non-deterministic queries) when
     * both throw.
     */
    Result reconcilePair(String sql, Outcome a, Outcome b, RowSetDigest rowsA, RowSetDigest rowsB,
                         boolean deterministic, String diffName, String labelA, String labelB) {
        // Both succeeded.
        if (a.failure == null && b.failure == null) {
            if (RowSetDigest.rowsetEquals(rowsA, rowsB)) {
                return Result.ok();
            }
            // Non-deterministic queries (LIMIT without fully-disambiguating
            // ORDER BY over parallel GROUP BY / hash join, etc.) can return a
            // different valid subset of rows on each run. Row content diff is
            // meaningless for them, but a row count diff is still a real bug:
            // the two paths must agree on how many rows survive the LIMIT,
            // regardless of which rows they are.
            if (!deterministic && a.rowsRead == b.rowsRead) {
                return Result.ok();
            }
            // Both sides agree on the row set up to floating-point
            // last-digit drift. SUM/AVG over DOUBLE/FLOAT is sensitive to
            // the order of summation, which legitimately differs across
            // index/parquet access paths and across JIT modes. The
            // tolerance is tight enough to flag a real arithmetic
            // divergence while absorbing reduction-order noise. The mask is
            // the intersection of the two projections' FP masks, so a column
            // either side types as an integer is compared exactly.
            if (a.rowsRead == b.rowsRead
                    && RowSetDigest.rowsetEqualsWithFpTolerance(rowsA, rowsB, intersectFpColumnMasks(a.fpColumnMask, b.fpColumnMask))) {
                return Result.skipped("rowset matches with floating-point tolerance");
            }
            return Result.failed(sql, divergence(diffName, a, b, rowsA, rowsB, labelA, labelB));
        }
        // Both threw the same exception. Outcome the same way the single-run
        // path would: skip if allowlisted, fail if not.
        if (a.failure != null && b.failure != null
                && a.exceptionClass.equals(b.exceptionClass)
                && a.exceptionMessage.equals(b.exceptionMessage)) {
            if (isAcceptedSkip(a.failure)) {
                return Result.skipped(a.exceptionClass + ": " + a.exceptionMessage);
            }
            return Result.failed(sql, a.failure);
        }
        // Both threw allowlisted exceptions but the messages, and possibly
        // the classes, differ. For a non-deterministic query, a per-row
        // cast exception fires on whichever row the iterator visits
        // first, and parallel GROUP BY / hash join paths can return rows in
        // different orders across runs. For a deterministic query under the
        // storage diff, the two paths can hit different first errors because
        // index/parquet settings change which sub-expression the planner
        // evaluates first: one side may reject a DECIMAL literal at compile
        // time (SqlException) while the other compiles and hits a per-row
        // IPv4 cast at runtime (ImplicitCastException). In all such cases
        // both paths reject the query, only the stage and the error class
        // differ, so treat as skip.
        if (isAcceptedSkip(a.failure) && isAcceptedSkip(b.failure)) {
            if (a.exceptionClass.equals(b.exceptionClass)) {
                return Result.skipped(a.exceptionClass + ": (varies)");
            }
            return Result.skipped(a.exceptionClass + " vs " + b.exceptionClass);
        }
        // One side threw a known planner-sensitivity error and the other
        // accepted the query. The error is a structural check that depends
        // on cursor metadata (e.g. whether the access path preserves
        // timestamp order), and that metadata can legitimately differ when
        // primary and shadow have different index/parquet configurations:
        // an indexed-symbol predicate uses an index lookup that loses TS
        // ordering, while a non-indexed scan preserves it. Skip rather than
        // flag, since the diff is a planner choice, not a data divergence.
        if (isPlannerSensitivityAsymmetry(a) || isPlannerSensitivityAsymmetry(b)) {
            return Result.skipped("planner sensitivity asymmetry");
        }
        // One side threw a per-row runtime error (ImplicitCastException for
        // an out-of-range cast) and the other side succeeded with an
        // index-driven access path. An index probe filters rows out
        // before they reach the residual filter, so the offending row
        // simply never reaches the cast on the indexed side.
        // Whether a row triggers the throw is therefore a planner choice
        // determined by the side's access path, not a data divergence.
        final String exceptionClass = a.failure != null ? a.exceptionClass : b.exceptionClass;
        if (isIndexFilteredAsymmetry(a, b) || isIndexFilteredAsymmetry(b, a)) {
            return Result.skipped("index-filtered " + exceptionClass);
        }
        // Same shape as the index-filtered rule but for parquet. The
        // succeeding side accessed tables with parquet partitions and the
        // parquet read path can prune rows via row-group statistics or
        // dictionaries before the comparator runs, so the offending value
        // never reaches the residual filter.
        if (isParquetFilteredAsymmetry(a, b) || isParquetFilteredAsymmetry(b, a)) {
            return Result.skipped("parquet-filtered " + exceptionClass);
        }
        // One side ran a fused INNER hash join GROUP BY whose chosen build was
        // empty, so AsyncHashJoinGroupByRecordCursor skipped probing the other
        // input (returning 0 rows for keyed GROUP BY or 1 empty-aggregate row
        // for non-keyed GROUP BY) without evaluating a probe-side filter that
        // throws ImplicitCastException. The non-fused side still scanned that
        // input and threw.
        if (isFusedEmptyInnerBuildAsymmetry(a, b) || isFusedEmptyInnerBuildAsymmetry(b, a)) {
            return Result.skipped("fused-empty-inner-build " + exceptionClass);
        }
        // One side overflowed a per-row decimal aggregate of an async WINDOW JOIN
        // in a row past its LIMIT, the other returned its rows. Only that side's
        // workers reduced the row's frame before the LIMIT stopped the sequence;
        // see isPerRowRuntimeError.
        if (isWindowJoinLimitOverflowAsymmetry(a, b) || isWindowJoinLimitOverflowAsymmetry(b, a)) {
            return Result.skipped("window join limit overflow " + exceptionClass);
        }
        // One side returned an empty result, the other threw an allowlisted
        // cast error. The succeeding side's WHERE was statically
        // satisfiable-as-empty (e.g. the planner folded a contradiction
        // like 'c IS NOT NULL AND c IS NULL' to FALSE), so its compiler short
        // -circuited before reaching a constant subtree that contains an
        // out-of-range cast literal. The erroring side's compiler reached
        // that subtree and threw on the constant fold. Both sides agree the
        // query has zero valid rows; the diff is purely planner-fold-order,
        // not a data divergence.
        if (isUnsatisfiableShortCircuitAsymmetry(a, b) || isUnsatisfiableShortCircuitAsymmetry(b, a)) {
            return Result.skipped("unsatisfiable-shortcircuit " + exceptionClass);
        }
        // Same fold-order asymmetry as above, but on the bind axis where the
        // two sides are guaranteed semantically identical (literal vs the same
        // value bound as a parameter). The factory for the bound form takes
        // the runtime-constant branch, which defers cast decoding to init();
        // the optimizer can then elide the offending subtree (e.g. when it
        // sits behind an OR with a tautology) before init() ever runs. The
        // literal form has no such defer and throws on the constant fold.
        // Both forms agree on the query semantics; only the fold order of an
        // elidable constant subtree differs.
        if (diffName.contains("bind variable") && isFoldOrderAsymmetry(a, b)) {
            return Result.skipped("bind-fold-order " + exceptionClass);
        }
        // One side failed to compile, the other returned no rows from a plan
        // with an Empty table, or the one row of a non-keyed aggregate of it.
        // The code generator returns that Empty table for a scan whose WHERE
        // folded to FALSE without compiling the rest of the WHERE, so a filter
        // the compiler rejects (SqlException) fails only the side whose WHERE
        // did not fold. Only the storage and bind axes compare runs that can
        // fold one WHERE differently, see isFoldAsymmetricAxis; on every other
        // axis the asymmetry is a divergence.
        if (isFoldAsymmetricAxis(diffName) && (isSkippedFilterAsymmetry(a, b) || isSkippedFilterAsymmetry(b, a))) {
            return Result.skipped("unsatisfiable-shortcircuit " + exceptionClass);
        }
        // Anything else: divergence (one succeeded, one threw a non-skip
        // error; or both threw different exception classes).
        return Result.failed(sql, divergence(diffName, a, b, rowsA, rowsB, labelA, labelB));
    }

    /**
     * Runs {@code sql} again with the parallel WINDOW JOIN off. The serial WINDOW JOIN computes only the rows the
     * LIMIT reads, so a clean run places an overflow of the parallel run past the LIMIT, and a throw places it in a row
     * the query returns, where every side must raise it.
     */
    private boolean isCleanWithSerialWindowJoin(String sql, boolean usesParquet, boolean deterministic) {
        final boolean isParallelWindowJoinEnabled = executionContext.isParallelWindowJoinEnabled();
        executionContext.setParallelWindowJoinEnabled(false);
        try {
            return runOnce(sql, rowsSerial, usesParquet, deterministic).failure == null;
        } finally {
            executionContext.setParallelWindowJoinEnabled(isParallelWindowJoinEnabled);
            rowsSerial.clear();
        }
    }

    private long retainedRows() {
        return (long) rowsA.getRowCount() + rowsB.getRowCount() + rowsC.getRowCount() + rowsD.getRowCount()
                + rowsE.getRowCount() + rowsF.getRowCount() + rowsG.getRowCount() + rowsSerial.getRowCount()
                + rowsToTop.getRowCount();
    }

    private String rewriteForShadow(String sql) {
        String result = sql;
        for (int i = 0; i < primaryPatterns.length; i++) {
            result = primaryPatterns[i].matcher(result).replaceAll(shadowReplacements[i]);
        }
        return result;
    }

    /**
     * The fused axis applies to the equi-join GROUP BY shape only, and only when the fused hash
     * join GROUP BY is available to the pivot. The serial control arm disables parallel GROUP BY
     * and with it the fused plan, so both runs would compile to the same ordinary plan there,
     * and the axis skips it. {@link SqlExecutionContext#isParallelHashJoinGroupByEnabled()} also
     * requires parallel GROUP BY and query workers, so its true value implies that the context's
     * own flag is set, which is the value {@link #runFusedVariant} restores.
     */
    private boolean isFusedAxisApplicable(GeneratedQuery query) {
        return diffFused
                && query.shape() == QueryShape.HASH_JOIN_GROUP_BY
                && executionContext.isParallelHashJoinGroupByEnabled();
    }

    private boolean isLimitOverStream(String sql) {
        try (
                SqlCompiler compiler = engine.getSqlCompiler();
                RecordCursorFactory factory = engine.select(compiler, sql, executionContext)
        ) {
            return factoryHasLimitOverStream(factory);
        } catch (SqlException e) {
            return false;
        }
    }

    /**
     * Runs the query's fenced form on the primary at JIT-off and reconciles it against the pivot
     * {@code bJ}. The failure message carries the fenced SQL beside the query's own.
     */
    private Result runFencedVariant(GeneratedQuery query, Outcome bJ) {
        executionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
        Outcome fenced = runOnce(query.fencedSql(), rowsE, primaryHasAnyParquet, query.deterministic());
        return reconcilePair(
                query.sql(),
                bJ,
                fenced,
                rowsB,
                rowsE,
                query.deterministic(),
                "fence divergence, fenced sql: " + query.fencedSql(),
                "pushed",
                "fenced"
        );
    }

    /**
     * Reconciles {@code bF}, the run with the fused hash join GROUP BY disabled (see
     * {@link #runFusedOff}), against the pivot {@code bJ}, which ran with it enabled. The run with
     * the fused plan disabled must not render the fused operator, or the axis compares a plan with
     * itself and proves nothing; that is a harness failure, reported as such.
     */
    Result runFusedVariant(GeneratedQuery query, Outcome bJ, Outcome bF) {
        fusedAxisRuns++;
        if (bF.hasFusedHashJoin) {
            return Result.failed(query.sql(), new AssertionError(
                    "the fused hash join GROUP BY is disabled but the plan still uses it: " + query.sql()));
        }
        if (isFullJoin(query)) {
            // The fused planner accepts INNER, LEFT and RIGHT joins only. A WHERE that drops rows the
            // FULL join NULL-extends turns it into one of these, so the ordinary plan of the other run
            // tells whether a FULL join is left. Leaving the query out of the counts keeps the selected
            // share that QueryFuzzTest guards about the joins the planner can fuse.
            if (bJ.hasFusedHashJoin && bF.hasFullHashJoin) {
                return Result.failed(query.sql(), new AssertionError(
                        "the fused hash join GROUP BY ran a FULL join, which it does not support: " + query.sql()));
            }
        } else if (bJ.failure == null) {
            fusedAxisCompletedRuns++;
            if (bJ.hasFusedHashJoin) {
                fusedAxisSelected++;
            }
        }
        return reconcilePair(
                query.sql(),
                bJ,
                bF,
                rowsB,
                rowsE,
                query.deterministic(),
                "fused hash join GROUP BY divergence",
                "fused on ",
                "fused off"
        );
    }

    /**
     * Runs the query on the primary at JIT-off with the fused hash join GROUP BY disabled into
     * {@code rowsE}: the second run of the fused axis.
     */
    private Outcome runFusedOff(GeneratedQuery query) {
        executionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
        executionContext.setParallelHashJoinGroupByEnabled(false);
        try {
            return runOnce(query.sql(), rowsE, primaryHasAnyParquet, query.deterministic());
        } finally {
            executionContext.setParallelHashJoinGroupByEnabled(true);
        }
    }

    /**
     * Runs the query on the primary at JIT-off with a small map page and reconciles it against
     * {@code reference}, the same run with the default page. With {@code isFusedOff} the run also
     * disables the fused hash join GROUP BY and the reference is the fused axis's ordinary run;
     * that is the only way the ordinary hash join of a query that fuses gets a small page. The
     * page size derives from the SQL text and {@code salt}, so a replayed seed reruns every query
     * with the same pages, and each run of one query gets its own.
     */
    private Result runMapPageVariant(GeneratedQuery query, Outcome reference, RowSetDigest referenceRows, boolean isFusedOff, int salt) {
        final String sql = query.sql();
        long pageSize = mapPageSize(sql, salt);
        executionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
        if (isFusedOff) {
            executionContext.setParallelHashJoinGroupByEnabled(false);
        }
        Outcome small;
        try {
            for (int i = 0; ; i++) {
                mapPageOverrides.setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, pageSize);
                small = runOnce(sql, rowsF, primaryHasAnyParquet, query.deterministic());
                if (i == MAP_PAGE_MAX_DOUBLINGS || !isMapPageTooSmall(small)) {
                    break;
                }
                pageSize *= 2;
            }
        } finally {
            mapPageOverrides.setProperty(PropertyKey.CAIRO_SQL_SMALL_MAP_PAGE_SIZE, (String) null);
            if (isFusedOff) {
                executionContext.setParallelHashJoinGroupByEnabled(true);
            }
        }
        mapPageAxisRuns++;
        final Result result = reconcilePair(
                sql,
                reference,
                small,
                referenceRows,
                rowsF,
                query.deterministic(),
                isFusedOff ? "map page divergence (fused off)" : "map page divergence",
                "default page",
                "page of " + pageSize + "B"
        );
        rowsF.clear();
        return result;
    }

    /**
     * Runs the bind-variable form of the query and reconciles it against the
     * literal form's pivots. Bind variables are set via {@code setStr} keyed
     * by name (the {@code :bN} placeholders generated by
     * {@link io.questdb.test.griffin.fuzz.expr.BindContext}), so QuestDB's
     * normal bind-to-typed coercion is exercised end to end. The bind form
     * runs at JIT-off (compared to {@code bJ}) and, when diff-JIT is enabled,
     * also at JIT-on (compared to {@code aJ}) since the JIT compiler has its
     * own bind-variable handling that doesn't share code with the
     * Java-filter path. Returns null when both comparisons are benign;
     * otherwise returns a Result describing the divergence.
     */
    private Result runBindVariant(GeneratedQuery query, Outcome aJ, Outcome bJ) {
        BindVariableService bvs = executionContext.getBindVariableService();
        ObjList<String> names = query.bindNames();
        ObjList<String> values = query.bindValues();
        try {
            // Two clears are intentional. The leading clear() ensures a clean
            // slate independent of any caller-side state. The clear() in the
            // catch handles the partial-population case where setStr threw
            // mid-loop -- the trailing finally only runs when the second try
            // is entered, so on the early-skip path we need an explicit reset.
            bvs.clear();
            for (int i = 0, n = values.size(); i < n; i++) {
                bvs.setStr(names.getQuick(i), values.getQuick(i));
            }
        } catch (SqlException e) {
            // Setter rejected the value (rare; e.g. malformed UTF-8). Treat as
            // skip: the bind path is not the thing under test for this kind
            // of failure.
            bvs.clear();
            return Result.skipped("bind setter rejected value: " + e.getFlyweightMessage());
        }
        try {
            executionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            Outcome bindOff = runOnce(query.bindSql(), rowsD, primaryHasAnyParquet, query.deterministic());
            Result offResult = reconcilePair(
                    query.sql(),
                    bJ,
                    bindOff,
                    rowsB,
                    rowsD,
                    query.deterministic(),
                    "bind variable divergence (jit off)",
                    "literal",
                    "bind   "
            );
            if (offResult.isFailed()) {
                return offResult;
            }
            if (aJ != null) {
                executionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                Outcome bindOn = runOnce(query.bindSql(), rowsD, primaryHasAnyParquet, query.deterministic());
                Result onResult = reconcilePair(
                        query.sql(),
                        aJ,
                        bindOn,
                        rowsA,
                        rowsD,
                        query.deterministic(),
                        "bind variable divergence (jit on)",
                        "literal",
                        "bind   "
                );
                return onResult.isFailed() || onResult.isSkipped() ? onResult : offResult;
            }
            return offResult;
        } finally {
            bvs.clear();
        }
    }

    private Outcome runOnce(String sql, RowSetDigest rows, boolean usesParquet, boolean deterministic) {
        rows.clear();
        retainedRowsAtRuns.add(retainedRows());
        boolean hasFusedHashJoin = false;
        // Set before the cursor opens, so that the catch below can place an overflow the run throws.
        boolean isLimitOverAsyncWindowJoin = false;
        try (
                SqlCompiler compiler = engine.getSqlCompiler();
                RecordCursorFactory factory = engine.select(compiler, sql, executionContext)
        ) {
            hasFusedHashJoin = factoryHasFusedHashJoin(factory);
            int rowsRead;
            boolean[] fpColumnMask;
            boolean hasFusedEmptyInnerBuild;
            // A Parquet export asks a plan for its direction before it opens the cursor, and only once the plan answered
            // that a table scan orders its timestamp, so a hash join keeps the sides its open picks here as well.
            final int streamedTimestampDirection = verifyCursor
                    ? streamedTimestampDirection(factory)
                    : RecordCursorFactory.SCAN_DIRECTION_OTHER;
            isLimitOverAsyncWindowJoin = factoryHasLimitOverAsyncWindowJoin(factory);
            try (RecordCursor cursor = openCursor(factory)) {
                RecordMetadata metadata = factory.getMetadata();
                int columnCount = metadata.getColumnCount();
                // A CURSOR_BASED Parquet export picks the SYMBOL columns it keeps on the fresh cursor, so the
                // check that their keys resolve picks them before the first pass as well.
                if (verifyCursor) {
                    setUpExportedSymbolKeyCheck(sql, cursor, metadata);
                }
                // The FP-column mask belongs to THIS projection, so it travels on this
                // Outcome. reconcilePair intersects the two sides' masks: on the bind
                // axis the literal and the bind form can legitimately resolve a
                // projection column to different types (bind values arrive as STRINGs),
                // and a mask read from only one side would then apply the FP tolerance
                // to a column the other side typed as an integer -- silently absorbing
                // a genuine one-unit integer divergence.
                fpColumnMask = buildFpColumnMask(metadata, columnCount);
                rowsRead = materialize(cursor, metadata, columnCount, rows);
                hasFusedEmptyInnerBuild = factorySkippedFusedProbe(factory);
                // toTop() must rewind without re-executing, and size() /
                // calculateSize() must agree with the materialized row count.
                // These hold for every cursor, so a violation is a real bug;
                // the checks throw CursorCheckException to bypass the diff-axis
                // reconciliation below and fail the query outright.
                if (verifyCursor) {
                    checkToTop(sql, cursor, metadata, columnCount, rows, rowsRead, deterministic, isLimitOverAsyncWindowJoin);
                    checkCalculateSize(sql, cursor, rows, rowsRead, isLimitOverAsyncWindowJoin);
                    checkExportedSymbolKeys(sql, cursor, metadata, isLimitOverAsyncWindowJoin);
                    checkStreamedTimestamp(sql, factory, cursor, streamedTimestampDirection);
                }
            }
            planSink.of(factory, executionContext);
            // hasPushedLimit / hasEarlyExitGroupBy only feed the fault oracle's
            // swallow check (runFault), which runs runRaw / runRawMallocFault, not
            // this differential path.
            final CharSequence plan = planSink.getSink();
            if (Chars.indexOf(plan, 0, plan.length(), "Hash Join Group By Build Choice") >= 0) {
                buildChoiceRuns++;
            }
            return Outcome.ok(rowsRead, Chars.indexOf(plan, 0, plan.length(), "Empty table") >= 0,
                    factoryAggregateRowsOverEmptyTable(factory), planUsesIndex(plan), usesParquet, isFusedHashJoinPlan(plan),
                    hasFusedEmptyInnerBuild,
                    Chars.indexOf(plan, 0, plan.length(), "Stream Group By") >= 0,
                    Chars.indexOf(plan, 0, plan.length(), "Hash Full Outer Join") >= 0, fpColumnMask);
        } catch (CursorCheckException e) {
            throw e;
        } catch (SqlException e) {
            return Outcome.error(e, e.getFlyweightMessage().toString(), usesParquet, hasFusedHashJoin, false);
        } catch (ImplicitCastException e) {
            return Outcome.error(e, e.getFlyweightMessage().toString(), usesParquet, hasFusedHashJoin, false);
        } catch (NumericException e) {
            // Snapshot the flyweight message now: the thread-local instance is
            // reused and cleared, so it is unreadable by the time the oracle
            // renders the failure.
            return Outcome.error(e, e.getFlyweightMessage().toString(), usesParquet, hasFusedHashJoin, false);
        } catch (Exception t) {
            // Errors (OOME, StackOverflow, AssertionError, VirtualMachineError) deliberately
            // propagate: catching them would let the fuzzer keep iterating in a degraded JVM.
            String msg = t.getMessage();
            // The factory has closed, so the serial run can compile its own; its plan has no async WINDOW JOIN.
            final boolean isOverflowPastLimit = isLimitOverAsyncWindowJoin && isReduceTimeDecimalOverflow(t)
                    && isCleanWithSerialWindowJoin(sql, usesParquet, deterministic);
            return Outcome.error(t, msg == null ? "" : msg, usesParquet, hasFusedHashJoin, isOverflowPastLimit);
        }
    }

    /**
     * Runs the query on the primary at JIT-off with the stream GROUP BY disabled and reconciles it
     * against the pivot {@code bJ}, whose plan used it. The hash GROUP BY is the oracle for every
     * stream plan, including a SAMPLE BY nested under LATEST ON, a join or a LIMIT.
     */
    private Result runStreamVariant(GeneratedQuery query, Outcome bJ) {
        executionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
        executionContext.setStreamGroupByEnabled(false);
        Outcome bS;
        try {
            bS = runOnce(query.sql(), rowsE, primaryHasAnyParquet, query.deterministic());
        } finally {
            executionContext.setStreamGroupByEnabled(true);
        }
        try {
            streamAxisRuns++;
            if (bS.hasStreamGroupBy) {
                return Result.failed(query.sql(), new AssertionError(
                        "the stream GROUP BY is disabled but the plan still uses it: " + query.sql()));
            }
            if (bS.failure instanceof ImplicitCastException && isLimitOverStream(query.sql())) {
                return Result.skipped("stream early exit " + bS.exceptionClass);
            }
            return reconcilePair(
                    query.sql(),
                    bJ,
                    bS,
                    rowsB,
                    rowsE,
                    query.deterministic(),
                    "stream GROUP BY divergence",
                    "stream on ",
                    "stream off"
            );
        } finally {
            rowsE.clear();
        }
    }

    private Result runQuery(GeneratedQuery query) {
        String sql = query.sql();
        if (!diffJit && !diffShadow && !diffStream && !isFusedAxisApplicable(query) && mapPageOverrides == null && !query.hasBind()
                && query.fencedSql() == null && query.referenceSql() == null && query.spellingSql() == null) {
            Outcome outcome = runOnce(sql, rowsA, primaryHasAnyParquet, query.deterministic());
            return toResult(sql, outcome);
        }
        int prevJitMode = executionContext.getJitMode();
        try {
            // Pivot: primary at JIT-off. The pivot is the right-hand side of
            // the JIT comparison and the left-hand side of the storage,
            // fused, map page, fence and bind-variable comparisons, so it runs whenever
            // any of the six diffs is on.
            executionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            Outcome bJ = runOnce(sql, rowsB, primaryHasAnyParquet, query.deterministic());

            Outcome aJ = null;
            Result jitResult = null;
            Result skippedResult = null;
            if (diffJit) {
                executionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                aJ = runOnce(sql, rowsA, primaryHasAnyParquet, query.deterministic());
                jitResult = reconcilePair(sql, aJ, bJ, rowsA, rowsB, query.deterministic(),
                        "JIT divergence", "jit on ", "jit off");
                // only the bind axis compares the JIT-on rows again
                if (!query.hasBind()) {
                    rowsA.clear();
                }
                if (jitResult.isFailed()) {
                    return jitResult;
                }
                if (jitResult.isSkipped()) {
                    skippedResult = jitResult;
                }
            }

            if (diffShadow) {
                executionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                String shadowSql = rewriteForShadow(sql);
                Outcome bS = runOnce(shadowSql, rowsC, shadowHasAnyParquet, query.deterministic());
                Result storageResult = reconcilePair(
                        sql,
                        bJ,
                        bS,
                        rowsB,
                        rowsC,
                        query.deterministic(),
                        "storage divergence",
                        "primary",
                        "shadow "
                );
                rowsC.clear();
                if (storageResult.isFailed()) {
                    return storageResult;
                }
                if (storageResult.isSkipped()) {
                    skippedResult = storageResult;
                }
            }

            Outcome bF = null;
            if (isFusedAxisApplicable(query)) {
                bF = runFusedOff(query);
                Result fusedResult = runFusedVariant(query, bJ, bF);
                if (fusedResult.isFailed()) {
                    return fusedResult;
                }
            }

            if (mapPageOverrides != null) {
                final int variants = query.shape() == QueryShape.HASH_JOIN_GROUP_BY ? MAP_PAGE_VARIANTS_HASH_JOIN : 1;
                for (int i = 0; i < variants; i++) {
                    Result pageResult = runMapPageVariant(query, bJ, rowsB, false, i);
                    if (pageResult.isFailed()) {
                        return pageResult;
                    }
                    // A pivot that took the ordinary plan already ran it with the small page.
                    if (bF != null && bJ.hasFusedHashJoin) {
                        pageResult = runMapPageVariant(query, bF, rowsE, true, variants + i);
                        if (pageResult.isFailed()) {
                            return pageResult;
                        }
                    }
                }
            }
            // the fused-off rows were the reference of the map page axis only
            rowsE.clear();

            if (query.fencedSql() != null) {
                Result fenceResult = runFencedVariant(query, bJ);
                if (fenceResult.isFailed()) {
                    return fenceResult;
                }
            }

            if (diffStream && bJ.hasStreamGroupBy) {
                Result streamResult = runStreamVariant(query, bJ);
                if (streamResult.isFailed()) {
                    return streamResult;
                }
            }

            if (query.referenceSql() != null) {
                Result referenceResult = runReferenceVariant(query, bJ);
                if (referenceResult != null && referenceResult.isFailed()) {
                    return referenceResult;
                }
            }

            if (query.spellingSql() != null) {
                Result spellingResult = runSpellingVariant(query, bJ);
                if (spellingResult.isFailed()) {
                    return spellingResult;
                }
                if (spellingResult.isSkipped()) {
                    skippedResult = spellingResult;
                }
            }

            if (query.hasBind()) {
                Result bindResult = runBindVariant(query, aJ, bJ);
                if (bindResult != null && bindResult.isFailed()) {
                    return bindResult;
                }
                if (bindResult != null && bindResult.isSkipped()) {
                    skippedResult = bindResult;
                }
            }

            return skippedResult != null ? skippedResult : Result.ok();
        } finally {
            executionContext.setJitMode(prevJitMode);
        }
    }

    /**
     * Compiles and fully materializes {@code sql}, returning an {@link Outcome}
     * that captures success or the thrown exception. Unlike {@link #runOnce} it
     * runs no cursor self-checks and ignores the plan/parquet metadata, so the
     * fault oracle sees exactly one clean execution attempt. Errors (OOME, etc.)
     * propagate as elsewhere.
     */
    private Outcome runRaw(String sql, RowSetDigest rows) {
        rows.clear();
        try (RecordCursorFactory factory = engine.select(sql, executionContext)) {
            // Render the plan before opening the cursor: the marker is read by the
            // swallow check in runFault, and rendering early keeps it out of the
            // armed-fault window (it walks the factory tree without doing file I/O,
            // evaluating test_fault(), or allocating native memory).
            planSink.of(factory, executionContext);
            boolean hasPushedLimit = planHasPushedLimit(planSink.getSink());
            boolean hasEarlyExitGroupBy = factoryHasEarlyExitGroupBy(factory);
            boolean hasBlockingAggregation = factoryHasBlockingAggregation(factory);
            int rowsRead;
            try (RecordCursor cursor = factory.getCursor(executionContext)) {
                RecordMetadata metadata = factory.getMetadata();
                rowsRead = materialize(cursor, metadata, metadata.getColumnCount(), rows);
            }
            return Outcome.ok(rowsRead, false, hasPushedLimit, hasEarlyExitGroupBy, hasBlockingAggregation, false);
        } catch (SqlException e) {
            return Outcome.error(e, e.getFlyweightMessage().toString(), false);
        } catch (ImplicitCastException e) {
            return Outcome.error(e, e.getFlyweightMessage().toString(), false);
        } catch (NumericException e) {
            return Outcome.error(e, e.getFlyweightMessage().toString(), false);
        } catch (Exception t) {
            String msg = t.getMessage();
            return Outcome.error(t, msg == null ? "" : msg, false);
        }
    }

    /**
     * Runs a query for the MALLOC fault, arming the RSS limit only after the
     * factory compiles. Arming around the whole run (compile included) let the
     * random slack be consumed by parser/compiler allocations -- which vary per
     * query and are excluded from the leak baseline anyway -- so the limit
     * frequently never bit during the phase the oracle cares about and the
     * fault no-op'd. Compiling first, then arming at the post-compile usage plus
     * a small slack, puts the trip squarely in {@code getCursor()} construction
     * (opening readers, allocating maps / group-by allocators / record and tree
     * chains) and iteration -- the resource-acquiring paths whose error-path
     * cleanup this oracle verifies. The caller restores the prior RSS limit in
     * its {@code finally}; a compile failure throws before arming, which the
     * caller classifies as "fault not reached". {@code slack} is the pre-drawn
     * random headroom above the post-compile usage at which the limit is armed.
     */
    private Outcome runRawMallocFault(String sql, RowSetDigest rows, long slack) {
        rows.clear();
        try (RecordCursorFactory factory = engine.select(sql, executionContext)) {
            // Render the plan before arming the RSS limit so the swallow check's
            // marker is captured outside the fault window (see runRaw).
            planSink.of(factory, executionContext);
            boolean hasPushedLimit = planHasPushedLimit(planSink.getSink());
            boolean hasEarlyExitGroupBy = factoryHasEarlyExitGroupBy(factory);
            boolean hasBlockingAggregation = factoryHasBlockingAggregation(factory);
            Unsafe.setRssMemLimit(Unsafe.getRssMemUsed() + slack);
            int rowsRead;
            try (RecordCursor cursor = factory.getCursor(executionContext)) {
                RecordMetadata metadata = factory.getMetadata();
                rowsRead = materialize(cursor, metadata, metadata.getColumnCount(), rows);
            }
            return Outcome.ok(rowsRead, false, hasPushedLimit, hasEarlyExitGroupBy, hasBlockingAggregation, false);
        } catch (SqlException e) {
            return Outcome.error(e, e.getFlyweightMessage().toString(), false);
        } catch (ImplicitCastException e) {
            return Outcome.error(e, e.getFlyweightMessage().toString(), false);
        } catch (NumericException e) {
            return Outcome.error(e, e.getFlyweightMessage().toString(), false);
        } catch (Exception t) {
            String msg = t.getMessage();
            return Outcome.error(t, msg == null ? "" : msg, false);
        }
    }

    /**
     * Runs the query's reference rewrite on the primary at JIT-off into {@code rowsG} and
     * reconciles it against the pivot {@code bJ}. Returns null when either side failed: the
     * rewrite can reject a query that the original accepts, or the other way round, and neither
     * says anything about the rows. A HAVING condition that does not compile while its rewrite runs
     * is a failure instead: the rewrite filters the same grouping by the same condition.
     */
    private Result runReferenceVariant(GeneratedQuery query, Outcome bJ) {
        executionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
        Outcome reference = runOnce(query.referenceSql(), rowsG, primaryHasAnyParquet, query.deterministic());
        try {
            if (bJ.failure != null || reference.failure != null) {
                return isHavingShape(query.shape()) && bJ.failure instanceof SqlException && reference.failure == null
                        ? Result.failed(query.sql(), divergence("having rejected, reference accepted", bJ, reference, rowsB, rowsG, "having", "where "))
                        : null;
            }
            referenceAxisRuns[query.shape().ordinal()]++;
            return switch (query.shape()) {
                case GROUPING_SETS -> reconcilePair(query.sql(), bJ, reference, rowsB, rowsG, query.deterministic(),
                        "grouping sets reference divergence", "grouping sets", "union all    ");
                case GROUP_BY, SAMPLE_BY ->
                        reconcilePair(query.sql(), bJ, reference, rowsB, rowsG, query.deterministic(),
                                "having reference divergence", "having", "where ");
                default -> reconcilePair(query.sql(), bJ, reference, rowsB, rowsG, query.deterministic(),
                        "repeated key reference divergence", "repeated key", "single key  ");
            };
        } finally {
            rowsG.clear();
        }
    }

    /**
     * Runs the query's plain spelling on the primary at JIT-off into {@code rowsG} and
     * reconciles it against the pivot {@code bJ}. Unlike {@link #runReferenceVariant}, the
     * comparison counts when only one side compiles: both are the same query to the parser.
     */
    private Result runSpellingVariant(GeneratedQuery query, Outcome bJ) {
        executionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
        Outcome spelling = runOnce(query.spellingSql(), rowsG, primaryHasAnyParquet, query.deterministic());
        if (bJ.failure == null && spelling.failure == null) {
            spellingAxisRuns++;
        }
        final Result result = reconcilePair(
                query.sql(),
                bJ,
                spelling,
                rowsB,
                rowsG,
                query.deterministic(),
                "keyword vs plain spelling divergence, plain spelling: " + query.spellingSql(),
                "keyword ",
                "plain   "
        );
        rowsG.clear();
        return result;
    }

    /**
     * Picks the SYMBOL columns that a CURSOR_BASED Parquet export of the query keeps as SYMBOL the way the
     * export does: {@link HybridColumnMaterializer} sets up on the fresh cursor, before its first row, and
     * keeps a column only when its keys resolve through a table's symbol map. Remembers each kept column
     * with the map the export resolves its keys through, for {@link #checkExportedSymbolKeys}.
     * The export of a query that runs must not fail here, so a throw is a real bug and throws
     * {@link CursorCheckException}.
     */
    private void setUpExportedSymbolKeyCheck(String sql, RecordCursor cursor, RecordMetadata metadata) {
        try {
            collectExportedSymbolMaps(cursor, metadata, exportedSymbolColumns, exportedSymbolMaps);
        } catch (Exception e) {
            throw new CursorCheckException("the export's materializer set-up threw on a fresh cursor:\n  sql: " + sql, e);
        }
        onExportedSymbolMapsCollected(exportedSymbolColumns, exportedSymbolMaps);
    }

    private static final class CursorCheckException extends RuntimeException {
        // True when a cursor re-pass (toTop re-iteration / calculateSize recompute)
        // surfaced a per-row runtime error (see isPerRowRuntimeError)
        // that the clean first pass did not. A parallel cursor reduces whole page frames eagerly,
        // so under a LIMIT such an error in a frame past the cutoff surfaces on one
        // cursor pass but not another, depending on which frames the reducer
        // evaluated before the LIMIT cancelled the sequence. That is accepted
        // non-determinism, not a cursor-reuse defect, so run() reports it as a skip
        // rather than a failure.
        final boolean tolerated;

        CursorCheckException(String message, Throwable cause) {
            this(message, cause, false);
        }

        CursorCheckException(String message, Throwable cause, boolean tolerated) {
            super(message, cause);
            this.tolerated = tolerated;
        }
    }

    /**
     * One execution attempt. {@code fpColumnMask} is the per-output-column
     * FLOAT/DOUBLE mask of the projection THIS run produced (empty when the run
     * threw, and for the fault-oracle runs, which never reconcile). It rides on
     * the outcome rather than on the runner so a reconcile always intersects the
     * masks of the two runs it is actually comparing. {@code isOverflowPastLimit}
     * is true when the run threw a decimal overflow from a WINDOW JOIN row past its
     * LIMIT, see {@link #isCleanWithSerialWindowJoin}. {@code hasEmptyTable} is true
     * when the plan holds an {@code Empty table}, which the code generator returns
     * without compiling the rest of that scan, its WHERE filter included, and
     * {@code aggregateRowsOverEmptyTable} is how many rows an aggregate of one
     * yields in the run, -1 without one, see {@link #factoryAggregateRowsOverEmptyTable}.
     * {@code hasFullHashJoin} is true when the plan runs a FULL hash join.
     */
    record Outcome(
            int rowsRead,
            boolean hasEmptyTable,
            int aggregateRowsOverEmptyTable,
            boolean hasIndex,
            boolean hasPushedLimit,
            boolean hasEarlyExitGroupBy,
            boolean hasBlockingAggregation,
            boolean usesParquet,
            boolean hasFusedHashJoin,
            boolean hasFusedEmptyInnerBuild,
            boolean hasStreamGroupBy,
            boolean hasFullHashJoin,
            boolean isOverflowPastLimit,
            boolean[] fpColumnMask,
            Throwable failure,
            String exceptionClass,
            String exceptionMessage
    ) {

        static Outcome error(Throwable t, String message, boolean usesParquet) {
            return error(t, message, usesParquet, false, false);
        }

        static Outcome error(Throwable t, String message, boolean usesParquet, boolean hasFusedHashJoin, boolean isOverflowPastLimit) {
            return new Outcome(0, false, -1, false, false, false, false, usesParquet, hasFusedHashJoin, false, false, false, isOverflowPastLimit, EMPTY_FP_MASK, t, t.getClass().getSimpleName(), message);
        }

        static Outcome ok(int rowsRead, boolean hasIndex, boolean hasPushedLimit, boolean hasEarlyExitGroupBy, boolean hasBlockingAggregation, boolean usesParquet) {
            return new Outcome(rowsRead, false, -1, hasIndex, hasPushedLimit, hasEarlyExitGroupBy, hasBlockingAggregation, usesParquet, false, false, false, false, false, EMPTY_FP_MASK, null, null, null);
        }

        static Outcome ok(int rowsRead, boolean hasEmptyTable, int aggregateRowsOverEmptyTable, boolean hasIndex, boolean usesParquet, boolean hasFusedHashJoin, boolean hasFusedEmptyInnerBuild, boolean hasStreamGroupBy, boolean hasFullHashJoin, boolean[] fpColumnMask) {
            return new Outcome(rowsRead, hasEmptyTable, aggregateRowsOverEmptyTable, hasIndex, false, false, false, usesParquet, hasFusedHashJoin, hasFusedEmptyInnerBuild, hasStreamGroupBy, hasFullHashJoin, false, fpColumnMask, null, null, null);
        }
    }

    public static final class Result {
        private final Throwable failure;
        private final String skipReason;
        private final String sql;
        private final State state;

        private Result(State state, String skipReason, String sql, Throwable failure) {
            this.state = state;
            this.skipReason = skipReason;
            this.sql = sql;
            this.failure = failure;
        }

        public static Result failed(String sql, Throwable t) {
            return new Result(State.FAILED, null, sql, t);
        }

        public static Result ok() {
            return new Result(State.OK, null, null, null);
        }

        public static Result skipped(String reason) {
            return new Result(State.SKIPPED, reason, null, null);
        }

        public Throwable getFailure() {
            return failure;
        }

        public String getSkipReason() {
            return skipReason;
        }

        public String getSql() {
            return sql;
        }

        public boolean isFailed() {
            return state == State.FAILED;
        }

        public boolean isSkipped() {
            return state == State.SKIPPED;
        }

        private enum State {OK, SKIPPED, FAILED}
    }
}
