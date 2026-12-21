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
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerConfiguration;
import io.questdb.cutlass.parquet.HybridColumnMaterializer;
import io.questdb.cutlass.parquet.ParquetExportMode;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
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
import io.questdb.griffin.engine.join.HashJoinLightRecordCursorFactory;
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
import io.questdb.griffin.engine.table.AsyncHashJoinAtom;
import io.questdb.griffin.engine.table.AsyncHashJoinGroupByRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncHashJoinRecordCursorFactory;
import io.questdb.griffin.engine.table.AsyncStreamGroupByRecordCursorFactory;
import io.questdb.griffin.engine.table.FilteredRecordCursorFactory;
import io.questdb.griffin.engine.table.HashJoinGroupByBuildChoiceRecordCursorFactory;
import io.questdb.griffin.engine.table.HashJoinTupleRing;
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
import io.questdb.test.griffin.ParallelHashJoinTestUtils;
import io.questdb.test.griffin.fuzz.FuzzTableFactory.ParquetMode;
import io.questdb.test.griffin.fuzz.clauses.EquiJoinClause;
import org.jetbrains.annotations.Nullable;

import java.util.concurrent.atomic.AtomicLong;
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
 *   <li>{@code diffParallelJoin} runs a {@link QueryShape#EQUI_JOIN} query on the
 *       primary at JIT-off a second time with the parallel hash join disabled and
 *       compares it with the pivot, which may use the operator, row for row and in
 *       order: the operator returns the ordinary plan's rows in the ordinary plan's
 *       order, so any difference, even in the order alone, is a defect. The exception
 *       is a serial light hash join that hashed its slave first and, once the slave
 *       outgrew its master, its master instead, which the operator does not do: the
 *       two runs then compare as on the other axes, see {@code isReoriented}. Every other
 *       axis runs the operator on both of its sides and compares multisets. When
 *       the query's bind form reads its LIMIT and an expression of its SELECT list
 *       through the positional {@code $1}, which the compile leaves undefined, as a
 *       PostgreSQL Parse without parameter types does, the axis also runs the bind
 *       form with the operator disabled, and the two runs must give {@code $1} and
 *       the columns the same types and return the same rows in the same order: the
 *       plan must not change the statement's types.</li>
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
 *       when one column sits at two key positions.</li>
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
 * gets exercised. A plan that runs the parallel hash join is also read part
 * of the way: {@code calculateSize()} after k rows must count the rest, and a
 * {@code toTop()} taken j rows in must read the first pass again, in order,
 * since the operator's order is deterministic (see
 * {@link #checkParallelJoinPartialReads}).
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
    // The CANCEL fault cancels a query at one of the first 1,023 checks of its circuit breaker, two
    // to this power less one. The checks that pass before it spread evenly over the powers of two
    // below that, so that the cancellation lands on a query's first checks, at its open and in its
    // builds, as often as on the checks of its tasks and of the rows it returns: a fuzz query makes
    // some thirty checks at the median, and a join that walks a key's matches makes one per row.
    private static final int FAULT_CANCEL_MAX_CHECKS_LOG2 = 10;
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
    // The chars of materialized rows a run reads before it gives up on the query, which it then
    // skips, as it does past MAX_MATERIALIZED_ROWS. A star's SELECT * over wide tables prints
    // thousands of chars per row: Enterprise's Delta fuzz tables, with arrays, LONG256 and
    // DECIMAL(76) columns on every side, filled a 4 GiB heap with fewer rows than the row cap.
    // A StringSink keeps its capacity, so the cap also bounds what each of the runner's sinks holds
    // between queries.
    private static final int MAX_MATERIALIZED_CHARS = 16 * 1024 * 1024;
    // The rows a run reads before it gives up on the query, which it then skips. The generators
    // aim at a few thousand rows, but NULL keys match in a hash join, so a join over keys that are
    // NULL in many rows of both inputs, as column tops are, pairs every such row with every other.
    // EquiJoinClause keys no later join of a star on the column tops of its input, which would
    // multiply those pairs into hundreds of millions of rows; the cap stays a backstop for whatever
    // query the generators still size wrong.
    private static final int MAX_MATERIALIZED_ROWS = 250_000;
    private final boolean diffFused;
    private final boolean diffJit;
    private final boolean diffParallelJoin;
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
    // The context whose circuit breaker the CANCEL fault replaces for the query it cancels; null
    // when the context does not take one, which leaves the runner without the fault.
    private final SqlExecutionContextImpl cancelContext;
    private int faultsFired;
    // Per-type count of faults that actually fired, indexed by FaultType.ordinal().
    private final int[] faultsFiredByType = new int[FaultType.values().length];
    // Null disables the map page axis.
    private final Overrides mapPageOverrides;
    // The engine's configuration overrides, which the QUERY_MEMORY_LIMIT fault sets the per-query
    // memory limit through; null leaves the fault type out.
    private final Overrides queryMemoryLimitOverrides;
    // Comparisons the map page axis ran: one per page size it tried on a differential query, and
    // as many again on a query whose pivot used the fused hash join GROUP BY.
    private int mapPageAxisRuns;
    // Queries on which the fused axis compared two runs, those among them whose pivot compiled
    // and ran, and those whose pivot used the fused hash join GROUP BY. Only the last compare two
    // different plans, so they are what keeps the axis from going vacuous.
    private int fusedAxisCompletedRuns;
    private int fusedAxisRuns;
    private int fusedAxisSelected;
    // Queries on which the parallel join axis compared two runs, those among them whose pivot
    // compiled and ran, and those whose pivot used the parallel hash join. Only the last compare
    // two different plans, so they are what keeps the axis from going vacuous.
    private int parallelJoinAxisCompletedRuns;
    private int parallelJoinAxisRuns;
    // Comparisons of the parallel join axis and the untyped LIMIT axis whose runs both returned rows
    // and that reconciled as the other axes do, since a serial join of the run with the operator
    // disabled hashed its master instead, see isReoriented().
    private int parallelJoinAxisReorientedRuns;
    private int parallelJoinAxisSelected;
    // Of the comparisons whose pivot used the parallel hash join: those whose operator stacked two
    // joins or more, the most joins one operator stacked, those whose first join was a swap
    // candidate, and those whose execution swapped the first join's inputs.
    private int parallelJoinAxisStacked;
    private int parallelJoinAxisMaxStages;
    // Executions of the parallel hash join, on any axis, whose probe had more frames than the tuple
    // ring has entries, more than one, so that frames share entries.
    private int parallelJoinAliasedRuns;
    // Executions of the parallel hash join, on any axis, whose builds fan out and whose first window,
    // which the ring counts in a task's cap of tuples, was narrower than the one that the probe
    // frames' rows give; see isCapBoundFirstWindow().
    private int parallelJoinCapBoundFirstWindowRuns;
    private int parallelJoinCancelledStacked;
    private int parallelJoinCancelledSwapped;
    // Executions of the parallel hash join, on any axis, whose rows were the query's own and whose
    // cursor opened under the rows that a client reads first; see firstReadRows().
    private int parallelJoinFirstReadRuns;
    // Executions of a query without a LIMIT in a form of EquiJoinClause that puts its joins under an
    // ASOF or LT join, a UNION ALL or a WHERE that holds no column, on any axis, whose parallel hash
    // join that opened last took the rows that the client reads first; see isFirstReadForm().
    private int parallelJoinFirstReadFormRuns;
    // Executions of a query of a LIMIT form, on any axis, whose positive LIMIT a parallel hash join
    // took; see EquiJoinClause.limitForm().
    private int parallelJoinLimitFormRuns;
    // Executions of the parallel hash join, on any axis, that ended with a window of one frame.
    private int parallelJoinSingleFrameWindowRuns;
    private int parallelJoinWideRuns;
    private int parallelJoinWideStackedRuns;
    private int parallelJoinWideSwappedRuns;
    // Queries whose parallel hash join's last execution ran the stages' hidden stepper copies, and
    // those of them whose factory defined the copies while it ran; see stepperWarmUpRows().
    private int parallelJoinStepperCopyRuns;
    private int parallelJoinStepperSwitchRuns;
    // Of the queries whose join's last execution ran the copies, each stage its own, see
    // isOwnCopyChain(): those that stacked two joins or more and kept the query's orientation, those
    // that swapped the first join's inputs on copies that the factory defined as it compiled, those
    // of them that stacked two joins or more, and those that swapped them and defined the copies
    // while they ran.
    private int parallelJoinStepperCopyStackedRuns;
    private int parallelJoinStepperCopySwappedRuns;
    private int parallelJoinStepperCopySwappedStackedRuns;
    private int parallelJoinStepperSwitchSwappedRuns;
    // Queries whose parallel hash join switched from the shared stepper template to the copies within
    // the first pass over the cursor, which reads every row once, before any other pass.
    private int parallelJoinStepperFirstPassSwitchRuns;
    // Executions of the parallel hash join, on any axis, whose window ended narrower than it was when
    // the cursor returned its first row.
    private int parallelJoinNarrowedWindowRuns;
    // Reads that checkParallelJoinTimerRearm paused past the query timeout, in all, and those that
    // continued a frame, ran a probe frame's task, ran a build's round and built a fused GROUP BY
    // after the pause; then the reads of the query as the slave of a CROSS JOIN and as side A of an
    // INTERSECT.
    private int parallelJoinTimerRearmChecks;
    private int parallelJoinTimerRearmContinued;
    private int parallelJoinTimerRearmCrossJoinSlaves;
    private int parallelJoinTimerRearmFrames;
    private int parallelJoinTimerRearmFusedBuilds;
    private int parallelJoinTimerRearmIntersectSides;
    private int parallelJoinTimerRearmRounds;
    // The breaker that checkParallelJoinTimerRearm reads under, and the offset of its clock over the
    // Cairo clock, which the pause moves; null without the pass, see enableTimerRearmPass().
    private NetworkSqlExecutionCircuitBreaker timerRearmBreaker;
    private AtomicLong timerRearmClockOffset;
    // Factories of a parallel hash join that checkParallelJoinReexecution executed again, in all,
    // and those whose second execution closed with rows unread.
    private int parallelJoinReexecutionAbandoned;
    private int parallelJoinReexecutionChecks;
    // Partial reads of a parallel hash join's cursor (see checkParallelJoinPartialReads), in all,
    // and those of a stacked operator, of a swapped execution, of an execution that joined frames in
    // continuations, and of those of them whose join compiled with a first task of fewer rows than
    // the default, see firstTaskRows().
    private int parallelJoinPartialReadChecks;
    private int parallelJoinPartialReadContinued;
    private int parallelJoinPartialReadHeadContinued;
    private int parallelJoinPartialReadStacked;
    private int parallelJoinPartialReadSwapped;
    private int parallelJoinAxisSwapCandidates;
    private int parallelJoinAxisSwapped;
    // Executions of the parallel hash join, by the axis's pivot, over a query that reads a primary
    // table of each storage shape (see FuzzStorage): a column top of a join key that the query names,
    // column tops in Parquet partitions, a non-partitioned table, a non-WAL table and a dropped
    // column. storagePatterns find each table in a query's text, lateJoinKeyPatterns its late join
    // keys, null for a table without one.
    private int parallelJoinOverColumnTopKeys;
    private int parallelJoinOverDroppedColumns;
    private int parallelJoinOverNonPartitioned;
    private int parallelJoinOverNonWal;
    private int parallelJoinOverParquetColumnTops;
    private final Pattern[] lateJoinKeyPatterns;
    private final Pattern[] storagePatterns;
    private final ObjList<FuzzTable> storageTables;
    private int streamAxisRuns;
    private final TextPlanSink planSink = new TextPlanSink();
    private final boolean primaryHasAnyParquet;
    private final Pattern[] primaryPatterns;
    // Comparisons the reference axis ran per query shape, i.e. queries whose rewrite and pivot both ran.
    private final int[] referenceAxisRuns = new int[QueryShape.values().length];
    // Comparisons the spelling axis ran in which both spellings ran.
    private int spellingAxisRuns;
    // Comparisons of the bind forms whose LIMIT and SELECT list share an untyped $1, with the
    // parallel hash join on and off.
    private int untypedLimitAxisRuns;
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
    private final RowSetDigest rowsH = new RowSetDigest();
    private final RowSetDigest rowsI = new RowSetDigest();
    // Scratch rows for the serial WINDOW JOIN run that places a decimal overflow
    // inside or past a LIMIT, see isCleanWithSerialWindowJoin().
    private final RowSetDigest rowsSerial = new RowSetDigest();
    // The rows of a query that checkParallelJoinTimerRearm wraps, read without a pause.
    private final RowSetDigest rowsTimerRearmWrapped = new RowSetDigest();
    // Scratch rows for the toTop() re-iteration pass; compared against the
    // first pass to confirm the cursor reproduces its result set on rewind.
    private final RowSetDigest rowsToTop = new RowSetDigest();
    private final boolean shadowHasAnyParquet;
    private final String[] shadowReplacements;
    // The types that the compile of a bind form whose LIMIT and SELECT list share an untyped $1
    // gives $1 and the columns, with the parallel hash join as the pivot runs it, and disabled.
    private final StringSink untypedLimitTypes = new StringSink();
    private final StringSink untypedLimitTypesOrdinary = new StringSink();
    private final boolean verifyCursor;

    public QueryRunner(
            CairoEngine engine,
            SqlExecutionContext executionContext,
            boolean diffJit,
            boolean diffShadow,
            boolean diffFused,
            boolean diffParallelJoin,
            boolean diffStream,
            Overrides mapPageOverrides,
            boolean verifyCursor,
            ObjList<FuzzTable> tables,
            String queryWorkerNamePrefix
    ) {
        this(engine, executionContext, diffJit, diffShadow, diffFused, diffParallelJoin, diffStream, mapPageOverrides, null, verifyCursor, tables, queryWorkerNamePrefix);
    }

    public QueryRunner(
            CairoEngine engine,
            SqlExecutionContext executionContext,
            boolean diffJit,
            boolean diffShadow,
            boolean diffFused,
            boolean diffParallelJoin,
            boolean diffStream,
            Overrides mapPageOverrides,
            Overrides queryMemoryLimitOverrides,
            boolean verifyCursor,
            ObjList<FuzzTable> tables,
            String queryWorkerNamePrefix
    ) {
        this.engine = engine;
        this.executionContext = executionContext;
        this.diffFused = diffFused;
        this.diffParallelJoin = diffParallelJoin;
        this.mapPageOverrides = mapPageOverrides;
        this.queryMemoryLimitOverrides = queryMemoryLimitOverrides;
        this.diffJit = diffJit;
        this.diffShadow = diffShadow;
        this.diffStream = diffStream;
        this.verifyCursor = verifyCursor;
        this.queryWorkerNamePrefix = queryWorkerNamePrefix;
        this.failureFf = engine.getConfiguration().getFilesFacade() instanceof FailureFileFacade ff ? ff : null;
        this.cancelContext = executionContext instanceof SqlExecutionContextImpl context ? context : null;
        this.storageTables = tables;
        this.storagePatterns = new Pattern[tables.size()];
        this.lateJoinKeyPatterns = new Pattern[tables.size()];
        for (int i = 0, n = tables.size(); i < n; i++) {
            final FuzzTable t = tables.getQuick(i);
            storagePatterns[i] = Pattern.compile("(?i)\\b" + Pattern.quote(t.getName()) + "\\b");
            final StringBuilder keys = new StringBuilder();
            for (String key : new String[]{"sym", "k", "lk", "vk"}) {
                if (t.getStorage().isLate(key)) {
                    keys.append(keys.length() > 0 ? "|" : "").append(key);
                }
            }
            lateJoinKeyPatterns[i] = keys.length() > 0 ? Pattern.compile("(?i)\\b(" + keys + ")\\b") : null;
        }
        final ObjList<FaultType> offered = new ObjList<>();
        if (failureFf != null) {
            offered.add(FaultType.FILE);
        }
        offered.add(FaultType.FUNCTION);
        offered.add(FaultType.MALLOC);
        if (queryMemoryLimitOverrides != null) {
            offered.add(FaultType.QUERY_MEMORY_LIMIT);
        }
        this.faultTypes = new FaultType[offered.size()];
        for (int i = 0, n = offered.size(); i < n; i++) {
            faultTypes[i] = offered.getQuick(i);
        }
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
     * Reads each query whose only parallel operators are the parallel hash join and the fused GROUP BY
     * over a hash join once more as a PostgreSQL portal whose client pauses past the query timeout
     * between two batches, see {@link #checkParallelJoinTimerRearm}. The pass reads under a breaker of
     * the given configuration, whose clock is the Cairo clock plus the given offset, which the pause
     * moves. The run's query workers and the frame sequences' work-stealing breakers must take the same
     * configuration, so that the run sets it before it builds its query pool, and no other owner may
     * read under that clock while the pass runs. The run must have a query pool, whose tasks in flight
     * the pass waits for before it pauses.
     */
    public void enableTimerRearmPass(AtomicLong clockOffset, SqlExecutionCircuitBreakerConfiguration configuration) {
        assert cancelContext != null : "the pass swaps the breaker of a SqlExecutionContextImpl";
        timerRearmClockOffset = clockOffset;
        timerRearmBreaker = new NetworkSqlExecutionCircuitBreaker(engine, configuration);
    }

    /**
     * Picks a fault kind for an injected query, uniformly among the kinds available
     * this run (see {@link #faultTypes}). Called before query generation so a
     * {@link FaultType#FUNCTION} pick can ask the generator to emit the fault
     * function; draws once from {@code rnd} so replay reproduces the choice. Never draws
     * {@link FaultType#CANCEL}, which a query takes next to the fault drawn here, or to no fault;
     * see {@link #runCancelFault}.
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

    public int getParallelJoinCancelledStacked() {
        return parallelJoinCancelledStacked;
    }

    public int getParallelJoinCancelledSwapped() {
        return parallelJoinCancelledSwapped;
    }

    public int getParallelJoinWideRuns() {
        return parallelJoinWideRuns;
    }

    public int getParallelJoinWideStackedRuns() {
        return parallelJoinWideStackedRuns;
    }

    public int getParallelJoinWideSwappedRuns() {
        return parallelJoinWideSwappedRuns;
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
     * Queries on which the parallel join axis ran and the pivot, the run with the parallel hash
     * join enabled, returned rows rather than an error. A generated query that fails to compile
     * fails in both plans alike, so it says nothing about whether the planner still selects the
     * operator.
     */
    public int getParallelJoinAxisCompletedRuns() {
        return parallelJoinAxisCompletedRuns;
    }

    /**
     * Queries on which the parallel join axis ran: a {@link QueryShape#EQUI_JOIN} query, with the
     * axis enabled and the parallel hash join available to the pivot.
     */
    public int getParallelJoinAxisRuns() {
        return parallelJoinAxisRuns;
    }

    public int getParallelJoinAxisReorientedRuns() {
        return parallelJoinAxisReorientedRuns;
    }

    /**
     * Queries on which the parallel join axis compared the operator against the ordinary plan: the
     * pivot compiled to the parallel hash join and the second run to the ordinary plan.
     */
    public int getParallelJoinAxisSelected() {
        return parallelJoinAxisSelected;
    }

    /**
     * The most joins that one parallel hash join stacked among the comparisons of the parallel join
     * axis.
     */
    public int getParallelJoinAxisMaxStages() {
        return parallelJoinAxisMaxStages;
    }

    /**
     * Comparisons of the parallel join axis whose pivot stacked two joins or more into one parallel
     * hash join: the star joins that the operator runs as stages.
     */
    public int getParallelJoinAxisStacked() {
        return parallelJoinAxisStacked;
    }

    /**
     * Comparisons of the parallel join axis whose pivot's parallel hash join may swap its first
     * join's inputs: an INNER join of two unfiltered table scans whose order no parent fixed.
     */
    public int getParallelJoinAxisSwapCandidates() {
        return parallelJoinAxisSwapCandidates;
    }

    /**
     * Comparisons of the parallel join axis whose pivot's execution swapped the first join's inputs,
     * hashing the left input and streaming the right one. Counts only the operators that the plan's
     * base factories reach, which leaves out an operator under an ordinary join.
     */
    public int getParallelJoinAxisSwapped() {
        return parallelJoinAxisSwapped;
    }

    public int getParallelJoinOverColumnTopKeys() {
        return parallelJoinOverColumnTopKeys;
    }

    public int getParallelJoinOverDroppedColumns() {
        return parallelJoinOverDroppedColumns;
    }

    public int getParallelJoinOverNonPartitioned() {
        return parallelJoinOverNonPartitioned;
    }

    public int getParallelJoinOverNonWal() {
        return parallelJoinOverNonWal;
    }

    public int getParallelJoinOverParquetColumnTops() {
        return parallelJoinOverParquetColumnTops;
    }

    /**
     * Executions of the parallel hash join whose probe had more frames than the tuple ring has
     * entries, more than one: frame f writes entry f % entries, so frames share entries.
     */
    public int getParallelJoinAliasedRuns() {
        return parallelJoinAliasedRuns;
    }

    /**
     * Executions of the parallel hash join whose rows were the query's own, over native probe
     * frames, that started at a window narrower than the one that the frames' rows give: only an
     * execution whose builds fan out, whose ring counts a task's tuples as the task's cap, starts
     * there. See {@link #isCapBoundFirstWindow}.
     */
    public int getParallelJoinCapBoundFirstWindowRuns() {
        return parallelJoinCapBoundFirstWindowRuns;
    }

    /**
     * Executions of the parallel hash join whose ring window ended narrower than it was when the
     * cursor returned its first row: the entries the cursor read grew past their share of the ring
     * budget.
     */
    public int getParallelJoinNarrowedWindowRuns() {
        return parallelJoinNarrowedWindowRuns;
    }

    /**
     * Executions of a parallel hash join whose rows were the query's own and whose cursor opened
     * under the rows that a client reads first, see {@link #firstReadRows(String)}.
     */
    public int getParallelJoinFirstReadRuns() {
        return parallelJoinFirstReadRuns;
    }

    /**
     * Executions of a query without a LIMIT whose joins EquiJoinClause put under an ASOF or LT join,
     * a UNION ALL or a WHERE that holds no column, see {@link EquiJoinClause#limitForm(String)},
     * whose parallel hash join that opened last took the rows that the client reads first: they
     * reached the join through the operator over it.
     */
    public int getParallelJoinFirstReadFormRuns() {
        return parallelJoinFirstReadFormRuns;
    }

    /**
     * Executions of a query of a LIMIT form, see {@link EquiJoinClause#limitForm(String)}, whose
     * positive LIMIT a parallel hash join took: the LIMIT reached the join from outside its own
     * query, or through an operator over it.
     */
    public int getParallelJoinLimitFormRuns() {
        return parallelJoinLimitFormRuns;
    }

    /**
     * Partial reads of the parallel hash join's cursor that {@link #checkParallelJoinPartialReads}
     * checked.
     */
    public int getParallelJoinPartialReadChecks() {
        return parallelJoinPartialReadChecks;
    }

    /**
     * Partial reads checked over an execution that joined some of its frames in continuations.
     */
    public int getParallelJoinPartialReadContinued() {
        return parallelJoinPartialReadContinued;
    }

    /**
     * Partial reads checked over an execution that joined some of its frames in continuations, whose
     * join compiled with a first task of fewer rows than the default, see {@link #firstTaskRows}: the
     * continuations of the first frame of an execution without a LIMIT among them.
     */
    public int getParallelJoinPartialReadHeadContinued() {
        return parallelJoinPartialReadHeadContinued;
    }

    /**
     * Partial reads checked over a parallel hash join that stacks two joins or more.
     */
    public int getParallelJoinPartialReadStacked() {
        return parallelJoinPartialReadStacked;
    }

    /**
     * Partial reads checked over an execution that swapped its first join's inputs.
     */
    public int getParallelJoinPartialReadSwapped() {
        return parallelJoinPartialReadSwapped;
    }

    /**
     * Factories of a parallel hash join whose second execution, see
     * {@link #checkParallelJoinReexecution}, closed its cursor with rows unread.
     */
    public int getParallelJoinReexecutionAbandoned() {
        return parallelJoinReexecutionAbandoned;
    }

    /**
     * Factories of a parallel hash join that {@link #checkParallelJoinReexecution} executed again
     * after the first pass's cursor closed.
     */
    public int getParallelJoinReexecutionChecks() {
        return parallelJoinReexecutionChecks;
    }

    /**
     * Queries whose parallel hash join's last execution ran the stages' hidden stepper copies, see
     * {@link #stepperWarmUpRows(String)}.
     */
    public int getParallelJoinStepperCopyRuns() {
        return parallelJoinStepperCopyRuns;
    }

    /**
     * Queries whose parallel hash join stacked two joins or more and ran the stages' hidden stepper
     * copies in the query's orientation, each stage its own.
     */
    public int getParallelJoinStepperCopyStackedRuns() {
        return parallelJoinStepperCopyStackedRuns;
    }

    /**
     * Queries whose parallel hash join swapped its first join's inputs and ran the hidden stepper
     * copies that its factory defined as it compiled, from the swapped first stage's own, each later
     * stage its own.
     */
    public int getParallelJoinStepperCopySwappedRuns() {
        return parallelJoinStepperCopySwappedRuns;
    }

    /**
     * Of {@link #getParallelJoinStepperCopySwappedRuns()}, the queries whose join stacked two joins or
     * more.
     */
    public int getParallelJoinStepperCopySwappedStackedRuns() {
        return parallelJoinStepperCopySwappedStackedRuns;
    }

    /**
     * Queries whose parallel hash join ran both the shared stepper template and the stages' hidden
     * copies in the first pass over its cursor: the factory defined the copies while the frames
     * after the one that completed the warm-up were still to be joined.
     */
    public int getParallelJoinStepperFirstPassSwitchRuns() {
        return parallelJoinStepperFirstPassSwitchRuns;
    }

    /**
     * Queries whose parallel hash join switched from the shared stepper template to the stages'
     * hidden copies, which its factory defined while it ran, after it compiled.
     */
    public int getParallelJoinStepperSwitchRuns() {
        return parallelJoinStepperSwitchRuns;
    }

    /**
     * Of {@link #getParallelJoinStepperSwitchRuns()}, the queries whose join swapped its first join's
     * inputs and ran the copies from the swapped first stage's own, each later stage its own.
     */
    public int getParallelJoinStepperSwitchSwappedRuns() {
        return parallelJoinStepperSwitchSwappedRuns;
    }

    /**
     * Reads that {@link #checkParallelJoinTimerRearm} paused past the query timeout.
     */
    public int getParallelJoinTimerRearmChecks() {
        return parallelJoinTimerRearmChecks;
    }

    /**
     * Of {@link #getParallelJoinTimerRearmChecks()}, the reads whose parallel hash join continued a
     * frame after the pause.
     */
    public int getParallelJoinTimerRearmContinued() {
        return parallelJoinTimerRearmContinued;
    }

    /**
     * Reads paused past the query timeout of a query as the slave of a CROSS JOIN, which reads it
     * again from the top for each master row.
     */
    public int getParallelJoinTimerRearmCrossJoinSlaves() {
        return parallelJoinTimerRearmCrossJoinSlaves;
    }

    /**
     * Of {@link #getParallelJoinTimerRearmChecks()}, the reads whose parallel hash join dispatched
     * probe frames after the pause.
     */
    public int getParallelJoinTimerRearmFrames() {
        return parallelJoinTimerRearmFrames;
    }

    /**
     * Of {@link #getParallelJoinTimerRearmChecks()}, the reads whose fused GROUP BY over a hash join
     * built its result after the pause, as a later UNION ALL branch does.
     */
    public int getParallelJoinTimerRearmFusedBuilds() {
        return parallelJoinTimerRearmFusedBuilds;
    }

    /**
     * Reads paused past the query timeout of a query as side A of an INTERSECT, which streams it
     * after it hashed side B.
     */
    public int getParallelJoinTimerRearmIntersectSides() {
        return parallelJoinTimerRearmIntersectSides;
    }

    /**
     * Of {@link #getParallelJoinTimerRearmChecks()}, the reads whose parallel hash join ran a round of
     * its builds after the pause, as a join that its parent reads first in a later Execute does.
     */
    public int getParallelJoinTimerRearmRounds() {
        return parallelJoinTimerRearmRounds;
    }

    /**
     * Executions of the parallel hash join whose ring window ended at one frame.
     */
    public int getParallelJoinSingleFrameWindowRuns() {
        return parallelJoinSingleFrameWindowRuns;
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
     * Comparisons of a bind form whose LIMIT and SELECT list share an untyped {@code $1}, with the
     * parallel hash join as the pivot runs it and disabled.
     */
    public int getUntypedLimitAxisRuns() {
        return untypedLimitAxisRuns;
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
     * can see it - only this check can. CANCEL needs an execution context that takes a circuit
     * breaker; {@link #chooseFaultType(Rnd)} never draws it, see {@link #runCancelFault}.
     */
    public boolean isFaultTypeAvailable(FaultType type) {
        if (type == FaultType.CANCEL) {
            return cancelContext != null;
        }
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
        setTupleLayout(query.sql());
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
            HashJoinTupleRing.setTupleLayoutForTesting(HashJoinTupleRing.TUPLE_LAYOUT_AUTO);
            // drop the arrays of a large result before the next query
            rowsA.clear();
            rowsB.clear();
            rowsC.clear();
            rowsD.clear();
            rowsE.clear();
            rowsF.clear();
            rowsG.clear();
            rowsH.clear();
            rowsI.clear();
            rowsSerial.clear();
            rowsTimerRearmWrapped.clear();
            rowsToTop.clear();
        }
    }

    /**
     * Runs the query under the {@link FaultType#CANCEL} fault, see {@link #runFault}, with a trigger
     * point drawn from a generator of its own, which the query's text seeds: the driver runs the
     * fault next to the fault that {@link #chooseFaultType(Rnd)} drew for the query, or to none, so
     * that it takes no draw from the run's generator, and every query of a seed stays what it was
     * before the fault existed.
     */
    public Result runCancelFault(GeneratedQuery query, boolean parallel) {
        final long hash = query.sql().hashCode();
        final Rnd rnd = new Rnd(hash * 0x9E3779B97F4A7C15L + 1, hash ^ 0xC2B2AE3D27D4EB4FL);
        // The generator's first draws follow its seeds closely.
        for (int i = 0; i < 4; i++) {
            rnd.nextLong();
        }
        return runFault(query, FaultType.CANCEL, rnd, parallel);
    }

    /**
     * Cancels an execution while other owners can run. Compare ordered rows and check the join
     * slots on this factory, which must also support a clean execution immediately afterward.
     */
    public Result runConcurrentCancelFault(GeneratedQuery query, int checksBeforeCancel) {
        assert query.deterministic() && cancelContext != null;
        final String sql = query.sql();
        final String failureLabel = "concurrent cancellation after " + checksBeforeCancel + " checks";
        boolean armed = false;
        setTupleLayout(sql);
        // The owner keeps the compiler while it holds the factory, as runOnce() does: findAll()
        // walks the plan, and a serial hash join prints the join context of its compile, which
        // points into the compiler's pools. Another owner that took the released compiler would
        // compile over that context.
        try (
                SqlCompiler compiler = engine.getSqlCompiler();
                RecordCursorFactory factory = engine.select(compiler, sql, executionContext)
        ) {
            final ObjList<AsyncHashJoinRecordCursorFactory> joins = ParallelHashJoinTestUtils.findAll(factory, executionContext);
            if (joins.size() == 0) {
                return Result.skipped("plan has no parallel hash join");
            }
            readFactoryRows(factory, rowsA);
            boolean stacked = false;
            boolean swapped = false;
            for (int i = 0, n = joins.size(); i < n; i++) {
                final AsyncHashJoinRecordCursorFactory join = joins.getQuick(i);
                stacked |= join.getSpec().getStageCount() > 1;
                swapped |= join.getAtom().isSwapped();
            }

            final CancelAfterChecksCircuitBreaker breaker = new CancelAfterChecksCircuitBreaker(engine, checksBeforeCancel);
            final SqlExecutionCircuitBreaker previousBreaker = executionContext.getCircuitBreaker();
            faultsArmedByType[FaultType.CANCEL.ordinal()]++;
            armed = true;
            boolean cancelled = false;
            try {
                cancelContext.with(breaker);
                readFactoryRows(factory, rowsB);
            } catch (CairoException e) {
                if (!breaker.isTripped() || !(e.isCancellation() || e.isInterruption())) {
                    return Result.failed(sql, new AssertionError(failureLabel, e));
                }
                cancelled = true;
            } finally {
                cancelContext.with(previousBreaker);
            }
            for (int i = 0, n = joins.size(); i < n; i++) {
                final AsyncHashJoinRecordCursorFactory join = joins.getQuick(i);
                if (join.getAtom().getPerWorkerLocks().getAcquiredSlotCount() != 0
                        || join.getBuildRoundAtom().getPerWorkerLocks().getAcquiredSlotCount() != 0) {
                    return Result.failed(sql, new AssertionError(failureLabel + " left a join slot acquired"));
                }
            }
            if (!cancelled && !RowSetDigest.rowsetEqualsInOrder(rowsA, rowsB)) {
                return Result.failed(sql, new AssertionError(failureLabel + " changed the ordered result"));
            }
            readFactoryRows(factory, rowsB);
            if (!RowSetDigest.rowsetEqualsInOrder(rowsA, rowsB)) {
                return Result.failed(sql, new AssertionError(failureLabel + " changed the ordered result on reuse"));
            }
            if (cancelled) {
                faultsFired++;
                faultsFiredByType[FaultType.CANCEL.ordinal()]++;
                if (stacked) {
                    parallelJoinCancelledStacked++;
                }
                if (swapped) {
                    parallelJoinCancelledSwapped++;
                }
            }
            return Result.ok();
        } catch (Exception e) {
            if (!armed && isAcceptedSkip(e)) {
                return Result.skipped(e.getMessage());
            }
            return Result.failed(sql, new AssertionError(failureLabel, e));
        } finally {
            HashJoinTupleRing.setTupleLayoutForTesting(HashJoinTupleRing.TUPLE_LAYOUT_AUTO);
            rowsA.clear();
            rowsB.clear();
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
     * A CANCEL fault cancels the query at one of the checks of its circuit breaker, on whichever
     * thread makes it. The query then throws the cancellation, which counts as the fault firing, or
     * returns its rows: a cancellation that comes after the query's last check, or that its last
     * rows outrun, leaves the result whole, so the rows must be those of the clean run that
     * follows. A cancelled query that returns some of its rows as if they were all is what the
     * fault is there to catch.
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
        assert isFaultTypeAvailable(type) : type;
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
        // The per-query memory limit of a QUERY_MEMORY_LIMIT fault: from 512 bytes to 4 MiB,
        // spread evenly over the powers of two, so that the limit lands on the first tracked
        // allocations of a query as often as on its later ones.
        long queryMemoryLimit = 0;
        CancelAfterChecksCircuitBreaker cancelBreaker = null;
        switch (type) {
            // One rnd draw, which picks the power of two and the checks past it.
            case CANCEL -> {
                final int draw = rnd.nextInt(Integer.MAX_VALUE);
                final int log2 = draw % FAULT_CANCEL_MAX_CHECKS_LOG2;
                cancelBreaker = new CancelAfterChecksCircuitBreaker(engine, (1L << log2) - 1 + (draw >>> 8) % (1 << log2));
            }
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
            case QUERY_MEMORY_LIMIT -> {
                queryMemoryLimit = (512L << rnd.nextInt(14)) + rnd.nextInt(512);
                queryMemoryLimitOverrides.setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, queryMemoryLimit);
            }
        }
        Outcome outcome;
        // Read the file-failure count and contamination before disarming:
        // clearFailures() resets them.
        int fileFiredAfter = fileFailBaseline;
        String contaminatingThread = null;
        try {
            outcome = switch (type) {
                case CANCEL -> runRawUnderBreaker(sql, rowsA, cancelBreaker);
                case MALLOC -> runRawMallocFault(sql, rowsA, mallocSlack);
                default -> runRaw(sql, rowsA);
            };
            if (failureFf != null) {
                fileFiredAfter = failureFf.failureGenerated();
                contaminatingThread = failureFf.contaminatingThreadName();
            }
        } finally {
            switch (type) {
                // The run took the breaker off the context as its cursor closed.
                case CANCEL -> {
                }
                case FILE -> failureFf.clearFailures();
                case MALLOC -> Unsafe.setRssMemLimit(savedRssLimit);
                case FUNCTION -> TestFaultFunctionFactory.disarm();
                case QUERY_MEMORY_LIMIT ->
                        queryMemoryLimitOverrides.setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, (String) null);
            }
        }
        boolean faultFired = switch (type) {
            // The breaker cancelled the query, which reported it. A cancellation that the breaker
            // never made does not count, and fails the query below.
            case CANCEL -> cancelBreaker.isTripped() && outcome.failure instanceof CairoException ce
                    && (ce.isCancellation() || ce.isInterruption());
            case FILE -> fileFiredAfter > fileFailBaseline;
            case MALLOC -> outcome.failure instanceof CairoException ce && ce.isOutOfMemory();
            case FUNCTION -> TestFaultFunctionFactory.faultsTriggered() > 0;
            // The query's tracked memory breached the limit.
            case QUERY_MEMORY_LIMIT -> outcome.failure instanceof CairoException ce && ce.isOutOfMemory()
                    && Chars.contains(ce.getFlyweightMessage(), "query memory limit exceeded");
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
        Outcome recovery = type == FaultType.CANCEL ? runRawUnderBreaker(sql, rowsB, null) : runRaw(sql, rowsB);
        if (recovery.failure != null && !isAcceptedSkip(recovery.failure)) {
            return Result.failed(sql, new AssertionError(
                    "query did not recover after " + type + " fault: "
                            + recovery.exceptionClass + ": " + recovery.exceptionMessage, recovery.failure));
        }
        // Oracle 1 for a cancellation: a query that returned a result under the breaker returned
        // every row, whether the breaker cancelled it too late or never.
        if (type == FaultType.CANCEL && outcome.failure == null && recovery.failure == null) {
            final Result whole = reconcilePair(sql, outcome, recovery, rowsA, rowsB, query.deterministic(),
                    cancelBreaker.isTripped()
                            ? "cancelled run returned a result that differs from the clean run's"
                            : "run under a breaker that never cancelled differs from the clean run",
                    "breaker", "clean  ");
            if (whole.isFailed()) {
                return whole;
            }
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
                || t instanceof ResultTooLargeException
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
     * Appends the record's row to {@code rows}, each FLOAT/DOUBLE cell as its value and each other
     * cell as {@link CursorPrinter#printColumn} prints it. Throws {@link ResultTooLargeException}
     * once the rows exceed {@link #MAX_MATERIALIZED_CHARS}. Every read that materializes a query's
     * rows appends them here.
     */
    private static void appendRow(Record record, RecordMetadata metadata, int columnCount, StringSink cell, RowSetDigest rows) {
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
        if (rows.getTotalChars() > MAX_MATERIALIZED_CHARS) {
            throw ResultTooLargeException.pastCharCap();
        }
    }

    /**
     * Iterates {@code cursor} to exhaustion into {@code rows} via {@link #appendRow}, and returns
     * the row count. Shared by the first pass and the {@link #checkToTop} re-iteration so both
     * materialize identically. Throws {@link ResultTooLargeException} on a row past
     * {@link #MAX_MATERIALIZED_ROWS} or on rows past {@link #MAX_MATERIALIZED_CHARS}.
     */
    private static int materialize(RecordCursor cursor, RecordMetadata metadata, int columnCount, RowSetDigest rows) {
        rows.of(buildFpColumnMask(metadata, columnCount));
        Record record = cursor.getRecord();
        final StringSink cell = new StringSink();
        int rowsRead = 0;
        while (cursor.hasNext()) {
            if (rowsRead == MAX_MATERIALIZED_ROWS) {
                throw ResultTooLargeException.pastRowCap();
            }
            appendRow(record, metadata, columnCount, cell, rows);
            rowsRead++;
        }
        return rowsRead;
    }

    /**
     * The serial light hash joins of the query that hashed their slave first and their master instead
     * in their last execution, see {@link HashJoinLightRecordCursorFactory#isMasterHashedInstead()}.
     */
    private int masterHashedInsteadJoins(RecordCursorFactory factory) {
        final ObjList<HashJoinLightRecordCursorFactory> joins = ParallelHashJoinTestUtils.findAll(factory, executionContext, HashJoinLightRecordCursorFactory.class);
        int count = 0;
        for (int i = 0, n = joins.size(); i < n; i++) {
            if (joins.getQuick(i).isMasterHashedInstead()) {
                count++;
            }
        }
        return count;
    }

    /**
     * {@link #materialize} for a plan whose base factories reach a parallel hash join: also counts
     * how the execution used the operator's tuple ring, while the cursor still holds it.
     */
    private int materializeParallelJoin(RecordCursor cursor, RecordMetadata metadata, int columnCount, RowSetDigest rows,
                                        AsyncHashJoinRecordCursorFactory join) {
        rows.of(buildFpColumnMask(metadata, columnCount));
        final HashJoinTupleRing ring = join.getAtom().getRing();
        Record record = cursor.getRecord();
        final StringSink cell = new StringSink();
        int rowsRead = 0;
        int firstWindow = 0;
        while (cursor.hasNext()) {
            if (rowsRead == 0) {
                firstWindow = ring.getDispatchLimit();
            } else if (rowsRead == MAX_MATERIALIZED_ROWS) {
                throw ResultTooLargeException.pastRowCap();
            }
            appendRow(record, metadata, columnCount, cell, rows);
            rowsRead++;
        }
        // The tasks and chunks of the first pass ran both steppers once the factory defined its copies
        // within the pass.
        if (stepperRuns(join.getAtom(), false) > 0 && stepperRuns(join.getAtom(), true) > 0) {
            parallelJoinStepperFirstPassSwitchRuns++;
        }
        // An operator under a parent that closed it, or one whose INNER join met an empty build,
        // holds no ring.
        final int entryCount = ring.getEntryCount();
        if (entryCount > 0) {
            if (!ring.isNarrow()) {
                parallelJoinWideRuns++;
                if (join.getSpec().getStageCount() > 1) {
                    parallelJoinWideStackedRuns++;
                }
                if (join.getAtom().isSwapped()) {
                    parallelJoinWideSwappedRuns++;
                }
            }
            final int window = ring.getDispatchLimit();
            if (entryCount > 1 && join.getProbeFrameCount() > entryCount) {
                parallelJoinAliasedRuns++;
            }
            if (window == 1) {
                parallelJoinSingleFrameWindowRuns++;
            }
            if (rowsRead > 0 && window < firstWindow) {
                parallelJoinNarrowedWindowRuns++;
            }
            if (rowsRead > 0 && isCapBoundFirstWindow(join, ring, firstWindow)) {
                parallelJoinCapBoundFirstWindowRuns++;
            }
        }
        return rowsRead;
    }

    /**
     * True when an execution of a join whose rows are the query's own, which the query read to the
     * end, so that its tasks read every probe frame, read native probe frames alone and returned its
     * first row at a window narrower than the one that the frames' rows give,
     * {@code max(1, min(entries, ring budget / (max frame rows * tuple stride * 8)))}. At the first
     * row the window is the one that the ring started at, or one that the frames collected before
     * it, which held no row to return, set from their entries, no larger than their rows, so no
     * narrower. Only an execution whose builds fan out starts narrower: its ring counts a task's
     * tuples as the task's cap, {@code max(frame rows, cairo.sql.parallel.hash.join.task.output.max.rows)}.
     * A native frame holds the context's page frame rows at most, and fewer than its page frame
     * minimum more when it takes in a short last frame; a Parquet frame, a row group, may hold more.
     */
    private boolean isCapBoundFirstWindow(AsyncHashJoinRecordCursorFactory join, HashJoinTupleRing ring, int firstWindow) {
        if (!join.isClientRowSource() || join.getAtom().getParquetProbeFrameCount() > 0) {
            return false;
        }
        final long maxFrameRows = executionContext.getPageFrameMaxRows() + Math.max(0, executionContext.getPageFrameMinRows() - 1);
        final long ringMaxSize = engine.getConfiguration().getSqlParallelHashJoinTupleRingMaxSize();
        final long queryMemoryLimit = engine.getConfiguration().getQueryMemoryLimitBytes();
        final long ringBudget = queryMemoryLimit > 0 ? Math.min(ringMaxSize, queryMemoryLimit / 4) : ringMaxSize;
        final long frameRowsWindow = Math.max(1, Math.min(ring.getEntryCount(), ringBudget / (maxFrameRows * ring.getTupleBytes())));
        return firstWindow < frameRowsWindow;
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

    /**
     * Detects whether a rendered plan uses the parallel hash join. The substring matches both type
     * names the operator prints, {@code Async Hash Join} and, for a compiled probe filter,
     * {@code Async JIT Hash Join}, each followed by its worker count, which the fused hash join
     * GROUP BY's {@code Async Hash Join Group By} is not.
     */
    static boolean isParallelHashJoinPlan(CharSequence plan) {
        return Chars.indexOf(plan, 0, plan.length(), "Hash Join workers:") >= 0;
    }

    /**
     * True for a plan with a parallel hash join or a fused GROUP BY over a hash join and no other
     * parallel operator: every operator that names its workers is one of the two, whose tasks follow
     * the breaker's re-arms, see {@link #checkParallelJoinTimerRearm}. The plan sink keeps its lines
     * in one text, so the check reads what precedes each worker count.
     */
    static boolean isTimerRearmPlan(CharSequence plan) {
        final String text = plan.toString();
        final String workers = " workers: ";
        boolean hasOperator = false;
        for (int i = text.indexOf(workers); i > -1; i = text.indexOf(workers, i + 1)) {
            if (!text.startsWith("Hash Join", i - "Hash Join".length()) && !text.startsWith("Hash Join Group By", i - "Hash Join Group By".length())) {
                return false;
            }
            hasOperator = true;
        }
        return hasOperator;
    }

    /**
     * The most joins that a parallel hash join of a rendered plan stacks, from the {@code stages}
     * attribute that only that operator prints, or 0 when the plan runs none.
     */
    static int parallelHashJoinStages(CharSequence plan) {
        final String attribute = "stages: ";
        final int n = plan.length();
        int stages = 0;
        for (int i = Chars.indexOf(plan, 0, n, attribute); i >= 0; i = Chars.indexOf(plan, i + 1, n, attribute)) {
            int count = 0;
            for (int j = i + attribute.length(); j < n && Character.isDigit(plan.charAt(j)); j++) {
                count = count * 10 + plan.charAt(j) - '0';
            }
            stages = Math.max(stages, count);
        }
        return stages;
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

    // True for the forms of EquiJoinClause that put the joins under an operator other than
    // projections: an ASOF or LT join, a UNION ALL or a WHERE that holds no column.
    private static boolean isFirstReadForm(int form) {
        return form == EquiJoinClause.LIMIT_FORM_AS_OF
                || form == EquiJoinClause.LIMIT_FORM_LT
                || form == EquiJoinClause.LIMIT_FORM_UNION_ALL
                || form == EquiJoinClause.LIMIT_FORM_RUNTIME_CONSTANT_FILTER;
    }

    /**
     * The rows that a protocol's client reads first, under which {@link #runOnce} opens the cursor of
     * half of the queries: one row, a few, or up to a page of 2,000, drawn from the query's text, so
     * that a replay draws them again without a draw from the fuzzer's generator. Long.MAX_VALUE for
     * the other half.
     */
    private static long firstReadRows(String sql) {
        final int hash = sql.hashCode() & 0x7fff_ffff;
        return switch (hash % 6) {
            case 0 -> 1;
            case 1 -> 1 + (hash >>> 3) % 16;
            case 2 -> 1 + (hash >>> 3) % 2_000;
            default -> Long.MAX_VALUE;
        };
    }

    // True when the tasks of the join's last execution, once they ran the stepper copies, started from
    // the first stage's copy of the execution's orientation, the swapped first stage's own in a
    // swapped execution, and handed their matches on to each later stage's own copy. Steppers wired
    // otherwise may write the same rows, which a comparison of rows does not tell apart.
    private static boolean isOwnCopyChain(AsyncHashJoinRecordCursorFactory join) {
        final AsyncHashJoinAtom atom = join.getAtom();
        final Class<?> first = atom.getCopyChainClass(0);
        final boolean isFirstOwn = atom.isSwapped() ? first != join.getStepperClass(0) : first == join.getStepperClass(0);
        if (first == null || !isFirstOwn) {
            return false;
        }
        for (int k = 1, n = join.getSpec().getStageCount(); k < n; k++) {
            if (atom.getCopyChainClass(k) != join.getStepperClass(k)) {
                return false;
            }
        }
        return true;
    }

    // The frames and chunks of the join's last execution that ran the shared stepper template, or,
    // isCopy, the stages' hidden copies, every kind together.
    private static long stepperRuns(AsyncHashJoinAtom atom, boolean isCopy) {
        return atom.getStepperRunCount(AsyncHashJoinAtom.STEPPER_RUN_TASK, isCopy)
                + atom.getStepperRunCount(AsyncHashJoinAtom.STEPPER_RUN_COUNT_TASK, isCopy)
                + atom.getStepperRunCount(AsyncHashJoinAtom.STEPPER_RUN_CONTINUATION, isCopy)
                + atom.getStepperRunCount(AsyncHashJoinAtom.STEPPER_RUN_COUNTED_REST, isCopy);
    }

    /**
     * The probe rows after which the parallel hash joins that {@link #runOnce} compiles switch from
     * the shared stepper template to their stages' hidden copies, which they define then: none, so
     * that they define the copies as they compile, a few rows, so that the first execution defines
     * them once it collects its first frame, or the server default, which no fuzz query reaches. Drawn from the
     * query's text, as {@link #firstReadRows(String)} draws its rows.
     */
    /**
     * The rows that the first probe frame's task of an execution without a LIMIT joins, in the
     * parallel hash joins that {@link #runOnce} compiles: the server default, which no fuzz table's
     * frame reaches, or one to eight rows, which most of their first frames pass, so that the
     * consumer continues the first frame, and the window ramps up, past the frame's head. Drawn from
     * the query's text, as {@link #stepperWarmUpRows(String)} draws its rows.
     */
    private static long firstTaskRows(String sql) {
        final int hash = sql.hashCode() & 0x7fff_ffff;
        return switch ((hash >>> 13) % 3) {
            case 0 -> AsyncHashJoinRecordCursorFactory.FIRST_TASK_ROWS;
            case 1 -> 1;
            default -> 2 + (hash >>> 15) % 7;
        };
    }

    private static void setTupleLayout(String sql) {
        // The ring picks its layout on first read. In the concurrent run, another owner can
        // change this process-wide hook in the meantime. Both layouts must work for every query.
        HashJoinTupleRing.setTupleLayoutForTesting((sql.hashCode() & 1) == 0
                ? HashJoinTupleRing.TUPLE_LAYOUT_WIDE
                : HashJoinTupleRing.TUPLE_LAYOUT_AUTO);
    }

    private static long stepperWarmUpRows(String sql) {
        final int hash = sql.hashCode() & 0x7fff_ffff;
        return switch ((hash >>> 7) % 3) {
            case 0 -> 0;
            case 1 -> 1 + (hash >>> 9) % 4;
            default -> AsyncHashJoinAtom.STEPPER_WARM_UP_ROWS;
        };
    }

    /**
     * Executes the factory of a query that runs a parallel hash join twice more, once the first
     * pass's cursor closed, as a query cache hands one compiled query to request after request:
     * every other check reads the cursor of the factory's first execution. The first of the two
     * reads as many rows as the SQL text picks, so that a replayed seed reads as many, and closes
     * its cursor, with rows unread and, for a join that streams them, frames in flight. The second
     * opens under other first rows of a client than the first pass opened under, so that the two
     * cut their first windows differently, and reads every row: the first pass's rows, in its
     * order, or as many of them when the query is not deterministic. An execution takes its
     * builds, its orientation, its frames, its window and its SYMBOL key translation from what
     * it finds, and must take none of them from the execution before it. A violation is a real
     * bug and throws {@link CursorCheckException}; a per-row runtime error that the first pass did
     * not raise is tolerated, as the other cursor checks tolerate it.
     */
    private void checkParallelJoinReexecution(String sql, RecordCursorFactory factory, RowSetDigest firstPass, int firstRowsRead,
                                              boolean deterministic, long firstReadRows, boolean isLimitOverAsyncWindowJoin) {
        final RecordMetadata metadata = factory.getMetadata();
        final int columnCount = metadata.getColumnCount();
        final long hash = sql.hashCode() & 0x7fff_ffffL;
        final int abandonedAfter = (int) ((hash * 17 + 5) % (firstRowsRead + 1));
        final int secondRowsRead;
        try {
            executionContext.setFirstReadRows(firstReadRows);
            final RecordCursor abandoned;
            try {
                abandoned = factory.getCursor(executionContext);
            } finally {
                executionContext.setFirstReadRows(Long.MAX_VALUE);
            }
            try (RecordCursor cursor = abandoned) {
                for (int i = 0; i < abandonedAfter; i++) {
                    if (!cursor.hasNext()) {
                        throw new CursorCheckException(cursorFailureMessage(
                                "hasNext() returned false at row " + i + " of a second execution read up to row " + abandonedAfter,
                                sql, firstPass, firstRowsRead, null, -1), null);
                    }
                }
            }
            executionContext.setFirstReadRows(firstReadRows == Long.MAX_VALUE ? 1 + hash % 7 : Long.MAX_VALUE);
            final RecordCursor reread;
            try {
                reread = factory.getCursor(executionContext);
            } finally {
                executionContext.setFirstReadRows(Long.MAX_VALUE);
            }
            rowsToTop.clear();
            try (RecordCursor cursor = reread) {
                secondRowsRead = materialize(cursor, metadata, columnCount, rowsToTop);
            }
        } catch (CursorCheckException e) {
            throw e;
        } catch (Exception e) {
            if (isPerRowRuntimeError(e, isLimitOverAsyncWindowJoin)) {
                throw new CursorCheckException("an execution after the first surfaced " + e.getClass().getSimpleName()
                        + " absent on the first pass (parallel-filter LIMIT non-determinism)", e, true);
            }
            throw new CursorCheckException("an execution after the first threw after a clean first pass:\n  sql: " + sql, e);
        }
        try {
            if (deterministic ? !RowSetDigest.rowsetEqualsInOrder(firstPass, rowsToTop) : secondRowsRead != firstRowsRead) {
                throw new CursorCheckException(cursorFailureMessage(
                        "an execution after one that read " + abandonedAfter + " rows differs from the first pass, in order",
                        sql, firstPass, firstRowsRead, rowsToTop, secondRowsRead), null);
            }
        } finally {
            rowsToTop.clear();
        }
        parallelJoinReexecutionChecks++;
        if (abandonedAfter < firstRowsRead) {
            parallelJoinReexecutionAbandoned++;
        }
    }

    /**
     * Reads a parallel hash join's cursor, which the first pass exhausted, part of the way, in three
     * pairs of positions that the SQL text picks, so that a replayed seed reads the same ones:
     * {@code calculateSize()} after k rows must count the rows the first pass read after them and
     * leave {@link RecordCursor#hasNext()} false, the way HTTP's {@code count=true} counts after a
     * page, and a {@code toTop()} taken j rows in must read the first pass again, in order. The
     * operator's order is deterministic, so the rows must come back in the first pass's order, unless
     * the query is not deterministic, whose row count alone must match. The count meets the rest of
     * a held frame, a consumer's pending chains, a continuation that it counts rather than joins and
     * tasks that the cursor dispatched before the count began. A violation is a real bug and throws
     * {@link CursorCheckException}; a per-row runtime error that the first pass did not raise is
     * tolerated, as the other cursor checks tolerate it. Leaves the cursor exhausted.
     */
    private void checkParallelJoinPartialReads(String sql, RecordCursor cursor, RecordMetadata metadata, int columnCount,
                                               RowSetDigest firstPass, int firstRowsRead, boolean deterministic,
                                               AsyncHashJoinRecordCursorFactory join, boolean isLimitOverAsyncWindowJoin) {
        final boolean isStacked = join.getSpec().getStageCount() > 1;
        final boolean isSwapped = join.getAtom().isSwapped();
        final boolean isContinued = join.getAtom().getContinuationCount() > 0;
        final long hash = sql.hashCode() & 0x7fff_ffffL;
        for (int salt = 0; salt < 3; salt++) {
            final int k = (int) ((hash * (salt * 2L + 1) + salt) % (firstRowsRead + 1));
            final RecordCursor.Counter counter = new RecordCursor.Counter();
            try {
                cursor.toTop();
                for (int i = 0; i < k; i++) {
                    if (!cursor.hasNext()) {
                        throw new CursorCheckException(cursorFailureMessage(
                                "hasNext() returned false at row " + i + " of a re-read up to row " + k,
                                sql, firstPass, firstRowsRead, null, -1), null);
                    }
                }
                cursor.calculateSize(executionContext.getCircuitBreaker(), counter);
            } catch (CursorCheckException e) {
                throw e;
            } catch (Exception e) {
                if (isPerRowRuntimeError(e, isLimitOverAsyncWindowJoin)) {
                    throw new CursorCheckException("calculateSize() after " + k + " rows surfaced " + e.getClass().getSimpleName()
                            + " absent on the first pass (parallel-filter LIMIT non-determinism)", e, true);
                }
                throw new CursorCheckException("calculateSize() after " + k + " rows threw after a clean first pass:\n  sql: " + sql, e);
            }
            if (k + counter.get() != firstRowsRead) {
                throw new CursorCheckException(cursorFailureMessage(
                        "calculateSize() after " + k + " rows counted " + counter.get() + " but the cursor materialized "
                                + firstRowsRead + " rows", sql, firstPass, firstRowsRead, null, -1), null);
            }
            if (cursor.hasNext()) {
                throw new CursorCheckException(cursorFailureMessage(
                        "hasNext() returned true after calculateSize() past row " + k,
                        sql, firstPass, firstRowsRead, null, -1), null);
            }
            final int j = (int) ((hash * 31 + salt * 7L) % (firstRowsRead + 1));
            rowsToTop.clear();
            final int secondRowsRead;
            try {
                cursor.toTop();
                for (int i = 0; i < j && cursor.hasNext(); i++) {
                    cursor.getRecord();
                }
                cursor.toTop();
                secondRowsRead = materialize(cursor, metadata, columnCount, rowsToTop);
            } catch (Exception e) {
                if (isPerRowRuntimeError(e, isLimitOverAsyncWindowJoin)) {
                    throw new CursorCheckException("re-read after toTop() at row " + j + " surfaced " + e.getClass().getSimpleName()
                            + " absent on the first pass (parallel-filter LIMIT non-determinism)", e, true);
                }
                throw new CursorCheckException("re-read after toTop() at row " + j + " threw after a clean first pass:\n  sql: " + sql, e);
            }
            try {
                if (deterministic ? !RowSetDigest.rowsetEqualsInOrder(firstPass, rowsToTop) : secondRowsRead != firstRowsRead) {
                    throw new CursorCheckException(cursorFailureMessage(
                            "re-read after toTop() at row " + j + " differs from the first pass, in order",
                            sql, firstPass, firstRowsRead, rowsToTop, secondRowsRead), null);
                }
            } finally {
                rowsToTop.clear();
            }
        }
        parallelJoinPartialReadChecks++;
        if (isStacked) {
            parallelJoinPartialReadStacked++;
        }
        if (isSwapped) {
            parallelJoinPartialReadSwapped++;
        }
        if (isContinued) {
            parallelJoinPartialReadContinued++;
            if (firstTaskRows(sql) < AsyncHashJoinRecordCursorFactory.FIRST_TASK_ROWS) {
                parallelJoinPartialReadHeadContinued++;
            }
        }
    }

    /**
     * Runs the query once more as a PostgreSQL portal whose client pauses past the query timeout
     * between two batches, see {@link #enableTimerRearmPass}: the cursor opens under the pass's
     * breaker, armed as the first Execute arms it, and returns k rows, which the SQL text picks, from
     * none to every row. Then the tasks in flight end, the breaker's clock moves by twice the timeout
     * and the breaker re-arms, as the next Execute does, and the cursor returns the rest. The parallel
     * hash join and the fused GROUP BY over a hash join measure their tasks' timeout from the latest
     * arm, as the serial operators do, so the read returns the first pass's rows, in order, or as many
     * of them when the query is not deterministic. A fused GROUP BY returns its groups in an order, and
     * its floating-point sums with rounding, that may differ between executions, so the read of a
     * plan with one returns the first pass's rows as a multiset, the floating-point columns within
     * their tolerance. One in four deterministic queries without a fused GROUP BY also runs as the
     * slave of a CROSS JOIN, which reads it again from the top for each master row, and one in four as
     * side A of an INTERSECT, which streams it once it hashed side B: each read with the pause
     * returns the rows of the same read without it, which runs first. A plan with another parallel
     * operator never gets here, see {@link #isTimerRearmPlan}: its tasks measure the timeout from
     * when its cursor opened, and a pause while it still dispatches times it out, at the PR's base
     * too. The clock goes back once a read closes, so that the frame sequences, which take their open
     * time from the Cairo clock, and the breaker agree again. A violation is a real bug and throws
     * {@link CursorCheckException}; a per-row runtime error that the first pass did not raise is
     * tolerated, as the other cursor checks tolerate it.
     */
    private void checkParallelJoinTimerRearm(
            String sql,
            RecordCursorFactory factory,
            RowSetDigest firstPass,
            int firstRowsRead,
            boolean deterministic,
            boolean hasFusedHashJoin,
            boolean[] fpColumnMask,
            boolean isLimitOverAsyncWindowJoin
    ) {
        final long hash = sql.hashCode() & 0x7fff_ffffL;
        final int pauseAfter = (int) ((hash * 13 + 3) % (firstRowsRead + 1));
        rowsToTop.clear();
        try {
            final int rowsRead = readWithTimerRearm(sql, factory, pauseAfter, rowsToTop, true, isLimitOverAsyncWindowJoin);
            final boolean isSame;
            if (!deterministic) {
                isSame = rowsRead == firstRowsRead;
            } else if (hasFusedHashJoin) {
                isSame = RowSetDigest.rowsetEqualsWithFpTolerance(firstPass, rowsToTop, fpColumnMask);
            } else {
                isSame = RowSetDigest.rowsetEqualsInOrder(firstPass, rowsToTop);
            }
            if (!isSame) {
                throw new CursorCheckException(cursorFailureMessage(
                        "a read paused past the query timeout after row " + pauseAfter + " differs from the first pass"
                                + (hasFusedHashJoin ? ", as a multiset" : ", in order"),
                        sql, firstPass, firstRowsRead, rowsToTop, rowsRead), null);
            }
        } finally {
            rowsToTop.clear();
        }
        parallelJoinTimerRearmChecks++;
        if (deterministic && !hasFusedHashJoin && hash % 4 == 0) {
            if (checkWrappedTimerRearm(sql, "SELECT * FROM long_sequence(2) CROSS JOIN (" + sql + ')', pauseAfter)) {
                parallelJoinTimerRearmCrossJoinSlaves++;
            }
        } else if (deterministic && !hasFusedHashJoin && hash % 4 == 1) {
            if (checkWrappedTimerRearm(sql, "SELECT * FROM (" + sql + ") INTERSECT SELECT * FROM (" + sql + ')', pauseAfter)) {
                parallelJoinTimerRearmIntersectSides++;
            }
        }
    }

    // Reads the query that wraps the generated one without a pause, then with one after the given
    // row, and compares the two reads, in order. Returns false, and reads nothing, when the wrapped
    // query does not compile, or when its plan has a parallel operator that does not follow the
    // breaker's re-arms; and when its read without a pause fails, which the comparisons of the
    // generated query cover.
    private boolean checkWrappedTimerRearm(String sql, String wrapped, int pauseAfter) {
        try (RecordCursorFactory factory = engine.select(wrapped, executionContext)) {
            planSink.of(factory, executionContext);
            if (!isTimerRearmPlan(planSink.getSink())) {
                return false;
            }
            rowsTimerRearmWrapped.clear();
            final int expectedRows;
            try (RecordCursor cursor = factory.getCursor(executionContext)) {
                final RecordMetadata metadata = factory.getMetadata();
                expectedRows = materialize(cursor, metadata, metadata.getColumnCount(), rowsTimerRearmWrapped);
            } catch (Exception e) {
                return false;
            }
            rowsToTop.clear();
            final int rowsRead = readWithTimerRearm(wrapped, factory, pauseAfter, rowsToTop, false, factoryHasLimitOverAsyncWindowJoin(factory));
            if (!RowSetDigest.rowsetEqualsInOrder(rowsTimerRearmWrapped, rowsToTop)) {
                throw new CursorCheckException(cursorFailureMessage(
                        "a read paused past the query timeout after row " + pauseAfter + " differs from the same read without the pause, in order: " + wrapped,
                        sql, rowsTimerRearmWrapped, expectedRows, rowsToTop, rowsRead), null);
            }
            return true;
        } catch (SqlException e) {
            return false;
        } finally {
            rowsTimerRearmWrapped.clear();
            rowsToTop.clear();
        }
    }

    // Reads every row of the factory's cursor under the pass's breaker, with the client's pause after
    // the given row, none being before the first. Counts what the paused execution ran after the pause
    // when asked. Leaves the clock and the context's breaker as they were.
    private int readWithTimerRearm(String sql, RecordCursorFactory factory, int pauseAfter, RowSetDigest rows, boolean isCounted, boolean isLimitOverAsyncWindowJoin) {
        final ObjList<AsyncHashJoinRecordCursorFactory> joins = isCounted
                ? ParallelHashJoinTestUtils.findAll(factory, executionContext)
                : new ObjList<>();
        final ObjList<AsyncHashJoinGroupByRecordCursorFactory> fusedFactories = new ObjList<>();
        if (isCounted) {
            for (RecordCursorFactory current = factory; current != null; current = current.getBaseFactory()) {
                if (current instanceof AsyncHashJoinGroupByRecordCursorFactory fused) {
                    fusedFactories.add(fused);
                }
            }
            final ObjList<AsyncHashJoinGroupByRecordCursorFactory> nested = ParallelHashJoinTestUtils.findAll(factory, executionContext, AsyncHashJoinGroupByRecordCursorFactory.class);
            for (int i = 0, n = nested.size(); i < n; i++) {
                if (fusedFactories.indexOf(nested.getQuick(i)) < 0) {
                    fusedFactories.add(nested.getQuick(i));
                }
            }
        }
        final SqlExecutionCircuitBreaker contextBreaker = executionContext.getCircuitBreaker();
        final RecordMetadata metadata = factory.getMetadata();
        final int columnCount = metadata.getColumnCount();
        rows.of(buildFpColumnMask(metadata, columnCount));
        final long[] beforePause = new long[3];
        boolean isFusedBuiltBeforePause = true;
        int rowsRead = 0;
        timerRearmBreaker.resetTimer();
        cancelContext.with(timerRearmBreaker);
        try (RecordCursor cursor = factory.getCursor(executionContext)) {
            final Record record = cursor.getRecord();
            final StringSink cell = new StringSink();
            boolean isPaused = false;
            while (true) {
                if (rowsRead == pauseAfter && !isPaused) {
                    isPaused = true;
                    countTimerRearmWork(joins, beforePause);
                    isFusedBuiltBeforePause = isEveryFusedBuilt(fusedFactories);
                    // The client's pause: once no task of the read runs, the clock moves past the
                    // timeout, and the next Execute re-arms the breaker.
                    executionContext.awaitPageFrameSequences();
                    timerRearmClockOffset.addAndGet(2 * timerRearmBreaker.getTimeout());
                    timerRearmBreaker.resetTimer();
                }
                if (!cursor.hasNext()) {
                    break;
                }
                if (rowsRead == MAX_MATERIALIZED_ROWS) {
                    throw ResultTooLargeException.pastRowCap();
                }
                appendRow(record, metadata, columnCount, cell, rows);
                rowsRead++;
            }
            if (isCounted && isPaused) {
                final long[] afterPause = new long[3];
                countTimerRearmWork(joins, afterPause);
                if (afterPause[0] > beforePause[0]) {
                    parallelJoinTimerRearmFrames++;
                }
                if (afterPause[1] > beforePause[1]) {
                    parallelJoinTimerRearmContinued++;
                }
                if (afterPause[2] > beforePause[2]) {
                    parallelJoinTimerRearmRounds++;
                }
                if (!isFusedBuiltBeforePause && fusedFactories.size() > 0 && isEveryFusedBuilt(fusedFactories)) {
                    parallelJoinTimerRearmFusedBuilds++;
                }
            }
        } catch (CursorCheckException e) {
            throw e;
        } catch (Exception e) {
            if (isPerRowRuntimeError(e, isLimitOverAsyncWindowJoin)) {
                throw new CursorCheckException("a read paused past the query timeout after row " + pauseAfter + " surfaced " + e.getClass().getSimpleName()
                        + " absent on the first pass (parallel-filter LIMIT non-determinism)", e, true);
            }
            throw new CursorCheckException("a read paused past the query timeout after row " + pauseAfter + " threw after a clean first pass:\n  sql: " + sql, e);
        } finally {
            timerRearmClockOffset.set(0);
            cancelContext.with(contextBreaker);
        }
        return rowsRead;
    }

    // What the open executions of the joins ran so far: probe frames dispatched, frames continued,
    // and rounds of their builds, concurrent ones included, in that order.
    private static void countTimerRearmWork(ObjList<AsyncHashJoinRecordCursorFactory> joins, long[] counts) {
        for (int i = 0, n = joins.size(); i < n; i++) {
            final AsyncHashJoinRecordCursorFactory join = joins.getQuick(i);
            counts[0] += join.getDispatchedFrameCount();
            counts[1] += join.getAtom().getContinuationCount();
            counts[2] += join.getBuildRoundAtom().getConcurrentBuildRoundCount();
            for (int k = 0, m = join.getSpec().getStageCount(); k < m; k++) {
                counts[2] += join.getAtom().getStage(k).getRoundCount();
            }
        }
    }

    private static boolean isEveryFusedBuilt(ObjList<AsyncHashJoinGroupByRecordCursorFactory> fusedFactories) {
        for (int i = 0, n = fusedFactories.size(); i < n; i++) {
            if (fusedFactories.getQuick(i).getAtom().getFrozenBuild() == null) {
                return false;
            }
        }
        return true;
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
                + rowsE.getRowCount() + rowsF.getRowCount() + rowsG.getRowCount() + rowsH.getRowCount()
                + rowsI.getRowCount() + rowsSerial.getRowCount() + rowsTimerRearmWrapped.getRowCount()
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
     * {@code rowsE}: the second run of the fused axis. The run disables the parallel hash join as
     * well, so that the GROUP BY runs over the ordinary hash join: the fused plan shares its build
     * with the parallel hash join, which would otherwise answer for the ordinary plan here, and a
     * pivot that the fused planner refuses runs the GROUP BY over the parallel hash join, which the
     * axis then compares with the ordinary plan.
     */
    private Outcome runFusedOff(GeneratedQuery query) {
        executionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
        executionContext.setParallelHashJoinGroupByEnabled(false);
        final boolean isParallelHashJoinEnabled = executionContext.isParallelHashJoinEnabled();
        executionContext.setParallelHashJoinEnabled(false);
        try {
            return runOnce(query.sql(), rowsE, primaryHasAnyParquet, query.deterministic());
        } finally {
            executionContext.setParallelHashJoinGroupByEnabled(true);
            executionContext.setParallelHashJoinEnabled(isParallelHashJoinEnabled);
        }
    }

    // Counts the storage shapes of the primary tables that a query, which the parallel hash join ran,
    // reads, each once per query.
    private void countStorageShapes(String sql) {
        boolean hasColumnTopKey = false;
        boolean hasDroppedColumn = false;
        boolean hasNonPartitioned = false;
        boolean hasNonWal = false;
        boolean hasParquetColumnTops = false;
        for (int i = 0, n = storageTables.size(); i < n; i++) {
            if (!storagePatterns[i].matcher(sql).find()) {
                continue;
            }
            final FuzzTable t = storageTables.getQuick(i);
            final FuzzStorage storage = t.getStorage();
            hasColumnTopKey |= lateJoinKeyPatterns[i] != null && lateJoinKeyPatterns[i].matcher(sql).find();
            hasDroppedColumn |= storage.hasDroppedColumn();
            hasNonPartitioned |= !storage.isPartitioned();
            hasNonWal |= !storage.isWal();
            hasParquetColumnTops |= storage.hasColumnTops() && t.getParquetMode() != ParquetMode.NONE;
        }
        parallelJoinOverColumnTopKeys += hasColumnTopKey ? 1 : 0;
        parallelJoinOverDroppedColumns += hasDroppedColumn ? 1 : 0;
        parallelJoinOverNonPartitioned += hasNonPartitioned ? 1 : 0;
        parallelJoinOverNonWal += hasNonWal ? 1 : 0;
        parallelJoinOverParquetColumnTops += hasParquetColumnTops ? 1 : 0;
    }

    /**
     * The parallel join axis applies to the row-producing equi-join shape only, and only when the
     * parallel hash join is available to the pivot. The serial control arm disables it, so both
     * runs would compile to the same ordinary plan there, and the axis skips it.
     */
    private boolean isParallelJoinAxisApplicable(GeneratedQuery query) {
        return diffParallelJoin
                && query.shape() == QueryShape.EQUI_JOIN
                && executionContext.isParallelHashJoinEnabled();
    }

    /**
     * True when a serial light hash join of {@code ordinary}, a run with the parallel hash join
     * disabled, hashed its slave first and its master instead, where {@code parallel}, the run with
     * it enabled, ran the join in the operator, which keeps hashing the slave. The serial join then
     * returns the joined rows in the slave's order, and the operator in the master's: the plan
     * promises neither order, and the rows that a LIMIT keeps may differ.
     */
    private static boolean isReoriented(Outcome parallel, Outcome ordinary) {
        return ordinary.masterHashedInsteadJoins > parallel.masterHashedInsteadJoins;
    }

    /**
     * Runs the query on the primary at JIT-off with the parallel hash join disabled into
     * {@code rowsH}: the second run of the parallel join axis.
     */
    private Outcome runParallelJoinOff(GeneratedQuery query) {
        executionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
        executionContext.setParallelHashJoinEnabled(false);
        try {
            return runOnce(query.sql(), rowsH, primaryHasAnyParquet, query.deterministic());
        } finally {
            executionContext.setParallelHashJoinEnabled(true);
        }
    }

    /**
     * Reconciles {@code bP}, the run with the parallel hash join disabled (see
     * {@link #runParallelJoinOff}), against the pivot {@code bJ}, which ran with it enabled. Two
     * runs that return rows must return the same rows in the same order, whether or not the query
     * is deterministic for the multiset axes: the operator reproduces the ordinary plan's order,
     * and so the rows that a LIMIT keeps. The exception is a serial join that hashed its master
     * instead, which the operator does not do, see {@link #isReoriented}; the two runs then
     * reconcile as on the other axes. Two runs that fail reconcile as on the other axes too. The
     * run with the operator disabled must not render it, or the axis compares a plan with itself
     * and proves nothing; that is a harness failure, reported as such.
     */
    private Result runParallelJoinVariant(GeneratedQuery query, Outcome bJ, Outcome bP) {
        parallelJoinAxisRuns++;
        if (bP.hasParallelHashJoin()) {
            return Result.failed(query.sql(), new AssertionError(
                    "the parallel hash join is disabled but the plan still uses it: " + query.sql()));
        }
        if (bJ.failure == null) {
            parallelJoinAxisCompletedRuns++;
            if (bJ.hasParallelHashJoin()) {
                parallelJoinAxisSelected++;
                if (bJ.parallelHashJoinStages > 1) {
                    parallelJoinAxisStacked++;
                }
                parallelJoinAxisMaxStages = Math.max(parallelJoinAxisMaxStages, bJ.parallelHashJoinStages);
                if (bJ.isParallelHashJoinSwapCandidate) {
                    parallelJoinAxisSwapCandidates++;
                }
                if (bJ.isParallelHashJoinSwapped) {
                    parallelJoinAxisSwapped++;
                }
                countStorageShapes(query.sql());
            }
        }
        if (bJ.failure == null && bP.failure == null) {
            if (!isReoriented(bJ, bP)) {
                if (RowSetDigest.rowsetEqualsInOrder(rowsB, rowsH)) {
                    return Result.ok();
                }
                return Result.failed(query.sql(), divergence(
                        "parallel hash join divergence (in order)",
                        bJ,
                        bP,
                        rowsB,
                        rowsH,
                        "parallel on ",
                        "parallel off"
                ));
            }
            parallelJoinAxisReorientedRuns++;
        }
        return reconcilePair(
                query.sql(),
                bJ,
                bP,
                rowsB,
                rowsH,
                query.deterministic(),
                "parallel hash join divergence",
                "parallel on ",
                "parallel off"
        );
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
        final boolean isParallelHashJoinEnabled = executionContext.isParallelHashJoinEnabled();
        if (isFusedOff) {
            // The fused axis's ordinary run, see runFusedOff().
            executionContext.setParallelHashJoinGroupByEnabled(false);
            executionContext.setParallelHashJoinEnabled(false);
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
                executionContext.setParallelHashJoinEnabled(isParallelHashJoinEnabled);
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
     * <p>
     * A bind form whose LIMIT and SELECT list share the positional {@code $1}
     * leaves it undefined for each compile and binds the LIMIT's value once the
     * query compiled, see {@link #runOnce(String, StringSink, boolean, boolean, String, StringSink)},
     * so each run sets the named variables afresh. Under the parallel join axis
     * such a bind form also runs with the parallel hash join disabled, see
     * {@link #runUntypedLimitVariant}.
     */
    private Result runBindVariant(GeneratedQuery query, Outcome aJ, Outcome bJ) {
        final BindVariableService bvs = executionContext.getBindVariableService();
        final String limitValue = query.bindLimitValue();
        try {
            setNamedBindVariables(query);
            executionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            Outcome bindOff = runOnce(query.bindSql(), rowsD, primaryHasAnyParquet, query.deterministic(), limitValue, untypedLimitTypes);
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
            if (limitValue != null && isParallelJoinAxisApplicable(query)) {
                setNamedBindVariables(query);
                executionContext.setParallelHashJoinEnabled(false);
                final Outcome bindOrdinary;
                try {
                    bindOrdinary = runOnce(query.bindSql(), rowsI, primaryHasAnyParquet, query.deterministic(), limitValue, untypedLimitTypesOrdinary);
                } finally {
                    executionContext.setParallelHashJoinEnabled(true);
                }
                final Result untypedLimitResult = runUntypedLimitVariant(query, bindOff, bindOrdinary);
                rowsI.clear();
                if (untypedLimitResult.isFailed()) {
                    return untypedLimitResult;
                }
            }
            if (aJ != null) {
                setNamedBindVariables(query);
                executionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                Outcome bindOn = runOnce(query.bindSql(), rowsD, primaryHasAnyParquet, query.deterministic(), limitValue, untypedLimitTypes);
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
        } catch (SqlException e) {
            // Setter rejected the value (rare; e.g. malformed UTF-8). Treat as
            // skip: the bind path is not the thing under test for this kind
            // of failure.
            return Result.skipped("bind setter rejected value: " + e.getFlyweightMessage());
        } finally {
            bvs.clear();
            rowsD.clear();
            rowsI.clear();
        }
    }

    /**
     * Reconciles the bind form of a query whose LIMIT and SELECT list share the untyped {@code $1}
     * between the run with the parallel hash join as the pivot runs it, {@code parallel}, and the
     * run with it disabled, {@code ordinary}: the plan must not change the statement's types, so
     * both give {@code $1} and the columns the ordinary plan's types, and return the same rows in
     * the same order, as the parallel join axis requires of the literal form, or fail alike. Runs
     * that {@link #isReoriented} reconcile as on the other axes.
     */
    private Result runUntypedLimitVariant(GeneratedQuery query, Outcome parallel, Outcome ordinary) {
        untypedLimitAxisRuns++;
        final String sql = query.bindSql() + " [$1 = " + query.bindLimitValue() + ']';
        if (ordinary.hasParallelHashJoin()) {
            return Result.failed(sql, new AssertionError("the parallel hash join is disabled but the plan still uses it: " + sql));
        }
        if (parallel.failure == null && ordinary.failure == null) {
            if (!Chars.equals(untypedLimitTypes, untypedLimitTypesOrdinary)) {
                return Result.failed(sql, new AssertionError("untyped LIMIT type divergence:\n"
                        + "  parallel on : " + untypedLimitTypes + '\n'
                        + "  parallel off: " + untypedLimitTypesOrdinary));
            }
            if (!isReoriented(parallel, ordinary)) {
                if (RowSetDigest.rowsetEqualsInOrder(rowsD, rowsI)) {
                    return Result.ok();
                }
                return Result.failed(sql, divergence(
                        "untyped LIMIT divergence (in order)",
                        parallel,
                        ordinary,
                        rowsD,
                        rowsI,
                        "parallel on ",
                        "parallel off"
                ));
            }
            parallelJoinAxisReorientedRuns++;
        }
        return reconcilePair(
                sql,
                parallel,
                ordinary,
                rowsD,
                rowsI,
                query.deterministic(),
                "untyped LIMIT divergence",
                "parallel on ",
                "parallel off"
        );
    }

    // Writes the types that the compile gave the untyped $1 and the columns to the sink, then binds
    // the LIMIT's value to $1.
    private void bindUntypedLimit(RecordMetadata metadata, String limitValue, StringSink types) throws SqlException {
        final BindVariableService bvs = executionContext.getBindVariableService();
        types.clear();
        types.put("$1 ").put(ColumnType.nameOf(bvs.getFunction(0).getType())).put(':');
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            types.put(' ').put(metadata.getColumnName(i)).put(' ').put(ColumnType.nameOf(metadata.getColumnType(i)));
        }
        bvs.setStr(0, limitValue);
    }

    // Compiles the query, its parallel hash joins under the stepper warm-up that stepperWarmUpRows()
    // draws and the first task's rows that firstTaskRows() draws, which each join reads as it
    // compiles.
    private RecordCursorFactory selectUnderStepperWarmUp(SqlCompiler compiler, String sql) throws SqlException {
        AsyncHashJoinRecordCursorFactory.setStepperWarmUpRowsForTesting(stepperWarmUpRows(sql));
        AsyncHashJoinRecordCursorFactory.setFirstTaskRowsForTesting(firstTaskRows(sql));
        try {
            return engine.select(compiler, sql, executionContext);
        } finally {
            AsyncHashJoinRecordCursorFactory.setStepperWarmUpRowsForTesting(AsyncHashJoinAtom.STEPPER_WARM_UP_ROWS);
            AsyncHashJoinRecordCursorFactory.setFirstTaskRowsForTesting(AsyncHashJoinRecordCursorFactory.FIRST_TASK_ROWS);
        }
    }

    // Clears the bind variables and sets the bind form's named ones, which leaves its positional $1,
    // if any, undefined for the compile.
    private void setNamedBindVariables(GeneratedQuery query) throws SqlException {
        final BindVariableService bvs = executionContext.getBindVariableService();
        final ObjList<String> names = query.bindNames();
        final ObjList<String> values = query.bindValues();
        bvs.clear();
        for (int i = 0, n = values.size(); i < n; i++) {
            bvs.setStr(names.getQuick(i), values.getQuick(i));
        }
    }

    private Outcome runOnce(String sql, RowSetDigest rows, boolean usesParquet, boolean deterministic) {
        return runOnce(sql, rows, usesParquet, deterministic, null, null);
    }

    /**
     * Compiles, executes and materializes the query, as {@link #runOnce(String, RowSetDigest, boolean, boolean)}
     * does. With a {@code limitValue}, the query's LIMIT and SELECT list share the positional
     * {@code $1}, which the compile leaves undefined, as a PostgreSQL Parse without parameter types
     * does: the run writes the types that the compile gave {@code $1} and the columns to
     * {@code types}, then binds the value to {@code $1}, in text, as a PostgreSQL Bind sends it, and
     * executes the query.
     */
    private Outcome runOnce(
            String sql,
            RowSetDigest rows,
            boolean usesParquet,
            boolean deterministic,
            @Nullable String limitValue,
            @Nullable StringSink types
    ) {
        rows.clear();
        retainedRowsAtRuns.add(retainedRows());
        boolean hasFusedHashJoin = false;
        // Set before the cursor opens, so that the catch below can place an overflow the run throws.
        boolean isLimitOverAsyncWindowJoin = false;
        try (
                SqlCompiler compiler = engine.getSqlCompiler();
                RecordCursorFactory factory = selectUnderStepperWarmUp(compiler, sql)
        ) {
            if (limitValue != null) {
                bindUntypedLimit(factory.getMetadata(), limitValue, types);
            }
            hasFusedHashJoin = factoryHasFusedHashJoin(factory);
            final AsyncHashJoinRecordCursorFactory compiledJoin = ParallelHashJoinTestUtils.find(factory);
            final int stepperCopiesAtCompile = compiledJoin != null ? compiledJoin.getAtom().getStepperCopyCount() : 0;
            int rowsRead;
            boolean[] fpColumnMask;
            boolean hasFusedEmptyInnerBuild;
            // A Parquet export asks a plan for its direction before it opens the cursor, and only once the plan answered
            // that a table scan orders its timestamp, so a hash join keeps the sides its open picks here as well.
            final int streamedTimestampDirection = verifyCursor
                    ? streamedTimestampDirection(factory)
                    : RecordCursorFactory.SCAN_DIRECTION_OTHER;
            isLimitOverAsyncWindowJoin = factoryHasLimitOverAsyncWindowJoin(factory);
            // The cursor opens as an HTTP page or a PostgreSQL Execute's row limit opens it, under
            // the rows that the client reads first, for half of the queries; every check below
            // reads past them, as a client that reads on does.
            final long firstReadRows = firstReadRows(sql);
            executionContext.setFirstReadRows(firstReadRows);
            AsyncHashJoinRecordCursorFactory.takeLastFirstWindowRowsForTesting();
            final RecordCursor firstReadCursor;
            try {
                firstReadCursor = openCursor(factory);
            } finally {
                executionContext.setFirstReadRows(Long.MAX_VALUE);
            }
            // A join that opened its cursor under a LIMIT form's positive LIMIT took the LIMIT, which
            // stands between the join and the client's first rows. A join under a form without a
            // LIMIT took the client's first rows, if any, through the operator over it. The
            // generator that writes the forms names them, so that the two cannot drift apart.
            final long firstWindowRows = AsyncHashJoinRecordCursorFactory.takeLastFirstWindowRowsForTesting();
            if (firstWindowRows > 0 && firstWindowRows != Long.MAX_VALUE) {
                final int form = EquiJoinClause.limitForm(sql);
                if (form != EquiJoinClause.LIMIT_FORM_NONE) {
                    if (EquiJoinClause.hasLimit(sql)) {
                        parallelJoinLimitFormRuns++;
                    } else if (firstWindowRows == firstReadRows && isFirstReadForm(form)) {
                        parallelJoinFirstReadFormRuns++;
                    }
                }
            }
            try (RecordCursor cursor = firstReadCursor) {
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
                final AsyncHashJoinRecordCursorFactory join = ParallelHashJoinTestUtils.find(factory);
                if (join != null && join.isClientRowSource() && firstReadRows != Long.MAX_VALUE) {
                    parallelJoinFirstReadRuns++;
                }
                rowsRead = join != null
                        ? materializeParallelJoin(cursor, metadata, columnCount, rows, join)
                        : materialize(cursor, metadata, columnCount, rows);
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
                    if (join != null && rowsRead > 0) {
                        checkParallelJoinPartialReads(sql, cursor, metadata, columnCount, rows, rowsRead, deterministic, join, isLimitOverAsyncWindowJoin);
                    }
                }
            }
            if (compiledJoin != null && stepperRuns(compiledJoin.getAtom(), true) > 0) {
                parallelJoinStepperCopyRuns++;
                if (stepperCopiesAtCompile == 0) {
                    parallelJoinStepperSwitchRuns++;
                }
                if (isOwnCopyChain(compiledJoin)) {
                    final boolean isStacked = compiledJoin.getSpec().getStageCount() > 1;
                    if (!compiledJoin.getAtom().isSwapped()) {
                        if (isStacked) {
                            parallelJoinStepperCopyStackedRuns++;
                        }
                    } else if (stepperCopiesAtCompile > 0) {
                        parallelJoinStepperCopySwappedRuns++;
                        if (isStacked) {
                            parallelJoinStepperCopySwappedStackedRuns++;
                        }
                    } else {
                        parallelJoinStepperSwitchSwappedRuns++;
                    }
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
            final int parallelHashJoinStages = isParallelHashJoinPlan(plan) ? Math.max(1, parallelHashJoinStages(plan)) : 0;
            // The last execution's orientation outlives its cursor, until the next one opens.
            final AsyncHashJoinRecordCursorFactory parallelHashJoin = parallelHashJoinStages > 0 ? ParallelHashJoinTestUtils.find(factory) : null;
            final boolean isParallelHashJoinSwapped = parallelHashJoin != null && parallelHashJoin.getAtom().isSwapped();
            final boolean hasIndex = planUsesIndex(plan);
            hasFusedHashJoin = isFusedHashJoinPlan(plan);
            final boolean hasStreamGroupBy = Chars.indexOf(plan, 0, plan.length(), "Stream Group By") >= 0;
            final boolean isParallelHashJoinSwapCandidate = Chars.indexOf(plan, 0, plan.length(), "inputSwap:") >= 0;
            // The checks above read one execution's cursor; a factory with a parallel hash join
            // also runs again, as a cached query does, once everything they counted is read.
            if (verifyCursor && compiledJoin != null) {
                checkParallelJoinReexecution(sql, factory, rows, rowsRead, deterministic, firstReadRows, isLimitOverAsyncWindowJoin);
            }
            // A plan whose parallel operators follow the breaker's re-arms also runs again as a
            // PostgreSQL portal whose client pauses past the query timeout between two batches.
            if (verifyCursor && timerRearmBreaker != null && isTimerRearmPlan(plan)) {
                checkParallelJoinTimerRearm(sql, factory, rows, rowsRead, deterministic, hasFusedHashJoin, fpColumnMask, isLimitOverAsyncWindowJoin);
            }
            return Outcome.ok(
                    rowsRead,
                    Chars.indexOf(plan, 0, plan.length(), "Empty table") >= 0,
                    factoryAggregateRowsOverEmptyTable(factory),
                    hasIndex,
                    usesParquet,
                    hasFusedHashJoin,
                    hasFusedEmptyInnerBuild,
                    hasStreamGroupBy,
                    Chars.indexOf(plan, 0, plan.length(), "Hash Full Outer Join") >= 0,
                    parallelHashJoinStages,
                    isParallelHashJoinSwapCandidate,
                    isParallelHashJoinSwapped,
                    Chars.indexOf(plan, 0, plan.length(), "Hash Join Light") >= 0 ? masterHashedInsteadJoins(factory) : 0,
                    fpColumnMask
            );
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
        if (!diffJit && !diffShadow && !diffStream && !isFusedAxisApplicable(query) && !isParallelJoinAxisApplicable(query)
                && mapPageOverrides == null && !query.hasBind() && query.fencedSql() == null && query.referenceSql() == null
                && query.spellingSql() == null) {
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

            if (isParallelJoinAxisApplicable(query)) {
                final Outcome bP = runParallelJoinOff(query);
                final Result parallelJoinResult = runParallelJoinVariant(query, bJ, bP);
                rowsH.clear();
                if (parallelJoinResult.isFailed()) {
                    return parallelJoinResult;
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
     * Compiles the query and materializes it as {@link #runRaw} does, with the given circuit
     * breaker on the execution context from the moment the factory opens its cursor until the
     * cursor closes: the compile runs under the context's own breaker, as a MALLOC fault arms
     * after it. Null leaves the context's breaker in place, for the clean run that a run under a
     * breaker compares with. The outcome carries the projection's FLOAT and DOUBLE columns, so
     * that the comparison tolerates the order in which a parallel aggregation sums them.
     */
    private Outcome runRawUnderBreaker(String sql, RowSetDigest rows, @Nullable CancelAfterChecksCircuitBreaker breaker) {
        rows.clear();
        try (RecordCursorFactory factory = engine.select(sql, executionContext)) {
            final RecordMetadata metadata = factory.getMetadata();
            final int columnCount = metadata.getColumnCount();
            final SqlExecutionCircuitBreaker contextBreaker = executionContext.getCircuitBreaker();
            if (breaker != null) {
                cancelContext.with(breaker);
            }
            final int rowsRead;
            try (RecordCursor cursor = factory.getCursor(executionContext)) {
                rowsRead = materialize(cursor, metadata, columnCount, rows);
            } finally {
                if (breaker != null) {
                    cancelContext.with(contextBreaker);
                }
            }
            return Outcome.ok(rowsRead, false, -1, false, false, false, false, false, false, buildFpColumnMask(metadata, columnCount));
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

    private void readFactoryRows(RecordCursorFactory factory, RowSetDigest rows) throws SqlException {
        rows.clear();
        try (RecordCursor cursor = factory.getCursor(executionContext)) {
            final RecordMetadata metadata = factory.getMetadata();
            materialize(cursor, metadata, metadata.getColumnCount(), rows);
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
     * rewrite can reject a query that grouping sets accept, or the other way round, and neither
     * says anything about the rows.
     */
    private Result runReferenceVariant(GeneratedQuery query, Outcome bJ) {
        executionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
        Outcome reference = runOnce(query.referenceSql(), rowsG, primaryHasAnyParquet, query.deterministic());
        try {
            if (bJ.failure != null || reference.failure != null) {
                return null;
            }
            referenceAxisRuns[query.shape().ordinal()]++;
            final boolean isGroupingSets = query.shape() == QueryShape.GROUPING_SETS;
            return reconcilePair(
                    query.sql(),
                    bJ,
                    reference,
                    rowsB,
                    rowsG,
                    query.deterministic(),
                    isGroupingSets ? "grouping sets reference divergence" : "repeated key reference divergence",
                    isGroupingSets ? "grouping sets" : "repeated key",
                    isGroupingSets ? "union all    " : "single key  "
            );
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

    // A query whose rows the run stopped reading past MAX_MATERIALIZED_ROWS or MAX_MATERIALIZED_CHARS;
    // both runs of a comparison stop alike, as they read the same rows, and the query is skipped.
    private static final class ResultTooLargeException extends RuntimeException {
        private ResultTooLargeException(String message) {
            super(message);
        }

        static ResultTooLargeException pastCharCap() {
            return new ResultTooLargeException("the query returned more than " + MAX_MATERIALIZED_CHARS + " chars");
        }

        static ResultTooLargeException pastRowCap() {
            return new ResultTooLargeException("the query returned more than " + MAX_MATERIALIZED_ROWS + " rows");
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
            // The joins that the plan's parallel hash join stacks, 0 when it runs none.
            int parallelHashJoinStages,
            boolean isParallelHashJoinSwapCandidate,
            boolean isParallelHashJoinSwapped,
            // The serial light hash joins of the plan that hashed their slave first and their master
            // instead, see HashJoinLightRecordCursorFactory.isMasterHashedInstead().
            int masterHashedInsteadJoins,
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
            return new Outcome(0, false, -1, false, false, false, false, usesParquet, hasFusedHashJoin, false, false, false, 0, false, false, 0, isOverflowPastLimit, EMPTY_FP_MASK, t, t.getClass().getSimpleName(), message);
        }

        static Outcome ok(int rowsRead, boolean hasIndex, boolean hasPushedLimit, boolean hasEarlyExitGroupBy, boolean hasBlockingAggregation, boolean usesParquet) {
            return new Outcome(rowsRead, false, -1, hasIndex, hasPushedLimit, hasEarlyExitGroupBy, hasBlockingAggregation, usesParquet, false, false, false, false, 0, false, false, 0, false, EMPTY_FP_MASK, null, null, null);
        }

        static Outcome ok(
                int rowsRead,
                boolean hasEmptyTable,
                int aggregateRowsOverEmptyTable,
                boolean hasIndex,
                boolean usesParquet,
                boolean hasFusedHashJoin,
                boolean hasFusedEmptyInnerBuild,
                boolean hasStreamGroupBy,
                boolean hasFullHashJoin,
                boolean[] fpColumnMask
        ) {
            return ok(rowsRead, hasEmptyTable, aggregateRowsOverEmptyTable, hasIndex, usesParquet, hasFusedHashJoin, hasFusedEmptyInnerBuild, hasStreamGroupBy, hasFullHashJoin, 0, false, false, 0, fpColumnMask);
        }

        static Outcome ok(
                int rowsRead,
                boolean hasEmptyTable,
                int aggregateRowsOverEmptyTable,
                boolean hasIndex,
                boolean usesParquet,
                boolean hasFusedHashJoin,
                boolean hasFusedEmptyInnerBuild,
                boolean hasStreamGroupBy,
                boolean hasFullHashJoin,
                int parallelHashJoinStages,
                boolean isParallelHashJoinSwapCandidate,
                boolean isParallelHashJoinSwapped,
                int masterHashedInsteadJoins,
                boolean[] fpColumnMask
        ) {
            return new Outcome(rowsRead, hasEmptyTable, aggregateRowsOverEmptyTable, hasIndex, false, false, false, usesParquet, hasFusedHashJoin, hasFusedEmptyInnerBuild, hasStreamGroupBy, hasFullHashJoin, parallelHashJoinStages,
                    isParallelHashJoinSwapCandidate, isParallelHashJoinSwapped, masterHashedInsteadJoins, false, fpColumnMask, null, null, null);
        }

        boolean hasParallelHashJoin() {
            return parallelHashJoinStages > 0;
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
