package io.questdb.test;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.CheckWalTransactionsJob;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.SqlKeywords;
import io.questdb.griffin.plan.logical.LogicalPlanPrinter;
import io.questdb.jit.JitUtil;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.SOCountDownLatch;
import io.questdb.std.BinarySequence;
import io.questdb.std.Chars;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.IntList;
import io.questdb.std.Long256;
import io.questdb.std.Long256Impl;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.AbstractCharSequence;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.test.cairo.TestExecutionConfig;
import io.questdb.test.cairo.TestExecutionMode;
import io.questdb.test.cairo.TestSqlExecutionContext;
import io.questdb.test.griffin.batch.PlanOrderOracle;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.CountingSqlExecutionCircuitBreaker;
import io.questdb.test.tools.MutationStep;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;

import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

/**
 * Standalone fluent query-assertion builder. It is parameterized at construction with the
 * {@link CairoEngine}, default {@link SqlExecutionContext} and a pre-assertion hook, and carries its
 * own copies of the cursor-assertion and factory-memory-leak primitives so it does not depend on the
 * test base class. A chain reads as query -&gt; options -&gt; expectation:
 * <pre>
 * new QueryAssertion(engine, context, hook, "select * from x")
 *         .timestamp("ts")
 *         .expectSize()
 *         .returns(expected);
 * </pre>
 * The {@link #withEngine}, {@link #withCompiler} and {@link #withContext} steps override the
 * construction-time collaborators for a single assertion.
 */
public class QueryAssertion {
    private static final double EPSILON = 0.000001;
    private static final boolean[] FACTORY_TAGS = new boolean[MemoryTag.SIZE];
    private static final Log LOG = LogFactory.getLog(QueryAssertion.class);
    private final long[] SNAPSHOT = new long[MemoryTag.SIZE];
    private final ExpectedPlan batchPlan = new ExpectedPlan();
    private final ExpectedPlan plan = new ExpectedPlan();
    private final Runnable prepareHook;
    private final CharSequence query;
    private final LongList rows = new LongList();
    private final StringSink sink = new StringSink();
    private Class<?> baseFactoryClass;
    private SqlCompiler compiler;
    private SqlExecutionContext context;
    private CharSequence ddl;
    private CharSequence ddl2;
    private ObjList<CharSequence> ddl2More;
    private ObjList<CharSequence> ddlMore;
    private CairoEngine engine;
    private boolean expectCircuitBreakerChecks = true;
    private boolean expectSize;
    private IntList expectedColumnTypes;
    private CharSequence expectedTimestamp;
    private TimestampOrder expectedTimestampOrder = TimestampOrder.ASC;
    private RecordCursorFactory factory;
    private boolean fullFatJoins;
    private boolean isRandomAccessInferred;
    private boolean isRandomAccessProbeSkipped;
    private boolean isRandomizedToBatch;
    private boolean isTimestampInferred;
    private boolean leakCheck = true;
    private long memoryUsage = -1;
    private boolean memoryUsageCheck = true;
    // the query of the same rows that legacy runs, whose plan says which order the rows of a batch-only query have
    private @Nullable CharSequence orderQuery;
    private boolean overridden;
    private @Nullable QueryEngine queryEngineOverride;
    private boolean sizeCanBeVariable;
    private boolean supportsRandomAccess = true;

    public QueryAssertion(CairoEngine engine, SqlExecutionContext context, Runnable prepareHook, CharSequence query) {
        this.engine = engine;
        this.context = context;
        this.prepareHook = prepareHook;
        this.query = query;
    }

    /**
     * External-factory mode. The builder asserts {@code factory}, which the caller built and owns, instead
     * of compiling SQL. It does NOT run the prepare hook, DDL, leak check, factory free, or the shared
     * memory-snapshot accounting, and it asserts each cursor through caller-local scratch buffers, so it is
     * safe to call concurrently from multiple worker threads. Pass the per-thread context via
     * {@link #withContext(SqlExecutionContext)}.
     */
    public QueryAssertion(CairoEngine engine, RecordCursorFactory factory) {
        this.engine = engine;
        this.context = null;
        this.prepareHook = null;
        this.query = null;
        this.factory = factory;
        this.leakCheck = false;
    }

    /**
     * Terminal: assert the query prints exactly {@code expected} from a SINGLE cursor pass,
     * skipping the second read, calculate-size, variable-column and factory-property checks that
     * {@link #returns(CharSequence)} performs. Use for non-deterministic projections whose output is
     * not stable across a re-read. Supports only {@link #ddl}, {@link #noLeakCheck},
     * {@link #withContext} and {@link #withEngine}.
     */
    public void returnsOnce(CharSequence expected) throws Exception {
        requireSingleShotCompatible();
        runWithQueryEngine(() -> {
            runPrepareHook();
            if (leakCheck) {
                assertMemoryLeak(() -> {
                    runDdl();
                    assertSqlOnce(expected);
                });
            } else {
                runDdl();
                assertSqlOnce(expected);
            }
        }, true);
    }

    public static boolean doubleEquals(double a, double b, double epsilon) {
        return a == b || Math.abs(a - b) < epsilon;
    }

    public static boolean doubleEquals(double a, double b) {
        return doubleEquals(a, b, EPSILON);
    }

    public static long getMemUsedByFactories() {
        long memUsed = 0;
        for (int i = 0; i < MemoryTag.SIZE; i++) {
            if (FACTORY_TAGS[i]) {
                memUsed += Unsafe.getMemUsedByTag(i);
            }
        }
        return memUsed;
    }

    /**
     * Terminal: compile the query once, then run every {@link BindVarTuple} in turn. Each case
     * clears the bind-variable service, applies its binds and re-opens the cursor; a successful case is
     * checked with the same battery {@link #returns(CharSequence)} runs (re-read, calculate-size,
     * random-access and variable-column checks), a failing case asserts the error message contains the
     * case's fragment at the optional position. Factory options ({@link #timestamp}, {@link #expectSize},
     * {@link #noRandomAccess}, {@link #sizeMayVary}) set the per-case defaults; individual cases can
     * override order/random-access/size where a particular bind value flips the factory's behavior.
     * Supports only {@link #ddl}, {@link #timestamp}, {@link #expectSize}, {@link #noRandomAccess},
     * {@link #sizeMayVary}, {@link #noLeakCheck}, {@link #withContext} and {@link #withEngine}.
     */
    public void assertBinds(ObjList<BindVarTuple> cases) throws Exception {
        requireBindsCompatible();
        boolean isRandomizable = true;
        for (int i = 0, n = cases.size(); i < n; i++) {
            if (cases.getQuick(i).getExecutionContext() != null) {
                isRandomizable = false;
                break;
            }
        }
        runWithQueryEngine(() -> {
            runPrepareHook();
            if (leakCheck) {
                assertMemoryLeak(() -> runBinds(cases));
            } else {
                runBinds(cases);
            }
        }, isRandomizable);
    }

    /**
     * Terminal: assert ONLY the query's execution plan (EXPLAIN output) matches {@code expectedPlan}
     * exactly, without running the query for a result. Use for EXPLAIN/plan-routing tests that have no
     * row result to assert. Supports {@link #ddl}, {@link #fullFatJoins}, {@link #noLeakCheck},
     * {@link #withCompiler}, {@link #withContext}, {@link #withEngine}, {@link #withPlanContaining},
     * {@link #withPlanNotContaining}, {@link #withPlanMatching}, and {@link #withBatchPlan} and its like.
     */
    public void assertsPlan(CharSequence expectedPlan) throws Exception {
        requirePlanOnlyCompatible();
        if (plan.text != null) {
            throw new IllegalStateException("withPlan(...) cannot be combined with assertsPlan(...)");
        }
        plan.text = expectedPlan;
        assertPlanOnly();
    }

    /**
     * Terminal: assert ONLY the query's bound, optimised logical plan, rendered by
     * {@link LogicalPlanPrinter}, matches {@code expectedPlan} exactly. Supports only {@link #ddl},
     * {@link #noLeakCheck}, {@link #withContext} and {@link #withEngine}.
     */
    public void assertsLogicalPlan(CharSequence expectedPlan) throws Exception {
        requireLogicalPlanCompatible();
        runWithQueryEngine(() -> {
            runPrepareHook();
            if (leakCheck) {
                assertMemoryLeak(() -> {
                    runDdl();
                    assertLogicalPlan(expectedPlan);
                });
            } else {
                runDdl();
                assertLogicalPlan(expectedPlan);
            }
        }, false);
    }

    /**
     * Terminal: assert ONLY the query's execution plan (EXPLAIN output) contains every one of
     * {@code fragments}, without running the query for a result. The plan-only counterpart of
     * {@link #withPlanContaining}.
     */
    public void assertsPlanContaining(CharSequence... fragments) throws Exception {
        requirePlanOnlyCompatible();
        ExpectedPlan.addAll(plan.fragments, fragments);
        assertPlanOnly();
    }

    /**
     * Terminal: assert ONLY the query's execution plan (EXPLAIN output) has a match of every one of
     * {@code patterns}, without running the query for a result. The plan-only counterpart of
     * {@link #withPlanMatching}.
     */
    public void assertsPlanMatching(Pattern... patterns) throws Exception {
        requirePlanOnlyCompatible();
        ExpectedPlan.addAll(plan.patterns, patterns);
        assertPlanOnly();
    }

    /**
     * String-regex overload of {@link #assertsPlanMatching(Pattern...)}.
     */
    public void assertsPlanMatching(String... regexes) throws Exception {
        requirePlanOnlyCompatible();
        ExpectedPlan.addAllRegexes(plan.patterns, regexes);
        assertPlanOnly();
    }

    /**
     * Terminal: assert ONLY the query's execution plan (EXPLAIN output) contains NONE of
     * {@code fragments}, without running the query for a result. The negative counterpart of
     * {@link #assertsPlanContaining}.
     */
    public void assertsPlanNotContaining(CharSequence... fragments) throws Exception {
        requirePlanOnlyCompatible();
        ExpectedPlan.addAll(plan.absentFragments, fragments);
        assertPlanOnly();
    }

    /**
     * Terminal: assert ONLY that the query's execution plan (EXPLAIN output) equals that of {@code planQuery},
     * without running the query for a result. The plan-only counterpart of {@link #withPlanOf}.
     */
    public void assertsPlanOf(CharSequence planQuery) throws Exception {
        requirePlanOnlyCompatible();
        if (plan.query != null) {
            throw new IllegalStateException("withPlanOf(...) cannot be combined with assertsPlanOf(...)");
        }
        plan.query = planQuery;
        assertPlanOnly();
    }

    /**
     * Also assert that column {@code columnIndex} of the result has type {@code columnType} (a
     * {@link ColumnType} constant). Repeatable for multiple columns. Asserted on the
     * {@link #returns(CharSequence)} / {@link #returns(CharSequence, CharSequence)} path.
     */
    public QueryAssertion columnType(int columnIndex, int columnType) {
        if (expectedColumnTypes == null) {
            expectedColumnTypes = new IntList();
        }
        expectedColumnTypes.add(columnIndex);
        expectedColumnTypes.add(columnType);
        return this;
    }

    /**
     * SQL to execute before the query (typically a CREATE TABLE / INSERT). Drains the WAL queue
     * afterwards when WAL is enabled by default, exactly as the legacy helpers do.
     */
    public QueryAssertion ddl(CharSequence ddl) {
        this.ddl = ddl;
        this.ddlMore = null;
        return this;
    }

    /**
     * Multi-statement variant of {@link #ddl(CharSequence)}. The statements run in order, each as a
     * separate {@code engine.execute()} call, before the query is compiled. Use when setup needs more
     * than one statement (e.g. a CREATE TABLE followed by an INSERT), which {@code engine.execute()}
     * cannot run as a single {@code ;}-separated batch.
     */
    public QueryAssertion ddl(CharSequence ddl, CharSequence... more) {
        this.ddl = ddl;
        this.ddlMore = new ObjList<>(more.length);
        for (int i = 0, n = more.length; i < n; i++) {
            this.ddlMore.add(more[i]);
        }
        return this;
    }

    /**
     * Assert that the cursor under test consults the execution context's circuit breaker at least
     * once while the assertion battery runs it. The battery wraps the context's circuit breaker in
     * a {@link CountingSqlExecutionCircuitBreaker} for its duration (every cursor pass, including
     * the {@link #mutateWith} re-checks) and fails when no check was recorded, pinning that the
     * query is cancellable.
     * <p>
     * ON by default; this step only re-enables the expectation after {@link #noCircuitBreakerCheck()}
     * (e.g. in helper methods that receive the flag from the caller). Enforced on the
     * {@link #returns(CharSequence)} / {@link #returns(CharSequence, CharSequence)} terminals,
     * including the {@link #withPlan} / {@link #withPlanContaining} / {@link #fullFatJoins} /
     * {@link #withCompiler} variants; other terminals do not run the full battery and skip the
     * expectation, as do executions whose context is not a {@link SqlExecutionContextImpl}.
     */
    public QueryAssertion expectCircuitBreakerChecks() {
        this.expectCircuitBreakerChecks = true;
        return this;
    }

    /**
     * Assert that {@code cursor.size()} returns a known (non-negative) value. Off by default.
     */
    public QueryAssertion expectSize() {
        return expectSize(true);
    }

    /**
     * Variable-driven variant of {@link #expectSize()} for helper methods that receive the flag as
     * a parameter. {@code expectSize(true)} asserts a known size; {@code expectSize(false)} asserts
     * an undetermined (-1) size, the default.
     */
    public QueryAssertion expectSize(boolean expectSize) {
        this.expectSize = expectSize;
        return this;
    }

    /**
     * Terminal: assert that compiling/running the query fails with an error whose message contains
     * {@code contains} at position {@code errorPos}. Pass {@code errorPos = -1} to skip the position
     * check (or use {@link #failsWith}).
     */
    public void fails(int errorPos, CharSequence contains) throws Exception {
        requireFailsCompatible();
        if (ddl != null && fullFatJoins) {
            throw new IllegalStateException("fullFatJoins() is not supported together with ddl() on the fails() path");
        }
        runWithQueryEngine(() -> {
            final TestUtils.LeakProneCode body = () -> failsNoLeak(errorPos, contains);
            if (leakCheck) {
                assertMemoryLeak(body);
            } else {
                body.run();
            }
        }, true);
    }

    /**
     * Terminal: assert the query fails with an error message containing {@code contains}, without
     * checking the error position.
     */
    public void failsWith(CharSequence contains) throws Exception {
        fails(-1, contains);
    }

    /**
     * Force full-fat (non-optimized) join execution. Supports {@link #timestamp},
     * {@link #expectSize}, {@link #noRandomAccess}, the plan assertions {@link #withPlan},
     * {@link #withPlanContaining} and {@link #withPlanNotContaining}, which then EXPLAIN the full-fat
     * plan, and the {@link #fails}/{@link #failsWith} terminals. Not supported together with
     * {@link #ddl} on the {@link #fails} path.
     */
    public QueryAssertion fullFatJoins() {
        return fullFatJoins(true);
    }

    /**
     * Variable-driven variant of {@link #fullFatJoins()} for helper methods that receive the flag
     * as a parameter (e.g. a test parameterized over normal vs full-fat execution).
     */
    public QueryAssertion fullFatJoins(boolean fullFatJoins) {
        this.fullFatJoins = fullFatJoins;
        return this;
    }

    /**
     * Infer random-access support from the compiled factory instead of asserting it. The assertion
     * adopts {@link RecordCursorFactory#recordCursorSupportsRandomAccess()} and exercises the matching
     * battery: when the factory supports random access it runs the full record-positioning checks, and
     * when it does not it asserts the random-access methods throw.
     * <p>
     * Like {@link #inferTimestamp()} this is a deliberately weaker check than the explicit default or
     * {@link #noRandomAccess()}: it confirms the factory's cursor behaves consistently with its own
     * declared capability but does NOT pin that capability, so it cannot catch a query whose
     * random-access support silently changes. Use it only for bulk assertions over a heterogeneous list
     * of queries; prefer the explicit default or {@link #noRandomAccess()} whenever the expected behavior
     * is known. Mutually exclusive with {@link #noRandomAccess()} / {@link #supportsRandomAccess(boolean)}
     * set to {@code false}.
     */
    public QueryAssertion inferRandomAccess() {
        this.isRandomAccessInferred = true;
        return this;
    }

    /**
     * Skip the probe that a non-random-access cursor throws {@link UnsupportedOperationException}
     * from {@code getRecordB()} and {@code recordAt()}, while still pinning the factory's declared
     * capability.
     * <p>
     * Some factories declare no random access yet hand out a cursor that implements it anyway --
     * {@link io.questdb.griffin.engine.table.PageFrameRecordCursorFactory} returns its constructor
     * flag from {@code recordCursorSupportsRandomAccess()}, but its cursor implements
     * {@code getRecordB()} unconditionally. For those, neither setting of
     * {@link #noRandomAccess()} passes: with it the probe fails, without it the declared-capability
     * assertion does. Use this to assert the declaration and let the cursor be more capable than it
     * claims.
     * <p>
     * It weakens the assertion, so reach for it only when the factory under test is one of those --
     * never to quiet a cursor that genuinely should refuse random access.
     */
    public QueryAssertion skipRandomAccessProbe() {
        this.isRandomAccessProbeSkipped = true;
        return this;
    }

    /**
     * Infer the designated timestamp from the compiled factory's metadata instead of pinning it
     * explicitly. When the factory declares a designated timestamp, the assertion adopts that column and
     * the scan direction the factory reports: a forward scan asserts ascending order, a backward scan
     * descending, and an indeterminate ({@link RecordCursorFactory#SCAN_DIRECTION_OTHER}, e.g. a
     * bind-variable {@code generate_series} step) scan asserts only that the column exists and is of
     * TIMESTAMP type. When the factory declares no timestamp, the step asserts nothing.
     * <p>
     * This is a deliberately weaker check than {@link #timestamp(CharSequence)}: it confirms the
     * timestamp data is self-consistent with the factory's own metadata (a forward-scanning factory does
     * emit ascending rows) but does NOT pin the expected column, so it cannot catch a query that
     * silently gains, loses or relabels its designated timestamp. Use it only for bulk assertions over a
     * heterogeneous list of queries whose per-query timestamp is not known up front; prefer the explicit
     * {@code timestamp*()} steps whenever the expected timestamp is known. Mutually exclusive with
     * {@link #timestamp}/{@link #timestampAsc}/{@link #timestampDesc}.
     */
    public QueryAssertion inferTimestamp() {
        this.isTimestampInferred = true;
        return this;
    }

    /**
     * Terminal: compile the query once, then for each {@link MutationStep} run its statement against the
     * live engine (typically an INSERT that grows the input table) and re-assert the SAME held factory
     * against that step's expected result. The stepwise generalization of {@link #mutateWith}: it holds
     * one factory across many incremental mutations, asserting after each, to verify a shared factory
     * keeps producing correct (non-stale) results as its input grows. Supports {@link #ddl},
     * {@link #expectSize}, {@link #noRandomAccess}, {@link #sizeMayVary}, {@link #noLeakCheck},
     * {@link #withContext} and {@link #withEngine}.
     */
    public void mutateStepwise(ObjList<MutationStep> steps) throws Exception {
        requireMutateStepwiseCompatible();
        runWithQueryEngine(() -> {
            runPrepareHook();
            if (leakCheck) {
                assertMemoryLeak(() -> runMutationSteps(steps));
            } else {
                runMutationSteps(steps);
            }
        }, true);
    }

    /**
     * SQL to execute after the first assertion, re-checking the same factory against the second
     * expected value. Requires the two-argument {@link #returns(CharSequence, CharSequence)} (or
     * {@link #returnsRecords(Record[], Record[])}) terminal.
     */
    public QueryAssertion mutateWith(CharSequence ddl2) {
        this.ddl2 = ddl2;
        this.ddl2More = null;
        return this;
    }

    /**
     * Multi-statement variant of {@link #mutateWith(CharSequence)}. The statements run in order,
     * each as a separate {@code engine.execute()} call, before the second assertion re-checks the
     * same factory. Use when the mutation needs more than one statement (e.g. drop then recreate a
     * table), which {@code engine.execute()} cannot run as a single {@code ;}-separated batch.
     */
    public QueryAssertion mutateWith(CharSequence ddl2, CharSequence... more) {
        this.ddl2 = ddl2;
        this.ddl2More = new ObjList<>(more.length);
        for (int i = 0, n = more.length; i < n; i++) {
            this.ddl2More.add(more[i]);
        }
        return this;
    }

    /**
     * Skip the circuit breaker expectation (see {@link #expectCircuitBreakerChecks()}, on by
     * default). Use for queries whose cursor legitimately never consults the circuit breaker,
     * e.g. a constant projection over {@code long_sequence}.
     */
    public QueryAssertion noCircuitBreakerCheck() {
        this.expectCircuitBreakerChecks = false;
        return this;
    }

    /**
     * Skip the surrounding memory-leak check. Use inside a test body that is already wrapped in
     * {@code assertMemoryLeak(...)}.
     */
    public QueryAssertion noLeakCheck() {
        this.leakCheck = false;
        return this;
    }

    /**
     * Skip the post-close factory memory-usage check (the assertion that a cursor releases all but
     * up to 64 KiB of native memory after it is closed). Use for queries whose factory legitimately
     * retains more than that bound, where the check would be a false positive. The check runs by
     * default.
     */
    public QueryAssertion noMemoryUsageCheck() {
        this.memoryUsageCheck = false;
        return this;
    }

    /**
     * Declare that the factory does not support random access, skipping the random-access record
     * checks. Random access is exercised by default.
     */
    public QueryAssertion noRandomAccess() {
        this.supportsRandomAccess = false;
        return this;
    }

    public void printFactoryMemoryUsageDiff() {
        for (int i = 0; i < MemoryTag.SIZE; i++) {
            if (!FACTORY_TAGS[i]) {
                continue;
            }

            long value = Unsafe.getMemUsedByTag(i) - SNAPSHOT[i];

            if (value != 0L) {
                System.out.println(MemoryTag.nameOf(i) + ":" + value);
            }
        }
    }

    /**
     * Terminal: assert the query produces {@code expected} on the execution context's active query engine.
     * <p>
     * When running under {@code -Dquestdb.test.query.engine=batch} on the batch engine, legacy-only
     * implementation checks ({@link #withBaseFactoryClass}, strict {@code supportsRandomAccess} and
     * {@link #expectSize}) follow the batch factory's own declarations, and row comparison consults
     * {@link PlanOrderOracle#comparePrinted} when unordered rows or floating-point sum rounding differ.
     */
    public void returns(CharSequence expected) throws Exception {
        if (ddl2 != null) {
            throw new IllegalStateException("mutateWith(...) requires returns(before, after)");
        }
        dispatch(expected, null);
    }

    /**
     * Terminal: assert the query produces {@code expectedBefore}, then run the {@link #mutateWith}
     * statement and assert the same factory now produces {@code expectedAfter}.
     */
    public void returns(CharSequence expectedBefore, CharSequence expectedAfter) throws Exception {
        if (ddl2 == null) {
            throw new IllegalStateException("returns(before, after) requires mutateWith(...)");
        }
        dispatch(expectedBefore, expectedAfter);
    }

    /**
     * Terminal: assert the query produces the given raw records. Always leak-checked; supports only
     * {@link #ddl}, {@link #timestamp}, {@link #mutateWith} and {@link #expectSize}.
     */
    public void returnsRecords(Record[] expected) throws Exception {
        if (ddl2 != null) {
            throw new IllegalStateException("mutateWith(...) requires returnsRecords(before, after)");
        }
        requireRecordPathCompatible();
        assertReturnsRecords(expected, null);
    }

    /**
     * Terminal: the record-array counterpart of {@link #returns(CharSequence, CharSequence)}.
     */
    public void returnsRecords(Record[] expectedBefore, Record[] expectedAfter) throws Exception {
        if (ddl2 == null) {
            throw new IllegalStateException("returnsRecords(before, after) requires mutateWith(...)");
        }
        requireRecordPathCompatible();
        assertReturnsRecords(expectedBefore, expectedAfter);
    }

    /**
     * Allow {@code cursor.size()} to be reported as unknown (-1) in some passes. Off by default.
     */
    public QueryAssertion sizeMayVary() {
        return sizeMayVary(true);
    }

    /**
     * Variable-driven variant of {@link #sizeMayVary()} for helper methods that receive the flag as
     * a parameter.
     */
    public QueryAssertion sizeMayVary(boolean sizeCanBeVariable) {
        this.sizeCanBeVariable = sizeCanBeVariable;
        return this;
    }

    public void snapshotMemoryUsage() {
        if (!memoryUsageCheck) {
            return;
        }
        memoryUsage = getMemUsedByFactories();
        for (int i = 0; i < MemoryTag.SIZE; i++) {
            SNAPSHOT[i] = Unsafe.getMemUsedByTag(i);
        }
    }

    /**
     * Variable-driven variant of {@link #noRandomAccess()} for helper methods that receive the
     * flag as a parameter.
     */
    public QueryAssertion supportsRandomAccess(boolean supportsRandomAccess) {
        this.supportsRandomAccess = supportsRandomAccess;
        return this;
    }

    /**
     * Assert the result has a designated timestamp on the given column. Without this step the
     * result is asserted to have no designated timestamp.
     */
    public QueryAssertion timestamp(CharSequence column) {
        this.expectedTimestamp = column;
        this.expectedTimestampOrder = TimestampOrder.ASC;
        return this;
    }

    /**
     * Like {@link #timestamp} but also assert ascending (forward) scan order.
     */
    public QueryAssertion timestampAsc(CharSequence column) {
        this.expectedTimestamp = column;
        this.expectedTimestampOrder = TimestampOrder.ASC;
        return this;
    }

    /**
     * Like {@link #timestamp} but also assert descending (backward) scan order.
     */
    public QueryAssertion timestampDesc(CharSequence column) {
        this.expectedTimestamp = column;
        this.expectedTimestampOrder = TimestampOrder.DESC;
        return this;
    }

    /**
     * Also assert that the compiled factory's base factory (see
     * {@link RecordCursorFactory#getBaseFactory()}) is exactly {@code baseFactoryClass}. Use to pin the
     * execution strategy a query must compile to, e.g. that a filtered scan routes through
     * {@code AsyncFilteredRecordCursorFactory}. Asserted on the {@link #returns(CharSequence)} /
     * {@link #returns(CharSequence, CharSequence)} path.
     */
    public QueryAssertion withBaseFactoryClass(Class<?> baseFactoryClass) {
        this.baseFactoryClass = baseFactoryClass;
        return this;
    }

    /**
     * The plan of the batch engine, next to legacy's that {@link #withPlan} or {@link #assertsPlan} holds: in
     * legacy mode the assertion checks legacy's plan, and in batch mode it checks this batch plan.
     */
    public QueryAssertion withBatchPlan(CharSequence expectedPlan) {
        batchPlan.text = expectedPlan;
        return this;
    }

    /**
     * As {@link #withBatchPlan}, for {@code fragments} that the plan of the batch engine contains, each of them.
     */
    public QueryAssertion withBatchPlanContaining(CharSequence... fragments) {
        ExpectedPlan.addAll(batchPlan.fragments, fragments);
        return this;
    }

    /**
     * As {@link #withBatchPlan}, asserting the plan of the batch engine has a match of every one of {@code patterns},
     * on top of the patterns of earlier calls.
     */
    public QueryAssertion withBatchPlanMatching(Pattern... patterns) {
        ExpectedPlan.addAll(batchPlan.patterns, patterns);
        return this;
    }

    /**
     * String-regex overload of {@link #withBatchPlanMatching(Pattern...)}.
     */
    public QueryAssertion withBatchPlanMatching(String... regexes) {
        ExpectedPlan.addAllRegexes(batchPlan.patterns, regexes);
        return this;
    }

    /**
     * As {@link #withBatchPlan}, for {@code fragments} that the plan of the batch engine contains NONE of.
     */
    public QueryAssertion withBatchPlanNotContaining(CharSequence... fragments) {
        ExpectedPlan.addAll(batchPlan.absentFragments, fragments);
        return this;
    }

    /**
     * As {@link #withBatchPlan}, asserting the plan of the batch engine equals that of {@code planQuery}.
     */
    public QueryAssertion withBatchPlanOf(CharSequence planQuery) {
        batchPlan.query = planQuery;
        return this;
    }

    /**
     * Reference SQL query that legacy can compile, used by {@link PlanOrderOracle#comparePrinted} when comparing
     * rows of a batch-only query whose own syntax legacy rejects (for example, an unsorted temporal join side).
     */
    public QueryAssertion withOrderQuery(CharSequence orderQuery) {
        this.orderQuery = orderQuery;
        return this;
    }

    /**
     * Compile the query with a specific {@link SqlCompiler} instead of one borrowed from the engine.
     * Routes the assertion through the single-factory cursor path (no {@code calculateSize()} pass).
     * Supports {@link #ddl}, {@link #timestamp}, {@link #expectSize} and {@link #noRandomAccess}.
     */
    public QueryAssertion withCompiler(SqlCompiler compiler) {
        this.compiler = compiler;
        this.overridden = true;
        return this;
    }

    /**
     * Run with a specific {@link SqlExecutionContext} instead of the construction-time one.
     */
    public QueryAssertion withContext(SqlExecutionContext context) {
        this.context = context;
        this.overridden = true;
        return this;
    }

    /**
     * Run against a specific {@link CairoEngine} instead of the construction-time one.
     */
    public QueryAssertion withEngine(CairoEngine engine) {
        this.engine = engine;
        this.overridden = true;
        return this;
    }

    /**
     * Also assert the query's execution plan (EXPLAIN output) matches {@code expectedPlan} exactly.
     * Honors {@link #noLeakCheck()} and {@link #fullFatJoins()}, under which the EXPLAIN compiles with
     * full-fat joins; cannot be combined with {@link #withCompiler}.
     */
    public QueryAssertion withPlan(CharSequence expectedPlan) {
        plan.text = expectedPlan;
        return this;
    }

    /**
     * Also assert the query's execution plan (EXPLAIN output) equals that of {@code planQuery}, another spelling of the
     * query that must compile to the same operators, such as the INNER JOIN spelling of an outer join that WHERE
     * reduces. Honors {@link #noLeakCheck()} and {@link #fullFatJoins()} for both queries; cannot be combined with
     * {@link #withCompiler}.
     */
    public QueryAssertion withPlanOf(CharSequence planQuery) {
        plan.query = planQuery;
        return this;
    }

    /**
     * Also assert the query's execution plan (EXPLAIN output) contains every one of {@code fragments}, on top of the
     * fragments of earlier calls.
     * Honors {@link #noLeakCheck()} and {@link #fullFatJoins()}, under which the EXPLAIN compiles with
     * full-fat joins; cannot be combined with {@link #withCompiler}.
     */
    public QueryAssertion withPlanContaining(CharSequence... fragments) {
        ExpectedPlan.addAll(plan.fragments, fragments);
        return this;
    }

    /**
     * Also assert the query's execution plan (EXPLAIN output) has a match of every one of {@code patterns}, on top of
     * the patterns of earlier calls. Honors {@link #noLeakCheck()} and {@link #fullFatJoins()}, under which the EXPLAIN
     * compiles with full-fat joins; cannot be combined with {@link #withCompiler}.
     */
    public QueryAssertion withPlanMatching(Pattern... patterns) {
        ExpectedPlan.addAll(plan.patterns, patterns);
        return this;
    }

    /**
     * String-regex overload of {@link #withPlanMatching(Pattern...)}.
     */
    public QueryAssertion withPlanMatching(String... regexes) {
        ExpectedPlan.addAllRegexes(plan.patterns, regexes);
        return this;
    }

    /**
     * Also assert the query's execution plan (EXPLAIN output) contains NONE of {@code fragments}, on top of the
     * fragments of earlier calls.
     * The negative counterpart of {@link #withPlanContaining}. Honors {@link #noLeakCheck()} and
     * {@link #fullFatJoins()}, under which the EXPLAIN compiles with full-fat joins; cannot be combined
     * with {@link #withCompiler}.
     */
    public QueryAssertion withPlanNotContaining(CharSequence... fragments) {
        ExpectedPlan.addAll(plan.absentFragments, fragments);
        return this;
    }

    /**
     * Run this assertion on a specific {@link QueryEngine}, bypassing per-query engine randomization
     * and restoring the execution context's previous engine once the terminal completes.
     */
    public QueryAssertion withQueryEngine(QueryEngine queryEngine) {
        this.queryEngineOverride = queryEngine;
        return this;
    }

    /**
     * The .returns() battery installs a {@link CountingSqlExecutionCircuitBreaker} as the context
     * breaker to verify that the cursor under test consults it on its own initiative (in
     * {@code hasNext()} / {@code getCursor()} / build), i.e. that the query is cancellable. The
     * harness's own auxiliary {@code calculateSize()} probes must NOT feed that counter: the default
     * (iterating) {@link RecordCursor#calculateSize} checks the breaker it is HANDED once per row, so
     * passing it the counting wrapper would satisfy the expectation for any non-empty cursor whether
     * or not the cursor itself ever checks. Hand calculateSize the underlying delegate instead; the
     * cursor's own field breaker (still the counting wrapper, installed during getCursor) keeps
     * registering genuine checks.
     */
    private static SqlExecutionCircuitBreaker uncounted(SqlExecutionCircuitBreaker breaker) {
        return breaker instanceof CountingSqlExecutionCircuitBreaker counting ? counting.getDelegate() : breaker;
    }

    private static void assertBindExceptionMatches(BindVarTuple testCase, Throwable e) {
        if (!(e instanceof FlyweightMessageContainer container)) {
            if (e instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (e instanceof Error error) {
                throw error;
            }
            throw new AssertionError(testCase.getDescription(), e);
        }
        TestUtils.assertContains(testCase.getDescription(), container.getFlyweightMessage(), testCase.getExpected());
        if (testCase.getErrorPosition() != BindVarTuple.ANY_POSITION) {
            Assert.assertEquals(testCase.getDescription(), testCase.getErrorPosition(), container.getPosition());
        }
    }

    private static void assertCalculateSize(RecordCursorFactory factory, SqlExecutionContext sqlExecutionContext) throws SqlException {
        long size;
        SqlExecutionCircuitBreaker circuitBreaker = uncounted(sqlExecutionContext.getCircuitBreaker());
        RecordCursor.Counter counter = new RecordCursor.Counter();

        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            cursor.calculateSize(circuitBreaker, counter);
            Assert.assertFalse("hasNext() returned true after calculateSize exhausted the cursor", cursor.hasNext());
            size = counter.get();
            long preComputeStateSize = cursor.preComputedStateSize();
            cursor.toTop();
            Assert.assertEquals(preComputeStateSize, cursor.preComputedStateSize());
            counter.clear();
            cursor.calculateSize(circuitBreaker, counter);
            Assert.assertFalse("hasNext() returned true after calculateSize exhausted the cursor", cursor.hasNext());
            long sizeAfterToTop = counter.get();

            Assert.assertEquals(size, sizeAfterToTop);
        }

        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            counter.clear();
            cursor.calculateSize(circuitBreaker, counter);
            long sizeAfterReopen = counter.get();

            Assert.assertEquals(size, sizeAfterReopen);
        }
    }

    private static void assertSymbolColumnThreadSafety(int numberOfIterations, int symbolColumnCount, ObjList<SymbolTable> symbolTables, int[] symbolTableKeySnapshot, String[][] symbolTableValueSnapshot) {
        final Rnd rnd = TestUtils.generateRandom(null);
        for (int i = 0; i < numberOfIterations; i++) {
            int symbolColIndex = rnd.nextInt(symbolColumnCount);
            SymbolTable symbolTable = symbolTables.getQuick(symbolColIndex);
            int max = symbolTableKeySnapshot[symbolColIndex] + 1;
            // max could be -1 meaning we have nulls; max can also be 0, meaning only one symbol value
            // basing boundary on 2 we convert -1 tp 1 and 0 to 2
            int key = rnd.nextInt(max + 1) - 1;
            String expected = symbolTableValueSnapshot[symbolColIndex][key + 1];
            TestUtils.assertEquals(expected, symbolTable.valueOf(key));
            // now test static symbol table
            if (expected != null && symbolTable instanceof StaticSymbolTable staticSymbolTable) {
                Assert.assertEquals(key, staticSymbolTable.keyOf(expected));
            }
        }
    }

    private static ApplyWal2TableJob createWalApplyJob(CairoEngine engine) {
        return new ApplyWal2TableJob(engine, 0);
    }

    private static void drainWalQueue(CairoEngine engine) {
        try (ApplyWal2TableJob walApplyJob = createWalApplyJob(engine)) {
            drainWalQueue(walApplyJob, engine);
        }
    }

    private static void drainWalQueue(ApplyWal2TableJob walApplyJob, CairoEngine engine) {
        CheckWalTransactionsJob checkWalTransactionsJob = new CheckWalTransactionsJob(engine);
        drainWalQueue0(walApplyJob);
        if (checkWalTransactionsJob.run()) {
            drainWalQueue0(walApplyJob);
        }
    }

    @SuppressWarnings("StatementWithEmptyBody")
    private static void drainWalQueue0(ApplyWal2TableJob walApplyJob) {
        while (walApplyJob.run()) ;
    }

    private static void releaseInactive(CairoEngine engine) {
        engine.releaseInactive();
        engine.releaseInactiveTableSequencers();
        engine.resetNameRegistryMemory();
        engine.getTxnScoreboardPool().clear();
        // Drain the per-workload memory-tracker pool: a tracker acquired by a
        // registered query is returned to the pool (not freed) and would
        // otherwise trip the leak checker as a retained native block.
        engine.getMemoryTrackerProvider().clear();
        // A composite-partition O3 commit returns its frames to the engine's frame pool rather
        // than freeing them; drain the pool so the pooled frames do not trip the leak checker.
        engine.getFrameFactory().clear();
        Assert.assertEquals("busy writer count", 0, engine.getBusyWriterCount());
        Assert.assertEquals("busy reader count", 0, engine.getBusyReaderCount());
    }

    static boolean isExplain(CharSequence sql) {
        final int lo = skipLeadingWhitespaceAndComments(sql);
        final int len = sql.length();
        int hi = lo;
        while (hi < len) {
            final char c = sql.charAt(hi);
            if (Character.isLetterOrDigit(c) || c == '_') {
                hi++;
            } else {
                break;
            }
        }
        return SqlKeywords.isExplainKeyword(sql.subSequence(lo, hi));
    }

    static CharSequence stripBatchReadDetails(CharSequence plan) {
        if (!hasReadModeDetail(plan)) {
            return plan;
        }
        final String str = Chars.toString(plan);
        final String[] lines = str.split("\n", -1);
        int tableEnd = -1;
        boolean hasTableHeader = false;
        for (int i = 0; i < lines.length; i++) {
            final String line = lines[i];
            if (!hasTableHeader && line.startsWith("|") && line.contains("Id |")) {
                hasTableHeader = true;
            } else if (hasTableHeader && isRuleLine(line)) {
                tableEnd = i;
            } else if (tableEnd >= 0 && line.isEmpty()) {
                break;
            }
        }
        if (tableEnd < 0 || tableEnd + 2 >= lines.length || !lines[tableEnd + 1].isEmpty()) {
            return plan;
        }
        final int detailsStart = tableEnd + 2;
        if (!isDetailSectionStart(lines[detailsStart])) {
            return plan;
        }
        int detailsEnd = detailsStart;
        while (detailsEnd < lines.length && !lines[detailsEnd].isEmpty()) {
            detailsEnd++;
        }
        final StringBuilder out = new StringBuilder(str.length());
        for (int i = 0; i <= tableEnd; i++) {
            if (i > 0) {
                out.append('\n');
            }
            out.append(lines[i]);
        }
        final StringBuilder keptDetails = new StringBuilder();
        String pendingNodePrefix = null;
        for (int i = detailsStart; i < detailsEnd; i++) {
            final String line = lines[i];
            final int dashIdx = findDetailDash(line);
            final String detailBody;
            if (dashIdx >= 0) {
                pendingNodePrefix = line.substring(0, dashIdx + 3);
                detailBody = line.substring(dashIdx + 3);
            } else {
                detailBody = line.substring(firstNonSpace(line));
            }
            if (isReadModeDetailBody(detailBody)) {
                continue;
            }
            if (!keptDetails.isEmpty()) {
                keptDetails.append('\n');
            }
            if (dashIdx >= 0) {
                keptDetails.append(line);
                pendingNodePrefix = null;
            } else if (pendingNodePrefix != null) {
                keptDetails.append(pendingNodePrefix).append(detailBody);
                pendingNodePrefix = null;
            } else {
                keptDetails.append(line);
            }
        }
        if (!keptDetails.isEmpty()) {
            out.append("\n\n").append(keptDetails);
        }
        for (int i = detailsEnd; i < lines.length; i++) {
            out.append('\n').append(lines[i]);
        }
        return out.toString();
    }

    private static int findDetailDash(String line) {
        final int len = line.length();
        if (len < 6 || line.charAt(0) != ' ' || line.charAt(1) != ' ') {
            return -1;
        }
        int i = 2;
        while (i < len && line.charAt(i) == ' ') {
            i++;
        }
        final int digitsStart = i;
        while (i < len && line.charAt(i) >= '0' && line.charAt(i) <= '9') {
            i++;
        }
        if (i == digitsStart || i + 3 > len) {
            return -1;
        }
        if (line.charAt(i) == ' ' && line.charAt(i + 1) == '-' && line.charAt(i + 2) == ' ') {
            return i;
        }
        return -1;
    }

    private static int firstNonSpace(String line) {
        int i = 0;
        final int len = line.length();
        while (i < len && line.charAt(i) == ' ') {
            i++;
        }
        return i;
    }

    private static boolean hasReadModeDetail(@Nullable CharSequence text) {
        if (text == null) {
            return false;
        }
        return Chars.indexOf(text, 0, text.length(), "read: ") >= 0
                || Chars.indexOf(text, 0, text.length(), "read after filter: ") >= 0;
    }

    private static boolean hasReadModeHint(@Nullable CharSequence sql) {
        if (sql == null) {
            return false;
        }
        final String needle = "read_mode";
        final int needleLen = needle.length();
        final int limit = sql.length() - needleLen;
        outer:
        for (int i = 0; i <= limit; i++) {
            for (int j = 0; j < needleLen; j++) {
                final char c = sql.charAt(i + j);
                final char lower = (c >= 'A' && c <= 'Z') ? (char) (c + 32) : c;
                if (lower != needle.charAt(j)) {
                    continue outer;
                }
            }
            return true;
        }
        return false;
    }

    private static boolean isConfigurationQueryEnginePinned(@Nullable CairoConfiguration config) {
        CairoConfiguration current = config;
        while (current != null) {
            if (current instanceof TestExecutionConfig execConfig && execConfig.isQueryEnginePinned()) {
                return true;
            }
            current = current instanceof CairoConfigurationWrapper wrapper ? wrapper.unwrapDelegate() : null;
        }
        return false;
    }

    private static boolean isConfigurationReadModePinned(@Nullable CairoConfiguration config) {
        CairoConfiguration current = config;
        while (current != null) {
            if (current instanceof TestExecutionConfig execConfig && execConfig.isBatchReadModePinned()) {
                return true;
            }
            current = current instanceof CairoConfigurationWrapper wrapper ? wrapper.unwrapDelegate() : null;
        }
        return false;
    }

    private static boolean isDetailSectionStart(String line) {
        return findDetailDash(line) >= 0;
    }

    private static boolean isReadModeDetailBody(String body) {
        return body.equals("read: io") || body.equals("read: direct_io") || body.startsWith("read after filter: ");
    }

    private static boolean isRuleLine(String line) {
        if (line.length() < 4) {
            return false;
        }
        for (int i = 0, n = line.length(); i < n; i++) {
            if (line.charAt(i) != '-') {
                return false;
            }
        }
        return true;
    }

    private static CharSequence jitText(CharSequence plan) {
        return JitUtil.isJitSupported() ? plan : Chars.toString(plan).replace("Async JIT", "Async");
    }

    private static void setContextQueryEngine(SqlExecutionContext executionContext, QueryEngine queryEngine) {
        if (executionContext instanceof TestSqlExecutionContext testContext) {
            testContext.setQueryEngineUnpinned(queryEngine);
        } else {
            executionContext.setQueryEngine(queryEngine);
        }
    }

    private static int skipLeadingWhitespaceAndComments(CharSequence sql) {
        final int len = sql.length();
        int i = 0;
        while (i < len) {
            final char c = sql.charAt(i);
            if (Character.isWhitespace(c)) {
                i++;
            } else if (c == '-' && i + 1 < len && sql.charAt(i + 1) == '-') {
                i += 2;
                while (i < len && sql.charAt(i) != '\n' && sql.charAt(i) != '\r') {
                    i++;
                }
            } else if (c == '/' && i + 1 < len && sql.charAt(i + 1) == '*') {
                i += 2;
                int depth = 1;
                while (i < len && depth > 0) {
                    if (i + 1 < len && sql.charAt(i) == '/' && sql.charAt(i + 1) == '*') {
                        depth++;
                        i += 2;
                    } else if (i + 1 < len && sql.charAt(i) == '*' && sql.charAt(i + 1) == '/') {
                        depth--;
                        i += 2;
                    } else {
                        i++;
                    }
                }
            } else {
                break;
            }
        }
        return i;
    }

    private static CharSequence stripQueryPlanHeader(CharSequence text) {
        return Chars.startsWith(text, "QUERY PLAN\n") ? text.subSequence("QUERY PLAN\n".length(), text.length()) : text;
    }

    private static void testStringsLong256AndBinary(RecordMetadata metadata, RecordCursor cursor) {
        Record record = cursor.getRecord();
        while (cursor.hasNext()) {
            for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                switch (ColumnType.tagOf(metadata.getColumnType(i))) {
                    case ColumnType.STRING:
                        CharSequence s = record.getStrA(i);
                        if (s != null) {
                            Assert.assertEquals(s.length(), record.getStrLen(i));
                            CharSequence b = record.getStrB(i);
                            if (b instanceof AbstractCharSequence) {
                                // AbstractCharSequence are usually mutable. We cannot have a same mutable instance for A and B
                                Assert.assertNotSame("Expected string instances to be different for getStr and getStrB", s, b);
                            }
                        } else {
                            Assert.assertNull(record.getStrB(i));
                            Assert.assertEquals(TableUtils.NULL_LEN, record.getStrLen(i));
                        }
                        break;
                    case ColumnType.BINARY:
                        BinarySequence bs = record.getBin(i);
                        if (bs != null) {
                            Assert.assertEquals(bs.length(), record.getBinLen(i));
                        } else {
                            Assert.assertEquals(TableUtils.NULL_LEN, record.getBinLen(i));
                        }
                        break;
                    case ColumnType.LONG256:
                        Long256 l1 = record.getLong256A(i);
                        Long256 l2 = record.getLong256B(i);
                        if (l1 == Long256Impl.NULL_LONG256) {
                            Assert.assertSame(l1, l2);
                        } else {
                            Assert.assertNotSame(l1, l2);
                        }
                        Assert.assertEquals(l1.getLong0(), l2.getLong0());
                        Assert.assertEquals(l1.getLong1(), l2.getLong1());
                        Assert.assertEquals(l1.getLong2(), l2.getLong2());
                        Assert.assertEquals(l1.getLong3(), l2.getLong3());
                        break;
                    default:
                        break;
                }
            }
        }
    }

    private static void testSymbolAPI(RecordMetadata metadata, RecordCursor cursor, boolean fragmentedSymbolTables) {
        IntList symbolIndexes = null;
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (ColumnType.isSymbol(metadata.getColumnType(i))) {
                if (symbolIndexes == null) {
                    symbolIndexes = new IntList();
                }
                symbolIndexes.add(i);
            }
        }

        if (symbolIndexes != null) {

            // create new symbol tables and make sure they are not the same
            // as the default ones

            ObjList<SymbolTable> clonedSymbolTables = new ObjList<>();
            ObjList<SymbolTable> originalSymbolTables = new ObjList<>();
            int[] symbolTableKeySnapshot = new int[symbolIndexes.size()];
            String[][] symbolTableValueSnapshot = new String[symbolIndexes.size()][];
            try {
                cursor.toTop();
                if (!fragmentedSymbolTables && cursor.hasNext()) {
                    for (int i = 0, n = symbolIndexes.size(); i < n; i++) {
                        final int columnIndex = symbolIndexes.getQuick(i);
                        originalSymbolTables.add(cursor.getSymbolTable(columnIndex));
                    }

                    // take a snapshot of symbol tables
                    // multiple passes over the same cursor, if not very efficient, we
                    // can swap loops around
                    int sumOfMax = 0;
                    for (int i = 0, n = symbolIndexes.size(); i < n; i++) {
                        cursor.toTop();
                        final Record rec = cursor.getRecord();
                        final int column = symbolIndexes.getQuick(i);
                        int max = -1;
                        while (cursor.hasNext()) {
                            max = Math.max(max, rec.getInt(column));
                        }
                        String[] values = new String[max + 2];
                        final SymbolTable symbolTable = cursor.getSymbolTable(column);
                        for (int k = -1; k <= max; k++) {
                            values[k + 1] = Chars.toString(symbolTable.valueOf(k));
                        }
                        symbolTableKeySnapshot[i] = max;
                        symbolTableValueSnapshot[i] = values;
                        sumOfMax += max;
                    }

                    // We grab clones after iterating through the symbol values due to
                    // the cache warm up required by Cast*ToSymbolFunctionFactory functions.
                    for (int i = 0, n = symbolIndexes.size(); i < n; i++) {
                        final int columnIndex = symbolIndexes.getQuick(i);
                        SymbolTable tab = cursor.newSymbolTable(columnIndex);
                        Assert.assertNotNull(tab);
                        clonedSymbolTables.add(tab);
                    }

                    // Now start two threads, one will be using normal symbol table,
                    // another will be using a clone. Threads will randomly check that
                    // symbol table is able to convert keys to values without problems

                    int numberOfIterations = sumOfMax * 2;
                    int symbolColumnCount = symbolIndexes.size();
                    int workerCount = 2;
                    CyclicBarrier barrier = new CyclicBarrier(workerCount);
                    SOCountDownLatch doneLatch = new SOCountDownLatch(workerCount);
                    AtomicInteger errorCount = new AtomicInteger(0);

                    // thread that is hitting clones
                    new Thread(() -> {
                        try {
                            TestUtils.await(barrier);
                            assertSymbolColumnThreadSafety(numberOfIterations, symbolColumnCount, clonedSymbolTables, symbolTableKeySnapshot, symbolTableValueSnapshot);
                        } catch (Throwable e) {
                            errorCount.incrementAndGet();
                            //noinspection CallToPrintStackTrace
                            e.printStackTrace();
                        } finally {
                            doneLatch.countDown();
                        }
                    }).start();

                    // thread that is hitting the original symbol tables
                    new Thread(() -> {
                        try {
                            TestUtils.await(barrier);
                            assertSymbolColumnThreadSafety(numberOfIterations, symbolColumnCount, originalSymbolTables, symbolTableKeySnapshot, symbolTableValueSnapshot);
                        } catch (Throwable e) {
                            errorCount.incrementAndGet();
                            //noinspection CallToPrintStackTrace
                            e.printStackTrace();
                        } finally {
                            doneLatch.countDown();
                        }
                    }).start();

                    doneLatch.await();

                    Assert.assertEquals(0, errorCount.get());
                }

                cursor.toTop();
                final Record record = cursor.getRecord();
                while (cursor.hasNext()) {
                    for (int i = 0, n = symbolIndexes.size(); i < n; i++) {
                        int column = symbolIndexes.getQuick(i);
                        SymbolTable symbolTable = cursor.getSymbolTable(column);
                        if (symbolTable instanceof StaticSymbolTable) {
                            CharSequence sym = Chars.toString(record.getSymA(column));
                            int value = record.getInt(column);
                            if (((StaticSymbolTable) symbolTable).containsNullValue() && value == ((StaticSymbolTable) symbolTable).getSymbolCount()) {
                                Assert.assertEquals(Integer.MIN_VALUE, ((StaticSymbolTable) symbolTable).keyOf(sym));
                            } else {
                                Assert.assertEquals(value, ((StaticSymbolTable) symbolTable).keyOf(sym));
                            }
                            TestUtils.assertEquals(sym, symbolTable.valueOf(value));
                        } else {
                            final int value = record.getInt(column);
                            TestUtils.assertEquals(record.getSymA(column), symbolTable.valueOf(value));
                        }
                    }
                }
            } finally {
                Misc.freeObjListIfCloseable(clonedSymbolTables);
            }
        }
    }

    private void assertBaseFactoryClass(RecordCursorFactory factory) {
        if (baseFactoryClass != null && !isBatchRelaxed()) {
            Assert.assertEquals(baseFactoryClass, factory.getBaseFactory().getClass());
        }
    }

    private RecordCursorFactory assertBindFailure(RecordCursorFactory factory, BindVarTuple testCase, SqlExecutionContext executionContext) {
        try {
            if (factory == null) {
                factory = compileSelect(executionContext);
            }
            runBindCursorToEnd(factory, testCase, executionContext);
        } catch (TableReferenceOutOfDateException e) {
            // Recompile on bind-variable type changes (e.g. batch engine invalidating a cached plan).
            Misc.free(factory);
            factory = null;
            try {
                factory = compileSelect(executionContext);
                runBindCursorToEnd(factory, testCase, executionContext);
            } catch (Throwable recompileError) {
                assertBindExceptionMatches(testCase, recompileError);
            }
        } catch (Throwable e) {
            assertBindExceptionMatches(testCase, e);
        }
        return factory;
    }

    private void runBindCursorToEnd(RecordCursorFactory factory, BindVarTuple testCase, SqlExecutionContext executionContext) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(executionContext)) {
            sink.clear();
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                TestUtils.println(record, factory.getMetadata(), sink);
            }
            Assert.fail(testCase.getDescription() + ": expected failure but the query succeeded");
        }
    }

    private void assertBindSuccess(RecordCursorFactory factory, BindVarTuple testCase, SqlExecutionContext executionContext) throws SqlException {
        final boolean randomAccess = testCase.getRandomAccessOverride() != null
                ? testCase.getRandomAccessOverride()
                : supportsRandomAccess;
        final boolean sizeExpected = testCase.getExpectSizeOverride() != null
                ? testCase.getExpectSizeOverride()
                : expectSize;
        assertTimestamp(expectedTimestamp, resolveTimestampOrder(testCase), factory, executionContext);
        assertCursor(testCase.getExpected(), factory, randomAccess, sizeExpected, sizeCanBeVariable, executionContext);
        // re-open with the same binds and reproduce the same outcome
        assertCursor(testCase.getExpected(), factory, randomAccess, sizeExpected, sizeCanBeVariable, executionContext);
        assertVariableColumns(factory, executionContext);
        assertCalculateSize(factory, executionContext);
    }

    private void assertCircuitBreakerWasChecked(CountingSqlExecutionCircuitBreaker countingCircuitBreaker) {
        if (countingCircuitBreaker != null && countingCircuitBreaker.getCheckCount() == 0) {
            Assert.fail("expected the cursor to check the execution context's circuit breaker at least once, " +
                    "but it never did, so the query is not cancellable " +
                    "(remove .expectCircuitBreakerChecks() if this cursor legitimately performs no checks) [query=`" +
                    query + "`]");
        }
    }

    private void assertColumnTypes(RecordCursorFactory factory) {
        if (expectedColumnTypes != null) {
            final RecordMetadata metadata = factory.getMetadata();
            for (int i = 0, n = expectedColumnTypes.size(); i < n; i += 2) {
                final int columnIndex = expectedColumnTypes.getQuick(i);
                Assert.assertEquals(expectedColumnTypes.getQuick(i + 1), metadata.getColumnType(columnIndex));
            }
        }
    }

    private boolean assertCursor(
            CharSequence expected,
            boolean supportsRandomAccess,
            boolean sizeExpected,
            boolean sizeCanBeVariable,
            RecordCursor cursor,
            RecordMetadata metadata,
            boolean fragmentedSymbolTables,
            SqlExecutionContext sqlExecutionContext
    ) {
        return assertCursor(
                expected,
                supportsRandomAccess,
                sizeExpected,
                sizeCanBeVariable,
                cursor,
                metadata,
                sink,
                rows,
                fragmentedSymbolTables,
                sqlExecutionContext
        );
    }

    private boolean assertCursor(
            CharSequence expected,
            boolean supportsRandomAccess,
            boolean sizeExpected,
            boolean sizeCanBeVariable,
            RecordCursor cursor,
            RecordMetadata metadata,
            StringSink sink,
            LongList rows,
            boolean fragmentedSymbolTables,
            SqlExecutionContext sqlExecutionContext
    ) {
        long cursorSizeBeforeFetch = cursor.size();
        if (expected == null) {
            Assert.assertFalse(cursor.hasNext());
            cursor.toTop();
            Assert.assertFalse(cursor.hasNext());
            return true;
        }

        CursorPrinter.println(cursor, metadata, sink, true, false);
        assertRows(expected, sink, sqlExecutionContext);
        long preComputerStateSize = cursor.preComputedStateSize();

        testSymbolAPI(metadata, cursor, fragmentedSymbolTables);
        cursor.toTop();
        Assert.assertEquals(preComputerStateSize, cursor.preComputedStateSize());
        testStringsLong256AndBinary(metadata, cursor);

        // test API where the same record is being updated by cursor
        cursor.toTop();
        Assert.assertEquals(preComputerStateSize, cursor.preComputedStateSize());
        Record record = cursor.getRecord();
        Assert.assertNotNull(record);
        sink.clear();
        CursorPrinter.println(metadata, sink);
        long count = 0;
        long cursorSize = cursor.size();
        while (cursor.hasNext()) {
            TestUtils.println(record, metadata, sink);
            count++;
        }

        final Rnd rnd = TestUtils.generateRandom(LOG);
        int skip = count > 0 && rnd.nextBoolean() ? rnd.nextInt((int) count) : 0;
        int k = 0;
        while (k < skip && cursor.hasNext()) {
            k++;
        }
        sink.clear();
        cursor.toTop();
        CursorPrinter.println(cursor, metadata, sink, true, false);
        assertRows(expected, sink, sqlExecutionContext);

        if (!sizeCanBeVariable) {
            if (sizeExpected) {
                Assert.assertTrue("Concrete cursor size expected but was -1 (remove .expectSize())", cursorSize != -1);
            } else {
                Assert.assertTrue("Invalid/undetermined cursor size expected but was " + cursorSize + " (add .expectSize())", cursorSize <= 0);
            }
        }
        if (cursorSize != -1) {
            Assert.assertEquals("Expected: counted with hasNext(), actual: cursor.size()", count, cursorSize);
            if (cursorSizeBeforeFetch != -1) {
                Assert.assertEquals("Expected: cursor size before fetch, actual: cursor size after fetch",
                        cursorSizeBeforeFetch, cursorSize);
            }
        }
        if (count > 0) {
            int countReducedToInt = (int) Math.min(Integer.MAX_VALUE, count);
            RecordCursor.Counter counter = new RecordCursor.Counter();
            cursor.toTop();
            skip = rnd.nextBoolean() ? rnd.nextInt(countReducedToInt) : 0;
            while (counter.get() < skip && cursor.hasNext()) {
                counter.inc();
            }
            SqlExecutionCircuitBreaker breaker =
                    sqlExecutionContext != null ? uncounted(sqlExecutionContext.getCircuitBreaker()) : null;
            cursor.calculateSize(breaker, counter);
            Assert.assertEquals(
                    String.format("Skip %,d then calculateSize(). Expect: as counted with hasNext(), actual: cursor.calculateSize()", skip),
                    count, counter.get());

            cursor.toTop();
            counter.set(count + 1);
            cursor.skipRows(counter, RecordCursor.UNBOUNDED_ROW_COUNT);
            Assert.assertEquals("skipRows(rowCountPlusOne) didn't leave the counter at 1", 1, counter.get());
            Assert.assertFalse("hasNext() returned true after skipRows exhausted the cursor", cursor.hasNext());

            if (count > 1) {
                skip = rnd.nextInt(countReducedToInt / 2);
                counter.set(skip);
                cursor.toTop();
                cursor.skipRows(counter, RecordCursor.UNBOUNDED_ROW_COUNT);
                Assert.assertEquals("skipRows(lessThanRowCount) didn't bring the counter to 0", 0, counter.get());
                long remaining = 0;
                String countMethod;
                if (rnd.nextBoolean()) {
                    countMethod = "calculateSize()";
                    counter.clear();
                    cursor.calculateSize(breaker, counter);
                    remaining = counter.get();
                } else {
                    countMethod = "hasNext()";
                    while (cursor.hasNext()) {
                        remaining++;
                    }
                }
                Assert.assertEquals(
                        "skipRows(lessThanRowCount) didn't leave the correct number of remaining rows." +
                                " Remaining rows counted using " + countMethod,
                        count, skip + remaining);
            }
        } else {
            cursor.toTop();
            Assert.assertFalse(cursor.hasNext());
        }

        assertRows(expected, sink, sqlExecutionContext);

        if (supportsRandomAccess) {
            cursor.toTop();
            Assert.assertEquals(preComputerStateSize, cursor.preComputedStateSize());
            sink.clear();
            rows.clear();
            while (cursor.hasNext()) {
                rows.add(record.getRowId());
            }

            final Record rec = cursor.getRecord();
            CursorPrinter.println(metadata, sink);
            for (int i = 0, n = rows.size(); i < n; i++) {
                cursor.recordAt(rec, rows.getQuick(i));
                TestUtils.println(rec, metadata, sink);
            }

            assertRows(expected, sink, sqlExecutionContext);

            sink.clear();

            final Record factRec = cursor.getRecordB();
            CursorPrinter.println(metadata, sink);
            for (int i = 0, n = rows.size(); i < n; i++) {
                cursor.recordAt(factRec, rows.getQuick(i));
                TestUtils.println(factRec, metadata, sink);
            }

            assertRows(expected, sink, sqlExecutionContext);

            // test that absolute positioning of record does not affect the state of record cursor
            if (rows.size() > 0) {
                sink.clear();

                cursor.toTop();
                Assert.assertEquals(preComputerStateSize, cursor.preComputedStateSize());
                int target = rows.size() / 2;
                CursorPrinter.println(metadata, sink);
                while (target-- > 0 && cursor.hasNext()) {
                    TestUtils.println(record, metadata, sink);
                }

                // no obliterated record with absolute positioning
                for (int i = 0, n = rows.size(); i < n; i++) {
                    cursor.recordAt(factRec, rows.getQuick(i));
                }

                // now continue normal fetch
                while (cursor.hasNext()) {
                    TestUtils.println(record, metadata, sink);
                }

                assertRows(expected, sink, sqlExecutionContext);

                // now test that cursor.hasNext() won't affect the state of recordB
                sink.clear();
                CursorPrinter.println(metadata, sink);
                cursor.toTop();
                target = rows.size() / 2;
                boolean cursorExhausted = false;
                for (int i = 0, n = target; i < n; i++) {
                    cursor.recordAt(factRec, rows.getQuick(i));
                    // intentionally calling hasNext() twice: we want to advance the cursor position,
                    // but we do *NOT* want to call it in step-lock with recordAt()
                    if (!cursorExhausted) {
                        cursorExhausted = !cursor.hasNext();
                    }
                    if (!cursorExhausted) {
                        cursorExhausted = !cursor.hasNext();
                    }
                    TestUtils.println(factRec, metadata, sink);
                }
                cursor.toTop();
                for (int i = target, n = rows.size(); i < n; i++) {
                    // in the 2nd part, we are intentionally not calling hasNext() at all
                    cursor.recordAt(factRec, rows.getQuick(i));
                    TestUtils.println(factRec, metadata, sink);
                }
                assertRows(expected, sink, sqlExecutionContext);
            }
        } else if (!isRandomAccessProbeSkipped) {
            try {
                cursor.getRecordB();
                Assert.fail();
            } catch (UnsupportedOperationException ignore) {
            }

            try {
                cursor.recordAt(record, 0);
                Assert.fail();
            } catch (UnsupportedOperationException ignore) {
            }
        }
        return false;
    }

    private void assertCursor(
            CharSequence expected,
            RecordCursorFactory factory,
            boolean supportsRandomAccess,
            boolean sizeExpected,
            boolean sizeCanBeVariable, // this means size() can either be -1 in some cases or known in others
            SqlExecutionContext sqlExecutionContext
    ) throws SqlException {
        supportsRandomAccess = resolveRandomAccess(supportsRandomAccess, factory, sqlExecutionContext);
        // under -Dquestdb.test.query.engine=batch, the batch factory's own size declaration governs
        sizeCanBeVariable |= isBatchRelaxed(sqlExecutionContext);
        boolean cursorAsserted;
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            Assert.assertEquals("supports random access (" + (factory.recordCursorSupportsRandomAccess() ? "remove" : "add") + " .noRandomAccess())", supportsRandomAccess, factory.recordCursorSupportsRandomAccess());
            cursorAsserted = assertCursor(expected, supportsRandomAccess, sizeExpected, sizeCanBeVariable, cursor, factory.getMetadata(), factory.fragmentedSymbolTables(), sqlExecutionContext);
        }

        assertFactoryMemoryUsage();

        if (cursorAsserted) {
            return;
        }

        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            testSymbolAPI(factory.getMetadata(), cursor, factory.fragmentedSymbolTables());
        }

        assertFactoryMemoryUsage();
    }

    private void assertCursorRawRecords(Record[] expected, RecordCursorFactory factory, SqlExecutionContext sqlExecutionContext, boolean expectSize) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            if (expected == null) {
                Assert.assertFalse(cursor.hasNext());
                cursor.toTop();
                Assert.assertFalse(cursor.hasNext());
                return;
            }

            final long rowsCount = cursor.size();
            if (expectSize && !isBatchRelaxed(sqlExecutionContext)) {
                Assert.assertEquals(rowsCount, expected.length);
            }

            RecordMetadata metadata = factory.getMetadata();

            testSymbolAPI(metadata, cursor, factory.fragmentedSymbolTables());
            cursor.toTop();
            testStringsLong256AndBinary(metadata, cursor);

            cursor.toTop();
            final Record record = cursor.getRecord();
            Assert.assertNotNull(record);
            int expectedRow = 0;
            while (cursor.hasNext()) {
                Assert.assertTrue("unexpected extra row at index " + expectedRow, expectedRow < expected.length);
                for (int col = 0, n = metadata.getColumnCount(); col < n; col++) {
                    switch (ColumnType.tagOf(metadata.getColumnType(col))) {
                        case ColumnType.BOOLEAN:
                            Assert.assertEquals(expected[expectedRow].getBool(col), record.getBool(col));
                            break;
                        case ColumnType.BYTE:
                            Assert.assertEquals(expected[expectedRow].getByte(col), record.getByte(col));
                            break;
                        case ColumnType.SHORT:
                            Assert.assertEquals(expected[expectedRow].getShort(col), record.getShort(col));
                            break;
                        case ColumnType.CHAR:
                            Assert.assertEquals(expected[expectedRow].getChar(col), record.getChar(col));
                            break;
                        case ColumnType.INT:
                            Assert.assertEquals(expected[expectedRow].getInt(col), record.getInt(col));
                            break;
                        case ColumnType.LONG:
                            Assert.assertEquals(expected[expectedRow].getLong(col), record.getLong(col));
                            break;
                        case ColumnType.DATE:
                            Assert.assertEquals(expected[expectedRow].getDate(col), record.getDate(col));
                            break;
                        case ColumnType.TIMESTAMP:
                            Assert.assertEquals(expected[expectedRow].getTimestamp(col), record.getTimestamp(col));
                            break;
                        case ColumnType.FLOAT:
                            Assert.assertTrue(doubleEquals(expected[expectedRow].getFloat(col), record.getFloat(col)));
                            break;
                        case ColumnType.DOUBLE:
                            Assert.assertTrue(doubleEquals(expected[expectedRow].getDouble(col), record.getDouble(col)));
                            break;
                        case ColumnType.STRING:
                            TestUtils.assertEquals(expected[expectedRow].getStrA(col), record.getStrA(col));
                            break;
                        case ColumnType.SYMBOL:
                            TestUtils.assertEquals(expected[expectedRow].getSymA(col), record.getSymA(col));
                            break;
                        case ColumnType.IPv4:
                            Assert.assertEquals(expected[expectedRow].getIPv4(col), record.getIPv4(col));
                            break;
                        case ColumnType.LONG256:
                            Long256 l1 = expected[expectedRow].getLong256A(col);
                            Long256 l2 = record.getLong256A(col);
                            Assert.assertEquals(l1.getLong0(), l2.getLong0());
                            Assert.assertEquals(l1.getLong1(), l2.getLong1());
                            Assert.assertEquals(l1.getLong2(), l2.getLong2());
                            Assert.assertEquals(l1.getLong3(), l2.getLong3());
                            break;
                        case ColumnType.BINARY:
                            TestUtils.assertEquals(expected[expectedRow].getBin(col), record.getBin(col), record.getBin(col).length());
                        default:
                            Assert.fail("Unknown column type");
                            break;
                    }
                }
                expectedRow++;
            }
            Assert.assertEquals(expected.length, expectedRow);
            if (!isBatchRelaxed(sqlExecutionContext)) {
                Assert.assertTrue((expectSize && rowsCount != -1) || (!expectSize && rowsCount == -1));
            }
            Assert.assertTrue(rowsCount == -1 || expectedRow == rowsCount);
        }
        assertFactoryMemoryUsage();
    }

    private void assertLogicalPlan(CharSequence expectedPlan) throws SqlException {
        try (SqlCompilerImpl planCompiler = new SqlCompilerImpl(engine)) {
            final CompiledQuery cq = planCompiler.compile(query, context);
            try (RecordCursorFactory ignore = cq.getRecordCursorFactory()) {
                TestUtils.assertEquals(expectedPlan, new LogicalPlanPrinter().print(planCompiler.getPlanForTesting()));
            } finally {
                cq.closeAllButSelect();
            }
        }
    }

    private void assertPlan(ExpectedPlan plan) throws SqlException {
        if (plan.isEmpty()) {
            return;
        }
        if (plan.query != null) {
            try (QuietCloseable ignored = TestExecutionMode.freezeReadMode()) {
                assertPlanChecks(plan, planOf(query), true);
            }
        } else {
            assertPlanChecks(plan, planOf(query), true);
        }
    }

    private void assertPlanChecks(ExpectedPlan plan, CharSequence actual, boolean checkText) throws SqlException {
        final boolean isBatchReadDetailsNormalized = isBatchReadDetailsNormalizable(plan);
        final CharSequence normalizedActual = isBatchReadDetailsNormalized ? stripBatchReadDetails(actual) : actual;
        if (checkText && plan.text != null) {
            final CharSequence expected = jitText(stripQueryPlanHeader(plan.text));
            if (isBatchReadDetailsNormalized && !hasReadModeDetail(expected)) {
                TestUtils.assertEquals(expected, normalizedActual);
            } else {
                TestUtils.assertEquals(expected, actual);
            }
        }
        if (plan.query != null) {
            final CharSequence referencePlan = planOf(plan.query);
            if (isBatchReadDetailsNormalized) {
                TestUtils.assertEquals(stripBatchReadDetails(referencePlan), normalizedActual);
            } else {
                TestUtils.assertEquals(referencePlan, actual);
            }
        }
        for (int i = 0, n = plan.fragments.size(); i < n; i++) {
            TestUtils.assertContains(actual, jitText(plan.fragments.getQuick(i)));
        }
        for (int i = 0, n = plan.absentFragments.size(); i < n; i++) {
            TestUtils.assertNotContains(actual, jitText(plan.absentFragments.getQuick(i)));
        }
        for (int i = 0, n = plan.patterns.size(); i < n; i++) {
            final Pattern pattern = plan.patterns.getQuick(i);
            if (!pattern.matcher(actual).find()) {
                Assert.fail("plan does not match [pattern=" + pattern + "]:\n" + actual);
            }
        }
    }

    private void assertPlanOnly() throws Exception {
        runWithQueryEngine(() -> {
            runPrepareHook();
            if (leakCheck) {
                assertMemoryLeak(() -> {
                    runDdl();
                    assertPlans();
                });
            } else {
                runDdl();
                assertPlans();
            }
        }, !batchPlan.isEmpty());
    }

    /**
     * Asserts the plan of the context's active query engine: {@link #plan} on {@link QueryEngine#LEGACY},
     * and {@link #batchPlan} when present (otherwise {@link #plan}) on {@link QueryEngine#BATCH}.
     */
    private void assertPlans() throws SqlException {
        final boolean isBatch = context.getQueryEngine() == QueryEngine.BATCH;
        assertPlan(isBatch && !batchPlan.isEmpty() ? batchPlan : plan);
    }

    private void assertExternalFactory(CharSequence expected) throws SqlException {
        // External-factory mode: assert the caller-owned factory without compiling, freeing, leak-checking,
        // or touching the shared static memory snapshot. Use caller-local scratch buffers so concurrent
        // worker threads do not race on the static sink/rows fields.
        final StringSink localSink = new StringSink();
        final LongList localRows = new LongList();
        assertBaseFactoryClass(factory);
        assertColumnTypes(factory);
        if (expectedTimestamp != null || isTimestampInferred) {
            assertTimestamp(expectedTimestamp, expectedTimestampOrder, factory, context);
        }
        if (assertExternalFactoryCursor(expected, localSink, localRows)) {
            return;
        }
        // make sure we get the same outcome when the factory creates a new cursor
        assertExternalFactoryCursor(expected, localSink, localRows);
    }

    private boolean assertExternalFactoryCursor(CharSequence expected, StringSink localSink, LongList localRows) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(context)) {
            final boolean randomAccess = resolveRandomAccess(supportsRandomAccess, factory, context);
            Assert.assertEquals("supports random access (" + (factory.recordCursorSupportsRandomAccess() ? "remove" : "add") + " .noRandomAccess())", randomAccess, factory.recordCursorSupportsRandomAccess());
            return assertCursor(
                    expected,
                    randomAccess,
                    expectSize,
                    sizeCanBeVariable || isBatchRelaxed(context),
                    cursor,
                    factory.getMetadata(),
                    localSink,
                    localRows,
                    factory.fragmentedSymbolTables(),
                    context
            );
        }
    }

    private void assertFactoryCursor(
            CharSequence expected,
            RecordCursorFactory factory,
            boolean supportsRandomAccess,
            SqlExecutionContext executionContext,
            boolean expectSize
    ) throws SqlException {
        assertCursor(expected, factory, supportsRandomAccess, expectSize, false, executionContext);
        // v Please keep this check after ^ that one.
        // Factories that have a scan order dependent on the bind variable will not test correctly.
        // See generate_series
        assertTimestamp(expectedTimestamp, expectedTimestampOrder, factory, executionContext);
        // make sure we get the same outcome when we get factory to create new cursor
        assertCursor(expected, factory, supportsRandomAccess, expectSize, false, executionContext);
        // make sure strings, binary fields and symbols are compliant with expected record behaviour
        assertVariableColumns(factory, executionContext);
    }

    private void assertFactoryMemoryUsage() {
        if (memoryUsage > -1) {
            long memAfterCursorClose = getMemUsedByFactories();
            long limit = memoryUsage + 64 * 1024;
            if (memAfterCursorClose > limit) {
                dumpMemoryUsage();
                printFactoryMemoryUsageDiff();
                Assert.fail("cursor is allowed to keep up to 64 KiB of RSS after close. This cursor kept " + (memAfterCursorClose - memoryUsage) / 1024 + " KiB.");
            }
        }
    }

    private void assertMemoryLeak(TestUtils.LeakProneCode code) throws Exception {
        engine.clear();
        TestUtils.assertMemoryLeak(() -> {
            try {
                code.run();
            } finally {
                releaseInactive(engine);
            }
        });
    }

    private void assertReturns(CharSequence expected, CharSequence expected2) throws SqlException {
        final CountingSqlExecutionCircuitBreaker countingCircuitBreaker = installCountingCircuitBreaker();
        try {
            assertReturnsBattery(expected, expected2);
        } finally {
            restoreCircuitBreaker(countingCircuitBreaker);
        }
        assertCircuitBreakerWasChecked(countingCircuitBreaker);
    }

    private void assertReturnsBattery(CharSequence expected, CharSequence expected2) throws SqlException {
        snapshotMemoryUsage();
        RecordCursorFactory factory = compileSelect();
        try {
            assertBaseFactoryClass(factory);
            assertColumnTypes(factory);
            assertTimestamp(expectedTimestamp, expectedTimestampOrder, factory, context);
            assertCursor(expected, factory, supportsRandomAccess, expectSize, sizeCanBeVariable, context);
            // make sure we get the same outcome when we get factory to create new cursor
            assertCursor(expected, factory, supportsRandomAccess, expectSize, sizeCanBeVariable, context);
            // make sure strings, binary fields and symbols are compliant with expected record behaviour
            assertVariableColumns(factory, context);

            if (ddl2 != null) {
                runMutations();
                if (engine.getConfiguration().getWalEnabledDefault()) {
                    drainWalQueue(engine);
                }
                int count = 3;
                TableReferenceOutOfDateException lastError = null;
                while (count > 0) {
                    try {
                        assertCursor(expected2, factory, supportsRandomAccess, expectSize, sizeCanBeVariable, context);
                        // and again
                        assertCursor(expected2, factory, supportsRandomAccess, expectSize, sizeCanBeVariable, context);
                        return;
                    } catch (TableReferenceOutOfDateException e) {
                        lastError = e;
                        Misc.free(factory);
                        factory = compileSelect();
                        count--;
                    }
                }
                // Every attempt saw the table reference go stale, so expected2 was never asserted.
                // Fail loudly instead of silently falling through to assertCalculateSize().
                throw new AssertionError("table reference still out of date after 3 attempts; expected2 was not asserted", lastError);
            }

            // make sure calculateSize() produces consistent result
            assertCalculateSize(factory, context);
        } finally {
            Misc.free(factory);
        }
    }

    private void assertReturnsRecords(Record[] expected, Record[] expected2) throws Exception {
        runWithQueryEngine(() -> {
            runPrepareHook();
            assertMemoryLeak(() -> {
                runDdl();
                snapshotMemoryUsage();
                RecordCursorFactory factory = compileSelect();
                try {
                    assertTimestamp(expectedTimestamp, expectedTimestampOrder, factory, context);
                    assertCursorRawRecords(expected, factory, context, expectSize);
                    // make sure we get the same outcome when we get factory to create new cursor
                    assertCursorRawRecords(expected, factory, context, expectSize);
                    assertVariableColumns(factory, context);

                    if (ddl2 != null) {
                        runMutations();
                        if (engine.getConfiguration().getWalEnabledDefault()) {
                            drainWalQueue(engine);
                        }
                        int count = 3;
                        TableReferenceOutOfDateException lastError = null;
                        while (count > 0) {
                            try {
                                assertCursorRawRecords(expected2, factory, context, expectSize);
                                // and again
                                assertCursorRawRecords(expected2, factory, context, expectSize);
                                return;
                            } catch (TableReferenceOutOfDateException e) {
                                lastError = e;
                                Misc.free(factory);
                                factory = compileSelect();
                                count--;
                            }
                        }
                        // Every attempt saw the table reference go stale, so expected2 was never asserted.
                        // Fail loudly instead of silently returning success.
                        throw new AssertionError("table reference still out of date after 3 attempts; expected2 was not asserted", lastError);
                    }
                } finally {
                    Misc.free(factory);
                }
            });
        }, true);
    }

    /**
     * Asserts that {@code actual} are the rows {@code expected}, but for what the plan leaves open on the batch engine,
     * see {@link PlanOrderOracle#comparePrinted}.
     */
    private void assertRows(CharSequence expected, CharSequence actual, @Nullable SqlExecutionContext executionContext) {
        final SqlExecutionContext activeContext = executionContext != null ? executionContext : context;
        final CharSequence oracleQuery = orderQuery != null
                ? orderQuery
                : (isBatchRelaxed(activeContext) ? query : null);
        if (oracleQuery == null || isExplain(oracleQuery) || Chars.equals(expected, actual)) {
            if (query != null && isExplain(query) && isBatchReadDetailsNormalizable(null)
                    && !hasReadModeDetail(expected)) {
                TestUtils.assertEquals(expected, stripBatchReadDetails(actual));
                return;
            }
            TestUtils.assertEquals(expected, actual);
            return;
        }
        final SqlExecutionCircuitBreaker previousBreaker = activeContext instanceof SqlExecutionContextImpl
                ? activeContext.getCircuitBreaker()
                : null;
        if (previousBreaker instanceof CountingSqlExecutionCircuitBreaker) {
            ((SqlExecutionContextImpl) activeContext).with(uncounted(previousBreaker));
        }
        try {
            new PlanOrderOracle(engine, activeContext).comparePrinted(Chars.toString(oracleQuery), expected, actual);
        } catch (SqlException e) {
            throw new AssertionError(e);
        } finally {
            if (previousBreaker instanceof CountingSqlExecutionCircuitBreaker) {
                ((SqlExecutionContextImpl) activeContext).with(previousBreaker);
            }
        }
    }

    private void assertSqlOnce(CharSequence expected) throws SqlException {
        try (SqlCompiler sqlCompiler = engine.getSqlCompiler()) {
            TestUtils.printSql(sqlCompiler, context, query, sink);
            assertRows(expected, sink, context);
        }
    }

    private void assertThrows(int errorPos, CharSequence contains, boolean fullFat) throws Exception {
        Assert.assertNotNull(contains);
        try {
            if (compiler != null) {
                assertThrowsViaCompiler(fullFat);
            } else {
                TestUtils.assertException(engine, context, fullFat, query, sink);
            }
        } catch (Throwable e) {
            if (e instanceof FlyweightMessageContainer container) {
                if (contains.isEmpty()) {
                    Assert.fail("position: " + container.getPosition() + ", message: " + e.getMessage());
                }
                TestUtils.assertContains(container.getFlyweightMessage(), contains);
                if (errorPos > -1) {
                    Assert.assertEquals(errorPos, container.getPosition());
                }
            } else {
                throw e;
            }
        }
    }

    private void assertThrowsViaCompiler(boolean fullFat) throws SqlException {
        if (fullFat) {
            compiler.setFullFatJoins(true);
        }
        try (
                RecordCursorFactory factory = CairoEngine.select(compiler, query, context);
                RecordCursor cursor = factory.getCursor(context)
        ) {
            sink.clear();
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                // ignore the output, we're looking for an error
                TestUtils.println(record, factory.getMetadata(), sink);
                sink.clear();
            }
        }
        Assert.fail("SQL statement should have failed");
    }

    private void assertTimestamp(CharSequence column, TimestampOrder order, RecordCursorFactory factory, SqlExecutionContext sqlExecutionContext) throws SqlException {
        if (isTimestampInferred) {
            if (column != null) {
                throw new IllegalStateException("inferTimestamp() cannot be combined with timestamp()/timestampAsc()/timestampDesc()");
            }
            final int timestampIdx = factory.getMetadata().getTimestampIndex();
            if (timestampIdx == -1) {
                // The factory declares no designated timestamp. With an inferred expectation there is
                // nothing to pin, so assert nothing.
                return;
            }
            final int scanDirection = factory.getScanDirection();
            if (scanDirection == RecordCursorFactory.SCAN_DIRECTION_OTHER) {
                // The row order is runtime-dependent (e.g. a bind-variable generate_series step), so we
                // cannot assert monotonicity in a fixed direction. Confirm only that the inferred column
                // exists and is of TIMESTAMP type.
                Assert.assertEquals(ColumnType.TIMESTAMP, ColumnType.tagOf(factory.getMetadata().getColumnType(timestampIdx)));
                return;
            }
            column = factory.getMetadata().getColumnName(timestampIdx);
            order = scanDirection == RecordCursorFactory.SCAN_DIRECTION_BACKWARD ? TimestampOrder.DESC : TimestampOrder.ASC;
        }
        if (column == null || column.isEmpty()) {
            int timestampIdx = factory.getMetadata().getTimestampIndex();
            if (timestampIdx != -1) {
                Assert.fail("Expected no timestamp but found " + factory.getMetadata().getColumnName(timestampIdx) + ", idx=" + timestampIdx);
            }
        } else {
            int index = factory.getMetadata().getColumnIndexQuiet(column);
            Assert.assertTrue("Column '" + column + "' can't be found in metadata", index > -1);
            final CharSequence designationQuery = orderQuery != null ? orderQuery : query;
            if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH
                    && factory.getMetadata().getTimestampIndex() == -1
                    && factory.getScanDirection() == RecordCursorFactory.SCAN_DIRECTION_OTHER
                    && designationQuery != null
                    && !isExplain(designationQuery)
                    && hasOpenDesignation(sqlExecutionContext, designationQuery)) {
                return;
            }
            boolean expectAscendingOrder = order != TimestampOrder.DESC;
            if (expectAscendingOrder) {
                try {
                    Assert.assertEquals(RecordCursorFactory.SCAN_DIRECTION_FORWARD, factory.getScanDirection());
                } catch (AssertionError e) {
                    throw new AssertionError("expected ASCENDING timestamp", e);
                }
            } else {
                try {
                    Assert.assertEquals(RecordCursorFactory.SCAN_DIRECTION_BACKWARD, factory.getScanDirection());
                } catch (AssertionError e) {
                    throw new AssertionError("expected DESCENDING timestamp", e);
                }
            }

            Assert.assertNotEquals("Expected non-negative value as timestamp index", -1, index);
            Assert.assertEquals("Timestamp column index", index, factory.getMetadata().getTimestampIndex());
            assertTimestampColumnValues(factory, sqlExecutionContext, expectAscendingOrder);
        }
    }

    private void assertTimestampColumnValues(RecordCursorFactory factory, SqlExecutionContext sqlExecutionContext, boolean isAscending) throws SqlException {
        int index = factory.getMetadata().getTimestampIndex();
        Assert.assertEquals(ColumnType.TIMESTAMP, ColumnType.tagOf(factory.getMetadata().getColumnType(index)));
        long timestamp = isAscending ? Long.MIN_VALUE : Long.MAX_VALUE;
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final Record record = cursor.getRecord();
            long c = 0;
            while (cursor.hasNext()) {
                long ts = record.getTimestamp(index);
                if ((isAscending && timestamp > ts) || (!isAscending && timestamp < ts)) {
                    StringSink error = new StringSink();
                    error.put("record # ").put(c).put(" should have ").put(isAscending ? "bigger" : "smaller").put(" (or equal) timestamp than the row before. Values prior=");
                    MicrosFormatUtils.appendDateTimeUSec(error, timestamp);
                    error.put(" current=");
                    MicrosFormatUtils.appendDateTimeUSec(error, ts);

                    Assert.fail(error.toString());
                }
                timestamp = ts;
                c++;
            }
        }
        assertFactoryMemoryUsage();
    }

    private void assertVariableColumns(RecordCursorFactory factory, SqlExecutionContext executionContext) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(executionContext)) {
            RecordMetadata metadata = factory.getMetadata();
            final int columnCount = metadata.getColumnCount();
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                for (int i = 0; i < columnCount; i++) {
                    switch (ColumnType.tagOf(metadata.getColumnType(i))) {
                        case ColumnType.STRING: {
                            CharSequence a = record.getStrA(i);
                            CharSequence b = record.getStrB(i);
                            if (a == null) {
                                Assert.assertNull(b);
                                Assert.assertEquals(TableUtils.NULL_LEN, record.getStrLen(i));
                            } else {
                                if (a instanceof AbstractCharSequence) {
                                    // AbstractCharSequence are usually mutable. We cannot have a same mutable instance for A and B
                                    Assert.assertNotSame(a, b);
                                }
                                TestUtils.assertEquals(a, b);
                                Assert.assertEquals(a.length(), record.getStrLen(i));
                            }
                            break;
                        }
                        case ColumnType.VARCHAR: {
                            Utf8Sequence a = record.getVarcharA(i);
                            Utf8Sequence b = record.getVarcharB(i);
                            if (a == null) {
                                Assert.assertNull(b);
                                Assert.assertEquals(TableUtils.NULL_LEN, record.getVarcharSize(i));
                            } else {
                                TestUtils.assertEquals(a, b);
                                Assert.assertEquals(a.size(), record.getVarcharSize(i));
                                TestUtils.assertPtrCompliance(a);
                                TestUtils.assertPtrCompliance(b);
                            }
                            break;
                        }
                        case ColumnType.BINARY: {
                            BinarySequence s = record.getBin(i);
                            if (s == null) {
                                Assert.assertEquals(TableUtils.NULL_LEN, record.getBinLen(i));
                            } else {
                                Assert.assertEquals(s.length(), record.getBinLen(i));
                            }
                            break;
                        }
                        default:
                            break;
                    }
                }
            }
        }
        assertFactoryMemoryUsage();
    }

    private void assertViaFactoryCursorBattery(CharSequence expected) throws SqlException {
        snapshotMemoryUsage();
        final CountingSqlExecutionCircuitBreaker countingCircuitBreaker = installCountingCircuitBreaker();
        try {
            if (compiler != null) {
                if (fullFatJoins) {
                    compiler.setFullFatJoins(true);
                }
                try (RecordCursorFactory factory = compileSelect(compiler)) {
                    assertFactoryCursor(expected, factory, supportsRandomAccess, context, expectSize);
                }
            } else {
                try (SqlCompiler fullFatCompiler = engine.getSqlCompiler()) {
                    fullFatCompiler.setFullFatJoins(true);
                    try (RecordCursorFactory factory = compileSelect(fullFatCompiler)) {
                        assertFactoryCursor(expected, factory, supportsRandomAccess, context, expectSize);
                    }
                }
            }
        } finally {
            restoreCircuitBreaker(countingCircuitBreaker);
        }
        assertCircuitBreakerWasChecked(countingCircuitBreaker);
    }

    private RecordCursorFactory compileSelect() throws SqlException {
        return compileSelect(context);
    }

    private RecordCursorFactory compileSelect(SqlExecutionContext activeContext) throws SqlException {
        if (compiler != null) {
            return compileSelect(compiler, activeContext);
        }
        final RecordCursorFactory factory = engine.select(query, activeContext);
        if (activeContext.getQueryEngine() == QueryEngine.BATCH) {
            // the plan holds its compiled programs in native memory until it closes, where LEGACY's functions are Java
            // objects, so what a cursor keeps counts from here
            snapshotMemoryUsage();
        }
        return factory;
    }

    private RecordCursorFactory compileSelect(SqlCompiler activeCompiler) throws SqlException {
        return compileSelect(activeCompiler, context);
    }

    private RecordCursorFactory compileSelect(SqlCompiler activeCompiler, SqlExecutionContext activeContext) throws SqlException {
        final RecordCursorFactory factory = CairoEngine.select(activeCompiler, query, activeContext);
        if (activeContext.getQueryEngine() == QueryEngine.BATCH) {
            // the plan holds its compiled programs in native memory until it closes, where LEGACY's functions are Java
            // objects, so what a cursor keeps counts from here
            snapshotMemoryUsage();
        }
        return factory;
    }

    private void dispatch(CharSequence expected, CharSequence expected2) throws Exception {
        if (factory != null) {
            if (context == null) {
                throw new IllegalStateException("external-factory mode requires withContext(...)");
            }
            if (expected2 != null) {
                throw new IllegalStateException("mutateWith(...) is not supported in external-factory mode");
            }
            if (compiler != null || ddl != null || ddlMore != null || fullFatJoins || isPlanAsserted()) {
                throw new IllegalStateException("external-factory mode supports only withContext()/withBaseFactoryClass()/columnType()/timestamp()/inferTimestamp()/noRandomAccess()/inferRandomAccess()/expectSize()/sizeMayVary()");
            }
            runWithQueryEngine(() -> assertExternalFactory(expected), false);
            return;
        }
        if (isPlanAsserted() && compiler != null) {
            throw new IllegalStateException("withPlan(...)/withPlanOf(...)/withPlanContaining(...)/withPlanNotContaining(...)/withPlanMatching(...) cannot be combined with withCompiler()");
        }
        final boolean isFactoryCursorAsserted = fullFatJoins || compiler != null;
        if (isFactoryCursorAsserted && (ddl2 != null || sizeCanBeVariable)) {
            throw new IllegalStateException("fullFatJoins()/withCompiler() cannot be combined with mutateWith()/sizeMayVary()");
        }
        runWithQueryEngine(() -> {
            runPrepareHook();
            final TestUtils.LeakProneCode body = () -> {
                runDdl();
                final boolean isBatch = context.getQueryEngine() == QueryEngine.BATCH;
                final boolean isExplainQuery = isExplain(query);
                if (isBatch && isExplainQuery && !batchPlan.isEmpty() && expected2 == null) {
                    if (batchPlan.text != null) {
                        final CharSequence normalized = jitText(stripQueryPlanHeader(batchPlan.text));
                        runQueryAssertion(isFactoryCursorAsserted, "QUERY PLAN\n" + normalized, null);
                        assertPlanChecks(batchPlan, normalized, false);
                    } else {
                        try (QuietCloseable ignored = TestExecutionMode.freezeReadMode()) {
                            final CharSequence actualPlan = planOf(query);
                            assertPlanChecks(batchPlan, actualPlan, false);
                            runQueryAssertion(isFactoryCursorAsserted, "QUERY PLAN\n" + actualPlan, null);
                        }
                    }
                    return;
                }
                runQueryAssertion(isFactoryCursorAsserted, expected, expected2);
                // selectPlanFactory() compiles the EXPLAIN with full-fat joins under fullFatJoins(), so the
                // plan describes the factory that assertViaFactoryCursorBattery() asserted
                assertPlans();
            };
            if (leakCheck) {
                assertMemoryLeak(body);
            } else {
                body.run();
            }
        }, true);
    }

    private void failsNoLeak(int errorPos, CharSequence contains) throws Exception {
        runPrepareHook();
        if (ddl != null) {
            try {
                engine.execute(ddl, context);
                runDdlMore();
                // Drain for the same reason runDdl() does: a WAL table's rows sit in the WAL until
                // applied, and a query over an empty table does not reach the failure under test.
                drainWalQueue(engine);
                assertThrows(errorPos, contains, false);
                Assert.assertEquals(0, engine.getBusyReaderCount());
                Assert.assertEquals(0, engine.getBusyWriterCount());
            } finally {
                engine.clear();
            }
            return;
        }
        assertThrows(errorPos, contains, fullFatJoins);
    }

    private CountingSqlExecutionCircuitBreaker installCountingCircuitBreaker() {
        if (!expectCircuitBreakerChecks) {
            return null;
        }
        if (!(context instanceof SqlExecutionContextImpl impl)) {
            // The check is a default, not an explicit request: a custom context exposes no way to
            // interpose on the circuit breaker, so skip the expectation instead of failing.
            return null;
        }
        if (context.getQueryEngine() == QueryEngine.BATCH && !impl.getCircuitBreaker().isThreadSafe()) {
            // the batch engine checks a copy of its own that follows such a breaker, see CursorContext
            return null;
        }
        final CountingSqlExecutionCircuitBreaker countingCircuitBreaker = new CountingSqlExecutionCircuitBreaker(impl.getCircuitBreaker());
        impl.with(countingCircuitBreaker);
        // While a DML operation is in flight the context serves its simple circuit breaker, in which
        // case with() addresses a different field than getCircuitBreaker() reads and the count would
        // be meaningless. The battery never runs in that state; fail fast if it somehow does.
        Assert.assertSame("execution context did not adopt the counting circuit breaker",
                countingCircuitBreaker, impl.getCircuitBreaker());
        return countingCircuitBreaker;
    }

    private boolean isBatchReadDetailsNormalizable(@Nullable ExpectedPlan targetPlan) {
        if (context == null || context.getQueryEngine() != QueryEngine.BATCH) {
            return false;
        }
        if (TestExecutionMode.getReadMode() == TestExecutionMode.ReadMode.MMAP) {
            return false;
        }
        if (TestExecutionMode.isReadModePinned() || TestExecutionMode.isReadModeObserved()) {
            return false;
        }
        if (engine != null && isConfigurationReadModePinned(engine.getConfiguration())) {
            return false;
        }
        if (hasReadModeHint(query)) {
            return false;
        }
        return targetPlan == null || !targetPlan.hasReadModeCheck();
    }

    /**
     * Whether legacy-only factory assertions ({@link #withBaseFactoryClass}, strict {@code supportsRandomAccess} and
     * {@link #expectSize}) are relaxed to follow the batch factory's own declarations: true only when the suite switch
     * ({@code -Dquestdb.test.query.engine=batch}) is active AND the context is on {@link QueryEngine#BATCH}. Batch-only
     * tests running under the default legacy switch keep strict factory assertions.
     */
    private boolean isBatchRelaxed() {
        return isBatchRelaxed(context);
    }

    private boolean isBatchRelaxed(@Nullable SqlExecutionContext activeContext) {
        if (activeContext == null || activeContext.getQueryEngine() != QueryEngine.BATCH) {
            return false;
        }
        if (queryEngineOverride != null) {
            return false;
        }
        return isRandomizedToBatch || TestExecutionMode.isSuiteBatchRelaxed();
    }

    private boolean isContextEngineRandomizable() {
        if (!TestExecutionMode.isRandomEngine() || TestExecutionMode.isEnginePinnedOrObserved()) {
            return false;
        }
        if (factory != null || context == null || queryEngineOverride != null) {
            return false;
        }
        if (engine != null && (engine.getConfiguration().isSqlLegacyPlannerEnabled()
                || isConfigurationQueryEnginePinned(engine.getConfiguration()))) {
            return false;
        }
        if (overridden && !(context instanceof TestSqlExecutionContext)) {
            return false;
        }
        if (baseFactoryClass != null || orderQuery != null) {
            return false;
        }
        if (!plan.isEmpty() && batchPlan.isEmpty()) {
            return false;
        }
        return query == null || !isExplain(query) || !batchPlan.isEmpty();
    }

    private boolean isPlanAsserted() {
        return !plan.isEmpty() || !batchPlan.isEmpty();
    }

    private CharSequence planOf(CharSequence sql) throws SqlException {
        final StringSink plan = new StringSink();
        try (
                RecordCursorFactory planFactory = selectPlanFactory(sql);
                RecordCursor cursor = planFactory.getCursor(context)
        ) {
            CursorPrinter.println(cursor, planFactory.getMetadata(), plan, false, false);
        }
        return plan;
    }

    private boolean hasOpenDesignation(SqlExecutionContext sqlExecutionContext, CharSequence designationQuery) throws SqlException {
        final SqlExecutionCircuitBreaker previousBreaker = sqlExecutionContext instanceof SqlExecutionContextImpl
                ? sqlExecutionContext.getCircuitBreaker()
                : null;
        if (previousBreaker instanceof CountingSqlExecutionCircuitBreaker) {
            ((SqlExecutionContextImpl) sqlExecutionContext).with(uncounted(previousBreaker));
        }
        try {
            return new PlanOrderOracle(engine, sqlExecutionContext).hasOpenDesignation(Chars.toString(designationQuery));
        } finally {
            if (previousBreaker instanceof CountingSqlExecutionCircuitBreaker) {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(previousBreaker);
            }
        }
    }

    private void requireBindsCompatible() {
        if (ddl2 != null || fullFatJoins || compiler != null || isPlanAsserted()) {
            throw new IllegalStateException(
                    "assertBinds(...) supports only ddl()/timestamp*()/expectSize()/noRandomAccess()/sizeMayVary()/noLeakCheck()/withContext()/withEngine()");
        }
    }

    private void requireFailsCompatible() {
        if (expectSize || expectedTimestamp != null || isTimestampInferred || isRandomAccessInferred || isRandomAccessProbeSkipped || ddl2 != null || !supportsRandomAccess
                || sizeCanBeVariable || isPlanAsserted()) {
            throw new IllegalStateException("fails(...)/failsWith(...) supports only ddl()/fullFatJoins()/withCompiler()/noLeakCheck()/withContext()/withEngine()");
        }
    }

    private void requireLogicalPlanCompatible() {
        if (expectSize || expectedTimestamp != null || isTimestampInferred || isRandomAccessInferred || isRandomAccessProbeSkipped || ddl2 != null || fullFatJoins
                || compiler != null || !supportsRandomAccess || sizeCanBeVariable || isPlanAsserted()) {
            throw new IllegalStateException("assertsLogicalPlan(...) supports only ddl()/noLeakCheck()/withContext()/withEngine()");
        }
    }

    private void requireMutateStepwiseCompatible() {
        if (ddl2 != null || fullFatJoins || compiler != null || isTimestampInferred || isPlanAsserted()) {
            throw new IllegalStateException(
                    "mutateStepwise(...) supports only ddl()/expectSize()/noRandomAccess()/sizeMayVary()/noLeakCheck()/withContext()/withEngine()");
        }
    }

    private void requirePlanOnlyCompatible() {
        if (expectSize || expectedTimestamp != null || isTimestampInferred || isRandomAccessInferred || isRandomAccessProbeSkipped || ddl2 != null
                || !supportsRandomAccess || sizeCanBeVariable) {
            throw new IllegalStateException("assertsPlan(...)/assertsPlanOf(...)/assertsPlanContaining(...)/assertsPlanNotContaining(...)/assertsPlanMatching(...) supports only ddl()/fullFatJoins()/noLeakCheck()/withCompiler()/withContext()/withEngine()/withPlan*()/withBatchPlan*()");
        }
    }

    private void requireRecordPathCompatible() {
        if (!leakCheck || fullFatJoins || compiler != null || isPlanAsserted() || sizeCanBeVariable || !supportsRandomAccess || isRandomAccessInferred || isRandomAccessProbeSkipped || overridden) {
            throw new IllegalStateException("returnsRecords(...) supports only ddl()/timestamp()/mutateWith()/expectSize()");
        }
    }

    private void requireSingleShotCompatible() {
        if (expectSize || expectedTimestamp != null || isTimestampInferred || isRandomAccessInferred || isRandomAccessProbeSkipped || ddl2 != null || fullFatJoins || compiler != null || isPlanAsserted() || !supportsRandomAccess || sizeCanBeVariable) {
            throw new IllegalStateException("returnsOnce(...) supports only ddl()/noLeakCheck()/withContext()/withEngine()");
        }
    }

    private boolean resolveRandomAccess(boolean supportsRandomAccess, RecordCursorFactory factory, @Nullable SqlExecutionContext activeContext) {
        if (isRandomAccessInferred) {
            if (!supportsRandomAccess) {
                throw new IllegalStateException("inferRandomAccess() cannot be combined with noRandomAccess()/supportsRandomAccess(false)");
            }
            return factory.recordCursorSupportsRandomAccess();
        }
        // under -Dquestdb.test.query.engine=batch, the batch factory's own declaration governs
        return isBatchRelaxed(activeContext) ? factory.recordCursorSupportsRandomAccess() : supportsRandomAccess;
    }

    private TimestampOrder resolveTimestampOrder(BindVarTuple testCase) {
        if (testCase.getOrder() == BindVarTuple.Order.INHERIT) {
            return expectedTimestampOrder;
        }
        return testCase.getOrder() == BindVarTuple.Order.ASC ? TimestampOrder.ASC : TimestampOrder.DESC;
    }

    private void restoreCircuitBreaker(CountingSqlExecutionCircuitBreaker countingCircuitBreaker) {
        if (countingCircuitBreaker != null) {
            ((SqlExecutionContextImpl) context).with(countingCircuitBreaker.getDelegate());
        }
    }

    private void runBinds(ObjList<BindVarTuple> cases) throws SqlException {
        runDdl();
        snapshotMemoryUsage();
        final BindVariableService bindVariableService = context.getBindVariableService();
        // Seed bind-variable types from the first success case before compiling: the compiler rejects an
        // undefined NAMED bind (:name), unlike an indexed one ($1). The per-case loop below re-clears and
        // re-applies binds for each value, so this initial assignment only establishes compile-time types.
        for (int i = 0, n = cases.size(); i < n; i++) {
            if (!cases.getQuick(i).isExpectedToFail()) {
                bindVariableService.clear();
                cases.getQuick(i).getBinds().assignBindVariables(bindVariableService);
                break;
            }
        }
        RecordCursorFactory factory = compileSelect();
        try {
            for (int i = 0, n = cases.size(); i < n; i++) {
                final BindVarTuple testCase = cases.getQuick(i);
                // A case may execute under its own context (with its own bind service) to verify the
                // factory reads binds from the execution context; otherwise it uses the chain context.
                final SqlExecutionContext caseContext = testCase.getExecutionContext() != null
                        ? testCase.getExecutionContext()
                        : context;
                caseContext.getBindVariableService().clear();
                testCase.getBinds().assignBindVariables(caseContext.getBindVariableService());
                if (testCase.isExpectedToFail()) {
                    factory = assertBindFailure(factory, testCase, caseContext);
                } else {
                    try {
                        if (factory == null) {
                            factory = compileSelect(caseContext);
                        }
                        try {
                            assertBindSuccess(factory, testCase, caseContext);
                        } catch (TableReferenceOutOfDateException e) {
                            Misc.free(factory);
                            factory = null;
                            factory = compileSelect(caseContext);
                            assertBindSuccess(factory, testCase, caseContext);
                        }
                    } catch (AssertionError e) {
                        // Tag generic per-cursor assertions (size, random access, row data) with the
                        // offending case, so a failure names the tuple instead of just the symptom.
                        throw new AssertionError(
                                "bind-variable case #" + i + " (" + testCase.getDescription() + "): " + e.getMessage(), e);
                    }
                }
            }
        } finally {
            Misc.free(factory);
        }
    }

    private void runDdl() throws SqlException {
        if (ddl != null) {
            engine.execute(ddl, context);
            runDdlMore();
            // Drain unconditionally: a table created with an explicit WAL keyword is WAL even when
            // walEnabledDefault is false (the test-harness default), so its inserts stay in the WAL
            // until applied. drainWalQueue() is a no-op when nothing is pending.
            drainWalQueue(engine);
        }
    }

    private void runDdlMore() throws SqlException {
        if (ddlMore != null) {
            for (int i = 0, n = ddlMore.size(); i < n; i++) {
                engine.execute(ddlMore.getQuick(i), context);
            }
        }
    }

    private void runMutationSteps(ObjList<MutationStep> steps) throws SqlException {
        runDdl();
        snapshotMemoryUsage();
        try (RecordCursorFactory factory = compileSelect()) {
            for (int i = 0, n = steps.size(); i < n; i++) {
                final MutationStep step = steps.getQuick(i);
                engine.execute(step.getMutation(), context);
                drainWalQueue(engine);
                assertCursor(step.getExpected(), factory, supportsRandomAccess, expectSize, sizeCanBeVariable, context);
            }
        }
    }

    private void runMutations() throws SqlException {
        engine.execute(ddl2, context);
        if (ddl2More != null) {
            for (int i = 0, n = ddl2More.size(); i < n; i++) {
                engine.execute(ddl2More.getQuick(i), context);
            }
        }
    }

    private void runPrepareHook() {
        if (prepareHook != null) {
            prepareHook.run();
        }
    }

    private void runQueryAssertion(boolean isFactoryCursorAsserted, CharSequence expected, CharSequence expected2) throws SqlException {
        if (isFactoryCursorAsserted) {
            assertViaFactoryCursorBattery(expected);
        } else {
            assertReturns(expected, expected2);
        }
    }

    private void runWithQueryEngine(TestUtils.LeakProneCode action, boolean isEngineRandomizable) throws Exception {
        final SqlExecutionContext activeContext = context;
        if (activeContext == null) {
            try {
                action.run();
            } catch (AssertionError e) {
                throw TestExecutionMode.annotateFailure(e);
            }
            return;
        }
        final QueryEngine previousEngine = activeContext.getQueryEngine();
        final QueryEngine targetEngine;
        final boolean isDrawnToBatch;
        if (queryEngineOverride != null) {
            targetEngine = queryEngineOverride;
            isDrawnToBatch = false;
        } else if (isEngineRandomizable && isContextEngineRandomizable()) {
            targetEngine = TestExecutionMode.drawQueryEngine();
            isDrawnToBatch = targetEngine == QueryEngine.BATCH;
        } else {
            targetEngine = previousEngine;
            isDrawnToBatch = false;
        }
        TestExecutionMode.beginQueryContext(targetEngine);
        final boolean isChanged = targetEngine != previousEngine;
        final boolean isPreviouslyRandomized = this.isRandomizedToBatch;
        this.isRandomizedToBatch = isDrawnToBatch;
        if (isChanged) {
            setContextQueryEngine(activeContext, targetEngine);
        }
        try {
            action.run();
        } catch (AssertionError e) {
            throw TestExecutionMode.annotateFailure(e);
        } finally {
            this.isRandomizedToBatch = isPreviouslyRandomized;
            if (isChanged) {
                setContextQueryEngine(activeContext, previousEngine);
            }
        }
    }

    /**
     * The factory that returns the plan of {@code sql}, or the plan that {@code sql} asks for where it is an EXPLAIN.
     */
    private RecordCursorFactory selectPlanFactory(CharSequence sql) throws SqlException {
        final CharSequence explainSql = isExplain(sql) ? sql : "EXPLAIN " + sql;
        if (compiler != null) {
            if (fullFatJoins) {
                compiler.setFullFatJoins(true);
            }
            return CairoEngine.select(compiler, explainSql, context);
        }
        if (fullFatJoins) {
            try (SqlCompiler fullFatCompiler = engine.getSqlCompiler()) {
                fullFatCompiler.setFullFatJoins(true);
                return CairoEngine.select(fullFatCompiler, explainSql, context);
            }
        }
        return engine.select(explainSql, context);
    }

    protected static void dumpMemoryUsage() {
        for (int i = MemoryTag.MMAP_DEFAULT; i < MemoryTag.SIZE; i++) {
            LOG.info().$(MemoryTag.nameOf(i)).$(": ").$(Unsafe.getMemUsedByTag(i)).$();
        }
    }

    static {
        for (int i = 0; i < MemoryTag.SIZE; i++) {
            FACTORY_TAGS[i] = !Chars.startsWith(MemoryTag.nameOf(i), "MMAP");
        }

        FACTORY_TAGS[MemoryTag.NATIVE_O3] = false;
        FACTORY_TAGS[MemoryTag.NATIVE_JOIN_MAP] = false;
        FACTORY_TAGS[MemoryTag.NATIVE_OFFLOAD] = false;
        FACTORY_TAGS[MemoryTag.NATIVE_SAMPLE_BY_LONG_LIST] = false;
        FACTORY_TAGS[MemoryTag.NATIVE_TABLE_READER] = false;
        FACTORY_TAGS[MemoryTag.NATIVE_SYMBOL_CACHE] = false;
        FACTORY_TAGS[MemoryTag.NATIVE_TABLE_WRITER] = false;
        FACTORY_TAGS[MemoryTag.NATIVE_IMPORT] = false;
        FACTORY_TAGS[MemoryTag.NATIVE_PARALLEL_IMPORT] = false;
        FACTORY_TAGS[MemoryTag.NATIVE_REPL] = false;
        FACTORY_TAGS[MemoryTag.NATIVE_INDEX_READER] = false;
        FACTORY_TAGS[MemoryTag.NATIVE_TABLE_WAL_WRITER] = false;
        // belongs to the compiled query, as the functions of the row engine do, and not to its cursor
        FACTORY_TAGS[MemoryTag.NATIVE_QUERY_PROGRAM] = false;
    }

    // Expected designated-timestamp scan order, set by timestamp()/timestampAsc()/timestampDesc().
    private enum TimestampOrder {ASC, DESC}

    /**
     * What a test expects of the plan of one engine.
     */
    private static final class ExpectedPlan {
        private final ObjList<CharSequence> absentFragments = new ObjList<>();
        private final ObjList<CharSequence> fragments = new ObjList<>();
        private final ObjList<Pattern> patterns = new ObjList<>();
        // another spelling of the query, which has the same plan
        private CharSequence query;
        private CharSequence text;

        @SafeVarargs
        private static <T> void addAll(ObjList<T> list, T... items) {
            for (T item : items) {
                if (item != null) {
                    list.add(item);
                }
            }
        }

        private static void addAllRegexes(ObjList<Pattern> list, String... regexes) {
            for (String regex : regexes) {
                if (regex != null) {
                    list.add(Pattern.compile(regex));
                }
            }
        }

        private boolean isEmpty() {
            return text == null && query == null && fragments.size() == 0 && absentFragments.size() == 0 && patterns.size() == 0;
        }

        private boolean hasReadModeCheck() {
            for (int i = 0, n = fragments.size(); i < n; i++) {
                if (hasReadModeDetail(fragments.getQuick(i))) {
                    return true;
                }
            }
            for (int i = 0, n = absentFragments.size(); i < n; i++) {
                if (hasReadModeDetail(absentFragments.getQuick(i))) {
                    return true;
                }
            }
            for (int i = 0, n = patterns.size(); i < n; i++) {
                if (hasReadModeDetail(patterns.getQuick(i).pattern())) {
                    return true;
                }
            }
            return false;
        }
    }
}
