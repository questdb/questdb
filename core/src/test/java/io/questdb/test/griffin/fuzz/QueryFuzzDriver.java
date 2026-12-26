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
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TextPlanSink;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.log.LogRecord;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.fuzz.expr.BindContext;
import org.junit.Assert;

import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;
import java.nio.file.Paths;
import java.util.Locale;
import java.util.function.Consumer;
import java.util.regex.Matcher;

/**
 * Shared query campaign over caller-owned tables and a quiescent writer pool.
 */
public final class QueryFuzzDriver {
    // Per-constant chance, in percent, of substituting a bindable literal
    // with a bind variable inside the bind variant.
    private static final int CONSTANT_BIND_PROBABILITY_PCT = 50;
    // Share of the fused on/off axis's completed comparisons (the pivot compiled and ran) that a
    // working planner runs on the fused hash join GROUP BY, as runFuzz's guard models it. The share
    // is well below 100% because the generator sends a minority of its queries through features the
    // fused planner refuses, and a RIGHT join takes the fused plan only under the conditions that
    // HashJoinGroupByClause describes. One of them, a build table that holds no more rows than the
    // preserved one, holds for about half of the table pairs, because a run's tables differ in size
    // (see FuzzConfig.getTableRows()). Twenty-five default runs, each on its own random schema,
    // measured 33% over 540 completed comparisons, with per-run shares from 12% to 56% over 11 to 31
    // comparisons that scatter around the mean as binomial draws do; fifteen 40_000-query runs
    // measured 29% to 35% over about 900 comparisons each. The baseline sits below the measured
    // share, so that a small drift in the generator's mix does not raise the guard's false-alarm
    // rate.
    private static final double FUSED_SHARE_BASELINE = 0.3;
    // Chance, at FUSED_SHARE_BASELINE, that a run's fused count falls low enough for runFuzz's guard
    // to fail it. The guard tests the exact binomial tail rather than a fixed percentage floor: an
    // old 15% floor failed about one run in 3_000 at the share measured then, and CI ran into it
    // with 2 fused of 26. The tail fails a run at the measured share less than three times in a
    // million, still fails every guarded run of a planner that stops fusing (0.7^33 = 7.7e-6 at the
    // smallest guarded sample, MIN_FUSED_AXIS_COMPARISONS_FOR_SHARE_GUARD), and on a 40_000-query
    // soak of about 900 comparisons fails a share of about 23% or less.
    private static final double FUSED_SHARE_FALSE_ALARM = 1e-5;
    private static final Log LOG = LogFactory.getLog(QueryFuzzDriver.class);
    // Lowest share, in percent, of a shape's differential queries that must actually run rather
    // than be skipped on an expected error. Skips are normal - a fuzzed expression can overflow, a
    // cast can be inconvertible - and how often they happen swings with the randomly generated
    // tables, so this only catches a generator that has stopped producing compilable SQL at all:
    // without it, a shape whose SQL drifts out of step with the engine leaves the run green with
    // every one of its queries counted as skipped. Over a 1500-query run the shapes land between
    // 66% (GROUP BY, WINDOW) and 100% (posting index) accepted, so 25% leaves wide headroom; read
    // the per-shape line runFuzz logs to see where a shape actually sits.
    private static final int MIN_ACCEPTED_PCT_PER_SHAPE = 25;
    // Fault-injected queries a run needs before runFuzz asserts that at least one
    // fault actually fired. Below this count a zero-fire run is a small-sample
    // artifact (a fault arms at a random trigger point and a short query can run
    // fewer ops than the trigger, so it never bites); at or above it, zero fired
    // means the injector is disarmed. A default run injects ~15 (100 queries at a
    // 15% fault probability), so the floor holds for every unshrunk run.
    private static final int MIN_FAULT_QUERIES_FOR_FIRE_FLOOR = 5;
    // Fault queries of ONE type a run needs before runFuzz holds that type to its own fire floor.
    // Higher than the aggregate floor because a per-type zero-fire run is far likelier by chance:
    // measured per-arm fire rates run 49-88% by type, so at a pessimistic 30% it takes 20 arms for
    // an all-miss run to drop below 1e-3. See the guard in runFuzz.
    private static final int MIN_FAULT_QUERIES_PER_TYPE_FOR_FIRE_FLOOR = 20;
    // Completed comparisons of the fused on/off axis from which run()'s guard holds a run to
    // FUSED_SHARE_BASELINE: the smallest sample, MIN_SHAPE_QUERIES_FOR_ACCEPT_FLOOR or more, on
    // which a planner that fuses none of them fails. At the 30% baseline that is 33
    // (0.7^32 = 1.1e-5 passes, 0.7^33 = 7.7e-6 fails). Below it no fused count can fail the run,
    // so run() logs the run as not guarded.
    static final int MIN_FUSED_AXIS_COMPARISONS_FOR_SHARE_GUARD = minFusedAxisComparisonsForShareGuard();
    // Differential queries a run needs before runFuzz asserts that a shape it could draw generated
    // at least one query. The rarest such shape takes ~4% of the differential queries, so at this
    // sample size an all-miss run sits below 1e-8; under it a zero is small-sample noise and
    // runFuzz only logs. FuzzConfig's default budget leaves ~850 differential queries after fault
    // injection takes its cut, so CI always guards. This floor is about the budget only: a shape
    // whose per-run precondition the run never met is exempt whatever the budget, which
    // describeUngeneratableShape decides.
    private static final int MIN_QUERIES_FOR_ZERO_GUARD = 500;
    // Differential queries a shape needs before runFuzz holds it to MIN_ACCEPTED_PCT_PER_SHAPE.
    // Below this count the accepted rate is too noisy to assert on. FuzzConfig's default budget is
    // sized so every shape the run can draw clears this - at the old 100-query default only
    // SAMPLE_BY did, leaving the guard dormant for the other eight shapes. runFuzz logs any shape
    // that still falls short, so a generator that goes rare cannot silently stop being guarded; it
    // is logged rather than asserted because the rarest shape draws ~3.4% of a run, which at the
    // default budget dips under the floor often enough by chance alone to make an assertion flaky.
    // A shape that generated nothing at all is a different case and MIN_QUERIES_FOR_ZERO_GUARD
    // guards it: no budget lifts POSTING off zero, because it needs the run's random schema to
    // carry a posting-indexed SYMBOL.
    static final int MIN_SHAPE_QUERIES_FOR_ACCEPT_FLOOR = 25;
    // Share of the parallel join axis's completed comparisons that a working planner runs on the
    // parallel hash join, as run()'s guard models it. The share is below 100% because the
    // generator sends a minority of its queries through inputs the operator refuses, LIMIT barriers
    // and sorted right inputs, and the optimiser keeps the ordinary plan for some filters and for an
    // INNER join of a whole table with a filtered one, whose serial join may switch the input it
    // hashes. Four 20_000-query runs measured 60% to 66% over 429 to 598 comparisons each, and six
    // under questdb.fuzz.equijoin.focus 60% to 64% over 5_259 to 5_640. The baseline sits well below
    // that, and the guard fails a run with the fused axis's false-alarm rate,
    // FUSED_SHARE_FALSE_ALARM, while it still fails every guarded run of a planner that stops
    // running the operator (0.5^25 = 3e-8 at the smallest guarded sample).
    private static final double PARALLEL_JOIN_SHARE_BASELINE = 0.5;
    // Per-query chance, in percent, of generating a bind-variable variant.
    private static final int QUERY_BIND_PROBABILITY_PCT = 20;
    private static final int SERIAL_PROBABILITY_PCT = 5;
    // Share of the comparisons that ran the parallel hash join in which the operator stacked two
    // joins or more, as run()'s guard models it. About half of the equi-join queries are stars,
    // and the operator stacks a star's later join unless the join keeps the ordinary plan: a
    // snowflake key, an input that exposes no page frames, a residual the workers cannot run. The
    // runs that PARALLEL_JOIN_SHARE_BASELINE describes measured 33% to 40% over 281 to 360 operator
    // runs each, and the focused ones 32% to 37% over 3_191 to 3_559. The baseline sits below that,
    // and the guard fails a run with the fused axis's false-alarm rate, while it fails a planner that
    // stops stacking from 33 operator runs on (0.7^33 = 7.7e-6), which a default run of 1_000 queries
    // reaches only now and then and a large run always.
    private static final double STACKED_SHARE_BASELINE = 0.3;

    private QueryFuzzDriver() {
    }

    /**
     * Runs the campaign with no runner setup and returns its runner. Callers outside this module,
     * such as Enterprise's fuzz tests, use this overload.
     */
    public static QueryRunner run(CairoEngine engine, SqlExecutionContext sqlExecutionContext, FuzzConfig config, Rnd rnd,
                                  ObjList<FuzzTable> tables, String queryWorkerNamePrefix, Phase phase, Consumer<Rnd> querySetup) throws Exception {
        return run(engine, sqlExecutionContext, config, rnd, tables, queryWorkerNamePrefix, phase, querySetup, runner -> {
        });
    }

    /**
     * Runs the campaign and returns its runner, whose counters tell what the run met. The runner
     * setup runs once, on the runner, before the first query.
     */
    public static QueryRunner run(CairoEngine engine, SqlExecutionContext sqlExecutionContext, FuzzConfig config, Rnd rnd,
                                  ObjList<FuzzTable> tables, String queryWorkerNamePrefix, Phase phase, Consumer<Rnd> querySetup,
                                  Consumer<QueryRunner> runnerSetup) throws Exception {
        for (int i = 0; i < tables.size(); i++) {
            logSchema(tables.getQuick(i), config.getTableRows(i));
            if (tables.getQuick(i).getShadow() != null) {
                logSchema(tables.getQuick(i).getShadow(), config.getTableRows(i));
            }
        }
        QueryRunner runner = new QueryRunner(
                engine,
                sqlExecutionContext,
                config.isDiffJitEnabled(),
                config.isDiffShadowEnabled(),
                config.isDiffFusedEnabled(),
                config.isDiffParallelJoinEnabled(),
                config.isDiffStreamEnabled(),
                config.isDiffMapPageEnabled() ? AbstractCairoTest.staticOverrides : null,
                AbstractCairoTest.staticOverrides,
                config.isVerifyCursorEnabled(),
                tables,
                queryWorkerNamePrefix
        );
        runnerSetup.accept(runner);
        // Snapshot the parallel-execution flags so the per-query serial
        // override can restore them. Snapshotting once outside the loop also
        // preserves any global override the user passed via system properties.
        // HORIZON JOIN, WINDOW JOIN and the fused hash join GROUP BY must be
        // included: without them the serial control arm still runs those joins
        // in parallel, defeating the determinism the serial arm exists to
        // provide. isParallelHashJoinGroupByEnabled() also requires parallel
        // GROUP BY and query workers, both on at this point, so the snapshot
        // reads the context's own flag.
        final boolean savedParallelFilter = sqlExecutionContext.isParallelFilterEnabled();
        final boolean savedParallelGroupBy = sqlExecutionContext.isParallelGroupByEnabled();
        final boolean savedParallelHashJoin = sqlExecutionContext.isParallelHashJoinEnabled();
        final boolean savedParallelHashJoinGroupBy = sqlExecutionContext.isParallelHashJoinGroupByEnabled();
        final boolean savedParallelHorizonJoin = sqlExecutionContext.isParallelHorizonJoinEnabled();
        final boolean savedParallelReadParquet = sqlExecutionContext.isParallelReadParquetEnabled();
        final boolean savedParallelTopK = sqlExecutionContext.isParallelTopKEnabled();
        final boolean savedParallelWindowJoin = sqlExecutionContext.isParallelWindowJoinEnabled();
        int bindGen = 0;
        int faultGen = 0;
        int skipped = 0;
        int serial = 0;
        int spellingGen = 0;
        // Per-shape differential-query counts, so a generator that emits nothing the engine can
        // compile cannot hide behind the aggregate (see MIN_ACCEPTED_PCT_PER_SHAPE). Fault queries
        // run a different oracle and are left out of both counts.
        final int[] generatedByShape = new int[QueryShape.values().length];
        final int[] skippedByShape = new int[QueryShape.values().length];
        final int[] comparedByShape = new int[QueryShape.values().length];
        ObjList<QueryRunner.Result> failures = new ObjList<>();
        int budget = phase == Phase.FAULTS
                ? Math.max(1, config.getNumQueries() * config.getFaultProbabilityPct() / 100)
                : config.getNumQueries();
        // True when the run injects faults at all.
        final boolean isFaultPhase = phase == Phase.FAULTS || (phase == Phase.MIXED && config.isFaultInjectionEnabled());
        try (BufferedWriter dump = openDump(config.getDumpPath())) {
            for (int q = 0; q < budget; q++) {
                querySetup.accept(rnd);
                // Decide fault injection before generation so a FUNCTION fault can
                // ask the generator to emit the fault function. Drawn from the
                // seeded rnd, so replay reproduces the choice.
                FaultType faultType = (phase == Phase.FAULTS || (phase == Phase.MIXED && config.isFaultInjectionEnabled() && rnd.nextInt(100) < config.getFaultProbabilityPct()))
                        ? runner.chooseFaultType(rnd)
                        : null;
                boolean injectFaultFn = faultType == FaultType.FUNCTION;
                long preGenS0 = rnd.getSeed0();
                long preGenS1 = rnd.getSeed1();
                GeneratedQuery query = QueryGenerator.generate(rnd, tables, null, injectFaultFn, config.isWindowEnabled(), config.isLatestOnEnabled(), config.isHorizonJoinEnabled(), config.isWindowJoinEnabled(), config.isHashJoinEnabled(), config.isSetOperationEnabled(), config.isGroupingSetsEnabled(), config.isEquiJoinEnabled(), config);
                QueryRunner.Result result;
                if (faultType != null) {
                    // Fault queries use a crash-and-recover oracle, not the
                    // differential one, so they skip the bind/serial variants.
                    faultGen++;
                    dumpQuery(dump, query);
                    // With the knob on, all fault types run under parallel SQL
                    // execution so the parallel filter / GROUP BY / top-K reduce
                    // error paths get exercised. The writer pool is halted for the
                    // whole query loop, so no background job competes: FUNCTION is
                    // data-scoped, FILE is scoped to the query execution, and
                    // MALLOC's process-global RSS ceiling can only be tripped by the
                    // query's own allocations.
                    boolean runFaultParallel = config.isParallelFaultEnabled();
                    LOG.info().$("fuzz fault (").$(faultType.name()).$(runFaultParallel ? ", parallel" : ", serial").$("): ").$safe(query.sql()).$();
                    if (!runFaultParallel) {
                        sqlExecutionContext.setParallelFilterEnabled(false);
                        sqlExecutionContext.setParallelGroupByEnabled(false);
                        sqlExecutionContext.setParallelHashJoinEnabled(false);
                        sqlExecutionContext.setParallelHashJoinGroupByEnabled(false);
                        sqlExecutionContext.setParallelHorizonJoinEnabled(false);
                        sqlExecutionContext.setParallelReadParquetEnabled(false);
                        sqlExecutionContext.setParallelTopKEnabled(false);
                        sqlExecutionContext.setParallelWindowJoinEnabled(false);
                    }
                    final boolean isPressured = query.shape() == QueryShape.EQUI_JOIN;
                    applyParallelJoinPressure(sqlExecutionContext, config, isPressured);
                    try {
                        result = runner.runFault(query, faultType, rnd, runFaultParallel);
                        // A query that its own fault left whole also runs under a cancellation,
                        // which draws nothing from the run's generator. A cancelled query that
                        // fails the fault's oracle fails the run; any other outcome leaves the
                        // result of the query's own fault as it is.
                        if (!result.isFailed() && !result.isSkipped() && runner.isFaultTypeAvailable(FaultType.CANCEL)) {
                            final QueryRunner.Result cancelResult = runner.runCancelFault(query, runFaultParallel);
                            if (cancelResult.isFailed()) {
                                result = cancelResult;
                            }
                        }
                    } finally {
                        if (isPressured) {
                            applyParallelJoinPressure(sqlExecutionContext, config, false);
                        }
                        if (!runFaultParallel) {
                            sqlExecutionContext.setParallelFilterEnabled(savedParallelFilter);
                            sqlExecutionContext.setParallelGroupByEnabled(savedParallelGroupBy);
                            sqlExecutionContext.setParallelHashJoinEnabled(savedParallelHashJoin);
                            sqlExecutionContext.setParallelHashJoinGroupByEnabled(savedParallelHashJoinGroupBy);
                            sqlExecutionContext.setParallelHorizonJoinEnabled(savedParallelHorizonJoin);
                            sqlExecutionContext.setParallelReadParquetEnabled(savedParallelReadParquet);
                            sqlExecutionContext.setParallelTopKEnabled(savedParallelTopK);
                            sqlExecutionContext.setParallelWindowJoinEnabled(savedParallelWindowJoin);
                        }
                    }
                } else {
                    generatedByShape[query.shape().ordinal()]++;
                    // Regenerate the same query in plain spelling for the spelling axis. The
                    // rewind makes the second call draw the same rnd ops as the first, so the
                    // trees match and rnd ends where the first call left it; the assertion
                    // catches a generator that draws differently under a non-null BindContext.
                    final long postGenS0 = rnd.getSeed0();
                    final long postGenS1 = rnd.getSeed1();
                    rnd.reset(preGenS0, preGenS1);
                    final String spellingSql = QueryGenerator.generate(rnd, tables, BindContext.plainSpelling(), injectFaultFn, config.isWindowEnabled(), config.isLatestOnEnabled(), config.isHorizonJoinEnabled(), config.isWindowJoinEnabled(), config.isHashJoinEnabled(), config.isSetOperationEnabled(), config.isGroupingSetsEnabled(), config.isEquiJoinEnabled(), config).sql();
                    Assert.assertTrue(
                            "plain spelling drew a different rnd stream for: " + query.sql(),
                            rnd.getSeed0() == postGenS0 && rnd.getSeed1() == postGenS1
                    );
                    if (!spellingSql.equals(query.sql())) {
                        query = query.withSpelling(spellingSql);
                        spellingGen++;
                    }
                    // With small probability, regenerate the same query with a
                    // BindContext threaded through so a fraction of bindable
                    // typed constants emit as ?::TYPE bind variables. The Rnd
                    // is rewound to the pre-literal state so the tree shape
                    // matches; the BindContext gets its own derived Rnd so the
                    // bind/no-bind decisions are deterministic per seed.
                    //
                    // Determinism invariant: the second QueryGenerator.generate()
                    // call must draw the same number and order of rnd ops as the
                    // first. The two calls only differ in whether they consult
                    // the BindContext (which uses its own seeded Rnd), so adding
                    // any rnd operation to the bind path - or skipping one on
                    // the literal path - desynchronises the two trees and the
                    // shapes will diverge. Take care when modifying any code
                    // reachable from QueryGenerator.generate().
                    if (rnd.nextInt(100) < QUERY_BIND_PROBABILITY_PCT) {
                        long bindS0 = rnd.nextLong();
                        long bindS1 = rnd.nextLong();
                        rnd.reset(preGenS0, preGenS1);
                        BindContext ctx = new BindContext(new Rnd(bindS0, bindS1), CONSTANT_BIND_PROBABILITY_PCT);
                        GeneratedQuery bindForm = QueryGenerator.generate(rnd, tables, ctx, injectFaultFn, config.isWindowEnabled(), config.isLatestOnEnabled(), config.isHorizonJoinEnabled(), config.isWindowJoinEnabled(), config.isHashJoinEnabled(), config.isSetOperationEnabled(), config.isGroupingSetsEnabled(), config.isEquiJoinEnabled(), config);
                        if (ctx.getBindValues().size() > 0 || ctx.getLimitValue() != null) {
                            query = query.withBind(bindForm.sql(), ctx.getBindNames(), ctx.getBindValues(), ctx.getLimitValue());
                            bindGen++;
                            LOG.info().$("fuzz bind: ").$safe(query.bindSql()).$();
                        }
                    }
                    dumpQuery(dump, query);
                    boolean disableParallel = rnd.nextInt(100) < SERIAL_PROBABILITY_PCT;
                    if (disableParallel) {
                        serial++;
                        sqlExecutionContext.setParallelFilterEnabled(false);
                        sqlExecutionContext.setParallelGroupByEnabled(false);
                        sqlExecutionContext.setParallelHashJoinEnabled(false);
                        sqlExecutionContext.setParallelHashJoinGroupByEnabled(false);
                        sqlExecutionContext.setParallelHorizonJoinEnabled(false);
                        sqlExecutionContext.setParallelReadParquetEnabled(false);
                        sqlExecutionContext.setParallelTopKEnabled(false);
                        sqlExecutionContext.setParallelWindowJoinEnabled(false);
                        LOG.info().$("fuzz serial: ").$safe(query.sql()).$();
                    }
                    final boolean isPressured = query.shape() == QueryShape.EQUI_JOIN;
                    applyParallelJoinPressure(sqlExecutionContext, config, isPressured);
                    try {
                        result = runner.run(query);
                        // Every equi-join query that the axes found whole also runs under a
                        // cancellation, so that the run cancels the parallel hash join far more
                        // often than the fault queries, one in twenty of which is an equi-join,
                        // would: in its builds, its probe tasks, its continuations and its
                        // counts, alone, stacked and swapped. A cancelled query that fails the
                        // fault's oracle fails the run; any other outcome leaves the result of the
                        // comparisons as it is.
                        if (isPressured && isFaultPhase && !result.isFailed() && !result.isSkipped()
                                && runner.isFaultTypeAvailable(FaultType.CANCEL)) {
                            final QueryRunner.Result cancelResult = runner.runCancelFault(query, !disableParallel);
                            if (cancelResult.isFailed()) {
                                result = cancelResult;
                            }
                        }
                    } finally {
                        if (isPressured) {
                            applyParallelJoinPressure(sqlExecutionContext, config, false);
                        }
                        if (disableParallel) {
                            sqlExecutionContext.setParallelFilterEnabled(savedParallelFilter);
                            sqlExecutionContext.setParallelGroupByEnabled(savedParallelGroupBy);
                            sqlExecutionContext.setParallelHashJoinEnabled(savedParallelHashJoin);
                            sqlExecutionContext.setParallelHashJoinGroupByEnabled(savedParallelHashJoinGroupBy);
                            sqlExecutionContext.setParallelHorizonJoinEnabled(savedParallelHorizonJoin);
                            sqlExecutionContext.setParallelReadParquetEnabled(savedParallelReadParquet);
                            sqlExecutionContext.setParallelTopKEnabled(savedParallelTopK);
                            sqlExecutionContext.setParallelWindowJoinEnabled(savedParallelWindowJoin);
                        }
                    }
                }
                if (result.isSkipped()) {
                    skipped++;
                    if (faultType == null) {
                        skippedByShape[query.shape().ordinal()]++;
                    }
                    LOG.info().$("fuzz skip (").$safe(result.getSkipReason()).$("): ").$safe(query.sql()).$();
                } else if (result.isFailed()) {
                    LOG.error().$("fuzz failure on query: ").$safe(query.sql())
                            .$(" -- ").$(result.getFailure().getClass().getName())
                            .$(": ").$safe(result.getFailure().getMessage())
                            .$();
                    failures.add(result);
                    dumpFailure(engine, sqlExecutionContext, tables, query);
                } else if (faultType == null && query.deterministic() && referencesTable(query, tables)) {
                    comparedByShape[query.shape().ordinal()]++;
                }
            }
        }
        LOG.info().$("fuzz done: ").$(budget).$(" queries, ")
                .$(serial).$(" serial, ")
                .$(faultGen).$(" with fault injection (").$(runner.getFaultsFired() - runner.getFaultsFired(FaultType.CANCEL)).$(" fired), ")
                .$(bindGen).$(" with bind variant, ")
                .$(spellingGen).$(" with plain spelling (").$(runner.getSpellingAxisRuns()).$(" compared), ")
                .$(skipped).$(" skipped on expected errors, ")
                .$(failures.size()).$(" failures")
                .$();
        LOG.info().$("fuzz faults by type: ")
                .$("CANCEL ").$(runner.getFaultsFired(FaultType.CANCEL)).$('/').$(runner.getFaultsArmed(FaultType.CANCEL))
                .$(", FILE ").$(runner.getFaultsFired(FaultType.FILE)).$('/').$(runner.getFaultsArmed(FaultType.FILE))
                .$(", MALLOC ").$(runner.getFaultsFired(FaultType.MALLOC)).$('/').$(runner.getFaultsArmed(FaultType.MALLOC))
                .$(", FUNCTION ").$(runner.getFaultsFired(FaultType.FUNCTION)).$('/').$(runner.getFaultsArmed(FaultType.FUNCTION))
                .$(", QUERY_MEMORY_LIMIT ").$(runner.getFaultsFired(FaultType.QUERY_MEMORY_LIMIT)).$('/').$(runner.getFaultsArmed(FaultType.QUERY_MEMORY_LIMIT))
                .$(" (fired/armed)")
                .$();
        LogRecord shapeLog = LOG.info().$("fuzz shapes (compared/accepted/generated): ");
        for (QueryShape shape : QueryShape.values()) {
            final int generated = generatedByShape[shape.ordinal()];
            shapeLog.$(shape.name()).$(' ').$(comparedByShape[shape.ordinal()]).$('/')
                    .$(generated - skippedByShape[shape.ordinal()]).$('/').$(generated).$(' ');
        }
        shapeLog.$();
        LOG.info().$("fuzz fused axis: ").$(runner.getFusedAxisSelected()).$(" of ")
                .$(runner.getFusedAxisCompletedRuns()).$(" completed comparisons used the fused plan; ")
                .$(runner.getFusedAxisRuns()).$(" comparisons across ")
                .$(generatedByShape[QueryShape.HASH_JOIN_GROUP_BY.ordinal()]).$(" equi-join GROUP BY queries; ")
                .$(runner.getBuildChoiceRuns()).$(" runs picked the build per execution")
                .$();
        LOG.info().$("fuzz parallel join axis: ").$(runner.getParallelJoinAxisSelected()).$(" of ")
                .$(runner.getParallelJoinAxisCompletedRuns()).$(" completed comparisons used the parallel hash join, ")
                .$(runner.getParallelJoinAxisStacked()).$(" of them stacking two joins or more (at most ")
                .$(runner.getParallelJoinAxisMaxStages()).$("), ")
                .$(runner.getParallelJoinAxisSwapCandidates()).$(" whose first join may swap its inputs, ")
                .$(runner.getParallelJoinAxisSwapped()).$(" whose execution swapped them; ")
                .$(runner.getParallelJoinAxisRuns()).$(" comparisons across ")
                .$(generatedByShape[QueryShape.EQUI_JOIN.ordinal()]).$(" equi-join queries; ")
                .$(runner.getUntypedLimitAxisRuns()).$(" comparisons of bind forms whose LIMIT and SELECT list share an untyped $1")
                .$();
        LOG.info().$("fuzz parallel join pressure: ").$(runner.getParallelJoinAliasedRuns()).$(" executions with more frames than ring entries, ")
                .$(runner.getParallelJoinNarrowedWindowRuns()).$(" with a window that narrowed, ")
                .$(runner.getParallelJoinSingleFrameWindowRuns()).$(" ending with a window of one frame; ")
                .$(runner.getParallelJoinPartialReadChecks()).$(" partial reads checked (")
                .$(runner.getParallelJoinPartialReadStacked()).$(" stacked, ")
                .$(runner.getParallelJoinPartialReadSwapped()).$(" swapped, ")
                .$(runner.getParallelJoinPartialReadContinued()).$(" continued); ")
                .$(runner.getParallelJoinReexecutionChecks()).$(" factories executed again (")
                .$(runner.getParallelJoinReexecutionAbandoned()).$(" after an execution left part of the way); ")
                .$(runner.getParallelJoinFirstReadRuns()).$(" executions under the rows a client reads first, ")
                .$(runner.getParallelJoinFirstReadFormRuns()).$(" of which reached the join through an operator over it, ")
                .$(runner.getParallelJoinLimitFormRuns()).$(" whose LIMIT reached the join from outside its own query; ")
                .$(runner.getParallelJoinStepperCopyRuns()).$(" queries ran the stages' stepper copies (")
                .$(runner.getParallelJoinStepperCopyStackedRuns()).$(" stacked in the query's orientation, ")
                .$(runner.getParallelJoinStepperCopySwappedRuns()).$(" swapped on copies defined as they compiled, ")
                .$(runner.getParallelJoinStepperCopySwappedStackedRuns()).$(" of them stacked), ")
                .$(runner.getParallelJoinStepperSwitchRuns()).$(" of them defined after the compile (")
                .$(runner.getParallelJoinStepperSwitchSwappedRuns()).$(" swapped, ")
                .$(runner.getParallelJoinStepperFirstPassSwitchRuns()).$(" switched within the first pass); ")
                .$(runner.getParallelJoinTimerRearmChecks()).$(" reads paused past the query timeout (")
                .$(runner.getParallelJoinTimerRearmFrames()).$(" dispatched frames after the pause, ")
                .$(runner.getParallelJoinTimerRearmContinued()).$(" continued a frame, ")
                .$(runner.getParallelJoinTimerRearmRounds()).$(" ran a build's round, ")
                .$(runner.getParallelJoinTimerRearmFusedBuilds()).$(" built a fused GROUP BY; ")
                .$(runner.getParallelJoinTimerRearmCrossJoinSlaves()).$(" as a CROSS JOIN slave, ")
                .$(runner.getParallelJoinTimerRearmIntersectSides()).$(" as INTERSECT side A)")
                .$();
        LOG.info().$("fuzz parallel join storage: ").$(runner.getParallelJoinOverColumnTopKeys()).$(" executions over a column top join key, ")
                .$(runner.getParallelJoinOverParquetColumnTops()).$(" over column tops in Parquet tables, ")
                .$(runner.getParallelJoinOverNonPartitioned()).$(" over non-partitioned tables, ")
                .$(runner.getParallelJoinOverNonWal()).$(" over non-WAL tables, ")
                .$(runner.getParallelJoinOverDroppedColumns()).$(" over tables with a dropped column")
                .$();
        LOG.info().$("fuzz map page axis: ").$(runner.getMapPageAxisRuns()).$(" comparisons").$();
        LOG.info().$("fuzz stream axis: ").$(runner.getStreamAxisRuns()).$(" comparisons against the hash GROUP BY").$();
        LOG.info().$("fuzz reference axis: ").$(runner.getReferenceAxisRuns(QueryShape.GROUPING_SETS)).$(" comparisons across ")
                .$(generatedByShape[QueryShape.GROUPING_SETS.ordinal()]).$(" grouping sets queries, ")
                .$(runner.getReferenceAxisRuns(QueryShape.HORIZON_JOIN)).$(" across ")
                .$(generatedByShape[QueryShape.HORIZON_JOIN.ordinal()]).$(" HORIZON JOIN queries")
                .$();

        if (failures.size() > 0) {
            throw buildFailure(failures);
        }
        // Guard each generator against emitting SQL the engine cannot compile, and against emitting
        // nothing at all. A shape whose generator drifts out of step with the engine's rules still
        // leaves the run green: every query it emits raises an expected error, gets counted as
        // skipped, and asserts nothing. A shape whose dispatch in QueryGenerator has gone
        // unreachable is worse - it reports zero generated, and the accepted-rate floor below reads
        // a zero as "too small a sample" and skips it.
        int differentialGen = 0;
        for (QueryShape shape : QueryShape.values()) {
            differentialGen += generatedByShape[shape.ordinal()];
        }
        for (QueryShape shape : QueryShape.values()) {
            final int generated = generatedByShape[shape.ordinal()];
            if (generated == 0) {
                // Zero is legitimate for a shape this run could never draw: its -D toggle is off,
                // or - for POSTING - the run's random schema carries no posting-indexed SYMBOL.
                // Assert only when the run's tables and knobs allow the shape, so the guard cannot
                // fail a working generator on an unlucky seed.
                final String reason = describeUngeneratableShape(shape, config, tables);
                if (reason != null) {
                    LOG.info().$("fuzz shape cannot generate this run, NOT guarded: ")
                            .$(shape.name()).$(" (").$safe(reason).$(')')
                            .$();
                    continue;
                }
                if (differentialGen < MIN_QUERIES_FOR_ZERO_GUARD) {
                    LOG.info().$("fuzz shape generated nothing but the run is too small to guard it: ")
                            .$(shape.name()).$(", ").$(differentialGen).$('/').$(MIN_QUERIES_FOR_ZERO_GUARD)
                            .$(" differential queries; raise -D").$(FuzzConfig.QUERIES_PROP).$(" to guard it")
                            .$();
                    continue;
                }
                Assert.fail("the " + shape.name() + " generator emitted no query across "
                        + differentialGen + " differential queries, though this run's tables and knobs"
                        + " allow the shape; QueryGenerator no longer reaches that generator");
            }
            if (generated < MIN_SHAPE_QUERIES_FOR_ACCEPT_FLOOR) {
                // Not enough queries to hold this shape to the floor. Say so out loud: a shape that
                // quietly stops generating (or goes rare) is otherwise indistinguishable from one
                // that passed, and the guard for it is off for this run.
                LOG.info().$("fuzz shape below the accept-floor sample size, NOT guarded this run: ")
                        .$(shape.name()).$(' ').$(generated).$('/').$(MIN_SHAPE_QUERIES_FOR_ACCEPT_FLOOR)
                        .$(" queries; raise -D").$(FuzzConfig.QUERIES_PROP).$(" to guard it")
                        .$();
                continue;
            }
            final int accepted = generated - skippedByShape[shape.ordinal()];
            Assert.assertTrue("no completed content comparison for " + shape,
                    comparedByShape[shape.ordinal()] > 0);
            Assert.assertTrue(
                    "the " + shape.name() + " generator ran only " + accepted + " of its " + generated
                            + " queries; the rest were skipped on expected errors, so it looks out of step with the engine",
                    100L * accepted >= (long) MIN_ACCEPTED_PCT_PER_SHAPE * generated
            );
        }
        // Guard the fused on/off axis against going vacuous. It compares two different plans only
        // when the pivot selected the fused hash join GROUP BY, and a planner change that stops
        // selecting it leaves every comparison ordinary against ordinary. The share counts only
        // completed comparisons: the serial arm and the fault branch never run the axis, and a
        // query that fails to compile fails in both plans. The guard fails a run only when a working
        // planner would select the fused plan this rarely with a chance below FUSED_SHARE_FALSE_ALARM.
        // It holds a run from MIN_FUSED_AXIS_COMPARISONS_FOR_SHARE_GUARD completed comparisons
        // on, the accept floor or the smallest sample on which a planner that stops fusing fails,
        // whichever is larger, and logs below it.
        final int fusedCompleted = runner.getFusedAxisCompletedRuns();
        if (config.isDiffFusedEnabled() && generatedByShape[QueryShape.HASH_JOIN_GROUP_BY.ordinal()] > 0) {
            assertFusedAxisShare(runner.getFusedAxisSelected(), fusedCompleted);
        }
        // Guard the parallel join axis against going vacuous, as the fused axis is guarded above: it
        // compares two different plans only when the pivot selected the parallel hash join.
        final int parallelJoinCompleted = runner.getParallelJoinAxisCompletedRuns();
        if (config.isDiffParallelJoinEnabled() && generatedByShape[QueryShape.EQUI_JOIN.ordinal()] > 0) {
            if (parallelJoinCompleted < MIN_SHAPE_QUERIES_FOR_ACCEPT_FLOOR) {
                LOG.info().$("fuzz parallel join axis below the sample size, NOT guarded this run: ")
                        .$(parallelJoinCompleted).$('/').$(MIN_SHAPE_QUERIES_FOR_ACCEPT_FLOOR)
                        .$(" completed comparisons; raise -D").$(FuzzConfig.QUERIES_PROP).$(" to guard it")
                        .$();
            } else {
                final int parallelJoinSelected = runner.getParallelJoinAxisSelected();
                Assert.assertFalse(
                        "the parallel hash join ran on only " + parallelJoinSelected + " of " + parallelJoinCompleted
                                + " completed comparisons, which a planner that runs it on " + Math.round(100 * PARALLEL_JOIN_SHARE_BASELINE)
                                + "% of them does with probability "
                                + binomialLowerTail(parallelJoinSelected, parallelJoinCompleted, PARALLEL_JOIN_SHARE_BASELINE)
                                + "; the parallel join axis looks vacuous",
                        isParallelJoinShareImplausible(parallelJoinSelected, parallelJoinCompleted)
                );
                // The same for the stacking: a planner that stops absorbing a star's later joins runs
                // every one of them as an ordinary join over a one-stage operator, which the axis
                // still finds equal to the ordinary plan.
                final int parallelJoinStacked = runner.getParallelJoinAxisStacked();
                Assert.assertFalse(
                        "the parallel hash join stacked two joins or more in only " + parallelJoinStacked + " of its "
                                + parallelJoinSelected + " runs, which a planner that stacks " + Math.round(100 * STACKED_SHARE_BASELINE)
                                + "% of them does with probability "
                                + binomialLowerTail(parallelJoinStacked, parallelJoinSelected, STACKED_SHARE_BASELINE)
                                + "; the star joins look unstacked",
                        isStackedShareImplausible(parallelJoinStacked, parallelJoinSelected)
                );
            }
        }
        // SAMPLE BY plans the stream GROUP BY by default, so the axis should run on a large enough sample.
        final int sampleByGenerated = generatedByShape[QueryShape.SAMPLE_BY.ordinal()];
        if (config.isDiffStreamEnabled() && sampleByGenerated >= MIN_SHAPE_QUERIES_FOR_ACCEPT_FLOOR) {
            Assert.assertTrue(
                    "no SAMPLE BY of " + sampleByGenerated + " used the stream GROUP BY; the stream on/off axis looks vacuous",
                    runner.getStreamAxisRuns() > 0
            );
        }
        // Guard the reference axis against going vacuous. It compares only when a grouping sets
        // query and its UNION ALL rewrite both run, so a rewrite that stops compiling would leave
        // every grouping sets query unchecked against it while the shape still counts as accepted.
        final int groupingSetsGenerated = generatedByShape[QueryShape.GROUPING_SETS.ordinal()];
        if (groupingSetsGenerated >= MIN_SHAPE_QUERIES_FOR_ACCEPT_FLOOR) {
            Assert.assertTrue(
                    "the reference axis compared none of the " + groupingSetsGenerated
                            + " grouping sets queries; the UNION ALL rewrite looks out of step with the engine",
                    runner.getReferenceAxisRuns(QueryShape.GROUPING_SETS) > 0
            );
        }
        // Guard the spelling axis the same way: a plain spelling that stopped compiling would
        // leave every CASE, extract() and cast() keyword form unchecked against it.
        if (spellingGen >= MIN_SHAPE_QUERIES_FOR_ACCEPT_FLOOR) {
            Assert.assertTrue(
                    "the spelling axis compared none of the " + spellingGen
                            + " queries with a plain spelling; the spellings look out of step with the engine",
                    runner.getSpellingAxisRuns() > 0
            );
        }
        // Guard the fault injector against a silent disarm. It has several ways to stop biting while
        // the run stays green and tests nothing but the happy path: dev mode off (test_fault() folds
        // to the constant true), the FailureFileFacade not installed on the engine, or the MALLOC RSS
        // ceiling armed above what the query allocates.
        //
        // The facade case never even arms - QueryRunner drops FILE from its fault types when the
        // engine's FilesFacade is not a FailureFileFacade - so it reads as "armed 0, fired 0" and no
        // fire-count floor can see it. Assert the type is on offer instead.
        if (phase == Phase.DIFFERENTIAL || (phase == Phase.MIXED && !config.isFaultInjectionEnabled())) {
            return runner;
        }
        for (FaultType type : FaultType.values()) {
            Assert.assertTrue(
                    "fault type " + type.name() + " was never offered to the runner; that injector looks disarmed",
                    runner.isFaultTypeAvailable(type)
            );
        }
        if (faultGen >= MIN_FAULT_QUERIES_FOR_FIRE_FLOOR) {
            // The cancellations, which run next to the fault that each of these queries drew, do
            // not stand in for it.
            Assert.assertTrue(
                    "fault injection ran on " + faultGen + " queries but no fault fired; the injector looks disarmed",
                    runner.getFaultsFired() - runner.getFaultsFired(FaultType.CANCEL) > 0
            );
        }
        // The aggregate floor above cannot tell a live FUNCTION injector from a dead FILE one: a single
        // FUNCTION fire satisfies it while FILE and MALLOC fire zero all run. Hold each type to its own
        // floor, but only once it has armed often enough that a zero-fire run means something. Arming
        // does not imply firing - each fault arms at a random trigger point (the Nth file op, the Nth
        // test_fault() call, an RSS ceiling a few KB up), and a query that does fewer ops than its
        // trigger runs clean - so a strict "armed once, must fire" would flake. Measured per-arm fire
        // rates run 49-88% by type; at a pessimistic 30% the odds of 20 arms all missing are below
        // 1e-3. A default run arms ~5 per type, so this floor engages on a soak
        // (-Dquestdb.fuzz.queries=500, or a raised -Dquestdb.fuzz.fault.pct).
        for (FaultType type : FaultType.values()) {
            final int armed = runner.getFaultsArmed(type);
            if (armed >= MIN_FAULT_QUERIES_PER_TYPE_FOR_FIRE_FLOOR) {
                Assert.assertTrue(
                        "fault type " + type.name() + " armed on " + armed
                                + " queries but never fired; that injector looks disarmed",
                        runner.getFaultsFired(type) > 0
                );
            }
        }
        return runner;
    }

    /**
     * run()'s guard of the fused on/off axis, over the run's counts: it logs a run of fewer than
     * MIN_FUSED_AXIS_COMPARISONS_FOR_SHARE_GUARD completed comparisons as not guarded, and fails a
     * run of that many or more whose fused count isFusedShareImplausible() rejects.
     * testFusedShareGuard calls it directly, on counts that no seeded run can be steered to.
     */
    static void assertFusedAxisShare(int fusedSelected, int fusedCompleted) {
        if (!isFusedAxisGuarded(fusedCompleted)) {
            LOG.info().$("fuzz fused axis below the sample size, NOT guarded this run: ")
                    .$(fusedCompleted).$('/').$(MIN_FUSED_AXIS_COMPARISONS_FOR_SHARE_GUARD)
                    .$(" completed comparisons; raise -D").$(FuzzConfig.QUERIES_PROP).$(" to guard it")
                    .$();
        } else {
            Assert.assertFalse(
                    "the fused hash join GROUP BY ran on only " + fusedSelected + " of " + fusedCompleted
                            + " completed comparisons, which a planner that fuses " + Math.round(100 * FUSED_SHARE_BASELINE)
                            + "% of them does with probability "
                            + binomialLowerTail(fusedSelected, fusedCompleted, FUSED_SHARE_BASELINE)
                            + "; the fused on/off axis looks vacuous",
                    isFusedShareImplausible(fusedSelected, fusedCompleted)
            );
        }
    }

    /**
     * Returns the exact binomial lower tail: the chance that {@code n} independent draws, each a
     * success with probability {@code p}, yield at most {@code k} successes. The loop builds each
     * term from the one before in log space, because the first term, (1 - p)^n, underflows a double
     * at a few thousand draws, while the terms near {@code k} still carry the sum.
     */
    static double binomialLowerTail(int k, int n, double p) {
        final double logOdds = Math.log(p) - Math.log1p(-p);
        double logTerm = n * Math.log1p(-p);
        double tail = Math.exp(logTerm);
        for (int i = 1; i <= k; i++) {
            logTerm += Math.log((double) (n - i + 1) / i) + logOdds;
            tail += Math.exp(logTerm);
        }
        return tail;
    }

    /**
     * Says whether run()'s guard holds a run of {@code completed} comparisons of the fused on/off
     * axis to FUSED_SHARE_BASELINE, which it does from MIN_FUSED_AXIS_COMPARISONS_FOR_SHARE_GUARD
     * on. Below that no fused count can fail the run, and run() logs the axis as not guarded.
     */
    static boolean isFusedAxisGuarded(int completed) {
        return completed >= MIN_FUSED_AXIS_COMPARISONS_FOR_SHARE_GUARD;
    }

    /**
     * Says whether a working planner, one that runs FUSED_SHARE_BASELINE of the completed
     * comparisons on the fused plan, would run {@code selected} or fewer of {@code completed} on it
     * with a chance below FUSED_SHARE_FALSE_ALARM.
     */
    static boolean isFusedShareImplausible(int selected, int completed) {
        return binomialLowerTail(selected, completed, FUSED_SHARE_BASELINE) < FUSED_SHARE_FALSE_ALARM;
    }

    /**
     * Says whether a working planner, one that runs PARALLEL_JOIN_SHARE_BASELINE of the completed
     * comparisons on the parallel hash join, would run {@code selected} or fewer of
     * {@code completed} on it with a chance below FUSED_SHARE_FALSE_ALARM.
     */
    static boolean isParallelJoinShareImplausible(int selected, int completed) {
        return binomialLowerTail(selected, completed, PARALLEL_JOIN_SHARE_BASELINE) < FUSED_SHARE_FALSE_ALARM;
    }

    /**
     * Says whether a working planner, one that stacks two joins or more into STACKED_SHARE_BASELINE
     * of the parallel hash joins it runs, would stack {@code stacked} or fewer of {@code selected}
     * with a chance below FUSED_SHARE_FALSE_ALARM.
     */
    static boolean isStackedShareImplausible(int stacked, int selected) {
        return binomialLowerTail(stacked, selected, STACKED_SHARE_BASELINE) < FUSED_SHARE_FALSE_ALARM;
    }

    static AssertionError buildFailure(ObjList<QueryRunner.Result> failures) {
        StringBuilder sb = new StringBuilder("query fuzz found ").append(failures.size())
                .append(" unexpected failure(s):\n");
        for (int i = 0, n = failures.size(); i < n; i++) {
            QueryRunner.Result r = failures.getQuick(i);
            sb.append("  [").append(i + 1).append("] ")
                    .append(r.getFailure().getClass().getSimpleName())
                    .append(": ").append(r.getFailure().getMessage()).append('\n')
                    .append("        sql: ").append(r.getSql()).append('\n');
        }
        // Chain the first cause so the stack trace still points at real source.
        return new AssertionError(sb.toString(), failures.getQuick(0).getFailure());
    }

    // Puts the run's equi-join queries under the frame pressure that the config picked, or lifts it.
    private static void applyParallelJoinPressure(SqlExecutionContext sqlExecutionContext, FuzzConfig config, boolean isOn) {
        if (config.getParallelJoinFrameMaxRows() > 0) {
            if (isOn) {
                sqlExecutionContext.changePageFrameSizes(1, config.getParallelJoinFrameMaxRows());
            } else {
                sqlExecutionContext.restoreToDefaultPageFrameSizes();
            }
        }
        if (config.getParallelJoinDispatchLimit() > -1) {
            if (isOn) {
                AbstractCairoTest.staticOverrides.setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, config.getParallelJoinDispatchLimit());
            } else {
                AbstractCairoTest.staticOverrides.setProperty(PropertyKey.CAIRO_SQL_PARALLEL_FILTER_DISPATCH_LIMIT, (String) null);
            }
        }
    }

    /**
     * QueryGenerator gates its whole join band on two or more tables, so with fewer than that every
     * join shape legitimately generates nothing. FuzzConfig draws at least two, so this normally
     * returns {@code null}; it exists so lowering that floor cannot turn the zero guard flaky.
     */
    private static String describeMissingJoinTables(ObjList<FuzzTable> tables) {
        return tables.size() >= 2
                ? null
                : "the run drew " + tables.size() + " table(s) and QueryGenerator gates the join band on two or more";
    }

    /**
     * Names why {@code shape} could not have generated a single query in this run, or returns
     * {@code null} when the run's tables and knobs allow it. runFuzz asserts a zero-query shape only
     * in the {@code null} case, so a deliberately disabled shape - or one whose per-run precondition
     * the random draw never met - cannot fail the run.
     * <p>
     * The switch covers {@link QueryShape} exhaustively on purpose: adding a shape stops the test
     * compiling until whoever adds it declares whether a zero-query run is legitimate for it.
     */
    private static String describeUngeneratableShape(QueryShape shape, FuzzConfig config, ObjList<FuzzTable> tables) {
        if (config.isEquiJoinFocusEnabled() && shape != QueryShape.EQUI_JOIN && shape != QueryShape.HASH_JOIN_GROUP_BY) {
            return "-D" + FuzzConfig.EQUI_JOIN_FOCUS_PROP + "=true";
        }
        return switch (shape) {
            case EQUI_JOIN -> config.isEquiJoinEnabled()
                    ? describeMissingJoinTables(tables)
                    : "-D" + FuzzConfig.EQUI_JOIN_PROP + "=false";
            case GROUP_BY, SAMPLE_BY, SIMPLE -> null;
            case GROUPING_SETS -> config.isGroupingSetsEnabled()
                    ? null
                    : "-D" + FuzzConfig.GROUPING_SETS_PROP + "=false";
            case HASH_JOIN_GROUP_BY -> config.isHashJoinEnabled()
                    ? describeMissingJoinTables(tables)
                    : "-D" + FuzzConfig.HASH_JOIN_PROP + "=false";
            case HORIZON_JOIN -> config.isHorizonJoinEnabled()
                    ? describeMissingJoinTables(tables)
                    : "-D" + FuzzConfig.HORIZON_JOIN_PROP + "=false";
            case LATEST_ON -> config.isLatestOnEnabled()
                    ? null
                    : "-D" + FuzzConfig.LATEST_ON_PROP + "=false";
            case OUTER_JOIN -> config.isOuterJoinEnabled()
                    ? describeMissingJoinTables(tables)
                    : "-D" + FuzzConfig.OUTER_JOIN_PROP + "=false";
            case POSTING -> hasPostingIndexedSymbol(tables)
                    ? null
                    : "the run's random schema drew no posting-indexed SYMBOL, so PostingClause.tryGenerate returns null on every draw";
            case SET_OPERATION -> config.isSetOperationEnabled()
                    ? null
                    : "-D" + FuzzConfig.SET_OPERATION_PROP + "=false";
            case TEMPORAL_JOIN -> describeMissingJoinTables(tables);
            case WINDOW -> config.isWindowEnabled()
                    ? null
                    : "-D" + FuzzConfig.WINDOW_PROP + "=false";
            case WINDOW_JOIN -> config.isWindowJoinEnabled()
                    ? describeMissingJoinTables(tables)
                    : "-D" + FuzzConfig.WINDOW_JOIN_PROP + "=false";
        };
    }

    private static void dumpFailure(CairoEngine engine, SqlExecutionContext context, ObjList<FuzzTable> tables, GeneratedQuery query) {
        if (query.hasBind()) {
            String bindings = query.bindNames() + "=" + query.bindValues();
            LOG.error().$("fuzz bindings: ").$safe(query.bindSql()).$(' ').$safe(bindings).$();
        }
        String shadowSql = query.sql();
        for (int i = 0; i < tables.size(); i++) {
            FuzzTable table = tables.getQuick(i);
            if (table.getShadow() != null) {
                shadowSql = shadowSql.replaceAll("\\b" + java.util.regex.Pattern.quote(table.getName()) + "\\b",
                        Matcher.quoteReplacement(table.getShadow().getName()));
            }
        }
        logPlan(engine, context, query.sql());
        logPlan(engine, context, shadowSql);
    }

    private static void dumpQuery(BufferedWriter dump, GeneratedQuery query) throws IOException {
        if (dump == null) {
            return;
        }
        dump.write(query.sql());
        dump.newLine();
        if (query.hasBind()) {
            dump.write("-- bind: " + query.bindSql() + " " + query.bindNames() + "=" + query.bindValues());
            dump.newLine();
        }
        dump.flush();
    }

    /**
     * Says whether any of the run's tables carries a posting-indexed SYMBOL column, which is what
     * PostingClause.tryGenerate needs to emit anything at all. FuzzTableFactory.assignIndexes draws
     * the index kind per SYMBOL column per run - half the SYMBOL columns get an index and a quarter
     * of those draw BITMAP - so a run can draw a schema with none, and 7 of 40 measured runs did.
     * On those runs POSTING reports 0/0 with a perfectly working generator, whatever the budget.
     */
    private static boolean hasPostingIndexedSymbol(ObjList<FuzzTable> tables) {
        for (int i = 0, n = tables.size(); i < n; i++) {
            final FuzzTable t = tables.getQuick(i);
            for (int j = 0, m = t.getColumnCount(); j < m; j++) {
                final FuzzIndex index = t.getColumn(j).getIndex();
                if (index != null && index.isPosting()) {
                    return true;
                }
            }
        }
        return false;
    }

    private static void logPlan(CairoEngine engine, SqlExecutionContext context, String sql) {
        try (RecordCursorFactory factory = engine.select(sql, context)) {
            TextPlanSink plan = new TextPlanSink();
            plan.of(factory, context);
            LOG.error().$("fuzz plan: ").$safe(sql).$("\n").$safe(plan.getSink()).$();
        } catch (Exception e) {
            LOG.error().$("fuzz plan failed: ").$safe(sql).$(" ").$(e).$();
        }
    }

    static void logSchema(FuzzTable t, int rows) {
        StringBuilder sb = new StringBuilder("fuzz schema ").append(t.getName())
                .append(" (rows=").append(rows)
                .append(" parquet=").append(t.getParquetMode());
        if (t.getParquetPartitions() != null) {
            sb.append(" partitions=[").append(t.getParquetPartitions()).append(']');
        }
        if (t.getCompositeDay() != null) {
            sb.append(" composite=").append(t.getCompositeDay());
        }
        sb.append(" storage=").append(t.getStorage().describe());
        sb.append("):");
        for (int j = 0, n = t.getColumnCount(); j < n; j++) {
            FuzzColumn c = t.getColumn(j);
            sb.append(' ').append(c.getName()).append('=').append(c.getType().getDdl());
            if (c.isIndexed()) {
                sb.append(c.getIndex().describe());
            }
        }
        String message = sb.toString();
        LOG.info().$safe(message).$();
    }

    private static int minFusedAxisComparisonsForShareGuard() {
        int completed = MIN_SHAPE_QUERIES_FOR_ACCEPT_FLOOR;
        while (!isFusedShareImplausible(0, completed)) {
            completed++;
        }
        return completed;
    }

    private static BufferedWriter openDump(String path) throws IOException {
        if (path == null || path.isEmpty()) {
            return null;
        }
        return new BufferedWriter(new FileWriter(Paths.get(path).toFile(), true));
    }

    private static boolean referencesTable(GeneratedQuery query, ObjList<FuzzTable> tables) {
        String sql = query.sql().toLowerCase(Locale.ROOT);
        for (int i = 0; i < tables.size(); i++) {
            if (sql.contains(tables.getQuick(i).getName().toLowerCase(Locale.ROOT))) {
                return true;
            }
        }
        return false;
    }

    public enum Phase {DIFFERENTIAL, FAULTS, MIXED}
}
