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
    // HashJoinGroupByClause describes. Sixty default runs, each on its own random schema, measured
    // 44% over 1_872 completed comparisons, with per-run shares from 21% to 62% over 16 to 46
    // comparisons that scatter around the mean as binomial draws do; eight 5_000-query runs measured
    // 42% to 52%. The baseline sits below the measured share, so that a small drift in the
    // generator's mix does not raise the guard's false-alarm rate.
    private static final double FUSED_SHARE_BASELINE = 0.4;
    // Chance, at FUSED_SHARE_BASELINE, that a run's fused count falls low enough for runFuzz's guard
    // to fail it. No fixed percentage floor stays both safe and useful over the default budget's 20
    // to 45 comparisons: the old 15% floor failed about one run in 3_000 at the measured share, and
    // CI ran into it with 2 fused of 26. The exact binomial tail fails a run at the measured share
    // less than once in a million, still fails every guarded run of a planner that stops fusing
    // (0.6^25 = 2.8e-6 at the smallest guarded sample), and on a 5_000-query soak of about 170
    // comparisons fails a share of 24% or less.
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
    // Temporal joins over a slave that computes its timestamp, counting those whose pivot returned
    // rows, that a run needs before runFuzz asserts that the memoization axis compared one of them.
    // The optimiser memoizes that timestamp, so the axis compares every such join except one whose
    // WHERE folds to false, which leaves no join in the plan: 4 of 824 over 150 default runs. Three
    // of those in a row have a chance of about 1e-7. The runs counted 1 to 13 such joins each, and
    // 140 of them reached this floor.
    private static final int MIN_MEMO_SLAVE_JOINS = 3;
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
    // Temporal joins a run needs before runFuzz asserts that one of them counted towards
    // MIN_MEMO_SLAVE_JOINS. One temporal join in eight does, 824 of 6_441 over 150 default runs, so
    // a run of this size that misses them all has a chance of about 1e-6. The default budget
    // generates some 43 temporal joins, so only a soak reaches this floor.
    private static final int MIN_TEMPORAL_JOINS_FOR_MEMO_SLAVE = 100;
    // Per-query chance, in percent, of generating a bind-variable variant.
    private static final int QUERY_BIND_PROBABILITY_PCT = 20;
    private static final int SERIAL_PROBABILITY_PCT = 5;

    private QueryFuzzDriver() {
    }

    public static void run(CairoEngine engine, SqlExecutionContext sqlExecutionContext, FuzzConfig config, Rnd rnd,
                           ObjList<FuzzTable> tables, String queryWorkerNamePrefix, Phase phase, Consumer<Rnd> querySetup) throws Exception {
        for (int i = 0; i < tables.size(); i++) {
            logSchema(tables.getQuick(i));
            if (tables.getQuick(i).getShadow() != null) {
                logSchema(tables.getQuick(i).getShadow());
            }
        }
        QueryRunner runner = new QueryRunner(
                engine,
                sqlExecutionContext,
                config.isDiffJitEnabled(),
                config.isDiffShadowEnabled(),
                config.isDiffFusedEnabled(),
                config.isDiffStreamEnabled(),
                config.isDiffMapPageEnabled() ? AbstractCairoTest.staticOverrides : null,
                config.isVerifyCursorEnabled(),
                tables,
                queryWorkerNamePrefix
        );
        runner.setDiffMemo(config.isDiffMemoEnabled());
        // Snapshot the parallel-execution flags so the per-query serial
        // override can restore them. Snapshotting once outside the loop also
        // preserves any global override the user passed via system properties.
        // HORIZON JOIN and WINDOW JOIN must be included: without them the
        // serial control arm still runs those joins in parallel, defeating the
        // determinism the serial arm exists to provide.
        final boolean savedParallelFilter = sqlExecutionContext.isParallelFilterEnabled();
        final boolean savedParallelGroupBy = sqlExecutionContext.isParallelGroupByEnabled();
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
                GeneratedQuery query = QueryGenerator.generate(rnd, tables, null, injectFaultFn, config.isWindowEnabled(), config.isLatestOnEnabled(), config.isHorizonJoinEnabled(), config.isWindowJoinEnabled(), config.isHashJoinEnabled(), config.isGroupingSetsEnabled(), config);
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
                        sqlExecutionContext.setParallelHashJoinGroupByEnabled(false);
                        sqlExecutionContext.setParallelHorizonJoinEnabled(false);
                        sqlExecutionContext.setParallelReadParquetEnabled(false);
                        sqlExecutionContext.setParallelTopKEnabled(false);
                        sqlExecutionContext.setParallelWindowJoinEnabled(false);
                    }
                    try {
                        result = runner.runFault(query, faultType, rnd, runFaultParallel);
                    } finally {
                        if (!runFaultParallel) {
                            sqlExecutionContext.setParallelFilterEnabled(savedParallelFilter);
                            sqlExecutionContext.setParallelGroupByEnabled(savedParallelGroupBy);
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
                    final String spellingSql = QueryGenerator.generate(rnd, tables, BindContext.plainSpelling(), injectFaultFn, config.isWindowEnabled(), config.isLatestOnEnabled(), config.isHorizonJoinEnabled(), config.isWindowJoinEnabled(), config.isHashJoinEnabled(), config.isGroupingSetsEnabled(), config).sql();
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
                        GeneratedQuery bindForm = QueryGenerator.generate(rnd, tables, ctx, injectFaultFn, config.isWindowEnabled(), config.isLatestOnEnabled(), config.isHorizonJoinEnabled(), config.isWindowJoinEnabled(), config.isHashJoinEnabled(), config.isGroupingSetsEnabled(), config);
                        if (ctx.getBindValues().size() > 0) {
                            query = query.withBind(bindForm.sql(), ctx.getBindNames(), ctx.getBindValues());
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
                        sqlExecutionContext.setParallelHashJoinGroupByEnabled(false);
                        sqlExecutionContext.setParallelHorizonJoinEnabled(false);
                        sqlExecutionContext.setParallelReadParquetEnabled(false);
                        sqlExecutionContext.setParallelTopKEnabled(false);
                        sqlExecutionContext.setParallelWindowJoinEnabled(false);
                        LOG.info().$("fuzz serial: ").$safe(query.sql()).$();
                    }
                    try {
                        result = runner.run(query);
                    } finally {
                        if (disableParallel) {
                            sqlExecutionContext.setParallelFilterEnabled(savedParallelFilter);
                            sqlExecutionContext.setParallelGroupByEnabled(savedParallelGroupBy);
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
                .$(faultGen).$(" with fault injection (").$(runner.getFaultsFired()).$(" fired), ")
                .$(bindGen).$(" with bind variant, ")
                .$(spellingGen).$(" with plain spelling (").$(runner.getSpellingAxisRuns()).$(" compared), ")
                .$(skipped).$(" skipped on expected errors, ")
                .$(failures.size()).$(" failures")
                .$();
        LOG.info().$("fuzz faults by type: ")
                .$("FILE ").$(runner.getFaultsFired(FaultType.FILE)).$('/').$(runner.getFaultsArmed(FaultType.FILE))
                .$(", MALLOC ").$(runner.getFaultsFired(FaultType.MALLOC)).$('/').$(runner.getFaultsArmed(FaultType.MALLOC))
                .$(", FUNCTION ").$(runner.getFaultsFired(FaultType.FUNCTION)).$('/').$(runner.getFaultsArmed(FaultType.FUNCTION))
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
        LOG.info().$("fuzz map page axis: ").$(runner.getMapPageAxisRuns()).$(" comparisons").$();
        LOG.info().$("fuzz stream axis: ").$(runner.getStreamAxisRuns()).$(" comparisons against the hash GROUP BY").$();
        LOG.info().$("fuzz memoization axis: ").$(runner.getMemoAxisRuns()).$(" comparisons against memoization off; ")
                .$(runner.getMemoSlaveTimestampRuns()).$(" of them on the memoized slave timestamp of ")
                .$(runner.getMemoSlaveJoinRuns()).$(" temporal joins")
                .$();
        LOG.info().$("fuzz reference axis: ").$(runner.getReferenceAxisRuns()).$(" comparisons across ")
                .$(generatedByShape[QueryShape.GROUPING_SETS.ordinal()]).$(" grouping sets queries")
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
        // It holds the run to the same sample floor as the accepted rate above, and logs below it.
        final int fusedCompleted = runner.getFusedAxisCompletedRuns();
        if (config.isDiffFusedEnabled() && generatedByShape[QueryShape.HASH_JOIN_GROUP_BY.ordinal()] > 0) {
            if (fusedCompleted < MIN_SHAPE_QUERIES_FOR_ACCEPT_FLOOR) {
                LOG.info().$("fuzz fused axis below the sample size, NOT guarded this run: ")
                        .$(fusedCompleted).$('/').$(MIN_SHAPE_QUERIES_FOR_ACCEPT_FLOOR)
                        .$(" completed comparisons; raise -D").$(FuzzConfig.QUERIES_PROP).$(" to guard it")
                        .$();
            } else {
                final int fusedSelected = runner.getFusedAxisSelected();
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
        // SAMPLE BY plans the stream GROUP BY by default, so the axis should run on a large enough sample.
        final int sampleByGenerated = generatedByShape[QueryShape.SAMPLE_BY.ordinal()];
        if (config.isDiffStreamEnabled() && sampleByGenerated >= MIN_SHAPE_QUERIES_FOR_ACCEPT_FLOOR) {
            Assert.assertTrue(
                    "no SAMPLE BY of " + sampleByGenerated + " used the stream GROUP BY; the stream on/off axis looks vacuous",
                    runner.getStreamAxisRuns() > 0
            );
        }
        // Guard the memoization on/off axis against going vacuous on the joins it is there for. A
        // slave that computes its timestamp memoizes it (see FuzzSource.temporalJoinSlave), so the
        // axis has a comparison to run on every temporal join over such a slave whose pivot returned
        // rows. If it ran none, the slave stopped memoizing its timestamp or the axis stopped
        // running. A run with too few such joins logs that instead, unless it generated enough
        // temporal joins to tell that the generator stopped emitting the slave.
        if (config.isDiffMemoEnabled()) {
            final int memoSlaveJoins = runner.getMemoSlaveJoinRuns();
            if (memoSlaveJoins >= MIN_MEMO_SLAVE_JOINS) {
                Assert.assertTrue(
                        "the memoization on/off axis compared the memoized slave timestamp of none of the " + memoSlaveJoins
                                + " temporal joins over a slave that computes its timestamp; the axis looks vacuous",
                        runner.getMemoSlaveTimestampRuns() > 0
                );
            } else {
                final int temporalJoinGenerated = generatedByShape[QueryShape.TEMPORAL_JOIN.ordinal()];
                Assert.assertFalse(
                        "none of the " + temporalJoinGenerated + " temporal joins ran over a slave that computes its timestamp;"
                                + " the generator no longer feeds the memoization on/off axis",
                        memoSlaveJoins == 0 && temporalJoinGenerated >= MIN_TEMPORAL_JOINS_FOR_MEMO_SLAVE
                );
                LOG.info().$("fuzz memoization axis below the sample size, NOT guarded this run: ")
                        .$(memoSlaveJoins).$('/').$(MIN_MEMO_SLAVE_JOINS)
                        .$(" temporal joins over a slave that computes its timestamp; raise -D").$(FuzzConfig.QUERIES_PROP).$(" to guard it")
                        .$();
            }
        }
        // Guard the reference axis against going vacuous. It compares only when a grouping sets
        // query and its UNION ALL rewrite both run, so a rewrite that stops compiling would leave
        // every grouping sets query unchecked against it while the shape still counts as accepted.
        final int groupingSetsGenerated = generatedByShape[QueryShape.GROUPING_SETS.ordinal()];
        if (groupingSetsGenerated >= MIN_SHAPE_QUERIES_FOR_ACCEPT_FLOOR) {
            Assert.assertTrue(
                    "the reference axis compared none of the " + groupingSetsGenerated
                            + " grouping sets queries; the UNION ALL rewrite looks out of step with the engine",
                    runner.getReferenceAxisRuns() > 0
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
            return;
        }
        for (FaultType type : FaultType.values()) {
            Assert.assertTrue(
                    "fault type " + type.name() + " was never offered to the runner; that injector looks disarmed",
                    runner.isFaultTypeAvailable(type)
            );
        }
        if (faultGen >= MIN_FAULT_QUERIES_FOR_FIRE_FLOOR) {
            Assert.assertTrue(
                    "fault injection ran on " + faultGen + " queries but no fault fired; the injector looks disarmed",
                    runner.getFaultsFired() > 0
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
     * Says whether a working planner, one that runs FUSED_SHARE_BASELINE of the completed
     * comparisons on the fused plan, would run {@code selected} or fewer of {@code completed} on it
     * with a chance below FUSED_SHARE_FALSE_ALARM.
     */
    static boolean isFusedShareImplausible(int selected, int completed) {
        return binomialLowerTail(selected, completed, FUSED_SHARE_BASELINE) < FUSED_SHARE_FALSE_ALARM;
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
        return switch (shape) {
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
            case POSTING -> hasPostingIndexedSymbol(tables)
                    ? null
                    : "the run's random schema drew no posting-indexed SYMBOL, so PostingClause.tryGenerate returns null on every draw";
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

    static void logSchema(FuzzTable t) {
        StringBuilder sb = new StringBuilder("fuzz schema ").append(t.getName())
                .append(" (parquet=").append(t.getParquetMode());
        if (t.getParquetPartitions() != null) {
            sb.append(" partitions=[").append(t.getParquetPartitions()).append(']');
        }
        if (t.getCompositeDay() != null) {
            sb.append(" composite=").append(t.getCompositeDay());
        }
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
