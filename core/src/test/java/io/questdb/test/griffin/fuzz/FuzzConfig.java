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

import io.questdb.std.Hash;
import io.questdb.std.Rnd;
import io.questdb.test.griffin.HashJoinBuildMode;
import io.questdb.test.griffin.HashJoinPayloadLayout;

/**
 * Lightweight knobs driving table and query budgets. Query count can be
 * overridden via {@code -Dquestdb.fuzz.queries=N} without touching the
 * test itself, so a developer can crank it up when hunting issues.
 */
public final class FuzzConfig {
    public static final String DIFF_ENGINE_PROP = "questdb.fuzz.diff.engine";
    public static final String DIFF_FUSED_PROP = "questdb.fuzz.diff.fused";
    public static final String DIFF_JIT_PROP = "questdb.fuzz.diff.jit";
    public static final String DIFF_MAP_PAGE_PROP = "questdb.fuzz.diff.mappage";
    public static final String DIFF_REUSE_PROP = "questdb.fuzz.diff.reuse";
    public static final String DIFF_SHADOW_PROP = "questdb.fuzz.diff.shadow";
    public static final String DIFF_STREAM_PROP = "questdb.fuzz.diff.stream";
    public static final String DUMP_PROP = "questdb.fuzz.dump";
    public static final String FAULTS_PROP = "questdb.fuzz.faults";
    public static final String FAULT_PARALLEL_PROP = "questdb.fuzz.fault.parallel";
    public static final String FAULT_PCT_PROP = "questdb.fuzz.fault.pct";
    public static final String GROUPING_SETS_PROP = "questdb.fuzz.groupingsets";
    public static final String HASH_JOIN_BUILD_PROP = "questdb.fuzz.hashjoin.build";
    public static final String HASH_JOIN_PAYLOAD_PROP = "questdb.fuzz.hashjoin.payload";
    public static final String HASH_JOIN_PROP = "questdb.fuzz.hashjoin";
    public static final String HORIZON_JOIN_PROP = "questdb.fuzz.horizonjoin";
    public static final String LATEST_ON_PROP = "questdb.fuzz.lateston";
    public static final String OUTER_JOIN_PROP = "questdb.fuzz.outerjoin";
    public static final String QUERIES_PROP = "questdb.fuzz.queries";
    public static final String ROWS_PROP = "questdb.fuzz.rows";
    public static final String SET_OPERATION_PROP = "questdb.fuzz.setop";
    // The day the rows of every fuzz table start at.
    public static final String TS_START = "2024-01-01";
    public static final String VERIFY_CURSOR_PROP = "questdb.fuzz.verify.cursor";
    public static final String WINDOW_JOIN_PROP = "questdb.fuzz.windowjoin";
    public static final String WINDOW_PROP = "questdb.fuzz.window";
    private static final int CONCURRENT_NUM_QUERIES = 50;
    // Queries per run when nothing overrides it, i.e. what CI executes. Sized so that every query
    // shape the run can draw clears MIN_SHAPE_QUERIES_FOR_ACCEPT_FLOOR (QueryFuzzDriver) and the
    // "this generator has stopped compiling" guard actually holds it. Measured queries per shape,
    // on one seed that drew a posting-indexed SYMBOL:
    //
    //   budget | GROUP_BY SAMPLE_BY SIMPLE WINDOW LATEST_ON POSTING HORIZON_JOIN TEMPORAL_JOIN WINDOW_JOIN HASH_JOIN_GROUP_BY
    //      100 |        9        28     14      8         6       3            3             6           3                  6
    //     1000 |      120       207    131    102        49      56           43            37          44                 52
    //
    // At 100 only SAMPLE_BY reached the floor of 25, so the guard was dormant for the other nine
    // shapes - every join shape among them. At 1000 all ten clear it on this seed, for ~3s more
    // (1.9s -> 4.6s), which is noise next to the build it rides on. The same budget also gives the
    // fused on/off axis in QueryRunner enough completed comparisons for its own floor: 30 to 41
    // over ten measured default runs, against a sample floor of 25.
    //
    // Read POSTING's figures as conditional on the seed: PostingClause generates only when the
    // run's random schema draw put a posting-indexed SYMBOL on some table, which
    // FuzzTableFactory.assignIndexes decides per SYMBOL column. On a run that drew none - 7 of the
    // 40 measured - no budget lifts POSTING off zero and it reports 0/0 whatever the budget.
    // QueryFuzzDriver checks that precondition before it asserts a shape generated anything, so those
    // runs stay green instead of failing a working generator.
    private static final int DEFAULT_NUM_QUERIES = 1_000;
    private static final int MAX_SMALL_PAGE_FRAME_ROWS = 32;
    // A SAMPLE BY FILL over a join, keyed on a column from each side, emits one row per pair
    // of joined rows and bucket, and a LEFT JOIN after a join one per pair of joined rows and
    // row of the third table that the ON keeps. On forConcurrency's tables either reaches tens
    // of millions of rows, more than the sort budget and QueryRunner's copies of the result can
    // take in the time a concurrent run gives a query.
    static final long MAX_JOIN_ROWS = 3_000_000;

    private final boolean isDiffFusedEnabled;
    private final boolean isDiffEngineEnabled;
    private final boolean isDiffJitEnabled;
    private final boolean isDiffMapPageEnabled;
    private final boolean isDiffReuseEnabled;
    private final boolean isDiffShadowEnabled;
    private final boolean isDiffStreamEnabled;
    private final boolean isFaultInjectionEnabled;
    private final boolean isGroupingSetsEnabled;
    private final boolean isHashJoinEnabled;
    private final boolean isHorizonJoinEnabled;
    private final boolean isLatestOnEnabled;
    private final boolean isOuterJoinEnabled;
    private final boolean isParallelFaultEnabled;
    private final boolean isSetOperationEnabled;
    private final boolean isSmallDataShared;
    private final boolean isVerifyCursorEnabled;
    private final boolean isWindowEnabled;
    private final boolean isWindowJoinEnabled;
    private final String dumpPath;
    private final int faultProbabilityPct;
    private final HashJoinBuildMode hashJoinBuildMode;
    // Null leaves the fused hash join GROUP BY's payload copy rule to the defaults.
    private final HashJoinPayloadLayout hashJoinPayloadLayout;
    private final int maxColumnsPerTable;
    private final int minColumnsPerTable;
    private final int numQueries;
    private final int numTables;
    private final int pageFrameMaxRows;
    private final int rowsPerTable;
    private final long stepMicros;
    private final String tsStart;

    public FuzzConfig(Rnd rnd) {
        this(rnd, DEFAULT_NUM_QUERIES);
    }

    public FuzzConfig(Rnd rnd, int defaultNumQueries) {
        // 30 minutes: 60..150 rows cover 30..75 hours, so 2-4 DAY partitions.
        this(rnd, 60, 90, 30L * 60L * 1_000_000L, defaultNumQueries);
    }

    private FuzzConfig(Rnd rnd, int minRowsPerTable, int rowsPerTableRange, long stepMicros, int defaultNumQueries) {
        this(rnd, minRowsPerTable, rowsPerTableRange, stepMicros, defaultNumQueries, true, true);
    }

    private FuzzConfig(Rnd rnd, int minRowsPerTable, int rowsPerTableRange, long stepMicros, int defaultNumQueries, boolean defaultMapPage, boolean defaultFaults) {
        // Half of the runs cut each day of at most 48 rows into frames, so that buckets cross frames.
        this.pageFrameMaxRows = rnd.nextBoolean() ? 1 + rnd.nextInt(MAX_SMALL_PAGE_FRAME_ROWS) : 0;
        // At least two: QueryGenerator gates every join shape (TEMPORAL, HORIZON, WINDOW JOIN) on
        // tables.size() >= 2, so a single-table run generated none of them at all - whatever the
        // query budget - and one run in three drew exactly one table. No shape needs a lone table
        // (the others just pick one at random), so the floor costs nothing and keeps the join
        // generators in every run.
        this.numTables = 2 + rnd.nextInt(2);
        final int drawnRows = minRowsPerTable + rnd.nextInt(rowsPerTableRange);
        final Integer rowsOverride = Integer.getInteger(ROWS_PROP);
        this.rowsPerTable = rowsOverride != null && rowsOverride > 0 ? rowsOverride : drawnRows;
        // Wide enough that one table takes a real slice off the shuffled type
        // deck FuzzTableFactory deals from, so a run covers a good part of the
        // type registry even when it builds a single table.
        this.minColumnsPerTable = 5;
        this.maxColumnsPerTable = 12;
        // Keep large row overrides within 3-4 DAY partitions of 2024 so single-year
        // Parquet exports and DAY partition layouts stay bounded.
        this.stepMicros = rowsOverride != null && rowsOverride > 1_000
                ? Math.max(1_000L, (3L * 24L * 60L * 60L * 1_000_000L) / this.rowsPerTable)
                : stepMicros;
        this.tsStart = TS_START;
        this.numQueries = Integer.getInteger(QUERIES_PROP, defaultNumQueries);
        this.dumpPath = System.getProperty(DUMP_PROP);
        this.isDiffEngineEnabled = Boolean.parseBoolean(System.getProperty(DIFF_ENGINE_PROP, "true"));
        this.isDiffJitEnabled = Boolean.parseBoolean(System.getProperty(DIFF_JIT_PROP, "true"));
        this.isDiffShadowEnabled = Boolean.parseBoolean(System.getProperty(DIFF_SHADOW_PROP, "true"));
        // Runs every equi-join GROUP BY query with the fused hash join GROUP BY on and off and
        // compares the results (see QueryRunner). Pass -Dquestdb.fuzz.diff.fused=false to drop
        // the comparison and keep the shape.
        this.isDiffFusedEnabled = Boolean.parseBoolean(System.getProperty(DIFF_FUSED_PROP, "true"));
        // Runs every query whose plan uses the stream GROUP BY again with it off and compares the results.
        this.isDiffStreamEnabled = Boolean.parseBoolean(System.getProperty(DIFF_STREAM_PROP, "true"));
        // Reruns every differential query with a map page of a few hundred bytes at most and
        // compares the results (see QueryRunner). Pass -Dquestdb.fuzz.diff.mappage=false
        // to drop the comparison.
        this.isDiffMapPageEnabled = defaultMapPage && Boolean.parseBoolean(System.getProperty(DIFF_MAP_PAGE_PROP, "true"));
        // Runs every query twice from one batch plan, the second execution beside the first and for a context of
        // another worker count, and compares the rows (see QueryRunner). Pass -Dquestdb.fuzz.diff.reuse=false to drop
        // the comparison.
        this.isDiffReuseEnabled = Boolean.parseBoolean(System.getProperty(DIFF_REUSE_PROP, "true"));
        this.isVerifyCursorEnabled = Boolean.parseBoolean(System.getProperty(VERIFY_CURSOR_PROP, "true"));
        this.isFaultInjectionEnabled = defaultFaults && Boolean.parseBoolean(System.getProperty(FAULTS_PROP, "true"));
        this.faultProbabilityPct = Integer.getInteger(FAULT_PCT_PROP, 15);
        // On by default, like fault injection: parallel fault injection runs
        // fault-injected queries with parallel SQL execution enabled so the
        // parallel filter / GROUP BY / top-K reduce error paths get exercised by
        // the crash-and-recover oracle. All three fault types run in parallel: the
        // query loop halts the writer pool, so no background job competes (FUNCTION
        // is data-scoped, FILE is scoped to the query execution, and MALLOC's
        // process-global RSS ceiling can only be tripped by the query's own
        // allocations; see the runFuzz fault branch). Pass
        // -Dquestdb.fuzz.fault.parallel=false to run every fault serially.
        this.isParallelFaultEnabled = isParallelFaultConfigured();
        // On by default, like fault injection: window-function shapes still
        // surface unfixed window-function defects, so the run goes red on the
        // seeds that hit them until those are fixed. Pass
        // -Dquestdb.fuzz.window=false to exercise the rest of the corpus.
        this.isWindowEnabled = Boolean.parseBoolean(System.getProperty(WINDOW_PROP, "true"));
        // HORIZON JOIN and WINDOW JOIN shapes share the 15% join band with the
        // temporal joins (see QueryGenerator). On by default; pass
        // -Dquestdb.fuzz.horizonjoin=false / -Dquestdb.fuzz.windowjoin=false to
        // drop either kind and give the band back to the remaining join shapes.
        this.isHorizonJoinEnabled = Boolean.parseBoolean(System.getProperty(HORIZON_JOIN_PROP, "true"));
        this.isWindowJoinEnabled = Boolean.parseBoolean(System.getProperty(WINDOW_JOIN_PROP, "true"));
        // Equi-join GROUP BY shapes, the ones the fused hash join GROUP BY replaces, carve a band
        // out of the GROUP BY range (see QueryGenerator). On by default; pass
        // -Dquestdb.fuzz.hashjoin=false to drop them, for example while investigating a failure,
        // and give the band back to GROUP BY.
        this.isHashJoinEnabled = Boolean.parseBoolean(System.getProperty(HASH_JOIN_PROP, "true"));
        // ROLLUP, CUBE and GROUPING SETS shapes also carve a band out of the GROUP BY range (see
        // QueryGenerator), and QueryRunner checks each against its UNION ALL rewrite. On by
        // default; pass -Dquestdb.fuzz.groupingsets=false to drop them.
        this.isGroupingSetsEnabled = Boolean.parseBoolean(System.getProperty(GROUPING_SETS_PROP, "true"));
        // The fuzz tables share one row count, so the default rule copies a build's payload unless
        // a probe interval leaves the probe under half the build. Pass
        // -Dquestdb.fuzz.hashjoin.payload=row_ids or =copied to force every fused query onto one
        // layout; the fused on/off axis then checks that one.
        final String payloadLayout = System.getProperty(HASH_JOIN_PAYLOAD_PROP);
        this.hashJoinPayloadLayout = payloadLayout != null ? HashJoinPayloadLayout.valueOf(payloadLayout.toUpperCase()) : null;
        // The fuzz tables are far below the row count from which a fused build runs on the workers,
        // so a run forces the build mode: -Dquestdb.fuzz.hashjoin.build=serial or =parallel, or,
        // without the property, a mode that the seed picks without drawing from it, so that a seed
        // replays the same queries whichever mode it picks.
        final String buildMode = System.getProperty(HASH_JOIN_BUILD_PROP);
        this.hashJoinBuildMode = buildMode != null
                ? HashJoinBuildMode.valueOf(buildMode.toUpperCase())
                : ((rnd.getSeed0() ^ rnd.getSeed1()) & 1) == 0 ? HashJoinBuildMode.SERIAL : HashJoinBuildMode.PARALLEL;
        // LATEST ON shapes (latest row per PARTITION BY key) carve a band out of
        // the SIMPLE range (see QueryGenerator). On by default, like window. Pass
        // -Dquestdb.fuzz.lateston=false to drop them and give the band back to
        // SIMPLE.
        this.isLatestOnEnabled = Boolean.parseBoolean(System.getProperty(LATEST_ON_PROP, "true"));
        // Outer joins that a WHERE reduces, and a key-less LEFT JOIN after a keyed join, carve a
        // band out of the SAMPLE BY range (see QueryGenerator). On by default; pass
        // -Dquestdb.fuzz.outerjoin=false to drop them and give the band back to SAMPLE BY.
        this.isOuterJoinEnabled = Boolean.parseBoolean(System.getProperty(OUTER_JOIN_PROP, "true"));
        // Set operations over branches of different column types carve a band out of the SAMPLE BY
        // range (see QueryGenerator). On by default; pass -Dquestdb.fuzz.setop=false to drop them
        // and give the band back to SAMPLE BY.
        this.isSetOperationEnabled = Boolean.parseBoolean(System.getProperty(SET_OPERATION_PROP, "true"));
        // The tables hold fewer rows than one batch, which the batch engine reads on the thread of the query alone, so
        // three runs in four share them between its drivers all the same. The seed picks without drawing from it, as it
        // picks the hash join build mode.
        this.isSmallDataShared = new Rnd(Hash.hashLong64(rnd.getSeed1()), Hash.hashLong64(rnd.getSeed0())).nextInt(4) != 0;
    }

    public static FuzzConfig forConcurrency(Rnd rnd) {
        return new FuzzConfig(rnd, 600, 1_200, 3L * 60L * 1_000_000L, CONCURRENT_NUM_QUERIES);
    }

    /**
     * Multi-morsel configuration: tables exceed two 2,048-row batches across multiple DAY partitions
     * so window-over-filter, sort, join, and read_parquet paths exercise multi-morsel execution.
     */
    public static FuzzConfig forMultiMorsel(Rnd rnd) {
        // 4_500..5_000 rows at 60s step = ~3.1..3.5 days (3-4 DAY partitions within 2024).
        return new FuzzConfig(rnd, 4_500, 500, 60L * 1_000_000L, 60, false, false);
    }

    /**
     * {@link #isParallelFaultEnabled()} before a run draws its configuration.
     */
    public static boolean isParallelFaultConfigured() {
        return Boolean.parseBoolean(System.getProperty(FAULT_PARALLEL_PROP, "true"));
    }

    public String getDumpPath() {
        return dumpPath;
    }

    public int getFaultProbabilityPct() {
        return faultProbabilityPct;
    }

    public HashJoinBuildMode getHashJoinBuildMode() {
        return hashJoinBuildMode;
    }

    public HashJoinPayloadLayout getHashJoinPayloadLayout() {
        return hashJoinPayloadLayout;
    }

    public int getMaxColumnsPerTable() {
        return maxColumnsPerTable;
    }

    public int getMinColumnsPerTable() {
        return minColumnsPerTable;
    }

    public int getNumQueries() {
        return numQueries;
    }

    public int getNumTables() {
        return numTables;
    }

    public int getPageFrameMaxRows() {
        return pageFrameMaxRows;
    }

    public int getRowsPerTable() {
        return rowsPerTable;
    }

    public long getStepMicros() {
        return stepMicros;
    }

    public String getTsStart() {
        return tsStart;
    }

    public boolean isDiffFusedEnabled() {
        return isDiffFusedEnabled;
    }

    public boolean isDiffEngineEnabled() {
        return isDiffEngineEnabled;
    }

    public boolean isDiffJitEnabled() {
        return isDiffJitEnabled;
    }

    public boolean isDiffMapPageEnabled() {
        return isDiffMapPageEnabled;
    }

    public boolean isDiffReuseEnabled() {
        return isDiffReuseEnabled;
    }

    public boolean isDiffShadowEnabled() {
        return isDiffShadowEnabled;
    }

    public boolean isDiffStreamEnabled() {
        return isDiffStreamEnabled;
    }

    public boolean isFaultInjectionEnabled() {
        return isFaultInjectionEnabled;
    }

    public boolean isGroupingSetsEnabled() {
        return isGroupingSetsEnabled;
    }

    public boolean isHashJoinEnabled() {
        return isHashJoinEnabled;
    }

    public boolean isHorizonJoinEnabled() {
        return isHorizonJoinEnabled;
    }

    /**
     * Whether a SAMPLE BY FILL at this interval over a join of two of this config's tables,
     * keyed on a column from each side, can emit more than {@link #MAX_JOIN_ROWS} rows.
     */
    public boolean isJoinFillTooLarge(long intervalMicros) {
        // +2 for the partial buckets at both ends
        return isJoinTooLarge((long) rowsPerTable * stepMicros / intervalMicros + 2);
    }

    /**
     * Whether a join of two of this config's tables on a key column, each of whose rows pairs
     * with {@code pairedRows} rows, can emit more than {@link #MAX_JOIN_ROWS} rows. The join keys
     * sym and vk draw 8 values plus NULL with equal probability, and NULL keys match, so about a
     * ninth of all row pairs join; an eighth leaves margin.
     */
    public boolean isJoinTooLarge(long pairedRows) {
        return (long) rowsPerTable * rowsPerTable / 8 * pairedRows > MAX_JOIN_ROWS;
    }

    public boolean isLatestOnEnabled() {
        return isLatestOnEnabled;
    }

    public boolean isOuterJoinEnabled() {
        return isOuterJoinEnabled;
    }

    public boolean isParallelFaultEnabled() {
        return isParallelFaultEnabled;
    }

    public boolean isSetOperationEnabled() {
        return isSetOperationEnabled;
    }

    /**
     * Whether the drivers of the batch engine share the rows of the run's tables however few they are, see
     * {@link io.questdb.griffin.batch.BatchTestHooks#setSmallDataShared}.
     */
    public boolean isSmallDataShared() {
        return isSmallDataShared;
    }

    public boolean isVerifyCursorEnabled() {
        return isVerifyCursorEnabled;
    }

    public boolean isWindowEnabled() {
        return isWindowEnabled;
    }

    public boolean isWindowJoinEnabled() {
        return isWindowJoinEnabled;
    }
}
