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

package io.questdb.test.griffin.batch;

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.mv.MatViewRefreshSqlExecutionContext;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cutlass.SelectCache;
import io.questdb.cutlass.parquet.HybridColumnMaterializer;
import io.questdb.cutlass.parquet.ParquetExportMode;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryRegistry;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.plan.BatchExplain;
import io.questdb.griffin.batch.BatchExecution;
import io.questdb.griffin.batch.BatchRecordCursorFactory;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.PlanAnalysis.Metric;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.batch.scan.TableScan;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.griffin.engine.ops.UpdateOperation;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.test.TestCloseCounterFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.griffin.plan.logical.PlanNodePools;
import io.questdb.griffin.plan.logical.ProjectPlan;
import io.questdb.griffin.plan.logical.ScanPlan;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.AssociativeCache;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.Chars;
import io.questdb.std.ConcurrentAssociativeCache;
import io.questdb.std.DefaultConcurrentCacheConfiguration;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntIntHashMap;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rnd;
import io.questdb.std.SimpleAssociativeCache;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.CustomisableRunnable;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;
import org.junit.function.ThrowingRunnable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;


public class BatchPlanExecutionTest extends AbstractCairoTest {
    // the rows of table t of createPlanSplitTables, its ids in scan order
    private static final int PLAN_SPLIT_T_ROWS = 20_000;

    // the shapes of PLAN_SPLIT_SHAPES with a LONG parameter
    private static final String[] PLAN_SPLIT_BIND_SHAPES = {
            "SELECT id, v FROM t WHERE v > $1 AND k = 'k1'",
            "SELECT k, count() c, sum(id) s FROM t WHERE id > $1 GROUP BY k ORDER BY k",
            "SELECT t.id, u.w FROM t JOIN u ON k WHERE t.id > $1",
            "SELECT id, row_number() OVER (PARTITION BY k ORDER BY ts) rn FROM t WHERE id > $1",
            "SELECT id, v FROM t WHERE v > (SELECT avg(v) FROM t WHERE id > $1)",
            "SELECT k FROM t WHERE id > $1 UNION SELECT k FROM u"
    };

    // the aggregate families, beside the shapes of BatchCachedPlanBenchmark, that return their rows in a fixed order:
    // aggregates and SAMPLE BY whose drivers keep partial states, a FILL over them, grouping sets, a linear fill from
    // FROM to TO and the fused order-sensitive aggregate
    private static final PlanSplitShape[] PLAN_SPLIT_AGGREGATE_ORDERED_SHAPES = {
            new PlanSplitShape("SELECT count() c, sum(id) s, min(id) mn, max(ts) mx FROM t WHERE id < 7_000", false, true),
            new PlanSplitShape("SELECT k, count() c, sum(id) s FROM t WHERE k = 'k1' GROUP BY k", false, true),
            new PlanSplitShape("SELECT k, count() c, sum(v) s FROM t WHERE id < 7_000 GROUP BY ROLLUP(k)", false, true),
            new PlanSplitShape("SELECT ts, count() c, sum(id) s FROM t WHERE id < 7_000 SAMPLE BY 30m ALIGN TO FIRST OBSERVATION", false, true),
            new PlanSplitShape("SELECT ts, count() c, sum(id) s FROM t WHERE id % 3_600 < 600 SAMPLE BY 10m FILL(PREV) ALIGN TO FIRST OBSERVATION",
                    false, true),
            new PlanSplitShape("SELECT ts, avg(v) a, haversine_dist_deg(v % 80, v % 80, ts) h FROM t WHERE id % 3_600 < 600 SAMPLE BY 10m "
                    + "FROM '1970-01-01' TO '1970-01-01T07' FILL(LINEAR)", false, true),
            new PlanSplitShape("SELECT count() c, sum(id) s FROM (SELECT k, id, rnd_int(0, 9, 0) r FROM t WHERE id < 7_000) WHERE r >= 0", false, true)
    };

    // the aggregate families with a LONG parameter, over the tables of createPlanSplitTables: keyed and global
    // aggregates whose drivers keep partial states and serial ones, grouping sets, SAMPLE BY whose drivers keep partial
    // states, with FILL(PREV) over them and with order-sensitive aggregates, and serial ones with FILL(NULL), FILL(42),
    // FILL(LINEAR) from FROM to TO and in a time zone, the fused order-sensitive aggregate, keyed and global, a GROUP
    // BY over a scan the plan proves empty, a FILL over a sort of a calendar SAMPLE BY and a partitioned aggregate over
    // a UNION ALL
    private static final PlanSplitAggregateShape[] PLAN_SPLIT_AGGREGATE_SHAPES = {
            new PlanSplitAggregateShape("SELECT k, count() c, sum(id) s, min(id) m FROM t WHERE id > $1 GROUP BY k", false, true, true),
            new PlanSplitAggregateShape("SELECT k, count() c, sum(v) s FROM t WHERE id > $1 GROUP BY k", false, true, true),
            new PlanSplitAggregateShape("SELECT count() c, sum(id) s, min(id) mn, max(ts) mx FROM t WHERE id > $1", true, true, true),
            new PlanSplitAggregateShape("SELECT count() c, avg(v) a FROM t WHERE id > $1", true, true, true),
            new PlanSplitAggregateShape("SELECT k, count() c, sum(v) s FROM t WHERE id > $1 GROUP BY ROLLUP(k)", false, true, true),
            new PlanSplitAggregateShape("SELECT ts, count() c, sum(id) s FROM t WHERE id > $1 SAMPLE BY 30m ALIGN TO FIRST OBSERVATION", true, true, true),
            new PlanSplitAggregateShape("SELECT ts, k, count() c, max(id) m FROM t WHERE id > $1 SAMPLE BY 30m ALIGN TO FIRST OBSERVATION", true, true, true),
            new PlanSplitAggregateShape("SELECT ts, first(v) f, last(id) l FROM t WHERE id > $1 SAMPLE BY 1h ALIGN TO FIRST OBSERVATION", true, true, true),
            new PlanSplitAggregateShape("SELECT ts, count() c, sum(id) s FROM t WHERE id % 3_600 < 600 AND id > $1 SAMPLE BY 10m FILL(PREV) "
                    + "ALIGN TO FIRST OBSERVATION", true, true, true),
            new PlanSplitAggregateShape("SELECT ts, k, sum(v) s FROM t WHERE id % 3_600 < 600 AND id > $1 SAMPLE BY 10m FILL(NULL) "
                    + "ALIGN TO FIRST OBSERVATION", true, true, true),
            new PlanSplitAggregateShape("SELECT ts, sum(v) s, count() c FROM t WHERE id % 3_600 < 600 AND id > $1 SAMPLE BY 10m FILL(42) "
                    + "ALIGN TO FIRST OBSERVATION", true, true, true),
            // the distance interpolates through the values of its state
            new PlanSplitAggregateShape("SELECT ts, avg(v) a, haversine_dist_deg(v % 80, v % 80, ts) h, sum(id) s FROM t WHERE id % 3_600 < 600 "
                    + "AND id > $1 SAMPLE BY 10m FROM '1970-01-01' TO '1970-01-01T07' FILL(LINEAR)", true, true, true),
            new PlanSplitAggregateShape("SELECT ts, avg(v) a FROM t WHERE id % 3_600 < 600 AND id > $1 SAMPLE BY 1h FILL(LINEAR) "
                    + "ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'", true, true, true),
            new PlanSplitAggregateShape("SELECT k, count(r) c, sum(id) s FROM (SELECT k, id, rnd_int(0, 9, 0) r FROM t WHERE id > $1) GROUP BY k", false, true, true),
            new PlanSplitAggregateShape("SELECT count() c, sum(id) s FROM (SELECT k, id, rnd_int(0, 9, 0) r FROM t WHERE id > $1) WHERE r >= 0", true, true, true),
            new PlanSplitAggregateShape("SELECT k, count() c FROM t WHERE 1 = 2 GROUP BY k", false, true, false),
            // the FILL orders the buckets of the calendar SAMPLE BY through a sort descriptor, so a later execution
            // instantiates the plan instead of generating it again, as it did while sorts had no descriptors
            new PlanSplitAggregateShape("SELECT ts, sum(v) s FROM t WHERE id % 3_600 < 600 AND id > $1 SAMPLE BY 10m FROM '1970-01-01' TO '1970-01-01T07' "
                    + "FILL(42)", true, true, true),
            // the set's branches are described, so one driver aggregates it serially and more drivers aggregate its
            // rows in partitions, both from descriptors
            new PlanSplitAggregateShape("SELECT k, count() c, sum(id) s FROM (SELECT k, id FROM t WHERE id > $1 UNION ALL SELECT k, w FROM u) GROUP BY k",
                    false, true, true),
            // sub-queries that read the parameter, which an execution builds from their plans: in an aggregate's
            // argument, which one driver aggregates, in a computed key, in a SAMPLE BY with and without a fill, in an
            // aggregate over a set, and in the filter under partial aggregates, whose drivers each read their own
            new PlanSplitAggregateShape("SELECT k, sum(CASE WHEN id > (SELECT max(w) FROM u WHERE w > $1) THEN id ELSE 0 END) s FROM t GROUP BY k",
                    false, true, true),
            new PlanSplitAggregateShape("SELECT CASE WHEN id > (SELECT max(w) * 100 FROM u WHERE w > $1) THEN 'hi' ELSE 'lo' END g, count() c FROM t "
                    + "GROUP BY 1", false, true, true),
            new PlanSplitAggregateShape("SELECT ts, max(CASE WHEN id > (SELECT max(w) FROM u WHERE w > $1) THEN id END) m FROM t SAMPLE BY 1h "
                    + "ALIGN TO FIRST OBSERVATION", true, true, true),
            new PlanSplitAggregateShape("SELECT ts, sum(CASE WHEN id > (SELECT max(w) FROM u WHERE w > $1) THEN id END) s FROM t WHERE id % 3_600 < 600 "
                    + "SAMPLE BY 10m FILL(PREV) ALIGN TO FIRST OBSERVATION", true, true, true),
            new PlanSplitAggregateShape("SELECT k, count() c, sum(CASE WHEN id > (SELECT max(w) FROM u WHERE w > $1) THEN id ELSE 0 END) s "
                    + "FROM (SELECT k, id FROM t WHERE id > $1 UNION ALL SELECT k, w FROM u) GROUP BY k", false, true, true),
            new PlanSplitAggregateShape("SELECT k, count() c, max(id) m FROM t WHERE v > (SELECT max(w) / 100 FROM u WHERE w > $1) GROUP BY k",
                    false, true, true)
    };

    // the shapes of the converted families with a LONG parameter, over the tables of createPlanSplitTables and of
    // createDescribedTables: filters with a SYMBOL binding, computed and lazy projections, LIMITs over the scan,
    // symbol patterns, static intervals, an index read and a scan of Parquet partitions; the read of an index in key
    // order, whose fetch of the rows of each key generated each execution while it had no descriptor, under a LIMIT,
    // under a filter and a projection with an offset LIMIT, and under a filter over it; and a filter that reads the
    // frames of its scan, a volatile predicate over rows whose batches span whole frames, which generated each execution
    // while it had no descriptor
    private static final String[] PLAN_SPLIT_DESCRIBED_SHAPES = {
            "SELECT id, v FROM t WHERE v > $1 AND k = 'k1'",
            "SELECT id, v * 2 w, k FROM t WHERE id > $1",
            "SELECT id + $1 a, a * 2 b FROM t WHERE k = 'k2'",
            "SELECT id, v FROM t WHERE id > $1 LIMIT -3",
            "SELECT id, v FROM t WHERE id > $1 LIMIT 5, 9",
            "SELECT id FROM t WHERE k ~ 'k[12]' AND id > $1",
            "SELECT id, v FROM t WHERE ts IN '1970-01-01T02' AND id > $1",
            "SELECT id, k FROM ti WHERE k = 'k3' AND id > $1",
            "SELECT id, k FROM ti WHERE k != 'k3' AND id > $1",
            "SELECT id, k FROM ti WHERE k ~ 'k[12]' AND id > $1",
            "SELECT id, v FROM tp WHERE v > $1 AND id % 3 = 0",
            // a filter over a projection in the drivers, and a gate that the parameter of each execution opens or not
            "SELECT id, w FROM (SELECT id, v * 2 w FROM t WHERE id > $1) WHERE w > 150",
            "SELECT id, v FROM t WHERE $1 > 15 LIMIT 4",
            "SELECT id, v FROM ti WHERE k IN ('k1', 'k3') AND ts IN '1970-01-01T02' AND id > $1 ORDER BY k LIMIT 3",
            "SELECT id + $1 x FROM ti WHERE k IN ('k2', 'k4') AND ts IN '1970-01-01T02' AND v > 90 ORDER BY k DESC LIMIT 2, 5",
            "SELECT * FROM (SELECT id, v FROM ti WHERE k IN ('k1', 'k3') AND ts IN '1970-01-01T02' AND id > $1 ORDER BY k) WHERE v > 97.5",
            "SELECT id, rnd_int(1, 2, 0) > 0 z FROM t WHERE rnd_int(1, 2, 0) > 0 AND id % 97 = $1 % 97"
    };

    // the shapes with sub-queries of plans made of converted families, with a LONG parameter, over the tables of
    // createPlanSplitTables and of createDescribedTables: a scalar sub-query in a filter, which each driver reads, and
    // in a projection, the keys of an index read and a symbol IN from a sub-query, a sub-query in a sub-query, and the
    // newest timestamp of a table, which its sub-query reads from the end of a backward scan
    private static final String[] PLAN_SPLIT_SUBQUERY_SHAPES = {
            "SELECT id, v FROM t WHERE v - 93 > (SELECT id % 7 FROM t WHERE id = $1)",
            "SELECT id, v FROM t WHERE v > (SELECT v FROM t WHERE id = $1) AND id < 300",
            "SELECT id, v < (SELECT v FROM t WHERE id = $1) l FROM t WHERE id < 30",
            "SELECT id, k FROM ti WHERE k IN (SELECT k FROM ti WHERE id = $1) AND id < 60",
            "SELECT id FROM t WHERE k IN (SELECT k FROM t WHERE id = $1) AND id < 40",
            "SELECT id FROM t WHERE v = (SELECT v FROM t WHERE id = (SELECT id + 1 FROM t WHERE id = $1)) AND id < 500",
            // two sub-queries, which an execution builds from the plan of each
            "SELECT id FROM t WHERE v > (SELECT v FROM t WHERE id = $1) AND v < (SELECT v FROM t WHERE id = $1 + 7) AND id < 400",
            "SELECT id, v FROM ti WHERE ts >= (SELECT max(ts) FROM ti) AND id > $1"
    };

    // the shapes of scans whose intervals runtime values bound, with a LONG parameter, over the table t of
    // createPlanSplitTables: parameters, a sub-query, text, and a function of the timestamp that the intervals invert,
    // also by the value of a sub-query, which the residual reads from the bound that the intervals share with it, below
    // and between two sub-queries, and as the master of a join; testPlanSplitNowBoundsEachExecution reads now()
    private static final String[] PLAN_SPLIT_INTERVAL_SHAPES = {
            "SELECT id, v FROM t WHERE ts BETWEEN ($1 * 1_000_000)::TIMESTAMP AND (($1 + 5) * 1_000_000)::TIMESTAMP",
            "SELECT id, v FROM t WHERE ts < (SELECT ts FROM t WHERE id = $1)",
            "SELECT id FROM t WHERE ts < ('1970-01-01T00:00:0' || ($1 % 7))",
            "SELECT id FROM t WHERE dateadd('s', 3, ts) < ($1 * 1_000_000)::TIMESTAMP AND v > 2",
            "SELECT id FROM t WHERE dateadd('s', 3, ts) = ($1 * 1_000_000)::TIMESTAMP",
            // a static interval after a runtime one, which the intervals hold in their place
            "SELECT id, v FROM t WHERE ts > ($1 * 1_000_000)::TIMESTAMP AND ts < '1970-01-01T00:01:30'",
            "SELECT id, v FROM t WHERE ts < '1970-01-01T00:01:30' AND ts > ($1 * 1_000_000)::TIMESTAMP",
            "SELECT id FROM t WHERE dateadd('s', 3, ts) < (SELECT ts FROM t WHERE id = $1) AND v > 3",
            "SELECT id FROM t WHERE dateadd('s', 3, ts) BETWEEN (SELECT ts FROM t WHERE id = $1) AND (SELECT ts FROM t WHERE id = $1 + 30)",
            "SELECT t.id, u.w FROM t JOIN u ON k WHERE dateadd('s', 3, t.ts) < (SELECT ts FROM t WHERE id = $1)"
    };

    // the reads of a posting index whose fetches and sources build for each execution, with a LONG parameter, over the
    // table tk of createIndexSourceTable: the read of the index in key order, under a LIMIT and in the order of each
    // key's rows descending, whose fetch reads the rows back from the frames of its Parquet partitions, and the distinct
    // keys of the index over the whole table, over static intervals and over runtime ones, which generated each
    // execution while they had no descriptors
    private static final String[] PLAN_SPLIT_INDEX_SOURCE_SHAPES = {
            "SELECT id, v FROM tk WHERE k IN ('k1', 'k3') AND ts IN '1970-01-01T02' AND id > $1 ORDER BY k LIMIT 30",
            "SELECT id, v FROM tk WHERE k IN ('k1', 'k3') AND ts IN '1970-01-01T02' AND id > $1 ORDER BY k, ts DESC",
            "SELECT DISTINCT k FROM tk",
            "SELECT DISTINCT k FROM tk WHERE ts < '1970-01-01T03'",
            "SELECT DISTINCT k FROM tk WHERE ts > ($1 * 1_000_000)::TIMESTAMP"
    };

    // the shapes of the scans of read_parquet() with a LONG parameter, over the file e.parquet of
    // testPlanSplitParquetScans: rows whose drivers filter them, which skip the row groups the statistics of
    // the filter's conditions rule out, an aggregate over them, and the rows of the call as one RECORD column, whose
    // segment generated each execution while it had no descriptor
    private static final String[] PLAN_SPLIT_PARQUET_SHAPES = {
            "SELECT x, d, s, ts FROM read_parquet('e.parquet') WHERE x > $1 * 1_000",
            "SELECT x, d FROM read_parquet('e.parquet') WHERE x % 3 = 0 AND x < $1 * 100",
            "SELECT s, count() c, sum(d) t FROM read_parquet('e.parquet') WHERE x > $1 GROUP BY s ORDER BY s",
            "SELECT x, count() c FROM (SELECT x, read_parquet('e.parquet') r FROM long_sequence($1 % 3 + 1)) GROUP BY x ORDER BY x"
    };

    // the shapes of table functions whose arguments read a LONG parameter: plain, filtered and projected rows, seeded
    // random values, timestamps, and a wait of no whole millisecond
    private static final String[] PLAN_SPLIT_FUNCTION_SHAPES = {
            "SELECT x FROM long_sequence($1)",
            "SELECT x, x * 2 y FROM long_sequence($1) WHERE x % 3 = 0",
            "SELECT x, rnd_int(1, 100, 0) r FROM long_sequence($1, 5, 7)",
            "SELECT * FROM generate_series(1, $1, 2)",
            "SELECT * FROM generate_series(0::TIMESTAMP, ($1 * 1_000_000)::TIMESTAMP, '7s')",
            "SELECT 1 x FROM sleep($1 * 0)"
    };

    // set operations whose later executions extract the runtime intervals of a branch's scan again, as a scan whose
    // runtime intervals keep no template under the test hook does, see BatchTestHooks#setIntervalTemplatesDeclined, with
    // a LONG parameter, over the tables of createPlanSplitTables and of createDescribedTables: such a branch as either
    // branch of a concatenation, a branch of a UNION and the right input of EXCEPT
    private static final String[] PLAN_SPLIT_EXTRACTED_SET_SHAPES = {
            "SELECT id FROM t WHERE id > $1 AND v > 97 UNION ALL SELECT id FROM ti WHERE ts < dateadd('y', 1, now()) AND v > 98",
            "SELECT id FROM ti WHERE ts < dateadd('y', 1, now()) AND v > 98 UNION ALL SELECT id FROM t WHERE id > $1 AND v > 97",
            "SELECT k FROM t WHERE id > $1 UNION SELECT k FROM ti WHERE ts < dateadd('y', 1, now()) AND k IN ('k1', 'k9')",
            "SELECT k FROM t WHERE id > $1 EXCEPT SELECT k FROM ti WHERE ts < dateadd('y', 1, now()) AND k IN ('k1', 'k9')"
    };
    // the shapes of the sorts, windows, LATEST ON and SELECT DISTINCT with a LONG parameter, over the tables of
    // createPlanSplitTables and of createDescribedTables
    private static final String[] PLAN_SPLIT_ORDERED_SHAPES = {
            // a full sort, a sort that computes its payload for the rows it emits, and Top K with a constant bound, a
            // bound the parameter sets, a negative bound and an offset
            "SELECT id, v, k FROM t WHERE id > $1 AND v < 3 ORDER BY v DESC, k, id",
            "SELECT id, v * 2 w, k FROM t WHERE id > $1 AND v < 2 ORDER BY id DESC",
            "SELECT id, v FROM t WHERE id > $1 ORDER BY id DESC LIMIT 5",
            "SELECT id, v FROM t WHERE v > 40 ORDER BY id DESC LIMIT $1",
            "SELECT id, v FROM t WHERE id > $1 ORDER BY v, id LIMIT -4",
            "SELECT id, v FROM t WHERE id > $1 ORDER BY id LIMIT 3, 9",
            // a sort over a backward scan, by a key with ties, which follow the frames of the scan
            "SELECT id, k FROM (SELECT id, k, ts FROM t WHERE id > $1 ORDER BY ts DESC LIMIT 3_000) ORDER BY k",
            // backward scan under multi-key ORDER BY ts DESC without a LIMIT, and delivered multi-key sort and window orders
            "SELECT id, ts, k FROM t WHERE id > $1 AND v < 3 ORDER BY ts DESC, k",
            "SELECT id, v, k FROM (SELECT id, v, k FROM t WHERE id > $1 ORDER BY v, k LIMIT 2_000) ORDER BY v, k",
            "SELECT id, v, k, sum(id) OVER (ORDER BY v, k) s FROM (SELECT id, v, k FROM t WHERE id > $1 ORDER BY v, k LIMIT 2_000)",
            // windows: ROWS and RANGE frames over the delivered order, which stream, a ranking whose partitions the
            // drivers compute, and a materialized window whose retained rows keep the scan's pages for the columns it
            // passes on
            "SELECT id, sum(v) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) s FROM t WHERE id > $1",
            "SELECT id, avg(v) OVER (ORDER BY ts RANGE BETWEEN 10 SECOND PRECEDING AND CURRENT ROW) a FROM t WHERE id > $1",
            "SELECT id, row_number() OVER (PARTITION BY k ORDER BY v DESC, id) rn FROM t WHERE id > $1",
            "SELECT id, k, v, rank() OVER (ORDER BY v) r FROM t WHERE id > $1 AND id < 5_000",
            // functions whose first pass reads the rows backward, over the input order and over an order of their own,
            // and a function of SYMBOL values
            "SELECT id, last_value(v) OVER () l FROM t WHERE id > $1 AND id < 3_000",
            "SELECT id, last_value(v) OVER (ORDER BY v DESC, id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) l FROM t WHERE id > $1 AND id < 3_000",
            "SELECT id, lag(k) OVER (ORDER BY ts) p FROM t WHERE id > $1 AND id < 3_000",
            // two rankings over one order, and a ranking over the winners of a LATEST ON, which reads no segment
            "SELECT id, rank() OVER (ORDER BY v) r, dense_rank() OVER (ORDER BY v) d FROM t WHERE id > $1 AND id < 3_000",
            "SELECT k, id, rank() OVER (ORDER BY v) r FROM (SELECT * FROM t WHERE id > $1 LATEST ON ts PARTITION BY k)",
            // LATEST ON: by a SYMBOL key, by a key whose hash partitions the drivers choose, over listed keys, through
            // the index of every key, and through the index of listed keys, whose sources evaluate the candidate
            // predicate
            "SELECT id, k, v, ts FROM t WHERE id > $1 LATEST ON ts PARTITION BY k",
            "SELECT id, k, v, ts FROM t WHERE id > $1 LATEST ON ts PARTITION BY v",
            "SELECT id, k, v, ts FROM t WHERE k IN ('k1', 'k3') AND id < 20_000 - $1 LATEST ON ts PARTITION BY k",
            "SELECT id, k, v, ts FROM t WHERE k = 'k2' AND id > $1 LATEST ON ts PARTITION BY k",
            "SELECT id, k, v, ts FROM t WHERE k != 'k3' AND id > $1 LATEST ON ts PARTITION BY k",
            // over a derived input, which it reads to its end
            "SELECT id, k, v, ts FROM (SELECT * FROM t WHERE id > $1 LIMIT 5_000) LATEST ON ts PARTITION BY k",
            "SELECT id, k, v, ts FROM ti LATEST ON ts PARTITION BY k",
            "SELECT id, k, v, ts FROM ti WHERE k = 'k2' AND id < 20_000 - $1 LATEST ON ts PARTITION BY k",
            "SELECT id, k, v, ts FROM ti WHERE k IN ('k1', 'k3') AND id % 7 = $1 % 7 LATEST ON ts PARTITION BY k",
            // SELECT DISTINCT over a window, of tuples and of the tuples of each timestamp
            "SELECT DISTINCT k, max(v) OVER (PARTITION BY k) m FROM t WHERE id > $1",
            "SELECT DISTINCT ts, k, max(v) OVER () m FROM t WHERE id > $1 AND id < 2_000"
    };

    // set operations whose lanes are described, with a LONG parameter, over the tables of createPlanSplitTables, of
    // createDescribedTables and t2 of testPlanSplitSetLanes: a branch that reads an index in key order, which
    // generated each execution while the fetch of its rows had no descriptor, as either branch of a concatenation, a
    // branch of a UNION and the right input of EXCEPT; and at four drivers the lanes that feed partial aggregates or a
    // parallel DISTINCT, which generated each execution while the lanes had no descriptors: in the drivers of the
    // branches' scans, of a UNION ALL, of an INTERSECT over a filtered right branch, of three branches, of an EXCEPT,
    // whose left drivers probe the right drivers' tuples, and of a UNION, and behind a fan-out of the operation, of an
    // EXCEPT, a UNION and a UNION over a computed branch, and the DISTINCT; one driver aggregates the operation's rows
    // serially
    private static final String[] PLAN_SPLIT_LANE_SET_SHAPES = {
            "SELECT id FROM t WHERE id > $1 AND v > 97 UNION ALL SELECT * FROM (SELECT id FROM ti WHERE k IN ('k1', 'k3') AND ts IN '1970-01-01T02' AND v > 98 ORDER BY k)",
            "SELECT * FROM (SELECT id FROM ti WHERE k IN ('k1', 'k3') AND ts IN '1970-01-01T02' AND v > 98 ORDER BY k) UNION ALL SELECT id FROM t WHERE id > $1 AND v > 97",
            "SELECT k FROM t WHERE id > $1 UNION SELECT k FROM (SELECT k, v FROM ti WHERE k IN ('k1', 'k9') AND ts IN '1970-01-01T02' ORDER BY k)",
            "SELECT k FROM t WHERE id > $1 EXCEPT SELECT k FROM (SELECT k, v FROM ti WHERE k IN ('k1', 'k9') AND ts IN '1970-01-01T02' ORDER BY k)",
            "SELECT v, count() c FROM (SELECT v FROM t WHERE id > $1 UNION ALL SELECT v FROM t WHERE id < 100) GROUP BY v ORDER BY v",
            "SELECT k, count() c FROM (SELECT k FROM t WHERE id > $1 INTERSECT SELECT k FROM u WHERE w > 20) GROUP BY k ORDER BY k",
            "SELECT k, sum(id) s FROM (SELECT k, id FROM t WHERE id > $1 UNION ALL SELECT k, id FROM t WHERE id < 300 UNION ALL SELECT k, id FROM ti WHERE id < 50) "
                    + "GROUP BY k ORDER BY k",
            "SELECT v, count() c FROM (SELECT v FROM t EXCEPT SELECT v FROM t2) GROUP BY v ORDER BY v",
            "SELECT v, count() c FROM (SELECT v FROM t UNION SELECT v FROM t2) GROUP BY v ORDER BY v",
            "SELECT v, count() c FROM (SELECT v FROM t WHERE id > $1 EXCEPT SELECT v FROM t2) GROUP BY v ORDER BY v",
            "SELECT v, count() c FROM (SELECT v FROM t WHERE id > $1 UNION SELECT v FROM t2) GROUP BY v ORDER BY v",
            "SELECT x, count() c FROM (SELECT id % 7 x FROM t WHERE id > $1 UNION SELECT w FROM u) GROUP BY x ORDER BY x",
            "SELECT count() c FROM (SELECT DISTINCT k, row_number() OVER (PARTITION BY k) % 2 p FROM t WHERE id > $1)"
    };

    // the shapes of the converted join families with a LONG parameter, over the tables of createPlanSplitTables and of
    // createJoinTables: hash joins of each kind, whose build the drivers of its input's scan collect at four workers, a
    // chain of three, a count-only probe, block joins, ASOF and LT lookups and a sweep, SPLICE without keys,
    // a projection behind a fan-out, an ON condition that folds to false,
    // HORIZON and WINDOW joins serial and parallel; scans that a join reads directly over intervals runtime values
    // bound, the master of a lookup and of a WINDOW join, which built once while their intervals had no template; and
    // join expressions that read a sub-query, which generated each execution: an UNNEST's array, a WINDOW join's
    // aggregate argument and a HORIZON slave's filter, serial and parallel
    private static final PlanSplitJoinShape[] PLAN_SPLIT_JOIN_SHAPES = {
            new PlanSplitJoinShape("SELECT t.id, u.w FROM t JOIN u ON k WHERE t.id % 1_000 < $1", true),
            // a filter of the scan the probes read
            new PlanSplitJoinShape("SELECT t.id, u.w FROM t LEFT JOIN u ON t.k = u.k WHERE t.v > $1 AND t.id < 3_000", true),
            new PlanSplitJoinShape("SELECT t.id, u.w FROM t LEFT JOIN u ON t.k = u.k WHERE t.id % 1_000 < $1", true),
            new PlanSplitJoinShape("SELECT t.id, u.w FROM (SELECT * FROM t WHERE id % 1_000 < $1 AND id % 5 < 3) t RIGHT JOIN u ON t.k = u.k", true),
            new PlanSplitJoinShape("SELECT t.id, u.w FROM (SELECT * FROM t WHERE id % 1_000 < $1 AND id % 5 < 3) t FULL JOIN u ON t.k = u.k", true),
            new PlanSplitJoinShape("SELECT t.id, u.w, y.c, v.w x FROM t JOIN u ON t.k = u.k LEFT JOIN y ON t.k = y.k JOIN u v ON u.w = v.w "
                    + "WHERE t.id % 1_000 < $1", true),
            // the drivers of the probing scan count the matches of the last step into their partial aggregates, as
            // many as each execution runs, and the first adds the build rows a RIGHT step's probes matched none of
            new PlanSplitJoinShape("SELECT count() FROM t LEFT JOIN u ON t.k = u.k WHERE t.id % 1_000 < $1", true),
            new PlanSplitJoinShape("SELECT count() FROM t RIGHT JOIN u ON t.k = u.k AND t.id % 1_000 < $1 AND t.id % 5 < 3", true),
            // a keyed aggregate over the probes' rows, which partitions its groups into tasks, and a sort over it
            new PlanSplitJoinShape("SELECT t.k, count() c, sum(u.w) s FROM t LEFT JOIN u ON t.k = u.k WHERE t.id % 1_000 < $1 GROUP BY t.k ORDER BY t.k",
                    true),
            // a window over the merged count, whose descriptors read the drivers' partials by handle
            new PlanSplitJoinShape("SELECT c, row_number() OVER () rn FROM (SELECT count() c FROM t LEFT JOIN u ON t.k = u.k WHERE t.id % 1_000 < $1)",
                    true),
            new PlanSplitJoinShape("SELECT t.id, u.w FROM t CROSS JOIN u WHERE t.id % 1_000 < $1", true),
            new PlanSplitJoinShape("SELECT t.id, u.w FROM t LEFT JOIN u ON t.id % 5 * 10 > u.w WHERE t.id % 1_000 < $1", true),
            new PlanSplitJoinShape("SELECT t.id, q.p FROM t ASOF JOIN q ON k WHERE t.id % 1_000 < $1", true),
            new PlanSplitJoinShape("SELECT t.id, q.p FROM t ASOF JOIN q WHERE t.id % 1_000 < $1", true),
            new PlanSplitJoinShape("SELECT t.id, q.p FROM t LT JOIN q ON k WHERE t.id % 1_000 < $1", true),
            new PlanSplitJoinShape("SELECT t.id, r.p2 FROM t ASOF JOIN (SELECT k, ts, p * 2 p2 FROM q) r ON k WHERE t.id % 1_000 < $1", true),
            new PlanSplitJoinShape("SELECT t.id, q.p FROM (SELECT * FROM t WHERE id % 1_000 < $1) t SPLICE JOIN q", true),
            // the projection over a join that ends on one driver, which the drivers behind a fan-out compute at four workers
            new PlanSplitJoinShape("SELECT t.id, length(t.k || $1::STRING || q.p::STRING) n FROM (SELECT * FROM t WHERE id % 1_000 < $1) t SPLICE JOIN q",
                    true),
            // an ON condition that folds to false, whose step reads no row of the input it NULL-extends
            new PlanSplitJoinShape("SELECT t.id, u.w FROM t LEFT JOIN u ON t.k = u.k AND 1 = 2 WHERE t.id % 1_000 < $1", true),
            new PlanSplitJoinShape("SELECT t.id, h.offset, q.p FROM t HORIZON JOIN q ON (k) LIST (0s) AS h", true),
            new PlanSplitJoinShape("SELECT t.id, h.offset, q.p FROM (SELECT * FROM t WHERE id % 1_000 < $1) t HORIZON JOIN (q WHERE p > 30) q ON (k) "
                    + "LIST (-1s, 1s) AS h", true),
            new PlanSplitJoinShape("SELECT t.id, sum(q.p) s FROM t WINDOW JOIN q ON (k) RANGE BETWEEN 10 seconds PRECEDING AND 10 seconds FOLLOWING", true),
            new PlanSplitJoinShape("SELECT t.id, sum(q.p) s FROM (SELECT * FROM t WHERE id % 1_000 < $1) t WINDOW JOIN q ON (k) "
                    + "RANGE BETWEEN 10 seconds PRECEDING AND 10 seconds FOLLOWING", true),
            new PlanSplitJoinShape("SELECT t.id, q.p FROM t ASOF JOIN q ON k WHERE t.ts < ($1 * 100_000_000)::TIMESTAMP", true),
            new PlanSplitJoinShape("SELECT t.id, sum(q.p) s FROM t WINDOW JOIN q ON (k) RANGE BETWEEN 10 seconds PRECEDING AND 10 seconds FOLLOWING "
                    + "WHERE t.ts < ($1 * 100_000_000)::TIMESTAMP", true),
            new PlanSplitJoinShape("SELECT t.id, e.x FROM t, UNNEST(CASE WHEN t.v > (SELECT min(w) FROM u WHERE w > $1) THEN ARRAY[1.0, 2.0] ELSE ARRAY[3.0] END) e(x) "
                    + "WHERE t.id < 50", true),
            new PlanSplitJoinShape("SELECT t.id, sum(CASE WHEN q.p > (SELECT min(w) FROM u WHERE w > $1) THEN q.p END) s FROM t WINDOW JOIN q ON (k) "
                    + "RANGE BETWEEN 10 seconds PRECEDING AND 10 seconds FOLLOWING WHERE t.id % 1_000 < 5", true),
            new PlanSplitJoinShape("SELECT t.id, h.offset, q.p FROM (SELECT * FROM t WHERE id % 1_000 < 5) t HORIZON JOIN (q WHERE p > (SELECT min(p) FROM q "
                    + "WHERE p > $1)) q ON (k) LIST (-1s, 1s) AS h", true),
            new PlanSplitJoinShape("SELECT t.id, h.offset, q.p FROM t HORIZON JOIN (q WHERE p > (SELECT min(p) FROM q WHERE p > $1)) q ON (k) LIST (-1s, 1s) AS h "
                    + "WHERE t.id % 1_000 < 5", true)
    };

    // set operations over branches of converted families, with a LONG parameter, over the tables of
    // createPlanSplitTables: UNION ALL, with casts and SYMBOL columns, UNION over SYMBOL and numeric columns, EXCEPT,
    // INTERSECT and their ALL forms, nested operations, whose concatenations and merges take the branches of the nested
    // ones, merges in ascending and descending timestamp order, a branch of NULLs cast to the other branch's type, a
    // cast of the rows of an EXCEPT, a LIMIT and a filter over an operation, and branches that read a sub-query, whose
    // plans the set's plan describes, as either branch of a merge, a branch of a UNION and the right input of EXCEPT;
    // branches that sort, as either branch of a concatenation, a branch of a UNION and the right input of EXCEPT, a
    // merge that sorts its right branch into its order and a sort over the operation, which generated each execution
    // while sorts had no descriptors; and the shared result of a decorrelated join that two branches read, whose join
    // and sort have descriptors
    private static final String[] PLAN_SPLIT_SET_SHAPES = {
            "SELECT id, v FROM t WHERE id > $1 AND v > 95 UNION ALL SELECT w, w * 1.5 FROM u",
            "SELECT id, k FROM t WHERE id > $1 AND v < 1 UNION ALL SELECT w::INT, k FROM u",
            "SELECT k FROM t WHERE id > $1 UNION SELECT k FROM u",
            "SELECT id % 7 m FROM t WHERE id > $1 UNION SELECT w FROM u",
            "SELECT k FROM t WHERE id > $1 EXCEPT SELECT k FROM u WHERE w > 20",
            "SELECT k, id % 3 r FROM t WHERE id > $1 INTERSECT SELECT k, w % 3 FROM u",
            "SELECT id % 5 r FROM t WHERE id > $1 AND v < 3 EXCEPT ALL SELECT w % 5 FROM u",
            "SELECT id % 5 r FROM t WHERE id > $1 AND v < 3 INTERSECT ALL SELECT w % 5 FROM u",
            "(SELECT k FROM t WHERE id > $1 UNION ALL SELECT k FROM u) EXCEPT SELECT k FROM u WHERE w > 30",
            "SELECT id FROM t WHERE id > $1 AND v > 98 UNION ALL SELECT w FROM u UNION ALL SELECT id FROM t WHERE id < 3",
            "SELECT id, ts FROM t WHERE id > $1 AND v > 98 UNION ALL SELECT id, ts FROM t WHERE v < 1 UNION ALL SELECT id, ts FROM t WHERE id % 1_000 = 0 ORDER BY ts",
            "SELECT id, ts FROM t WHERE id > $1 AND v > 98 UNION ALL SELECT id, ts FROM t WHERE v < 1 ORDER BY ts DESC",
            "SELECT id, NULL s FROM t WHERE id > $1 AND v > 98 UNION ALL SELECT w, k::STRING FROM u",
            "(SELECT (id % 5)::INT r FROM t WHERE id > $1 AND v < 3 EXCEPT SELECT (w % 5)::INT FROM u) UNION ALL SELECT id FROM t WHERE id < 3",
            "SELECT id, v FROM t WHERE id > $1 UNION ALL SELECT w, w FROM u LIMIT -3",
            "SELECT x FROM (SELECT id x FROM t WHERE id > $1 AND v > 98 UNION ALL SELECT w FROM u) WHERE x > 100 LIMIT 4",
            "SELECT id, ts FROM t WHERE id > $1 AND v > 98 UNION ALL SELECT id, ts FROM t WHERE v < (SELECT min(w) / 10 FROM u) ORDER BY ts",
            "SELECT id, ts FROM t WHERE v < (SELECT min(w) / 10 FROM u) UNION ALL SELECT id, ts FROM t WHERE id > $1 AND v > 98 ORDER BY ts",
            "SELECT k FROM t WHERE id > $1 UNION SELECT k FROM u WHERE w > (SELECT min(w) FROM u)",
            "SELECT k FROM t WHERE id > $1 EXCEPT SELECT k FROM u WHERE w > (SELECT min(w) FROM u)",
            "SELECT id FROM t WHERE id > $1 AND v > 97 UNION ALL SELECT * FROM (SELECT w FROM u ORDER BY w DESC)",
            "SELECT * FROM (SELECT w FROM u ORDER BY w DESC) UNION ALL SELECT id FROM t WHERE id > $1 AND v > 97",
            "SELECT id, ts FROM t WHERE id > $1 AND v > 98 UNION ALL SELECT * FROM (SELECT id, ts FROM t ORDER BY ts DESC LIMIT 5) ORDER BY ts",
            "SELECT k FROM t WHERE id > $1 UNION SELECT k FROM u ORDER BY k",
            "SELECT k FROM t WHERE id > $1 UNION SELECT k FROM (SELECT k, w FROM u ORDER BY w DESC LIMIT 5)",
            "SELECT k FROM t WHERE id > $1 EXCEPT SELECT k FROM (SELECT k, w FROM u ORDER BY w DESC LIMIT 5)",
            """
            SELECT o.id, l.v FROM (SELECT id, k FROM t WHERE id < 8 AND id > $1 - 10) o JOIN LATERAL (
                SELECT u.w v FROM u WHERE u.k = o.k AND u.w > o.id
                UNION ALL
                SELECT t.id v FROM t WHERE t.k = o.k AND t.id > o.id AND t.id < 30
            ) l ORDER BY 1, 2
            """
    };

    // the shapes of BatchCachedPlanBenchmark, over the tables of createPlanSplitTables
    private static final PlanSplitShape[] PLAN_SPLIT_SHAPES = {
            new PlanSplitShape("SELECT id, v FROM t WHERE v > 50 AND k = 'k1'", false, true),
            // the sort over the aggregate, the hash join and the window have descriptors, so a later execution
            // instantiates them
            new PlanSplitShape("SELECT k, count() c, sum(id) s FROM t GROUP BY k ORDER BY k", false, true),
            new PlanSplitShape("SELECT t.id, u.w FROM t JOIN u ON k", false, true),
            new PlanSplitShape("SELECT id, row_number() OVER (PARTITION BY k ORDER BY ts) rn FROM t", false, true),
            // the aggregate of the sub-query and the filter that reads it are both described, so a later execution
            // instantiates the sub-query of each driver from the sub-query's plan
            new PlanSplitShape("SELECT id, v FROM t WHERE v > (SELECT avg(v) FROM t)", true, true),
            new PlanSplitShape("SELECT k FROM t UNION SELECT k FROM u", false, true),
            // the converted families: a projection that computes, a lazy projection whose columns read earlier ones, a
            // LIMIT over the scan, a symbol pattern, static intervals, and a CASE whose arms cast to a wide type
            new PlanSplitShape("SELECT id, v * 2 w, k FROM t WHERE id < 7_000", false, true),
            new PlanSplitShape("SELECT id + 1 a, a * 2 b FROM t WHERE k = 'k2'", false, true),
            new PlanSplitShape("SELECT id, v FROM t WHERE v > 90 LIMIT -3", false, true),
            // a filter whose regular expression matches the keys of the dictionary
            new PlanSplitShape("SELECT id FROM t WHERE k ~ 'k[12]' AND id % 3 = 0", false, true),
            new PlanSplitShape("SELECT id, v FROM t WHERE ts IN '1970-01-01T02' AND v < 2", false, true),
            new PlanSplitShape("SELECT id, CASE WHEN id % 2 = 0 THEN id::DECIMAL(30, 2) ELSE v::DECIMAL(25, 1) END d FROM t WHERE id < 50",
                    false, true),
            // sorts: a full sort, one that computes its payload, Top K, a negative bound, and a sort over a scan the plan
            // proves empty, which generated each execution while sorts had no descriptors
            new PlanSplitShape("SELECT id, v, k FROM t WHERE v < 2 ORDER BY v DESC, k, id", false, true),
            new PlanSplitShape("SELECT id, v * 2 w FROM t WHERE v < 2 ORDER BY id DESC", false, true),
            new PlanSplitShape("SELECT id, v FROM t ORDER BY id DESC LIMIT 5", false, true),
            new PlanSplitShape("SELECT id, v FROM t WHERE v > 90 ORDER BY v, id LIMIT -4", false, true),
            new PlanSplitShape("SELECT k, v FROM t WHERE 1 = 2 ORDER BY v", false, true),
            // windows: a streamed frame, a materialized ranking, and a window whose CASE argument casts its arms
            new PlanSplitShape("SELECT id, sum(v) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) s FROM t", false, true),
            new PlanSplitShape("SELECT id, row_number() OVER (PARTITION BY k ORDER BY v DESC, id) rn FROM t WHERE id < 3_000", false, true),
            new PlanSplitShape("SELECT id, max(CASE WHEN id % 2 = 0 THEN id::DECIMAL(30, 2) ELSE v::DECIMAL(25, 1) END) OVER (PARTITION BY k) m FROM t WHERE id < 50",
                    false, true),
            // LATEST ON and SELECT DISTINCT
            new PlanSplitShape("SELECT id, k, v, ts FROM t LATEST ON ts PARTITION BY k", false, true),
            new PlanSplitShape("SELECT DISTINCT k, max(v) OVER (PARTITION BY k) m FROM t", false, true),
            // set operations over branches of converted families: a UNION ALL that casts, an EXCEPT, an INTERSECT, a merge
            // in timestamp order, an EXCEPT over a UNION ALL, and a LIMIT over a UNION ALL
            new PlanSplitShape("SELECT id, v FROM t WHERE v > 95 UNION ALL SELECT w, w FROM u", false, true),
            new PlanSplitShape("SELECT k FROM t EXCEPT SELECT k FROM u WHERE w > 20", false, true),
            new PlanSplitShape("SELECT k, id % 3 r FROM t INTERSECT SELECT k, w % 3 FROM u", false, true),
            new PlanSplitShape("SELECT id, ts FROM t WHERE v > 98 UNION ALL SELECT id, ts FROM t ORDER BY ts", false, true),
            new PlanSplitShape("(SELECT k FROM t UNION ALL SELECT k FROM u) EXCEPT SELECT k FROM u WHERE w > 30", false, true),
            new PlanSplitShape("SELECT id, v FROM t UNION ALL SELECT w, w FROM u LIMIT -3", false, true),
            // sub-queries of converted families: one that each driver of the scan reads, one in a projection, a symbol IN
            // and a bound of the scan's intervals; runtime intervals, and table functions
            new PlanSplitShape("SELECT id, v FROM t WHERE v - 95 > (SELECT id % 7 FROM t LIMIT 1)", true, true),
            // uncorrelated SELECT scalar sub-queries lift into a single-generation CROSS JOIN
            new PlanSplitShape("SELECT id, v < (SELECT v FROM t LIMIT 3, 4) l FROM t WHERE id < 30", false, 0, true),
            new PlanSplitShape("SELECT id FROM t WHERE k IN (SELECT k FROM t LIMIT 2) AND id < 40", false, 0, true),
            new PlanSplitShape("SELECT id, v FROM t WHERE ts < (SELECT ts FROM t LIMIT 5, 6)", false, 1, true),
            new PlanSplitShape("SELECT id, v FROM t WHERE ts < dateadd('y', 100, now()) AND id < 9", false, true),
            new PlanSplitShape("SELECT x, x * 2 y FROM long_sequence(100) WHERE x % 3 = 0", false, true),
            new PlanSplitShape("SELECT * FROM generate_series(1, 9, 2)", false, true),
            // the join families: a hash join that preserves its master, a block join and a chain of hash joins
            new PlanSplitShape("SELECT t.id, u.w FROM t LEFT JOIN u ON k", false, true),
            new PlanSplitShape("SELECT t.id, u.w FROM t CROSS JOIN u WHERE t.id < 3_000", false, true),
            new PlanSplitShape("SELECT t.id, u.w, v.k FROM t JOIN u ON t.k = u.k JOIN u v ON u.w = v.w", false, true)
    };

    // the shapes of the families that generated each execution while they had no descriptors, over the tables of
    // createPlanSplitTables, of createDescribedTables and of createJoinTables: the read of an index in key order, a filter over the frames of its scan, lanes of the drivers of a UNION ALL's branches, of a fan-out
    // over an EXCEPT and of a parallel DISTINCT, the master of a lookup over intervals now() bounds, and the newest
    // timestamp of a table, which a sub-query reads from the end of a backward scan
    private static final PlanSplitShape[] PLAN_SPLIT_CONVERTED_SHAPES = {
            new PlanSplitShape("SELECT id, v FROM ti WHERE k IN ('k1', 'k3') AND ts IN '1970-01-01T02' ORDER BY k LIMIT 3", false, true),
            new PlanSplitShape("SELECT id, rnd_int(1, 2, 0) > 0 z FROM t WHERE rnd_int(1, 2, 0) > 0 AND id % 97 = 0", false, true),
            new PlanSplitShape("SELECT v, count() c FROM (SELECT v FROM t UNION ALL SELECT v FROM t) GROUP BY v ORDER BY v", false, true),
            new PlanSplitShape("SELECT w, count() c FROM (SELECT id % 50 w FROM t EXCEPT SELECT w FROM u) GROUP BY w ORDER BY w", false, true),
            new PlanSplitShape("SELECT count() c FROM (SELECT DISTINCT k, row_number() OVER (PARTITION BY k) % 2 p FROM t)", false, true),
            new PlanSplitShape("SELECT t.id, q.p FROM t ASOF JOIN q ON k WHERE t.ts < dateadd('y', 100, now())", false, true),
            new PlanSplitShape("SELECT id, v FROM ti WHERE ts >= (SELECT max(ts) FROM ti)", false, 1, true)
    };

    // a join whose ON condition waits for WAL, over the tables of createPlanSplitTables and the WAL table waiting
    private static final String PLAN_SPLIT_WAITING_JOIN = "SELECT t.id, u.w FROM t LEFT JOIN u ON t.k = u.k AND (t.id = 1 OR wait_wal_table('waiting')) "
            + "WHERE t.id % 1_000 < $1";

    @Test
    public void testMissingSymbolCheckPreservesUnboundBindVariableError() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sym_bind (sym1 SYMBOL, sym2 SYMBOL, s VARCHAR)");
            execute("INSERT INTO sym_bind VALUES ('a', 'b', 'foobar'), ('c', 'd', 'baz')");
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                // Non-deferrable predicates (LIKE) keep isDeferrableNative == false, exercising
                // BatchFilter.checkAllMissingSymbols() before predicate.open(). When a compiled
                // factory is executed with a cleared BindVariableService, an unbound bind variable
                // must still throw SqlException at the exact position even when another conjunct
                // references a nonexistent symbol.
                final String[] sqls = {
                        "SELECT * FROM sym_bind WHERE sym1 = $1 AND sym2 = 'nonexistent' AND s LIKE 'foo%'",
                        "SELECT * FROM sym_bind WHERE sym2 = 'nonexistent' AND sym1 = $1 AND s LIKE 'foo%'",
                        "SELECT * FROM sym_bind WHERE sym1 IN ('a', $1) AND sym2 = 'nonexistent' AND s LIKE 'foo%'",
                        "SELECT * FROM sym_bind WHERE sym1 = :missing_bind AND sym2 = 'nonexistent' AND s LIKE 'foo%'"
                };
                final int[] expectedPositions = {36, 61, 43, 0};
                final String[] expectedMessages = {
                        "undefined bind variable: 0",
                        "undefined bind variable: 0",
                        "undefined bind variable: 0",
                        "undefined bind variable: :missing_bind"
                };
                for (int i = 0; i < sqls.length; i++) {
                    final String sql = sqls[i];
                    bindVariableService.clear();
                    if (i == 3) {
                        bindVariableService.setStr("missing_bind", "a");
                    } else {
                        bindVariableService.setStr(0, "a");
                    }
                    try (RecordCursorFactory factory = select(sql)) {
                        // With all bind variables defined, sym2 = 'nonexistent' yields 0 rows.
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            Assert.assertFalse(sql, cursor.hasNext());
                        }
                        // Clearing bind variables before execution must raise SqlException, not 0 rows.
                        bindVariableService.clear();
                        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                            cursor.hasNext();
                            Assert.fail("expected SqlException for unbound bind variable in: " + sql);
                        } catch (SqlException e) {
                            Assert.assertEquals(sql, expectedPositions[i], e.getPosition());
                            TestUtils.assertContains(e.getFlyweightMessage(), expectedMessages[i]);
                        }
                    }
                }
            } finally {
                bindVariableService.clear();
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    @Test
    public void testSymbolSlotInitializesOncePerExecution() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table input (k symbol, x int)");
            execute("insert into input values ('a',1),('b',2)");
            final AtomicInteger calls = new AtomicInteger();
            final Function value = new StrConstant("b") {
                @Override
                public void init(SymbolTableSource symbols, SqlExecutionContext context) {
                    calls.incrementAndGet();
                }
            };
            final BindVariableServiceImpl variables = new BindVariableServiceImpl(configuration) {
                @Override
                public Function getFunction(int index) {
                    return index == 0 ? value : super.getFunction(index);
                }
            };
            variables.setStr(0, "b");
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext(), variables)) {
                context.setQueryEngine(QueryEngine.BATCH);
                context.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                try (RecordCursorFactory plan = select("select x from input where k=$1", context)) {
                    for (int mode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                        calls.set(0);
                        context.setJitMode(mode);
                        try (RecordCursor cursor = plan.getCursor(context)) {
                            Assert.assertTrue(cursor.hasNext());
                            Assert.assertEquals(2, cursor.getRecord().getInt(0));
                            Assert.assertFalse(cursor.hasNext());
                        }
                        Assert.assertEquals(1, calls.get());
                    }
                }
            }
        });
    }

    @Test
    public void testSampleByReleasesGridParameters() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table data (ts timestamp, v int) timestamp(ts)");
            execute("insert into data values (1,1),(90000000000,2)");
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final String zone = " align to calendar time zone case when length(($1::long)::symbol) = 2 then 'UTC' else 'invalid' end";
            bindVariableService.setLong(0, 10);
            for (String sample : new String[]{"select ts, sum(v) v from data sample by 1d fill(null)",
                    "select ts, sum(v) v, v as k from data sample by 1d fill(prev)"}) {
                try (RecordCursorFactory plan = select(sample + zone)) {
                    final long idle = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_FUNC_RSS);
                    bindVariableService.setLong(0, 1);
                    Assert.assertThrows(SqlException.class, () -> plan.getCursor(sqlExecutionContext));
                    Assert.assertEquals(sample, idle, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_FUNC_RSS));
                    bindVariableService.setLong(0, 10);
                    try (RecordCursor cursor = plan.getCursor(sqlExecutionContext)) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(1, cursor.getRecord().getLong(1));
                    }
                    Assert.assertEquals(sample, idle, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_FUNC_RSS));
                }
            }
        });
    }

    @Test
    public void testLimitReleasesFunctionsAfterReadingBounds() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table input as (select x from long_sequence(10))");
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            final String length = "length(($1::long)::symbol)";
            for (String clause : new String[]{"limit " + length, "limit -" + length, "order by x desc limit " + length}) {
                bindVariableService.setLong(0, 123);
                try (RecordCursorFactory plan = select("select x from input " + clause)) {
                    final long idle = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_FUNC_RSS);
                    for (int digits = 3; digits >= 2; digits--) {
                        bindVariableService.setLong(0, digits == 3 ? 123 : 10);
                        try (RecordCursor cursor = plan.getCursor(sqlExecutionContext)) {
                            for (int i = 0; i < digits; i++) {
                                final int value = clause.startsWith("order") ? 10 - i : clause.startsWith("limit -") ? 11 - digits + i : i + 1;
                                assertNext(cursor, value);
                            }
                            Assert.assertFalse(cursor.hasNext());
                        }
                        Assert.assertEquals(clause, idle, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_FUNC_RSS));
                    }
                }
            }
        });
    }

    @Test
    public void testCachedPlanBindingsSurviveCompilerReuse() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table input as (select x from long_sequence(2))");
            final String sql = "select x + $1 from input";
            final BindVariableServiceImpl a = new BindVariableServiceImpl(configuration);
            final BindVariableServiceImpl b = new BindVariableServiceImpl(configuration);
            a.setLong(0, 10);
            b.setLong(0, 20);
            try (SqlExecutionContextImpl left = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext(), a);
                 SqlExecutionContextImpl right = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext(), b);
                 AssociativeCache<RecordCursorFactory> cache = new SimpleAssociativeCache<>(1, 1);
                 SqlCompiler compiler = engine.getSqlCompiler()) {
                left.setQueryEngine(QueryEngine.BATCH);
                right.setQueryEngine(QueryEngine.BATCH);
                // a failure before the generation adopts the roots the binder prepared, then at each descriptor the first
                // execution instantiates once it adopted them and before the plan reaches the cache, fails the
                // compilation, which frees what it prepared and built, and leaves the compiler compiling
                try (InstantiationCounts counts = new InstantiationCounts(engine)) {
                    counts.failGenerations(true);
                    TestUtils.assertContains(Assert.assertThrows(CairoException.class, () -> compiler.compile(sql, left)).getFlyweightMessage(),
                            "injected generation failure");
                    counts.failGenerations(false);
                    for (int failAt = 1; ; failAt++) {
                        counts.failAt(failAt);
                        try {
                            final RecordCursorFactory compiled = compiler.compile(sql, left).getRecordCursorFactory();
                            counts.failAt(0);
                            SelectCache.release(cache, sql, compiled, true);
                            break;
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "injected instantiation failure");
                        }
                    }
                }
                try (RecordCursorFactory other = compiler.compile("select 'str' value", left).getRecordCursorFactory();
                     RecordCursor unrelated = other.getCursor(left)) {
                    Assert.assertTrue(unrelated.hasNext());
                    TestUtils.assertEquals("str", unrelated.getRecord().getStrA(0));
                }
                try (RecordCursorFactory firstLease = SelectCache.poll(cache, sql);
                     RecordCursorFactory secondLease = SelectCache.poll(cache, sql)) {
                    Assert.assertTrue(QueryProgress.sharesPlan(firstLease, secondLease));
                    try (RecordCursor first = firstLease.getCursor(left)) {
                        // with the plan in the cache, a failure at each descriptor of the second execution fails its open
                        // alone: the plan builds it again on the next open
                        try (InstantiationCounts counts = new InstantiationCounts(engine)) {
                            for (int failAt = 1; ; failAt++) {
                                counts.failAt(failAt);
                                try {
                                    secondLease.getCursor(right).close();
                                    break;
                                } catch (CairoException e) {
                                    TestUtils.assertContains(e.getFlyweightMessage(), "injected instantiation failure");
                                }
                            }
                        }
                        assertNext(first, 11);
                        assertNext(first, 12);
                        Assert.assertFalse(first.hasNext());
                    }
                    try (RecordCursor first = firstLease.getCursor(left); RecordCursor second = secondLease.getCursor(right)) {
                        assertNext(first, 11);
                        assertNext(second, 21);
                        assertNext(first, 12);
                        assertNext(second, 22);
                        Assert.assertFalse(first.hasNext());
                        Assert.assertFalse(second.hasNext());
                    }
                }
            }
        });
    }

    @Test
    public void testCatalogueConstantsOnConcurrentPlanExecutions() throws Exception {
        assertMemoryLeak(() -> {
            final String sql = "select current_user(), session_user(), now(), now_ns(), current_schemas(x=1), "
                    + "pg_catalog.current_schemas(x=2), format_type(x::int,2), pg_is_in_recovery(), "
                    + "pg_catalog.pg_is_in_recovery(), pg_catalog.age(x), typeof(x::decimal(34,2)), "
                    + "current_catalog(), current_data_id(), current_database(), current_schema(), "
                    + "current_setting('server_version_num'), pg_catalog.pg_table_is_visible(x::int), "
                    + "pg_get_partkeydef(x::int), pg_get_expr('v',x::int), pg_get_expr('v',x::int,true), "
                    + "pg_catalog.current_database(), pg_catalog.current_schema(), pg_catalog.pg_get_partkeydef(x::int), "
                    + "pg_catalog.pg_get_expr('v',x::int), pg_catalog.pg_get_expr('v',x::int,false), "
                    + "pg_catalog.version(), pg_catalog.pg_get_userbyid(x::int), version(), "
                    + "pg_advisory_unlock_all(), build() from long_sequence(2051)";
            try (SqlExecutionContextImpl left = new SqlExecutionContextImpl(engine, 0).with(new SessionIdentity("alice", "alice-login"));
                 SqlExecutionContextImpl right = new SqlExecutionContextImpl(engine, 0).with(new SessionIdentity("bob", "bob-login"))) {
                left.setQueryEngine(QueryEngine.BATCH);
                right.setQueryEngine(QueryEngine.BATCH);
                final StringSink reference = new StringSink();
                try (RecordCursorFactory fresh = select(sql, left); RecordCursor cursor = fresh.getCursor(left)) {
                    Assert.assertTrue(cursor.hasNext());
                    final Record rec = cursor.getRecord();
                    Assert.assertFalse(rec.getBool(7));
                    Assert.assertFalse(rec.getBool(8));
                    TestUtils.assertEquals("DECIMAL(34,2)", rec.getStrA(10));
                    TestUtils.assertEquals("qdb", rec.getStrA(11));
                    TestUtils.assertEquals("qdb", rec.getStrA(13));
                    TestUtils.assertEquals("public", rec.getStrA(14));
                    Assert.assertTrue(rec.getBool(16));
                    TestUtils.assertEquals("qdb", rec.getStrA(20));
                    TestUtils.assertEquals("public", rec.getStrA(21));
                    Assert.assertTrue(rec.getStrA(27).length() > 0);
                    Assert.assertTrue(rec.getStrA(29).length() > 0);
                    printCatalogueConstants(fresh, cursor, reference);
                }
                try (RecordCursorFactory plan = select(sql, left)) {
                    for (int pass = 0; pass < 2; pass++) {
                        final long aliceNow = 123_456_789L + pass;
                        final long bobNow = 987_654_321L + pass;
                        left.setNowAndFixClock(aliceNow, ColumnType.TIMESTAMP_NANO);
                        right.setNowAndFixClock(bobNow, ColumnType.TIMESTAMP_NANO);
                        final StringSink actual = new StringSink();
                        try (RecordCursor first = plan.getCursor(left); RecordCursor second = plan.getCursor(right)) {
                            for (int row = 0; row < 2051; row++) {
                                assertCatalogueRow(plan, first, "alice", "alice-login", aliceNow, reference, actual);
                                assertCatalogueRow(plan, second, "bob", "bob-login", bobNow, reference, actual);
                            }
                            Assert.assertFalse(first.hasNext());
                            Assert.assertFalse(second.hasNext());
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testVolatileResultReadsOnlyDemandedValues() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table random_input as (select x from long_sequence(4103))");
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                final Rnd expected = new Rnd(42, 7);
                final Rnd actual = new Rnd(42, 7);
                context.setRandom(actual);
                try (RecordCursorFactory factory = select("select x, rnd_long() a, rnd_long() b from random_input where x%3=1 limit 19", context);
                     RecordCursor cursor = factory.getCursor(context)) {
                    for (int row = 0; row < 19; row++) {
                        Assert.assertTrue(cursor.hasNext());
                        Assert.assertEquals(3L * row + 1, cursor.getRecord().getLong(0));
                        final int column = row % 2 + 1;
                        final long value = expected.nextLong();
                        Assert.assertEquals(value, cursor.getRecord().getLong(column));
                        Assert.assertEquals(value, cursor.getRecord().getLong(column));
                    }
                    Assert.assertFalse(cursor.hasNext());
                    Assert.assertEquals(expected.nextLong(), actual.nextLong());
                }
            }
        });
    }

    @Test
    public void testSystemClockUsesTheReadingExecution() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlExecutionContextImpl left = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext());
                 SqlExecutionContextImpl right = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext())) {
                left.setQueryEngine(QueryEngine.BATCH);
                right.setQueryEngine(QueryEngine.BATCH);
                final String sql = "select systimestamp() + 1L, systimestamp_ns() from long_sequence(8) where x%3=1";
                try (RecordCursorFactory plan = select(sql, left)) {
                    for (SqlExecutionContextImpl context : List.of(left, right, left)) {
                        final long base = context == left ? 123_456_789L : 987_654_321L;
                        try (RecordCursor cursor = plan.getCursor(context)) {
                            for (int row = 0; row < 3; row++) {
                                Assert.assertTrue(cursor.hasNext());
                                for (int read = 0; read < 2; read++) {
                                    final long nanos = base + 10_000L * row + 1_000L * read;
                                    context.setNowAndFixClock(nanos, ColumnType.TIMESTAMP_NANO);
                                    Assert.assertEquals(nanos / 1000 + 1, cursor.getRecord().getTimestamp(0));
                                    Assert.assertEquals(nanos, cursor.getRecord().getTimestamp(1));
                                }
                            }
                            Assert.assertFalse(cursor.hasNext());
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testChangedBindSignatureFailsBeforeOpeningAnExecution() throws Exception {
        assertMemoryLeak(() -> {
            final BindVariableServiceImpl binds = new BindVariableServiceImpl(configuration);
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext(), binds)) {
                context.setQueryEngine(QueryEngine.BATCH);
                for (String query : new String[]{"select x + $1::long from long_sequence(3)", "select x from long_sequence(:size)"}) {
                    binds.clear();
                    binds.setLong(0, 2);
                    binds.setLong("size", 2);
                    try (RecordCursorFactory plan = select(query, context)) {
                        binds.clear();
                        binds.setStr(0, "text");
                        binds.setStr("size", "text");
                        Assert.assertThrows(TableReferenceOutOfDateException.class, () -> {
                            try (RecordCursor ignored = plan.getCursor(context)) {
                                Assert.fail("opened a plan with a changed parameter type");
                            }
                        });
                        Assert.assertNull(context.getMemoryTracker());
                        binds.clear();
                        binds.setLong(0, 2);
                        binds.setLong("size", 2);
                        try (RecordCursor current = plan.getCursor(context)) {
                            assertNext(current, query.contains("+") ? 3 : 1);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testCacheInvalidationOnlyRetiresMatchingPlan() throws Exception {
        assertMemoryLeak(() -> {
            try (AssociativeCache<RecordCursorFactory> shared = new ConcurrentAssociativeCache<>(DefaultConcurrentCacheConfiguration.DEFAULT);
                 AssociativeCache<RecordCursorFactory> local = new SimpleAssociativeCache<>(2, 1);
                 SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext())) {
                context.setQueryEngine(QueryEngine.BATCH);
                for (AssociativeCache<RecordCursorFactory> cache : List.of(shared, local)) {
                    try (RecordCursorFactory old = select("select 1::long", context);
                         RecordCursorFactory replacement = select("select 2::long", context)) {
                        SelectCache.release(cache, "key", QueryProgress.acquireSharedPlan(old), true);
                        try (RecordCursorFactory first = SelectCache.poll(cache, "key");
                             RecordCursorFactory second = SelectCache.poll(cache, "key")) {
                            Assert.assertNotSame(first, second);
                            Assert.assertTrue(QueryProgress.sharesPlan(first, second));
                            old.close();
                            try (RecordCursor cursor = first.getCursor(context)) {
                                SelectCache.release(cache, "key", QueryProgress.acquireSharedPlan(replacement), true);
                                SelectCache.release(cache, "key", QueryProgress.acquireSharedPlan(first), false);
                                try (RecordCursorFactory latest = SelectCache.poll(cache, "key")) {
                                    Assert.assertTrue(QueryProgress.sharesPlan(replacement, latest));
                                    SelectCache.release(cache, "key", QueryProgress.acquireSharedPlan(latest), false);
                                    Assert.assertNull(SelectCache.poll(cache, "key"));
                                    replacement.close();
                                    try (RecordCursor next = latest.getCursor(context)) {
                                        assertNext(next, 2);
                                    }
                                }
                                assertNext(cursor, 1);
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testOverlappingExecutionsOutliveCompiler() throws Exception {
        assertMemoryLeak(() -> {
            final BindVariableServiceImpl leftBinds = new BindVariableServiceImpl(configuration);
            final BindVariableServiceImpl rightBinds = new BindVariableServiceImpl(configuration);
            leftBinds.setLong(0, 10);
            rightBinds.setLong(0, 100);
            try (SqlExecutionContextImpl left = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext(), leftBinds);
                 SqlExecutionContextImpl right = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext(), rightBinds)) {
                left.setQueryEngine(QueryEngine.BATCH);
                right.setQueryEngine(QueryEngine.BATCH);
                RecordCursorFactory plan;
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    plan = compiler.compile("select x + $1::long v from long_sequence(4100) where x % 2 = 1", left).getRecordCursorFactory();
                }
                try (plan) {
                    try (SqlCompiler compiler = engine.getSqlCompiler();
                         RecordCursorFactory other = compiler.compile("select 17 z from long_sequence(3)", right).getRecordCursorFactory()) {
                        Assert.assertEquals("z", other.getMetadata().getColumnName(0));
                    }
                    try (RecordCursor first = plan.getCursor(left)) {
                        assertNext(first, 11);
                        try (RecordCursor second = plan.getCursor(right)) {
                            Assert.assertNotSame(first, second);
                            Assert.assertNotNull(left.getMemoryTracker());
                            Assert.assertNotNull(right.getMemoryTracker());
                            Assert.assertNotSame(left.getMemoryTracker(), right.getMemoryTracker());
                            assertNext(second, 101);
                            assertNext(first, 13);
                            second.setDeliveryPaused(true);
                            assertNext(first, 15);
                            second.setDeliveryPaused(false);
                            assertNext(second, 103);
                        }
                        Assert.assertNull(right.getMemoryTracker());
                        assertNext(first, 17);
                        rightBinds.setLong(0, 200);
                        try (RecordCursor next = plan.getCursor(right)) {
                            assertNext(next, 201);
                            assertNext(first, 19);
                        }
                    }
                    Assert.assertNull(left.getMemoryTracker());
                }
            }
        });
    }

    @Test
    public void testParallelOpensUseBoundPlan() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table readings as (select x id, (x % 4)::int k, ('v' || x)::varchar v, timestamp_sequence(0, 1000000) ts from long_sequence(65)) timestamp(ts) partition by day");
            execute("create view reading_view as (select id, k, ts from readings where id > 3)");
            final String[] queries = {
                    "select k, count(), sum(id) from readings where id in (3, 7, 11, 27, 29) group by k order by k",
                    "select a.id, b.v from reading_view a join readings b on (a.id = b.id) where b.k = 1 order by a.id",
                    "select t.id, s.v from readings t asof join readings s on (k) order by t.id",
                    "select t.id, s.v, h.offset from readings t horizon join readings s on (k) list (0s, 1s) as h order by t.id, h.offset",
                    "select row_number() over (partition by k order by id) n, v from readings order by v",
                    "select id from readings where id = (select max(id) from readings) union all select x from long_sequence(3)",
                    "select ts, sum(id) from readings sample by 15s fill(prev) align to first observation",
                    "show columns from readings"
            };
            final String[] expectedRows = new String[queries.length];
            expectedRows[0] = "k\tcount\tsum\n1\t1\t29\n3\t4\t48\n";
            final StringSink q1 = new StringSink();
            q1.put("id\tv\n");
            for (int id = 5; id <= 65; id += 4) {
                q1.put(id).put("\tv").put(id).put('\n');
            }
            expectedRows[1] = q1.toString();
            final StringSink q2 = new StringSink();
            q2.put("id\tv\n");
            final StringSink q3 = new StringSink();
            q3.put("id\tv\toffset\n");
            final List<Integer> sortedByV = new ArrayList<>(65);
            for (int id = 1; id <= 65; id++) {
                q2.put(id).put("\tv").put(id).put('\n');
                q3.put(id).put("\tv").put(id).put("\t0\n");
                q3.put(id).put("\tv").put(id).put("\t1000000\n");
                sortedByV.add(id);
            }
            expectedRows[2] = q2.toString();
            expectedRows[3] = q3.toString();
            sortedByV.sort(Comparator.comparing(id -> "v" + id));
            final StringSink q4 = new StringSink();
            q4.put("n\tv\n");
            for (int id : sortedByV) {
                q4.put((id - 1) / 4 + 1).put("\tv").put(id).put('\n');
            }
            expectedRows[4] = q4.toString();
            expectedRows[5] = "id\n65\n1\n2\n3\n";
            expectedRows[6] = """
                    ts\tsum
                    1970-01-01T00:00:00.000000Z\t120
                    1970-01-01T00:00:15.000000Z\t345
                    1970-01-01T00:00:30.000000Z\t570
                    1970-01-01T00:00:45.000000Z\t795
                    1970-01-01T00:01:00.000000Z\t315
                    """;
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                expectedRows[7] = printSerialBatchRows(engine, compiler, sqlExecutionContext, queries[7]);
            }
            TestUtils.assertContains(expectedRows[7], "id\tLONG");
            TestUtils.assertContains(expectedRows[7], "k\tINT");
            TestUtils.assertContains(expectedRows[7], "v\tVARCHAR");
            TestUtils.assertContains(expectedRows[7], "ts\tTIMESTAMP");
            try (AbstractBatchEngineTest.PlanCapacityWorkers ignored = new AbstractBatchEngineTest.PlanCapacityWorkers(2);
                 SqlExecutionContextImpl left = new SqlExecutionContextImpl(engine, 2).with(sqlExecutionContext.getSecurityContext());
                 SqlExecutionContextImpl right = new SqlExecutionContextImpl(engine, 2).with(sqlExecutionContext.getSecurityContext())) {
                left.setQueryEngine(QueryEngine.BATCH);
                right.setQueryEngine(QueryEngine.BATCH);
                for (int q = 0; q < queries.length; q++) {
                    final String sql = queries[q];
                    RecordCursorFactory plan;
                    final StringBuilder sqlText = new StringBuilder(sql);
                    try (SqlCompiler compiler = engine.getSqlCompiler()) {
                        plan = compiler.compile(sqlText, left).getRecordCursorFactory();
                    }
                    sqlText.setLength(0);
                    try (plan; RecordCursor first = plan.getCursor(left);
                         RecordCursor second = plan.getCursor(right)) {
                        Assert.assertNotSame(first, second);
                        assertPlanSplitCursor(plan, second, expectedRows[q]);
                        assertPlanSplitCursor(plan, first, expectedRows[q]);
                    } catch (AssertionError e) {
                        throw new AssertionError(sql, e);
                    }
                }
            }
        });
    }

    @Test
    public void testClosingAnOldPhysicalCursorLeavesReopenedCursorAlone() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory plan = select("select x from long_sequence(3)")) {
                final RecordCursorFactory physical = plan.getBaseFactory();
                final RecordCursor previous = physical.getCursor(sqlExecutionContext);
                try (previous) {
                    assertNext(previous, 1);
                }
                try (RecordCursor current = physical.getCursor(sqlExecutionContext)) {
                    assertNext(current, 1);
                    previous.close();
                    assertNext(current, 2);
                    current.toTop();
                    assertNext(current, 1);
                }
            }
        });
    }

    @Test
    public void testSecondOpenLeavesTheOpenCursorAlone() throws Exception {
        // a plan with a cursor or frames open serves the next one from another execution
        assertMemoryLeak(() -> {
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            execute("CREATE TABLE t AS (SELECT x v, x::TIMESTAMP ts FROM long_sequence(3)) TIMESTAMP(ts)");
            try (RecordCursorFactory plan = selectFrames("SELECT v FROM t", sqlExecutionContext)) {
                final BatchRecordCursorFactory physical = (BatchRecordCursorFactory) plan.getBaseFactory();
                Assert.assertTrue(physical.hasFrameRows());
                try (RecordCursor cursor = physical.getCursor(sqlExecutionContext)) {
                    assertNext(cursor, 1);
                    try (RecordCursor second = physical.getCursor(sqlExecutionContext)) {
                        assertNext(second, 1);
                        assertNext(second, 2);
                        assertNext(second, 3);
                        Assert.assertFalse(second.hasNext());
                    }
                    try (BatchExecution.Frames frames = physical.openFrames(sqlExecutionContext)) {
                        Assert.assertEquals(3, frameRows(frames.getPageFrameCursor()));
                    }
                    assertNext(cursor, 2);
                    cursor.toTop();
                    assertNext(cursor, 1);
                }
                try (BatchExecution.Frames frames = physical.openFrames(sqlExecutionContext)) {
                    try (RecordCursor cursor = physical.getCursor(sqlExecutionContext)) {
                        assertNext(cursor, 1);
                    }
                    Assert.assertEquals(3, frameRows(frames.getPageFrameCursor()));
                }
            }
        });
    }

    @Test
    public void testSecondPassRepeatsRandomValues() throws Exception {
        // a cursor returns the same rows on each pass, also where the passes execute a query that draws random values,
        // and a later execution goes on where the first pass ended, as if there had been no second one
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x, ('s' || x)::SYMBOL s FROM long_sequence(8))");
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            for (String sql : new String[]{
                    "SELECT x FROM t WHERE x > (SELECT rnd_long(1, 7, 0) FROM t LIMIT 1)",
                    "SELECT x FROM t WHERE s IN (SELECT rnd_symbol('s1', 's2', 's3', 's4') FROM t LIMIT 2)",
                    "SELECT x FROM t WHERE rnd_boolean()"
            }) {
                final StringSink once = new StringSink();
                final StringSink first = new StringSink();
                final StringSink second = new StringSink();
                try (RecordCursorFactory plan = select(sql)) {
                    sqlExecutionContext.getRandom().reset(3, 5);
                    for (int i = 0; i < 20; i++) {
                        try (RecordCursor cursor = plan.getCursor(sqlExecutionContext)) {
                            appendLongs(cursor, once);
                        }
                    }
                    sqlExecutionContext.getRandom().reset(3, 5);
                    for (int i = 0; i < 20; i++) {
                        try (RecordCursor cursor = plan.getCursor(sqlExecutionContext)) {
                            appendLongs(cursor, first);
                            cursor.toTop();
                            appendLongs(cursor, second);
                        }
                    }
                }
                TestUtils.assertEquals(sql, first, second);
                TestUtils.assertEquals(sql, once, first);
                Assert.assertTrue(sql, Arrays.stream(once.toString().split("\n")).distinct().count() > 1);
            }
        });
    }

    @Test
    public void testCancelledExecutionLeavesSiblingOpen() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlExecutionContextImpl left = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext());
                 SqlExecutionContextImpl right = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext())) {
                final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
                left.setQueryEngine(QueryEngine.BATCH);
                right.setQueryEngine(QueryEngine.BATCH);
                right.with(breaker);
                try (RecordCursorFactory plan = select("select x from long_sequence(4100)", left);
                     RecordCursor first = plan.getCursor(left)) {
                    try (RecordCursor second = plan.getCursor(right)) {
                        assertNext(first, 1);
                        assertNext(second, 1);
                        breaker.cancel();
                        final CairoException failure = Assert.assertThrows(CairoException.class, () -> {
                            while (second.hasNext()) {
                                second.getRecord().getLong(0);
                            }
                        });
                        Assert.assertTrue(failure.isInterruption());
                    }
                    Assert.assertNull(right.getMemoryTracker());
                    assertNext(first, 2);
                    breaker.reset();
                    try (RecordCursor reopened = plan.getCursor(right)) {
                        assertNext(reopened, 1);
                        assertNext(first, 3);
                    }
                }
            }
        });
    }

    @Test
    public void testEvictedPlanKeepsActiveExecutions() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlExecutionContextImpl left = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext());
                 SqlExecutionContextImpl right = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext())) {
                left.setQueryEngine(QueryEngine.BATCH);
                right.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory plan = select("select x from long_sequence(3)", left);
                     RecordCursor first = plan.getCursor(left); RecordCursor second = plan.getCursor(right)) {
                    assertNext(first, 1);
                    assertNext(second, 1);
                    plan.close();
                    Assert.assertThrows(IllegalStateException.class, () -> plan.getCursor(right));
                    assertNext(first, 2);
                    second.close();
                    assertNext(first, 3);
                    Assert.assertFalse(first.hasNext());
                }
                Assert.assertNull(left.getMemoryTracker());
                Assert.assertNull(right.getMemoryTracker());
            }
        });
    }

    @Test
    public void testSiblingExecutionsOnOneContextCloseOutOfOrder() throws Exception {
        assertMemoryLeak(() -> {
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory plan = select("select x from long_sequence(8193)");
                 RecordCursor first = plan.getCursor(sqlExecutionContext)) {
                final var firstTracker = sqlExecutionContext.getMemoryTracker();
                try (RecordCursor second = plan.getCursor(sqlExecutionContext)) {
                    final var secondTracker = sqlExecutionContext.getMemoryTracker();
                    Assert.assertNotNull(firstTracker);
                    Assert.assertNotNull(secondTracker);
                    Assert.assertNotSame(firstTracker, secondTracker);
                    assertNext(first, 1);
                    second.setDeliveryPaused(true);
                    first.close();
                    Assert.assertSame(secondTracker, sqlExecutionContext.getMemoryTracker());
                    second.setDeliveryPaused(false);
                    for (int i = 1; i <= 8193; i++) {
                        assertNext(second, i);
                    }
                }
                Assert.assertNull(sqlExecutionContext.getMemoryTracker());
            }
        });
    }

    @Test
    public void testTwoWorkerThreadsOpenOnePreparedFactory() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlExecutionContextImpl preparation = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext());
                 ExecutorService workers = Executors.newFixedThreadPool(2)) {
                preparation.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory plan = select("select x from long_sequence(4099)", preparation)) {
                    final CyclicBarrier ready = new CyclicBarrier(2);
                    final Future<Void> first = workers.submit(() -> readOnWorker(plan, ready));
                    final Future<Void> second = workers.submit(() -> readOnWorker(plan, ready));
                    first.get(30, TimeUnit.SECONDS);
                    second.get(30, TimeUnit.SECONDS);
                }
            }
        });
    }

    @Test
    public void testPlanSplitAggregateShapes() throws Exception {
        // a plan of the aggregate families instantiates each execution after its first from its descriptors, which
        // generates nothing, compiles nothing and builds no program, at one driver and at four, where the drivers of
        // a segment keep partial states that the aggregate over the segment merges; each execution returns the exact
        // rows for its own parameter values, after toTop, new data and compiler reuse; a partitioned aggregate over a
        // set of described branches is described too; a plan with a one-shot part generates each execution; a plan
        // whose table changed its structure fails each open with the out-of-date error, on which the caller compiles again
        for (int workers : new int[]{1, 4}) {
            final int drivers = workers;
            runPlanSplit(workers, (engine, compiler, context) -> {
                final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, drivers, 3);
                try {
                    for (int shape = 0; shape < PLAN_SPLIT_AGGREGATE_SHAPES.length; shape++) {
                        final PlanSplitAggregateShape aggregate = PLAN_SPLIT_AGGREGATE_SHAPES[shape];
                        final String sql = aggregate.sql();
                        try (PlanSplitCounts counts = new PlanSplitCounts(engine)) {
                            context.getBindVariableService().setLong(0, 10);
                            final QueryEngine previousEngine = context.getQueryEngine();
                            context.setQueryEngine(QueryEngine.BATCH);
                            final RecordCursorFactory plan;
                            try {
                                plan = compiler.compile(sql, context).getRecordCursorFactory();
                            } finally {
                                context.setQueryEngine(previousEngine);
                            }
                            String step3First = null;
                            try (plan) {
                                final long[][] parameters = {{10, 20, 30}, {10, 20, 30}, {40, 60, 80}, {40, 60, 80}};
                                for (int step = 0; step < parameters.length; step++) {
                                    if (step == 1) {
                                        final long first = 30_001 + 1_000L * shape;
                                        engine.execute("INSERT INTO t (id, k, v, ts) SELECT x + " + first + ", ('k' || (x % 7))::SYMBOL, (x % 50)::DOUBLE, "
                                                + "((x + " + first + ") * 1_000_000)::TIMESTAMP FROM long_sequence(1_000)", context);
                                    } else if (step == 3) {
                                        try (RecordCursorFactory other = compiler.compile("SELECT 'str' value, 1.5 d FROM long_sequence(2)", context).getRecordCursorFactory();
                                             RecordCursor cursor = other.getCursor(context)) {
                                            Assert.assertTrue(cursor.hasNext());
                                            TestUtils.assertEquals("str", cursor.getRecord().getStrA(0));
                                        }
                                    }
                                    for (int i = 0; i < contexts.size(); i++) {
                                        contexts.getQuick(i).getBindVariableService().setLong(0, parameters[step][i]);
                                    }
                                    counts.take();
                                    final ObjList<String> actual = readPlanSplitRowsConcurrently(plan, contexts, aggregate.isOrdered());
                                    final String executed = counts.take();
                                    if (aggregate.isDescribed()) {
                                        TestUtils.assertContains(sql + ", step " + step, executed, counts(0) + " classes=0 programs=0");
                                    } else {
                                        // the plan's own execution and its spare serve two, the first round builds both
                                        TestUtils.assertContains(sql + ", step " + step, executed, "generations=" + (step == 0 ? 2 : 1) + " ");
                                    }
                                    for (int i = 0; i < contexts.size(); i++) {
                                        final long param = parameters[step][i];
                                        context.getBindVariableService().setLong(0, param);
                                        final String expected = aggregate.rows(printSerialBatchRows(engine, compiler, context, sql));
                                        TestUtils.assertEquals(sql + ", step " + step + ", ctx " + i, expected, actual.getQuick(i));
                                        if (shape == 0) {
                                            TestUtils.assertEquals(sql + " plain-Java ref, step " + step + ", ctx " + i,
                                                    expectedAggregateShape0(param, step >= 1), actual.getQuick(i));
                                        } else if (shape == 15) {
                                            TestUtils.assertEquals("k\tc\n", actual.getQuick(i));
                                        }
                                    }
                                    if (step == 3) {
                                        step3First = actual.getQuick(0);
                                    }
                                }
                                engine.execute("ALTER TABLE t ADD COLUMN extra" + shape + " INT", context);
                                for (int i = 0; i < contexts.size() && aggregate.readsTable(); i++) {
                                    final SqlExecutionContextImpl reader = contexts.getQuick(i);
                                    Assert.assertThrows(TableReferenceOutOfDateException.class, () -> plan.getCursor(reader));
                                    Assert.assertNull(reader.getMemoryTracker());
                                }
                            }
                            context.getBindVariableService().setLong(0, 40);
                            final String recompiled = aggregate.rows(printBatchRows(compiler, context, sql));
                            TestUtils.assertEquals(step3First, recompiled);
                            TestUtils.assertEquals(aggregate.rows(printSerialBatchRows(engine, compiler, context, sql)), recompiled);
                        } catch (AssertionError e) {
                            throw new AssertionError(sql + ", workers " + drivers, e);
                        }
                    }
                } finally {
                    Misc.freeObjList(contexts);
                }
            });
        }
    }

    @Test
    public void testPlanSplitAggregateInstantiationFailuresLeakNothing() throws Exception {
        // a failure at each descriptor that the first execution of an aggregate plan instantiates, in the session that
        // compiles it, fails the compilation and leaks nothing; a failure at each descriptor that a later execution
        // instantiates, the scan, each driver's filter and partial state, the bucket stage, the segment, the aggregate,
        // the fill and the pipeline, fails that open only, leaks nothing, and the plan serves the next open from its
        // descriptors, as the execution that stayed open serves its rows, at one driver and at four
        for (int workers : new int[]{1, 4}) {
            final int drivers = workers;
            runPlanSplit(workers, (engine, compiler, context) -> {
                final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, drivers, 2);
                try {
                    for (int shape = 0; shape < PLAN_SPLIT_AGGREGATE_SHAPES.length; shape++) {
                        final PlanSplitAggregateShape aggregate = PLAN_SPLIT_AGGREGATE_SHAPES[shape];
                        if (!aggregate.isDescribed()) {
                            continue;
                        }
                        final String sql = aggregate.sql();
                        context.getBindVariableService().setLong(0, 15);
                        for (int i = 0; i < contexts.size(); i++) {
                            contexts.getQuick(i).getBindVariableService().setLong(0, 15);
                        }
                        final String expected = aggregate.rows(printSerialBatchRows(engine, compiler, context, sql));
                        if (shape == 0) {
                            TestUtils.assertEquals(expectedAggregateShape0(15, false), expected);
                        } else if (shape == 2) {
                            final long count = PLAN_SPLIT_T_ROWS - 15L;
                            final long sum = (16L + PLAN_SPLIT_T_ROWS) * count / 2L;
                            final StringSink globalExp = new StringSink();
                            globalExp.put("c\ts\tmn\tmx\n")
                                    .put(count).put('\t').put(sum).put("\t16\t");
                            MicrosTimestampDriver.INSTANCE.append(globalExp, PLAN_SPLIT_T_ROWS * 1_000_000L);
                            globalExp.put('\n');
                            TestUtils.assertEquals(globalExp, expected);
                        }
                        try (InstantiationCounts counts = new InstantiationCounts(engine)) {
                            int compileFailures = 0;
                            final QueryEngine previousEngine = context.getQueryEngine();
                            context.setQueryEngine(QueryEngine.BATCH);
                            RecordCursorFactory compiled = null;
                            try {
                                for (int failAt = 1; compiled == null; failAt++) {
                                    counts.failAt(failAt);
                                    try {
                                        compiled = compiler.compile(sql, context).getRecordCursorFactory();
                                    } catch (CairoException e) {
                                        TestUtils.assertContains(sql, e.getFlyweightMessage(), "injected instantiation failure");
                                        compileFailures++;
                                    }
                                }
                            } finally {
                                counts.failAt(0);
                                context.setQueryEngine(previousEngine);
                            }
                            Assert.assertTrue(sql, compileFailures > 2);
                            try (RecordCursorFactory plan = compiled; RecordCursor first = plan.getCursor(contexts.getQuick(0))) {
                                int failures = 0;
                                for (int failAt = 1; ; failAt++) {
                                    counts.take();
                                    counts.failAt(failAt);
                                    try (RecordCursor second = plan.getCursor(contexts.getQuick(1))) {
                                        counts.failAt(0);
                                        assertPlanSplitCursor(plan, second, expected, aggregate.isOrdered());
                                        break;
                                    } catch (CairoException e) {
                                        TestUtils.assertContains(sql, e.getFlyweightMessage(), "injected instantiation failure");
                                        Assert.assertNull(contexts.getQuick(1).getMemoryTracker());
                                        failures++;
                                    }
                                }
                                // the failures of a later execution are those of its first
                                Assert.assertEquals(sql, compileFailures, failures);
                                TestUtils.assertContains(sql, counts.take(), "generations=0 ");
                                assertPlanSplitCursor(plan, first, expected, aggregate.isOrdered());
                            }
                        } catch (AssertionError e) {
                            throw new AssertionError(sql + ", workers " + drivers, e);
                        }
                    }
                } finally {
                    Misc.freeObjList(contexts);
                }
            });
        }
    }

    @Test
    public void testPlanSplitParallelSampleByFindsBucketsInTheDrivers() throws Exception {
        // each execution of the SAMPLE BY builds one stage per driver that finds the buckets of its rows, and no other,
        // from its descriptors from the second execution on, and returns the exact bucketed rows
        final String sql = "SELECT ts, k, count() c, max(id) m FROM t WHERE id > 10 SAMPLE BY 30m ALIGN TO FIRST OBSERVATION";
        final TreeMap<Long, long[][]> bucketsRef = new TreeMap<>();
        for (int id = 11; id <= PLAN_SPLIT_T_ROWS; id++) {
            final long bucketTs = (11L + ((id - 11L) / 1_800L) * 1_800L) * 1_000_000L;
            final long[][] perKey = bucketsRef.computeIfAbsent(bucketTs, ignored -> new long[5][2]);
            final int ki = id % 5;
            perKey[ki][0]++;
            perKey[ki][1] = id;
        }
        final StringSink sampleRef = new StringSink();
        sampleRef.put("ts\tk\tc\tm\n");
        for (Map.Entry<Long, long[][]> entry : bucketsRef.entrySet()) {
            final long[][] perKey = entry.getValue();
            for (int ki = 0; ki < 5; ki++) {
                if (perKey[ki][0] > 0) {
                    MicrosTimestampDriver.INSTANCE.append(sampleRef, entry.getKey());
                    sampleRef.put("\tk").put(ki).put('\t').put(perKey[ki][0]).put('\t').put(perKey[ki][1]).put('\n');
                }
            }
        }
        final String expectedSorted = sortedRows(sampleRef);
        for (int workers : new int[]{1, 4}) {
            // those of the workers and that of the query's thread
            final int drivers = workers + 1;
            runPlanSplit(workers, (engine, compiler, context) -> {
                final String expected = printSerialBatchRows(engine, compiler, context, sql);
                TestUtils.assertEquals(expectedSorted, sortedRows(expected));
                final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, workers, 1);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                try (BucketCounts counts = new BucketCounts(engine);
                     RecordCursorFactory plan = compiler.compile(sql, context).getRecordCursorFactory()) {
                    final String buckets = "computed=" + drivers;
                    Assert.assertEquals("generations=1 " + buckets, counts.take());
                    try (RecordCursor first = plan.getCursor(context)) {
                        // the plan's own execution, built as it compiled
                        Assert.assertEquals("generations=0 computed=0", counts.take());
                        try (RecordCursor second = plan.getCursor(contexts.getQuick(0))) {
                            Assert.assertEquals("generations=0 " + buckets, counts.take());
                            assertPlanSplitCursor(plan, second, expected);
                        }
                        assertPlanSplitCursor(plan, first, expected);
                    }
                } finally {
                    context.setQueryEngine(previousEngine);
                    Misc.freeObjList(contexts);
                }
            });
        }
    }

    @Test
    public void testPlanSplitAggregateReadingASubqueryBuildsItFromItsPlan() throws Exception {
        // an aggregate and a SAMPLE BY whose expressions read a sub-query, an aggregate's argument, a computed key, and
        // the bounds of a SAMPLE BY's grid, with a fill and without: the compilation generates the plan and its sub-queries, and each execution its
        // pool builds after the first instantiates the sub-query from its plan as the aggregate's functions build, which
        // generates nothing, at one driver and at four, and each returns exact rows, also after the sub-query's table
        // has new data, see also PLAN_SPLIT_AGGREGATE_SHAPES
        final String[] queries = {
                "SELECT k, sum(CASE WHEN id > (SELECT max(w) FROM u) THEN id ELSE 0 END) s FROM t GROUP BY k",
                "SELECT ts, max(CASE WHEN id > (SELECT max(w) FROM u) THEN id END) m FROM t SAMPLE BY 1h ALIGN TO FIRST OBSERVATION",
                "SELECT CASE WHEN id > (SELECT max(w) * 100 FROM u) THEN 'hi' ELSE 'lo' END g, count() c FROM t GROUP BY 1",
                "SELECT ts, count() c FROM t SAMPLE BY 1h FROM (SELECT min(ts) + 1_800_000_000 FROM t) TO '1970-01-01T05'",
                "SELECT ts, count() c FROM t SAMPLE BY 1h FROM (SELECT min(ts) + 1_800_000_000 FROM t) TO (SELECT min(ts) + 14_400_000_000 FROM t)",
                "SELECT ts, sum(id) s FROM t WHERE id % 3_600 < 600 SAMPLE BY 10m FROM (SELECT min(ts) FROM t) TO (SELECT min(ts) + 21_600_000_000 FROM t) FILL(NULL)"
        };
        for (int workers : new int[]{1, 4}) {
            final int drivers = workers;
            runPlanSplit(workers, (engine, compiler, context) -> {
                final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, drivers, 3);
                try {
                    long maxW = 40;
                    for (int query = 0; query < queries.length; query++) {
                        final String sql = queries[query];
                        final QueryEngine previousEngine = context.getQueryEngine();
                        context.setQueryEngine(QueryEngine.BATCH);
                        try (InstantiationCounts counts = new InstantiationCounts(engine);
                             RecordCursorFactory plan = compiler.compile(sql, context).getRecordCursorFactory()) {
                            // the plan and its sub-queries
                            final String compiled = counts.take();
                            final int generations = Integer.parseInt(compiled.substring("generations=".length(), compiled.indexOf(' ')));
                            Assert.assertTrue(sql, generations > 1);
                            for (int round = 0; round < 3; round++) {
                                if (round == 2) {
                                    final long inserted = 7_000 + 1_000L * query;
                                    engine.execute("INSERT INTO u VALUES ('k9', " + inserted + ")", context);
                                    maxW = Math.max(maxW, inserted);
                                }
                                counts.take();
                                final ObjList<String> actual = readPlanSplitRowsConcurrently(plan, contexts, false);
                                TestUtils.assertContains(sql + ", round " + round, counts.take(), "generations=0 ");
                                final String expected = sortedRows(printSerialBatchRows(engine, compiler, context, sql));
                                for (int i = 0; i < actual.size(); i++) {
                                    TestUtils.assertEquals(sql + ", round " + round, expected, actual.getQuick(i));
                                }
                                if (query == 0) {
                                    final long[] sums = new long[5];
                                    for (int id = 1; id <= PLAN_SPLIT_T_ROWS; id++) {
                                        if (id > maxW) {
                                            sums[id % 5] += id;
                                        }
                                    }
                                    final StringSink ref = new StringSink();
                                    ref.put("k\ts\n");
                                    for (int ki = 0; ki < 5; ki++) {
                                        ref.put('k').put(ki).put('\t').put(sums[ki]).put('\n');
                                    }
                                    TestUtils.assertEquals(sortedRows(ref), expected);
                                } else if (query == 2) {
                                    final long threshold = maxW * 100L;
                                    final long hi = Math.max(0L, PLAN_SPLIT_T_ROWS - threshold);
                                    final long lo = PLAN_SPLIT_T_ROWS - hi;
                                    final StringSink ref = new StringSink();
                                    ref.put("g\tc\n");
                                    if (hi > 0) {
                                        ref.put("hi\t").put(hi).put('\n');
                                    }
                                    if (lo > 0) {
                                        ref.put("lo\t").put(lo).put('\n');
                                    }
                                    TestUtils.assertEquals(sortedRows(ref), expected);
                                }
                            }
                        } finally {
                            context.setQueryEngine(previousEngine);
                        }
                    }
                } finally {
                    Misc.freeObjList(contexts);
                }
            });
        }
    }

    @Test
    public void testPlanSplitCompilesNothing() throws Exception {
        // an execution the plan generates after its first finds the classes the first defined: it repeats its generations
        // and defines no class; the first generation defines a class once for all its drivers, the same classes as with
        // one driver; an execution of a plan made of converted families generates nothing and builds no program, see
        // testPlanSplitDescribedShapes
        final ObjList<PlanSplitShape> shapes = new ObjList<>(PLAN_SPLIT_SHAPES);
        shapes.addAll(new ObjList<>(PLAN_SPLIT_AGGREGATE_ORDERED_SHAPES));
        shapes.addAll(new ObjList<>(PLAN_SPLIT_CONVERTED_SHAPES));
        final String[] serialClasses = new String[shapes.size()];
        for (int workers : new int[]{1, 4}) {
            final int drivers = workers;
            runPlanSplit(workers, (engine, compiler, context) -> {
                createDescribedTables(engine, context);
                createJoinTables(engine, context);
                final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, drivers, 3);
                try {
                    for (int index = 0; index < shapes.size(); index++) {
                        final PlanSplitShape shape = shapes.getQuick(index);
                        final boolean isOrdered = hasOrder(shape.sql);
                        final int generations = 1 + (shape.hasDriverSubquery ? 1 : shape.subqueries);
                        final QueryEngine previousEngine = context.getQueryEngine();
                        context.setQueryEngine(QueryEngine.BATCH);
                        final String firstResult;
                        try (PlanSplitCounts counts = new PlanSplitCounts(engine);
                             RecordCursorFactory plan = compiler.compile(shape.sql, context).getRecordCursorFactory()) {
                            final String compiled = counts.take();
                            TestUtils.assertContains(shape.sql, compiled, counts(generations));
                            final String classes = compiled.substring(compiled.indexOf(" classes="), compiled.indexOf(" programs="));
                            if (drivers == 1) {
                                serialClasses[index] = classes;
                            } else {
                                Assert.assertEquals(shape.sql, serialClasses[index], classes);
                            }
                            // the plan's own execution serves executions one at a time
                            firstResult = readPlanSplitRows(plan, context, isOrdered);
                            for (int i = 1; i < 3; i++) {
                                assertPlanSplitRows(plan, context, firstResult, isOrdered);
                            }
                            Assert.assertEquals(shape.sql, counts(0) + " classes=0 programs=0", counts.take());
                            // three at once take the plan's execution and build two, which stay pooled for later rounds
                            for (int round = 0; round < 3; round++) {
                                final int generated = shape.isDescribed ? 0 : round == 0 ? 2 : 0;
                                assertPlanSplitRowsConcurrently(plan, contexts, firstResult, isOrdered);
                                TestUtils.assertContains(shape.sql + ", round " + round, counts.take(),
                                        counts(generated * generations) + " classes=0 programs=" + (shape.isDescribed ? "0" : ""));
                            }
                        } finally {
                            context.setQueryEngine(previousEngine);
                        }
                        final String expected = comparableRows(shape.sql, printSerialBatchRows(engine, compiler, context, shape.sql));
                        TestUtils.assertEquals(shape.sql, expected, firstResult);
                    }
                } finally {
                    Misc.freeObjList(contexts);
                    engine.execute("DROP TABLE ti", context);
                    engine.execute("DROP TABLE tp", context);
                    dropJoinTables(engine, context);
                }
            });
        }
    }

    @Test
    public void testPlanSplitConcurrentInstantiationsOverlap() throws Exception {
        // four opens of a described plan at once: the plan's own execution serves one, and the three others
        // instantiate the plan's descriptors at the same time, each waiting inside its instantiation until the other two
        // are inside theirs, which a lock over the instantiation would never let happen; they generate, define and
        // compile nothing, and each returns exact rows
        final ObjList<PlanSplitShape> shapes = new ObjList<>(PLAN_SPLIT_SHAPES);
        shapes.addAll(new ObjList<>(PLAN_SPLIT_AGGREGATE_ORDERED_SHAPES));
        shapes.addAll(new ObjList<>(PLAN_SPLIT_CONVERTED_SHAPES));
        // a set operation of 70 columns that casts two columns of its right branch, whose casts read a schema of the
        // description: its lookup index serves the instantiations at once
        shapes.add(new PlanSplitShape("SELECT * FROM w1 UNION ALL SELECT * FROM w2", false, true));
        runPlanSplit(4, (engine, compiler, context) -> {
            createDescribedTables(engine, context);
            createJoinTables(engine, context);
            final StringSink wide = new StringSink();
            for (int table = 1; table <= 2; table++) {
                wide.clear();
                wide.put("CREATE TABLE w").put(table).put(" AS (SELECT");
                for (int i = 0; i < 70; i++) {
                    wide.put(i > 0 ? ", " : " ").put("(x + ").put(i).put(table == 2 && i < 2 ? ")::INT c" : ") c").put(i);
                }
                engine.execute(wide.put(" FROM long_sequence(50))").toString(), context);
            }
            final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, 4, 4);
            try {
                for (int index = 0; index < shapes.size(); index++) {
                    final PlanSplitShape shape = shapes.getQuick(index);
                    Assert.assertTrue(shape.sql, shape.isDescribed);
                    final boolean isOrdered = hasOrder(shape.sql);
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    final ObjList<String> actual;
                    try (PlanSplitCounts counts = new PlanSplitCounts(engine);
                         RecordCursorFactory plan = compiler.compile(shape.sql, context).getRecordCursorFactory()) {
                        counts.take();
                        counts.overlapInstantiations(contexts.size() - 1);
                        actual = readPlanSplitRowsConcurrently(plan, contexts, isOrdered);
                        Assert.assertEquals(shape.sql, contexts.size() - 1, counts.overlapInstantiations(0));
                        Assert.assertEquals(shape.sql, counts(0) + " classes=0 programs=0", counts.take());
                    } catch (Throwable th) {
                        throw new AssertionError(shape.sql, th);
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                    final String expected = comparableRows(shape.sql, printSerialBatchRows(engine, compiler, context, shape.sql));
                    for (int i = 0; i < actual.size(); i++) {
                        TestUtils.assertEquals(shape.sql, expected, actual.getQuick(i));
                    }
                }
            } finally {
                Misc.freeObjList(contexts);
                engine.execute("DROP TABLE w1", context);
                engine.execute("DROP TABLE w2", context);
                engine.execute("DROP TABLE ti", context);
                engine.execute("DROP TABLE tp", context);
                dropJoinTables(engine, context);
            }
        });
    }

    @Test
    public void testPlanSplitEvictedPlanKeepsActiveExecutions() throws Exception {
        // the evicted plan releases its references on the program of its filter, and the open executions, the plan's own
        // and one instantiated later from the plan's descriptors, which runs the plan's program, keep theirs until they
        // close
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x id, (x % 100)::DOUBLE v FROM long_sequence(5_000))");
            try (SqlExecutionContextImpl left = newPlanSplitContext();
                 SqlExecutionContextImpl right = newPlanSplitContext();
                 PlanSplitCounts counts = new PlanSplitCounts(engine)) {
                try (RecordCursorFactory plan = select("SELECT id FROM t WHERE v > 97 AND id < 4_000", left)) {
                    counts.take();
                    try (RecordCursor first = plan.getCursor(left); RecordCursor second = plan.getCursor(right)) {
                        Assert.assertEquals(counts(0) + " classes=0 programs=0", counts.take());
                        assertNext(first, 98);
                        assertNext(second, 98);
                        plan.close();
                        Assert.assertThrows(IllegalStateException.class, () -> plan.getCursor(right));
                        assertRemainingIds(second, 99);
                        second.close();
                        assertRemainingIds(first, 99);
                    }
                }
                Assert.assertNull(left.getMemoryTracker());
                Assert.assertNull(right.getMemoryTracker());
            }
        });
    }

    @Test
    public void testPlanSplitExecutionsTakeNoMemoryForPrograms() throws Exception {
        // the plan holds the programs of its expressions, which every execution runs, and the plan keeps nothing of an
        // execution but its idle states
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x id, CASE WHEN x > 3 THEN x END v FROM long_sequence(5))");
            final int argumentCount = 2_000;
            final StringSink sql = new StringSink();
            sql.put("SELECT coalesce(v");
            for (int i = 1; i < argumentCount; i++) {
                sql.put(", v + ").put(i);
            }
            sql.put(", id) c FROM t");
            try (SqlExecutionContextImpl context = newPlanSplitContext()) {
                final long idle = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_QUERY_PROGRAM);
                try (RecordCursorFactory plan = select(sql, context)) {
                    final long program = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_QUERY_PROGRAM) - idle;
                    // an argument is a column, an INT constant, its conversion to LONG and their sum
                    final int instructionCount = 4 * argumentCount;
                    final long instructionBytes = program / instructionCount;
                    Assert.assertTrue("bytes per instruction: " + instructionBytes, instructionBytes > 32 && instructionBytes < 128);
                    final long before = Unsafe.getMemUsed();
                    for (int i = 0; i < 3; i++) {
                        sink.clear();
                        try (RecordCursor cursor = plan.getCursor(context)) {
                            CursorPrinter.println(cursor, plan.getMetadata(), sink);
                            // the execution holds a descriptor of the values of each instruction, which a state small
                            // enough to stay idle keeps for the next one
                            final long stateBytes = (Unsafe.getMemUsedByTag(MemoryTag.NATIVE_QUERY_PROGRAM) - idle - program) / instructionCount;
                            Assert.assertTrue("bytes per instruction of a state: " + stateBytes, stateBytes <= 128);
                        }
                        Assert.assertEquals(program, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_QUERY_PROGRAM) - idle);
                        TestUtils.assertEquals("c\n1\n2\n3\n4\n5\n", sink);
                        final long kept = Unsafe.getMemUsed() - before;
                        Assert.assertTrue("kept bytes: " + kept, kept < 64 * 1024);
                    }
                }
                Assert.assertEquals(idle, Unsafe.getMemUsedByTag(MemoryTag.NATIVE_QUERY_PROGRAM));
            }
        });
    }

    @Test
    public void testPlanSplitFailedGenerationReleasesItsPrograms() throws Exception {
        // a generation fails at the second of its programs, which the memory check has it free the first after; a later
        // execution of the compiled plan instantiates it, sharing the plan's programs, and builds none, so the failure
        // never fires there, also where the second
        // branch's scan, whose runtime intervals keep no template under the test hook, extracts them again for each
        // execution, see BatchTestHooks#setIntervalTemplatesDeclined
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x id, (x % 100)::DOUBLE v, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(5_000)) TIMESTAMP(ts)");
            final String sql = "SELECT id FROM t WHERE v > 97 AND id < 4_000 UNION ALL SELECT id FROM t WHERE ts < dateadd('y', 1, now()) AND v < 1 AND id < 300"
                    + " UNION ALL SELECT id FROM t WHERE id = 1";
            engine.getBatchTestHooks().setIntervalTemplatesDeclined(true);
            try (SqlExecutionContextImpl left = newPlanSplitContext(); SqlExecutionContextImpl right = newPlanSplitContext()) {
                final AtomicInteger programs = new AtomicInteger();
                final BatchTestHooks.CompileObserver failure = new BatchTestHooks.CompileObserver() {
                    @Override
                    public void onGenerate() {
                    }

                    @Override
                    public void onNativeProgram() {
                        if (programs.incrementAndGet() == 2) {
                            throw CairoException.nonCritical().put("injected generation failure");
                        }
                    }
                };
                engine.getBatchTestHooks().setCompileObserver(failure);
                try {
                    TestUtils.assertContains(Assert.assertThrows(CairoException.class, () -> select(sql, left)).getFlyweightMessage(),
                            "injected generation failure");
                } finally {
                    engine.getBatchTestHooks().setCompileObserver(null);
                }
                Assert.assertEquals(2, programs.getAndSet(0));
                try (RecordCursorFactory plan = select(sql, left); RecordCursor first = plan.getCursor(left)) {
                    assertNext(first, 98);
                    engine.getBatchTestHooks().setCompileObserver(failure);
                    final RecordCursor second;
                    try {
                        second = plan.getCursor(right);
                    } finally {
                        engine.getBatchTestHooks().setCompileObserver(null);
                    }
                    try (second) {
                        Assert.assertEquals(0, programs.get());
                        assertNext(second, 98);
                        assertRemainingUnionIds(second);
                    }
                    assertRemainingUnionIds(first);
                }
            } finally {
                engine.getBatchTestHooks().setIntervalTemplatesDeclined(false);
            }
        });
    }

    @Test
    public void testPlanSplitSymbolKeysFollowEachExecution() throws Exception {
        // executions that share the program of k = 'x' look 'x' up in each batch's dictionary: absent, then
        // present, then under another key after TRUNCATE rebuilt the dictionary
        runPlanSplit(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE s (k SYMBOL, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("INSERT INTO s VALUES ('a', 1, 0), ('b', 2, 3_600_000_000)", context);
            final String sql = "SELECT x FROM s WHERE k = 'x'";
            final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, 4, 3);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            try (PlanSplitCounts counts = new PlanSplitCounts(engine);
                 RecordCursorFactory plan = compiler.compile(sql, context).getRecordCursorFactory()) {
                final String[] inserts = {
                        null,
                        "INSERT INTO s VALUES ('x', 3, 7_200_000_000)",
                        "INSERT INTO s VALUES ('c', 4, 0), ('x', 5, 3_600_000_000)"
                };
                final String[] expected = {"x\n", "x\n3\n", "x\n5\n"};
                for (int step = 0; step < inserts.length; step++) {
                    if (step == 2) {
                        engine.execute("TRUNCATE TABLE s", context);
                    }
                    if (inserts[step] != null) {
                        engine.execute(inserts[step], context);
                    }
                    counts.take();
                    assertPlanSplitRows(plan, context, expected[step]);
                    for (int round = 0; round < 2; round++) {
                        assertPlanSplitRowsConcurrently(plan, contexts, expected[step]);
                    }
                    TestUtils.assertContains(counts.take(), " classes=0");
                }
            } finally {
                context.setQueryEngine(previousEngine);
                Misc.freeObjList(contexts);
            }
        });
    }

    @Test
    public void testPlanSplitBindShapes() throws Exception {
        // executions the plan generates after its first, with code from the plan's cache, return exact rows after
        // toTop, new data, new parameter values and compiler reuse
        for (int workers : new int[]{1, 4}) {
            final int drivers = workers;
            runPlanSplit(workers, (engine, compiler, context) -> {
                final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, drivers, 3);
                try {
                    for (int shape = 0; shape < PLAN_SPLIT_BIND_SHAPES.length; shape++) {
                        final String sql = PLAN_SPLIT_BIND_SHAPES[shape];
                        final boolean isOrdered = hasOrder(sql);
                        try (PlanSplitCounts counts = new PlanSplitCounts(engine)) {
                            context.getBindVariableService().setLong(0, 10);
                            final QueryEngine previousEngine = context.getQueryEngine();
                            context.setQueryEngine(QueryEngine.BATCH);
                            final RecordCursorFactory plan;
                            try {
                                plan = compiler.compile(sql, context).getRecordCursorFactory();
                            } finally {
                                context.setQueryEngine(previousEngine);
                            }
                            try (plan) {
                                final long[][] parameters = {{10, 20, 30}, {10, 20, 30}, {40, 60, 80}, {40, 60, 80}};
                                for (int step = 0; step < parameters.length; step++) {
                                    if (step == 1) {
                                        final long first = 20_001 + 1_000L * shape;
                                        engine.execute("INSERT INTO t SELECT x + " + first + ", ('k' || (x % 7))::SYMBOL, (x % 50)::DOUBLE, "
                                                + "((x + " + first + ") * 1_000_000)::TIMESTAMP FROM long_sequence(1_000)", context);
                                    } else if (step == 3) {
                                        try (RecordCursorFactory other = compiler.compile("SELECT 'str' value, 1.5 d FROM long_sequence(2)", context).getRecordCursorFactory();
                                             RecordCursor cursor = other.getCursor(context)) {
                                            Assert.assertTrue(cursor.hasNext());
                                            TestUtils.assertEquals("str", cursor.getRecord().getStrA(0));
                                        }
                                    }
                                    for (int i = 0; i < contexts.size(); i++) {
                                        contexts.getQuick(i).getBindVariableService().setLong(0, parameters[step][i]);
                                    }
                                    counts.take();
                                    final ObjList<String> actual = readPlanSplitRowsConcurrently(plan, contexts, isOrdered);
                                    TestUtils.assertContains(sql + ", step " + step, counts.take(), " classes=0");
                                    for (int i = 0; i < contexts.size(); i++) {
                                        final long param = parameters[step][i];
                                        context.getBindVariableService().setLong(0, param);
                                        final String expected = comparableRows(sql, printSerialBatchRows(engine, compiler, context, sql));
                                        TestUtils.assertEquals(sql + ", step " + step + ", ctx " + i, expected, actual.getQuick(i));
                                        if (shape == 0) {
                                            final StringSink ref = new StringSink();
                                            ref.put("id\tv\n");
                                            for (int id = 1; id <= PLAN_SPLIT_T_ROWS; id++) {
                                                if (id % 5 == 1 && id % 100 > param) {
                                                    ref.put(id).put('\t').put((double) (id % 100)).put('\n');
                                                }
                                            }
                                            if (step >= 1) {
                                                for (int x = 1; x <= 1_000; x++) {
                                                    if (x % 7 == 1 && x % 50 > param) {
                                                        ref.put(20_001L + x).put('\t').put((double) (x % 50)).put('\n');
                                                    }
                                                }
                                            }
                                            TestUtils.assertEquals(sql + " plain-Java ref", ref, actual.getQuick(i));
                                        } else if (shape == 5) {
                                            TestUtils.assertEquals("k\nk0\nk1\nk2\nk3\nk4\nk5\nk6\n", actual.getQuick(i));
                                        }
                                    }
                                }
                            }
                        } catch (AssertionError e) {
                            throw new AssertionError(sql, e);
                        }
                    }
                } finally {
                    Misc.freeObjList(contexts);
                }
            });
        }
    }

    @Test
    public void testPlanSplitPlanClosedWhileAnExtractingExecutionInstantiates() throws Exception {
        // the plan closes as a later execution instantiates its first node: the instantiation completes over the nodes
        // it holds a reference on, shares the plan's program and builds none; the closed plan serves no later open,
        // and its program lives until the last execution closes; the scan, whose runtime intervals keep no template under
        // the test hook, extracts them again for the later execution
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x id, (x % 100)::DOUBLE v, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(5_000)) TIMESTAMP(ts)");
            engine.getBatchTestHooks().setIntervalTemplatesDeclined(true);
            try (SqlExecutionContextImpl left = newPlanSplitContext(); SqlExecutionContextImpl right = newPlanSplitContext()) {
                try (RecordCursorFactory plan = select("SELECT id FROM t WHERE ts < dateadd('y', 1, now()) AND v > 97 AND id < 4_000", left);
                     RecordCursor first = plan.getCursor(left)) {
                    assertNext(first, 98);
                    final AtomicInteger programs = new AtomicInteger();
                    final AtomicBoolean isClosePending = new AtomicBoolean(true);
                    engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
                        @Override
                        public void onGenerate() {
                        }

                        @Override
                        public void onInstantiate() {
                            if (isClosePending.getAndSet(false)) {
                                plan.close();
                            }
                        }

                        @Override
                        public void onNativeProgram() {
                            programs.incrementAndGet();
                        }
                    });
                    final RecordCursor second;
                    try {
                        second = plan.getCursor(right);
                    } finally {
                        engine.getBatchTestHooks().setCompileObserver(null);
                    }
                    try (second) {
                        Assert.assertFalse(isClosePending.get());
                        Assert.assertEquals(0, programs.get());
                        assertNext(second, 98);
                        assertRemainingIds(second, 99);
                    }
                    Assert.assertThrows(IllegalStateException.class, () -> plan.getCursor(right));
                    assertRemainingIds(first, 99);
                }
            } finally {
                engine.getBatchTestHooks().setIntervalTemplatesDeclined(false);
            }
        });
    }

    @Test
    public void testPlanSplitServesEveryJitMode() throws Exception {
        // a plan prepared with JIT enabled serves contexts of every JIT mode, as no filter of the engine is JIT compiled:
        // each later execution instantiates the plan, which compiles nothing, and returns exact rows; so does a plan
        // whose scan extracts its runtime intervals again for each execution, as one whose runtime intervals keep no
        // template under the test hook does
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x id, ('k' || (x % 5))::SYMBOL k, (x % 100)::DOUBLE v, (x * 1_000_000)::TIMESTAMP ts "
                    + "FROM long_sequence(5_000)) TIMESTAMP(ts)");
            engine.getBatchTestHooks().setIntervalTemplatesDeclined(true);
            try {
                assertJitModesAtOpen("SELECT id, v FROM t WHERE ts < dateadd('y', 1, now()) AND v > 90 AND k = 'k1'");
            } finally {
                engine.getBatchTestHooks().setIntervalTemplatesDeclined(false);
            }
            assertJitModesAtOpen("SELECT id, v FROM t WHERE v > 90 AND k = 'k1'");
        });
    }

    @Test
    public void testPlanSplitConcurrentExecutionsOwnTheirState() throws Exception {
        // two executions of one cached plan, open at once on two threads, each hold an execution of their own: the scan
        // their cursor reads and their entry in the query registry; once both closed, the next two opens take the same
        // two executions back from the plan's pool
        assertMemoryLeak(() -> {
            createPlanSplitTables(engine, sqlExecutionContext);
            final String sql = "SELECT id, v FROM t";
            try (SqlExecutionContextImpl left = newPlanSplitContext();
                 SqlExecutionContextImpl right = newPlanSplitContext();
                 RecordCursorFactory plan = select(sql, left)) {
                final ObjList<SqlExecutionContextImpl> contexts = new ObjList<>();
                contexts.add(left);
                contexts.add(right);
                final ObjList<TableScan> first = readConcurrently(plan, contexts, sql);
                final ObjList<TableScan> second;
                try (InstantiationCounts counts = new InstantiationCounts(engine)) {
                    second = readConcurrently(plan, contexts, sql);
                    // the second opens build no execution: they take back the two the first opens left in the pool
                    Assert.assertEquals(instantiations(0, 0), counts.take());
                }
                if (!isExplicitRead()) {
                    Assert.assertNotNull(first.getQuick(0));
                    Assert.assertNotNull(first.getQuick(1));
                    Assert.assertNotSame(first.getQuick(0), first.getQuick(1));
                    Assert.assertTrue(first.getQuick(0) == second.getQuick(0) && first.getQuick(1) == second.getQuick(1)
                            || first.getQuick(0) == second.getQuick(1) && first.getQuick(1) == second.getQuick(0));
                }
                Assert.assertNull(left.getMemoryTracker());
                Assert.assertNull(right.getMemoryTracker());
            }
            Assert.assertEquals(0, registeredExecutions(sql));
        });
    }

    @Test
    public void testPlanSplitReadersReadTheirOwnExecution() throws Exception {
        // the readers that take a plan's rows apart from its cursor read an execution of their own while other
        // executions of the plan are open: the frames of the plan's scan, which touch() and the HTTP export of a temp
        // table read, and the frames of a cursor's scan, which the parquet export of a cursor's batches reads; the
        // export mode reads the plan only
        assertMemoryLeak(() -> {
            createPlanSplitTables(engine, sqlExecutionContext);
            final String sql = "SELECT id, v FROM t";
            final String touchSql = "SELECT touch(SELECT * FROM t)";
            final String touched;
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                touched = printSerialBatchRows(engine, compiler, sqlExecutionContext, touchSql);
            }
            Assert.assertTrue(touched, touched.startsWith("touch\n{\"data_pages\": ")
                    && touched.endsWith(", \"index_key_pages\":0, \"index_values_pages\": 0}\n"));
            final ObjList<SqlExecutionContextImpl> contexts = new ObjList<>();
            for (int i = 0; i < 5; i++) {
                contexts.add(newPlanSplitContext());
            }
            try (RecordCursorFactory plan = selectFrames(sql, contexts.getQuick(0));
                 RecordCursorFactory touch = select(touchSql, contexts.getQuick(3))) {
                final BatchRecordCursorFactory batch = (BatchRecordCursorFactory) plan.getBaseFactory();
                Assert.assertTrue(batch.hasFrameRows());
                if (isExplicitRead()) {
                    // compiled for its rows, the plan reads the column files explicitly, which leaves it no frames
                    try (RecordCursorFactory rows = select(sql, contexts.getQuick(0))) {
                        Assert.assertFalse(((BatchRecordCursorFactory) rows.getBaseFactory()).hasFrameRows());
                    }
                }
                try (RecordCursor cursor = plan.getCursor(contexts.getQuick(0))) {
                    assertNext(cursor, 1);
                    final TableScan scan = Objects.requireNonNull(Objects.requireNonNull(ResultBatch.of(cursor)).getProjectionScan());
                    final PageFrameCursor cursorFrames = scan.getPageFrameCursor();
                    Assert.assertEquals(ParquetExportMode.BATCH_COLUMNS, ParquetExportMode.determineExportMode(plan, false, contexts.getQuick(1)));
                    try (BatchExecution.Frames frames = batch.openFrames(contexts.getQuick(1))) {
                        Assert.assertNotSame(cursorFrames, frames.getPageFrameCursor());
                        Assert.assertEquals(PLAN_SPLIT_T_ROWS, frameRows(frames.getPageFrameCursor()));
                    }
                    try (RecordCursor other = plan.getCursor(contexts.getQuick(2));
                         HybridColumnMaterializer materializer = new HybridColumnMaterializer()) {
                        final ResultBatch batches = Objects.requireNonNull(ResultBatch.of(other));
                        materializer.setUpBatch(batch, other, batches, contexts.getQuick(2).getMemoryTracker());
                        Assert.assertNotNull(materializer.getBatchFrames());
                        Assert.assertSame(Objects.requireNonNull(batches.getProjectionScan()).getPageFrameCursor(), materializer.getBatchFrames());
                        Assert.assertNotSame(cursorFrames, materializer.getBatchFrames());
                    }
                    for (int id = 2; id <= PLAN_SPLIT_T_ROWS; id++) {
                        assertNext(cursor, id);
                    }
                    Assert.assertFalse(cursor.hasNext());
                }
                // closed frames return their execution to the plan, so more opens than the plan's pool holds generate none
                try (PlanSplitCounts counts = new PlanSplitCounts(engine)) {
                    for (int i = 0; i < 3; i++) {
                        try (BatchExecution.Frames frames = batch.openFrames(contexts.getQuick(1))) {
                            Assert.assertEquals(PLAN_SPLIT_T_ROWS, frameRows(frames.getPageFrameCursor()));
                        }
                    }
                    Assert.assertEquals(counts(0) + " classes=0 programs=0", counts.take());
                }
                // the same readers on five threads, all open at once before any reads
                final CyclicBarrier opened = new CyclicBarrier(contexts.size());
                try (ExecutorService threads = Executors.newFixedThreadPool(contexts.size())) {
                    final ObjList<Future<Void>> results = new ObjList<>();
                    results.add(threads.submit(() -> {
                        try (RecordCursor cursor = plan.getCursor(contexts.getQuick(0))) {
                            opened.await(30, TimeUnit.SECONDS);
                            for (int id = 1; id <= PLAN_SPLIT_T_ROWS; id++) {
                                assertNext(cursor, id);
                            }
                            Assert.assertFalse(cursor.hasNext());
                        }
                        return null;
                    }));
                    for (int i = 1; i < 3; i++) {
                        final SqlExecutionContextImpl context = contexts.getQuick(i);
                        results.add(threads.submit(() -> {
                            try (BatchExecution.Frames frames = batch.openFrames(context)) {
                                opened.await(30, TimeUnit.SECONDS);
                                Assert.assertEquals(PLAN_SPLIT_T_ROWS, frameRows(frames.getPageFrameCursor()));
                            }
                            return null;
                        }));
                    }
                    for (int i = 3; i < 5; i++) {
                        final SqlExecutionContextImpl context = contexts.getQuick(i);
                        results.add(threads.submit(() -> {
                            final StringSink actual = new StringSink();
                            try (RecordCursor cursor = touch.getCursor(context)) {
                                opened.await(30, TimeUnit.SECONDS);
                                CursorPrinter.println(cursor, touch.getMetadata(), actual);
                            }
                            TestUtils.assertEquals(touched, actual);
                            return null;
                        }));
                    }
                    for (int i = 0, n = results.size(); i < n; i++) {
                        results.getQuick(i).get(60, TimeUnit.SECONDS);
                    }
                }
            } finally {
                Misc.freeObjList(contexts);
            }
        });
    }

    @Test
    public void testPlanSplitClosedPlanKeepsOpenExecutions() throws Exception {
        // closing the plan while a cursor and the frames of two other executions are open leaves each valid until it
        // closes: the plan opens no execution any more, and the last close frees what the executions hold
        assertMemoryLeak(() -> {
            createPlanSplitTables(engine, sqlExecutionContext);
            final String sql = "SELECT id, v FROM t";
            try (SqlExecutionContextImpl left = newPlanSplitContext();
                 SqlExecutionContextImpl right = newPlanSplitContext()) {
                final RecordCursorFactory plan = selectFrames(sql, left);
                final BatchRecordCursorFactory batch = (BatchRecordCursorFactory) plan.getBaseFactory();
                try (RecordCursor cursor = plan.getCursor(left);
                     BatchExecution.Frames frames = batch.openFrames(right);
                     BatchExecution.Frames more = batch.openFrames(right)) {
                    assertNext(cursor, 1);
                    Assert.assertEquals(1, registeredExecutions(sql));
                    plan.close();
                    Assert.assertThrows(IllegalStateException.class, () -> plan.getCursor(right));
                    Assert.assertThrows(IllegalStateException.class, () -> batch.openFrames(right));
                    Assert.assertEquals(PLAN_SPLIT_T_ROWS, frameRows(more.getPageFrameCursor()));
                    more.close();
                    Assert.assertEquals(PLAN_SPLIT_T_ROWS, frameRows(frames.getPageFrameCursor()));
                    frames.close();
                    for (int id = 2; id <= PLAN_SPLIT_T_ROWS; id++) {
                        assertNext(cursor, id);
                    }
                    Assert.assertFalse(cursor.hasNext());
                    Assert.assertEquals(1, registeredExecutions(sql));
                }
                Assert.assertEquals(0, registeredExecutions(sql));
                Assert.assertNull(left.getMemoryTracker());
                Assert.assertNull(right.getMemoryTracker());
            }
        });
    }

    @Test
    public void testFailedRewindFailsWhatReadsTheCursor() throws Exception {
        // the execution let go of what it read, so the cursor repeats its error instead of asking it
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x v, (x % 3)::SYMBOL s FROM long_sequence(10))");
            final AtomicBooleanCircuitBreaker breaker = new AtomicBooleanCircuitBreaker(engine);
            try (SqlExecutionContextImpl context = newPlanSplitContext(); RecordCursorFactory plan = engine.select("SELECT v, s FROM t", context.with(breaker))) {
                final RecordCursorFactory physical = plan.getBaseFactory();
                try (RecordCursor cursor = physical.getCursor(context)) {
                    assertNext(cursor, 1);
                    breaker.cancel();
                    final CairoException failure = Assert.assertThrows(CairoException.class, cursor::toTop);
                    Assert.assertTrue(failure.isInterruption());
                    for (ThrowingRunnable read : new ThrowingRunnable[]{cursor::hasNext, cursor::size, () -> cursor.getSymbolTable(1), () -> cursor.newSymbolTable(1)}) {
                        final CairoException repeated = Assert.assertThrows(CairoException.class, read);
                        Assert.assertTrue(repeated.getFlyweightMessage().toString(), repeated.isInterruption());
                    }
                    breaker.reset();
                }
                try (RecordCursor cursor = physical.getCursor(context)) {
                    Assert.assertEquals(10, cursor.size());
                    assertNext(cursor, 1);
                }
            }
        });
    }

    @Test
    public void testPlanSplitFailedOpensReturnTheirExecution() throws Exception {
        // an open of the frames or the cursor of a cached plan whose table changed fails with the out-of-date signal
        // and returns its execution to the plan: repeated failed opens generate no execution, and the plan closes with
        // nothing leaked
        assertMemoryLeak(() -> {
            createPlanSplitTables(engine, sqlExecutionContext);
            final String sql = "SELECT id, v FROM t";
            try (SqlExecutionContextImpl context = newPlanSplitContext();
                 RecordCursorFactory plan = selectFrames(sql, context)) {
                final BatchRecordCursorFactory batch = (BatchRecordCursorFactory) plan.getBaseFactory();
                try (BatchExecution.Frames frames = batch.openFrames(context)) {
                    Assert.assertEquals(PLAN_SPLIT_T_ROWS, frameRows(frames.getPageFrameCursor()));
                }
                execute("ALTER TABLE t ADD COLUMN z INT");
                try (PlanSplitCounts counts = new PlanSplitCounts(engine)) {
                    for (int i = 0; i < 3; i++) {
                        Assert.assertThrows(TableReferenceOutOfDateException.class, () -> batch.openFrames(context));
                        Assert.assertThrows(TableReferenceOutOfDateException.class, () -> plan.getCursor(context));
                    }
                    Assert.assertEquals(counts(0) + " classes=0 programs=0", counts.take());
                }
                Assert.assertEquals(0, registeredExecutions(sql));
                Assert.assertNull(context.getMemoryTracker());
            }
        });
    }

    @Test
    public void testPlanSplitDescribedPlanAuthorizesEachExecution() throws Exception {
        // each execution of a plan built only from descriptors builds the frames of its empty scan, which authorize the
        // read of the table under its own context: a denied execution fails its open while the others serve their
        // rows, and the plan stays reusable
        assertMemoryLeak(() -> {
            createPlanSplitTables(engine, sqlExecutionContext);
            final String sql = "SELECT * FROM t WHERE 1 = 2 LIMIT 3";
            final String expected = "id\tk\tv\tts\n";
            final AllowAllSecurityContext denying = new AllowAllSecurityContext() {
                @Override
                public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
                    authorizeSelectOnAnyColumn(tableToken);
                }

                @Override
                public void authorizeSelectOnAnyColumn(TableToken tableToken) {
                    throw CairoException.nonCritical().put("permission denied");
                }
            };
            try (SqlExecutionContextImpl allowed = newPlanSplitContext();
                 SqlExecutionContextImpl other = newPlanSplitContext();
                 SqlExecutionContextImpl denied = newPlanSplitContext();
                 InstantiationCounts counts = new InstantiationCounts(engine);
                 RecordCursorFactory plan = select(sql, allowed)) {
                denied.with(denying);
                denied.setQueryEngine(QueryEngine.BATCH);
                Assert.assertEquals(instantiations(1, 3), counts.take());
                try (RecordCursor first = plan.getCursor(allowed)) {
                    for (int i = 0; i < 2; i++) {
                        TestUtils.assertContains(Assert.assertThrows(CairoException.class, () -> plan.getCursor(denied)).getFlyweightMessage(),
                                "permission denied");
                        try (RecordCursor second = plan.getCursor(other)) {
                            assertPlanSplitCursor(plan, second, expected);
                        }
                    }
                    assertPlanSplitCursor(plan, first, expected);
                }
                // the denied open instantiated the spare, which the allowed opens took back
                Assert.assertEquals(instantiations(0, 3), counts.take());
                Assert.assertEquals(0, registeredExecutions(sql));
            }
        });
    }

    @Test
    public void testPlanSplitDescribedPlanInstantiatesEachExecution() throws Exception {
        // a plan whose descriptors all build their objects for every execution, a LIMIT over a scan the plan proves
        // empty, or over a scan that extracts its runtime intervals again for each execution, builds each execution
        // after its first from its descriptors: none generates the plan again, each builds the function of its own
        // LIMIT bound, each returns empty rows, and each function closes once; the plan's own execution and its
        // spare instantiate nothing when they serve again
        // enables the test_close_counter() instrumentation
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        runPlanSplit(4, (engine, compiler, context) -> {
            // the same LIMIT over a scan whose runtime intervals keep no template under the test hook, which extracts
            // them again for each execution, see BatchTestHooks#setIntervalTemplatesDeclined
            createDescribedTables(engine, context);
            final String extracting = "SELECT k, id FROM ti WHERE ts < dateadd('y', 1, now()) AND id < 0 LIMIT length(test_close_counter('abc'))";
            final String described = "SELECT * FROM t WHERE 1 = 2 LIMIT length(test_close_counter('abc'))";
            final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, 4, 3);
            try {
                final IntList built = new IntList();
                for (String sql : new String[]{extracting, described}) {
                    final boolean isDescribed = sql == described;
                    final String expected = isDescribed ? "id\tk\tv\tts\n" : "k\tid\n";
                    TestCloseCounterFunctionFactory.reset();
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    engine.getBatchTestHooks().setIntervalTemplatesDeclined(!isDescribed);
                    try (InstantiationCounts counts = new InstantiationCounts(engine);
                         RecordCursorFactory plan = compiler.compile(sql, context).getRecordCursorFactory()) {
                        final String compiled = counts.take();
                        if (isDescribed) {
                            // the first execution instantiates the plan, its source and its LIMIT in the compiling session
                            Assert.assertEquals(instantiations(1, 3), compiled);
                        }
                        built.add(TestCloseCounterFunctionFactory.created());
                        for (int round = 0; round < 3; round++) {
                            final int created = TestCloseCounterFunctionFactory.created();
                            assertPlanSplitRowsConcurrently(plan, contexts, expected);
                            // three at once take the plan's execution and build two on round 0; the pool keeps all three
                            final int executions = round == 0 ? 2 : 0;
                            final String executed = counts.take();
                            if (isDescribed) {
                                Assert.assertEquals("round " + round, instantiations(0, 3 * executions), executed);
                            } else {
                                TestUtils.assertContains("round " + round, executed, "generations=0 ");
                            }
                            built.add(TestCloseCounterFunctionFactory.created() - created);
                        }
                    } finally {
                        engine.getBatchTestHooks().setIntervalTemplatesDeclined(false);
                        context.setQueryEngine(previousEngine);
                    }
                    Assert.assertEquals(sql, TestCloseCounterFunctionFactory.created(), TestCloseCounterFunctionFactory.closeCalls());
                    Assert.assertEquals(sql, 0, TestCloseCounterFunctionFactory.multiClosed());
                }
                // both plans build the same functions of their LIMIT, at compilation and at each execution
                for (int i = 0; i < 4; i++) {
                    Assert.assertEquals("step " + i, built.getQuick(i), built.getQuick(i + 4));
                }
                Assert.assertEquals(2, built.getQuick(1));
            } finally {
                Misc.freeObjList(contexts);
                engine.execute("DROP TABLE ti", context);
                engine.execute("DROP TABLE tp", context);
            }
        });
    }

    @Test
    public void testPlanSplitFailedInstantiationLeavesThePlanReusable() throws Exception {
        // a failure at each descriptor that the first execution instantiates, in the session that compiles the plan,
        // fails the compilation and leaks nothing; a failure at each descriptor a later execution instantiates, or a
        // later generation of a plan that is not reusable instantiates, fails that open only, and the plan serves the
        // next one; both a plan built only from descriptors and plans of one-shot operators, and plans that read
        // sub-queries, in a filter, a projection, the keys of an index read, a symbol IN and a runtime interval,
        // intervals that now() bounds, table functions and an UPDATE's scan of its rows
        assertMemoryLeak(() -> {
            createPlanSplitTables(engine, sqlExecutionContext);
            createDescribedTables(engine, sqlExecutionContext);
            final String[] queries = {
                    "SELECT * FROM t WHERE 1 = 2 LIMIT 3",
                    "SELECT id, v FROM t WHERE v > 90 LIMIT -3",
                    "SELECT k, count() c FROM t WHERE id > 10 GROUP BY k ORDER BY k LIMIT 2",
                    "SELECT t.id, u.w FROM t JOIN u ON k LIMIT 4",
                    "SELECT * FROM (SELECT k, count() c FROM t WHERE id > 10 GROUP BY k UNION SELECT k, count() c FROM u GROUP BY k) ORDER BY k, c",
                    "SELECT id, v FROM t WHERE v - 93 > (SELECT id % 7 FROM t WHERE id = 10)",
                    "SELECT id, v < (SELECT v FROM t WHERE id = 20) l FROM t WHERE id < 30",
                    "SELECT id, k FROM ti WHERE k IN (SELECT k FROM ti WHERE id = 3) AND id < 60",
                    "SELECT id FROM t WHERE k IN (SELECT k FROM t WHERE id = 3) AND id < 40",
                    "SELECT id, v FROM t WHERE ts < (SELECT ts FROM t WHERE id = 12)",
                    "SELECT id, v FROM t WHERE ts < dateadd('y', 100, now()) AND id < 9",
                    "SELECT * FROM generate_series(1, 9, 2)",
                    "SELECT x, x * 2 y FROM long_sequence(9) WHERE x % 3 = 0"
            };
            final String[] expectedRows = new String[queries.length];
            expectedRows[0] = "id\tk\tv\tts\n";
            expectedRows[1] = "id\tv\n19997\t97.0\n19998\t98.0\n19999\t99.0\n";
            expectedRows[2] = "k\tc\nk0\t3998\nk1\t3998\n";
            expectedRows[3] = "id\tw\n1\t10\n2\t20\n3\t30\n4\t40\n";
            expectedRows[4] = "k\tc\nk0\t3998\nk1\t1\nk1\t3998\nk2\t1\nk2\t3998\nk3\t1\nk3\t3998\nk4\t1\nk4\t3998\n";
            final StringSink q5 = new StringSink();
            q5.put("id\tv\n");
            for (int id = 1; id <= PLAN_SPLIT_T_ROWS; id++) {
                if (id % 100 > 96) {
                    q5.put(id).put('\t').put((double) (id % 100)).put('\n');
                }
            }
            expectedRows[5] = q5.toString();
            final StringSink q6 = new StringSink();
            q6.put("id\tl\n");
            for (int id = 1; id < 30; id++) {
                q6.put(id).put('\t').put(id < 20).put('\n');
            }
            expectedRows[6] = q6.toString();
            final StringSink q7 = new StringSink();
            q7.put("id\tk\n");
            for (int id = 3; id < 60; id += 5) {
                q7.put(id).put("\tk3\n");
            }
            expectedRows[7] = q7.toString();
            final StringSink q8 = new StringSink();
            q8.put("id\n");
            for (int id = 3; id < 40; id += 5) {
                q8.put(id).put('\n');
            }
            expectedRows[8] = q8.toString();
            final StringSink q9 = new StringSink();
            q9.put("id\tv\n");
            for (int id = 1; id < 12; id++) {
                q9.put(id).put('\t').put((double) id).put('\n');
            }
            expectedRows[9] = q9.toString();
            final StringSink q10 = new StringSink();
            q10.put("id\tv\n");
            for (int id = 1; id < 9; id++) {
                q10.put(id).put('\t').put((double) id).put('\n');
            }
            expectedRows[10] = q10.toString();
            expectedRows[11] = "generate_series\n1\n3\n5\n7\n9\n";
            expectedRows[12] = "x\ty\n3\t6\n6\t12\n9\t18\n";
            for (int q = 0; q < queries.length; q++) {
                final String sql = queries[q];
                final String expected = expectedRows[q];
                try (SqlExecutionContextImpl left = newPlanSplitContext(); SqlExecutionContextImpl right = newPlanSplitContext();
                     InstantiationCounts counts = new InstantiationCounts(engine)) {
                    int failures = 0;
                    for (int failAt = 1; ; failAt++) {
                        counts.failAt(failAt);
                        try (RecordCursorFactory plan = select(sql, left)) {
                            counts.failAt(0);
                            assertPlanSplitRows(plan, left, expected);
                            break;
                        } catch (CairoException e) {
                            TestUtils.assertContains(sql, e.getFlyweightMessage(), "injected instantiation failure");
                            failures++;
                        }
                    }
                    Assert.assertTrue(sql, failures > 0);
                    try (RecordCursorFactory plan = select(sql, left)) {
                        try (RecordCursor first = plan.getCursor(left)) {
                            for (int failAt = 1; ; failAt++) {
                                counts.take();
                                counts.failAt(failAt);
                                try (RecordCursor second = plan.getCursor(right)) {
                                    counts.failAt(0);
                                    assertPlanSplitCursor(plan, second, expected);
                                    break;
                                } catch (CairoException e) {
                                    TestUtils.assertContains(sql, e.getFlyweightMessage(), "injected instantiation failure");
                                }
                            }
                            assertPlanSplitCursor(plan, first, expected);
                        }
                        assertPlanSplitRows(plan, right, expected);
                    }
                    Assert.assertNull(left.getMemoryTracker());
                    Assert.assertNull(right.getMemoryTracker());
                }
            }
        });
    }

    @Test
    public void testPlanSplitInstantiationIsInert() throws Exception {
        // a later execution of a plan built only from descriptors instantiates without reading its LIMIT bound or
        // registering a wait: an open that fails at its first step, the read of its table, has read no bound and met no
        // wait; that execution, back in the plan's pool, then opens under the pending-injection harness, which pauses
        // every step of the open and every position of the instantiated pipeline, and resumes to exact rows; both
        // over a scan the plan proves empty, and over a filtered scan in a described driver segment
        assertMemoryLeak(() -> {
            createPlanSplitTables(engine, sqlExecutionContext);
            // the descriptors each later execution instantiates: the pipeline, its source and its LIMIT, and the
            // segment's input, scan and filter
            assertInstantiationIsInert("SELECT * FROM t WHERE 1 = 2 LIMIT $1", 3, "id\tk\tv\tts\n");
            assertInstantiationIsInert("SELECT * FROM t WHERE v > 90 LIMIT $1", 6, """
                    id\tk\tv\tts
                    91\tk1\t91.0\t1970-01-01T00:01:31.000000Z
                    92\tk2\t92.0\t1970-01-01T00:01:32.000000Z
                    93\tk3\t93.0\t1970-01-01T00:01:33.000000Z
                    """);
            // the scan, whose runtime interval reads the bound: the pipeline, the segment, its input and the scan
            assertInstantiationIsInert("SELECT * FROM t WHERE ts < ($1 * 1_000_000)::TIMESTAMP", 4, """
                    id\tk\tv\tts
                    1\tk1\t1.0\t1970-01-01T00:00:01.000000Z
                    2\tk2\t2.0\t1970-01-01T00:00:02.000000Z
                    """);
            // the pipeline, the segment, its input and scan, the filter that reads the sub-query, which then instantiates
            // the pipeline, the segment, the input, the scan, the filter and the projection of the sub-query, and the LIMIT
            assertInstantiationIsInert("SELECT * FROM t WHERE v > (SELECT v FROM t WHERE id = 7) AND id < 50 LIMIT $1", 12, true, """
                    id\tk\tv\tts
                    8\tk3\t8.0\t1970-01-01T00:00:08.000000Z
                    9\tk4\t9.0\t1970-01-01T00:00:09.000000Z
                    10\tk0\t10.0\t1970-01-01T00:00:10.000000Z
                    """);
            // the keys of an index read: the scan instantiates the sub-query's descriptors before the filter of its
            // segment and the LIMIT
            createDescribedTables(engine, sqlExecutionContext);
            final String k3First3 = """
                    id\tk\tv\tts
                    3\tk3\t3.0\t1970-01-01T00:00:03.000000Z
                    8\tk3\t8.0\t1970-01-01T00:00:08.000000Z
                    13\tk3\t13.0\t1970-01-01T00:00:13.000000Z
                    """;
            // ti has 20,000 rows (> MAX_INDEXED_SYMBOL_SET_ROWS), so k IN lowers to Hash Semi Join (15 descriptors)
            assertInstantiationIsInert("SELECT * FROM ti WHERE k IN (SELECT k FROM ti WHERE id = 3) AND id < 60 LIMIT $1", 15, true, k3First3);
            // small indexed table keeps the index-read symbol-set subquery path (12 descriptors)
            execute("""
                    CREATE TABLE tsm AS (
                        SELECT x id, ('k' || (x % 5))::SYMBOL k, (x % 100)::DOUBLE v, (x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(100)
                    ), INDEX(k) TIMESTAMP(ts) PARTITION BY HOUR""");
            assertInstantiationIsInert("SELECT * FROM tsm WHERE k IN (SELECT k FROM tsm WHERE id = 3) AND id < 60 LIMIT $1", 12, true, k3First3);
        });
    }

    @Test
    public void testPlanSplitScanWithoutIntervalTemplateInstantiatesEachExecution() throws Exception {
        // a plan whose scan extracts its runtime intervals again for each execution, as a scan whose runtime intervals
        // keep no template does under the test hook, see BatchTestHooks#setIntervalTemplatesDeclined, instantiates each
        // execution its pool builds from the plan's descriptors, with no generation, as it does without the hook, and
        // each returns exact rows: under a LIMIT, under a filter and a projection with an offset LIMIT, under a
        // negative LIMIT, the read of an index in key order under a filter, the
        // master of a lookup, which the join reads directly, and the distinct keys of a posting index
        final String[] queries = {
                "SELECT id, v FROM ti WHERE ts < dateadd('y', 1, now()) AND v > 90 LIMIT 3",
                "SELECT id + 1 x FROM ti WHERE ts < dateadd('y', 1, now()) AND v > 90 LIMIT 2, 5",
                "SELECT id FROM ti WHERE ts < dateadd('y', 1, now()) LIMIT -2",
                "SELECT * FROM (SELECT id, v FROM ti WHERE k IN ('k1', 'k3') AND ts < dateadd('y', 1, now()) ORDER BY k) WHERE v > 97.5",
                "SELECT t.id, q.p FROM t ASOF JOIN q ON k WHERE t.ts < dateadd('y', 1, now()) AND t.id % 1_000 < 5",
                "SELECT DISTINCT k FROM tk WHERE ts < dateadd('y', 1, now())"
        };
        for (int workers : new int[]{1, 4}) {
            final int drivers = workers;
            runPlanSplit(workers, (engine, compiler, context) -> {
                createDescribedTables(engine, context);
                createJoinTables(engine, context);
                createIndexSourceTable(engine, context);
                final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, drivers, 3);
                engine.getBatchTestHooks().setIntervalTemplatesDeclined(true);
                try {
                    for (int q = 0; q < queries.length; q++) {
                        final String sql = queries[q];
                        final String expected = printSerialBatchRows(engine, compiler, context, sql);
                        if (q == 0) {
                            TestUtils.assertEquals("id\tv\n91\t91.0\n92\t92.0\n93\t93.0\n", expected);
                        } else if (q == 2) {
                            TestUtils.assertEquals("id\n19999\n20000\n", expected);
                        } else if (q == 5) {
                            TestUtils.assertEquals("k\nk0\nk1\nk2\nk3\nk4\n", sortedRows(expected));
                        }
                        final QueryEngine previousEngine = context.getQueryEngine();
                        context.setQueryEngine(QueryEngine.BATCH);
                        try (InstantiationCounts counts = new InstantiationCounts(engine);
                             RecordCursorFactory plan = compiler.compile(sql, context).getRecordCursorFactory()) {
                            TestUtils.assertContains(sql, counts.take(), "generations=1 ");
                            for (int round = 0; round < 3; round++) {
                                assertPlanSplitRowsConcurrently(plan, contexts, expected);
                                // three at once take the plan's execution and the spare, and instantiate the others
                                TestUtils.assertContains(sql + ", round " + round, counts.take(), "generations=0 ");
                            }
                        } finally {
                            context.setQueryEngine(previousEngine);
                        }
                    }
                } finally {
                    engine.getBatchTestHooks().setIntervalTemplatesDeclined(false);
                    Misc.freeObjList(contexts);
                    engine.execute("DROP TABLE ti", context);
                    engine.execute("DROP TABLE tp", context);
                    engine.execute("DROP TABLE tk", context);
                    dropJoinTables(engine, context);
                }
            });
        }
    }

    @Test
    public void testPlanSplitOutputSchemaFrozenAfterDetach() throws Exception {
        // the schemas of a plan the compilation detaches are shared by every execution of the plan: a wide one builds its
        // lookup indexes as it detaches, so readers on several threads find every column, and every change fails
        final PlanNodePools pools = new PlanNodePools(configuration);
        final ProjectPlan project = pools.projects.next();
        final OutputSchema output = project.getOutput();
        final OutputSchema nested = new OutputSchema().add(1, "a", ColumnType.LONG, true);
        for (int i = 0; i < 70; i++) {
            output.add(100 + i, "c" + i, ColumnType.LONG, i == 0 ? nested : null, true);
        }
        pools.detachPlan();
        final int threads = 4;
        final CyclicBarrier start = new CyclicBarrier(threads);
        try (ExecutorService executor = Executors.newFixedThreadPool(threads)) {
            final ObjList<Future<Void>> lookups = new ObjList<>(threads);
            for (int t = 0; t < threads; t++) {
                lookups.add(executor.submit(() -> {
                    start.await(30, TimeUnit.SECONDS);
                    for (int round = 0; round < 100; round++) {
                        for (int i = 0; i < 70; i++) {
                            Assert.assertEquals(i, output.getColumnIndexById(100 + i));
                            Assert.assertEquals(i, output.getColumnIndexQuiet("C" + i));
                        }
                        Assert.assertEquals(-1, output.getColumnIndexById(99));
                    }
                    return null;
                }));
            }
            for (int t = 0; t < threads; t++) {
                lookups.getQuick(t).get(60, TimeUnit.SECONDS);
            }
        }
        final IntList kept = new IntList();
        kept.add(1);
        final ObjList<Runnable> changes = new ObjList<>();
        changes.add(() -> output.add(1, "x", ColumnType.INT, true));
        changes.add(output::clear);
        changes.add(() -> output.copyFrom(nested));
        changes.add(() -> output.protectName(0));
        changes.add(() -> output.remove(0));
        changes.add(() -> output.retain(kept));
        changes.add(() -> output.setColumnId(0, 7));
        changes.add(() -> output.setColumnName(0, "y", null));
        changes.add(() -> output.setColumnType(0, ColumnType.INT));
        changes.add(() -> output.setSymbolTableStatic(0, true));
        changes.add(() -> output.setTimestampColumnId(100));
        changes.add(() -> output.setTimestampIndex(0));
        changes.add(() -> output.getMetadata(0).add(2, "b", ColumnType.INT, true));
        for (int i = 0, n = changes.size(); i < n; i++) {
            TestUtils.assertContains("change " + i, Assert.assertThrows(IllegalStateException.class, changes.getQuick(i)::run).getMessage(),
                    "output schema of a detached plan is frozen");
        }
        Assert.assertEquals(70, output.getColumnCount());
        Assert.assertEquals("c0", output.getColumnName(0).toString());
        // the next plan of the pools is a new one, which binding changes
        pools.projects.next().getOutput().add(1, "x", ColumnType.INT, true);
    }

    @Test
    public void testPlanSplitScanAuthorizesColumnsOfADetachedPlan() throws Exception {
        // a scan of a detached plan orders the columns it authorizes as the plan detaches, the referenced ones by their
        // first reference and the others in table order, and readers on several threads read that order, which no
        // read changes
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (x LONG)");
            final PlanNodePools pools = new PlanNodePools(configuration);
            final ScanPlan scan = pools.scans.next().of(engine.verifyTableName("a"), 0, 0);
            final IntIntHashMap positions = new IntIntHashMap();
            for (int i = 0; i < 40; i++) {
                scan.getOutput().add(100 + i, "c" + i, ColumnType.LONG, true);
                scan.getSourceColumnIndexes().add(39 - i);
                if (i % 2 == 0) {
                    positions.put(100 + i, 1_000 - i);
                }
            }
            scan.markReferencedColumns(positions);
            // the referenced columns c38, c36, ..., c0 read table columns 1, 3, ..., 39, the others c39, c37, ..., c1
            // table columns 0, 2, ..., 38
            final IntList indexes = new IntList();
            final ObjList<CharSequence> names = new ObjList<>();
            for (int i = 38; i >= 0; i -= 2) {
                indexes.add(39 - i);
                names.add("c" + i);
            }
            for (int i = 39; i >= 1; i -= 2) {
                indexes.add(39 - i);
                names.add("c" + i);
            }
            // a scan that binding still plans orders them as it is read
            final ObjList<CharSequence> planned = new ObjList<>();
            scan.collectAuthorizedColumnNames(planned);
            Assert.assertEquals(names.toString(), planned.toString());
            TestUtils.assertEquals(indexes, scan.getAuthorizedColumnIndexes());
            pools.detachPlan();
            final int threads = 4;
            final CyclicBarrier start = new CyclicBarrier(threads);
            try (ExecutorService executor = Executors.newFixedThreadPool(threads)) {
                final ObjList<Future<Void>> reads = new ObjList<>(threads);
                for (int t = 0; t < threads; t++) {
                    reads.add(executor.submit(() -> {
                        final ObjList<CharSequence> sink = new ObjList<>();
                        start.await(30, TimeUnit.SECONDS);
                        for (int round = 0; round < 1_000; round++) {
                            TestUtils.assertEquals(indexes, scan.getAuthorizedColumnIndexes());
                            sink.clear();
                            scan.collectAuthorizedColumnNames(sink);
                            Assert.assertEquals(names.toString(), sink.toString());
                        }
                        return null;
                    }));
                }
                for (int t = 0; t < threads; t++) {
                    reads.getQuick(t).get(60, TimeUnit.SECONDS);
                }
            }
        });
    }

    @Test
    public void testPlanSplitStandaloneSchemaFreezes() throws Exception {
        // a schema that no detached plan holds, such as the input of the casts a description builds, freezes as a
        // detached plan's schema does: a wide one builds its lookup indexes, readers on several threads find every
        // column, and every change fails
        final OutputSchema schema = new OutputSchema();
        for (int i = 0; i < 70; i++) {
            schema.add(i, "c" + i, ColumnType.LONG, true);
        }
        schema.freeze();
        TestUtils.assertContains(Assert.assertThrows(IllegalStateException.class, () -> schema.add(70, "x", ColumnType.INT, true)).getMessage(),
                "output schema of a detached plan is frozen");
        final int threads = 4;
        final CyclicBarrier start = new CyclicBarrier(threads);
        try (ExecutorService executor = Executors.newFixedThreadPool(threads)) {
            final ObjList<Future<Void>> lookups = new ObjList<>(threads);
            for (int t = 0; t < threads; t++) {
                lookups.add(executor.submit(() -> {
                    start.await(30, TimeUnit.SECONDS);
                    for (int round = 0; round < 100; round++) {
                        for (int i = 0; i < 70; i++) {
                            Assert.assertEquals(i, schema.getColumnIndexById(i));
                        }
                        Assert.assertEquals(-1, schema.getColumnIndexById(70));
                    }
                    return null;
                }));
            }
            for (int t = 0; t < threads; t++) {
                lookups.getQuick(t).get(60, TimeUnit.SECONDS);
            }
        }
        Assert.assertEquals(70, schema.getColumnCount());
    }

    @Test
    public void testPlanSplitScopeSharesObjectsByHandle() throws Exception {
        // descriptors share the objects of one execution by handle, which compares by identity: each scope holds its
        // own object under a handle, a handle no descriptor filled names nothing, and a handle names one object
        final Handle<String> segment = new Handle<>("driver segment");
        final Handle<String> other = new Handle<>("driver segment");
        final ExecutionScope first = new ExecutionScope(4, null, null, null, sqlExecutionContext, new ObjList<>(), new ObjList<>());
        final ExecutionScope second = new ExecutionScope(1, null, null, null, sqlExecutionContext, new ObjList<>(), new ObjList<>());
        first.put(segment, "first");
        second.put(segment, "second");
        Assert.assertEquals("first", first.get(segment));
        Assert.assertEquals("second", second.get(segment));
        TestUtils.assertContains(Assert.assertThrows(IllegalStateException.class, () -> first.get(other)).getMessage(),
                "execution has no driver segment yet");
        TestUtils.assertContains(Assert.assertThrows(IllegalStateException.class, () -> first.put(segment, "again")).getMessage(),
                "execution already has its driver segment");
        Assert.assertEquals("first", first.get(segment));
        Assert.assertThrows(NullPointerException.class, () -> first.put(other, null));
        first.put(other, "other");
        Assert.assertEquals("other", first.get(other));
        Assert.assertEquals("first", first.get(segment));
        Assert.assertEquals(4, first.getDriverCount());
        Assert.assertEquals(1, second.getDriverCount());
        Assert.assertSame(sqlExecutionContext, first.getExecutionContext());
        Assert.assertEquals("driver segment", segment.toString());
    }

    @Test
    public void testPlanSplitDescribedResultReadsOnlyDemandedValuesInEachExecution() throws Exception {
        // the lazy projections of a described plan compute a volatile value when a stage, or the result, first reads it:
        // each execution, with a random generator of its own seeded alike, computes the values of the rows its filter
        // and its LIMIT read, from its own projection, and nothing of the rows past them
        assertMemoryLeak(() -> {
            execute("CREATE TABLE random_input AS (SELECT x FROM long_sequence(4_103))");
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext());
                 InstantiationCounts counts = new InstantiationCounts(engine)) {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory plan = select("SELECT x, a FROM (SELECT x, rnd_long() a FROM random_input) WHERE a > 0 LIMIT 7", context)) {
                    counts.take();
                    for (int execution = 0; execution < 3; execution++) {
                        final Rnd expected = new Rnd(42, 7);
                        final Rnd actual = new Rnd(42, 7);
                        context.setRandom(actual);
                        // the second open, while the first is open, instantiates an execution of its own
                        try (RecordCursor held = execution == 1 ? plan.getCursor(context) : null) {
                            context.setRandom(actual);
                            try (RecordCursor cursor = plan.getCursor(context)) {
                                int rows = 0;
                                for (long x = 1; rows < 7; x++) {
                                    final long value = expected.nextLong();
                                    if (value > 0) {
                                        Assert.assertTrue(cursor.hasNext());
                                        Assert.assertEquals(x, cursor.getRecord().getLong(0));
                                        Assert.assertEquals(value, cursor.getRecord().getLong(1));
                                        rows++;
                                    }
                                }
                                Assert.assertFalse(cursor.hasNext());
                                Assert.assertEquals(expected.nextLong(), actual.nextLong());
                            }
                            Assert.assertNotEquals(execution == 1, held == null);
                        }
                    }
                    TestUtils.assertContains(counts.take(), "generations=0 ");
                }
            }
        });
    }

    @Test
    public void testPlanSplitSymbolBindingsFollowEachExecution() throws Exception {
        // the filter of each execution reads its own bindings: the symbol key of a named and of an indexed parameter,
        // which each execution's context binds to another value, over the plan's one program
        runPlanSplit(4, (engine, compiler, context) -> {
            final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, 4, 3);
            try {
                for (String sql : new String[]{"SELECT id, v FROM t WHERE k = :key AND v > 95", "SELECT id, v FROM t WHERE k = $1 AND v > 95"}) {
                    final boolean isNamed = sql.contains(":key");
                    final String[] keys = {"k1", "k3", "missing"};
                    final ObjList<String> expected = new ObjList<>();
                    for (int i = 0; i < keys.length; i++) {
                        bind(context, isNamed, keys[i]);
                        bind(contexts.getQuick(i), isNamed, keys[i]);
                        final StringSink rows = new StringSink();
                        rows.put("id\tv\n");
                        for (int id = 1; id <= PLAN_SPLIT_T_ROWS; id++) {
                            if (("k" + (id % 5)).equals(keys[i]) && id % 100 > 95) {
                                rows.put(id).put('\t').put((double) (id % 100)).put('\n');
                            }
                        }
                        expected.add(rows.toString());
                    }
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (PlanSplitCounts counts = new PlanSplitCounts(engine);
                         RecordCursorFactory plan = compiler.compile(sql, context).getRecordCursorFactory()) {
                        counts.take();
                        for (int round = 0; round < 2; round++) {
                            assertPlanSplitRowsConcurrently(plan, contexts, expected);
                        }
                        TestUtils.assertContains(sql, counts.take(), counts(0) + " classes=0 programs=0");
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                }
            } finally {
                Misc.freeObjList(contexts);
            }
        });
    }

    @Test
    public void testPlanSplitDescribedShapes() throws Exception {
        // a plan made of converted families instantiates each execution after its first from its descriptors, which
        // generates nothing, compiles nothing and builds no program, and each execution returns exact rows, with
        // its own parameter values, after toTop, new data and compiler reuse, at one driver and at four; a plan whose
        // table changed its structure fails each open with the out-of-date error, on which the caller compiles again
        assertDescribedShapes(PLAN_SPLIT_DESCRIBED_SHAPES);
    }

    @Test
    public void testPlanSplitSubqueries() throws Exception {
        // a plan whose expressions read sub-queries of converted families instantiates each execution after its first,
        // and each of its sub-queries from the plan of the sub-query, which generates nothing, compiles nothing and
        // builds no program, and each execution returns exact rows with its own parameter values, after toTop,
        // new data and compiler reuse; a table the sub-query reads that changed its structure fails each open with the
        // out-of-date error
        assertDescribedShapes(PLAN_SPLIT_SUBQUERY_SHAPES);
    }

    @Test
    public void testPlanSplitRuntimeIntervals() throws Exception {
        // a scan whose intervals runtime values bound builds them for each execution after the first from the template
        // the plan's description extracted, without extracting them again: nothing generates, compiles or selects an
        // overload, and each execution evaluates its own bounds as it opens, which returns exact rows
        assertDescribedShapes(PLAN_SPLIT_INTERVAL_SHAPES);
    }

    @Test
    public void testPlanSplitWaitsSuspendAfterInstantiation() throws Exception {
        // an execution instantiated from the plan's descriptors, while the plan's own execution is open, suspends at the
        // waits of its open and resumes once the wait fires, as its first execution does: a step that waits reads a
        // sub-query before or after its wait, a sub-query whose own read waits, intervals whose bounds wait and read a
        // sub-query, and a table function whose argument waits; each instantiated execution generates nothing and
        // returns exact rows. The test counts the waits of the open, to which an asynchronous read would add its own
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v, (x % 3)::INT k FROM long_sequence(50)) TIMESTAMP(ts) PARTITION BY DAY");
            final String waits = "CASE WHEN wait_wal_table('waiting') THEN ";
            final String[] queries = {
                    "SELECT v FROM w WHERE v IN (" + waits + "1 ELSE 2 END, 3) AND v <= (SELECT v FROM w WHERE v = 40)",
                    "SELECT v FROM w WHERE v <= (SELECT v FROM w WHERE v = 40) AND v IN (" + waits + "1 ELSE 2 END, 3)",
                    // a DECIMAL sub-query reads as a value of its type, before and after the wait
                    "SELECT v FROM w WHERE v IN (" + waits + "1 ELSE 2 END, 3) AND v::DECIMAL(10,0) <= (SELECT v::DECIMAL(10,0) FROM w WHERE v = 40)",
                    "SELECT v FROM w WHERE v::DECIMAL(10,0) <= (SELECT v::DECIMAL(10,0) FROM w WHERE v = 40) AND v IN (" + waits + "1 ELSE 2 END, 3)",
                    "SELECT v, v IN (" + waits + "1 ELSE 2 END) m, v < (SELECT v FROM w WHERE v = 30) l FROM w",
                    "SELECT v FROM w WHERE v < (SELECT v FROM w WHERE v = " + waits + "9 END)",
                    "SELECT v FROM w WHERE ts > " + waits + "10::TIMESTAMP END AND ts < (SELECT ts FROM w WHERE v = 40)",
                    "SELECT x FROM long_sequence(" + waits + "3 END)"
            };
            final StringSink q4 = new StringSink();
            q4.put("v\tm\tl\n");
            for (int v = 1; v <= 50; v++) {
                q4.put(v).put('\t').put(v == 1).put('\t').put(v < 30).put('\n');
            }
            final StringSink q5 = new StringSink();
            q5.put("v\n");
            for (int v = 1; v < 9; v++) {
                q5.put(v).put('\n');
            }
            final StringSink q6 = new StringSink();
            q6.put("v\n");
            for (int v = 11; v < 40; v++) {
                q6.put(v).put('\n');
            }
            final String[] expectedRows = {
                    "v\n1\n3\n",
                    "v\n1\n3\n",
                    "v\n1\n3\n",
                    "v\n1\n3\n",
                    q4.toString(),
                    q5.toString(),
                    q6.toString(),
                    "x\n1\n2\n3\n"
            };
            for (int q = 0; q < queries.length; q++) {
                final String sql = queries[q];
                final String expected = expectedRows[q];
                execute("INSERT INTO waiting VALUES (1)");
                drainWalQueue();
                try (SqlExecutionContextImpl owner = newPlanSplitContext();
                     SqlExecutionContextImpl reader = newPlanSplitContext();
                     InstantiationCounts counts = new InstantiationCounts(engine);
                     RecordCursorFactory plan = select(sql, owner);
                     RecordCursor first = plan.getCursor(owner)) {
                    counts.take();
                    execute("INSERT INTO waiting VALUES (1)");
                    final StringSink actual = new StringSink();
                    Assert.assertEquals(sql, 1, suspendedRows(plan, reader, actual));
                    TestUtils.assertEquals(sql, expected, actual);
                    TestUtils.assertContains(sql, counts.take(), "generations=0 ");
                    assertPlanSplitCursor(plan, first, expected);
                }
            }
        });
    }

    @Test
    public void testPlanSplitNowBoundsEachExecution() throws Exception {
        // the intervals that now() bounds evaluate as each execution opens, from the time its statement started, which
        // each context fixes: three executions at once, two of them instantiated from the template of the intervals,
        // read the rows of their own time, again after toTop
        runPlanSplit(1, (engine, compiler, context) -> {
            final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, 1, 3);
            try (PlanSplitCounts counts = new PlanSplitCounts(engine)) {
                // now(), and the date variable of interval text, which a function of the intervals evaluates
                final String[] queries = {
                        "SELECT id, v FROM t WHERE ts BETWEEN dateadd('s', -3, now()) AND now() AND v > 1",
                        "SELECT id, v FROM t WHERE ts IN '$today' AND id < 30"
                };
                for (int q = 0; q < queries.length; q++) {
                    final String sql = queries[q];
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    final RecordCursorFactory plan;
                    try {
                        plan = compiler.compile(sql, context).getRecordCursorFactory();
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                    try (plan) {
                        for (long round = 0; round < 3; round++) {
                            final ObjList<String> expected = new ObjList<>();
                            for (int i = 0; i < contexts.size(); i++) {
                                // the executions read rows on alternating days, and their own seconds of each day
                                final long day = (i + round) % 2 * 86_400_000_000L;
                                final long sec = 10 + 7L * i + 100L * round;
                                contexts.getQuick(i).setNowAndFixClock(day + sec * 1_000_000, ColumnType.TIMESTAMP);
                                final StringSink rows = new StringSink();
                                rows.put("id\tv\n");
                                if (day == 0) {
                                    if (q == 0) {
                                        for (long id = Math.max(1, sec - 3); id <= Math.min(PLAN_SPLIT_T_ROWS, sec); id++) {
                                            if (id % 100 > 1) {
                                                rows.put(id).put('\t').put((double) (id % 100)).put('\n');
                                            }
                                        }
                                    } else {
                                        for (long id = 1; id < 30; id++) {
                                            rows.put(id).put('\t').put((double) (id % 100)).put('\n');
                                        }
                                    }
                                }
                                expected.add(rows.toString());
                            }
                            counts.take();
                            assertPlanSplitRowsConcurrently(plan, contexts, expected);
                            Assert.assertEquals(sql + ", round " + round, counts(0) + " classes=0 programs=0", counts.take());
                        }
                    }
                }
            } finally {
                Misc.freeObjList(contexts);
            }
        });
    }

    @Test
    public void testPlanSplitBindBoundsEachExecutionOfOnePlan() throws Exception {
        // bind variables bound the runtime intervals of one compiled plan: four executions open at once, each with
        // values of its own, three of them instantiating the plan's nodes at the same time, and in later rounds with
        // the values rotated, so the executions the pool keeps read other values; no execution generates the plan
        // again, and each reads the ids its own range selects. Under the test hook the bounds keep no template and each
        // later execution extracts its intervals again, see BatchTestHooks#setIntervalTemplatesDeclined, which no
        // more generates the plan either
        // the ranges [lo, hi) in seconds: inside the first hour, across the boundary of the second and third hours, over
        // the last rows and past them, from before 1970 into the first rows, and past all rows
        final long[] ranges = {100, 105, 7_198, 7_203, 19_998, 30_000, -10, 3, 50_000, 60_000};
        for (boolean isTemplateDeclined : new boolean[]{false, true}) {
            runPlanSplit(1, (engine, compiler, context) -> {
                final String sql = "SELECT id FROM t WHERE ts >= $1 AND ts < $2";
                final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, 1, 4);
                engine.getBatchTestHooks().setIntervalTemplatesDeclined(isTemplateDeclined);
                try (PlanSplitCounts counts = new PlanSplitCounts(engine)) {
                    context.getBindVariableService().clear();
                    context.getBindVariableService().setTimestamp(0, 0);
                    context.getBindVariableService().setTimestamp(1, 0);
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    final RecordCursorFactory plan;
                    try {
                        plan = compiler.compile(sql, context).getRecordCursorFactory();
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                    try (plan) {
                        Assert.assertEquals(counts(1) + " classes=0 programs=0", counts.take());
                        for (int round = 0; round < 3; round++) {
                            final ObjList<String> expected = new ObjList<>();
                            for (int i = 0; i < contexts.size(); i++) {
                                final int range = 2 * ((i + round) % (ranges.length / 2));
                                final long lo = ranges[range];
                                final long hi = ranges[range + 1];
                                contexts.getQuick(i).getBindVariableService().setTimestamp(0, lo * 1_000_000);
                                contexts.getQuick(i).getBindVariableService().setTimestamp(1, hi * 1_000_000);
                                // the row of id x has ts x seconds, for x from 1 to 20_000
                                final StringSink rows = new StringSink();
                                rows.put("id\n");
                                for (long id = Math.max(lo, 1); id < Math.min(hi, 20_001); id++) {
                                    rows.put(id).put('\n');
                                }
                                expected.add(rows.toString());
                            }
                            if (round == 0) {
                                // the plan's own execution serves one open, and the others instantiate at once
                                counts.overlapInstantiations(contexts.size() - 1);
                            }
                            assertPlanSplitRowsConcurrently(plan, contexts, expected);
                            if (round == 0) {
                                Assert.assertEquals(contexts.size() - 1, counts.overlapInstantiations(0));
                            }
                            Assert.assertEquals("round " + round, counts(0) + " classes=0 programs=0", counts.take());
                        }
                    }
                } finally {
                    engine.getBatchTestHooks().setIntervalTemplatesDeclined(false);
                    context.getBindVariableService().clear();
                    Misc.freeObjList(contexts);
                }
            });
        }
    }

    @Test
    public void testPlanSplitPlannedNodesInstantiateConcurrently() throws Exception {
        // four opens of one published plan at once, three of them instantiating its nodes at the same time: a filter
        // whose predicate compiles to native code, a projection that computes a column and casts a SYMBOL, and the
        // casts of the second branch of a set operation, whose facts the planner computed as it constructed them, see
        // physical-plan.md; no open generates the plan, compiles code or builds a program, and each reads the rows
        // that plain arithmetic over the table's columns gives, twice
        runPlanSplit(4, (engine, compiler, context) -> {
            final String sql = """
                    SELECT id, v * 2 v2, k::STRING ks FROM t WHERE v > 97 AND id < 2_000
                    UNION ALL
                    SELECT id::INT, v, k FROM t WHERE id <= 3""";
            // the row of id x has v = x % 100 and k = 'k' || (x % 5)
            final StringSink rows = new StringSink();
            rows.put("id\tv2\tks\n");
            for (long id = 1; id < 2_000; id++) {
                if (id % 100 > 97) {
                    rows.put(id).put('\t').put(2.0 * (id % 100)).put("\tk").put(id % 5).put('\n');
                }
            }
            for (long id = 1; id <= 3; id++) {
                rows.put(id).put('\t').put((double) (id % 100)).put("\tk").put(id % 5).put('\n');
            }
            final String expected = rows.toString();
            final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, 4, 4);
            try (PlanSplitCounts counts = new PlanSplitCounts(engine)) {
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                final RecordCursorFactory plan;
                try {
                    plan = compiler.compile(sql, context).getRecordCursorFactory();
                } finally {
                    context.setQueryEngine(previousEngine);
                }
                try (plan) {
                    counts.take();
                    for (int round = 0; round < 2; round++) {
                        if (round == 0) {
                            counts.overlapInstantiations(contexts.size() - 1);
                        }
                        assertPlanSplitRowsConcurrently(plan, contexts, expected);
                        if (round == 0) {
                            Assert.assertEquals(contexts.size() - 1, counts.overlapInstantiations(0));
                        }
                        Assert.assertEquals("round " + round, counts(0) + " classes=0 programs=0", counts.take());
                    }
                }
            } finally {
                Misc.freeObjList(contexts);
            }
        });
    }

    @Test
    public void testPlanSplitDriversReadTheSubqueryOfAnyStageOnce() throws Exception {
        // the drivers of a stage share the value of a sub-query wherever the stage reads it, and none of them keeps the
        // stage on one worker: a predicate, a projection, a key and an argument of a GROUP BY, the FILTER of an aggregate,
        // the argument of a window function, a sort key, and an IN list
        runPlanSplit(4, (engine, compiler, context) -> {
            final String scalar = "(SELECT x + 9_999 FROM long_sequence(1) WHERE test_latched_counter())";
            final String[] queries = {
                    "SELECT id FROM t WHERE id - 9_990 > " + scalar,
                    "SELECT id, id < " + scalar + " b FROM t WHERE id % 1_000 = 0 ORDER BY id",
                    "SELECT id < " + scalar + " b, count() FROM t ORDER BY b",
                    "SELECT k, sum(CASE WHEN id < " + scalar + " THEN id ELSE 0 END) FROM t ORDER BY k",
                    "SELECT k, sum(id) FILTER (WHERE id < " + scalar + ") FROM t ORDER BY k",
                    "SELECT k, s, count() FROM (SELECT k, sum(CASE WHEN id < " + scalar + " THEN 1 ELSE 0 END) OVER (PARTITION BY k) s FROM t) ORDER BY k",
                    "SELECT id, id < " + scalar + " b FROM t ORDER BY b, id LIMIT 5",
                    "SELECT k IN (SELECT 'k' || x FROM long_sequence(1) WHERE test_latched_counter()) b, count() FROM t ORDER BY b"
            };
            final StringSink q0 = new StringSink();
            q0.put("id\n");
            for (int id = 19_991; id <= PLAN_SPLIT_T_ROWS; id++) {
                q0.put(id).put('\n');
            }
            final StringSink q1 = new StringSink();
            q1.put("id\tb\n");
            for (int id = 1_000; id <= PLAN_SPLIT_T_ROWS; id += 1_000) {
                q1.put(id).put('\t').put(id < 10_000).put('\n');
            }
            final long[] sumLt10k = new long[5];
            for (int id = 1; id < 10_000; id++) {
                sumLt10k[id % 5] += id;
            }
            final StringSink q3 = new StringSink();
            q3.put("k\tsum\n");
            for (int ki = 0; ki < 5; ki++) {
                q3.put('k').put(ki).put('\t').put(sumLt10k[ki]).put('\n');
            }
            final String[] expected = {
                    q0.toString(),
                    q1.toString(),
                    "b\tcount\nfalse\t10001\ntrue\t9999\n",
                    q3.toString(),
                    q3.toString(),
                    "k\ts\tcount\nk0\t1999.0\t4000\nk1\t2000.0\t4000\nk2\t2000.0\t4000\nk3\t2000.0\t4000\nk4\t2000.0\t4000\n",
                    "id\tb\n10000\tfalse\n10001\tfalse\n10002\tfalse\n10003\tfalse\n10004\tfalse\n",
                    "b\tcount\nfalse\t16000\ntrue\t4000\n"
            };
            for (int i = 0; i < queries.length; i++) {
                assertPlanSplitSubqueryReadOnce(engine, compiler, context, queries[i], expected[i]);
            }
        });
    }

    @Test
    public void testPlanSplitFirstExecutionInstantiatesOnce() throws Exception {
        // the first execution of a plan builds every descriptor of the plan and of its sub-queries once, as every other
        // execution does: the scan of an index read whose keys a sub-query reads, the scan of intervals that a sub-query
        // bounds, which the description extracted only for their template, with a stand-in for the sub-query, and a
        // table function's source, over the factory its binding created; the generations of the sub-queries generate
        // their plans and instantiate nothing
        assertMemoryLeak(() -> {
            createPlanSplitTables(engine, sqlExecutionContext);
            createDescribedTables(engine, sqlExecutionContext);
            execute("""
                    CREATE TABLE tsm AS (
                        SELECT x id, ('k' || (x % 5))::SYMBOL k, (x % 100)::DOUBLE v, (x * 1_000_000)::TIMESTAMP ts
                        FROM long_sequence(100)
                    ), INDEX(k) TIMESTAMP(ts) PARTITION BY HOUR""");
            final String[] queries = {
                    // ti has 20,000 rows (> MAX_INDEXED_SYMBOL_SET_ROWS): Hash Semi Join (1 generation, 14 descriptors)
                    "SELECT id, k FROM ti WHERE k IN (SELECT k FROM ti WHERE id = 3) AND id < 60",
                    // small indexed table: index read whose keys a sub-query reads (2 generations, 11 descriptors)
                    "SELECT id, k FROM tsm WHERE k IN (SELECT k FROM tsm WHERE id = 3) AND id < 60",
                    // the pipeline, the segment, its input, and the scan (dead ts pruned, so no outer projection);
                    // the sub-query's pipeline, segment, input, scan, filter and projection
                    "SELECT id, v FROM t WHERE ts < (SELECT ts FROM t WHERE id = 12)",
                    // the pipeline and the source
                    "SELECT * FROM generate_series(1, 9, 2)"
            };
            final StringSink k3Rows = new StringSink();
            k3Rows.put("id\tk\n");
            for (int id = 3; id < 60; id += 5) {
                k3Rows.put(id).put("\tk3\n");
            }
            final StringSink lt12Rows = new StringSink();
            lt12Rows.put("id\tv\n");
            for (int id = 1; id < 12; id++) {
                lt12Rows.put(id).put('\t').put((double) id).put('\n');
            }
            final String[] expectedRows = {
                    k3Rows.toString(),
                    k3Rows.toString(),
                    lt12Rows.toString(),
                    "generate_series\n1\n3\n5\n7\n9\n"
            };
            final String[] compiled = {instantiations(1, 14), instantiations(2, 11), instantiations(2, 10), instantiations(1, 2)};
            try (SqlExecutionContextImpl left = newPlanSplitContext(); InstantiationCounts counts = new InstantiationCounts(engine)) {
                for (int i = 0; i < queries.length; i++) {
                    counts.take();
                    try (RecordCursorFactory plan = select(queries[i], left)) {
                        Assert.assertEquals(queries[i], compiled[i], counts.take());
                        assertPlanSplitRows(plan, left, expectedRows[i]);
                    }
                }
            }
        });
    }

    @Test
    public void testPlanSplitTextBoundsEachExecution() throws Exception {
        // a STRING parameter that bounds the intervals of a scan reads as a timestamp of the scan's column as each
        // execution opens, text finer than the column as the first value not before it: three executions at once, two
        // of them instantiated from the template of the intervals, read the rows of their own parameter
        runPlanSplit(1, (engine, compiler, context) -> {
            final String sql = "SELECT id, v FROM t WHERE ts < $1 AND ts > '1970-01-01T00:00:01'";
            final String[][] parameters = {
                    {"1970-01-01T00:00:05", "1970-01-01T00:00:03.0000005", "1970-01-01T00:00:09.9"},
                    {"1970-01-01T00:00:07.0000001", "1970-01-01T00:00:02", "1970-01-01T00:00:04.000001"},
                    // nanoseconds, which the bound converts to the column's microseconds
                    {"1970-01-01T00:00:05.000000500", "1970-01-01T00:00:03.999999999", "1970-01-01T00:00:06.000000001"}
            };
            // t has ts = id seconds, so ts > 1s AND ts < param selects id in [2, maxIds[step][i]]
            final int[][] maxIds = {
                    {4, 3, 9},
                    {7, 1, 4},
                    {5, 3, 6}
            };
            final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, 1, 3);
            try (PlanSplitCounts counts = new PlanSplitCounts(engine)) {
                context.getBindVariableService().setStr(0, parameters[0][0]);
                final QueryEngine previousEngine = context.getQueryEngine();
                context.setQueryEngine(QueryEngine.BATCH);
                final RecordCursorFactory plan;
                try {
                    plan = compiler.compile(sql, context).getRecordCursorFactory();
                } finally {
                    context.setQueryEngine(previousEngine);
                }
                try (plan) {
                    for (int step = 0; step < parameters.length; step++) {
                        final ObjList<String> expected = new ObjList<>();
                        for (int i = 0; i < contexts.size(); i++) {
                            contexts.getQuick(i).getBindVariableService().setStr(0, parameters[step][i]);
                            final StringSink rows = new StringSink();
                            rows.put("id\tv\n");
                            for (int id = 2; id <= maxIds[step][i]; id++) {
                                rows.put(id).put('\t').put((double) id).put('\n');
                            }
                            expected.add(rows.toString());
                        }
                        counts.take();
                        assertPlanSplitRowsConcurrently(plan, contexts, expected);
                        Assert.assertEquals("step " + step, counts(0) + " classes=0 programs=0", counts.take());
                    }
                    // text that is no timestamp fails the open of an instantiated execution with ImplicitCastException
                    contexts.getQuick(1).getBindVariableService().setStr(0, "1970-13-45");
                    try (RecordCursor first = plan.getCursor(contexts.getQuick(0))) {
                        Assert.assertNotNull(first);
                        final ImplicitCastException batch = Assert.assertThrows(ImplicitCastException.class, () -> assertPlanSplitRows(plan, contexts.getQuick(1), ""));
                        Assert.assertEquals("inconvertible value: `1970-13-45` [STRING -> TIMESTAMP] @" + sql.indexOf("$1"), failure(batch));
                    }
                    Assert.assertNull(contexts.getQuick(1).getMemoryTracker());
                }
            } finally {
                Misc.freeObjList(contexts);
            }
        });
    }

    @Test
    public void testPlanSplitTableFunctions() throws Exception {
        // the source of a table function builds for each execution after the first from a factory of its own, which the
        // execution creates from the function's call: nothing generates, compiles or builds a program, and each
        // execution returns exact rows for its own parameter values, after toTop and compiler reuse
        for (int workers : new int[]{1, 4}) {
            final int drivers = workers;
            runPlanSplit(workers, (engine, compiler, context) -> {
                final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, drivers, 3);
                try {
                    for (int shape = 0; shape < PLAN_SPLIT_FUNCTION_SHAPES.length; shape++) {
                        final String sql = PLAN_SPLIT_FUNCTION_SHAPES[shape];
                        try (PlanSplitCounts counts = new PlanSplitCounts(engine)) {
                            context.getBindVariableService().setLong(0, 10);
                            final QueryEngine previousEngine = context.getQueryEngine();
                            context.setQueryEngine(QueryEngine.BATCH);
                            final RecordCursorFactory plan;
                            try {
                                plan = compiler.compile(sql, context).getRecordCursorFactory();
                            } finally {
                                context.setQueryEngine(previousEngine);
                            }
                            try (plan) {
                                final long[][] parameters = {{10, 20, 30}, {40, 3, 0}, {7, 1, 25}};
                                for (int step = 0; step < parameters.length; step++) {
                                    if (step == 2) {
                                        try (RecordCursorFactory other = compiler.compile("SELECT 'str' value, 1.5 d FROM long_sequence(2)", context).getRecordCursorFactory();
                                             RecordCursor cursor = other.getCursor(context)) {
                                            Assert.assertTrue(cursor.hasNext());
                                            TestUtils.assertEquals("str", cursor.getRecord().getStrA(0));
                                        }
                                    }
                                    for (int i = 0; i < contexts.size(); i++) {
                                        contexts.getQuick(i).getBindVariableService().setLong(0, parameters[step][i]);
                                    }
                                    counts.take();
                                    final ObjList<String> actual = readPlanSplitRowsConcurrently(plan, contexts, true);
                                    TestUtils.assertContains(sql + ", step " + step, counts.take(), counts(0) + " classes=0 programs=0");
                                    for (int i = 0; i < contexts.size(); i++) {
                                        final long param = parameters[step][i];
                                        if (shape == 2) {
                                            context.getBindVariableService().setLong(0, param);
                                            final String expected = printSerialBatchRows(engine, compiler, context, sql);
                                            TestUtils.assertEquals(sql + ", step " + step + ", ctx " + i, expected, actual.getQuick(i));
                                            final String[] lines = actual.getQuick(i).split("\n");
                                            Assert.assertEquals("x\tr", lines[0]);
                                            Assert.assertEquals((int) param, lines.length - 1);
                                            for (int row = 1; row < lines.length; row++) {
                                                final String[] cols = lines[row].split("\t");
                                                Assert.assertEquals(row, Integer.parseInt(cols[0]));
                                                final int r = Integer.parseInt(cols[1]);
                                                Assert.assertTrue(r >= 1 && r <= 100);
                                            }
                                        } else {
                                            TestUtils.assertEquals(sql + ", step " + step + ", ctx " + i,
                                                    expectedTableFunctionRows(shape, param), actual.getQuick(i));
                                        }
                                    }
                                }
                            }
                        } catch (AssertionError e) {
                            throw new AssertionError(sql + ", workers " + drivers, e);
                        }
                    }
                } finally {
                    Misc.freeObjList(contexts);
                }
            });
        }
    }

    @Test
    public void testPlanSplitUpdateExecutedTwice() throws Exception {
        // an UPDATE compiled once and applied three times, the second and the third while a reader holds the plan's own
        // execution: those applications build their executions, the scan of the rows they write and the assignments,
        // from the plan's descriptors, which generates nothing, a failure at each descriptor an application
        // instantiates fails that application and writes nothing, and every application writes the exact updated rows
        // for its parameter values; a failure at each descriptor its compilation instantiates fails the compilation and
        // leaks nothing; assignments with conversions to the target's types and without
        assertMemoryLeak(() -> {
            final int rowCount = 5_000;
            execute("CREATE TABLE up AS (SELECT x id, (x % 10)::DOUBLE v, ('k' || (x % 3))::SYMBOL k, (x * 1_000_000)::TIMESTAMP ts"
                    + " FROM long_sequence(" + rowCount + ")) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
            final double[] expectedV = new double[rowCount];
            final String[] expectedK = new String[rowCount];
            for (int id = 1; id <= rowCount; id++) {
                expectedV[id - 1] = id % 10;
                expectedK[id - 1] = "k" + (id % 3);
            }
            final String[] updates = {
                    "UPDATE up SET v = v * 2 + $1, k = 'u' || $2 WHERE id % 7 = $3 AND v < (SELECT v FROM up WHERE id = 8)",
                    "UPDATE up SET v = v + $1 WHERE id % 7 = $3 AND $2 <> 'x' AND id > (SELECT id FROM up WHERE id = 20)"
            };
            final Object[][] parameters = {{3L, "a", 1L}, {5L, "b", 2L}, {7L, "c", 1L}};
            final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, 1, 2);
            try (InstantiationCounts counts = new InstantiationCounts(engine); SqlCompiler compiler = engine.getSqlCompiler()) {
                final SqlExecutionContextImpl batch = contexts.getQuick(0);
                final SqlExecutionContextImpl reader = contexts.getQuick(1);
                int extraCols = 0;
                for (int u = 0; u < updates.length; u++) {
                    final String update = updates[u];
                    bindUpdate(parameters[0], batch, reader);
                    int compileFailures = 0;
                    for (int failAt = 1; ; failAt++) {
                        counts.failAt(failAt);
                        try (UpdateOperation ignored = compiler.compile(update, batch).getUpdateOperation()) {
                            break;
                        } catch (CairoException e) {
                            TestUtils.assertContains(e.getFlyweightMessage(), "injected instantiation failure");
                            compileFailures++;
                        }
                    }
                    counts.failAt(0);
                    Assert.assertTrue(compileFailures > 0);
                    final UpdateOperation operation = compiler.compile(update, batch).getUpdateOperation();
                    try (operation;
                         RecordCursorFactory selectUp = compiler.compile("SELECT * FROM up", batch).getRecordCursorFactory()) {
                        counts.take();
                        for (int step = 0; step < parameters.length; step++) {
                            bindUpdate(parameters[step], batch, reader);
                            final String beforeStep = formatUpdatedTable(expectedV, expectedK, extraCols);
                            if (step == 0) {
                                applyUpdate(operation, batch);
                                Assert.assertEquals(instantiations(0, 0), counts.take());
                            } else {
                                try (RecordCursor held = operation.getFactory().getCursor(reader)) {
                                    Assert.assertNotNull(held);
                                    if (step == 1) {
                                        int failures = 0;
                                        for (int failAt = 1; ; failAt++) {
                                            counts.failAt(failAt);
                                            try {
                                                applyUpdate(operation, batch);
                                                break;
                                            } catch (CairoException e) {
                                                TestUtils.assertContains(e.getFlyweightMessage(), "injected instantiation failure");
                                                failures++;
                                                // nothing written: the table holds the rows of the earlier steps
                                                counts.failAt(0);
                                                assertPlanSplitRows(selectUp, batch, beforeStep);
                                            }
                                        }
                                        counts.failAt(0);
                                        Assert.assertTrue(failures > 0);
                                    } else {
                                        applyUpdate(operation, batch);
                                    }
                                    TestUtils.assertContains(counts.take(), "generations=0 ");
                                }
                            }
                            final long p0 = (Long) parameters[step][0];
                            final String p1 = (String) parameters[step][1];
                            final long p2 = (Long) parameters[step][2];
                            if (u == 0) {
                                final double threshold = expectedV[7];
                                for (int id = 1; id <= rowCount; id++) {
                                    if (id % 7 == p2 && expectedV[id - 1] < threshold) {
                                        expectedV[id - 1] = expectedV[id - 1] * 2.0 + p0;
                                        expectedK[id - 1] = "u" + p1;
                                    }
                                }
                            } else if (!"x".equals(p1)) {
                                for (int id = 21; id <= rowCount; id++) {
                                    if (id % 7 == p2) {
                                        expectedV[id - 1] += p0;
                                    }
                                }
                            }
                            assertPlanSplitRows(selectUp, batch, formatUpdatedTable(expectedV, expectedK, extraCols));
                        }
                        // a target whose structure changed fails the application with the out-of-date error and keeps its rows
                        execute("ALTER TABLE up ADD COLUMN extra" + u + " INT");
                        extraCols++;
                        Assert.assertThrows(TableReferenceOutOfDateException.class, () -> applyUpdate(operation, batch));
                        TestUtils.assertEquals(formatUpdatedTable(expectedV, expectedK, extraCols),
                                printBatchRows(compiler, batch, "SELECT * FROM up"));
                    }
                }
                Assert.assertNull(batch.getMemoryTracker());
                Assert.assertNull(reader.getMemoryTracker());
            } finally {
                Misc.freeObjList(contexts);
            }
        });
    }

    @Test
    public void testPlanSplitIndexSources() throws Exception {
        // the reads of a posting index whose rows its fetch reads back from Parquet frames, and of its distinct keys,
        // instantiate each execution after the first from the plan's descriptors, which generates nothing, compiles
        // nothing and builds no program, and each execution returns exact rows, with its own parameter value, after
        // toTop, new data, whose keys the index lists, and compiler reuse, at one driver and at four; once the table
        // changed its structure, each open fails with the out-of-date error
        for (int workers : new int[]{1, 4}) {
            final int drivers = workers;
            runPlanSplit(workers, (engine, compiler, context) -> {
                createIndexSourceTable(engine, context);
                final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, drivers, 3);
                try {
                    for (int shape = 0; shape < PLAN_SPLIT_INDEX_SOURCE_SHAPES.length; shape++) {
                        final String sql = PLAN_SPLIT_INDEX_SOURCE_SHAPES[shape];
                        try {
                            assertDescribedShape(engine, compiler, context, contexts, sql, "tk", shape);
                        } catch (AssertionError e) {
                            throw new AssertionError(sql + ", workers " + drivers, e);
                        }
                    }
                } finally {
                    Misc.freeObjList(contexts);
                    engine.execute("DROP TABLE tk", context);
                }
            });
        }
    }

    @Test
    public void testPlanSplitFailedInstantiationOfConvertedShapesLeaksNothing() throws Exception {
        // a failure at each descriptor that the first execution of a plan of the converted families instantiates, in
        // the session that compiles the plan, fails the compilation, and at each descriptor a later execution
        // instantiates fails that open only: neither leaks, and the plan, compiled again, serves the next open, at one
        // driver and at four; the reads of an index in key order and its distinct keys, a filter over the frames of its
        // scan, the newest timestamp of a sub-query, intervals that share the value of a sub-query with the residual, and
        // the scans of read_parquet()
        final ObjList<String> shapes = new ObjList<>();
        for (int i = PLAN_SPLIT_DESCRIBED_SHAPES.length - 4; i < PLAN_SPLIT_DESCRIBED_SHAPES.length; i++) {
            shapes.add(PLAN_SPLIT_DESCRIBED_SHAPES[i]);
        }
        shapes.add(PLAN_SPLIT_SUBQUERY_SHAPES[PLAN_SPLIT_SUBQUERY_SHAPES.length - 1]);
        for (int i = PLAN_SPLIT_INTERVAL_SHAPES.length - 3; i < PLAN_SPLIT_INTERVAL_SHAPES.length; i++) {
            shapes.add(PLAN_SPLIT_INTERVAL_SHAPES[i]);
        }
        shapes.addAll(new ObjList<>(PLAN_SPLIT_INDEX_SOURCE_SHAPES));
        shapes.addAll(new ObjList<>(PLAN_SPLIT_PARQUET_SHAPES));
        for (int workers : new int[]{1, 4}) {
            final int drivers = workers;
            runPlanSplit(workers, (engine, compiler, context) -> {
                createDescribedTables(engine, context);
                createIndexSourceTable(engine, context);
                writeParquet(engine, context, 20_000);
                final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, drivers, 2);
                try {
                    for (int i = 0, n = shapes.size(); i < n; i++) {
                        final String sql = shapes.getQuick(i);
                        try {
                            assertInstantiationFailuresLeakNothing(compiler, context, contexts, sql);
                        } catch (AssertionError e) {
                            throw new AssertionError(sql + ", workers " + drivers, e);
                        }
                    }
                } finally {
                    Misc.freeObjList(contexts);
                    engine.execute("DROP TABLE ti", context);
                    engine.execute("DROP TABLE tp", context);
                    engine.execute("DROP TABLE tk", context);
                    engine.execute("DROP TABLE e", context);
                }
            });
        }
    }

    @Test
    public void testPlanSplitParquetScans() throws Exception {
        // the scans of read_parquet() build for each execution after the first from a factory of their own, which the
        // execution creates from the call, with the conditions of the drivers' filter over functions of their own, and
        // so do the rows of the call as one RECORD column over them: nothing generates, compiles or selects an
        // overload, and each execution returns exact rows for its own parameter value, after toTop, a file written
        // again with more rows and compiler reuse, at one driver and at four
        for (int workers : new int[]{1, 4}) {
            final int drivers = workers;
            runPlanSplit(workers, (engine, compiler, context) -> {
                int parquetRows = 20_000;
                writeParquet(engine, context, parquetRows);
                final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, drivers, 3);
                try {
                    for (int shape = 0; shape < PLAN_SPLIT_PARQUET_SHAPES.length; shape++) {
                        final String sql = PLAN_SPLIT_PARQUET_SHAPES[shape];
                        try (PlanSplitCounts counts = new PlanSplitCounts(engine)) {
                            context.getBindVariableService().setLong(0, 10);
                            final QueryEngine previousEngine = context.getQueryEngine();
                            context.setQueryEngine(QueryEngine.BATCH);
                            final RecordCursorFactory plan;
                            try {
                                plan = compiler.compile(sql, context).getRecordCursorFactory();
                            } finally {
                                context.setQueryEngine(previousEngine);
                            }
                            try (plan) {
                                final long[][] parameters = {{10, 20, 30}, {10, 20, 30}, {4, 6, 8}, {4, 6, 8}};
                                for (int step = 0; step < parameters.length; step++) {
                                    if (step == 1) {
                                        parquetRows = 20_000 + 2_000 * (shape + 1);
                                        writeParquet(engine, context, parquetRows);
                                    } else if (step == 3) {
                                        try (RecordCursorFactory other = compiler.compile("SELECT 'str' value, 1.5 d FROM long_sequence(2)", context).getRecordCursorFactory();
                                             RecordCursor cursor = other.getCursor(context)) {
                                            Assert.assertTrue(cursor.hasNext());
                                            TestUtils.assertEquals("str", cursor.getRecord().getStrA(0));
                                        }
                                    }
                                    final ObjList<String> expected = new ObjList<>();
                                    for (int i = 0; i < contexts.size(); i++) {
                                        contexts.getQuick(i).getBindVariableService().setLong(0, parameters[step][i]);
                                        expected.add(expectedParquetRows(shape, parquetRows, parameters[step][i]));
                                    }
                                    counts.take();
                                    assertPlanSplitRowsConcurrently(plan, contexts, expected);
                                    TestUtils.assertContains(sql + ", step " + step, counts.take(), counts(0) + " classes=0 programs=0");
                                }
                            }
                        } catch (AssertionError e) {
                            throw new AssertionError(sql + ", workers " + drivers, e);
                        }
                    }
                } finally {
                    Misc.freeObjList(contexts);
                    engine.execute("DROP TABLE e", context);
                }
            });
        }
    }

    @Test
    public void testPlanSplitSequencedUpdateScanInstantiatesEachExecution() throws Exception {
        // the scan of the rows that an UPDATE of a WAL table writes, which reads none, builds its frames for each
        // execution after the first from the write metadata that planning read, which generated each execution while it
        // had no descriptor: a later execution of the plan the UPDATE validates its values with, while the plan's own is
        // open, instantiates without generating and returns no row, a failure at each descriptor it instantiates fails
        // that open only and leaks nothing, and each application of the compiled UPDATE writes the exact updated rows
        // for its parameter values
        assertMemoryLeak(() -> {
            final int rowCount = 5_000;
            execute("CREATE TABLE up (id LONG, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
            execute("INSERT INTO up SELECT x, (x % 10)::DOUBLE, (x * 1_000_000)::TIMESTAMP FROM long_sequence(" + rowCount + ")");
            drainWalQueue();
            final double[] expectedV = new double[rowCount];
            for (int id = 1; id <= rowCount; id++) {
                expectedV[id - 1] = id % 10;
            }
            final String update = "UPDATE up SET v = v * 2 + $1 WHERE id % 7 = $2";
            final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, 1, 2);
            try (InstantiationCounts counts = new InstantiationCounts(engine); SqlCompiler compiler = engine.getSqlCompiler()) {
                final SqlExecutionContextImpl batch = contexts.getQuick(0);
                final SqlExecutionContextImpl reader = contexts.getQuick(1);
                for (SqlExecutionContext context : new SqlExecutionContext[]{batch, reader}) {
                    context.getBindVariableService().setLong(0, 3);
                    context.getBindVariableService().setLong(1, 1);
                }
                int compileFailures = 0;
                for (int failAt = 1; ; failAt++) {
                    counts.failAt(failAt);
                    try (UpdateOperation ignored = compiler.compile(update, batch).getUpdateOperation()) {
                        break;
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "injected instantiation failure");
                        compileFailures++;
                    }
                }
                counts.failAt(0);
                Assert.assertTrue(compileFailures > 0);
                counts.take();
                try (UpdateOperation operation = compiler.compile(update, batch).getUpdateOperation()) {
                    operation.withSqlStatement(update);
                    TestUtils.assertContains(counts.take(), "generations=1 ");
                    final RecordCursorFactory plan = Objects.requireNonNull(operation.getClientPlan());
                    try (RecordCursor first = plan.getCursor(batch)) {
                        int failures = 0;
                        for (int failAt = 1; ; failAt++) {
                            counts.failAt(failAt);
                            try (RecordCursor second = plan.getCursor(reader)) {
                                counts.failAt(0);
                                Assert.assertFalse(second.hasNext());
                                break;
                            } catch (CairoException e) {
                                TestUtils.assertContains(e.getFlyweightMessage(), "injected instantiation failure");
                                Assert.assertNull(reader.getMemoryTracker());
                                failures++;
                            }
                        }
                        // a later execution instantiates what the compilation instantiated
                        Assert.assertEquals(compileFailures, failures);
                        TestUtils.assertContains(counts.take(), "generations=0 ");
                        Assert.assertFalse(first.hasNext());
                    }
                    for (long[] parameters : new long[][]{{3, 1}, {5, 2}}) {
                        batch.getBindVariableService().setLong(0, parameters[0]);
                        batch.getBindVariableService().setLong(1, parameters[1]);
                        applyUpdate(operation, batch);
                        drainWalQueue();
                        for (int id = 1; id <= rowCount; id++) {
                            if (id % 7 == parameters[1]) {
                                expectedV[id - 1] = expectedV[id - 1] * 2.0 + parameters[0];
                            }
                        }
                        final StringSink expected = new StringSink();
                        expected.put("id\tv\tts\n");
                        for (int id = 1; id <= rowCount; id++) {
                            expected.put(id).put('\t').put(expectedV[id - 1]).put('\t');
                            MicrosTimestampDriver.INSTANCE.append(expected, id * 1_000_000L);
                            expected.put('\n');
                        }
                        TestUtils.assertEquals(expected, printBatchRows(compiler, batch, "SELECT * FROM up"));
                    }
                }
            } finally {
                Misc.freeObjList(contexts);
            }
        });
    }

    @Test
    public void testPlanSplitRefreshRangeBoundsEachExecution() throws Exception {
        // a plan compiled for a materialized view refresh, whose scans of the base table read the refresh range through
        // the parameters of the refresh's context, builds the intervals of each execution after the first from the
        // template of its extraction, the range's parameters included, which built once while the range had no
        // template: a later execution for a second refresh of another range, while the plan's own is open, instantiates
        // without generating, and each returns exact rows for its own range; filtered, aggregated and joined to
        // itself, whose sides both read the range
        assertMemoryLeak(() -> {
            execute("CREATE TABLE base (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO base SELECT ('s' || (x % 3))::SYMBOL, x * 0.5, (x * 600_000_000)::TIMESTAMP FROM long_sequence(1_000)");
            final String[] queries = {
                    "SELECT ts, sym, price FROM base WHERE price > 100",
                    "SELECT sym, count() c, sum(price) s FROM base GROUP BY sym ORDER BY sym",
                    "SELECT a.ts, a.sym, a.price, b.price p FROM base a ASOF JOIN base b ON (sym)"
            };
            try (TableReader baseReader = engine.getReader("base");
                 MatViewRefreshSqlExecutionContext own = new MatViewRefreshSqlExecutionContext(engine, 0);
                 MatViewRefreshSqlExecutionContext later = new MatViewRefreshSqlExecutionContext(engine, 0);
                 InstantiationCounts counts = new InstantiationCounts(engine)) {
                own.of(baseReader);
                later.of(baseReader);
                own.setRange(MicrosTimestampDriver.floor("1970-01-02"), MicrosTimestampDriver.floor("1970-01-02T06"), ColumnType.TIMESTAMP);
                later.setRange(MicrosTimestampDriver.floor("1970-01-04T03"), MicrosTimestampDriver.floor("1970-01-05"), ColumnType.TIMESTAMP);
                own.setQueryEngine(QueryEngine.BATCH);
                later.setQueryEngine(QueryEngine.BATCH);
                for (int q = 0; q < queries.length; q++) {
                    final String sql = queries[q];
                    // own range [1970-01-02, 1970-01-02T06) selects x in [144, 179];
                    // later range [1970-01-04T03, 1970-01-05) selects x in [450, 575]
                    final String expectedOwn = expectedRefreshRows(q, 144, 179);
                    final String expectedLater = expectedRefreshRows(q, 450, 575);
                    Assert.assertNotEquals(sql, expectedOwn, expectedLater);
                    try (RecordCursorFactory plan = select(sql, own)) {
                        TestUtils.assertContains(sql, counts.take(), "generations=1 ");
                        try (RecordCursor first = plan.getCursor(own); RecordCursor second = plan.getCursor(later)) {
                            TestUtils.assertContains(sql, counts.take(), "generations=0 ");
                            assertPlanSplitCursor(plan, second, expectedLater);
                            assertPlanSplitCursor(plan, first, expectedOwn);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testPlanSplitSetShapes() throws Exception {
        // a set operation over branches of converted families instantiates each execution after its first from its
        // descriptors and the descriptors of its branches, which generates nothing, compiles nothing and selects no
        // overload, and each execution returns exact rows, with its own parameter values, after toTop, new data and
        // compiler reuse, at one driver and at four, each with dictionaries of its own for the SYMBOL columns a UNION
        // restores, which the new data adds keys to; once its table changed its structure, each open fails with the
        // out-of-date error
        for (int workers : new int[]{1, 4}) {
            final int drivers = workers;
            runPlanSplit(workers, (engine, compiler, context) -> {
                final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, drivers, 3);
                try {
                    for (int shape = 0; shape < PLAN_SPLIT_SET_SHAPES.length; shape++) {
                        final String sql = PLAN_SPLIT_SET_SHAPES[shape];
                        try {
                            assertDescribedShape(engine, compiler, context, contexts, sql, "t", shape);
                        } catch (AssertionError e) {
                            throw new AssertionError(sql + ", workers " + drivers, e);
                        }
                    }
                } finally {
                    Misc.freeObjList(contexts);
                }
            });
        }
    }

    @Test
    public void testPlanSplitSetOverExtractedBranchInstantiatesEachExecution() throws Exception {
        // a set operation over a branch whose scan extracts its runtime intervals again for each execution, as a scan
        // whose runtime intervals keep no template does under the test hook, instantiates each execution its pool
        // builds from the plan's descriptors, as it does without the hook: no execution generates the plan again, each
        // returns exact rows; at one driver and at four
        for (int workers : new int[]{1, 4}) {
            final int drivers = workers;
            runPlanSplit(workers, (engine, compiler, context) -> {
                createDescribedTables(engine, context);
                final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, drivers, 3);
                final ObjList<String> shapes = new ObjList<>(PLAN_SPLIT_EXTRACTED_SET_SHAPES);
                shapes.addAll(new ObjList<>(PLAN_SPLIT_EXTRACTED_SET_SHAPES));
                try {
                    for (int shape = 0, n = shapes.size(); shape < n; shape++) {
                        final String sql = shapes.getQuick(shape);
                        final boolean isExtracted = shape < PLAN_SPLIT_EXTRACTED_SET_SHAPES.length;
                        context.getBindVariableService().setLong(0, 10);
                        for (int i = 0; i < contexts.size(); i++) {
                            contexts.getQuick(i).getBindVariableService().setLong(0, 10);
                        }
                        final boolean isOrdered = hasOrder(sql);
                        final String expected = comparableRows(sql, printSerialBatchRows(engine, compiler, context, sql));
                        final int baseShape = shape % PLAN_SPLIT_EXTRACTED_SET_SHAPES.length;
                        if (baseShape == 2) {
                            TestUtils.assertEquals("k\nk0\nk1\nk2\nk3\nk4\n", expected);
                        } else if (baseShape == 3) {
                            TestUtils.assertEquals("k\nk0\nk2\nk3\nk4\n", expected);
                        }
                        final ObjList<String> allExpected = new ObjList<>();
                        for (int i = 0; i < contexts.size(); i++) {
                            allExpected.add(expected);
                        }
                        final QueryEngine previousEngine = context.getQueryEngine();
                        context.setQueryEngine(QueryEngine.BATCH);
                        engine.getBatchTestHooks().setIntervalTemplatesDeclined(isExtracted);
                        try (InstantiationCounts counts = new InstantiationCounts(engine);
                             RecordCursorFactory plan = compiler.compile(sql, context).getRecordCursorFactory()) {
                            final String compiled = counts.take();
                            final int generations = Integer.parseInt(compiled.substring("generations=".length(), compiled.indexOf(' ')));
                            Assert.assertTrue(sql, generations > 0);
                            for (int round = 0; round < 3; round++) {
                                assertPlanSplitRowsConcurrently(plan, contexts, allExpected, isOrdered);
                                // three at once take the plan's execution and the spare, and instantiate the others from
                                // the plan's descriptors
                                TestUtils.assertContains(sql + ", round " + round, counts.take(), "generations=0 ");
                            }
                        } catch (AssertionError e) {
                            throw new AssertionError(sql + ", workers " + drivers + ", extracted " + isExtracted, e);
                        } finally {
                            engine.getBatchTestHooks().setIntervalTemplatesDeclined(false);
                            context.setQueryEngine(previousEngine);
                        }
                    }
                } finally {
                    Misc.freeObjList(contexts);
                    engine.execute("DROP TABLE ti", context);
                    engine.execute("DROP TABLE tp", context);
                }
            });
        }
    }

    @Test
    public void testPlanSplitSetLanes() throws Exception {
        // a set operation whose branch reads an index in key order, or whose rows feed partial aggregates or a parallel
        // DISTINCT through the lanes of the drivers of its branches' scans or of a fan-out, instantiates each execution
        // after its first from its descriptors, at one driver and at four, which generates nothing, compiles nothing and
        // builds no program, and each execution returns exact rows, with its own parameter values, after toTop, new
        // data and compiler reuse; once its table changed its structure, each open fails with the out-of-date error
        for (int workers : new int[]{1, 4}) {
            final int drivers = workers;
            runPlanSplit(workers, (engine, compiler, context) -> {
                engine.execute("CREATE TABLE t2 AS (SELECT (x % 50)::DOUBLE v FROM long_sequence(100))", context);
                createDescribedTables(engine, context);
                final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, drivers, 3);
                try {
                    for (int shape = 0; shape < PLAN_SPLIT_LANE_SET_SHAPES.length; shape++) {
                        final String sql = PLAN_SPLIT_LANE_SET_SHAPES[shape];
                        try {
                            assertDescribedShape(engine, compiler, context, contexts, sql, "t", shape);
                        } catch (AssertionError e) {
                            throw new AssertionError(sql + ", workers " + drivers, e);
                        }
                    }
                } finally {
                    Misc.freeObjList(contexts);
                    engine.execute("DROP TABLE t2", context);
                    engine.execute("DROP TABLE ti", context);
                    engine.execute("DROP TABLE tp", context);
                }
            });
        }
    }

    @Test
    public void testPlanSplitFailedSetInstantiationLeaksNothing() throws Exception {
        // a failure at each descriptor that the first execution of a set operation instantiates, in the session that
        // compiles the plan, fails the compilation, and one at each descriptor that a later execution instantiates from
        // the plan's descriptors, one whose scan extracts its runtime intervals again under the test hook included, fails
        // that open only; a later execution instantiates what the first did; each failure leaks nothing, no native code
        // included, and the plan serves the next open with exact rows; at one driver and at four
        for (int workers : new int[]{1, 4}) {
            final int drivers = workers;
            runPlanSplit(workers, (engine, compiler, context) -> {
                engine.execute("CREATE TABLE t2 AS (SELECT (x % 50)::DOUBLE v FROM long_sequence(100))", context);
                createDescribedTables(engine, context);
                final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, drivers, 2);
                final ObjList<String> shapes = new ObjList<>();
                for (String sql : PLAN_SPLIT_SET_SHAPES) {
                    shapes.add(sql);
                }
                for (String sql : PLAN_SPLIT_LANE_SET_SHAPES) {
                    shapes.add(sql);
                }
                final int extractedShapes = shapes.size();
                for (String sql : PLAN_SPLIT_EXTRACTED_SET_SHAPES) {
                    shapes.add(sql);
                }
                try {
                    for (int shape = 0, n = shapes.size(); shape < n; shape++) {
                        final String sql = shapes.getQuick(shape);
                        context.getBindVariableService().setLong(0, 10);
                        for (int i = 0; i < contexts.size(); i++) {
                            contexts.getQuick(i).getBindVariableService().setLong(0, 10);
                        }
                        final boolean isOrdered = hasOrder(sql);
                        final String expected = comparableRows(sql, printSerialBatchRows(engine, compiler, context, sql));
                        final QueryEngine previousEngine = context.getQueryEngine();
                        context.setQueryEngine(QueryEngine.BATCH);
                        // the branch of an extracted shape extracts its runtime intervals again for each execution under the hook
                        engine.getBatchTestHooks().setIntervalTemplatesDeclined(shape >= extractedShapes);
                        try (InstantiationCounts counts = new InstantiationCounts(engine)) {
                            int failures = 0;
                            for (int failAt = 1; ; failAt++) {
                                counts.failAt(failAt);
                                try (RecordCursorFactory plan = compiler.compile(sql, context).getRecordCursorFactory()) {
                                    counts.failAt(0);
                                    assertPlanSplitRows(plan, contexts.getQuick(0), expected, isOrdered);
                                    break;
                                } catch (CairoException e) {
                                    TestUtils.assertContains(sql, e.getFlyweightMessage(), "injected instantiation failure");
                                    failures++;
                                }
                            }
                            Assert.assertTrue(sql, failures > 0);
                            try (RecordCursorFactory plan = compiler.compile(sql, context).getRecordCursorFactory();
                                 RecordCursor first = plan.getCursor(contexts.getQuick(0))) {
                                int laterFailures = 0;
                                for (int failAt = 1; ; failAt++) {
                                    counts.failAt(failAt);
                                    try (RecordCursor second = plan.getCursor(contexts.getQuick(1))) {
                                        counts.failAt(0);
                                        assertPlanSplitCursor(plan, second, expected, isOrdered);
                                        break;
                                    } catch (CairoException e) {
                                        TestUtils.assertContains(sql, e.getFlyweightMessage(), "injected instantiation failure");
                                        Assert.assertNull(sql, contexts.getQuick(1).getMemoryTracker());
                                        laterFailures++;
                                    }
                                }
                                Assert.assertEquals(sql, failures, laterFailures);
                                assertPlanSplitCursor(plan, first, expected, isOrdered);
                            }
                        } catch (AssertionError e) {
                            throw new AssertionError(sql + ", workers " + drivers, e);
                        } finally {
                            engine.getBatchTestHooks().setIntervalTemplatesDeclined(false);
                            context.setQueryEngine(previousEngine);
                        }
                    }
                } finally {
                    Misc.freeObjList(contexts);
                    engine.execute("DROP TABLE t2", context);
                    engine.execute("DROP TABLE ti", context);
                    engine.execute("DROP TABLE tp", context);
                }
            });
        }
    }

    @Test
    public void testPlanSplitSetInstantiationIsInert() throws Exception {
        // a later execution of a set operation built only from descriptors instantiates without reading its LIMIT bound
        // or registering a wait, the right input of an EXCEPT included, and resumes from every pause of its open and its
        // pipelines to exact rows, see assertInstantiationIsInert
        assertMemoryLeak(() -> {
            createPlanSplitTables(engine, sqlExecutionContext);
            // the pipeline, the concatenation, and of each branch its pipeline, segment, input and scan, the filter and the
            // projection of t's driver, and the LIMIT
            assertInstantiationIsInert("SELECT id FROM t WHERE v > 90 UNION ALL SELECT w FROM u LIMIT $1", 13, "id\n91\n92\n93\n");
            // the pipeline of the left branch, its segment, input and scan, the filter and the projection of its driver,
            // the same six of the right branch, the build that collects them, and in the pipeline of the left branch the
            // probe, the aggregate that drops the duplicates, and the sort that keeps the first rows
            assertInstantiationIsInert("SELECT k FROM t WHERE id < 50 EXCEPT SELECT k FROM u WHERE w > 20 ORDER BY k LIMIT $1", 16, "k\nk0\nk1\nk2\n");
        });
    }

    @Test
    public void testPlanSplitDeferredSetCastsComputeEachExecutionsValues() throws Exception {
        // a UNION ALL under a projection, whose branches compute volatile values, casts the INT values of its right
        // branch to LONG as the projection reads them: each execution, with a random generator of its own seeded alike,
        // computes the exact seeded values, from the casts it compiles itself; the plan's own execution, one instantiated while
        // it is open, and the plan's again
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a AS (SELECT x FROM long_sequence(3_000))");
            execute("CREATE TABLE b AS (SELECT x FROM long_sequence(2_100))");
            final Rnd rnd1 = new Rnd(42, 7);
            final StringSink exp1 = new StringSink();
            exp1.put("y\tr\n");
            for (int x = 1; x <= 3_000; x++) {
                exp1.put(x + 1).put('\t').put(rnd1.nextLong()).put('\n');
            }
            for (int x = 1; x <= 2_100; x++) {
                final int r = rnd1.nextInt();
                exp1.put(x + 1).put('\t').put(r == Numbers.INT_NULL ? Numbers.LONG_NULL : (long) r).put('\n');
            }
            // the pipeline, the concatenation, of each branch its pipeline, segment, input, scan and lazy projection, the
            // cast of the right branch, and the projection over the operation
            assertDeferredSetComputesValues("SELECT x + 1 y, r FROM (SELECT x, rnd_long() r FROM a UNION ALL SELECT x, rnd_int() FROM b)",
                    "columns: [x, rnd_int::LONG]", 14, exp1.toString());
            final Rnd rnd2 = new Rnd(42, 7);
            final StringSink exp2 = new StringSink();
            exp2.put("y\tr\n");
            for (int x = 1; x <= 3_000; x++) {
                exp2.put(x + 1).put('\t').put(x * 2L).put('\n');
            }
            for (int x = 1; x <= 2_100; x++) {
                exp2.put(x + 1).put('\t').put(rnd2.nextLong()).put('\n');
            }
            // only the right branch computes volatile values, which it defers: the pipeline, the concatenation, of each
            // branch its pipeline, segment, input and scan, the projection of a's driver, the lazy projection of the right
            // branch, and the projection over the operation
            assertDeferredSetComputesValues("SELECT x + 1 y, r FROM (SELECT x, x * 2 r FROM a UNION ALL SELECT x, rnd_long() FROM b)",
                    "columns: [x, rnd_long()]", 13, exp2.toString());
        });
    }

    @Test
    public void testPlanSplitCoveringLatestOnReadsKeyOrderOfEachExecution() throws Exception {
        // a LATEST ON over listed keys that a covering index reads emits the winners in the order the read reports for
        // its keys: each execution the plan instantiates finds the index read of its own segment's scan, whose keys it
        // reads, and returns exact rows, with its own parameter values, at one driver and at four
        for (int workers : new int[]{1, 4}) {
            final int drivers = workers;
            runPlanSplit(workers, (engine, compiler, context) -> {
                engine.execute("CREATE TABLE tc (ts TIMESTAMP, k SYMBOL INDEX TYPE POSTING INCLUDE(id, v), id LONG, v DOUBLE) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL",
                        context);
                engine.execute("INSERT INTO tc SELECT (x * 1_000_000)::TIMESTAMP, ('k' || (x % 5))::SYMBOL, x, (x % 100)::DOUBLE FROM long_sequence(20_000)", context);
                final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, drivers, 3);
                try {
                    final String[] queries = {
                            "SELECT k, id, v FROM tc WHERE k IN ('k3', 'k1') AND id < 20_000 - $1 LATEST ON ts PARTITION BY k",
                            "SELECT k, id, v FROM tc WHERE k IN ('k4', 'k0', 'k2') AND id % 9 <> $1 % 9 LATEST ON ts PARTITION BY k"
                    };
                    for (int q = 0; q < queries.length; q++) {
                        final String sql = queries[q];
                        for (int i = 0; i < contexts.size(); i++) {
                            contexts.getQuick(i).getBindVariableService().setLong(0, 10 * (i + 1));
                        }
                        context.getBindVariableService().setLong(0, 10);
                        final QueryEngine previousEngine = context.getQueryEngine();
                        context.setQueryEngine(QueryEngine.BATCH);
                        ObjList<String> actual = null;
                        try (PlanSplitCounts counts = new PlanSplitCounts(engine);
                             RecordCursorFactory plan = compiler.compile(sql, context).getRecordCursorFactory()) {
                            counts.take();
                            for (int round = 0; round < 2; round++) {
                                final ObjList<String> roundRows = readPlanSplitRowsConcurrently(plan, contexts, true);
                                if (actual == null) {
                                    actual = roundRows;
                                } else {
                                    for (int i = 0; i < contexts.size(); i++) {
                                        TestUtils.assertEquals(sql + ", round " + round, actual.getQuick(i), roundRows.getQuick(i));
                                    }
                                }
                            }
                            TestUtils.assertContains(sql, counts.take(), counts(0) + " classes=0 programs=0");
                        } finally {
                            context.setQueryEngine(previousEngine);
                        }
                        for (int i = 0; i < contexts.size(); i++) {
                            final long p = 10L * (i + 1);
                            context.getBindVariableService().setLong(0, p);
                            final String expected = printSerialBatchRows(engine, compiler, context, sql);
                            TestUtils.assertEquals(sql, expected, actual.getQuick(i));
                            // Independently verify exact winning (k, id, v) rows per key
                            final StringSink ref = new StringSink();
                            ref.put("k\tid\tv\n");
                            final int[] keys = q == 0 ? new int[]{1, 3} : new int[]{0, 2, 4};
                            for (int ki : keys) {
                                int best = -1;
                                for (int id = 20_000; id >= 1; id--) {
                                    if (id % 5 != ki) {
                                        continue;
                                    }
                                    if (q == 0 ? id < 20_000 - p : id % 9 != p % 9) {
                                        best = id;
                                        break;
                                    }
                                }
                                ref.put('k').put(ki).put('\t').put(best).put('\t').put((double) (best % 100)).put('\n');
                            }
                            TestUtils.assertEquals(sql + " winners", sortedRows(ref), sortedRows(actual.getQuick(i)));
                        }
                    }
                } finally {
                    Misc.freeObjList(contexts);
                    engine.execute("DROP TABLE tc", context);
                }
            });
        }
    }

    @Test
    public void testPlanSplitFailedInstantiationOfOrderedShapesLeaksNothing() throws Exception {
        // a failure at each descriptor that the first execution instantiates, as the plan compiles, fails the
        // compilation and leaks nothing; a failure at each descriptor a later execution instantiates fails that open
        // only, leaks nothing, and the plan serves the next open, at one driver and at four: sorts with a payload and
        // over Top K candidates, windows with the stage ahead of them, LATEST ON whose sources evaluate a candidate
        // predicate, SELECT DISTINCT, and stages that read a sub-query
        final String[] queries = {
                "SELECT id, v * 2 w, k FROM t WHERE v < 2 ORDER BY id DESC LIMIT 7",
                "SELECT id, v FROM t WHERE v > 40 ORDER BY id DESC LIMIT $1",
                "SELECT id, k, v, rank() OVER (ORDER BY v) r, row_number() OVER (PARTITION BY k ORDER BY v DESC, id) rn FROM t WHERE id < 3_000",
                "SELECT id, sum(v) OVER (PARTITION BY k ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) s FROM t WHERE id < 2_000",
                "SELECT id, k, v, ts FROM ti WHERE k IN ('k1', 'k3') AND id < 20_000 - $1 LATEST ON ts PARTITION BY k",
                "SELECT id, k, v, ts FROM t WHERE id > $1 LATEST ON ts PARTITION BY v",
                "SELECT DISTINCT k, max(v) OVER (PARTITION BY k) m FROM t WHERE id > $1",
                // a window argument and a candidate predicate that read a sub-query, which an instantiation builds from
                // its plan
                "SELECT id, sum(CASE WHEN k IN (SELECT k FROM u WHERE w <= $1) THEN v END) OVER (PARTITION BY k ORDER BY ts) s FROM t WHERE id < 2_000",
                "SELECT id, k, v, ts FROM ti WHERE k IN ('k1', 'k3') AND v < (SELECT max(w) FROM u WHERE w <= $1) LATEST ON ts PARTITION BY k"
        };
        for (int workers : new int[]{1, 4}) {
            final int drivers = workers;
            runPlanSplit(workers, (engine, compiler, context) -> {
                createDescribedTables(engine, context);
                final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, drivers, 2);
                try {
                    for (String sql : queries) {
                        context.getBindVariableService().setLong(0, 10);
                        for (int i = 0; i < contexts.size(); i++) {
                            contexts.getQuick(i).getBindVariableService().setLong(0, 10);
                        }
                        final boolean isOrdered = hasOrder(sql);
                        final String expected = comparableRows(sql, printSerialBatchRows(engine, compiler, context, sql));
                        final QueryEngine previousEngine = context.getQueryEngine();
                        context.setQueryEngine(QueryEngine.BATCH);
                        try (InstantiationCounts counts = new InstantiationCounts(engine)) {
                            int failures = 0;
                            for (int failAt = 1; ; failAt++) {
                                counts.failAt(failAt);
                                try (RecordCursorFactory plan = compiler.compile(sql, context).getRecordCursorFactory()) {
                                    counts.failAt(0);
                                    assertPlanSplitRows(plan, contexts.getQuick(0), expected, isOrdered);
                                    break;
                                } catch (CairoException e) {
                                    TestUtils.assertContains(sql, e.getFlyweightMessage(), "injected instantiation failure");
                                    failures++;
                                }
                            }
                            Assert.assertTrue(sql, failures > 0);
                            try (RecordCursorFactory plan = compiler.compile(sql, context).getRecordCursorFactory();
                                 RecordCursor first = plan.getCursor(contexts.getQuick(0))) {
                                counts.take();
                                int laterFailures = 0;
                                for (int failAt = 1; ; failAt++) {
                                    counts.failAt(failAt);
                                    try (RecordCursor second = plan.getCursor(contexts.getQuick(1))) {
                                        counts.failAt(0);
                                        assertPlanSplitCursor(plan, second, expected, isOrdered);
                                        break;
                                    } catch (CairoException e) {
                                        TestUtils.assertContains(sql, e.getFlyweightMessage(), "injected instantiation failure");
                                        Assert.assertNull(sql, contexts.getQuick(1).getMemoryTracker());
                                        laterFailures++;
                                    }
                                }
                                // the pipeline, the segment, its scan, the stages of its drivers and those over it
                                Assert.assertTrue(sql, laterFailures >= 4);
                                TestUtils.assertContains(sql, counts.take(), "generations=0 ");
                                assertPlanSplitCursor(plan, first, expected, isOrdered);
                            }
                        } catch (AssertionError e) {
                            throw new AssertionError(sql + ", workers " + drivers, e);
                        } finally {
                            context.setQueryEngine(previousEngine);
                        }
                    }
                } finally {
                    Misc.freeObjList(contexts);
                    engine.execute("DROP TABLE ti", context);
                    engine.execute("DROP TABLE tp", context);
                }
            });
        }
    }

    @Test
    public void testPlanSplitLatestOnStopsReadingInEachExecution() throws Exception {
        // a LATEST ON over a table read newest first ends its input once every key the table can hold has won, which it
        // counts from the symbol tables of its execution: each execution, the plan's own and one the plan instantiates
        // while the first is open, evaluates the residual over the rows of one batch only
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE r AS (
                        SELECT timestamp_sequence('2024-01-01', 1_000_000) ts, x::INT a,
                        (CASE WHEN x % 3 = 0 THEN 'A' WHEN x % 3 = 1 THEN 'B' ELSE 'C' END)::SYMBOL s
                        FROM long_sequence(10_000)
                    ) TIMESTAMP(ts)""");
            final String expected = "a\ts\n9998\tC\n9999\tA\n10000\tB\n";
            try (SqlExecutionContextImpl owner = newPlanSplitContext(); SqlExecutionContextImpl reader = newPlanSplitContext();
                 InstantiationCounts counts = new InstantiationCounts(engine);
                 RecordCursorFactory plan = select("SELECT a, s FROM r WHERE test_latched_counter() LATEST ON ts PARTITION BY s", owner)) {
                counts.take();
                try (RecordCursor first = plan.getCursor(owner); RecordCursor second = plan.getCursor(reader)) {
                    TestLatchedCounterFunctionFactory.reset(null);
                    assertPlanSplitCursor(plan, second, expected);
                    Assert.assertEquals(BatchRuntime.BATCH_ROW_COUNT, TestLatchedCounterFunctionFactory.getCount());
                    TestLatchedCounterFunctionFactory.reset(null);
                    assertPlanSplitCursor(plan, first, expected);
                    Assert.assertEquals(BatchRuntime.BATCH_ROW_COUNT, TestLatchedCounterFunctionFactory.getCount());
                }
                TestUtils.assertContains(counts.take(), "generations=0 ");
            }
        });
    }

    @Test
    public void testPlanSplitLocatorsKeepPayloadInPlaceInEachExecution() throws Exception {
        // under a query memory limit far below their payload, each execution of a plan, the plan's own and one the plan
        // instantiates while the first is open, keeps the payload on the table's pages, or by locator over explicit
        // reads, which leave it no pages: a sort whose entries hold the scan row ids of the rows of the frames its
        // execution's scan keeps, and a window whose retained rows copy the column it reads and locate the payload it
        // passes on
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sorted AS (SELECT x::INT id, '" + "z".repeat(2048) + "'::VARCHAR payload FROM long_sequence(32_768))");
            execute("CREATE TABLE wide AS (SELECT x id, (x % 7)::INT k, rnd_double() d, ('" + "z".repeat(1024) + "' || x)::VARCHAR payload,"
                    + " timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(24_001)) TIMESTAMP(ts) PARTITION BY HOUR");
            final String[] queries = {
                    "SELECT id, payload FROM sorted ORDER BY id DESC",
                    "SELECT id, payload FROM sorted ORDER BY id DESC LIMIT -6000",
                    "SELECT id, payload, row_number() OVER (PARTITION BY k ORDER BY d) rn FROM wide"
            };
            final long[] limits = {640L << 10, 2L << 20, 8L << 20};
            // over explicit reads the limits add what the locators take and the windows of the scan's driver, see
            // AbstractBatchEngineTest.locatorReadLimit: a locator and a copy of id and of a NULL VARCHAR entry of each row the
            // sort keeps, all 32_768 of sorted, or the candidates of the LIMIT up to the batch that reaches a compaction
            // at 12_000, see BatchEngineSortAndLimitTest#testWideNativeSortReadsPayloadFromPages; and the window's locators, which
            // mapped frames keep too
            final long[] readLimits = {
                    AbstractBatchEngineTest.locatorReadLimit(engine, "sorted", limits[0], 32_768, true, 1, new String[]{"payload"}, Integer.BYTES, 16, 0),
                    AbstractBatchEngineTest.locatorReadLimit(engine, "sorted", limits[1], 11_999 + 2_048, true, 2, new String[]{"payload"}, Integer.BYTES, 16, 0),
                    AbstractBatchEngineTest.locatorReadLimit(engine, limits[2], new AbstractBatchEngineTest.LocatedRows("wide").skipping("id", "payload").emitting(1, "id", "payload"))
            };
            // the payload of the rows each operator emits, which the limits leave no room for: 2 KiB a row of sorted, of
            // every row or of the 6_000 of the LIMIT, and at most 1_029 bytes a row of wide
            final long[] payloadBytes = {32_768L * 2_048, 6_000L * 2_048, 24_001L * 1_029};
            final String z2048 = "z".repeat(2048);
            final String z1024 = "z".repeat(1024);
            try (SqlExecutionContextImpl owner = newPlanSplitContext(); SqlExecutionContextImpl reader = newPlanSplitContext()) {
                for (int i = 0; i < queries.length; i++) {
                    final String sql = queries[i];
                    final String expected;
                    if (i == 0) {
                        final StringSink sink = new StringSink();
                        sink.put("id\tpayload\n");
                        for (int id = 32_768; id >= 1; id--) {
                            sink.put(id).put('\t').put(z2048).put('\n');
                        }
                        expected = sink.toString();
                    } else if (i == 1) {
                        final StringSink sink = new StringSink();
                        sink.put("id\tpayload\n");
                        for (int id = 6_000; id >= 1; id--) {
                            sink.put(id).put('\t').put(z2048).put('\n');
                        }
                        expected = sink.toString();
                    } else {
                        final StringSink sink = new StringSink();
                        withQueryEngine(QueryEngine.BATCH, () -> printSql(sql, sink));
                        expected = sink.toString();
                        final String[] lines = expected.split("\n");
                        Assert.assertEquals("id\tpayload\trn", lines[0]);
                        Assert.assertEquals(24_001, lines.length - 1);
                        for (int row = 1; row <= 24_001; row++) {
                            final String[] cols = lines[row].split("\t");
                            Assert.assertEquals(row, Integer.parseInt(cols[0]));
                            Assert.assertEquals(z1024 + row, cols[1]);
                            final int rn = Integer.parseInt(cols[2]);
                            Assert.assertTrue(rn >= 1 && rn <= 3_429);
                        }
                    }
                    try (InstantiationCounts counts = new InstantiationCounts(engine); RecordCursorFactory plan = select(sql, owner)) {
                        counts.take();
                        Assert.assertTrue(sql, readLimits[i] < payloadBytes[i]);
                        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, readLimits[i]);
                        try (RecordCursor first = plan.getCursor(owner); RecordCursor second = plan.getCursor(reader)) {
                            assertPlanSplitCursor(plan, second, expected);
                            assertPlanSplitCursor(plan, first, expected);
                        } finally {
                            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
                        }
                        TestUtils.assertContains(sql, counts.take(), "generations=0 ");
                    }
                }
            }
        });
    }

    @Test
    public void testPlanSplitOrderedInstantiationIsInert() throws Exception {
        // a later execution of a sort, a window, a LATEST ON or a SELECT DISTINCT instantiates without reading the
        // LIMIT bound or registering a wait, and resumes from every pending step of its open and of its pipeline to
        // exact rows, see testPlanSplitInstantiationIsInert
        assertMemoryLeak(() -> {
            createPlanSplitTables(engine, sqlExecutionContext);
            // the pipeline, the segment, its input and scan, the filter of its driver, and the sort, whose payload drops k
            assertInstantiationIsInert("SELECT id, v * 2 w FROM t WHERE v > 97 ORDER BY id DESC LIMIT $1", 7, """
                    id\tw
                    19999\t198.0
                    19998\t196.0
                    19899\t198.0
                    """);
            // the pipeline, the segment, its input and scan, the filter of its driver, the window, the projection over it and
            // the LIMIT
            assertInstantiationIsInert("SELECT id, row_number() OVER (ORDER BY v DESC, id) rn FROM t WHERE v > 97 LIMIT $1", 8, """
                    id\trn
                    98\t201
                    99\t1
                    198\t202
                    """);
            // the pipeline, the LATEST ON (in-pipeline BatchRounds on 1 thread without an outer segment), the segment
            // under that, its input and scan, the filter of its driver, and the LIMIT
            assertInstantiationIsInert("SELECT id, k, v, ts FROM t WHERE v > 90 LATEST ON ts PARTITION BY k LIMIT $1", 7, """
                    id\tk\tv\tts
                    19995\tk0\t95.0\t1970-01-01T05:33:15.000000Z
                    19996\tk1\t96.0\t1970-01-01T05:33:16.000000Z
                    19997\tk2\t97.0\t1970-01-01T05:33:17.000000Z
                    """);
            // the pipeline, the segment, its input and scan, the window, the aggregate over it, which a DISTINCT is, and the
            // LIMIT
            assertInstantiationIsInert("SELECT DISTINCT k, max(v) OVER (PARTITION BY k) m FROM t LIMIT $1", 7, null);
        });
    }

    @Test
    public void testPlanSplitWindowSettlesRuntimeConstantInEachExecution() throws Exception {
        // a window that cannot repeat a call reads a waiting value fixed for the execution, which the stage ahead of it
        // settles or pre-evaluates, and one that can resumes the call: each execution, the plan's own and one the plan
        // instantiates while the first is open, waits once for the WAL its value reads and returns exact rows, and
        // none generates the plan again
        // the test counts the polls that wait, to which the waits of asynchronous reads would add
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v, (x % 3)::INT k FROM long_sequence(50)) TIMESTAMP(ts) PARTITION BY DAY");
            final String following = "ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING";
            final String[] queries = {
                    "SELECT v, first_value(CASE WHEN wait_wal_table('waiting') THEN 7 END) OVER (ORDER BY ts " + following + ") m FROM w",
                    "SELECT v, row_number() OVER (PARTITION BY wait_wal_table('waiting')) m FROM w",
                    "SELECT v, max(wait_wal_table('waiting')::INT + v) OVER (PARTITION BY k ORDER BY ts " + following + ") m FROM w",
                    "SELECT v, count(CASE WHEN wait_wal_table('waiting') THEN v END) OVER (PARTITION BY k ORDER BY ts " + following + ") m, "
                            + "row_number() OVER (PARTITION BY wait_wal_table('waiting')) r FROM w",
                    // a call whose waiting argument the stage pre-evaluates, and whose other argument it reads from the row
                    "SELECT v, lag(CASE WHEN v <> 4 OR wait_wal_table('waiting') THEN v END, 1) OVER (ORDER BY ts) l, sum(v) OVER (ORDER BY ts "
                            + following + ") s FROM w",
                    // windows that resume the call that waits: an argument and a partition key, which they memoize
                    "SELECT v, avg(CASE WHEN v <> 4 OR wait_wal_table('waiting') THEN v END) OVER (ORDER BY ts) a FROM w",
                    "SELECT v, avg(v) OVER (PARTITION BY CASE WHEN v <> 4 OR wait_wal_table('waiting') THEN v END % 3 ORDER BY ts) a FROM w"
            };
            final StringSink[] expectedRows = new StringSink[queries.length];
            for (int q = 0; q < queries.length; q++) {
                expectedRows[q] = new StringSink();
            }
            expectedRows[0].put("v\tm\n");
            expectedRows[1].put("v\tm\n");
            expectedRows[2].put("v\tm\n");
            expectedRows[3].put("v\tm\tr\n");
            expectedRows[4].put("v\tl\ts\n");
            expectedRows[5].put("v\ta\n");
            expectedRows[6].put("v\ta\n");
            final long[] partSum = new long[3];
            final long[] partCnt = new long[3];
            long runningSum = 0;
            for (int v = 1; v <= 50; v++) {
                final int k = v % 3;
                final boolean hasNextInPart = v + 3 <= 50;
                runningSum += v;
                partSum[k] += v;
                partCnt[k]++;
                expectedRows[0].put(v).put("\t7\n");
                expectedRows[1].put(v).put('\t').put(v).put('\n');
                expectedRows[2].put(v).put('\t').put(1 + (hasNextInPart ? v + 3 : v)).put('\n');
                expectedRows[3].put(v).put('\t').put(hasNextInPart ? 2 : 1).put('\t').put(v).put('\n');
                expectedRows[4].put(v).put('\t').put(v == 1 ? Numbers.LONG_NULL : v - 1).put('\t').put((double) (v < 50 ? 2 * v + 1 : v)).put('\n');
                expectedRows[5].put(v).put('\t').put((double) runningSum / v).put('\n');
                expectedRows[6].put(v).put('\t').put((double) partSum[k] / partCnt[k]).put('\n');
            }
            try (SqlExecutionContextImpl owner = newPlanSplitContext(); SqlExecutionContextImpl reader = newPlanSplitContext()) {
                for (int q = 0; q < queries.length; q++) {
                    final String sql = queries[q];
                    final StringSink expected = expectedRows[q];
                    execute("INSERT INTO waiting VALUES (1)");
                    drainWalQueue();
                    try (InstantiationCounts counts = new InstantiationCounts(engine); RecordCursorFactory plan = select(sql, owner)) {
                        counts.take();
                        for (int execution = 0; execution < 3; execution++) {
                            execute("INSERT INTO waiting VALUES (1)");
                            // the second open, while the first is open, instantiates an execution of its own
                            try (RecordCursor held = execution == 1 ? plan.getCursor(owner) : null) {
                                final StringSink actual = new StringSink();
                                Assert.assertEquals(sql, 1, planSplitWaitRows(plan, reader, actual));
                                TestUtils.assertEquals(sql, expected, actual);
                                Assert.assertNotEquals(execution == 1, held == null);
                            }
                        }
                        TestUtils.assertContains(sql, counts.take(), "generations=0 ");
                    }
                }
                // a window that fails to build after the stage ahead of it built frees both, rejecting a non-constant lag offset
                final String failing = "SELECT v, lag(CASE WHEN v <> 4 OR wait_wal_table('waiting') THEN v END, v) OVER (ORDER BY ts), "
                        + "sum(v) OVER (ORDER BY ts " + following + ") FROM w";
                final SqlException batch = Assert.assertThrows(SqlException.class, () -> select(failing, owner));
                TestUtils.assertEquals("offset must be a constant", batch.getFlyweightMessage());
                Assert.assertEquals(72, batch.getPosition());
            }
            drainWalQueue();
        });
    }

    /**
     * Rows of equal keys that come from a LIMIT over a backward scan go by the partitions in the order of the scan, the
     * last one first, and within a partition in the order of the table, whatever drivers sort them.
     */
    @Test
    public void testTiesOverALimitOfABackwardScan() throws Exception {
        final String ties = "SELECT id, k FROM (SELECT id, k, ts FROM t ORDER BY ts DESC LIMIT 3_000) ORDER BY k";
        final String order = "SELECT id, k FROM (SELECT id, k, ts FROM t ORDER BY ts DESC LIMIT 3_000) ORDER BY k, date_trunc('hour', ts) DESC, id";
        // Last 3,000 rows of t are id = 17_001..20_000 across hour 5 (18_000..20_000) then hour 4 (17_001..17_999)
        final StringSink expected = new StringSink();
        expected.put("id\tk\n");
        for (int ki = 0; ki < 5; ki++) {
            for (int id = 18_000; id <= PLAN_SPLIT_T_ROWS; id++) {
                if (id % 5 == ki) {
                    expected.put(id).put("\tk").put(ki).put('\n');
                }
            }
            for (int id = 17_001; id < 18_000; id++) {
                if (id % 5 == ki) {
                    expected.put(id).put("\tk").put(ki).put('\n');
                }
            }
        }
        for (int workers : new int[]{1, 4}) {
            runPlanSplit(workers, (engine, compiler, context) -> {
                final StringSink actual = new StringSink();
                context.setQueryEngine(QueryEngine.BATCH);
                TestUtils.printSql(compiler, context, order, actual);
                TestUtils.assertEquals(expected, actual);
                TestUtils.printSql(compiler, context, ties, actual);
                TestUtils.assertEquals(expected, actual);
            });
        }
    }

    @Test
    public void testPlanSplitOrderedShapes() throws Exception {
        // plans of sorts, Top K over the candidates of the drivers, windows, LATEST ON over segments whose sources
        // evaluate candidate predicates, and SELECT DISTINCT instantiate each execution after their first from their
        // descriptors and return exact rows, see testPlanSplitDescribedShapes
        for (int workers : new int[]{1, 4}) {
            final int drivers = workers;
            runPlanSplit(workers, (engine, compiler, context) -> {
                createDescribedTables(engine, context);
                final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, drivers, 3);
                try {
                    for (int shape = 0; shape < PLAN_SPLIT_ORDERED_SHAPES.length; shape++) {
                        final String sql = PLAN_SPLIT_ORDERED_SHAPES[shape];
                        final String table = sql.contains(" FROM ti ") ? "ti" : "t";
                        try {
                            assertDescribedShape(engine, compiler, context, contexts, sql, table, shape);
                        } catch (AssertionError e) {
                            throw new AssertionError(sql + ", workers " + drivers, e);
                        }
                    }
                } finally {
                    Misc.freeObjList(contexts);
                    engine.execute("DROP TABLE ti", context);
                    engine.execute("DROP TABLE tp", context);
                }
            });
        }
    }

    @Test
    public void testPlanSplitStagesThatReadSubqueriesInstantiateEachExecution() throws Exception {
        // a sort whose payload, a Top K whose candidates' filter, a window whose argument, a LATEST ON whose keys and a
        // LATEST ON whose candidate predicate read a sub-query of the parameter instantiate each execution after the
        // first from their descriptors, and the sub-query from its plan, which generates nothing, compiles nothing and
        // builds no program: each execution returns exact rows for its own parameter value, at one driver and at
        // four; these stages generated each execution while their sub-queries had no plans of their own
        final String[] queries = {
                "SELECT id, v < (SELECT max(w) / 10 FROM u WHERE w <= $1) x FROM t WHERE v < 2 ORDER BY id DESC",
                "SELECT id, v FROM t WHERE v < (SELECT max(w) / 10 FROM u WHERE w <= $1) ORDER BY id DESC LIMIT 7",
                "SELECT id, sum(CASE WHEN k IN (SELECT k FROM u WHERE w <= $1) THEN v END) OVER (PARTITION BY k ORDER BY ts) s FROM t WHERE id < 3_000",
                "SELECT id, k, v, ts FROM t WHERE k IN (SELECT k FROM u WHERE w <= $1) LATEST ON ts PARTITION BY k",
                "SELECT id, k, v, ts FROM ti WHERE k IN ('k1', 'k3') AND v < (SELECT max(w) FROM u WHERE w <= $1) LATEST ON ts PARTITION BY k"
        };
        final long[][] parameters = {{10, 20, 30}, {30, 10, 20}};
        for (int workers : new int[]{1, 4}) {
            final int drivers = workers;
            runPlanSplit(workers, (engine, compiler, context) -> {
                createDescribedTables(engine, context);
                final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, drivers, 3);
                try {
                    for (int q = 0; q < queries.length; q++) {
                        final String sql = queries[q];
                        context.getBindVariableService().setLong(0, 10);
                        final QueryEngine previousEngine = context.getQueryEngine();
                        context.setQueryEngine(QueryEngine.BATCH);
                        try (PlanSplitCounts counts = new PlanSplitCounts(engine);
                             RecordCursorFactory plan = compiler.compile(sql, context).getRecordCursorFactory()) {
                            for (long[] step : parameters) {
                                for (int i = 0; i < contexts.size(); i++) {
                                    contexts.getQuick(i).getBindVariableService().setLong(0, step[i]);
                                }
                                counts.take();
                                final ObjList<String> actual = readPlanSplitRowsConcurrently(plan, contexts, true);
                                TestUtils.assertContains(sql, counts.take(), counts(0) + " classes=0 programs=0");
                                final ObjList<String> expected = new ObjList<>();
                                for (int i = 0; i < contexts.size(); i++) {
                                    context.getBindVariableService().setLong(0, step[i]);
                                    expected.add(printSerialBatchRows(engine, compiler, context, sql));
                                    TestUtils.assertEquals(sql, expected.getQuick(i), actual.getQuick(i));
                                    if (q == 1) {
                                        final long limitV = step[i] / 10L;
                                        final StringSink ref = new StringSink();
                                        ref.put("id\tv\n");
                                        int found = 0;
                                        for (int id = PLAN_SPLIT_T_ROWS; id >= 1 && found < 7; id--) {
                                            if (id % 100 < limitV) {
                                                ref.put(id).put('\t').put((double) (id % 100)).put('\n');
                                                found++;
                                            }
                                        }
                                        TestUtils.assertEquals(sql + " plain-Java ref", ref, actual.getQuick(i));
                                    }
                                }
                                // the rows of the first two executions depend on their parameters
                                Assert.assertNotEquals(sql, expected.getQuick(0), expected.getQuick(1));
                            }
                        } catch (AssertionError e) {
                            throw new AssertionError(sql + ", workers " + drivers, e);
                        } finally {
                            context.setQueryEngine(previousEngine);
                        }
                    }
                } finally {
                    Misc.freeObjList(contexts);
                    engine.execute("DROP TABLE ti", context);
                    engine.execute("DROP TABLE tp", context);
                }
            });
        }
    }

    @Test
    public void testPlanSplitSharedResultComputesOncePerExecution() throws Exception {
        // both branches of a UNION ALL read the decorrelation domain of the master, a shared result, which each execution
        // computes once for its readers: the master and the domain each evaluate the master's filter once a row, in the
        // plan's own execution and in one that the plan generates while its own is open, and each returns exact rows
        assertMemoryLeak(() -> {
            execute("CREATE TABLE o (id INT, x INT)");
            execute("CREATE TABLE a (id INT, x INT)");
            execute("CREATE TABLE b (id INT, x INT)");
            execute("INSERT INTO o VALUES (1, 1), (2, 2), (3, 3)");
            execute("INSERT INTO a VALUES (10, 1), (11, 3), (12, 2), (0, 1), (20, 1)");
            execute("INSERT INTO b VALUES (20, 1), (21, 1), (11, 3), (12, 5)");
            final String sql = """
                    SELECT o.id, l.v FROM (SELECT * FROM o WHERE test_latched_counter()) o JOIN LATERAL (
                        SELECT a.id v FROM a WHERE a.x = o.x AND a.id > o.id
                        UNION ALL
                        SELECT b.id v FROM b WHERE b.x = o.x AND b.id > o.id
                    ) l ORDER BY 1, 2
                    """;
            final String expected = """
                    id\tv
                    1\t10
                    1\t20
                    1\t20
                    1\t21
                    2\t12
                    3\t11
                    3\t11
                    """;
            try (SqlExecutionContextImpl context = newPlanSplitContext()) {
                final StringSink explained = new StringSink();
                try (RecordCursorFactory explain = select("EXPLAIN " + sql, context); RecordCursor cursor = explain.getCursor(context)) {
                    CursorPrinter.println(cursor, explain.getMetadata(), explained);
                }
                TestUtils.assertContains(explained, "Shared Result #1");
                TestUtils.assertContains(explained, "Shared Read #1");
                try (RecordCursorFactory plan = select(sql, context)) {
                    TestLatchedCounterFunctionFactory.reset(null);
                    try (RecordCursor first = plan.getCursor(context)) {
                        assertPlanSplitCursor(plan, first, expected);
                        Assert.assertEquals(6, TestLatchedCounterFunctionFactory.getCount());
                        try (RecordCursor second = plan.getCursor(context)) {
                            assertPlanSplitCursor(plan, second, expected);
                            Assert.assertEquals(12, TestLatchedCounterFunctionFactory.getCount());
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testPlanSplitDescribedSegmentBuildsAFilterForEachDriver() throws Exception {
        // an execution of a segment the plan describes builds a filter of a pattern over a SYMBOL column for each of its
        // four drivers from one descriptor, and two executions open at once return exact rows
        final StringSink k12Ids = new StringSink();
        k12Ids.put("id\n");
        for (int id = 1; id <= PLAN_SPLIT_T_ROWS; id++) {
            if (id % 5 == 1 || id % 5 == 2) {
                k12Ids.put(id).put('\n');
            }
        }
        final String expectedIds = k12Ids.toString();
        runPlanSplit(4, (engine, compiler, context) -> {
            final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, 4, 1);
            final AtomicInteger instantiations = new AtomicInteger();
            try {
                for (String sql : new String[]{"SELECT id FROM t WHERE k ~ 'k[12]'", "SELECT count() c FROM t WHERE k ~ 'k[12]'"}) {
                    final boolean isDescribed = !sql.contains("count");
                    final String expected = isDescribed ? expectedIds : "c\n8000\n";
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory plan = compiler.compile(sql, context).getRecordCursorFactory()) {
                        engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
                            @Override
                            public void onGenerate() {
                            }

                            @Override
                            public void onInstantiate() {
                                instantiations.incrementAndGet();
                            }
                        });
                        try {
                            final SqlExecutionContextImpl reader = contexts.getQuick(0);
                            // the plan's own execution, the spare, which the second open builds while the first is open, and both again
                            for (int round = 0; round < 2; round++) {
                                try (RecordCursor first = plan.getCursor(reader)) {
                                    instantiations.set(0);
                                    try (RecordCursor second = plan.getCursor(reader)) {
                                        if (round == 0 && isDescribed) {
                                            // the pipeline, the segment, its input and scan, and in each of its five
                                            // drivers the filter and the projection that drops k
                                            Assert.assertEquals(sql, 4 + 2 * 5, instantiations.get());
                                        }
                                        assertPlanSplitCursor(plan, second, expected);
                                    }
                                    assertPlanSplitCursor(plan, first, expected);
                                }
                            }
                        } finally {
                            engine.getBatchTestHooks().setCompileObserver(null);
                        }
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                }
            } finally {
                Misc.freeObjList(contexts);
            }
        });
    }

    @Test
    public void testPlanSplitExplainSamplesTheIndexOfItsOwnExecution() throws Exception {
        // EXPLAIN of a prepared plan whose index read it samples, while a cursor of the plan reads its first execution,
        // takes an execution of its own, which it instantiates, and samples that execution's scan: the cursor reads its
        // rows on, and the sampling leaves no reader open
        assertMemoryLeak(() -> {
            execute("CREATE TABLE priced (ts TIMESTAMP, k SYMBOL INDEX TYPE POSTING, amount LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO priced SELECT timestamp_sequence(0, 100), CASE WHEN x <= 95 THEN 'A' ELSE 'B' END, x FROM long_sequence(100)");
            final BindVariableServiceImpl binds = new BindVariableServiceImpl(configuration);
            binds.setStr(0, "A");
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext(), binds);
                 InstantiationCounts counts = new InstantiationCounts(engine)) {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory plan = select("SELECT amount FROM priced WHERE k = $1", context);
                     RecordCursor active = plan.getCursor(context)) {
                    assertNext(active, 1);
                    final int readers = engine.getBusyReaderCount();
                    counts.take();
                    final BatchExplain explain = new BatchExplain(BatchExplain.LEVEL_TYPICAL);
                    ((BatchRecordCursorFactory) plan.getBaseFactory()).explain(explain, context);
                    final StringSink text = new StringSink();
                    for (int i = 1, n = explain.getLineCount(); i <= n; i++) {
                        text.put(explain.getLine(i)).put('\n');
                    }
                    TestUtils.assertContains(text, "Frame Scan");
                    TestUtils.assertContains(text, "95 of 100 sampled rows, threshold 1/4");
                    TestUtils.assertContains(counts.take(), "generations=0 instantiations=");
                    Assert.assertEquals(readers, engine.getBusyReaderCount());
                    for (int i = 2; i <= 95; i++) {
                        assertNext(active, i);
                    }
                    Assert.assertFalse(active.hasNext());
                }
            }
        });
    }

    @Test
    public void testPlanSplitExplainSkipsTheIndexOfAnEmptyInput() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE priced (ts TIMESTAMP, k SYMBOL INDEX TYPE POSTING, amount LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO priced SELECT timestamp_sequence(0, 100), 'A', x FROM long_sequence(100)");
            final BindVariableServiceImpl binds = new BindVariableServiceImpl(configuration);
            binds.setStr(0, "A");
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext(), binds);
                 InstantiationCounts counts = new InstantiationCounts(engine)) {
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory plan = select("SELECT * FROM (SELECT amount FROM priced WHERE k = $1 LIMIT 3) WHERE 1 = 2", context);
                     RecordCursor active = plan.getCursor(context)) {
                    counts.take();
                    final BatchExplain explain = new BatchExplain(BatchExplain.LEVEL_TYPICAL);
                    ((BatchRecordCursorFactory) plan.getBaseFactory()).explain(explain, context);
                    final StringSink text = new StringSink();
                    for (int i = 1, n = explain.getLineCount(); i <= n; i++) {
                        text.put(explain.getLine(i)).put('\n');
                    }
                    TestUtils.assertContains(text, "Empty Scan");
                    Assert.assertEquals(0, countOccurrences(text, "sampled rows"));
                    Assert.assertEquals(instantiations(0, 0), counts.take());
                    Assert.assertFalse(active.hasNext());
                }
            }
        });
    }

    @Test
    public void testPlanSplitExplainSamplesTheSubqueriesOfItsOwnExecution() throws Exception {
        // EXPLAIN of a prepared plan whose sub-queries read an index it samples, while a cursor of the plan reads its
        // first execution, takes an execution of its own, which instantiates the sub-queries, and samples the scans of
        // those sub-queries: a projection with a direct or nested sub-query, and one whose value two drivers share, which
        // the first of them reads, so that EXPLAIN shows it once; the cursor reads its rows on
        runPlanSplit(2, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE priced (ts TIMESTAMP, k SYMBOL INDEX TYPE POSTING, amount LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                    context);
            engine.execute("INSERT INTO priced SELECT timestamp_sequence(0, 100), CASE WHEN x <= 95 THEN 'A' ELSE 'B' END, x FROM long_sequence(100)",
                    context);
            final String[] queries = {
                    "SELECT x, x < (SELECT amount FROM priced WHERE k = $1 LIMIT 3, 4) l FROM long_sequence(5)",
                    "SELECT x, x < (SELECT x FROM long_sequence(1) WHERE x < (SELECT amount FROM priced WHERE k = $1 LIMIT 3, 4)) l FROM long_sequence(5)",
                    "SELECT amount FROM priced WHERE amount - 90 > (SELECT amount FROM priced WHERE k = $1 LIMIT 3, 4)"
            };
            final String[] expectedRows = {
                    "x\tl\n1\ttrue\n2\ttrue\n3\ttrue\n4\tfalse\n5\tfalse\n",
                    "x\tl\n1\tfalse\n2\tfalse\n3\tfalse\n4\tfalse\n5\tfalse\n",
                    "amount\n95\n96\n97\n98\n99\n100\n"
            };
            final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, 2, 1);
            try (InstantiationCounts counts = new InstantiationCounts(engine)) {
                final SqlExecutionContextImpl reader = contexts.getQuick(0);
                for (int q = 0; q < queries.length; q++) {
                    final String sql = queries[q];
                    final String expected = expectedRows[q];
                    context.getBindVariableService().setStr(0, "A");
                    reader.getBindVariableService().setStr(0, "A");
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory plan = compiler.compile(sql, context).getRecordCursorFactory();
                         RecordCursor active = plan.getCursor(context)) {
                        Assert.assertTrue(active.hasNext());
                        counts.take();
                        final BatchExplain explain = new BatchExplain(BatchExplain.LEVEL_TYPICAL);
                        ((BatchRecordCursorFactory) plan.getBaseFactory()).explain(explain, reader);
                        final StringSink text = new StringSink();
                        for (int i = 1, n = explain.getLineCount(); i <= n; i++) {
                            text.put(explain.getLine(i)).put('\n');
                        }
                        Assert.assertEquals(text.toString(), 1, countOccurrences(text, "Frame Scan"));
                        Assert.assertEquals(text.toString(), 1, countOccurrences(text, "95 of 100 sampled rows, threshold 1/4"));
                        TestUtils.assertContains(counts.take(), "generations=0 instantiations=");
                        active.toTop();
                        assertPlanSplitCursor(plan, active, expected);
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                }
            } finally {
                Misc.freeObjList(contexts);
                engine.execute("DROP TABLE priced", context);
            }
        });
    }

    @Test
    public void testPlanSplitExecutionWithOtherDriversReadsItsSubqueries() throws Exception {
        // a plan prepared with two drivers, which share the value of the sub-query of the scan's predicate, whose index
        // read EXPLAIN samples, executes under contexts of one worker and of four: the first driver reads the sub-query,
        // whatever the number of drivers, so each execution returns exact rows, and EXPLAIN, in an execution of its
        // own, shows and samples the one read
        runPlanSplit(4, (engine, compiler, context) -> {
            engine.execute("CREATE TABLE priced (ts TIMESTAMP, k SYMBOL INDEX TYPE POSTING, amount LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                    context);
            engine.execute("INSERT INTO priced SELECT timestamp_sequence(0, 100), CASE WHEN x <= 95 THEN 'A' ELSE 'B' END, x FROM long_sequence(100)",
                    context);
            final String sql = "SELECT amount FROM priced WHERE amount - 90 > (SELECT amount FROM priced WHERE k = $1 LIMIT 3, 4)";
            final String expected = "amount\n95\n96\n97\n98\n99\n100\n";
            final ObjList<SqlExecutionContextImpl> contexts = new ObjList<>();
            for (int workers : new int[]{2, 1, 4}) {
                final SqlExecutionContextImpl reader = newPlanSplitContexts(engine, workers, 1).getQuick(0);
                reader.getBindVariableService().setStr(0, "A");
                contexts.add(reader);
            }
            try (InstantiationCounts counts = new InstantiationCounts(engine)) {
                final SqlExecutionContextImpl owner = contexts.getQuick(0);
                for (int i = 1; i < contexts.size(); i++) {
                    final SqlExecutionContextImpl reader = contexts.getQuick(i);
                    // the plan's own execution is open, so EXPLAIN instantiates an execution under the reader's context,
                    // which the reader's open then takes
                    try (RecordCursorFactory plan = compiler.compile(sql, owner).getRecordCursorFactory(); RecordCursor active = plan.getCursor(owner)) {
                        counts.take();
                        final BatchExplain explain = new BatchExplain(BatchExplain.LEVEL_TYPICAL);
                        ((BatchRecordCursorFactory) plan.getBaseFactory()).explain(explain, reader);
                        final StringSink text = new StringSink();
                        for (int line = 1, n = explain.getLineCount(); line <= n; line++) {
                            text.put(explain.getLine(line)).put('\n');
                        }
                        Assert.assertEquals(text.toString(), 1, countOccurrences(text, "Subquery #"));
                        Assert.assertEquals(text.toString(), 1, countOccurrences(text, "95 of 100 sampled rows, threshold 1/4"));
                        assertPlanSplitRows(plan, reader, expected);
                        TestUtils.assertContains(counts.take(), "generations=0 instantiations=");
                        assertPlanSplitCursor(plan, active, expected);
                    }
                }
            } finally {
                Misc.freeObjList(contexts);
                engine.execute("DROP TABLE priced", context);
            }
        });
    }

    @Test
    public void testPlanSplitFailedInstantiationOfParallelSegmentsLeaksNothing() throws Exception {
        // a failure at each descriptor that a later execution of a described plan instantiates, the scan, each driver's
        // filter and projection, the segment, the LIMIT and the pipeline over four drivers, fails that open only, leaks
        // nothing, and the plan serves the next open
        final StringSink q1Exp = new StringSink();
        q1Exp.put("a\tb\n");
        for (int id = 2; id <= PLAN_SPLIT_T_ROWS; id += 100) {
            final long a = id + 1L;
            q1Exp.put(a).put('\t').put(a * 2L).put('\n');
        }
        final String[] queries = {
                "SELECT id, v * 2 w FROM t WHERE k ~ 'k[12]' AND v > 90 LIMIT -3",
                "SELECT id + 1 a, a * 2 b FROM t WHERE k = 'k2' AND v < 3"
        };
        final String[] expectedRows = {
                "id\tw\n19992\t184.0\n19996\t192.0\n19997\t194.0\n",
                q1Exp.toString()
        };
        runPlanSplit(4, (engine, compiler, context) -> {
            final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, 4, 2);
            try {
                for (int q = 0; q < queries.length; q++) {
                    final String sql = queries[q];
                    final String expected = expectedRows[q];
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (InstantiationCounts counts = new InstantiationCounts(engine);
                         RecordCursorFactory plan = compiler.compile(sql, context).getRecordCursorFactory();
                         RecordCursor first = plan.getCursor(contexts.getQuick(0))) {
                        counts.take();
                        int failures = 0;
                        for (int failAt = 1; ; failAt++) {
                            counts.failAt(failAt);
                            try (RecordCursor second = plan.getCursor(contexts.getQuick(1))) {
                                counts.failAt(0);
                                assertPlanSplitCursor(plan, second, expected);
                                break;
                            } catch (CairoException e) {
                                TestUtils.assertContains(sql, e.getFlyweightMessage(), "injected instantiation failure");
                                Assert.assertNull(contexts.getQuick(1).getMemoryTracker());
                                failures++;
                            }
                        }
                        // the pipeline, the segment, its scan, the stages of its four drivers and the LIMIT or none
                        Assert.assertTrue(sql, failures >= 7);
                        TestUtils.assertContains(sql, counts.take(), "generations=0 ");
                        assertPlanSplitCursor(plan, first, expected);
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                }
            } finally {
                Misc.freeObjList(contexts);
            }
        });
    }

    @Test
    public void testPlanSplitExtractingScanInstantiatesConcurrently() throws Exception {
        // a plan whose scan extracts its runtime intervals again for each execution, as a scan whose runtime intervals
        // keep no template does under the test hook, see BatchTestHooks#setIntervalTemplatesDeclined, instantiates
        // three opens at once beside the plan's own under no lock: each instantiation waits inside it until the other
        // two are inside theirs, none generates the plan, and each execution returns the ids in order
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x id, (x % 100)::DOUBLE v, (x * 1_000_000)::TIMESTAMP ts FROM long_sequence(5_000)) TIMESTAMP(ts)");
            final StringSink rows = new StringSink();
            rows.put("id\n");
            for (long id = 98; id < 4_000; id += id % 100 == 98 ? 1 : 99) {
                rows.put(id).put('\n');
            }
            final ObjList<SqlExecutionContextImpl> contexts = new ObjList<>();
            try {
                for (int i = 0; i < 4; i++) {
                    contexts.add(newPlanSplitContext());
                }
                final RecordCursorFactory compiled;
                engine.getBatchTestHooks().setIntervalTemplatesDeclined(true);
                try {
                    compiled = select("SELECT id FROM t WHERE ts < dateadd('y', 1, now()) AND v > 97 AND id < 4_000", contexts.getQuick(0));
                } finally {
                    engine.getBatchTestHooks().setIntervalTemplatesDeclined(false);
                }
                try (RecordCursorFactory plan = compiled; PlanSplitCounts counts = new PlanSplitCounts(engine)) {
                    counts.overlapInstantiations(contexts.size() - 1);
                    assertPlanSplitRowsConcurrently(plan, contexts, rows.toString());
                    Assert.assertEquals(contexts.size() - 1, counts.overlapInstantiations(0));
                    Assert.assertEquals(counts(0) + " classes=0 programs=0", counts.take());
                }
            } finally {
                Misc.freeObjList(contexts);
            }
        });
    }

    @Test
    public void testPlanSplitPlanClosedWhileAnExecutionInstantiates() throws Exception {
        // the plan closes on another thread while a later execution instantiates from its descriptors, and the close
        // returns at once: the instantiation holds its own reference on the descriptors, so it finishes over
        // descriptors the close did not free, its filter takes a reference of its own on the plan's program and runs it,
        // and the instantiation frees the descriptors as it ends. The closed plan opens nothing more, and the program
        // lives until the last execution that runs it closes. An instantiation
        // that fails after the close frees what it built and the descriptors as well
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x id, (x % 100)::DOUBLE v FROM long_sequence(5_000))");
            try (SqlExecutionContextImpl left = newPlanSplitContext(); SqlExecutionContextImpl right = newPlanSplitContext();
                 ExecutorService opener = Executors.newSingleThreadExecutor()) {
                for (boolean isFailing : new boolean[]{false, true}) {
                    final RecordCursorFactory plan = select("SELECT id FROM t WHERE v > 97 AND id < 4_000", left);
                    try (RecordCursor first = plan.getCursor(left)) {
                        assertNext(first, 98);
                        final CountDownLatch inside = new CountDownLatch(1);
                        final CountDownLatch closed = new CountDownLatch(1);
                        final AtomicInteger instantiations = new AtomicInteger();
                        engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
                            @Override
                            public void onGenerate() {
                            }

                            @Override
                            public void onInstantiate() {
                                final int instantiation = instantiations.incrementAndGet();
                                if (instantiation == 1) {
                                    inside.countDown();
                                    try {
                                        Assert.assertTrue(closed.await(30, TimeUnit.SECONDS));
                                    } catch (InterruptedException e) {
                                        throw new AssertionError(e);
                                    }
                                } else if (isFailing && instantiation == 2) {
                                    throw CairoException.nonCritical().put("injected instantiation failure");
                                }
                            }
                        });
                        final Future<RecordCursor> second;
                        try {
                            second = opener.submit(() -> plan.getCursor(right));
                            Assert.assertTrue(inside.await(30, TimeUnit.SECONDS));
                            final Thread closer = new Thread(plan::close);
                            closer.start();
                            closer.join(10_000);
                            final boolean isClosing = closer.isAlive();
                            closed.countDown();
                            closer.join();
                            Assert.assertFalse("the close waited for the instantiation", isClosing);
                            if (isFailing) {
                                try {
                                    second.get(30, TimeUnit.SECONDS).close();
                                    Assert.fail("the instantiation succeeded");
                                } catch (ExecutionException e) {
                                    TestUtils.assertContains(e.getCause().getMessage(), "injected instantiation failure");
                                }
                            }
                        } finally {
                            engine.getBatchTestHooks().setCompileObserver(null);
                        }
                        if (!isFailing) {
                            try (RecordCursor cursor = second.get(30, TimeUnit.SECONDS)) {
                                assertNext(cursor, 98);
                                assertRemainingIds(cursor, 99);
                            }
                        }
                        Assert.assertThrows(IllegalStateException.class, () -> plan.getCursor(right));
                        assertRemainingIds(first, 99);
                    }
                }
            }
        });
    }

    @Test
    public void testPlanSplitJoinShapes() throws Exception {
        // a plan of the join families instantiates each execution after its first from its descriptors, which
        // generates nothing, compiles nothing and builds no program, and each execution returns exact rows, with
        // its own parameter value, after toTop, new data and compiler reuse, at one driver and at four, the count-only
        // probe's partial aggregates as many as each execution's drivers; a plan whose table changed its structure
        // fails each open with the out-of-date error, on which the caller compiles again
        for (int workers : new int[]{1, 4}) {
            final int drivers = workers;
            runPlanSplit(workers, (engine, compiler, context) -> {
                createJoinTables(engine, context);
                final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, drivers, 3);
                try {
                    for (int shape = 0; shape < PLAN_SPLIT_JOIN_SHAPES.length; shape++) {
                        assertJoinShape(engine, compiler, context, contexts, PLAN_SPLIT_JOIN_SHAPES[shape], shape, drivers);
                    }
                } finally {
                    Misc.freeObjList(contexts);
                    dropJoinTables(engine, context);
                }
            });
        }
    }

    @Test
    public void testPlanSplitFailedJoinInstantiationLeaksNothing() throws Exception {
        // a failure at each descriptor that the first execution of a plan of the join families instantiates, in the
        // session that compiles the plan, fails the compilation, and at each descriptor a later execution instantiates
        // fails that open only: neither leaks, and the plan, compiled again, serves the next open, at one driver and at
        // four
        for (int workers : new int[]{1, 4}) {
            final int drivers = workers;
            runPlanSplit(workers, (engine, compiler, context) -> {
                createJoinTables(engine, context);
                final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, drivers, 2);
                try {
                    for (PlanSplitJoinShape shape : PLAN_SPLIT_JOIN_SHAPES) {
                        try {
                            assertInstantiationFailuresLeakNothing(compiler, context, contexts, shape.sql);
                        } catch (AssertionError e) {
                            throw new AssertionError(shape.sql + ", workers " + drivers, e);
                        }
                    }
                } finally {
                    Misc.freeObjList(contexts);
                    dropJoinTables(engine, context);
                }
            });
        }
    }

    @Test
    public void testPlanSplitConcurrentDriverCounts() throws Exception {
        // on a pool of four workers, each shape's plan, prepared for a context of four workers, opens for contexts of
        // four, two and one at once, and their cursors read by turns, a barrier between turns: the plan's own execution
        // serves four, and the open for each other context instantiates an execution whose parallel segments run that
        // context's drivers, which the exchange evidence of each execution counts, while a plan the description made
        // serial runs one driver for any context; each returns exact rows. An idle execution serves only an open of
        // its drivers: once the three close, the plan keeps its own execution and the spare of two, which serve their
        // contexts again, and an open for one instantiates another. A plan prepared for two workers runs four drivers
        // for a context of four, and one prepared for one worker stays serial
        runPlanSplit(4, (engine, compiler, context) -> {
            createJoinTables(engine, context);
            final ObjList<String> shapes = new ObjList<>();
            for (PlanSplitShape shape : PLAN_SPLIT_SHAPES) {
                shapes.add(shape.sql);
            }
            for (PlanSplitShape shape : PLAN_SPLIT_AGGREGATE_ORDERED_SHAPES) {
                shapes.add(shape.sql);
            }
            for (PlanSplitJoinShape shape : PLAN_SPLIT_JOIN_SHAPES) {
                shapes.add(shape.sql);
            }
            final int[] workerCounts = {4, 2, 1};
            final ObjList<SqlExecutionContextImpl> contexts = new ObjList<>(workerCounts.length);
            final QueryEngine previousEngine = context.getQueryEngine();
            try {
                for (int workerCount : workerCounts) {
                    contexts.addAll(newPlanSplitContexts(engine, workerCount, 1));
                }
                context.getBindVariableService().setLong(0, 50);
                for (int i = 0; i < contexts.size(); i++) {
                    contexts.getQuick(i).getBindVariableService().setLong(0, 50);
                }
                int parallel = 0;
                for (int i = 0, n = shapes.size(); i < n; i++) {
                    final String sql = shapes.getQuick(i);
                    try {
                        final String expected = comparableRows(sql, printSerialBatchRows(engine, compiler, context, sql));
                        // the hash join over a filtered scan instantiates the pipeline, the segment whose drivers filter the
                        // scan and probe with its rows, that segment's input and scan, the build, the pipeline, segment,
                        // input and scan the build reads, and of each driver the filter, the probe and the projection
                        final IntList instantiations = new IntList();
                        if (sql.equals(PLAN_SPLIT_JOIN_SHAPES[0].sql)) {
                            for (int workerCount : workerCounts) {
                                instantiations.add(9 + 3 * (workerCount + 1));
                            }
                        }
                        final int prepared = assertDriversFollowEachContext(compiler, context, contexts, workerCounts, instantiations, sql, expected);
                        if (i < 3) {
                            // a filter, a keyed aggregate and a hash join run their scans in parallel drivers, those of
                            // four workers and that of the query's thread
                            Assert.assertEquals(5, prepared);
                        }
                        if (prepared > 1) {
                            parallel++;
                        }
                        for (int c = 1; c < contexts.size(); c++) {
                            assertDriversOfFewerPrepared(compiler, contexts.getQuick(c), contexts.getQuick(0), sql, expected);
                        }
                    } catch (AssertionError e) {
                        throw new AssertionError(sql, e);
                    }
                }
                Assert.assertTrue(parallel + " of " + shapes.size() + " shapes ran parallel segments", parallel > shapes.size() / 2);
            } finally {
                context.setQueryEngine(previousEngine);
                Misc.freeObjList(contexts);
                dropJoinTables(engine, context);
            }
        });
    }

    @Test
    public void testPlanSplitOuterCrossGateFollowsEachExecution() throws Exception {
        // the OUTER CROSS step after a RIGHT join opens the RIGHT join's master behind a gate, which each execution
        // builds, and sets from the rows of the OUTER CROSS step's build input: three executions at once, whose parameter
        // empties that input for one of them, instantiate from the plan's descriptors and each returns exact rows,
        // at one driver and at four
        for (int workers : new int[]{1, 4}) {
            final int drivers = workers;
            runPlanSplit(workers, (engine, compiler, context) -> {
                createJoinTables(engine, context);
                final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, drivers, 3);
                try {
                    final String sql = "SELECT u.w, y.c, t.id FROM u CROSS JOIN (SELECT * FROM y WHERE c < $1 * 10) y RIGHT JOIN t ON u.k = t.k "
                            + "WHERE t.id % 1_000 < $1";
                    final long[] parameters = {10, 20, 30};
                    final ObjList<String> expected = new ObjList<>();
                    for (int i = 0; i < contexts.size(); i++) {
                        final long p = parameters[i];
                        contexts.getQuick(i).getBindVariableService().setLong(0, p);
                        // u has (k1,10)..(k4,40); y WHERE c < p*10 has c in {100, 200, 300} < p*10
                        final int yCount = p <= 10 ? 0 : p <= 20 ? 1 : 2;
                        final StringSink rows = new StringSink();
                        rows.put("w\tc\tid\n");
                        for (int id = 1; id <= PLAN_SPLIT_T_ROWS; id++) {
                            if (id % 1_000 >= p) {
                                continue;
                            }
                            final int ki = id % 5;
                            if (yCount == 0 || ki == 0) {
                                rows.put("null\tnull\t").put(id).put('\n');
                            } else {
                                final long w = ki * 10L;
                                for (int yi = 1; yi <= yCount; yi++) {
                                    rows.put(w).put('\t').put(yi * 100L).put('\t').put(id).put('\n');
                                }
                            }
                        }
                        expected.add(sortedRows(rows));
                    }
                    final QueryEngine previousEngine = context.getQueryEngine();
                    context.getBindVariableService().setLong(0, parameters[0]);
                    context.setQueryEngine(QueryEngine.BATCH);
                    try (PlanSplitCounts counts = new PlanSplitCounts(engine);
                         RecordCursorFactory plan = compiler.compile(sql, context).getRecordCursorFactory()) {
                        for (int round = 0; round < 2; round++) {
                            counts.take();
                            assertPlanSplitRowsConcurrently(plan, contexts, expected, false);
                            TestUtils.assertContains("round " + round, counts.take(), counts(0) + " classes=0 programs=0");
                        }
                    } finally {
                        context.setQueryEngine(previousEngine);
                    }
                } finally {
                    Misc.freeObjList(contexts);
                    dropJoinTables(engine, context);
                }
            });
        }
    }

    @Test
    public void testPlanSplitWaitingJoinResidualFollowsEachExecution() throws Exception {
        // a join whose ON condition waits for WAL, which its probe evaluates on one driver: a later execution of its plan
        // instantiates without reading its LIMIT bound or registering a wait, and resumes from every pending step of
        // its open and its pipeline to exact rows; and the executions after the first instantiate from the
        // descriptors and return exact rows after toTop, new data, new parameter values and compiler reuse, at one
        // driver and at four
        assertMemoryLeak(() -> {
            createPlanSplitTables(engine, sqlExecutionContext);
            execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            // the pipeline, segment, input and scan of each side, the build of the slave's, and in the pipeline of the
            // master's the probe, the projection and the LIMIT
            assertInstantiationIsInert("SELECT t.id, u.w FROM t LEFT JOIN u ON t.k = u.k AND (t.id = 1 OR wait_wal_table('waiting')) LIMIT $1", 12, """
                    id\tw
                    1\t10
                    2\t20
                    3\t30
                    """);
            final PlanSplitJoinShape shape = new PlanSplitJoinShape(PLAN_SPLIT_WAITING_JOIN, true);
            for (int workers : new int[]{1, 4}) {
                final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, workers, 3);
                try (SqlCompiler compiler = engine.getSqlCompiler()) {
                    assertJoinShape(engine, compiler, sqlExecutionContext, contexts, shape, workers, workers);
                } finally {
                    Misc.freeObjList(contexts);
                }
            }
        });
    }

    /**
     * Binds {@code parameters}, the LONG, STRING and LONG parameters of the UPDATEs of testPlanSplitUpdateExecutedTwice,
     * in the contexts of the batch engine.
     */
    private static void appendLongs(RecordCursor cursor, StringSink sink) {
        while (cursor.hasNext()) {
            sink.put(cursor.getRecord().getLong(0)).put(' ');
        }
        sink.put('\n');
    }

    private static void bindUpdate(Object[] parameters, SqlExecutionContext batch, SqlExecutionContext reader) throws SqlException {
        for (SqlExecutionContext context : new SqlExecutionContext[]{batch, reader}) {
            context.getBindVariableService().setLong(0, (Long) parameters[0]);
            context.getBindVariableService().setStr(1, (String) parameters[1]);
            context.getBindVariableService().setLong(2, (Long) parameters[2]);
        }
    }

    private static void applyUpdate(UpdateOperation operation, SqlExecutionContext context) {
        operation.withContext(context);
        try (TableWriterAPI writer = engine.getTableWriterAPI(operation.getTableToken(), "test")) {
            writer.apply(operation);
        }
    }

    /**
     * Prints the rows of a new execution of {@code plan} under {@code context} into {@code rows}, polled under a
     * task-wait sink that arms each wait a poll returns pending with and applies the WAL, which fires it; returns how
     * many times it waited. A wait that waited in place, which no WAL apply ends, fails the test by its timeout.
     */
    private static int suspendedRows(RecordCursorFactory plan, SqlExecutionContext context, StringSink rows) throws Exception {
        final AtomicReference<TaskWait> registered = new AtomicReference<>();
        int waits = 0;
        try (RecordCursor cursor = plan.getCursor(context)) {
            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, registered::set));
            CursorPrinter.println(plan.getMetadata(), rows);
            for (ResultBatch.Status status; (status = result.poll()) != ResultBatch.Status.END; ) {
                if (status == ResultBatch.Status.PENDING) {
                    final TaskWait wait = registered.getAndSet(null);
                    Assert.assertNotNull(wait);
                    final CountDownLatch fired = new CountDownLatch(1);
                    wait.arm(fired::countDown);
                    waits++;
                    drainWalQueue();
                    Assert.assertTrue("wait did not fire", fired.await(5, TimeUnit.SECONDS));
                    continue;
                }
                if (status == ResultBatch.Status.FAILED) {
                    throw result.getFailure();
                }
                while (result.remaining() > 0) {
                    CursorPrinter.println(result.nextRow(), plan.getMetadata(), rows);
                }
            }
        }
        return waits;
    }

    /**
     * The message and the position of a failure, as a client reads them.
     */
    private static String failure(Throwable th) {
        return th instanceof FlyweightMessageContainer container ? container.getFlyweightMessage() + " @" + container.getPosition() : th.toString();
    }

    private static int countOccurrences(CharSequence text, String term) {
        int count = 0;
        for (int i = Chars.indexOf(text, 0, text.length(), term); i >= 0; i = Chars.indexOf(text, i + 1, text.length(), term)) {
            count++;
        }
        return count;
    }

    private static long frameRows(PageFrameCursor frames) {
        long rows = 0;
        PageFrame frame;
        while ((frame = frames.next()) != null) {
            rows += frame.getPartitionHi() - frame.getPartitionLo();
        }
        return rows;
    }

    /**
     * Opens one cursor of {@code plan} on each context on threads of its own, asserts that the query registry lists
     * them all while they are open at once, then reads each to its end; returns the scan each cursor read.
     */
    private static ObjList<TableScan> readConcurrently(RecordCursorFactory plan, ObjList<SqlExecutionContextImpl> contexts, String sql) throws Exception {
        final int n = contexts.size();
        final CyclicBarrier opened = new CyclicBarrier(n);
        final CyclicBarrier counted = new CyclicBarrier(n);
        final ObjList<TableScan> scans = new ObjList<>(n);
        scans.setPos(n);
        try (ExecutorService threads = Executors.newFixedThreadPool(n)) {
            final ObjList<Future<Void>> results = new ObjList<>(n);
            for (int i = 0; i < n; i++) {
                final int index = i;
                results.add(threads.submit(() -> {
                    try (RecordCursor cursor = plan.getCursor(contexts.getQuick(index))) {
                        final TableScan scan = Objects.requireNonNull(ResultBatch.of(cursor)).getProjectionScan();
                        // explicit reads have no frames for the rows to project
                        Assert.assertEquals(isExplicitRead(), scan == null);
                        scans.setQuick(index, scan);
                        opened.await(30, TimeUnit.SECONDS);
                        for (int other = 0; other < n && scan != null; other++) {
                            if (other != index) {
                                Assert.assertNotSame(scans.getQuick(other), scan);
                            }
                        }
                        Assert.assertEquals(n, registeredExecutions(sql));
                        counted.await(30, TimeUnit.SECONDS);
                        for (int id = 1; id <= PLAN_SPLIT_T_ROWS; id++) {
                            assertNext(cursor, id);
                        }
                        Assert.assertFalse(cursor.hasNext());
                    }
                    return null;
                }));
            }
            for (int i = 0; i < n; i++) {
                results.getQuick(i).get(60, TimeUnit.SECONDS);
            }
        }
        return scans;
    }

    /**
     * The executions of {@code sql} the query registry lists.
     */
    private static int registeredExecutions(String sql) {
        final LongList ids = new LongList();
        engine.getQueryRegistry().getEntryIds(ids);
        int count = 0;
        for (int i = 0, n = ids.size(); i < n; i++) {
            final QueryRegistry.Entry entry = engine.getQueryRegistry().getEntry(ids.getQuick(i));
            if (entry != null && Chars.equals(sql, entry.getQuery())) {
                count++;
            }
        }
        return count;
    }

    private static Void readOnWorker(RecordCursorFactory plan, CyclicBarrier ready) throws Exception {
        try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext())) {
            context.setQueryEngine(QueryEngine.BATCH);
            ready.await(10, TimeUnit.SECONDS);
            try (RecordCursor cursor = plan.getCursor(context)) {
                ready.await(10, TimeUnit.SECONDS);
                for (int i = 1; i <= 4099; i++) {
                    assertNext(cursor, i);
                }
                Assert.assertFalse(cursor.hasNext());
            }
            Assert.assertNull(context.getMemoryTracker());
        }
        return null;
    }

    /**
     * Asserts what testPlanSplitDescribedShapes states for each of {@code shapes}, plans that read a LONG
     * parameter over the tables of createPlanSplitTables and createDescribedTables.
     */
    private static void assertDescribedShapes(String[] shapes) throws Exception {
        for (int workers : new int[]{1, 4}) {
            final int drivers = workers;
            runPlanSplit(workers, (engine, compiler, context) -> {
                createDescribedTables(engine, context);
                final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, drivers, 3);
                try {
                    for (int shape = 0; shape < shapes.length; shape++) {
                        final String sql = shapes[shape];
                        final String table = sql.contains(" FROM ti ") ? "ti" : sql.contains(" FROM tp ") ? "tp" : "t";
                        try {
                            assertDescribedShape(engine, compiler, context, contexts, sql, table, shape);
                        } catch (AssertionError e) {
                            throw new AssertionError(sql + ", workers " + drivers, e);
                        }
                    }
                } finally {
                    Misc.freeObjList(contexts);
                    engine.execute("DROP TABLE ti", context);
                    engine.execute("DROP TABLE tp", context);
                }
            });
        }
    }

    /**
     * Asserts that a later execution of {@code sql}, which instantiates {@code instantiations} descriptors, reads no
     * LIMIT bound and registers no wait as it instantiates, and resumes from every pending step to {@code explicitExpected}
     * (or to fresh serial batch rows validated independently when null), see testPlanSplitInstantiationIsInert.
     */
    private static void assertInstantiationIsInert(String sql, int instantiations, @Nullable String explicitExpected) throws Exception {
        assertInstantiationIsInert(sql, instantiations, false, explicitExpected);
    }

    /**
     * {@code isFiredAtArm}: each injected wait fires as it is armed, as a sub-query that a step reads without a task-wait
     * sink of its own waits for its open in place, rather than when the consumer polls again.
     */
    private static void assertInstantiationIsInert(String sql, int instantiations, boolean isFiredAtArm, @Nullable String explicitExpected) throws Exception {
        final AtomicInteger reads = new AtomicInteger();
        final BindVariableServiceImpl variables = new BindVariableServiceImpl(configuration) {
            private final Function value = new LongConstant(3) {
                @Override
                public long getLong(Record rec) {
                    reads.incrementAndGet();
                    return super.getLong(rec);
                }
            };

            @Override
            public Function getFunction(int index) {
                return index == 0 ? value : super.getFunction(index);
            }
        };
        variables.setLong(0, 3);
        bindVariableService.setLong(0, 3);
        final String expected;
        if (explicitExpected != null) {
            expected = explicitExpected;
        } else {
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                expected = printSerialBatchRows(engine, compiler, sqlExecutionContext, sql);
            }
            // Independently validate SELECT DISTINCT k, max(v) OVER (PARTITION BY k) m FROM t LIMIT 3
            final String[] lines = expected.split("\n");
            Assert.assertEquals("k\tm", lines[0]);
            Assert.assertEquals(3, lines.length - 1);
            final TreeSet<String> seenKeys = new TreeSet<>();
            for (int row = 1; row < lines.length; row++) {
                final String[] cols = lines[row].split("\t");
                Assert.assertTrue("duplicate key in DISTINCT: " + cols[0], seenKeys.add(cols[0]));
                final int ki = Integer.parseInt(cols[0].substring(1));
                Assert.assertTrue(ki >= 0 && ki < 5);
                Assert.assertEquals(95.0 + ki, Double.parseDouble(cols[1]), 0.0);
            }
        }
        final AllowAllSecurityContext denying = new AllowAllSecurityContext() {
            @Override
            public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
                authorizeSelectOnAnyColumn(tableToken);
            }

            @Override
            public void authorizeSelectOnAnyColumn(TableToken tableToken) {
                throw CairoException.nonCritical().put("permission denied");
            }
        };
        final BindVariableServiceImpl ownerVariables = new BindVariableServiceImpl(configuration);
        ownerVariables.setLong(0, 3);
        try (SqlExecutionContextImpl owner = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext(), ownerVariables);
             SqlExecutionContextImpl denied = new SqlExecutionContextImpl(engine, 0).with(denying, variables);
             SqlExecutionContextImpl reader = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext(), variables)) {
            owner.setQueryEngine(QueryEngine.BATCH);
            denied.setQueryEngine(QueryEngine.BATCH);
            reader.setQueryEngine(QueryEngine.BATCH);
            try (InstantiationCounts counts = new InstantiationCounts(engine);
                 RecordCursorFactory plan = select(sql, owner);
                 RecordCursor first = plan.getCursor(owner)) {
                counts.take();
                // a wait registered outside the steps of an open would reach this sink
                final TaskWait.Sink previous = TaskWait.enter(wait -> Assert.fail("a wait registered outside the open"));
                try {
                    TestUtils.assertContains(Assert.assertThrows(CairoException.class, () -> plan.getCursor(denied)).getFlyweightMessage(),
                            "permission denied");
                } finally {
                    TaskWait.enter(previous);
                }
                Assert.assertEquals(instantiations(0, instantiations), counts.take());
                Assert.assertEquals(0, reads.get());
                final ConcurrentLinkedQueue<Runnable> wakes = new ConcurrentLinkedQueue<>();
                final IdentityHashMap<Object, IntHashSet> paused = new IdentityHashMap<>();
                final AtomicInteger openWaits = new AtomicInteger();
                final AtomicInteger pipelineWaits = new AtomicInteger();
                engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
                    synchronized (paused) {
                        if (!paused.computeIfAbsent(pipeline != null ? pipeline : sink, key -> new IntHashSet()).add(stage + 1)) {
                            return;
                        }
                    }
                    (pipeline == null ? openWaits : pipelineWaits).incrementAndGet();
                    sink.accept(new InjectedWait(wakes, isFiredAtArm));
                    throw QueryPendingException.INSTANCE;
                });
                try (RecordCursor second = plan.getCursor(reader)) {
                    Assert.assertEquals(instantiations(0, 0), counts.take());
                    final ResultBatch result = Objects.requireNonNull(ResultBatch.of(second, wait -> {
                    }));
                    final StringSink actual = new StringSink();
                    CursorPrinter.println(plan.getMetadata(), actual);
                    for (ResultBatch.Status status; (status = result.poll()) != ResultBatch.Status.END; ) {
                        if (status == ResultBatch.Status.FAILED) {
                            throw result.getFailure();
                        }
                        for (Runnable wake; (wake = wakes.poll()) != null; ) {
                            wake.run();
                        }
                        while (result.remaining() > 0) {
                            CursorPrinter.println(result.nextRow(), plan.getMetadata(), actual);
                        }
                    }
                    TestUtils.assertEquals(expected, actual);
                    Assert.assertTrue(openWaits.get() > 0);
                    Assert.assertTrue(pipelineWaits.get() > 0);
                    // the LIMIT reads its bound, and so do DISTINCT (which stops at that many groups) and indexed LIMIT (IndexScan.isBrief)
                    Assert.assertEquals(sql.contains("DISTINCT") || sql.contains("FROM tsm WHERE k IN") ? 2 : 1, reads.get());
                } finally {
                    engine.getBatchTestHooks().setPendingInjection(null);
                }
                assertPlanSplitCursor(plan, first, expected);
            }
        }
    }

    /**
     * Asserts that a failure at each descriptor that the first execution of {@code sql}, which reads a LONG parameter,
     * instantiates fails the compilation, and that one at each descriptor that a later execution on the second of
     * {@code contexts} instantiates, while the plan's own execution on the first is open, fails that open only; neither
     * leaks, and the plan serves the next open with exact rows.
     */
    private static void assertInstantiationFailuresLeakNothing(SqlCompiler compiler, SqlExecutionContext context,
                                                               ObjList<SqlExecutionContextImpl> contexts, String sql) throws Exception {
        context.getBindVariableService().setLong(0, 10);
        for (int i = 0; i < contexts.size(); i++) {
            contexts.getQuick(i).getBindVariableService().setLong(0, 10);
        }
        final boolean isOrdered = hasOrder(sql);
        final String expected = comparableRows(sql, printSerialBatchRows(context.getCairoEngine(), compiler, context, sql));
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (InstantiationCounts counts = new InstantiationCounts(context.getCairoEngine())) {
            int failures = 0;
            for (int failAt = 1; ; failAt++) {
                counts.failAt(failAt);
                try (RecordCursorFactory plan = compiler.compile(sql, context).getRecordCursorFactory()) {
                    counts.failAt(0);
                    assertPlanSplitRows(plan, contexts.getQuick(0), expected, isOrdered);
                    break;
                } catch (CairoException e) {
                    TestUtils.assertContains(sql, e.getFlyweightMessage(), "injected instantiation failure");
                    failures++;
                }
            }
            Assert.assertTrue(sql, failures > 0);
            failures = 0;
            try (RecordCursorFactory plan = compiler.compile(sql, context).getRecordCursorFactory();
                 RecordCursor first = plan.getCursor(contexts.getQuick(0))) {
                for (int failAt = 1; ; failAt++) {
                    counts.failAt(failAt);
                    try (RecordCursor second = plan.getCursor(contexts.getQuick(1))) {
                        counts.failAt(0);
                        assertPlanSplitCursor(plan, second, expected, isOrdered);
                        break;
                    } catch (CairoException e) {
                        TestUtils.assertContains(sql, e.getFlyweightMessage(), "injected instantiation failure");
                        Assert.assertNull(contexts.getQuick(1).getMemoryTracker());
                        failures++;
                    }
                }
                Assert.assertTrue(sql, failures > 0);
                assertPlanSplitCursor(plan, first, expected, isOrdered);
            }
            Assert.assertNull(contexts.getQuick(0).getMemoryTracker());
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * Asserts that the executions of the plan of {@code joinShape} after its first instantiate from its descriptors,
     * that each returns exact rows for its own parameter value,
     * after toTop, new data and compiler reuse, and that each open fails with the out-of-date error once a table of the
     * plan changed its structure, see testPlanSplitJoinShapes; {@code shape} numbers the rows the assertion
     * inserts and the column it adds, and {@code drivers} names the workers of {@code contexts} in a failure.
     */
    private static void assertJoinShape(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context,
                                        ObjList<SqlExecutionContextImpl> contexts, PlanSplitJoinShape joinShape, int shape, int drivers)
            throws Exception {
        final String sql = joinShape.sql;
        try (PlanSplitCounts counts = new PlanSplitCounts(engine)) {
            context.getBindVariableService().setLong(0, 10);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final RecordCursorFactory plan;
            try {
                plan = compiler.compile(sql, context).getRecordCursorFactory();
            } finally {
                context.setQueryEngine(previousEngine);
            }
            String step3First = null;
            try (plan) {
                final long[][] parameters = {{10, 20, 30}, {10, 20, 30}, {40, 60, 80}, {40, 60, 80}};
                for (int step = 0; step < parameters.length; step++) {
                    if (step == 1) {
                        final long first = 20_001 + 1_000L * shape;
                        engine.execute("INSERT INTO t (id, k, v, ts) SELECT x + " + first + ", ('k' || (x % 7))::SYMBOL, (x % 50)::DOUBLE, "
                                + "((x + " + first + ") * 1_000_000)::TIMESTAMP FROM long_sequence(1_000)", context);
                    } else if (step == 3) {
                        try (RecordCursorFactory other = compiler.compile("SELECT 'str' value, 1.5 d FROM long_sequence(2)", context).getRecordCursorFactory();
                             RecordCursor cursor = other.getCursor(context)) {
                            Assert.assertTrue(cursor.hasNext());
                            TestUtils.assertEquals("str", cursor.getRecord().getStrA(0));
                        }
                    }
                    for (int i = 0; i < contexts.size(); i++) {
                        contexts.getQuick(i).getBindVariableService().setLong(0, parameters[step][i]);
                    }
                    counts.take();
                    final ObjList<String> actual = readPlanSplitRowsConcurrently(plan, contexts, true);
                    final String executed = counts.take();
                    if (joinShape.isDescribed) {
                        TestUtils.assertContains(sql + ", step " + step, executed, counts(0) + " classes=0 programs=0");
                    } else {
                        // the first round builds the two executions the plan's own does not serve, a later one the third
                        TestUtils.assertContains(sql + ", step " + step, executed, "generations=" + (step == 0 ? 2 : 1) + " ");
                        TestUtils.assertContains(sql + ", step " + step, executed, " classes=0");
                    }
                    for (int i = 0; i < contexts.size(); i++) {
                        final long param = parameters[step][i];
                        context.getBindVariableService().setLong(0, param);
                        final String expected = printSerialBatchRows(engine, compiler, context, sql);
                        TestUtils.assertEquals(sql + ", step " + step + ", ctx " + i, expected, actual.getQuick(i));
                        if (shape == 0 && sql.equals(PLAN_SPLIT_JOIN_SHAPES[0].sql)) {
                            final StringSink ref = new StringSink();
                            ref.put("id\tw\n");
                            for (int id = 1; id <= PLAN_SPLIT_T_ROWS; id++) {
                                final int ki = id % 5;
                                if (id % 1_000 < param && ki != 0) {
                                    ref.put(id).put('\t').put(ki * 10L).put('\n');
                                }
                            }
                            if (step >= 1) {
                                for (int x = 1; x <= 1_000; x++) {
                                    final long id = 20_001L + x;
                                    final int ki = x % 7;
                                    if (id % 1_000 < param && ki >= 1 && ki <= 4) {
                                        ref.put(id).put('\t').put(ki * 10L).put('\n');
                                    }
                                }
                            }
                            TestUtils.assertEquals(sql + " plain-Java ref", ref, actual.getQuick(i));
                        }
                    }
                    if (step == 3) {
                        step3First = actual.getQuick(0);
                    }
                }
                engine.execute("ALTER TABLE t ADD COLUMN extra" + shape + " INT", context);
                for (int i = 0; i < contexts.size(); i++) {
                    final SqlExecutionContextImpl reader = contexts.getQuick(i);
                    Assert.assertThrows(TableReferenceOutOfDateException.class, () -> plan.getCursor(reader));
                    Assert.assertNull(reader.getMemoryTracker());
                }
            }
            context.getBindVariableService().setLong(0, 40);
            final String recompiled = printBatchRows(compiler, context, sql);
            TestUtils.assertEquals(step3First, recompiled);
            TestUtils.assertEquals(printSerialBatchRows(engine, compiler, context, sql), recompiled);
        } catch (AssertionError e) {
            throw new AssertionError(sql + ", workers " + drivers, e);
        }
    }

    /**
     * Asserts that each execution of {@code sql}, whose plan {@code deferred} shows, computes the volatile values
     * in {@code expected} with the same seed: the plan's own execution, one that the plan instantiates from its
     * {@code instantiations} descriptors while its own is open, and the plan's own again.
     */
    private static void assertDeferredSetComputesValues(String sql, String deferred, int instantiations, String expected) throws Exception {
        try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext());
             InstantiationCounts counts = new InstantiationCounts(engine)) {
            context.setQueryEngine(QueryEngine.BATCH);
            final StringSink explained = new StringSink();
            try (RecordCursorFactory explain = select("EXPLAIN " + sql, context); RecordCursor cursor = explain.getCursor(context)) {
                CursorPrinter.println(cursor, explain.getMetadata(), explained);
            }
            TestUtils.assertContains(explained, deferred);
            try (RecordCursorFactory plan = select(sql, context)) {
                counts.take();
                for (int execution = 0; execution < 3; execution++) {
                    context.setRandom(new Rnd(42, 7));
                    try (RecordCursor held = execution == 1 ? plan.getCursor(context) : null) {
                        context.setRandom(new Rnd(42, 7));
                        assertPlanSplitRows(plan, context, expected);
                        Assert.assertNotEquals(execution == 1, held == null);
                    }
                }
                Assert.assertEquals(sql, instantiations(0, instantiations), counts.take());
            }
        }
    }

    /**
     * Asserts that the plan of {@code sql}, which reads {@code table} and a LONG parameter, instantiates each execution
     * after its first from its descriptors, generating nothing, compiling nothing and building no program, and that
     * each execution on {@code contexts} returns exact rows for its own parameter value after toTop, rows inserted
     * into the table and compiler reuse; once a column is added to the table, each open fails with the out-of-date
     * error, and the plan compiled again returns exact rows. {@code shape}: the shape's index, which names the rows
     * and the column it adds.
     */
    private static void assertDescribedShape(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context,
                                             ObjList<SqlExecutionContextImpl> contexts, String sql, String table, int shape) throws Exception {
        final boolean isOrdered = hasOrder(sql);
        // Over a filtered backward scan, tie order within equal k depends on sharedWorkerCount (BatchOperatorLowering#tieOrder).
        final boolean isWorkerTieOrder = isOrdered && sql.contains("ORDER BY ts DESC LIMIT") && sql.endsWith("ORDER BY k");
        try (PlanSplitCounts counts = new PlanSplitCounts(engine)) {
            context.getBindVariableService().setLong(0, 10);
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final RecordCursorFactory plan;
            try {
                plan = compiler.compile(sql, context).getRecordCursorFactory();
            } finally {
                context.setQueryEngine(previousEngine);
            }
            String step3First = null;
            try (plan) {
                final long[][] parameters = {{10, 20, 30}, {10, 20, 30}, {40, 60, 80}, {40, 60, 80}};
                for (int step = 0; step < parameters.length; step++) {
                    if (step == 1) {
                        final long first = 30_001 + 1_000L * shape;
                        engine.execute("INSERT INTO " + table + " (id, k, v, ts) SELECT x + " + first + ", ('k' || (x % 7))::SYMBOL, (x % 50)::DOUBLE, "
                                + "((x + " + first + ") * 1_000_000)::TIMESTAMP FROM long_sequence(1_000)", context);
                    } else if (step == 3) {
                        try (RecordCursorFactory other = compiler.compile("SELECT 'str' value, 1.5 d FROM long_sequence(2)", context).getRecordCursorFactory();
                             RecordCursor cursor = other.getCursor(context)) {
                            Assert.assertTrue(cursor.hasNext());
                            TestUtils.assertEquals("str", cursor.getRecord().getStrA(0));
                        }
                    }
                    for (int i = 0; i < contexts.size(); i++) {
                        contexts.getQuick(i).getBindVariableService().setLong(0, parameters[step][i]);
                    }
                    counts.take();
                    final ObjList<String> actual = readPlanSplitRowsConcurrently(plan, contexts, isOrdered);
                    // the first round builds the two executions the plan's own does not serve
                    TestUtils.assertContains(sql + ", step " + step, counts.take(), counts(0) + " classes=0 programs=0");
                    for (int i = 0; i < contexts.size(); i++) {
                        final long param = parameters[step][i];
                        context.getBindVariableService().setLong(0, param);
                        final String rows = printSerialBatchRows(engine, compiler, context, sql);
                        if (isWorkerTieOrder) {
                            TestUtils.assertEquals(sql + ", step " + step + ", ctx " + i, sortedRows(rows), sortedRows(actual.getQuick(i)));
                            TestUtils.assertEquals(sql + ", same-worker tie order, step " + step + ", ctx " + i,
                                    printBatchRows(compiler, context, sql), actual.getQuick(i));
                            assertColumnNonDecreasing(sql + ", step " + step + ", ctx " + i, actual.getQuick(i), 1);
                        } else {
                            TestUtils.assertEquals(sql + ", step " + step + ", ctx " + i, isOrdered ? rows : sortedRows(rows), actual.getQuick(i));
                        }
                        if (shape == 0) {
                            final String independent = expectedDescribedShape0(sql, param, step >= 1);
                            if (independent != null) {
                                TestUtils.assertEquals(sql + " plain-Java ref, step " + step + ", ctx " + i, independent, actual.getQuick(i));
                            }
                        }
                    }
                    if (step == 3) {
                        step3First = actual.getQuick(0);
                    }
                }
                engine.execute("ALTER TABLE " + table + " ADD COLUMN extra" + shape + " INT", context);
                for (int i = 0; i < contexts.size(); i++) {
                    final SqlExecutionContextImpl reader = contexts.getQuick(i);
                    Assert.assertThrows(TableReferenceOutOfDateException.class, () -> plan.getCursor(reader));
                    Assert.assertNull(reader.getMemoryTracker());
                }
            }
            context.getBindVariableService().setLong(0, 40);
            final String recompiled = printBatchRows(compiler, context, sql);
            final String recompiledComparable = isOrdered ? recompiled : sortedRows(recompiled);
            TestUtils.assertEquals(step3First, recompiledComparable);
            final String rows = printSerialBatchRows(engine, compiler, context, sql);
            if (isWorkerTieOrder) {
                TestUtils.assertEquals(sortedRows(rows), sortedRows(recompiledComparable));
                assertColumnNonDecreasing(sql + ", recompiled", recompiledComparable, 1);
            } else {
                TestUtils.assertEquals(isOrdered ? rows : sortedRows(rows), recompiledComparable);
            }
        }
    }

    private static void assertColumnNonDecreasing(String message, String tsv, int col) {
        final String[] lines = tsv.split("\n");
        String prev = null;
        for (int i = 1; i < lines.length; i++) {
            final String value = lines[i].split("\t", -1)[col];
            if (prev != null && prev.compareTo(value) > 0) {
                Assert.fail(message + ": out of order at row " + i + ": " + prev + " > " + value);
            }
            prev = value;
        }
    }

    /**
     * Opens {@code sql}, prepared with JIT enabled, under contexts with JIT disabled, forced scalar and enabled, three at
     * once in each of three rounds, and asserts exact rows and that no execution generates or builds anything.
     */
    private static void assertJitModesAtOpen(String sql) throws Exception {
        final StringSink expected = new StringSink();
        expected.put("id\tv\n");
        for (int id = 1; id <= 5_000; id++) {
            if (id % 100 > 90 && id % 5 == 1) {
                expected.put(id).put('\t').put((double) (id % 100)).put('\n');
            }
        }
        try (SqlExecutionContextImpl disabled = newPlanSplitContext();
             SqlExecutionContextImpl scalar = newPlanSplitContext();
             SqlExecutionContextImpl enabled = newPlanSplitContext();
             PlanSplitCounts counts = new PlanSplitCounts(engine)) {
            disabled.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            scalar.setJitMode(SqlJitMode.JIT_MODE_FORCE_SCALAR);
            try (RecordCursorFactory plan = select(sql, enabled)) {
                Assert.assertEquals(counts(1) + " classes=0 programs=1", counts.take());
                // opened in this order: the first takes the plan's execution, the second the spare from the round before
                final SqlExecutionContextImpl[][] rounds = {{disabled, scalar, enabled}, {enabled, disabled, scalar}, {scalar, enabled, disabled}};
                for (int round = 0; round < rounds.length; round++) {
                    final ObjList<RecordCursor> cursors = new ObjList<>();
                    try {
                        for (SqlExecutionContextImpl context : rounds[round]) {
                            final RecordCursor cursor = plan.getCursor(context);
                            cursors.add(cursor);
                            Assert.assertEquals("round " + round, counts(0) + " classes=0 programs=0", counts.take());
                            final StringSink actual = new StringSink();
                            CursorPrinter.println(cursor, plan.getMetadata(), actual);
                            TestUtils.assertEquals(expected, actual);
                        }
                    } finally {
                        Misc.freeObjList(cursors);
                    }
                }
            }
        }
    }

    private static void bind(SqlExecutionContext context, boolean isNamed, String key) throws SqlException {
        context.getBindVariableService().clear();
        if (isNamed) {
            context.getBindVariableService().setStr("key", key);
        } else {
            context.getBindVariableService().setStr(0, key);
        }
    }

    private static void assertCatalogueRow(
            RecordCursorFactory factory,
            RecordCursor cursor,
            String user,
            String sessionUser,
            long nanos,
            StringSink reference,
            StringSink actual
    ) {
        Assert.assertTrue(cursor.hasNext());
        TestUtils.assertEquals(user, cursor.getRecord().getStrA(0));
        TestUtils.assertEquals(sessionUser, cursor.getRecord().getStrA(1));
        Assert.assertEquals(nanos / 1000, cursor.getRecord().getTimestamp(2));
        Assert.assertEquals(nanos, cursor.getRecord().getTimestamp(3));
        printCatalogueConstants(factory, cursor, actual);
        TestUtils.assertEquals(reference, actual);
    }

    private static void printCatalogueConstants(RecordCursorFactory factory, RecordCursor cursor, StringSink sink) {
        sink.clear();
        for (int i = 4; i < factory.getMetadata().getColumnCount(); i++) {
            CursorPrinter.printColumn(cursor.getRecord(), factory.getMetadata(), i, sink, true);
            sink.put('\t');
        }
    }

    private static void assertPlanSplitCursor(RecordCursorFactory plan, RecordCursor cursor, CharSequence expected) {
        assertPlanSplitCursor(plan, cursor, expected, true);
    }

    /**
     * {@code isOrdered}: the rows come in the order the plan promises, otherwise they compare sorted.
     */
    private static void assertPlanSplitCursor(RecordCursorFactory plan, RecordCursor cursor, CharSequence expected, boolean isOrdered) {
        final StringSink sink = new StringSink();
        CursorPrinter.println(cursor, plan.getMetadata(), sink);
        TestUtils.assertEquals(expected, isOrdered ? sink : sortedRows(sink));
    }

    /**
     * The printed {@code rows} of {@code sql}, sorted where the statement leaves their order open.
     */
    private static String comparableRows(String sql, String rows) {
        return hasOrder(sql) ? rows : sortedRows(rows);
    }

    /**
     * The printed rows of {@code text} sorted, below their header.
     */
    private static String sortedRows(CharSequence text) {
        final String[] lines = text.toString().split("\n");
        Arrays.sort(lines, 1, lines.length);
        return String.join("\n", lines) + "\n";
    }

    /**
     * Whether {@code sql} fixes the order of its rows. A relational join leaves it open, as do GROUP BY, DISTINCT and the
     * set operations without ALL, which put them out in the order of a hash table, unless an ORDER BY sorts them.
     */
    private static boolean hasOrder(String sql) {
        return sql.matches(".*ORDER BY [^()]*")
                || !sql.matches(".*(DISTINCT|GROUP BY|(UNION|EXCEPT|INTERSECT) (?!ALL)|(?<!(ASOF|LT|SPLICE|WINDOW|HORIZON) )JOIN ).*");
    }

    /**
     * Whether the batch scans of the suite read column files explicitly, run with
     * {@code -Dquestdb.test.batch.read.mode=io}, rather than mapping them.
     */
    private static boolean isExplicitRead() {
        return configuration.getBatchReadMode().isExplicit();
    }

    /**
     * Compiles {@code sql} for {@code context} as a reader of the page frames of its scan does, as touch() and the HTTP
     * export of a temp table do: when the suite reads the column files explicitly, which leaves a scan no frames, the
     * reader asks for the frames, and the scan maps the column files.
     */
    private static RecordCursorFactory selectFrames(String sql, SqlExecutionContext context) throws SqlException {
        context.setPageFrameRead(isExplicitRead());
        try {
            return select(sql, context);
        } finally {
            context.setPageFrameRead(false);
        }
    }

    private static String instantiations(int generations, int instantiations) {
        return "generations=" + generations + " instantiations=" + instantiations;
    }

    private static void assertPlanSplitRows(RecordCursorFactory plan, SqlExecutionContext context, String expected) throws SqlException {
        assertPlanSplitRows(plan, context, expected, true);
    }

    /**
     * {@code isOrdered}: the rows come in the order the plan promises, otherwise they compare sorted.
     */
    private static void assertPlanSplitRows(RecordCursorFactory plan, SqlExecutionContext context, String expected, boolean isOrdered) throws SqlException {
        try (RecordCursor cursor = plan.getCursor(context)) {
            assertPlanSplitCursor(plan, cursor, expected, isOrdered);
        }
    }

    private static void assertPlanSplitRowsConcurrently(RecordCursorFactory plan, ObjList<SqlExecutionContextImpl> contexts, String expected) throws Exception {
        assertPlanSplitRowsConcurrently(plan, contexts, expected, true);
    }

    /**
     * {@code isOrdered}: the rows come in the order the plan promises, otherwise they compare sorted.
     */
    private static void assertPlanSplitRowsConcurrently(RecordCursorFactory plan, ObjList<SqlExecutionContextImpl> contexts, String expected,
                                                        boolean isOrdered) throws Exception {
        final ObjList<String> all = new ObjList<>(contexts.size());
        for (int i = 0; i < contexts.size(); i++) {
            all.add(expected);
        }
        assertPlanSplitRowsConcurrently(plan, contexts, all, isOrdered);
    }

    /**
     * Opens one execution of {@code plan} on each context at once, then reads each one twice, rewinding it in
     * between, and asserts the rows it returns against those expected for its context.
     */
    private static void assertPlanSplitRowsConcurrently(RecordCursorFactory plan, ObjList<SqlExecutionContextImpl> contexts, ObjList<String> expected) throws Exception {
        assertPlanSplitRowsConcurrently(plan, contexts, expected, true);
    }

    /**
     * {@code isOrdered}: the rows come in the order the plan promises, otherwise they compare sorted.
     */
    private static void assertPlanSplitRowsConcurrently(RecordCursorFactory plan, ObjList<SqlExecutionContextImpl> contexts, ObjList<String> expected,
                                                        boolean isOrdered) throws Exception {
        final int n = contexts.size();
        final CyclicBarrier opened = new CyclicBarrier(n);
        try (ExecutorService threads = Executors.newFixedThreadPool(n)) {
            final ObjList<Future<Void>> results = new ObjList<>(n);
            for (int i = 0; i < n; i++) {
                final SqlExecutionContextImpl context = contexts.getQuick(i);
                final String rows = expected.getQuick(i);
                results.add(threads.submit(() -> {
                    final StringSink sink = new StringSink();
                    try {
                        try (RecordCursor cursor = plan.getCursor(context)) {
                            opened.await(30, TimeUnit.SECONDS);
                            CursorPrinter.println(cursor, plan.getMetadata(), sink);
                            TestUtils.assertEquals(rows, isOrdered ? sink : sortedRows(sink));
                            cursor.toTop();
                            CursorPrinter.println(cursor, plan.getMetadata(), sink);
                            TestUtils.assertEquals(rows, isOrdered ? sink : sortedRows(sink));
                        }
                        Assert.assertNull(context.getMemoryTracker());
                    } finally {
                        // a read of an external file takes a path of the thread, which ends with the task
                        Path.clearThreadLocals();
                    }
                    return null;
                }));
            }
            for (int i = 0; i < n; i++) {
                results.getQuick(i).get(60, TimeUnit.SECONDS);
            }
        }
    }

    /**
     * Prepares {@code sql} for {@code context}, opens one execution of the plan for each of {@code contexts}, whose
     * worker counts {@code workerCounts} are, the first one of the prepared count, and reads them by turns; asserts that
     * each returns {@code expected} and that its segments run its context's drivers, or the plan's own when no segment
     * of the plan runs in parallel, and that afterwards an idle execution serves only an open of its drivers. An
     * execution instantiated for context {@code i} instantiates {@code instantiations[i]} descriptors, when that list is
     * not empty. Returns the drivers of the plan's own execution.
     */
    private static int assertDriversFollowEachContext(SqlCompiler compiler, SqlExecutionContext context, ObjList<SqlExecutionContextImpl> contexts,
                                                      int[] workerCounts, IntList instantiations, String sql, String expected) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (InstantiationCounts counts = new InstantiationCounts(context.getCairoEngine());
             RecordCursorFactory plan = compiler.compile(sql, context).getRecordCursorFactory()) {
            counts.take();
            final RecordCursorFactory batch = plan.getBaseFactory();
            final ObjList<RecordCursor> cursors = new ObjList<>(contexts.size());
            final ObjList<PlanAnalysis> cursorMetrics = new ObjList<>(contexts.size());
            final IntList drivers;
            try {
                for (int i = 0; i < contexts.size(); i++) {
                    try (BatchMetrics m = BatchMetrics.open()) {
                        cursors.add(batch.getCursor(contexts.getQuick(i)));
                        cursorMetrics.add(m.metrics());
                    }
                    assertOpenInstantiates("open " + i, counts.take(), i > 0 ? instantiations : null, i);
                }
                drivers = readByTurns(batch, cursors, cursorMetrics, expected, hasOrder(sql));
            } finally {
                Misc.freeObjList(cursors);
            }
            final int prepared = drivers.getQuick(0);
            for (int i = 0; i < contexts.size(); i++) {
                Assert.assertEquals("drivers of context " + i, prepared > 1 ? workerCounts[i] + 1 : prepared, drivers.getQuick(i));
            }
            // the pool retains all three executions across reopens, so none instantiate again
            for (int i = 0; i < contexts.size(); i++) {
                Assert.assertEquals("reopen " + i, drivers.getQuick(i), readDrivers(batch, contexts.getQuick(i), expected, hasOrder(sql)));
                assertOpenInstantiates("reopen " + i, counts.take(), null, i);
            }
            return prepared;
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * Prepares {@code sql} for {@code preparing}, whose context runs fewer drivers than {@code opening}, and asserts
     * that the execution for {@code opening} returns {@code expected} and runs the drivers of its context, or the
     * prepared plan's one when the description made the plan serial.
     */
    private static void assertDriversOfFewerPrepared(SqlCompiler compiler, SqlExecutionContextImpl preparing, SqlExecutionContextImpl opening,
                                                     String sql, String expected) throws Exception {
        try (RecordCursorFactory plan = compiler.compile(sql, preparing).getRecordCursorFactory()) {
            final RecordCursorFactory batch = plan.getBaseFactory();
            final int prepared = readDrivers(batch, preparing, expected, hasOrder(sql));
            // the drivers of the workers and that of the query's thread
            Assert.assertTrue("prepared drivers " + prepared, prepared <= preparing.getSharedQueryWorkerCount() + 1);
            Assert.assertEquals("prepared for " + preparing.getSharedQueryWorkerCount() + " workers", prepared > 1 ? opening.getSharedQueryWorkerCount() + 1 : prepared,
                    readDrivers(batch, opening, expected, hasOrder(sql)));
        }
    }

    /**
     * Asserts the counts of an open of a described plan for context {@code context}: it generated nothing, and
     * instantiated the descriptors only when {@code instantiations} is not null, as many as it names for the context
     * when it is not empty.
     */
    private static void assertOpenInstantiates(String message, String counts, @Nullable IntList instantiations, int context) {
        if (instantiations == null) {
            Assert.assertEquals(message, instantiations(0, 0), counts);
        } else if (instantiations.size() > 0) {
            Assert.assertEquals(message, instantiations(0, instantiations.getQuick(context)), counts);
        } else {
            Assert.assertTrue(message + ": " + counts, counts.startsWith("generations=0 ") && !counts.equals(instantiations(0, 0)));
        }
    }

    /**
     * Reads the open {@code cursors} of {@code plan}, each on a thread of its own, by turns of a hundred rows, asserts
     * that each returns {@code expected}, sorted unless {@code isOrdered}, and returns the drivers of each one's
     * execution.
     */
    private static IntList readByTurns(RecordCursorFactory plan, ObjList<RecordCursor> cursors, ObjList<PlanAnalysis> cursorMetrics, String expected, boolean isOrdered) throws Exception {
        final CyclicBarrier turns = new CyclicBarrier(cursors.size());
        final IntList drivers = new IntList(cursors.size());
        try (ExecutorService threads = Executors.newFixedThreadPool(cursors.size())) {
            final ObjList<Future<Integer>> reads = new ObjList<>(cursors.size());
            for (int i = 0; i < cursors.size(); i++) {
                final RecordCursor cursor = cursors.getQuick(i);
                final PlanAnalysis metrics = cursorMetrics.getQuick(i);
                reads.add(threads.submit(() -> {
                    final StringSink sink = new StringSink();
                    CursorPrinter.println(plan.getMetadata(), sink);
                    for (int row = 0; cursor.hasNext(); row++) {
                        if (row % 100 == 0) {
                            turns.await(30, TimeUnit.SECONDS);
                        }
                        CursorPrinter.println(cursor.getRecord(), plan.getMetadata(), sink);
                    }
                    TestUtils.assertEquals(expected, isOrdered ? sink : sortedRows(sink));
                    return (int) metrics.getMetric(Metric.DRIVERS);
                }));
            }
            for (int i = 0; i < reads.size(); i++) {
                drivers.add(reads.getQuick(i).get(60, TimeUnit.SECONDS));
            }
        }
        return drivers;
    }

    /**
     * Reads an execution of {@code plan}, a batch plan's factory, for {@code context}, asserts it returns
     * {@code expected}, sorted unless {@code isOrdered}, and returns the drivers its execution ran.
     */
    private static int readDrivers(RecordCursorFactory plan, SqlExecutionContext context, String expected, boolean isOrdered) throws SqlException {
        final StringSink sink = new StringSink();
        final PlanAnalysis evidence;
        try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = plan.getCursor(context)) {
            CursorPrinter.println(cursor, plan.getMetadata(), sink);
            evidence = metrics.metrics();
        }
        TestUtils.assertEquals(expected, isOrdered ? sink : sortedRows(sink));
        return (int) evidence.getMetric(Metric.DRIVERS);
    }

    private static void assertRemainingIds(RecordCursor cursor, long first) {
        for (long id = first; id < 4_000; id += id % 100 == 98 ? 1 : 99) {
            assertNext(cursor, id);
        }
        Assert.assertFalse(cursor.hasNext());
    }

    private static void assertRemainingUnionIds(RecordCursor cursor) {
        for (long id = 99; id < 4_000; id += id % 100 == 98 ? 1 : 99) {
            assertNext(cursor, id);
        }
        assertNext(cursor, 100);
        assertNext(cursor, 200);
        assertNext(cursor, 1);
        Assert.assertFalse(cursor.hasNext());
    }

    /**
     * The rows of {@code text}, the header first, then the rows in their sorted order.
     */
    private static String counts(int generations) {
        return "generations=" + generations;
    }

    private static void createPlanSplitTables(CairoEngine engine, SqlExecutionContext context) throws SqlException {
        engine.execute("""
                CREATE TABLE t AS (
                    SELECT x id, ('k' || (x % 5))::SYMBOL k, (x % 100)::DOUBLE v, (x * 1_000_000)::TIMESTAMP ts
                    FROM long_sequence(20_000)
                ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
        engine.execute("CREATE TABLE u AS (SELECT ('k' || x)::SYMBOL k, x * 10 w FROM long_sequence(4))", context);
    }

    /**
     * The tables of {@link #PLAN_SPLIT_DESCRIBED_SHAPES} beside those of {@link #createPlanSplitTables}: {@code ti}, whose
     * SYMBOL column has an index, and {@code tp}, whose partitions but the last are Parquet.
     */
    private static void createDescribedTables(CairoEngine engine, SqlExecutionContext context) throws SqlException {
        engine.execute("""
                CREATE TABLE ti AS (
                    SELECT x id, ('k' || (x % 5))::SYMBOL k, (x % 100)::DOUBLE v, (x * 1_000_000)::TIMESTAMP ts
                    FROM long_sequence(20_000)
                ), INDEX(k) TIMESTAMP(ts) PARTITION BY HOUR""", context);
        engine.execute("""
                CREATE TABLE tp AS (
                    SELECT x id, ('k' || (x % 5))::SYMBOL k, (x % 100)::DOUBLE v, (x * 1_000_000)::TIMESTAMP ts
                    FROM long_sequence(20_000)
                ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
        engine.execute("ALTER TABLE tp CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-01T05'", context);
    }

    /**
     * The tables of {@link #PLAN_SPLIT_JOIN_SHAPES} beside those of {@link #createPlanSplitTables}: {@code q}, a time
     * series of the keys of {@code t} but {@code k0}, and {@code y}, a small dimension.
     */
    private static void createJoinTables(CairoEngine engine, SqlExecutionContext context) throws SqlException {
        engine.execute("""
                CREATE TABLE q AS (
                    SELECT ('k' || (x % 4))::SYMBOL k, x * 1.5 p, (x * 7_000_000)::TIMESTAMP ts FROM long_sequence(3_000)
                ) TIMESTAMP(ts) PARTITION BY HOUR""", context);
        engine.execute("CREATE TABLE y AS (SELECT ('k' || x)::SYMBOL k, x * 100 c FROM long_sequence(3))", context);
    }

    /**
     * The table of {@link #PLAN_SPLIT_INDEX_SOURCE_SHAPES}: {@code tk}, whose posting index of k covers id and v, and
     * whose partitions before 03:00 are Parquet.
     */
    private static void createIndexSourceTable(CairoEngine engine, SqlExecutionContext context) throws SqlException {
        engine.execute("CREATE TABLE tk (id LONG, k SYMBOL INDEX TYPE POSTING INCLUDE(id, v), v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR "
                + "BYPASS WAL", context);
        engine.execute("INSERT INTO tk SELECT x, ('k' || (x % 5))::SYMBOL, (x % 100)::DOUBLE, (x * 1_000_000)::TIMESTAMP FROM long_sequence(20_000)",
                context);
        engine.execute("ALTER TABLE tk CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-01T03'", context);
    }

    /**
     * Writes the file of {@link #PLAN_SPLIT_PARQUET_SHAPES}, e.parquet under the input root, in row groups of 2,000 rows
     * from the table e, which it creates with {@code rows} rows, or adds rows to up to that count.
     */
    private static void writeParquet(CairoEngine engine, SqlExecutionContext context, int rows) throws Exception {
        if (engine.getTableTokenIfExists("e") == null) {
            engine.execute("CREATE TABLE e (x LONG, d DOUBLE, s VARCHAR, ts TIMESTAMP)", context);
        }
        engine.execute("INSERT INTO e SELECT x, x * 0.5, 's' || (x % 17), (x * 1_000_000)::TIMESTAMP FROM long_sequence(" + rows + ") "
                + "WHERE x > (SELECT count() FROM e)", context);
        if (inputRoot == null) {
            inputRoot = temp.newFolder().getAbsolutePath();
        }
        try (Path path = new Path(); PartitionDescriptor descriptor = new PartitionDescriptor(); TableReader reader = engine.getReader("e")) {
            PartitionEncoder.populateFromTableReader(reader, descriptor, 0);
            PartitionEncoder.encodeWithOptions(descriptor, path.of(inputRoot).concat("e.parquet"), ParquetCompression.COMPRESSION_UNCOMPRESSED, true,
                    false, 2_000, 0, ParquetVersion.PARQUET_VERSION_V1, 0.0);
        }
    }

    private static void dropJoinTables(CairoEngine engine, SqlExecutionContext context) throws SqlException {
        engine.execute("DROP TABLE q", context);
        engine.execute("DROP TABLE y", context);
    }

    private static SqlExecutionContextImpl newPlanSplitContext() {
        final SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(sqlExecutionContext.getSecurityContext());
        context.setQueryEngine(QueryEngine.BATCH);
        context.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
        return context;
    }

    private static ObjList<SqlExecutionContextImpl> newPlanSplitContexts(CairoEngine engine, int workers, int count) {
        final ObjList<SqlExecutionContextImpl> contexts = new ObjList<>(count);
        for (int i = 0; i < count; i++) {
            final SqlExecutionContextImpl context = TestUtils.createSqlExecutionCtx(engine, new BindVariableServiceImpl(engine.getConfiguration()), workers);
            context.setQueryEngine(QueryEngine.BATCH);
            context.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            contexts.add(context);
        }
        return contexts;
    }

    /**
     * Reads the rows of an execution of {@code plan} on {@code context} into {@code rows}, applying the WAL each time the
     * execution waits for it, and returns the count of its waits. A guard applies the WAL to an open that waits in
     * place, which the count then shows.
     */
    private static int planSplitWaitRows(RecordCursorFactory plan, SqlExecutionContext context, StringSink rows) throws Exception {
        final AtomicReference<TaskWait> registered = new AtomicReference<>();
        final CountDownLatch done = new CountDownLatch(1);
        final Thread guard = new Thread(() -> {
            try {
                if (!done.await(10, TimeUnit.SECONDS)) {
                    drainWalQueue();
                }
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            } finally {
                Path.clearThreadLocals();
            }
        });
        guard.start();
        try (RecordCursor cursor = plan.getCursor(context)) {
            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, registered::set));
            CursorPrinter.println(plan.getMetadata(), rows);
            int waits = 0;
            for (ResultBatch.Status status; (status = result.poll()) != ResultBatch.Status.END; ) {
                if (status == ResultBatch.Status.PENDING) {
                    Assert.assertNotNull(registered.getAndSet(null));
                    waits++;
                    drainWalQueue();
                    continue;
                }
                if (status == ResultBatch.Status.FAILED) {
                    throw result.getFailure();
                }
                while (result.remaining() > 0) {
                    CursorPrinter.println(result.nextRow(), plan.getMetadata(), rows);
                }
            }
            return waits;
        } finally {
            done.countDown();
            guard.join();
        }
    }

    /**
     * Asserts that BATCH scans the table of {@code sql} with four drivers, which read the one row of its sub-query once in
     * each execution, and returns {@code expected}.
     */
    private static void assertPlanSplitSubqueryReadOnce(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context,
                                                        String sql, String expected) throws Exception {
        TestLatchedCounterFunctionFactory.reset(null);
        final String plan = printBatchRows(compiler, context, "EXPLAIN " + sql);
        Assert.assertTrue(sql + '\n' + plan, Pattern.compile("Table Scan +\\| t +\\| +4 \\|").matcher(plan).find());
        final ObjList<SqlExecutionContextImpl> contexts = newPlanSplitContexts(engine, 4, 1);
        try (PlanSplitCounts counts = new PlanSplitCounts(engine)) {
            final QueryEngine previousEngine = context.getQueryEngine();
            context.setQueryEngine(QueryEngine.BATCH);
            final RecordCursorFactory factory;
            try {
                factory = compiler.compile(sql, context).getRecordCursorFactory();
            } finally {
                context.setQueryEngine(previousEngine);
            }
            try (factory; RecordCursor first = factory.getCursor(context)) {
                for (int round = 0; round < 3; round++) {
                    counts.take();
                    TestLatchedCounterFunctionFactory.reset(null);
                    assertPlanSplitRows(factory, contexts.getQuick(0), expected);
                    Assert.assertEquals(sql + ", round " + round, 1, TestLatchedCounterFunctionFactory.getCount());
                    TestUtils.assertContains(counts.take(), "generations=0 ");
                }
                assertPlanSplitCursor(factory, first, expected);
            }
        } finally {
            Misc.freeObjList(contexts);
            TestLatchedCounterFunctionFactory.reset(null);
        }
    }

    private static String expectedAggregateShape0(long param, boolean hasInserted) {
        final TreeMap<String, long[]> groups = new TreeMap<>();
        for (long id = 1; id <= PLAN_SPLIT_T_ROWS; id++) {
            if (id > param) {
                final long[] g = groups.computeIfAbsent("k" + (id % 5), ignored -> new long[]{0L, 0L, Long.MAX_VALUE});
                g[0]++;
                g[1] += id;
                if (id < g[2]) {
                    g[2] = id;
                }
            }
        }
        if (hasInserted) {
            for (long x = 1; x <= 1_000; x++) {
                final long id = 30_001L + x;
                if (id > param) {
                    final long[] g = groups.computeIfAbsent("k" + (x % 7), ignored -> new long[]{0L, 0L, Long.MAX_VALUE});
                    g[0]++;
                    g[1] += id;
                    if (id < g[2]) {
                        g[2] = id;
                    }
                }
            }
        }
        final StringSink sink = new StringSink();
        sink.put("k\tc\ts\tm\n");
        for (Map.Entry<String, long[]> entry : groups.entrySet()) {
            final long[] g = entry.getValue();
            sink.put(entry.getKey()).put('\t').put(g[0]).put('\t').put(g[1]).put('\t').put(g[2]).put('\n');
        }
        return sortedRows(sink);
    }

    private static @Nullable String expectedDescribedShape0(String sql, long param, boolean hasInserted) {
        if (sql.equals(PLAN_SPLIT_DESCRIBED_SHAPES[0])) {
            final StringSink sink = new StringSink();
            sink.put("id\tv\n");
            for (long id = 1; id <= PLAN_SPLIT_T_ROWS; id++) {
                if (id % 5 == 1 && id % 100 > param) {
                    sink.put(id).put('\t').put((double) (id % 100)).put('\n');
                }
            }
            if (hasInserted) {
                for (long x = 1; x <= 1_000; x++) {
                    if (x % 7 == 1 && x % 50 > param) {
                        sink.put(30_001L + x).put('\t').put((double) (x % 50)).put('\n');
                    }
                }
            }
            return sink.toString();
        }
        if (sql.equals(PLAN_SPLIT_SUBQUERY_SHAPES[0])) {
            final long threshold = 93L + (param % 7L);
            final StringSink sink = new StringSink();
            sink.put("id\tv\n");
            for (long id = 1; id <= PLAN_SPLIT_T_ROWS; id++) {
                if (id % 100 > threshold) {
                    sink.put(id).put('\t').put((double) (id % 100)).put('\n');
                }
            }
            return sink.toString();
        }
        if (sql.equals(PLAN_SPLIT_INTERVAL_SHAPES[0])) {
            final StringSink sink = new StringSink();
            sink.put("id\tv\n");
            for (long id = Math.max(1L, param); id <= Math.min(PLAN_SPLIT_T_ROWS, param + 5L); id++) {
                sink.put(id).put('\t').put((double) (id % 100)).put('\n');
            }
            return sink.toString();
        }
        if (sql.equals(PLAN_SPLIT_INDEX_SOURCE_SHAPES[0])) {
            final StringSink sink = new StringSink();
            sink.put("id\tv\n");
            int emitted = 0;
            for (long id = 7_200; id < 10_800 && emitted < 30; id++) {
                if (id % 5 == 1 && id > param) {
                    sink.put(id).put('\t').put((double) (id % 100)).put('\n');
                    emitted++;
                }
            }
            return sink.toString();
        }
        if (sql.equals(PLAN_SPLIT_SET_SHAPES[0])) {
            final StringSink sink = new StringSink();
            sink.put("id\tv\n");
            for (long id = param + 1; id <= PLAN_SPLIT_T_ROWS; id++) {
                if (id % 100 > 95) {
                    sink.put(id).put('\t').put((double) (id % 100)).put('\n');
                }
            }
            for (int w = 10; w <= 40; w += 10) {
                sink.put(w).put('\t').put(w * 1.5).put('\n');
            }
            return sink.toString();
        }
        if (sql.equals(PLAN_SPLIT_LANE_SET_SHAPES[0])) {
            final StringSink sink = new StringSink();
            sink.put("id\n");
            for (long id = param + 1; id <= PLAN_SPLIT_T_ROWS; id++) {
                if (id % 100 > 97) {
                    sink.put(id).put('\n');
                }
            }
            return sink.toString();
        }
        if (sql.equals(PLAN_SPLIT_ORDERED_SHAPES[0])) {
            final List<long[]> rows = new ArrayList<>();
            for (long id = param + 1; id <= PLAN_SPLIT_T_ROWS; id++) {
                final long v = id % 100;
                if (v < 3) {
                    rows.add(new long[]{id, v, id % 5});
                }
            }
            if (hasInserted) {
                for (long x = 1; x <= 1_000; x++) {
                    final long id = 30_001L + x;
                    final long v = x % 50;
                    if (id > param && v < 3) {
                        rows.add(new long[]{id, v, x % 7});
                    }
                }
            }
            rows.sort(Comparator.<long[]>comparingLong(r -> -r[1])
                    .thenComparingLong(r -> r[2])
                    .thenComparingLong(r -> r[0]));
            final StringSink sink = new StringSink();
            sink.put("id\tv\tk\n");
            for (long[] r : rows) {
                sink.put(r[0]).put('\t').put((double) r[1]).put("\tk").put(r[2]).put('\n');
            }
            return sink.toString();
        }
        return null;
    }

    private static String expectedParquetRows(int shape, int parquetRows, long param) {
        final StringSink sink = new StringSink();
        switch (shape) {
            case 0 -> {
                sink.put("x\td\ts\tts\n");
                for (long x = param * 1_000L + 1L; x <= parquetRows; x++) {
                    sink.put(x).put('\t').put(x * 0.5).put("\ts").put(x % 17).put('\t');
                    MicrosTimestampDriver.INSTANCE.append(sink, x * 1_000_000L);
                    sink.put('\n');
                }
            }
            case 1 -> {
                sink.put("x\td\n");
                final long upper = Math.min(parquetRows + 1L, param * 100L);
                for (long x = 3; x < upper; x += 3) {
                    sink.put(x).put('\t').put(x * 0.5).put('\n');
                }
            }
            case 2 -> {
                final TreeMap<String, long[]> groups = new TreeMap<>();
                for (long x = param + 1; x <= parquetRows; x++) {
                    final long[] g = groups.computeIfAbsent("s" + (x % 17), ignored -> new long[2]);
                    g[0]++;
                    g[1] += x;
                }
                sink.put("s\tc\tt\n");
                for (Map.Entry<String, long[]> entry : groups.entrySet()) {
                    final long[] g = entry.getValue();
                    sink.put(entry.getKey()).put('\t').put(g[0]).put('\t').put(g[1] * 0.5).put('\n');
                }
            }
            case 3 -> {
                sink.put("x\tc\n");
                final long limit = (param % 3L) + 1L;
                for (long x = 1; x <= limit; x++) {
                    sink.put(x).put('\t').put(parquetRows).put('\n');
                }
            }
            default -> throw new AssertionError("unexpected parquet shape: " + shape);
        }
        return sink.toString();
    }

    private static String expectedRefreshRows(int queryIndex, int loX, int hiX) {
        final StringSink sink = new StringSink();
        switch (queryIndex) {
            case 0 -> {
                sink.put("ts\tsym\tprice\n");
                for (int x = loX; x <= hiX; x++) {
                    final double price = x * 0.5;
                    if (price > 100.0) {
                        MicrosTimestampDriver.INSTANCE.append(sink, x * 600_000_000L);
                        sink.put("\ts").put(x % 3).put('\t').put(price).put('\n');
                    }
                }
            }
            case 1 -> {
                final long[] counts = new long[3];
                final long[] sumX = new long[3];
                for (int x = loX; x <= hiX; x++) {
                    counts[x % 3]++;
                    sumX[x % 3] += x;
                }
                sink.put("sym\tc\ts\n");
                for (int s = 0; s < 3; s++) {
                    if (counts[s] > 0) {
                        sink.put('s').put(s).put('\t').put(counts[s]).put('\t').put(sumX[s] * 0.5).put('\n');
                    }
                }
            }
            case 2 -> {
                sink.put("ts\tsym\tprice\tp\n");
                for (int x = loX; x <= hiX; x++) {
                    final double price = x * 0.5;
                    MicrosTimestampDriver.INSTANCE.append(sink, x * 600_000_000L);
                    sink.put("\ts").put(x % 3).put('\t').put(price).put('\t').put(price).put('\n');
                }
            }
            default -> throw new AssertionError("unexpected refresh query: " + queryIndex);
        }
        return sink.toString();
    }

    private static String expectedTableFunctionRows(int shape, long param) {
        final StringSink sink = new StringSink();
        switch (shape) {
            case 0 -> {
                sink.put("x\n");
                for (long x = 1; x <= param; x++) {
                    sink.put(x).put('\n');
                }
            }
            case 1 -> {
                sink.put("x\ty\n");
                for (long x = 3; x <= param; x += 3) {
                    sink.put(x).put('\t').put(x * 2L).put('\n');
                }
            }
            case 3 -> {
                sink.put("generate_series\n");
                // ArithmeticSeries swaps start and end when start > end with a positive step
                final long lo = Math.min(1L, param);
                final long hi = Math.max(1L, param);
                for (long v = lo; v <= hi; v += 2L) {
                    sink.put(v).put('\n');
                }
            }
            case 4 -> {
                sink.put("generate_series\n");
                for (long sec = 0; sec <= param; sec += 7L) {
                    MicrosTimestampDriver.INSTANCE.append(sink, sec * 1_000_000L);
                    sink.put('\n');
                }
            }
            case 5 -> sink.put("x\n1\n");
            default -> throw new AssertionError("unexpected table function shape: " + shape);
        }
        return sink.toString();
    }

    private static String formatUpdatedTable(double[] v, String[] k, int extraCols) {
        final StringSink sink = new StringSink();
        sink.put("id\tv\tk\tts");
        for (int c = 0; c < extraCols; c++) {
            sink.put("\textra").put(c);
        }
        sink.put('\n');
        for (int id = 1; id <= v.length; id++) {
            sink.put(id).put('\t').put(v[id - 1]).put('\t').put(k[id - 1]).put('\t');
            MicrosTimestampDriver.INSTANCE.append(sink, id * 1_000_000L);
            for (int c = 0; c < extraCols; c++) {
                sink.put("\tnull");
            }
            sink.put('\n');
        }
        return sink.toString();
    }

    private static String readPlanSplitRows(RecordCursorFactory plan, SqlExecutionContext context, boolean isOrdered) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = plan.getCursor(context)) {
            CursorPrinter.println(cursor, plan.getMetadata(), sink);
        }
        return isOrdered ? sink.toString() : sortedRows(sink);
    }

    /**
     * Opens one execution of {@code plan} on each context at once, reads each twice (rewinding with {@code toTop}
     * in between), asserts both passes match, and returns the (ordered or sorted) printed rows per context.
     */
    private static ObjList<String> readPlanSplitRowsConcurrently(RecordCursorFactory plan, ObjList<SqlExecutionContextImpl> contexts,
                                                                 boolean isOrdered) throws Exception {
        final int n = contexts.size();
        final CyclicBarrier opened = new CyclicBarrier(n);
        final ObjList<String> out = new ObjList<>(n);
        try (ExecutorService threads = Executors.newFixedThreadPool(n)) {
            final ObjList<Future<String>> results = new ObjList<>(n);
            for (int i = 0; i < n; i++) {
                final SqlExecutionContextImpl context = contexts.getQuick(i);
                results.add(threads.submit(() -> {
                    final StringSink pass1 = new StringSink();
                    final StringSink pass2 = new StringSink();
                    try {
                        final String first;
                        try (RecordCursor cursor = plan.getCursor(context)) {
                            opened.await(30, TimeUnit.SECONDS);
                            CursorPrinter.println(cursor, plan.getMetadata(), pass1);
                            first = isOrdered ? pass1.toString() : sortedRows(pass1);
                            cursor.toTop();
                            CursorPrinter.println(cursor, plan.getMetadata(), pass2);
                            TestUtils.assertEquals(first, isOrdered ? pass2 : sortedRows(pass2));
                        }
                        Assert.assertNull(context.getMemoryTracker());
                        return first;
                    } finally {
                        Path.clearThreadLocals();
                    }
                }));
            }
            for (int i = 0; i < n; i++) {
                out.add(results.getQuick(i).get(60, TimeUnit.SECONDS));
            }
        }
        return out;
    }

    private static String printBatchRows(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final QueryEngine previous = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            final StringSink sink = new StringSink();
            CursorPrinter.println(cursor, factory.getMetadata(), sink);
            return sink.toString();
        } finally {
            context.setQueryEngine(previous);
        }
    }

    private static String printSerialBatchRows(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final boolean wasSmallDataShared = engine.getBatchTestHooks().isSmallDataShared();
        final boolean wasIntervalTemplateDeclined = engine.getBatchTestHooks().isIntervalTemplateDeclined();
        engine.getBatchTestHooks().setSmallDataShared(false);
        engine.getBatchTestHooks().setIntervalTemplatesDeclined(false);
        try (SqlExecutionContextImpl serial = new SqlExecutionContextImpl(engine, 0)
                .with(context.getSecurityContext(), context.getBindVariableService())) {
            serial.setQueryEngine(QueryEngine.BATCH);
            serial.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            try (RecordCursorFactory factory = compiler.compile(sql, serial).getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(serial)) {
                final StringSink sink = new StringSink();
                CursorPrinter.println(cursor, factory.getMetadata(), sink);
                return sink.toString();
            }
        } finally {
            engine.getBatchTestHooks().setSmallDataShared(wasSmallDataShared);
            engine.getBatchTestHooks().setIntervalTemplatesDeclined(wasIntervalTemplateDeclined);
        }
    }

    private static void runPlanSplit(int workers, CustomisableRunnable runnable) throws Exception {
        final TestWorkerPool pool = new TestWorkerPool("plan-split", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
        assertMemoryLeak(() -> TestUtils.execute(pool, (engine, compiler, context) -> {
            context.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            // the drivers of a few rows show what those of many do
            engine.getBatchTestHooks().setSmallDataShared(true);
            createPlanSplitTables(engine, context);
            try {
                runnable.run(engine, compiler, context);
            } finally {
                engine.execute("DROP TABLE t", context);
                engine.execute("DROP TABLE u", context);
            }
        }, configuration, LOG));
    }

    private static void assertNext(RecordCursor cursor, long expected) {
        Assert.assertTrue(cursor.hasNext());
        Assert.assertEquals(expected, cursor.getRecord().getLong(0));
    }

    private static final class SessionIdentity extends AllowAllSecurityContext {
        private final String login;

        private SessionIdentity(CharSequence principal, String login) {
            super(false, principal);
            this.login = login;
        }

        @Override
        public CharSequence getSessionPrincipal() {
            return login;
        }

        @Override
        protected SecurityContext newPrincipalContext(CharSequence principal) {
            return new SessionIdentity(principal, login);
        }
    }

    /**
     * {@code isDescribed}: every family of the join shape's plan is converted, so a later execution instantiates its
     * descriptors and generates nothing.
     */
    private record PlanSplitJoinShape(String sql, boolean isDescribed) {
    }

    /**
     * {@code hasDriverSubquery}: each driver's filter instantiates the same scalar sub-query plan. {@code subqueries}: the sub-queries the compilation generates once each, otherwise.
     * {@code isDescribed}: every family of the plan is converted, so a later execution instantiates its descriptors,
     * its sub-queries' included, and generates nothing.
     */
    private record PlanSplitShape(String sql, boolean hasDriverSubquery, int subqueries, boolean isDescribed) {
        private PlanSplitShape(String sql, boolean hasDriverSubquery, boolean isDescribed) {
            this(sql, hasDriverSubquery, 0, isDescribed);
        }
    }

    /**
     * {@code isOrdered}: the plan promises the order of its rows, which compare sorted otherwise. {@code isDescribed}:
     * every family of the plan is converted, so a later execution instantiates its descriptors and generates nothing.
     * {@code readsTable}: an execution reads the table, so the change of its structure fails each open, which a plan
     * that proves its table read empty never reads.
     */
    private record PlanSplitAggregateShape(String sql, boolean isOrdered, boolean isDescribed, boolean readsTable) {
        /**
         * The printed rows as the shape compares them.
         */
        String rows(String printed) {
            return isOrdered ? printed : sortedRows(printed);
        }
    }

    /**
     * Counts the plans generated and the stages built that find the buckets of a SAMPLE BY while it is open.
     */
    private static final class BucketCounts implements BatchTestHooks.CompileObserver, QuietCloseable {
        private final AtomicInteger computed = new AtomicInteger();
        private final AtomicInteger generations = new AtomicInteger();
        private final BatchTestHooks hooks;

        private BucketCounts(CairoEngine engine) {
            hooks = engine.getBatchTestHooks();
            hooks.setCompileObserver(this);
        }

        @Override
        public void close() {
            hooks.setCompileObserver(null);
        }

        @Override
        public void onGenerate() {
            generations.incrementAndGet();
        }

        @Override
        public void onSampleByBucket() {
            computed.incrementAndGet();
        }

        /**
         * The counts since the previous call.
         */
        private String take() {
            return "generations=" + generations.getAndSet(0) + " computed=" + computed.getAndSet(0);
        }
    }

    /**
     * Counts the plans generated and the descriptors instantiated while it is open; fails each generation while
     * {@link #failGenerations} says so, and the instantiation of the descriptor {@link #failAt} names, counting from that
     * call, when that is not zero.
     */
    private static final class InstantiationCounts implements BatchTestHooks.CompileObserver, QuietCloseable {
        private final AtomicInteger generations = new AtomicInteger();
        private final BatchTestHooks hooks;
        private final AtomicInteger instantiations = new AtomicInteger();
        private volatile int failAt;
        private volatile boolean isGenerationFailing;

        private InstantiationCounts(CairoEngine engine) {
            hooks = engine.getBatchTestHooks();
            hooks.setCompileObserver(this);
        }

        @Override
        public void close() {
            hooks.setCompileObserver(null);
        }

        @Override
        public void onGenerate() {
            generations.incrementAndGet();
            if (isGenerationFailing) {
                throw CairoException.nonCritical().put("injected generation failure");
            }
        }

        @Override
        public void onInstantiate() {
            if (instantiations.incrementAndGet() == failAt) {
                throw CairoException.nonCritical().put("injected instantiation failure");
            }
        }

        private void failGenerations(boolean isFailing) {
            isGenerationFailing = isFailing;
        }

        private void failAt(int instantiation) {
            instantiations.set(0);
            failAt = instantiation;
        }

        /**
         * The counts since the previous call.
         */
        private String take() {
            return instantiations(generations.getAndSet(0), instantiations.getAndSet(0));
        }
    }

    /**
     * A wait the pending-injection harness registers, which becomes ready when the test runs its wake.
     */
    private static final class InjectedWait extends TaskWait {
        private final boolean isFiredAtArm;
        private final ConcurrentLinkedQueue<Runnable> wakes;

        private InjectedWait(ConcurrentLinkedQueue<Runnable> wakes) {
            this(wakes, false);
        }

        /**
         * {@code isFiredAtArm}: the wait fires as it is armed, otherwise when the test runs the wakes it queued.
         */
        private InjectedWait(ConcurrentLinkedQueue<Runnable> wakes, boolean isFiredAtArm) {
            this.wakes = wakes;
            this.isFiredAtArm = isFiredAtArm;
        }

        @Override
        public void arm(Runnable wake) {
            if (isFiredAtArm) {
                wake.run();
            } else {
                wakes.add(wake);
            }
        }

        @Override
        public void close() {
        }

        @Override
        public int getReason() {
            return FiberWaitCoordinator.REASON_PROGRESS;
        }
    }

    /**
     * Counts the plans generated, the classes defined and the programs built while it is open.
     */
    private static final class PlanSplitCounts implements BatchTestHooks.CompileObserver, Runnable, QuietCloseable {
        private final AtomicInteger classes = new AtomicInteger();
        private final AtomicInteger generations = new AtomicInteger();
        private final BatchTestHooks hooks;
        private final AtomicInteger nativePrograms = new AtomicInteger();
        // the threads whose instantiations met at the barrier of overlapInstantiations
        private final Set<Thread> overlapping = ConcurrentHashMap.newKeySet();
        private volatile CyclicBarrier overlap;

        private PlanSplitCounts(CairoEngine engine) {
            hooks = engine.getBatchTestHooks();
            hooks.setCompileObserver(this);
            BytecodeAssembler.setClassDefinitionObserver(this);
        }

        @Override
        public void close() {
            hooks.setCompileObserver(null);
            BytecodeAssembler.setClassDefinitionObserver(null);
        }

        @Override
        public void onGenerate() {
            generations.incrementAndGet();
        }

        @Override
        public void onInstantiate() {
            final CyclicBarrier barrier = overlap;
            if (barrier != null && overlapping.add(Thread.currentThread())) {
                try {
                    barrier.await(30, TimeUnit.SECONDS);
                } catch (Exception e) {
                    throw new AssertionError("instantiations did not overlap", e);
                }
            }
        }

        @Override
        public void onNativeProgram() {
            nativePrograms.incrementAndGet();
        }

        @Override
        public void run() {
            classes.incrementAndGet();
        }

        /**
         * Makes the instantiations of the next {@code parties} threads wait inside the instantiation until all of them
         * are, none with zero; returns the threads whose instantiations met since the previous call.
         */
        private int overlapInstantiations(int parties) {
            final int met = overlapping.size();
            overlapping.clear();
            overlap = parties > 0 ? new CyclicBarrier(parties) : null;
            return met;
        }

        /**
         * The counts since the previous call.
         */
        private String take() {
            return "generations=" + generations.getAndSet(0) + " classes=" + classes.getAndSet(0) + " programs=" + nativePrograms.getAndSet(0);
        }
    }
}
