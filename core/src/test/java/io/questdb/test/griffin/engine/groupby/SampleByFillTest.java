/*+******************************************************************************
 *  Copyright (c) 2019-2026 QuestDB
 *  Licensed under the Apache License, Version 2.0
 ******************************************************************************/

package io.questdb.test.griffin.engine.groupby;

import io.questdb.PropertyKey;
import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.QueryProgress;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.TimestampFunction;
import io.questdb.griffin.engine.functions.columns.IntColumn;
import io.questdb.griffin.engine.functions.columns.LongColumn;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.engine.functions.constants.NullConstant;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.groupby.SumLongGroupByFunction;
import io.questdb.griffin.engine.groupby.SampleByFillNoneNotKeyedRecordCursorFactory;
import io.questdb.griffin.engine.groupby.SampleByFillNoneRecordCursorFactory;
import io.questdb.griffin.engine.groupby.SampleByFillRecordCursorFactory;
import io.questdb.griffin.engine.groupby.TimestampSamplerFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicLong;

import static org.junit.Assert.fail;

/**
 * Keyed FILL tests in this class assert exact row order within each bucket
 * (e.g. London before Paris at 00:00, Paris before London at 01:00). That
 * order comes from AsyncGroupByRecordCursorFactory's hash-merge interleave
 * and is NOT a first-class SAMPLE BY contract. See PR #6946 trade-offs.
 * <p>
 * If AsyncGroupBy's hash sizing, merge strategy, or sharedQueryWorkerCount
 * changes and a keyed FILL test starts failing on row ordering alone, do
 * not re-lock the new order -- wrap the query in {@code ORDER BY ts, <key>}
 * so the assertion depends on a stable contract instead. Tests that already
 * do this are tagged // ORDER BY-safe.
 */
public class SampleByFillTest extends AbstractCairoTest {

    @Test
    public void testExplainFillRange() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO x VALUES (1.0, '2024-01-01T01:00:00.000000Z')");
            // FROM+TO drive the range attribute in toPlan().
            assertQuery("SELECT sum(val), ts FROM x " +
                    "SAMPLE BY 1h FROM '2024-01-01' TO '2024-01-01T04:00:00.000000Z' FILL(NULL) ALIGN TO CALENDAR")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ----------------------------------------------
                            | Id | Operation           | Table | Workers |
                            ----------------------------------------------
                            |  0 | Projection          |       |       1 |
                            |  1 | └─Fill              |       |       1 |
                            |  2 |   └─Stream Group By |       |       1 |
                            |* 3 |     └─Interval Scan | x     |       1 |
                            ----------------------------------------------
                            
                              0 - columns: [sum, ts]
                              1 - stride: 1h
                                  fill: [NULL]
                                  range: ['2024-01-01', '2024-01-01T04:00:00.000000Z')
                              2 - keys: [timestamp_floor_utc('1h', ts, '2024-01-01'::TIMESTAMP, '00:00', null) AS ts]
                                  values: [sum(val)]
                              3 - intervals: ts in [2024-01-01, 2024-01-01T04:00:00Z)
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Sample By Fill
                                  range: ('2024-01-01','2024-01-01T04:00:00.000000Z')
                                  stride: '1h'
                                  fill: null
                                    Async Stream Group By workers: 1
                                      keys: [ts]
                                      keyFunctions: [timestamp_floor_utc('1h',ts,'2024-01-01T00:00:00.000Z')]
                                      values: [sum(val)]
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: x
                                              intervals: [("2024-01-01T00:00:00.000000Z","2024-01-01T03:59:59.999999Z")]
                            """);
        });
    }

    @Test
    public void testExplainOuterOrderByAggregate() throws Exception {
        // Outer ORDER BY on an aggregate column must survive the SAMPLE BY rewrite:
        // the fill cursor only guarantees ts order, so ordering by a non-ts column
        // must emit a sort node (radix-based "Encode sort" for DOUBLE) on top of
        // Sample By Fill.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE weather (city STRING, temp DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO weather VALUES ('London', 10.0, '2024-01-01T00:00:00.000000Z')");
            assertQuery("SELECT ts, city, avg(temp) AS avg FROM weather " +
                    "SAMPLE BY 1h FILL(NULL) ALIGN TO CALENDAR ORDER BY avg")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------------
                            | Id | Operation           | Table   | Workers |
                            ------------------------------------------------
                            |  0 | Sort                |         |       1 |
                            |  1 | └─Fill              |         |       1 |
                            |  2 |   └─Stream Group By |         |       1 |
                            |  3 |     └─Table Scan    | weather |       1 |
                            ------------------------------------------------
                            
                              0 - keys: [avg]
                              1 - stride: 1h
                                  fill: [NULL]
                              2 - keys: [timestamp_floor_utc('1h', ts, null, '00:00', null) AS ts, city]
                                  values: [avg(temp)]
                            """)
                    .assertsPlan("""
                            Encode sort
                              keys: [avg]
                                Sample By Fill
                                  stride: '1h'
                                  fill: null
                                  cached: true
                                    Async Stream Group By workers: 1
                                      segmentKey: timestamp_floor_utc('1h',ts)
                                      keys: [ts,city]
                                      keyFunctions: [timestamp_floor_utc('1h',ts)]
                                      values: [avg(temp)]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: weather
                            """);
        });
    }

    @Test
    public void testExplainOuterOrderByKey() throws Exception {
        // Outer ORDER BY on a key column must survive the SAMPLE BY rewrite --
        // the fill cursor only guarantees ts order. Regression guard: an earlier
        // optimiser pass could drop the outer ORDER BY if it mistook ts ordering
        // for full ordering.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE weather (city STRING, temp DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO weather VALUES ('London', 10.0, '2024-01-01T00:00:00.000000Z')");
            assertQuery("SELECT ts, city, avg(temp) FROM weather " +
                    "SAMPLE BY 1h FILL(NULL) ALIGN TO CALENDAR ORDER BY city")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------------
                            | Id | Operation           | Table   | Workers |
                            ------------------------------------------------
                            |  0 | Sort                |         |       1 |
                            |  1 | └─Fill              |         |       1 |
                            |  2 |   └─Stream Group By |         |       1 |
                            |  3 |     └─Table Scan    | weather |       1 |
                            ------------------------------------------------
                            
                              0 - keys: [city]
                              1 - stride: 1h
                                  fill: [NULL]
                              2 - keys: [timestamp_floor_utc('1h', ts, null, '00:00', null) AS ts, city]
                                  values: [avg(temp)]
                            """)
                    .assertsPlan("""
                            Encode sort
                              keys: [city]
                                Sample By Fill
                                  stride: '1h'
                                  fill: null
                                  cached: true
                                    Async Stream Group By workers: 1
                                      segmentKey: timestamp_floor_utc('1h',ts)
                                      keys: [ts,city]
                                      keyFunctions: [timestamp_floor_utc('1h',ts)]
                                      values: [avg(temp)]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: weather
                            """);
        });
    }

    @Test
    public void testExplainOuterOrderByTs() throws Exception {
        // Outer ORDER BY ts is redundant with the fill cursor's intrinsic ts
        // ordering and the optimiser correctly elides the outer Sort. The plan
        // has Sample By Fill at the top with no wrapping sort.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE weather (city STRING, temp DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO weather VALUES ('London', 10.0, '2024-01-01T00:00:00.000000Z')");
            assertQuery("SELECT ts, city, avg(temp) FROM weather " +
                    "SAMPLE BY 1h FILL(NULL) ALIGN TO CALENDAR ORDER BY ts")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ----------------------------------------------
                            | Id | Operation         | Table   | Workers |
                            ----------------------------------------------
                            |  0 | Fill              |         |       1 |
                            |  1 | └─Stream Group By |         |       1 |
                            |  2 |   └─Table Scan    | weather |       1 |
                            ----------------------------------------------
                            
                              0 - stride: 1h
                                  fill: [NULL]
                              1 - keys: [timestamp_floor_utc('1h', ts, null, '00:00', null) AS ts, city]
                                  values: [avg(temp)]
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Sample By Fill
                              stride: '1h'
                              fill: null
                              cached: true
                                Async Stream Group By workers: 1
                                  segmentKey: timestamp_floor_utc('1h',ts)
                                  keys: [ts,city]
                                  keyFunctions: [timestamp_floor_utc('1h',ts)]
                                  values: [avg(temp)]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: weather
                            """);
        });
    }

    @Test
    public void testExplainOuterOrderByTsCity() throws Exception {
        // Outer ORDER BY ts, city must emit a Sort on top of Sample By Fill
        // because only the leading ts prefix is already satisfied; the trailing
        // city key is not. Regression guard against the optimiser eliding the
        // whole sort based only on the leading key match.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE weather (city STRING, temp DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO weather VALUES ('London', 10.0, '2024-01-01T00:00:00.000000Z')");
            assertQuery("SELECT ts, city, avg(temp) FROM weather " +
                    "SAMPLE BY 1h FILL(NULL) ALIGN TO CALENDAR ORDER BY ts, city")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------------
                            | Id | Operation           | Table   | Workers |
                            ------------------------------------------------
                            |  0 | Sort                |         |       1 |
                            |  1 | └─Fill              |         |       1 |
                            |  2 |   └─Stream Group By |         |       1 |
                            |  3 |     └─Table Scan    | weather |       1 |
                            ------------------------------------------------
                            
                              0 - keys: [ts, city]
                              1 - stride: 1h
                                  fill: [NULL]
                              2 - keys: [timestamp_floor_utc('1h', ts, null, '00:00', null) AS ts, city]
                                  values: [avg(temp)]
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Encode sort
                              keys: [ts, city]
                                Sample By Fill
                                  stride: '1h'
                                  fill: null
                                  cached: true
                                    Async Stream Group By workers: 1
                                      segmentKey: timestamp_floor_utc('1h',ts)
                                      keys: [ts,city]
                                      keyFunctions: [timestamp_floor_utc('1h',ts)]
                                      values: [avg(temp)]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: weather
                            """);
        });
    }

    @Test
    public void testFillConstCharValueAgainstDecimalTarget() throws Exception {
        assertMemoryLeak(() -> {
            // a single-digit fill literal types as CHAR and converts; a non-numeric one is
            // reported against the literal rather than raising per filled row
            execute("CREATE TABLE x (val DECIMAL(10, 2), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO x VALUES " +
                    "(1.00::DECIMAL(10,2), '2024-01-01T00:00:00.000000Z')," +
                    "(3.00::DECIMAL(10,2), '2024-01-01T02:00:00.000000Z')");

            assertQuery("SELECT first(val), ts FROM x SAMPLE BY 1h FILL('5') ALIGN TO CALENDAR")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            first\tts
                            1.00\t2024-01-01T00:00:00.000000Z
                            5.00\t2024-01-01T01:00:00.000000Z
                            3.00\t2024-01-01T02:00:00.000000Z
                            """);

            String sql = "SELECT first(val), ts FROM x SAMPLE BY 1h FILL('a') ALIGN TO CALENDAR";
            assertQuery(sql)
                    .noLeakCheck()
                    .fails(sql.indexOf("'a'"), "inconvertible value: `a` [CHAR -> DECIMAL(10,2)]");
        });
    }

    @Test
    public void testFillConstDecimal128Value() throws Exception {
        assertMemoryLeak(() -> {
            // Non-keyed FILL with a DECIMAL128 constant covers
            // FillRecord.getDecimal128 FILL_CONSTANT branch.
            execute("CREATE TABLE x (val DECIMAL(19, 0), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO x VALUES " +
                    "(cast('1' AS DECIMAL(19,0)), '2024-01-01T00:00:00.000000Z')," +
                    "(cast('3' AS DECIMAL(19,0)), '2024-01-01T02:00:00.000000Z')");
            assertQuery("SELECT first(val), ts FROM x SAMPLE BY 1h FILL(cast('42' as DECIMAL(19,0))) ALIGN TO CALENDAR")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            first\tts
                            1\t2024-01-01T00:00:00.000000Z
                            42\t2024-01-01T01:00:00.000000Z
                            3\t2024-01-01T02:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testFillConstDecimal256Value() throws Exception {
        assertMemoryLeak(() -> {
            // Non-keyed FILL with a DECIMAL256 constant covers
            // FillRecord.getDecimal256 FILL_CONSTANT branch.
            execute("CREATE TABLE x (val DECIMAL(39, 0), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO x VALUES " +
                    "(cast('1' AS DECIMAL(39,0)), '2024-01-01T00:00:00.000000Z')," +
                    "(cast('3' AS DECIMAL(39,0)), '2024-01-01T02:00:00.000000Z')");
            assertQuery("SELECT first(val), ts FROM x SAMPLE BY 1h FILL(cast('42' as DECIMAL(39,0))) ALIGN TO CALENDAR")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            first\tts
                            1\t2024-01-01T00:00:00.000000Z
                            42\t2024-01-01T01:00:00.000000Z
                            3\t2024-01-01T02:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testFillConstLong256ValueRejectedAgainstLongTarget() throws Exception {
        assertMemoryLeak(() -> {
            // A LONG256 fill expression is not convertible to the LONG output of
            // count() via ColumnType.isConvertibleFrom, so the upfront type check
            // rejects it with a clean error. first(val) no longer provides a LONG
            // target: it returns the LONG256 value instead of its low 64 bits.
            execute("CREATE TABLE x (val LONG256, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO x VALUES " +
                    "(cast('0x01' AS LONG256), '2024-01-01T00:00:00.000000Z')," +
                    "(cast('0x03' AS LONG256), '2024-01-01T02:00:00.000000Z')");
            String sql = "SELECT count(val), ts FROM x SAMPLE BY 1h FILL(cast('0x42' as LONG256)) ALIGN TO CALENDAR";
            assertQuery(sql)
                    .noLeakCheck()
                    .fails(sql.indexOf("cast('0x42'"), "fill value of type LONG256 cannot fill column of type LONG");
        });
    }

    @Test
    public void testFillCursorPathOuterProjectionDropsAggregate() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k SYMBOL, i INT, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('a', 1, 10.0, '2024-01-01T00:15:00.000000Z'),
                    ('b', 2, 20.0, '2024-01-01T00:30:00.000000Z'),
                    ('a', 3, 30.0, '2024-01-01T02:20:00.000000Z'),
                    ('b', 4, 40.0, '2024-01-01T03:40:00.000000Z')
                    """);
            final String firstObservation = "SELECT ts, sum(v) sv, last(i) ls FROM t SAMPLE BY 1h %s ALIGN TO FIRST OBSERVATION";
            final String subQuery = "SELECT ts, sum(v) sv, last(i) ls FROM (SELECT * FROM t WHERE v > 0) SAMPLE BY 1h %s";
            assertDroppedAggregate(firstObservation, "FILL(NULL)", """
                    ts\tls
                    2024-01-01T00:15:00.000000Z\t2
                    2024-01-01T01:15:00.000000Z\tnull
                    2024-01-01T02:15:00.000000Z\t3
                    2024-01-01T03:15:00.000000Z\t4
                    """);
            assertDroppedAggregate(firstObservation, "FILL(PREV)", """
                    ts\tls
                    2024-01-01T00:15:00.000000Z\t2
                    2024-01-01T01:15:00.000000Z\t2
                    2024-01-01T02:15:00.000000Z\t3
                    2024-01-01T03:15:00.000000Z\t4
                    """);
            assertDroppedAggregate(firstObservation, "FILL(7)", """
                    ts\tls
                    2024-01-01T00:15:00.000000Z\t2
                    2024-01-01T01:15:00.000000Z\t7
                    2024-01-01T02:15:00.000000Z\t3
                    2024-01-01T03:15:00.000000Z\t4
                    """);
            assertDroppedAggregate(subQuery, "FILL(NULL)", """
                    ts\tls
                    2024-01-01T00:00:00.000000Z\t2
                    2024-01-01T01:00:00.000000Z\tnull
                    2024-01-01T02:00:00.000000Z\t3
                    2024-01-01T03:00:00.000000Z\t4
                    """);
            assertDroppedAggregate(subQuery, "FILL(PREV)", """
                    ts\tls
                    2024-01-01T00:00:00.000000Z\t2
                    2024-01-01T01:00:00.000000Z\t2
                    2024-01-01T02:00:00.000000Z\t3
                    2024-01-01T03:00:00.000000Z\t4
                    """);
            assertDroppedAggregate(subQuery, "FILL(7)", """
                    ts\tls
                    2024-01-01T00:00:00.000000Z\t2
                    2024-01-01T01:00:00.000000Z\t7
                    2024-01-01T02:00:00.000000Z\t3
                    2024-01-01T03:00:00.000000Z\t4
                    """);

            final String nullFill = String.format(firstObservation, "FILL(NULL)");
            execute("CREATE VIEW fo AS (" + nullFill + ")");
            assertQuery("SELECT ts, ls FROM fo")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tls
                            2024-01-01T00:15:00.000000Z\t2
                            2024-01-01T01:15:00.000000Z\tnull
                            2024-01-01T02:15:00.000000Z\t3
                            2024-01-01T03:15:00.000000Z\t4
                            """);
            assertQuery("SELECT ts, ls FROM (" + nullFill + ") WHERE ls > 2")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tls
                            2024-01-01T02:15:00.000000Z\t3
                            2024-01-01T03:15:00.000000Z\t4
                            """);
            assertQuery("SELECT ts, ls FROM (" + nullFill + ") LIMIT 2")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tls
                            2024-01-01T00:15:00.000000Z\t2
                            2024-01-01T01:15:00.000000Z\tnull
                            """);
            assertQuery("SELECT ts, k, ls FROM (SELECT ts, k, sum(v) sv, last(i) ls FROM t SAMPLE BY 1h FILL(PREV) ALIGN TO FIRST OBSERVATION) ORDER BY ts, k")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tk\tls
                            2024-01-01T00:15:00.000000Z\ta\t1
                            2024-01-01T00:15:00.000000Z\tb\t2
                            2024-01-01T01:15:00.000000Z\ta\t1
                            2024-01-01T01:15:00.000000Z\tb\t2
                            2024-01-01T02:15:00.000000Z\ta\t3
                            2024-01-01T02:15:00.000000Z\tb\t2
                            2024-01-01T03:15:00.000000Z\ta\t3
                            2024-01-01T03:15:00.000000Z\tb\t4
                            """);
            assertQuery("SELECT ts, ls FROM (" + nullFill + ")")
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Fill           |       |       1 |
                            |  1 | └─Sample By    |       |       1 |
                            |  2 |   └─Table Scan | t     |       1 |
                            -----------------------------------------
                            
                              0 - stride: 1h
                                  fill: [NULL]
                              1 - stride: 1h
                                  keys: [ts]
                                  values: [last(i) AS ls]
                                  align: first observation
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Sample By Fill
                              stride: '1h'
                              fill: null
                                Sample By
                                  fill: none
                                  values: [last(i)]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: t
                            """);
        });
    }

    @Test
    public void testFillDayStrideAcrossDstOverSampleByCursor() throws Exception {
        // Day strides over a SAMPLE BY cursor keep local midnights on both sides of a DST transition.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE dd (ts TIMESTAMP, sym SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO dd VALUES
                    ('2024-03-29T12:00:00.000000Z', 'A', 1),
                    ('2024-04-02T12:00:00.000000Z', 'B', 2)
                    """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM dd) SAMPLE BY 1d FILL(PREV) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-03-28T23:00:00.000000Z\t1.0
                            2024-03-29T23:00:00.000000Z\t1.0
                            2024-03-30T23:00:00.000000Z\t1.0
                            2024-03-31T22:00:00.000000Z\t1.0
                            2024-04-01T22:00:00.000000Z\t2.0
                            """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM dd) SAMPLE BY 1d FILL(NULL) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin' WITH OFFSET '06:00'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-03-29T05:00:00.000000Z\t1.0
                            2024-03-30T05:00:00.000000Z\tnull
                            2024-03-31T04:00:00.000000Z\tnull
                            2024-04-01T04:00:00.000000Z\tnull
                            2024-04-02T04:00:00.000000Z\t2.0
                            """);
            assertQuery("SELECT ts, sym, sum(v) FROM (SELECT * FROM dd) SAMPLE BY 1d FILL(PREV) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsym\tsum
                            2024-03-28T23:00:00.000000Z\tA\t1.0
                            2024-03-28T23:00:00.000000Z\tB\tnull
                            2024-03-29T23:00:00.000000Z\tA\t1.0
                            2024-03-29T23:00:00.000000Z\tB\tnull
                            2024-03-30T23:00:00.000000Z\tA\t1.0
                            2024-03-30T23:00:00.000000Z\tB\tnull
                            2024-03-31T22:00:00.000000Z\tA\t1.0
                            2024-03-31T22:00:00.000000Z\tB\tnull
                            2024-04-01T22:00:00.000000Z\tA\t1.0
                            2024-04-01T22:00:00.000000Z\tB\t2.0
                            """);
            assertQuery("SELECT ts, sym, sum(v) FROM (SELECT * FROM dd) SAMPLE BY 2d FILL(10) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsym\tsum
                            2024-03-27T23:00:00.000000Z\tA\t1.0
                            2024-03-27T23:00:00.000000Z\tB\t10.0
                            2024-03-29T23:00:00.000000Z\tA\t10.0
                            2024-03-29T23:00:00.000000Z\tB\t10.0
                            2024-03-31T22:00:00.000000Z\tA\t10.0
                            2024-03-31T22:00:00.000000Z\tB\t2.0
                            """);
            execute("CREATE TABLE df (ts TIMESTAMP, sym SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO df VALUES
                    ('2024-10-25T12:00:00.000000Z', 'A', 1),
                    ('2024-10-29T12:00:00.000000Z', 'B', 2)
                    """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM df) SAMPLE BY 1d FILL(PREV) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-10-24T22:00:00.000000Z\t1.0
                            2024-10-25T22:00:00.000000Z\t1.0
                            2024-10-26T22:00:00.000000Z\t1.0
                            2024-10-27T23:00:00.000000Z\t1.0
                            2024-10-28T23:00:00.000000Z\t2.0
                            """);
            assertQuery("SELECT ts, sym, sum(v) FROM (SELECT * FROM df) SAMPLE BY 1d FILL(NULL) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin' WITH OFFSET '06:00'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsym\tsum
                            2024-10-25T04:00:00.000000Z\tA\t1.0
                            2024-10-25T04:00:00.000000Z\tB\tnull
                            2024-10-26T04:00:00.000000Z\tA\tnull
                            2024-10-26T04:00:00.000000Z\tB\tnull
                            2024-10-27T05:00:00.000000Z\tA\tnull
                            2024-10-27T05:00:00.000000Z\tB\tnull
                            2024-10-28T05:00:00.000000Z\tA\tnull
                            2024-10-28T05:00:00.000000Z\tB\tnull
                            2024-10-29T05:00:00.000000Z\tA\tnull
                            2024-10-29T05:00:00.000000Z\tB\t2.0
                            """);
        });
    }

    @Test
    public void testFillDstFallBackOverSampleByCursor() throws Exception {
        // A sub-query source buckets and fills on the grid of a table source: sub-day strides step
        // uniformly in UTC from the zone's standard offset.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE fa (ts TIMESTAMP, sym SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO fa VALUES
                    ('2024-10-26T21:15:00.000000Z', 'A', 1),
                    ('2024-10-27T00:30:00.000000Z', 'A', 2),
                    ('2024-10-27T01:30:00.000000Z', 'B', 3),
                    ('2024-10-27T05:00:00.000000Z', 'B', 4)
                    """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM fa) SAMPLE BY 3h FILL(PREV) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-10-26T20:00:00.000000Z\t1.0
                            2024-10-26T23:00:00.000000Z\t5.0
                            2024-10-27T02:00:00.000000Z\t5.0
                            2024-10-27T05:00:00.000000Z\t4.0
                            """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM fa) SAMPLE BY 3h FILL(NONE) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-10-26T20:00:00.000000Z\t1.0
                            2024-10-26T23:00:00.000000Z\t5.0
                            2024-10-27T05:00:00.000000Z\t4.0
                            """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM fa) SAMPLE BY 2h FILL(10) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin' WITH OFFSET '00:30'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-10-26T19:30:00.000000Z\t1.0
                            2024-10-26T21:30:00.000000Z\t10.0
                            2024-10-26T23:30:00.000000Z\t2.0
                            2024-10-27T01:30:00.000000Z\t3.0
                            2024-10-27T03:30:00.000000Z\t4.0
                            """);
            assertQuery("SELECT ts, sym, sum(v) FROM (SELECT * FROM fa) SAMPLE BY 2h FILL(PREV) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsym\tsum
                            2024-10-26T21:00:00.000000Z\tA\t1.0
                            2024-10-26T21:00:00.000000Z\tB\tnull
                            2024-10-26T23:00:00.000000Z\tA\t2.0
                            2024-10-26T23:00:00.000000Z\tB\tnull
                            2024-10-27T01:00:00.000000Z\tA\t2.0
                            2024-10-27T01:00:00.000000Z\tB\t3.0
                            2024-10-27T03:00:00.000000Z\tA\t2.0
                            2024-10-27T03:00:00.000000Z\tB\t3.0
                            2024-10-27T05:00:00.000000Z\tA\t2.0
                            2024-10-27T05:00:00.000000Z\tB\t4.0
                            """);
            assertQuery("SELECT ts, sym, sum(v) FROM (SELECT * FROM fa) SAMPLE BY 3h FILL(NULL) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsym\tsum
                            2024-10-26T20:00:00.000000Z\tA\t1.0
                            2024-10-26T20:00:00.000000Z\tB\tnull
                            2024-10-26T23:00:00.000000Z\tA\t2.0
                            2024-10-26T23:00:00.000000Z\tB\t3.0
                            2024-10-27T02:00:00.000000Z\tA\tnull
                            2024-10-27T02:00:00.000000Z\tB\tnull
                            2024-10-27T05:00:00.000000Z\tA\tnull
                            2024-10-27T05:00:00.000000Z\tB\t4.0
                            """);
        });
    }

    @Test
    public void testFillDstSpringForwardOverSampleByCursor() throws Exception {
        // A sub-query source buckets and fills on the grid of a table source: sub-day strides step
        // uniformly in UTC from the zone's standard offset.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sp (ts TIMESTAMP, sym SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO sp VALUES
                    ('2024-03-31T00:30:00.000000Z', 'A', 1),
                    ('2024-03-31T05:00:00.000000Z', 'B', 2),
                    ('2024-03-31T08:10:00.000000Z', 'A', 3)
                    """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM sp) SAMPLE BY 2h FILL(PREV) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-03-30T23:00:00.000000Z\t1.0
                            2024-03-31T01:00:00.000000Z\t1.0
                            2024-03-31T03:00:00.000000Z\t1.0
                            2024-03-31T05:00:00.000000Z\t2.0
                            2024-03-31T07:00:00.000000Z\t3.0
                            """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM sp) SAMPLE BY 2h FILL(NONE) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-03-30T23:00:00.000000Z\t1.0
                            2024-03-31T05:00:00.000000Z\t2.0
                            2024-03-31T07:00:00.000000Z\t3.0
                            """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM sp) SAMPLE BY 2h FILL(NULL) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin' WITH OFFSET '00:30'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-03-30T23:30:00.000000Z\t1.0
                            2024-03-31T01:30:00.000000Z\tnull
                            2024-03-31T03:30:00.000000Z\t2.0
                            2024-03-31T05:30:00.000000Z\tnull
                            2024-03-31T07:30:00.000000Z\t3.0
                            """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM sp) SAMPLE BY 3h FILL(10) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-03-30T23:00:00.000000Z\t1.0
                            2024-03-31T02:00:00.000000Z\t10.0
                            2024-03-31T05:00:00.000000Z\t2.0
                            2024-03-31T08:00:00.000000Z\t3.0
                            """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM sp) SAMPLE BY 2h FILL(LINEAR) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tsum
                            2024-03-30T23:00:00.000000Z\t1.0
                            2024-03-31T01:00:00.000000Z\t1.3333333333333333
                            2024-03-31T03:00:00.000000Z\t1.6666666666666667
                            2024-03-31T05:00:00.000000Z\t2.0
                            2024-03-31T07:00:00.000000Z\t3.0
                            """);
            assertQuery("SELECT ts, sym, sum(v) FROM (SELECT * FROM sp) SAMPLE BY 2h FILL(PREV) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsym\tsum
                            2024-03-30T23:00:00.000000Z\tA\t1.0
                            2024-03-30T23:00:00.000000Z\tB\tnull
                            2024-03-31T01:00:00.000000Z\tA\t1.0
                            2024-03-31T01:00:00.000000Z\tB\tnull
                            2024-03-31T03:00:00.000000Z\tA\t1.0
                            2024-03-31T03:00:00.000000Z\tB\tnull
                            2024-03-31T05:00:00.000000Z\tA\t1.0
                            2024-03-31T05:00:00.000000Z\tB\t2.0
                            2024-03-31T07:00:00.000000Z\tA\t3.0
                            2024-03-31T07:00:00.000000Z\tB\t2.0
                            """);
            assertQuery("SELECT ts, sym, sum(v) FROM (SELECT * FROM sp) SAMPLE BY 2h FILL(NULL) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin' WITH OFFSET '00:30'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsym\tsum
                            2024-03-30T23:30:00.000000Z\tA\t1.0
                            2024-03-30T23:30:00.000000Z\tB\tnull
                            2024-03-31T01:30:00.000000Z\tA\tnull
                            2024-03-31T01:30:00.000000Z\tB\tnull
                            2024-03-31T03:30:00.000000Z\tA\tnull
                            2024-03-31T03:30:00.000000Z\tB\t2.0
                            2024-03-31T05:30:00.000000Z\tA\tnull
                            2024-03-31T05:30:00.000000Z\tB\tnull
                            2024-03-31T07:30:00.000000Z\tA\t3.0
                            2024-03-31T07:30:00.000000Z\tB\tnull
                            """);
            assertQuery("SELECT ts, sym, sum(v) FROM (SELECT * FROM sp) SAMPLE BY 3h FILL(10) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsym\tsum
                            2024-03-30T23:00:00.000000Z\tA\t1.0
                            2024-03-30T23:00:00.000000Z\tB\t10.0
                            2024-03-31T02:00:00.000000Z\tA\t10.0
                            2024-03-31T02:00:00.000000Z\tB\t10.0
                            2024-03-31T05:00:00.000000Z\tA\t10.0
                            2024-03-31T05:00:00.000000Z\tB\t2.0
                            2024-03-31T08:00:00.000000Z\tA\t3.0
                            2024-03-31T08:00:00.000000Z\tB\t10.0
                            """);
            execute("CREATE TABLE ny (ts TIMESTAMP, sym SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO ny VALUES
                    ('2024-03-10T05:30:00.000000Z', 'A', 1),
                    ('2024-03-10T09:10:00.000000Z', 'B', 2)
                    """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM ny) SAMPLE BY 2h FILL(PREV) ALIGN TO CALENDAR TIME ZONE 'America/New_York'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-03-10T05:00:00.000000Z\t1.0
                            2024-03-10T07:00:00.000000Z\t1.0
                            2024-03-10T09:00:00.000000Z\t2.0
                            """);
            assertQuery("SELECT ts, sym, sum(v) FROM (SELECT * FROM ny) SAMPLE BY 2h FILL(NULL) ALIGN TO CALENDAR TIME ZONE 'America/New_York'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsym\tsum
                            2024-03-10T05:00:00.000000Z\tA\t1.0
                            2024-03-10T05:00:00.000000Z\tB\tnull
                            2024-03-10T07:00:00.000000Z\tA\tnull
                            2024-03-10T07:00:00.000000Z\tB\tnull
                            2024-03-10T09:00:00.000000Z\tA\tnull
                            2024-03-10T09:00:00.000000Z\tB\t2.0
                            """);
            execute("CREATE TABLE sp2 (ts TIMESTAMP, sym SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO sp2 VALUES
                    ('2024-03-31T05:00:00.000000Z', 'A', 3),
                    ('2024-03-31T09:45:00.000000Z', 'B', 4)
                    """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM sp2) TIMESTAMP(ts) SAMPLE BY 2h FROM '2024-03-30T22:00:00' FILL(NULL) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-03-30T21:00:00.000000Z\tnull
                            2024-03-30T23:00:00.000000Z\tnull
                            2024-03-31T01:00:00.000000Z\tnull
                            2024-03-31T03:00:00.000000Z\tnull
                            2024-03-31T05:00:00.000000Z\t3.0
                            2024-03-31T07:00:00.000000Z\tnull
                            2024-03-31T09:00:00.000000Z\t4.0
                            """);
            assertQuery("SELECT ts, sym, sum(v) FROM (SELECT * FROM sp2) TIMESTAMP(ts) SAMPLE BY 2h FROM '2024-03-30T22:00:00' FILL(PREV) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsym\tsum
                            2024-03-30T21:00:00.000000Z\tA\tnull
                            2024-03-30T21:00:00.000000Z\tB\tnull
                            2024-03-30T23:00:00.000000Z\tA\tnull
                            2024-03-30T23:00:00.000000Z\tB\tnull
                            2024-03-31T01:00:00.000000Z\tA\tnull
                            2024-03-31T01:00:00.000000Z\tB\tnull
                            2024-03-31T03:00:00.000000Z\tA\tnull
                            2024-03-31T03:00:00.000000Z\tB\tnull
                            2024-03-31T05:00:00.000000Z\tA\t3.0
                            2024-03-31T05:00:00.000000Z\tB\tnull
                            2024-03-31T07:00:00.000000Z\tA\t3.0
                            2024-03-31T07:00:00.000000Z\tB\tnull
                            2024-03-31T09:00:00.000000Z\tA\t3.0
                            2024-03-31T09:00:00.000000Z\tB\t4.0
                            """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM sp2) TIMESTAMP(ts) SAMPLE BY 3h FROM '2024-03-30T22:00:00' TO '2024-03-31T14:00:00' FILL(PREV) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-03-30T21:00:00.000000Z\tnull
                            2024-03-31T00:00:00.000000Z\tnull
                            2024-03-31T03:00:00.000000Z\t3.0
                            2024-03-31T06:00:00.000000Z\t3.0
                            2024-03-31T09:00:00.000000Z\t4.0
                            """);
        });
    }

    @Test
    public void testFillFromDayStrideTimezoneOverSampleByCursor() throws Exception {
        // A day-or-longer stride over a SAMPLE BY cursor anchors FROM at local time, like the table route.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE dd (ts TIMESTAMP, sym SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO dd VALUES
                    ('2024-03-29T12:00:00.000000Z', 'A', 1),
                    ('2024-04-02T12:00:00.000000Z', 'B', 2)
                    """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM dd) TIMESTAMP(ts) SAMPLE BY 1d FROM '2024-03-27' ALIGN TO CALENDAR TIME ZONE '+01:00'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-03-28T23:00:00.000000Z\t1.0
                            2024-04-01T23:00:00.000000Z\t2.0
                            """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM dd) TIMESTAMP(ts) SAMPLE BY 1d FROM '2024-03-27' FILL(NULL) ALIGN TO CALENDAR TIME ZONE '+01:00'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-03-26T23:00:00.000000Z\tnull
                            2024-03-27T23:00:00.000000Z\tnull
                            2024-03-28T23:00:00.000000Z\t1.0
                            2024-03-29T23:00:00.000000Z\tnull
                            2024-03-30T23:00:00.000000Z\tnull
                            2024-03-31T23:00:00.000000Z\tnull
                            2024-04-01T23:00:00.000000Z\t2.0
                            """);
            assertQuery("SELECT ts, sym, sum(v) FROM (SELECT * FROM dd) TIMESTAMP(ts) SAMPLE BY 1d FROM '2024-03-27' FILL(PREV) ALIGN TO CALENDAR TIME ZONE '+01:00'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsym\tsum
                            2024-03-26T23:00:00.000000Z\tA\tnull
                            2024-03-26T23:00:00.000000Z\tB\tnull
                            2024-03-27T23:00:00.000000Z\tA\tnull
                            2024-03-27T23:00:00.000000Z\tB\tnull
                            2024-03-28T23:00:00.000000Z\tA\t1.0
                            2024-03-28T23:00:00.000000Z\tB\tnull
                            2024-03-29T23:00:00.000000Z\tA\t1.0
                            2024-03-29T23:00:00.000000Z\tB\tnull
                            2024-03-30T23:00:00.000000Z\tA\t1.0
                            2024-03-30T23:00:00.000000Z\tB\tnull
                            2024-03-31T23:00:00.000000Z\tA\t1.0
                            2024-03-31T23:00:00.000000Z\tB\tnull
                            2024-04-01T23:00:00.000000Z\tA\t1.0
                            2024-04-01T23:00:00.000000Z\tB\t2.0
                            """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM dd) TIMESTAMP(ts) SAMPLE BY 1d FROM '2024-03-27' ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-03-28T23:00:00.000000Z\t1.0
                            2024-04-01T22:00:00.000000Z\t2.0
                            """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM dd) TIMESTAMP(ts) SAMPLE BY 1d FROM '2024-03-27' FILL(PREV) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-03-26T23:00:00.000000Z\tnull
                            2024-03-27T23:00:00.000000Z\tnull
                            2024-03-28T23:00:00.000000Z\t1.0
                            2024-03-29T23:00:00.000000Z\t1.0
                            2024-03-30T23:00:00.000000Z\t1.0
                            2024-03-31T22:00:00.000000Z\t1.0
                            2024-04-01T22:00:00.000000Z\t2.0
                            """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM dd) TIMESTAMP(ts) SAMPLE BY 1d FROM '2024-03-31T12:00:00' ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-04-02T10:00:00.000000Z\t2.0
                            """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM dd WHERE ts > '2024-04-01') TIMESTAMP(ts) SAMPLE BY 1d FROM '2024-03-20' ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-04-01T22:00:00.000000Z\t2.0
                            """);
            assertQuery("SELECT ts, sym, sum(v) FROM (SELECT * FROM dd) TIMESTAMP(ts) SAMPLE BY 2d FROM '2024-03-27' TO '2024-04-04' FILL(10) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsym\tsum
                            2024-03-26T23:00:00.000000Z\tA\t10.0
                            2024-03-26T23:00:00.000000Z\tB\t10.0
                            2024-03-28T23:00:00.000000Z\tA\t1.0
                            2024-03-28T23:00:00.000000Z\tB\t10.0
                            2024-03-30T23:00:00.000000Z\tA\t10.0
                            2024-03-30T23:00:00.000000Z\tB\t10.0
                            2024-04-01T22:00:00.000000Z\tA\t10.0
                            2024-04-01T22:00:00.000000Z\tB\t2.0
                            """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM dd) TIMESTAMP(ts) SAMPLE BY 1M FROM '2024-01-01' FILL(NULL) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2023-12-31T23:00:00.000000Z\tnull
                            2024-01-31T23:00:00.000000Z\tnull
                            2024-02-29T23:00:00.000000Z\t1.0
                            2024-03-31T22:00:00.000000Z\t2.0
                            """);
        });
    }

    @Test
    public void testFillFromEqualsToAccepted() throws Exception {
        // Companion of testFillFromGreaterThanToRejected: FROM == TO must NOT
        // raise -- a zero-length range is valid (matches HORIZON JOIN RANGE
        // and REFRESH RANGE precedents). The TO bound is exclusive in
        // SAMPLE BY, so FROM == TO yields zero rows; the test asserts empty
        // result rather than the exception path.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES (1.0, '2024-01-05T12:00:00.000000Z')");
            assertQuery("SELECT ts, sum(val) FROM t " +
                    "SAMPLE BY 1d FROM '2024-01-05' TO '2024-01-05' FILL(NULL) ALIGN TO CALENDAR")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("ts\tsum\n");
        });
    }

    @Test
    public void testFillFromGreaterThanToRejected() throws Exception {
        // Pin SAMPLE BY ... FILL ... FROM '<later>' TO '<earlier>' to a
        // position-pointing SqlException at cursor.of() time. Aligns SAMPLE BY
        // with the existing time-range constructs:
        //   - HORIZON JOIN RANGE     (SqlCodeGenerator.java:1690-1691)
        //     "FROM must be less than or equal to TO"
        //   - REFRESH ... RANGE      (SqlCompilerImpl.java:3281-3283)
        //     "TO timestamp must not be earlier than FROM timestamp"
        // FROM == TO is allowed (single-point range). The check fires only
        // when both bounds are concrete (LONG_NULL on either side leaves the
        // bound unset and the validation no-ops). Covers every fill mode
        // (NULL, PREV, constant) and both keyed and non-keyed paths.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k SYMBOL, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES " +
                    "('A', 1.0, '2024-01-01T00:00:00.000000Z')," +
                    "('A', 2.0, '2024-01-05T00:00:00.000000Z')");
            for (String spec : new String[]{
                    "FILL(NULL)",
                    "FILL(PREV)",
                    "FILL(0.0)"
            }) {
                final String sql = "SELECT ts, sum(val) FROM t " +
                        "SAMPLE BY 1d FROM '2024-01-10' TO '2024-01-05' " + spec + " ALIGN TO CALENDAR";
                assertQuery(sql)
                        .noLeakCheck()
                        .fails(sql.indexOf("'2024-01-05'"), "TO timestamp must not be earlier than FROM timestamp");
            }
            // Keyed: FILL(PREV) takes the keyed pass-1 path; same guard fires.
            final String keyedSql = "SELECT ts, k, sum(val) FROM t " +
                    "SAMPLE BY 1d FROM '2024-01-10' TO '2024-01-05' FILL(PREV) ALIGN TO CALENDAR";
            assertQuery(keyedSql)
                    .noLeakCheck()
                    .fails(keyedSql.indexOf("'2024-01-05'"), "TO timestamp must not be earlier than FROM timestamp");
        });
    }

    @Test
    public void testFillFromGreaterThanToRejectedAtRuntime() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    (1.0, '2024-01-01T00:00:00.000000Z'),
                    (2.0, '2024-01-05T00:00:00.000000Z')
                    """);
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, 1_704_844_800_000_000L);
            bindVariableService.setTimestamp(1, 1_704_412_800_000_000L);
            final String bindSql = "SELECT ts, sum(val) FROM t SAMPLE BY 1d FROM $1 TO $2 FILL(NULL)";
            assertQuery(bindSql)
                    .noLeakCheck()
                    .fails(bindSql.indexOf("$2"), "TO timestamp must not be earlier than FROM timestamp");
            final String functionSql = "SELECT ts, sum(val) FROM t SAMPLE BY 1d FROM dateadd('d', 4, now()) TO now() FILL(PREV)";
            assertQuery(functionSql)
                    .noLeakCheck()
                    .fails(functionSql.indexOf("TO now()") + 3, "TO timestamp must not be earlier than FROM timestamp");
            assertQuery("SELECT ts, sum(val) FROM t SAMPLE BY 1d FROM $1 TO $2")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("ts\tsum\n");
        });
    }

    @Test
    public void testFillFromWithOffsetOverSampleByCursor() throws Exception {
        // A SAMPLE BY cursor anchors its buckets at FROM plus OFFSET, as the GROUP BY path does, and its fill grid
        // does the same.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sp2 (ts TIMESTAMP, sym SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO sp2 VALUES
                    ('2024-03-31T05:00:00.000000Z', 'A', 3),
                    ('2024-03-31T09:45:00.000000Z', 'B', 4)
                    """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM sp2) TIMESTAMP(ts) SAMPLE BY 2h FROM '2024-03-30T22:00:00' ALIGN TO CALENDAR WITH OFFSET '00:30'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-03-31T04:30:00.000000Z\t3.0
                            2024-03-31T08:30:00.000000Z\t4.0
                            """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM sp2) TIMESTAMP(ts) SAMPLE BY 2h FROM '2024-03-30T22:00:00' FILL(NULL) ALIGN TO CALENDAR WITH OFFSET '00:30'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-03-30T22:30:00.000000Z\tnull
                            2024-03-31T00:30:00.000000Z\tnull
                            2024-03-31T02:30:00.000000Z\tnull
                            2024-03-31T04:30:00.000000Z\t3.0
                            2024-03-31T06:30:00.000000Z\tnull
                            2024-03-31T08:30:00.000000Z\t4.0
                            """);
            assertQuery("SELECT ts, sym, sum(v) FROM (SELECT * FROM sp2) TIMESTAMP(ts) SAMPLE BY 2h FROM '2024-03-30T22:00:00' FILL(PREV) ALIGN TO CALENDAR WITH OFFSET '00:30'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsym\tsum
                            2024-03-30T22:30:00.000000Z\tA\tnull
                            2024-03-30T22:30:00.000000Z\tB\tnull
                            2024-03-31T00:30:00.000000Z\tA\tnull
                            2024-03-31T00:30:00.000000Z\tB\tnull
                            2024-03-31T02:30:00.000000Z\tA\tnull
                            2024-03-31T02:30:00.000000Z\tB\tnull
                            2024-03-31T04:30:00.000000Z\tA\t3.0
                            2024-03-31T04:30:00.000000Z\tB\tnull
                            2024-03-31T06:30:00.000000Z\tA\t3.0
                            2024-03-31T06:30:00.000000Z\tB\tnull
                            2024-03-31T08:30:00.000000Z\tA\t3.0
                            2024-03-31T08:30:00.000000Z\tB\t4.0
                            """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM sp2) TIMESTAMP(ts) SAMPLE BY 2h FROM '2024-03-30T22:00:00' ALIGN TO CALENDAR TIME ZONE '+01:00' WITH OFFSET '00:30'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-03-31T03:30:00.000000Z\t3.0
                            2024-03-31T09:30:00.000000Z\t4.0
                            """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM sp2) TIMESTAMP(ts) SAMPLE BY 2h FROM '2024-03-30T22:00:00' FILL(NULL) ALIGN TO CALENDAR TIME ZONE '+01:00' WITH OFFSET '00:30'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-03-30T21:30:00.000000Z\tnull
                            2024-03-30T23:30:00.000000Z\tnull
                            2024-03-31T01:30:00.000000Z\tnull
                            2024-03-31T03:30:00.000000Z\t3.0
                            2024-03-31T05:30:00.000000Z\tnull
                            2024-03-31T07:30:00.000000Z\tnull
                            2024-03-31T09:30:00.000000Z\t4.0
                            """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM sp2) TIMESTAMP(ts) SAMPLE BY 2h FROM '2024-03-30T22:00:00' FILL(10) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin' WITH OFFSET '00:30'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-03-30T21:30:00.000000Z\t10.0
                            2024-03-30T23:30:00.000000Z\t10.0
                            2024-03-31T01:30:00.000000Z\t10.0
                            2024-03-31T03:30:00.000000Z\t3.0
                            2024-03-31T05:30:00.000000Z\t10.0
                            2024-03-31T07:30:00.000000Z\t10.0
                            2024-03-31T09:30:00.000000Z\t4.0
                            """);
            execute("CREATE TABLE dd (ts TIMESTAMP, sym SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO dd VALUES
                    ('2024-03-29T12:00:00.000000Z', 'A', 1),
                    ('2024-04-02T12:00:00.000000Z', 'B', 2)
                    """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM dd) TIMESTAMP(ts) SAMPLE BY 1d FROM '2024-03-27' ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin' WITH OFFSET '06:00'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-03-29T05:00:00.000000Z\t1.0
                            2024-04-02T04:00:00.000000Z\t2.0
                            """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM dd) TIMESTAMP(ts) SAMPLE BY 1d FROM '2024-03-27' FILL(NULL) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin' WITH OFFSET '06:00'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-03-27T05:00:00.000000Z\tnull
                            2024-03-28T05:00:00.000000Z\tnull
                            2024-03-29T05:00:00.000000Z\t1.0
                            2024-03-30T05:00:00.000000Z\tnull
                            2024-03-31T04:00:00.000000Z\tnull
                            2024-04-01T04:00:00.000000Z\tnull
                            2024-04-02T04:00:00.000000Z\t2.0
                            """);
            assertQuery("SELECT ts, sym, sum(v) FROM (SELECT * FROM dd) TIMESTAMP(ts) SAMPLE BY 1d FROM '2024-03-27' FILL(PREV) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin' WITH OFFSET '06:00'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsym\tsum
                            2024-03-27T05:00:00.000000Z\tA\tnull
                            2024-03-27T05:00:00.000000Z\tB\tnull
                            2024-03-28T05:00:00.000000Z\tA\tnull
                            2024-03-28T05:00:00.000000Z\tB\tnull
                            2024-03-29T05:00:00.000000Z\tA\t1.0
                            2024-03-29T05:00:00.000000Z\tB\tnull
                            2024-03-30T05:00:00.000000Z\tA\t1.0
                            2024-03-30T05:00:00.000000Z\tB\tnull
                            2024-03-31T04:00:00.000000Z\tA\t1.0
                            2024-03-31T04:00:00.000000Z\tB\tnull
                            2024-04-01T04:00:00.000000Z\tA\t1.0
                            2024-04-01T04:00:00.000000Z\tB\tnull
                            2024-04-02T04:00:00.000000Z\tA\t1.0
                            2024-04-02T04:00:00.000000Z\tB\t2.0
                            """);
        });
    }

    @Test
    public void testFillFromNegativeOffsetAtFromBoundary() throws Exception {
        // Regression for PR #6946 C1. With FROM + negative OFFSET, the
        // floor grid is anchored at effectiveOffset = FROM + OFFSET, which
        // lies strictly below FROM. Data at/near FROM floors to a bucket
        // below FROM, making firstTs < fromTs on the first hasNext() call.
        // Before the fix, initialize() anchored the sampler at
        // firstTs + calendarOffset (double-shift) and the next hasNext()
        // tripped the "data row timestamp precedes next bucket" guard.
        //
        // With stride=1h, effectiveOffset=04:30, data rows at 05:00 (floors
        // to 04:30) and 05:30 (floors to 05:30) map to two distinct buckets.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES " +
                    "(1.0, '2024-01-01T05:00:00.000000Z')," +
                    "(2.0, '2024-01-01T05:30:00.000000Z')");
            assertQuery("SELECT ts, sum(val) FROM t " +
                    "SAMPLE BY 1h FROM '2024-01-01T05:00:00.000000Z' TO '2024-01-01T06:30:00.000000Z' " +
                    "FILL(NULL) ALIGN TO CALENDAR WITH OFFSET '-00:30'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-01-01T04:30:00.000000Z\t1.0
                            2024-01-01T05:30:00.000000Z\t2.0
                            """);
        });
    }

    @Test
    public void testFillFromNegativeOffsetEqualsStride() throws Exception {
        // Parity regression: FILL output must equal non-FILL output plus
        // fill rows for missing labels in non-FILL's set. With FROM=12:00
        // and OFFSET=-01:00 on a 1h stride, FROM lies on the offset-shifted
        // grid (effectiveOffset=11:00, grid={..., 11:00, 12:00, 13:00, ...}).
        // The shortcut fromTs + calendarOffset = 11:00 lies strictly below
        // floor(fromTs) = 12:00; the bucket [11:00, 12:00) does not overlap
        // [FROM=12:00, TO=15:00) and the WHERE filter ts >= 12:00 rejects
        // any data that could land on the 11:00 label. Non-FILL never
        // produces 11:00 for any data placement, so FILL must not either.
        // The Math.max(effectiveOffset, round(fromTs)) fix picks 12:00.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES (1.0, '2024-01-01T13:00:00.000000Z')");
            assertQuery("SELECT ts, sum(val) FROM t " +
                    "SAMPLE BY 1h FROM '2024-01-01T12:00:00.000000Z' TO '2024-01-01T15:00:00.000000Z' " +
                    "FILL(NULL) ALIGN TO CALENDAR WITH OFFSET '-01:00'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-01-01T12:00:00.000000Z\tnull
                            2024-01-01T13:00:00.000000Z\t1.0
                            2024-01-01T14:00:00.000000Z\tnull
                            """);
        });
    }

    @Test
    public void testFillFromNegativeOffsetEqualsStrideEmptyBase() throws Exception {
        // Same parity rule as testFillFromNegativeOffsetEqualsStride applied
        // to the initialize() empty-base branch. With FROM, TO, and OFFSET
        // set but no rows in the base cursor, FILL still emits one fill row
        // per grid label whose bucket overlaps [FROM, TO). The leading
        // bucket at fromTs + calendarOffset must not appear in the empty
        // case either.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertQuery("SELECT ts, sum(val) FROM t " +
                    "SAMPLE BY 1h FROM '2024-01-01T12:00:00.000000Z' TO '2024-01-01T15:00:00.000000Z' " +
                    "FILL(NULL) ALIGN TO CALENDAR WITH OFFSET '-01:00'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-01-01T12:00:00.000000Z\tnull
                            2024-01-01T13:00:00.000000Z\tnull
                            2024-01-01T14:00:00.000000Z\tnull
                            """);
        });
    }

    @Test
    public void testFillFromNegativeOffsetGreaterThanStride() throws Exception {
        // Parity regression with |OFFSET| > stride. effectiveOffset=10:00
        // and floor(fromTs)=12:00 differ by two strides, not one. The
        // current shortcut fromTs + calendarOffset = 10:00 would emit two
        // leading buckets [10:00, 11:00) and [11:00, 12:00), both below
        // FROM and both unreachable to data via the WHERE filter. The
        // Math.max(effectiveOffset, round(fromTs)) expression must pick
        // round(fromTs) = 12:00 here.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES (1.0, '2024-01-01T13:00:00.000000Z')");
            assertQuery("SELECT ts, sum(val) FROM t " +
                    "SAMPLE BY 1h FROM '2024-01-01T12:00:00.000000Z' TO '2024-01-01T15:00:00.000000Z' " +
                    "FILL(NULL) ALIGN TO CALENDAR WITH OFFSET '-02:00'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-01-01T12:00:00.000000Z\tnull
                            2024-01-01T13:00:00.000000Z\t1.0
                            2024-01-01T14:00:00.000000Z\tnull
                            """);
        });
    }

    @Test
    public void testFillFromNegativeOffsetKeyed() throws Exception {
        // Keyed variant of testFillFromNegativeOffsetAtFromBoundary -- exercises
        // the keyed pass-2 emission path with the corrected grid anchor.
        // Two keys ('A', 'B'); at 05:30 A has no data so FILL(PREV) carries its
        // 04:30 value (1.0) forward. Wrapped in ORDER BY ts, k for stable
        // within-bucket ordering independent of AsyncGroupBy's hash-merge
        // interleave (see class javadoc).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k SYMBOL, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES " +
                    "('A', 1.0, '2024-01-01T05:00:00.000000Z')," +
                    "('B', 2.0, '2024-01-01T05:00:00.000000Z')," +
                    "('B', 3.0, '2024-01-01T05:30:00.000000Z')");
            assertQuery("SELECT * FROM (" +
                    "SELECT ts, k, sum(val) FROM t " +
                    "SAMPLE BY 1h FROM '2024-01-01T05:00:00.000000Z' TO '2024-01-01T06:30:00.000000Z' " +
                    "FILL(PREV) ALIGN TO CALENDAR WITH OFFSET '-00:30'" +
                    ") ORDER BY ts, k")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tk\tsum
                            2024-01-01T04:30:00.000000Z\tA\t1.0
                            2024-01-01T04:30:00.000000Z\tB\t2.0
                            2024-01-01T05:30:00.000000Z\tA\t1.0
                            2024-01-01T05:30:00.000000Z\tB\t3.0
                            """);
        });
    }

    @Test
    public void testFillFromNegativeOffsetNoTo() throws Exception {
        // FROM + negative OFFSET without TO -- covers the hasExplicitTo=false
        // termination path with the corrected grid anchor. Data at 05:00
        // floors to 04:30; data at 05:30 floors to 05:30. Without TO, no
        // trailing fills beyond the last data row.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES " +
                    "(1.0, '2024-01-01T05:00:00.000000Z')," +
                    "(2.0, '2024-01-01T05:30:00.000000Z')");
            assertQuery("SELECT ts, sum(val) FROM t " +
                    "SAMPLE BY 1h FROM '2024-01-01T05:00:00.000000Z' " +
                    "FILL(NULL) ALIGN TO CALENDAR WITH OFFSET '-00:30'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-01-01T04:30:00.000000Z\t1.0
                            2024-01-01T05:30:00.000000Z\t2.0
                            """);
        });
    }

    @Test
    public void testFillFromPositiveOffsetAtFromBoundary() throws Exception {
        // Positive OFFSET sibling of testFillFromNegativeOffsetAtFromBoundary.
        // effectiveOffset = FROM + OFFSET = 05:30 sits ABOVE FROM; data below
        // effectiveOffset clamps up via the `if (micros < offset) return offset`
        // branch in Micros.floor*. So firstTs = 05:30 >= fromTs = 05:00,
        // the C1-fixed branch is not taken, and this path hits the standard
        // else branch. Test pins the positive-offset behavior alongside the
        // negative-offset regression.
        //
        // Data at 05:00 clamps up to 05:30. Data at 05:30 floors to 05:30.
        // Data at 06:00 floors to 05:30 (within [05:30, 06:30)).
        // All three rows aggregate into the 05:30 bucket.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES " +
                    "(1.0, '2024-01-01T05:00:00.000000Z')," +
                    "(2.0, '2024-01-01T05:30:00.000000Z')," +
                    "(3.0, '2024-01-01T06:00:00.000000Z')");
            assertQuery("SELECT ts, sum(val) FROM t " +
                    "SAMPLE BY 1h FROM '2024-01-01T05:00:00.000000Z' TO '2024-01-01T06:30:00.000000Z' " +
                    "FILL(NULL) ALIGN TO CALENDAR WITH OFFSET '+00:30'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-01-01T05:30:00.000000Z\t6.0
                            """);
        });
    }

    @Test
    public void testFillIPv4Keyed() throws Exception {
        assertMemoryLeak(() -> {
            // Keyed SAMPLE BY with an IPv4 key column and FILL(NULL).
            // Covers FillRecord.getIPv4 FILL_KEY branch plus the default null
            // returns used for aggregate columns of absent keys.
            execute("CREATE TABLE traffic (ip IPV4, bytes LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO traffic VALUES " +
                    "('10.0.0.1', 100, '2024-01-01T00:00:00.000000Z')," +
                    "('10.0.0.2', 200, '2024-01-01T00:00:00.000000Z')," +
                    "('10.0.0.2', 210, '2024-01-01T01:00:00.000000Z')," +
                    "('10.0.0.1', 110, '2024-01-01T02:00:00.000000Z')");
            assertQuery("SELECT ts, ip, sum(bytes) FROM traffic SAMPLE BY 1h FILL(NULL) ALIGN TO CALENDAR ORDER BY ts, ip")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tip\tsum
                            2024-01-01T00:00:00.000000Z\t10.0.0.1\t100
                            2024-01-01T00:00:00.000000Z\t10.0.0.2\t200
                            2024-01-01T01:00:00.000000Z\t10.0.0.1\tnull
                            2024-01-01T01:00:00.000000Z\t10.0.0.2\t210
                            2024-01-01T02:00:00.000000Z\t10.0.0.1\t110
                            2024-01-01T02:00:00.000000Z\t10.0.0.2\tnull
                            """);
        });
    }

    @Test
    public void testFillInsufficientFillValues() throws Exception {
        assertMemoryLeak(() -> {
            // With 7 aggregates and only 5 fill specs, the query must be rejected
            // rather than silently padding the missing slots with null. The
            // single-element broadcast form (bare FILL(PREV) or FILL(NULL)) is
            // exempt and covered elsewhere. Error position points at the first
            // fill expression.
            execute("CREATE TABLE t (ts TIMESTAMP, a DOUBLE, b DOUBLE, c DOUBLE, d DOUBLE, e DOUBLE, f DOUBLE, g DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 1, 2, 3, 4, 5, 6, 7)");
            assertQuery("SELECT ts, sum(a), sum(b), sum(c), sum(d), sum(e), sum(f), sum(g) FROM t SAMPLE BY 1h FILL(PREV, PREV, PREV, PREV, 0) ALIGN TO CALENDAR")
                    .noLeakCheck()
                    .fails(91, "not enough fill values");
        });
    }

    @Test
    public void testFillKeyedAsOfJoinConsumesFillCursor() throws Exception {
        // SAMPLE BY ... FILL(PREV) inside an ASOF JOIN. The fill factory now
        // exposes recordCursorSupportsRandomAccess=false, a behaviour change
        // vs master that the plan-only ExplainPlanTest snapshots cannot catch.
        // Asserts that the join consumer reads every fill and data row,
        // including rows produced by FILL_PREV emission, and that the ASOF
        // pairing on (sym, ts) lands the correct rate value per row.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE prices (sym SYMBOL, price DOUBLE, ts TIMESTAMP) " +
                    "TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE rates (sym SYMBOL, rate DOUBLE, ts TIMESTAMP) " +
                    "TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO prices VALUES " +
                    "('A', 1.0, '2024-01-01T00:00:00.000000Z')," +
                    "('B', 2.0, '2024-01-01T00:00:00.000000Z')," +
                    "('A', 3.0, '2024-01-01T02:00:00.000000Z')," +
                    "('B', 4.0, '2024-01-01T02:00:00.000000Z')");
            execute("INSERT INTO rates VALUES " +
                    "('A', 1.1, '2024-01-01T00:00:00.000000Z')," +
                    "('B', 2.2, '2024-01-01T00:00:00.000000Z')");
            assertQuery("SELECT * FROM (" +
                    "SELECT f.ts, f.sym, f.fv, r.rate FROM (" +
                    "SELECT ts, sym, first(price) fv FROM prices " +
                    "SAMPLE BY 1h FILL(PREV) ALIGN TO CALENDAR" +
                    ") f ASOF JOIN rates r ON f.sym = r.sym" +
                    ") ORDER BY ts, sym")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym\tfv\trate
                            2024-01-01T00:00:00.000000Z\tA\t1.0\t1.1
                            2024-01-01T00:00:00.000000Z\tB\t2.0\t2.2
                            2024-01-01T01:00:00.000000Z\tA\t1.0\t1.1
                            2024-01-01T01:00:00.000000Z\tB\t2.0\t2.2
                            2024-01-01T02:00:00.000000Z\tA\t3.0\t1.1
                            2024-01-01T02:00:00.000000Z\tB\t4.0\t2.2
                            """);
        });
    }

    @Test
    public void testFillKeyedDecimal128() throws Exception {
        assertMemoryLeak(() -> {
            // Keyed SAMPLE BY with a DECIMAL128 key column (DECIMAL(25,2) encodes
            // as DECIMAL128 at the physical level). Covers FillRecord.getDecimal128
            // FILL_KEY dispatch. At 01:00 each key is missing and must emit a fill
            // row carrying the DECIMAL128 key value, not null.
            execute("CREATE TABLE t (k DECIMAL(25, 2), v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES " +
                    "(cast('1.00' AS DECIMAL(25,2)), 10.0, '2024-01-01T00:00:00.000000Z')," +
                    "(cast('2.00' AS DECIMAL(25,2)), 20.0, '2024-01-01T00:00:00.000000Z')," +
                    "(cast('1.00' AS DECIMAL(25,2)), 11.0, '2024-01-01T02:00:00.000000Z')," +
                    "(cast('2.00' AS DECIMAL(25,2)), 21.0, '2024-01-01T02:00:00.000000Z')");
            assertQuery("SELECT ts, k, sum(v) FROM t SAMPLE BY 1h FILL(NULL) ALIGN TO CALENDAR")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tk\tsum
                            2024-01-01T00:00:00.000000Z\t1.00\t10.0
                            2024-01-01T00:00:00.000000Z\t2.00\t20.0
                            2024-01-01T01:00:00.000000Z\t1.00\tnull
                            2024-01-01T01:00:00.000000Z\t2.00\tnull
                            2024-01-01T02:00:00.000000Z\t1.00\t11.0
                            2024-01-01T02:00:00.000000Z\t2.00\t21.0
                            """);
        });
    }

    @Test
    public void testFillKeyedDecimal256() throws Exception {
        assertMemoryLeak(() -> {
            // Keyed SAMPLE BY with a DECIMAL256 key column (DECIMAL(39,2) encodes
            // as DECIMAL256 at the physical level). Covers FillRecord.getDecimal256
            // FILL_KEY dispatch.
            execute("CREATE TABLE t (k DECIMAL(39, 2), v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES " +
                    "(cast('1.00' AS DECIMAL(39,2)), 10.0, '2024-01-01T00:00:00.000000Z')," +
                    "(cast('2.00' AS DECIMAL(39,2)), 20.0, '2024-01-01T00:00:00.000000Z')," +
                    "(cast('1.00' AS DECIMAL(39,2)), 11.0, '2024-01-01T02:00:00.000000Z')," +
                    "(cast('2.00' AS DECIMAL(39,2)), 21.0, '2024-01-01T02:00:00.000000Z')");
            assertQuery("SELECT ts, k, sum(v) FROM t SAMPLE BY 1h FILL(NULL) ALIGN TO CALENDAR")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tk\tsum
                            2024-01-01T00:00:00.000000Z\t1.00\t10.0
                            2024-01-01T00:00:00.000000Z\t2.00\t20.0
                            2024-01-01T01:00:00.000000Z\t1.00\tnull
                            2024-01-01T01:00:00.000000Z\t2.00\tnull
                            2024-01-01T02:00:00.000000Z\t1.00\t11.0
                            2024-01-01T02:00:00.000000Z\t2.00\t21.0
                            """);
        });
    }

    @Test
    public void testFillKeyedDecimalNarrow() throws Exception {
        assertMemoryLeak(() -> {
            // Keyed SAMPLE BY across the four narrow decimal widths. DECIMAL(2,0),
            // (4,0), (9,0), and (18,0) encode as DECIMAL8, DECIMAL16, DECIMAL32,
            // and DECIMAL64 respectively, so each block exercises a distinct
            // FillRecord.getDecimal{8,16,32,64} FILL_KEY dispatch. The fill row at
            // 01:00 for each key must carry the decimal key value, not its null
            // sentinel.
            String expected = """
                    ts\tk\tsum
                    2024-01-01T00:00:00.000000Z\t1\t10.0
                    2024-01-01T00:00:00.000000Z\t2\t20.0
                    2024-01-01T01:00:00.000000Z\t1\tnull
                    2024-01-01T01:00:00.000000Z\t2\tnull
                    2024-01-01T02:00:00.000000Z\t1\t11.0
                    2024-01-01T02:00:00.000000Z\t2\t21.0
                    """;
            int[] precisions = {2, 4, 9, 18};
            for (int precision : precisions) {
                execute("DROP TABLE IF EXISTS t");
                execute("CREATE TABLE t (k DECIMAL(" + precision + ", 0), v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO t VALUES " +
                        "(1::DECIMAL(" + precision + ",0), 10.0, '2024-01-01T00:00:00.000000Z')," +
                        "(2::DECIMAL(" + precision + ",0), 20.0, '2024-01-01T00:00:00.000000Z')," +
                        "(1::DECIMAL(" + precision + ",0), 11.0, '2024-01-01T02:00:00.000000Z')," +
                        "(2::DECIMAL(" + precision + ",0), 21.0, '2024-01-01T02:00:00.000000Z')");
                assertQuery("SELECT ts, k, sum(v) FROM t SAMPLE BY 1h FILL(NULL) ALIGN TO CALENDAR")
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testFillKeyedEmptyTableNoFromTo() throws Exception {
        assertMemoryLeak(() -> {
            // Keyed SAMPLE BY FILL on an empty table with neither FROM nor TO
            // emits zero rows; pass 1 discovers no keys and the initialize
            // short-circuit at keyCount==0 must terminate cleanly.
            execute("CREATE TABLE x (sym SYMBOL, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertQuery("SELECT sym, sum(val), ts FROM x SAMPLE BY 1h FILL(NULL) ALIGN TO CALENDAR")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("sym\tsum\tts\n");
        });
    }

    @Test
    public void testFillKeyedInnerJoinConsumesFillCursor() throws Exception {
        // SAMPLE BY ... FILL(PREV) inside an INNER JOIN against a static
        // lookup table. Verifies the join consumer iterates the non-random-
        // access fill cursor without losing rows.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE prices (sym SYMBOL, price DOUBLE, ts TIMESTAMP) " +
                    "TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE labels (sym SYMBOL, name STRING)");
            execute("INSERT INTO prices VALUES " +
                    "('A', 1.0, '2024-01-01T00:00:00.000000Z')," +
                    "('B', 2.0, '2024-01-01T00:00:00.000000Z')," +
                    "('A', 3.0, '2024-01-01T02:00:00.000000Z')," +
                    "('B', 4.0, '2024-01-01T02:00:00.000000Z')");
            execute("INSERT INTO labels VALUES ('A', 'AAA'), ('B', 'BBB')");
            assertQuery("SELECT * FROM (" +
                    "SELECT f.ts, f.sym, f.fv, l.name FROM (" +
                    "SELECT ts, sym, first(price) fv FROM prices " +
                    "SAMPLE BY 1h FILL(PREV) ALIGN TO CALENDAR" +
                    ") f INNER JOIN labels l ON f.sym = l.sym" +
                    ") ORDER BY ts, sym")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym\tfv\tname
                            2024-01-01T00:00:00.000000Z\tA\t1.0\tAAA
                            2024-01-01T00:00:00.000000Z\tB\t2.0\tBBB
                            2024-01-01T01:00:00.000000Z\tA\t1.0\tAAA
                            2024-01-01T01:00:00.000000Z\tB\t2.0\tBBB
                            2024-01-01T02:00:00.000000Z\tA\t3.0\tAAA
                            2024-01-01T02:00:00.000000Z\tB\t4.0\tBBB
                            """);
        });
    }

    @Test
    public void testFillKeyedLeftJoinConsumesFillCursor() throws Exception {
        // SAMPLE BY ... FILL(NULL) inside a LEFT JOIN. One key in the fill
        // result has no matching lookup row -- the LEFT JOIN must still emit
        // the fill row with NULL on the right side. Differs from INNER JOIN:
        // the fill cursor's reduced semantics must not collapse the LEFT
        // JOIN's null-padding behaviour.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE prices (sym SYMBOL, price DOUBLE, ts TIMESTAMP) " +
                    "TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE labels (sym SYMBOL, name STRING)");
            execute("INSERT INTO prices VALUES " +
                    "('A', 1.0, '2024-01-01T00:00:00.000000Z')," +
                    "('B', 2.0, '2024-01-01T00:00:00.000000Z')," +
                    "('A', 3.0, '2024-01-01T02:00:00.000000Z')," +
                    "('B', 4.0, '2024-01-01T02:00:00.000000Z')");
            execute("INSERT INTO labels VALUES ('A', 'AAA')");
            assertQuery("SELECT * FROM (" +
                    "SELECT f.ts, f.sym, f.fv, l.name FROM (" +
                    "SELECT ts, sym, first(price) fv FROM prices " +
                    "SAMPLE BY 1h FILL(NULL) ALIGN TO CALENDAR" +
                    ") f LEFT JOIN labels l ON f.sym = l.sym" +
                    ") ORDER BY ts, sym")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tsym\tfv\tname
                            2024-01-01T00:00:00.000000Z\tA\t1.0\tAAA
                            2024-01-01T00:00:00.000000Z\tB\t2.0\t
                            2024-01-01T01:00:00.000000Z\tA\tnull\tAAA
                            2024-01-01T01:00:00.000000Z\tB\tnull\t
                            2024-01-01T02:00:00.000000Z\tA\t3.0\tAAA
                            2024-01-01T02:00:00.000000Z\tB\t4.0\t
                            """);
        });
    }

    @Test
    public void testFillKeyedLong() throws Exception {
        // LONG key column. Exercises FillRecord.getLong's FILL_KEY arm with a
        // signed-long key carried through gap rows. Two keys, mid-bucket gap,
        // FILL(NULL) -- gap rows must keep the key value, not zero or LONG_NULL.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k LONG, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES " +
                    "(1_000_001L, 10.0, '2024-01-01T00:00:00.000000Z')," +
                    "(2_000_002L, 20.0, '2024-01-01T00:00:00.000000Z')," +
                    "(1_000_001L, 11.0, '2024-01-01T02:00:00.000000Z')," +
                    "(2_000_002L, 21.0, '2024-01-01T02:00:00.000000Z')");
            assertQuery("SELECT ts, k, sum(v) FROM t SAMPLE BY 1h FILL(NULL) ALIGN TO CALENDAR")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tk\tsum
                            2024-01-01T00:00:00.000000Z\t2000002\t20.0
                            2024-01-01T00:00:00.000000Z\t1000001\t10.0
                            2024-01-01T01:00:00.000000Z\t2000002\tnull
                            2024-01-01T01:00:00.000000Z\t1000001\tnull
                            2024-01-01T02:00:00.000000Z\t2000002\t21.0
                            2024-01-01T02:00:00.000000Z\t1000001\t11.0
                            """);
        });
    }

    @Test
    public void testFillKeyedLong256() throws Exception {
        assertMemoryLeak(() -> {
            // Keyed SAMPLE BY with a LONG256 key column. Covers FillRecord.getLong256A,
            // getLong256B, and getLong256(col, sink) FILL_KEY dispatch. The fill row at
            // 01:00 for each key emits the LONG256 key value (not a zero sentinel).
            execute("CREATE TABLE t (k LONG256, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES " +
                    "(cast('0x01' AS LONG256), 10.0, '2024-01-01T00:00:00.000000Z')," +
                    "(cast('0x02' AS LONG256), 20.0, '2024-01-01T00:00:00.000000Z')," +
                    "(cast('0x01' AS LONG256), 11.0, '2024-01-01T02:00:00.000000Z')," +
                    "(cast('0x02' AS LONG256), 21.0, '2024-01-01T02:00:00.000000Z')");
            assertQuery("SELECT ts, k, sum(v) FROM t SAMPLE BY 1h FILL(NULL) ALIGN TO CALENDAR")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tk\tsum
                            2024-01-01T00:00:00.000000Z\t0x01\t10.0
                            2024-01-01T00:00:00.000000Z\t0x02\t20.0
                            2024-01-01T01:00:00.000000Z\t0x01\tnull
                            2024-01-01T01:00:00.000000Z\t0x02\tnull
                            2024-01-01T02:00:00.000000Z\t0x01\t11.0
                            2024-01-01T02:00:00.000000Z\t0x02\t21.0
                            """);
        });
    }

    @Test
    public void testFillKeyedPrimitiveTypes() throws Exception {
        assertMemoryLeak(() -> {
            // Multi-key SAMPLE BY using BOOLEAN, BYTE, CHAR, FLOAT, and SHORT key
            // columns simultaneously. Covers the FILL_KEY dispatch in
            // FillRecord.getBool, getByte, getChar, getFloat, getShort. The fill
            // row at 01:00 for each (b, by, c, f, s) tuple must carry the typed
            // key values, not the type's zero/false sentinel.
            execute("CREATE TABLE t (" +
                    "b BOOLEAN, by BYTE, c CHAR, f FLOAT, s SHORT, " +
                    "v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES " +
                    "(true,  1::BYTE, 'a', 1.5::FLOAT, 100::SHORT, 10.0, '2024-01-01T00:00:00.000000Z')," +
                    "(false, 2::BYTE, 'b', 2.5::FLOAT, 200::SHORT, 20.0, '2024-01-01T00:00:00.000000Z')," +
                    "(true,  1::BYTE, 'a', 1.5::FLOAT, 100::SHORT, 11.0, '2024-01-01T02:00:00.000000Z')," +
                    "(false, 2::BYTE, 'b', 2.5::FLOAT, 200::SHORT, 21.0, '2024-01-01T02:00:00.000000Z')");
            assertQuery("SELECT ts, b, by, c, f, s, sum(v) " +
                    "FROM t SAMPLE BY 1h FILL(NULL) ALIGN TO CALENDAR")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tb\tby\tc\tf\ts\tsum
                            2024-01-01T00:00:00.000000Z\ttrue\t1\ta\t1.5\t100\t10.0
                            2024-01-01T00:00:00.000000Z\tfalse\t2\tb\t2.5\t200\t20.0
                            2024-01-01T01:00:00.000000Z\ttrue\t1\ta\t1.5\t100\tnull
                            2024-01-01T01:00:00.000000Z\tfalse\t2\tb\t2.5\t200\tnull
                            2024-01-01T02:00:00.000000Z\ttrue\t1\ta\t1.5\t100\t11.0
                            2024-01-01T02:00:00.000000Z\tfalse\t2\tb\t2.5\t200\t21.0
                            """);
        });
    }

    @Test
    public void testFillKeyedRespectsCircuitBreaker() throws Exception {
        // A keyed SAMPLE BY 1s FROM '1970' TO '2100' FILL(NULL) iterates
        // billions of buckets, so the fill cursor must check the circuit
        // breaker on every bucket boundary or the query cannot be cancelled
        // before OOM / JUnit wall-clock timeout. The tick-counting
        // MillisecondClock returns 0 until tripWhenTicks ticks have
        // accumulated, then flips to Long.MAX_VALUE so the CB's 1ms query
        // timeout trips deterministically inside the fill-emission loop with
        // the canonical "timeout, query aborted" message.
        final long tripWhenTicks = 100;
        assertMemoryLeak(() -> {
            try {
                circuitBreakerConfiguration = new DefaultSqlExecutionCircuitBreakerConfiguration() {
                    private final AtomicLong ticks = new AtomicLong();

                    @Override
                    @NotNull
                    public MillisecondClock getClock() {
                        return () -> {
                            if (ticks.incrementAndGet() < tripWhenTicks) {
                                return 0;
                            }
                            return Long.MAX_VALUE;
                        };
                    }

                    @Override
                    public long getQueryTimeout() {
                        return 1;
                    }
                };

                final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
                TestUtils.execute(
                        pool,
                        (engine, compiler, sqlExecutionContext) -> {
                            final SqlExecutionContextImpl context = (SqlExecutionContextImpl) sqlExecutionContext;
                            final NetworkSqlExecutionCircuitBreaker circuitBreaker = new NetworkSqlExecutionCircuitBreaker(
                                    engine,
                                    circuitBreakerConfiguration
                            );
                            try {
                                engine.execute(
                                        "CREATE TABLE t (" +
                                                "  ts TIMESTAMP," +
                                                "  k SYMBOL," +
                                                "  x DOUBLE" +
                                                ") TIMESTAMP(ts) PARTITION BY DAY",
                                        sqlExecutionContext
                                );
                                engine.execute(
                                        "INSERT INTO t VALUES" +
                                                " ('2024-01-01T00:00:00.000000Z', 'a', 1.0)," +
                                                " ('2024-01-01T00:00:00.000000Z', 'b', 2.0)",
                                        sqlExecutionContext
                                );
                                context.with(
                                        context.getSecurityContext(),
                                        context.getBindVariableService(),
                                        context.getRandom(),
                                        context.getRequestFd(),
                                        circuitBreaker
                                );
                                try (
                                        RecordCursorFactory factory = compiler.compile(
                                                "SELECT ts, k, first(x) FROM t " +
                                                        "SAMPLE BY 1s FROM '1970-01-01' TO '2100-01-01' FILL(NULL)",
                                                context
                                        ).getRecordCursorFactory();
                                        RecordCursor cursor = factory.getCursor(context)
                                ) {
                                    while (cursor.hasNext()) {
                                        // Drain until the circuit breaker trips on a bucket boundary.
                                    }
                                }
                                Assert.fail("expected CB-tripped exception");
                            } catch (CairoException ex) {
                                TestUtils.assertContains(ex.getFlyweightMessage(), "timeout, query aborted");
                            } finally {
                                Misc.free(circuitBreaker);
                            }
                        },
                        configuration,
                        LOG
                );
            } finally {
                // Null the inherited AbstractCairoTest static field so the
                // tick-counting mock clock does not bleed into any future test
                // in this class that constructs a
                // NetworkSqlExecutionCircuitBreaker against circuitBreakerConfiguration.
                circuitBreakerConfiguration = null;
            }
        });
    }

    @Test
    public void testFillKeyedSingleRowFromTo() throws Exception {
        assertMemoryLeak(() -> {
            // Single-row keyed + FROM/TO: one data row for one key, with FROM
            // strictly before and TO strictly after the row's bucket. Exercises
            // the hasKeyPrev() false->true transition exactly once per key:
            // leading NULL fill rows (hasKeyPrev()==false), then the real row,
            // then trailing forward-fill rows (hasKeyPrev()==true) for the rest
            // of the emission.
            execute("CREATE TABLE t (key VARCHAR, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('A', 42.0, '2024-01-01T03:00:00.000000Z')");
            final String sql = "SELECT ts, key, first(val) val FROM t " +
                    "SAMPLE BY 1h FROM '2024-01-01T00:00:00.000000Z' TO '2024-01-01T06:00:00.000000Z' " +
                    "FILL(PREV) ALIGN TO CALENDAR";
            // 3 leading null rows (no PREV available yet) + the real 42.0 row at
            // 03:00 + 2 trailing PREV rows carrying 42.0. Key column carries 'A'
            // on every row including the leading-null rows (FILL_KEY dispatch).
            assertQuery(sql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tkey\tval
                            2024-01-01T00:00:00.000000Z\tA\tnull
                            2024-01-01T01:00:00.000000Z\tA\tnull
                            2024-01-01T02:00:00.000000Z\tA\tnull
                            2024-01-01T03:00:00.000000Z\tA\t42.0
                            2024-01-01T04:00:00.000000Z\tA\t42.0
                            2024-01-01T05:00:00.000000Z\tA\t42.0
                            """);
        });
    }

    @Test
    public void testFillKeyedUuid() throws Exception {
        assertMemoryLeak(() -> {
            // Keyed SAMPLE BY with a UUID key column. Covers FillRecord.getLong128Hi
            // and getLong128Lo FILL_KEY dispatch (UUID is physically 128 bits). The
            // fill row at 01:00 for each key emits the UUID key value (not a zero
            // sentinel).
            execute("CREATE TABLE t (k UUID, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES " +
                    "('00000000-0000-0000-0000-000000000001', 10.0, '2024-01-01T00:00:00.000000Z')," +
                    "('00000000-0000-0000-0000-000000000002', 20.0, '2024-01-01T00:00:00.000000Z')," +
                    "('00000000-0000-0000-0000-000000000001', 11.0, '2024-01-01T02:00:00.000000Z')," +
                    "('00000000-0000-0000-0000-000000000002', 21.0, '2024-01-01T02:00:00.000000Z')");
            assertQuery("SELECT ts, k, sum(v) FROM t SAMPLE BY 1h FILL(NULL) ALIGN TO CALENDAR")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tk\tsum
                            2024-01-01T00:00:00.000000Z\t00000000-0000-0000-0000-000000000001\t10.0
                            2024-01-01T00:00:00.000000Z\t00000000-0000-0000-0000-000000000002\t20.0
                            2024-01-01T01:00:00.000000Z\t00000000-0000-0000-0000-000000000001\tnull
                            2024-01-01T01:00:00.000000Z\t00000000-0000-0000-0000-000000000002\tnull
                            2024-01-01T02:00:00.000000Z\t00000000-0000-0000-0000-000000000001\t11.0
                            2024-01-01T02:00:00.000000Z\t00000000-0000-0000-0000-000000000002\t21.0
                            """);
        });
    }

    @Test
    public void testFillKeyedWithParallelWorkers() throws Exception {
        // The class Javadoc notes that keyed FILL tests at sharedQueryWorkerCount=1
        // lock AsyncGroupBy's intra-bucket hash-merge order. This test runs the
        // same query shape under a 4-worker pool with ORDER BY ts, city so the
        // assertion depends on stable semantics rather than hash interleave --
        // it catches correctness regressions in worker>1 configurations that
        // the single-worker tests cannot see.
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            TestUtils.execute(
                    pool,
                    (engine, compiler, sqlExecutionContext) -> {
                        engine.execute(
                                "CREATE TABLE weather (city SYMBOL, temp DOUBLE, ts TIMESTAMP) " +
                                        "TIMESTAMP(ts) PARTITION BY DAY",
                                sqlExecutionContext
                        );
                        engine.execute(
                                "INSERT INTO weather VALUES " +
                                        "('London', 10.0, '2024-01-01T00:00:00.000000Z')," +
                                        "('Paris', 20.0, '2024-01-01T00:00:00.000000Z')," +
                                        "('Berlin', 5.0, '2024-01-01T00:00:00.000000Z')," +
                                        "('Paris', 21.0, '2024-01-01T01:00:00.000000Z')," +
                                        "('London', 11.0, '2024-01-01T02:00:00.000000Z')," +
                                        "('Berlin', 6.0, '2024-01-01T02:00:00.000000Z')",
                                sqlExecutionContext
                        );
                        assertQuery("SELECT ts, city, avg(temp) FROM weather " +
                                "SAMPLE BY 1h FILL(NULL) ALIGN TO CALENDAR " +
                                "ORDER BY ts, city")
                                .noLeakCheck()
                                .withCompiler(compiler)
                                .withContext(sqlExecutionContext)
                                .timestamp("ts")
                                .returns("""
                                        ts\tcity\tavg
                                        2024-01-01T00:00:00.000000Z\tBerlin\t5.0
                                        2024-01-01T00:00:00.000000Z\tLondon\t10.0
                                        2024-01-01T00:00:00.000000Z\tParis\t20.0
                                        2024-01-01T01:00:00.000000Z\tBerlin\tnull
                                        2024-01-01T01:00:00.000000Z\tLondon\tnull
                                        2024-01-01T01:00:00.000000Z\tParis\t21.0
                                        2024-01-01T02:00:00.000000Z\tBerlin\t6.0
                                        2024-01-01T02:00:00.000000Z\tLondon\t11.0
                                        2024-01-01T02:00:00.000000Z\tParis\tnull
                                        """);
                        assertQuery("SELECT ts, city, last(temp) AS last FROM weather " +
                                "SAMPLE BY 1h FILL(PREV) ALIGN TO CALENDAR " +
                                "ORDER BY ts, city")
                                .noLeakCheck()
                                .withCompiler(compiler)
                                .withContext(sqlExecutionContext)
                                .timestamp("ts")
                                .returns("""
                                        ts\tcity\tlast
                                        2024-01-01T00:00:00.000000Z\tBerlin\t5.0
                                        2024-01-01T00:00:00.000000Z\tLondon\t10.0
                                        2024-01-01T00:00:00.000000Z\tParis\t20.0
                                        2024-01-01T01:00:00.000000Z\tBerlin\t5.0
                                        2024-01-01T01:00:00.000000Z\tLondon\t10.0
                                        2024-01-01T01:00:00.000000Z\tParis\t21.0
                                        2024-01-01T02:00:00.000000Z\tBerlin\t6.0
                                        2024-01-01T02:00:00.000000Z\tLondon\t11.0
                                        2024-01-01T02:00:00.000000Z\tParis\t21.0
                                        """);
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testFillKeyedWithParallelWorkersConstantValue() throws Exception {
        // Parallel-workers companion to testFillKeyedWithParallelWorkers for the
        // FILL(<value>) constant-fill path. Each gap row routes through
        // DISPATCH_CONSTANT, which dispatches to the per-column constant fill
        // function. AsyncGroupBy hash-merge order is independent of fill mode,
        // so an outer ORDER BY ts, city pins the assertion to stable
        // semantics under sharedQueryWorkerCount > 1.
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            TestUtils.execute(
                    pool,
                    (engine, compiler, sqlExecutionContext) -> {
                        engine.execute(
                                "CREATE TABLE weather (city SYMBOL, temp DOUBLE, ts TIMESTAMP) " +
                                        "TIMESTAMP(ts) PARTITION BY DAY",
                                sqlExecutionContext
                        );
                        engine.execute(
                                "INSERT INTO weather VALUES " +
                                        "('London', 10.0, '2024-01-01T00:00:00.000000Z')," +
                                        "('Paris', 20.0, '2024-01-01T00:00:00.000000Z')," +
                                        "('Berlin', 5.0, '2024-01-01T00:00:00.000000Z')," +
                                        "('Paris', 21.0, '2024-01-01T01:00:00.000000Z')," +
                                        "('London', 11.0, '2024-01-01T02:00:00.000000Z')," +
                                        "('Berlin', 6.0, '2024-01-01T02:00:00.000000Z')",
                                sqlExecutionContext
                        );
                        assertQuery("SELECT ts, city, avg(temp) FROM weather " +
                                "SAMPLE BY 1h FILL(-1.0) ALIGN TO CALENDAR " +
                                "ORDER BY ts, city")
                                .noLeakCheck()
                                .withCompiler(compiler)
                                .withContext(sqlExecutionContext)
                                .timestamp("ts")
                                .returns("""
                                        ts\tcity\tavg
                                        2024-01-01T00:00:00.000000Z\tBerlin\t5.0
                                        2024-01-01T00:00:00.000000Z\tLondon\t10.0
                                        2024-01-01T00:00:00.000000Z\tParis\t20.0
                                        2024-01-01T01:00:00.000000Z\tBerlin\t-1.0
                                        2024-01-01T01:00:00.000000Z\tLondon\t-1.0
                                        2024-01-01T01:00:00.000000Z\tParis\t21.0
                                        2024-01-01T02:00:00.000000Z\tBerlin\t6.0
                                        2024-01-01T02:00:00.000000Z\tLondon\t11.0
                                        2024-01-01T02:00:00.000000Z\tParis\t-1.0
                                        """);
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testFillKeyedWithParallelWorkersCrossColumnPrev() throws Exception {
        // Parallel-workers companion to testFillKeyedWithParallelWorkers for the
        // FILL(PREV(col)) cross-column path. Each gap row's mirror column
        // routes via DISPATCH_KEY_SLOT (when source is a key) or
        // DISPATCH_PREV_CACHE_SLOT / DISPATCH_PREV_SLOT (when source is an
        // aggregate). The per-key MapValue snapshot underpinning these arms
        // must produce identical results regardless of how AsyncGroupBy
        // distributes data rows across workers; a regression in the
        // worker>1 hash-merge or per-key snapshot ordering would surface here.
        // ORDER BY ts, city makes the assertion independent of intra-bucket
        // emission order.
        assertMemoryLeak(() -> {
            final WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)));
            TestUtils.execute(
                    pool,
                    (engine, compiler, sqlExecutionContext) -> {
                        engine.execute(
                                "CREATE TABLE weather (city SYMBOL, temp DOUBLE, humidity DOUBLE, ts TIMESTAMP) " +
                                        "TIMESTAMP(ts) PARTITION BY DAY",
                                sqlExecutionContext
                        );
                        engine.execute(
                                "INSERT INTO weather VALUES " +
                                        "('London', 10.0, 60.0, '2024-01-01T00:00:00.000000Z')," +
                                        "('Paris',  20.0, 65.0, '2024-01-01T00:00:00.000000Z')," +
                                        "('Berlin', 5.0,  70.0, '2024-01-01T00:00:00.000000Z')," +
                                        "('Paris',  21.0, 66.0, '2024-01-01T01:00:00.000000Z')," +
                                        "('London', 11.0, 61.0, '2024-01-01T02:00:00.000000Z')," +
                                        "('Berlin', 6.0,  71.0, '2024-01-01T02:00:00.000000Z')",
                                sqlExecutionContext
                        );
                        // FILL(PREV, PREV(t)) -- gap rows of `h` mirror `t`'s
                        // most recent value per key. At 01:00 London/Berlin
                        // gap rows pull t and h values from 00:00; at 02:00
                        // Paris's gap row pulls from 01:00.
                        assertQuery("SELECT ts, city, last(temp) t, last(humidity) h FROM weather " +
                                "SAMPLE BY 1h FILL(PREV, PREV(t)) ALIGN TO CALENDAR " +
                                "ORDER BY ts, city")
                                .noLeakCheck()
                                .withCompiler(compiler)
                                .withContext(sqlExecutionContext)
                                .timestamp("ts")
                                .returns("""
                                        ts\tcity\tt\th
                                        2024-01-01T00:00:00.000000Z\tBerlin\t5.0\t70.0
                                        2024-01-01T00:00:00.000000Z\tLondon\t10.0\t60.0
                                        2024-01-01T00:00:00.000000Z\tParis\t20.0\t65.0
                                        2024-01-01T01:00:00.000000Z\tBerlin\t5.0\t5.0
                                        2024-01-01T01:00:00.000000Z\tLondon\t10.0\t10.0
                                        2024-01-01T01:00:00.000000Z\tParis\t21.0\t66.0
                                        2024-01-01T02:00:00.000000Z\tBerlin\t6.0\t71.0
                                        2024-01-01T02:00:00.000000Z\tLondon\t11.0\t61.0
                                        2024-01-01T02:00:00.000000Z\tParis\t21.0\t21.0
                                        """);
                    },
                    configuration,
                    LOG
            );
        });
    }

    @Test
    public void testFillLinearMixedArrayValueClosesConstant() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v DOUBLE, arr DOUBLE[]) TIMESTAMP(ts)");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00', 1.0, ARRAY[1.0]), ('2024-01-01T02:00:00', 3.0, ARRAY[3.0])");
            final String sql = "SELECT ts, sum(v), array_elem_sum(arr) FROM t SAMPLE BY 1h FILL(LINEAR, ARRAY[9.0]) ALIGN TO FIRST OBSERVATION";
            for (int i = 0; i < 3; i++) {
                select(sql).close();
            }
            assertQuery(sql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum\tarray_elem_sum
                            2024-01-01T00:00:00.000000Z\t1.0\t[1.0]
                            2024-01-01T01:00:00.000000Z\t2.0\t[9.0]
                            2024-01-01T02:00:00.000000Z\t3.0\t[3.0]
                            """);
        });
    }

    @Test
    public void testFillLinearMixedArrayValuePrevAndNullClosesConstantOnce() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, v DOUBLE, arr DOUBLE[]) TIMESTAMP(ts)");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00', 1.0, ARRAY[1.0]), ('2024-01-01T02:00:00', 3.0, ARRAY[3.0])");
            final String sql = """
                    SELECT ts, sum(v), array_elem_sum(arr) a, array_elem_sum(arr) b, array_elem_sum(arr) c
                    FROM t SAMPLE BY 1h FILL(LINEAR, ARRAY[7.0, 8.0], PREV, NULL) ALIGN TO FIRST OBSERVATION
                    """;
            select(sql).close();
            assertQuery(sql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum\ta\tb\tc
                            2024-01-01T00:00:00.000000Z\t1.0\t[1.0]\t[1.0]\t[1.0]
                            2024-01-01T01:00:00.000000Z\t2.0\t[7.0,8.0]\t[1.0]\tnull
                            2024-01-01T02:00:00.000000Z\t3.0\t[3.0]\t[3.0]\t[3.0]
                            """);
        });
    }

    @Test
    public void testFillLinearDayStrideTimezoneOverSubQuery() throws Exception {
        // a +05:30 day starts at 18:30Z of the previous UTC day, in FILL(LINEAR) as in the other fill modes
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO trades VALUES
                        ('a', 1.0, '2024-01-01T10:00:00.000000Z'),
                        ('b', 2.0, '2024-01-01T12:00:00.000000Z'),
                        ('a', 4.0, '2024-01-01T19:00:00.000000Z'),
                        ('b', 8.0, '2024-01-01T20:00:00.000000Z'),
                        ('a', 16.0, '2024-01-02T19:00:00.000000Z')
                    """);
            final String select = "SELECT ts, sum(price) FROM (SELECT ts, price FROM trades)";
            final String selectKeyed = "SELECT ts, sym, sum(price) FROM (SELECT ts, sym, price FROM trades)";
            for (String zone : new String[]{"'+05:30'", "'Asia/Kolkata'"}) {
                final String linear = " SAMPLE BY 1d FILL(LINEAR) ALIGN TO CALENDAR TIME ZONE " + zone;
                assertQuery(select + linear)
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .withPlanContaining("fill: linear\n")
                        .withBatchPlanContaining("Fill", "Sample By", "fill: [LINEAR]", "timezone: " + zone)
                        .returns("""
                                ts\tsum
                                2023-12-31T18:30:00.000000Z\t3.0
                                2024-01-01T18:30:00.000000Z\t12.0
                                2024-01-02T18:30:00.000000Z\t16.0
                                """);
                assertSqlCursors(select + " SAMPLE BY 1d FILL(NULL) ALIGN TO CALENDAR TIME ZONE " + zone, select + linear);
                assertSqlCursors("SELECT ts, sum(price) FROM trades" + linear, select + linear);
                assertQuery(select + linear + " LIMIT 1")
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("fill: linear\n")
                        .withBatchPlanContaining("Limit", "Fill", "Sample By", "fill: [LINEAR]", "timezone: " + zone)
                        .returns("""
                                ts\tsum
                                2023-12-31T18:30:00.000000Z\t3.0
                                """);
                // key b has no row in the last bucket, and its line through 2.0 and 8.0 reaches 14.0 there
                assertQuery(selectKeyed + linear)
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .withPlanContaining("fill: linear\n")
                        .withBatchPlanContaining("Fill", "Sample By", "fill: [LINEAR]", "timezone: " + zone)
                        .returns("""
                                ts\tsym\tsum
                                2023-12-31T18:30:00.000000Z\ta\t1.0
                                2023-12-31T18:30:00.000000Z\tb\t2.0
                                2024-01-01T18:30:00.000000Z\ta\t4.0
                                2024-01-01T18:30:00.000000Z\tb\t8.0
                                2024-01-02T18:30:00.000000Z\ta\t16.0
                                2024-01-02T18:30:00.000000Z\tb\t14.0
                                """);
                assertSqlCursors("SELECT ts, sym, sum(price) FROM trades" + linear, selectKeyed + linear);
                assertQuery(selectKeyed + linear + " LIMIT 2")
                        .noLeakCheck()
                        .timestamp("ts")
                        .withPlanContaining("fill: linear\n")
                        .withBatchPlanContaining("Limit", "Fill", "Sample By", "fill: [LINEAR]", "timezone: " + zone)
                        .returns("""
                                ts\tsym\tsum
                                2023-12-31T18:30:00.000000Z\ta\t1.0
                                2023-12-31T18:30:00.000000Z\tb\t2.0
                                """);
            }
        });
    }

    @Test
    public void testFillLinearNumericTimezoneKeyedOverSampleByCursor() throws Exception {
        // Keyed FILL(LINEAR) over a SAMPLE BY cursor aligns its buckets as the non-keyed and table routes do.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lt (ts TIMESTAMP, sym SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO lt VALUES
                    ('2024-03-30T00:30:00.000000Z', 'A', 1),
                    ('2024-03-30T05:00:00.000000Z', 'B', 2),
                    ('2024-03-30T09:10:00.000000Z', 'A', 5)
                    """);
            assertQuery("SELECT ts, sym, sum(v) FROM (SELECT * FROM lt) SAMPLE BY 2h FILL(LINEAR) ALIGN TO CALENDAR TIME ZONE '+01:00'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tsym\tsum
                            2024-03-29T23:00:00.000000Z\tA\t1.0
                            2024-03-29T23:00:00.000000Z\tB\tnull
                            2024-03-30T01:00:00.000000Z\tA\t1.8
                            2024-03-30T01:00:00.000000Z\tB\tnull
                            2024-03-30T03:00:00.000000Z\tA\t2.6
                            2024-03-30T03:00:00.000000Z\tB\tnull
                            2024-03-30T05:00:00.000000Z\tA\t3.4
                            2024-03-30T05:00:00.000000Z\tB\t2.0
                            2024-03-30T07:00:00.000000Z\tA\t4.2
                            2024-03-30T07:00:00.000000Z\tB\tnull
                            2024-03-30T09:00:00.000000Z\tA\t5.0
                            2024-03-30T09:00:00.000000Z\tB\tnull
                            """);
            assertQuery("SELECT ts, sym, sum(v) FROM lt SAMPLE BY 2h FILL(LINEAR) ALIGN TO CALENDAR TIME ZONE '+01:00'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tsym\tsum
                            2024-03-29T23:00:00.000000Z\tA\t1.0
                            2024-03-29T23:00:00.000000Z\tB\tnull
                            2024-03-30T01:00:00.000000Z\tA\t1.8
                            2024-03-30T01:00:00.000000Z\tB\tnull
                            2024-03-30T03:00:00.000000Z\tA\t2.6
                            2024-03-30T03:00:00.000000Z\tB\tnull
                            2024-03-30T05:00:00.000000Z\tA\t3.4
                            2024-03-30T05:00:00.000000Z\tB\t2.0
                            2024-03-30T07:00:00.000000Z\tA\t4.2
                            2024-03-30T07:00:00.000000Z\tB\tnull
                            2024-03-30T09:00:00.000000Z\tA\t5.0
                            2024-03-30T09:00:00.000000Z\tB\tnull
                            """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM lt) SAMPLE BY 2h FILL(LINEAR) ALIGN TO CALENDAR TIME ZONE '+01:00'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tsum
                            2024-03-29T23:00:00.000000Z\t1.0
                            2024-03-30T01:00:00.000000Z\t1.3333333333333333
                            2024-03-30T03:00:00.000000Z\t1.6666666666666667
                            2024-03-30T05:00:00.000000Z\t2.0
                            2024-03-30T07:00:00.000000Z\t3.5
                            2024-03-30T09:00:00.000000Z\t5.0
                            """);
            assertQuery("SELECT ts, sym, sum(v) FROM (SELECT * FROM lt) SAMPLE BY 2h FILL(LINEAR) ALIGN TO CALENDAR TIME ZONE 'Etc/GMT-1'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tsym\tsum
                            2024-03-29T23:00:00.000000Z\tA\t1.0
                            2024-03-29T23:00:00.000000Z\tB\tnull
                            2024-03-30T01:00:00.000000Z\tA\t1.8
                            2024-03-30T01:00:00.000000Z\tB\tnull
                            2024-03-30T03:00:00.000000Z\tA\t2.6
                            2024-03-30T03:00:00.000000Z\tB\tnull
                            2024-03-30T05:00:00.000000Z\tA\t3.4
                            2024-03-30T05:00:00.000000Z\tB\t2.0
                            2024-03-30T07:00:00.000000Z\tA\t4.2
                            2024-03-30T07:00:00.000000Z\tB\tnull
                            2024-03-30T09:00:00.000000Z\tA\t5.0
                            2024-03-30T09:00:00.000000Z\tB\tnull
                            """);
            assertQuery("SELECT ts, sym, sum(v) FROM (SELECT * FROM lt) SAMPLE BY 2h FILL(LINEAR) ALIGN TO CALENDAR TIME ZONE '+01:00' WITH OFFSET '00:15'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tsym\tsum
                            2024-03-29T23:15:00.000000Z\tA\t1.0
                            2024-03-29T23:15:00.000000Z\tB\tnull
                            2024-03-30T01:15:00.000000Z\tA\t2.0
                            2024-03-30T01:15:00.000000Z\tB\tnull
                            2024-03-30T03:15:00.000000Z\tA\t3.0
                            2024-03-30T03:15:00.000000Z\tB\t2.0
                            2024-03-30T05:15:00.000000Z\tA\t4.0
                            2024-03-30T05:15:00.000000Z\tB\tnull
                            2024-03-30T07:15:00.000000Z\tA\t5.0
                            2024-03-30T07:15:00.000000Z\tB\tnull
                            """);
            assertQuery("SELECT ts, sym, sum(v) FROM lt SAMPLE BY 2h FILL(LINEAR) ALIGN TO CALENDAR TIME ZONE '+01:00' WITH OFFSET '00:15'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tsym\tsum
                            2024-03-29T23:15:00.000000Z\tA\t1.0
                            2024-03-29T23:15:00.000000Z\tB\tnull
                            2024-03-30T01:15:00.000000Z\tA\t2.0
                            2024-03-30T01:15:00.000000Z\tB\tnull
                            2024-03-30T03:15:00.000000Z\tA\t3.0
                            2024-03-30T03:15:00.000000Z\tB\t2.0
                            2024-03-30T05:15:00.000000Z\tA\t4.0
                            2024-03-30T05:15:00.000000Z\tB\tnull
                            2024-03-30T07:15:00.000000Z\tA\t5.0
                            2024-03-30T07:15:00.000000Z\tB\tnull
                            """);
        });
    }

    @Test
    public void testFillNumericTimezoneOverSampleByCursor() throws Exception {
        // A numeric TIME ZONE offset survives the rewind the fill makes before reading the first row.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2024-03-30T00:30:00.000000Z', 'A', 1),
                    ('2024-03-30T05:00:00.000000Z', 'B', 2)
                    """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM t) SAMPLE BY 2h FILL(NULL) ALIGN TO CALENDAR TIME ZONE '+01:00'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-03-29T23:00:00.000000Z\t1.0
                            2024-03-30T01:00:00.000000Z\tnull
                            2024-03-30T03:00:00.000000Z\tnull
                            2024-03-30T05:00:00.000000Z\t2.0
                            """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM t) SAMPLE BY 2h FILL(PREV) ALIGN TO CALENDAR TIME ZONE '+01:00'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-03-29T23:00:00.000000Z\t1.0
                            2024-03-30T01:00:00.000000Z\t1.0
                            2024-03-30T03:00:00.000000Z\t1.0
                            2024-03-30T05:00:00.000000Z\t2.0
                            """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM t) SAMPLE BY 2h FILL(10) ALIGN TO CALENDAR TIME ZONE '+01:00' WITH OFFSET '00:15'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-03-29T23:15:00.000000Z\t1.0
                            2024-03-30T01:15:00.000000Z\t10.0
                            2024-03-30T03:15:00.000000Z\t2.0
                            """);
            assertQuery("SELECT ts, sum(v) FROM (SELECT * FROM t) SAMPLE BY 2h FILL(LINEAR) ALIGN TO CALENDAR TIME ZONE '+01:00'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tsum
                            2024-03-29T23:00:00.000000Z\t1.0
                            2024-03-30T01:00:00.000000Z\t1.3333333333333333
                            2024-03-30T03:00:00.000000Z\t1.6666666666666667
                            2024-03-30T05:00:00.000000Z\t2.0
                            """);
            assertQuery("SELECT ts, sym, sum(v) FROM (SELECT * FROM t) SAMPLE BY 2h FILL(NULL) ALIGN TO CALENDAR TIME ZONE '+01:00'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsym\tsum
                            2024-03-29T23:00:00.000000Z\tA\t1.0
                            2024-03-29T23:00:00.000000Z\tB\tnull
                            2024-03-30T01:00:00.000000Z\tA\tnull
                            2024-03-30T01:00:00.000000Z\tB\tnull
                            2024-03-30T03:00:00.000000Z\tA\tnull
                            2024-03-30T03:00:00.000000Z\tB\tnull
                            2024-03-30T05:00:00.000000Z\tA\tnull
                            2024-03-30T05:00:00.000000Z\tB\t2.0
                            """);
            assertQuery("SELECT ts, sym, sum(v) FROM (SELECT * FROM t) SAMPLE BY 2h FILL(PREV) ALIGN TO CALENDAR TIME ZONE '-03:30'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsym\tsum
                            2024-03-29T23:30:00.000000Z\tA\t1.0
                            2024-03-29T23:30:00.000000Z\tB\tnull
                            2024-03-30T01:30:00.000000Z\tA\t1.0
                            2024-03-30T01:30:00.000000Z\tB\tnull
                            2024-03-30T03:30:00.000000Z\tA\t1.0
                            2024-03-30T03:30:00.000000Z\tB\t2.0
                            """);
            assertQuery("SELECT ts, sym, sum(v) FROM (SELECT * FROM t) SAMPLE BY 2h FILL(10) ALIGN TO CALENDAR TIME ZONE '+01:00'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsym\tsum
                            2024-03-29T23:00:00.000000Z\tA\t1.0
                            2024-03-29T23:00:00.000000Z\tB\t10.0
                            2024-03-30T01:00:00.000000Z\tA\t10.0
                            2024-03-30T01:00:00.000000Z\tB\t10.0
                            2024-03-30T03:00:00.000000Z\tA\t10.0
                            2024-03-30T03:00:00.000000Z\tB\t10.0
                            2024-03-30T05:00:00.000000Z\tA\t10.0
                            2024-03-30T05:00:00.000000Z\tB\t2.0
                            """);
        });
    }

    @Test
    public void testFillOffsetInvalidString() throws Exception {
        // Bind variable holding an unparseable offset value: SqlException at
        // cursor.of() time (runtime), pointing at the offset bind-variable
        // position so operators can locate the offending token in the SQL.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE test (ts TIMESTAMP, value DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO test VALUES ('2024-01-01T12:00:00.000000Z', 1.0)");
            drainWalQueue();
            bindVariableService.clear();
            bindVariableService.setStr(0, "not_an_offset");
            final String sql = "SELECT ts, avg(value) FROM test SAMPLE BY 1d FILL(NULL) ALIGN TO CALENDAR WITH OFFSET $1";
            assertQuery(sql)
                    .noLeakCheck()
                    .fails(sql.indexOf("$1"), "invalid offset: not_an_offset");
        });
    }

    @Test
    public void testFillOffsetZeroLiteralNormalisation() throws Exception {
        // SqlParser.isZeroOffsetToken normalises '00:00', '+00:00' and '-00:00'
        // to the canonical ZERO_OFFSET singleton so downstream identity checks
        // (e.g., the FILL+FROM+OFFSET wrap in SqlOptimiser) treat all three
        // forms as a no-op offset. Regression guard: these three queries must
        // produce byte-identical results.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO x VALUES " +
                    "(1.0, '2024-01-01T00:00:00.000000Z')," +
                    "(3.0, '2024-01-01T02:00:00.000000Z')");
            final String expected = """
                    ts\tfv
                    2024-01-01T00:00:00.000000Z\t1.0
                    2024-01-01T01:00:00.000000Z\t1.0
                    2024-01-01T02:00:00.000000Z\t3.0
                    """;
            for (String offset : new String[]{"'00:00'", "'+00:00'", "'-00:00'"}) {
                assertQuery("SELECT ts, first(val) fv FROM x " +
                        "SAMPLE BY 1h FILL(PREV) ALIGN TO CALENDAR WITH OFFSET " + offset)
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .returns(expected);
            }
        });
    }

    @Test
    public void testFillOnOuterJoinNullTimestampFails() throws Exception {
        // A RIGHT or FULL join null-extends l.ts, the timestamp SAMPLE BY buckets on. The fill
        // cursor used to fail with the critical "data row timestamp null precedes next bucket".
        // It now fails with a non-critical error that names the NULL. Without FILL, the
        // NULL-timestamp group comes out ahead of the grid, and a FROM-TO interval on l.ts
        // drops the NULL-timestamp rows, so FILL works there.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE c (k INT, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE d (k INT, s SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO c VALUES
                        (1, 1.0, '2024-01-01T00:00'),
                        (5, 5.0, '2024-01-01T01:30'),
                        (2, 2.0, '2024-01-01T03:00')
                    """);
            execute("""
                    INSERT INTO d VALUES
                        (1, 'p', 10.0, '2024-01-01T00:30'),
                        (3, 'p', 30.0, '2024-01-01T02:00'),
                        (2, 'q', 20.0, '2024-01-01T03:30'),
                        (4, 'r', 40.0, '2024-01-01T04:00')
                    """);
            // A sub-query over c designates the same timestamp, so it NULL-extends and buckets the same rows.
            for (String left : new String[]{"c", "(SELECT * FROM c)"}) {
                final String rightJoin = " FROM " + left + " l RIGHT JOIN d r ON l.k = r.k";

                assertQuery("SELECT l.ts, count() c, sum(r.v) v" + rightJoin + " SAMPLE BY 1h")
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                ts\tc\tv
                                \t2\t70.0
                                2024-01-01T00:00:00.000000Z\t1\t10.0
                                2024-01-01T03:00:00.000000Z\t1\t20.0
                                """);

                final String error = "SAMPLE BY designated timestamp cannot be NULL";
                for (String fill : new String[]{"FILL(NULL)", "FILL(PREV)", "FILL(0, 0)"}) {
                    assertQuery("SELECT l.ts, count() c, sum(r.v) v" + rightJoin + " SAMPLE BY 1h " + fill)
                            .failsWith(error);
                    assertQuery("SELECT l.ts, r.s, count() c, sum(r.v) v" + rightJoin + " SAMPLE BY 1h " + fill + " ORDER BY l.ts, r.s")
                            .failsWith(error);
                    assertQuery("SELECT l.ts, count() c, sum(r.v) v" + rightJoin + " WHERE l.ts IS NULL SAMPLE BY 1h " + fill)
                            .failsWith(error);
                }
                assertQuery("SELECT l.ts, count() c, sum(r.v) v FROM " + left + " l FULL JOIN d r ON l.k = r.k SAMPLE BY 1h FILL(NULL)")
                        .failsWith(error);
                assertQuery("SELECT l.ts, count() c, sum(r.v) v" + rightJoin + " SAMPLE BY 1h FILL(NULL) ALIGN TO CALENDAR WITH OFFSET '00:15'")
                        .failsWith(error);
                assertQuery("SELECT l.ts, count() c, sum(r.v) v" + rightJoin + " SAMPLE BY 1d FILL(NULL) ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin'")
                        .failsWith(error);

                // FROM-TO filters on l.ts, which excludes the NULL-timestamp rows
                assertQuery("SELECT l.ts, count() c, sum(r.v) v" + rightJoin + " SAMPLE BY 1h FROM '2024-01-01' TO '2024-01-01T05:00' FILL(NULL)")
                        .timestamp("ts")
                        .noRandomAccess()
                        .returns("""
                                ts\tc\tv
                                2024-01-01T00:00:00.000000Z\t1\t10.0
                                2024-01-01T01:00:00.000000Z\tnull\tnull
                                2024-01-01T02:00:00.000000Z\tnull\tnull
                                2024-01-01T03:00:00.000000Z\t1\t20.0
                                2024-01-01T04:00:00.000000Z\tnull\tnull
                                """);

                // a time zone only execution knows converts a sub-day FROM in the SAMPLE BY cursor, which buckets
                // only a designated timestamp
                bindVariableService.clear();
                bindVariableService.setStr(0, "Asia/Kolkata");
                for (String join : new String[]{rightJoin, " FROM " + left + " l FULL JOIN d r ON l.k = r.k"}) {
                    final String query = "SELECT l.ts, count() c, sum(r.v) v" + join + " SAMPLE BY 1h FROM '2024-01-01' ALIGN TO CALENDAR TIME ZONE $1";
                    assertQuery(query).fails(query.indexOf("1h"), "Sample by requires a designated TIMESTAMP");
                }
                bindVariableService.clear();
            }
        });
    }

    @Test
    public void testFillPrevLong256First() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (val LONG256, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO x VALUES
                        (0x8000000000000000000000000000000000000000000000000000000000000001, '2024-01-01T00:00:00.000000Z'),
                        (0x03, '2024-01-01T02:00:00.000000Z')
                    """);
            assertQuery("SELECT first(val), ts FROM x SAMPLE BY 1h FILL(PREV) ALIGN TO CALENDAR")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            first\tts
                            0x8000000000000000000000000000000000000000000000000000000000000001\t2024-01-01T00:00:00.000000Z
                            0x8000000000000000000000000000000000000000000000000000000000000001\t2024-01-01T01:00:00.000000Z
                            0x03\t2024-01-01T02:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testFillReExecutionKeyed() throws Exception {
        // Re-execute the same keyed FILL factory twice and assert the second
        // cursor produces identical output. Exercises SampleByFillCursor.toTop()
        // and the getCursor() path: every state field reset in toTop() (keysMap
        // clear, hasSimplePrev, simplePrevRowId, hasPendingRow,
        // isBaseCursorExhausted, hasExplicitTo, hasDataForCurrentBucket,
        // isEmittingFills, isInitialized) must be restored so pass-1 runs cleanly
        // against the already-built SortedRecordCursor chain. A regression that
        // forgets to reset one of these fields would only surface here.
        final String expected = """
                ts\tk\tsum
                2024-01-01T00:00:00.000000Z\tA\t1.0
                2024-01-01T00:00:00.000000Z\tB\t2.0
                2024-01-01T01:00:00.000000Z\tA\t1.0
                2024-01-01T01:00:00.000000Z\tB\t2.0
                2024-01-01T02:00:00.000000Z\tA\t3.0
                2024-01-01T02:00:00.000000Z\tB\t2.0
                """;
        // returns() re-reads the same factory (assertCursor twice + calculateSize + variable columns),
        // covering the toTop()/getCursor() state-reset contract this test guards.
        assertQuery(
                "SELECT * FROM (SELECT ts, k, sum(val) FROM t " +
                        "SAMPLE BY 1h FILL(PREV) ALIGN TO CALENDAR) ORDER BY ts, k")
                .ddl(
                        "CREATE TABLE t (k SYMBOL, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                        "INSERT INTO t VALUES " +
                                "('A', 1.0, '2024-01-01T00:00:00.000000Z')," +
                                "('B', 2.0, '2024-01-01T00:00:00.000000Z')," +
                                "('A', 3.0, '2024-01-01T02:00:00.000000Z')"
                )
                .timestamp("ts")
                .returns(expected);
    }

    @Test
    public void testFillReExecutionNonKeyed() throws Exception {
        // Non-keyed sibling of testFillReExecutionKeyed. No keysMap, so
        // toTop() only needs to reset the non-keyed state fields. Regression
        // guard for simplePrevRowId / hasSimplePrev leakage between runs.
        final String expected = """
                ts\tfv
                2024-01-01T00:00:00.000000Z\t1.0
                2024-01-01T01:00:00.000000Z\t1.0
                2024-01-01T02:00:00.000000Z\t3.0
                """;
        assertQuery("SELECT ts, first(val) fv FROM t SAMPLE BY 1h FILL(PREV) ALIGN TO CALENDAR")
                .ddl(
                        "CREATE TABLE t (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                        "INSERT INTO t VALUES " +
                                "(1.0, '2024-01-01T00:00:00.000000Z')," +
                                "(3.0, '2024-01-01T02:00:00.000000Z')"
                )
                .timestamp("ts")
                .noRandomAccess()
                .returns(expected);
    }

    @Test
    public void testFillReExecutionOffsetBindFlipMonthStride() throws Exception {
        // Month-stride sibling of testFillReExecutionOffsetBindFlipZeroNonZero.
        // Drives the same Branch-1 vs Branch-3 split in
        // SampleByFillRecordCursor.initialize but with MonthTimestampMicrosSampler
        // instead of SimpleTimestampSampler. The day-stride sibling cannot exercise
        // the multi-field state (startDay, startMonth, dayMod) that Month and
        // Year samplers carry. Even though the GROUP BY layer (timestamp_floor_utc)
        // pre-floors firstTs to canonical month boundaries -- so setStart always
        // anchors at startDay = 1 and the cursor never observes a non-canonical
        // bucket label -- this test locks the re-execution path through the
        // unified factory's setOffset call site at
        // SampleByFillRecordCursorFactory.java:831 with a Month sampler in the
        // chain. Three flips: 00:00 -> 05:00 -> 00:00.
        // OFFSET = 0: GROUP BY floors data to canonical month start at
        // 00:00. Branch-3 fires (calendarOffset == 0): setStart(firstTs)
        // anchors at the floored value, round() returns it unchanged.
        final String expectedZero = """
                ts\tavg
                2024-05-01T00:00:00.000000Z\t1.0
                2024-06-01T00:00:00.000000Z\tnull
                2024-07-01T00:00:00.000000Z\tnull
                2024-08-01T00:00:00.000000Z\t4.0
                """;
        // OFFSET = 5h: GROUP BY floors data to canonical month start at
        // 05:00. Branch-1 fires (calendarOffset != 0, no FROM):
        // setOffset(5h) writes dayMod and -- with the in-flight fix --
        // also clears startDay. round(firstTs) returns the canonical
        // YYYY-MM-01T05:00 boundary that matches the floored data row.
        final String expectedFive = """
                ts\tavg
                2024-05-01T05:00:00.000000Z\t1.0
                2024-06-01T05:00:00.000000Z\tnull
                2024-07-01T05:00:00.000000Z\tnull
                2024-08-01T05:00:00.000000Z\t4.0
                """;
        // Three flips on the same compiled factory: 00:00 -> 05:00 -> 00:00.
        final ObjList<BindVarTuple> cases = new ObjList<>();
        cases.add(BindVarTuple.ok("OFFSET 00:00 (Branch-3, calendarOffset == 0)", expectedZero,
                bindVariableService -> bindVariableService.setStr(0, "00:00")));
        cases.add(BindVarTuple.ok("OFFSET 05:00 (Branch-1, calendarOffset != 0)", expectedFive,
                bindVariableService -> bindVariableService.setStr(0, "05:00")));
        cases.add(BindVarTuple.ok("back to OFFSET 00:00 (no sticky state)", expectedZero,
                bindVariableService -> bindVariableService.setStr(0, "00:00")));

        assertQuery("SELECT ts, avg(value) FROM test SAMPLE BY 1M FILL(NULL) ALIGN TO CALENDAR WITH OFFSET $1")
                .ddl(
                        "CREATE TABLE test (ts TIMESTAMP, value DOUBLE) TIMESTAMP(ts) PARTITION BY MONTH WAL",
                        "INSERT INTO test VALUES " +
                                "('2024-05-20T12:00:00.000000Z', 1.0)," +
                                "('2024-08-20T12:00:00.000000Z', 4.0)"
                )
                .timestamp("ts")
                .noRandomAccess()
                .assertBinds(cases);
    }

    @Test
    public void testFillReExecutionOffsetBindFlipYearStride() throws Exception {
        // Year-stride sibling of testFillReExecutionOffsetBindFlipMonthStride.
        // Drives YearTimestampMicrosSampler through the same re-execution path.
        // Year sampler carries (startMonth, startDay, dayMod) -- a strictly
        // larger state surface than the Month sampler -- and the GROUP BY
        // pre-floor anchors firstTs at canonical year start so the cursor
        // never observes a non-canonical bucket label. This test confirms the
        // unified factory tolerates OFFSET re-execution against a year sampler
        // and is the y-stride entry point on the matrix that the day-stride
        // sibling cannot cover.
        // OFFSET = 0: GROUP BY floors to canonical year start at 00:00.
        final String expectedZero = """
                ts\tavg
                2024-01-01T00:00:00.000000Z\t1.0
                2025-01-01T00:00:00.000000Z\tnull
                2026-01-01T00:00:00.000000Z\t4.0
                """;
        // OFFSET = 5h: GROUP BY floors to canonical year start at 05:00.
        // Branch-1 fires; setOffset(5h) writes dayMod and -- with the
        // in-flight fix -- also clears startMonth and startDay. round()
        // returns the canonical YYYY-01-01T05:00 boundary.
        final String expectedFive = """
                ts\tavg
                2024-01-01T05:00:00.000000Z\t1.0
                2025-01-01T05:00:00.000000Z\tnull
                2026-01-01T05:00:00.000000Z\t4.0
                """;
        // Three flips on the same compiled factory: 00:00 -> 05:00 -> 00:00.
        final ObjList<BindVarTuple> cases = new ObjList<>();
        cases.add(BindVarTuple.ok("OFFSET 00:00 (year sampler, calendarOffset == 0)", expectedZero,
                bindVariableService -> bindVariableService.setStr(0, "00:00")));
        cases.add(BindVarTuple.ok("OFFSET 05:00 (year sampler, calendarOffset != 0)", expectedFive,
                bindVariableService -> bindVariableService.setStr(0, "05:00")));
        cases.add(BindVarTuple.ok("back to OFFSET 00:00 (no sticky state)", expectedZero,
                bindVariableService -> bindVariableService.setStr(0, "00:00")));

        assertQuery("SELECT ts, avg(value) FROM test SAMPLE BY 1y FILL(NULL) ALIGN TO CALENDAR WITH OFFSET $1")
                .ddl(
                        "CREATE TABLE test (ts TIMESTAMP, value DOUBLE) TIMESTAMP(ts) PARTITION BY YEAR WAL",
                        "INSERT INTO test VALUES " +
                                "('2024-05-20T12:00:00.000000Z', 1.0)," +
                                "('2026-05-20T12:00:00.000000Z', 4.0)"
                )
                .timestamp("ts")
                .noRandomAccess()
                .assertBinds(cases);
    }

    @Test
    public void testFillReExecutionOffsetBindFlipZeroNonZero() throws Exception {
        // Re-execute the same compiled FILL factory with an OFFSET bind variable
        // flipping zero <-> non-zero across runs. Exercises Branch-1 vs Branch-3
        // in SampleByFillRecordCursor.initialize: when calendarOffset != 0 and
        // fromTs == LONG_NULL, MonthTimestampMicrosSampler.setOffset (and the
        // year/nano variants) leave startDay/startMonth untouched, so a stale
        // setStart from a previous execute would corrupt the bucket grid.
        // The fix: every of() must reach a clean bucket grid regardless of the
        // prior bind value. Three flips lock the regression: 0 -> 10 -> 0.
        final String expectedZero = """
                ts\tavg
                2024-01-01T00:00:00.000000Z\t1.0
                2024-01-02T00:00:00.000000Z\tnull
                2024-01-03T00:00:00.000000Z\t3.0
                """;
        final String expectedTen = """
                ts\tavg
                2024-01-01T10:00:00.000000Z\t1.0
                2024-01-02T10:00:00.000000Z\tnull
                2024-01-03T10:00:00.000000Z\t3.0
                """;
        // Three flips on the same compiled factory: 0 -> 10 -> 0.
        final ObjList<BindVarTuple> cases = new ObjList<>();
        cases.add(BindVarTuple.ok("OFFSET 00:00 (zero)", expectedZero,
                bindVariableService -> bindVariableService.setStr(0, "00:00")));
        cases.add(BindVarTuple.ok("OFFSET 10:00 (non-zero)", expectedTen,
                bindVariableService -> bindVariableService.setStr(0, "10:00")));
        cases.add(BindVarTuple.ok("back to OFFSET 00:00 (no stale setStart)", expectedZero,
                bindVariableService -> bindVariableService.setStr(0, "00:00")));

        assertQuery("SELECT ts, avg(value) FROM test SAMPLE BY 1d FILL(NULL) ALIGN TO CALENDAR WITH OFFSET $1")
                .ddl(
                        "CREATE TABLE test (ts TIMESTAMP, value DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL",
                        "INSERT INTO test VALUES " +
                                "('2024-01-01T12:00:00.000000Z', 1.0)," +
                                "('2024-01-03T12:00:00.000000Z', 3.0)"
                )
                .timestamp("ts")
                .noRandomAccess()
                .assertBinds(cases);
    }

    @Test
    public void testFillReExecutionTimezoneBindWithFromToBinds() throws Exception {
        // FROM/TO binds keep the SAMPLE BY cursor, which takes FROM/TO in UTC for a
        // sub-day stride. The TIME ZONE bind converts them on every execution of the
        // same factory; the expected rows match the query with literal values.
        final String expectedBerlin = """
                ts\tc\ts
                2021-03-27T23:00:00.000000Z\t1\t1.0
                2021-03-28T00:00:00.000000Z\t1\t2.0
                2021-03-28T01:00:00.000000Z\t1\t2.0
                """;
        final String expectedNewYork = """
                ts\tc\ts
                2021-03-28T04:00:00.000000Z\tnull\tnull
                2021-03-28T05:00:00.000000Z\tnull\tnull
                2021-03-28T06:00:00.000000Z\t1\t4.0
                2021-03-28T07:00:00.000000Z\t1\t4.0
                """;
        final ObjList<BindVarTuple> cases = new ObjList<>();
        cases.add(BindVarTuple.ok("Europe/Berlin", expectedBerlin, bindVariableService -> {
            bindVariableService.setStr(0, "Europe/Berlin");
            bindVariableService.setStr(1, "2021-03-28");
            bindVariableService.setStr(2, "2021-03-28T04");
        }));
        cases.add(BindVarTuple.ok("America/New_York", expectedNewYork, bindVariableService -> {
            bindVariableService.setStr(0, "America/New_York");
            bindVariableService.setStr(1, "2021-03-28");
            bindVariableService.setStr(2, "2021-03-28T04");
        }));
        cases.add(BindVarTuple.ok("back to Europe/Berlin", expectedBerlin, bindVariableService -> {
            bindVariableService.setStr(0, "Europe/Berlin");
            bindVariableService.setStr(1, "2021-03-28");
            bindVariableService.setStr(2, "2021-03-28T04");
        }));

        assertQuery("SELECT ts, count() c, sum(v) s FROM x SAMPLE BY 1h FROM $2 TO $3 FILL(PREV) ALIGN TO CALENDAR TIME ZONE $1")
                .ddl(
                        "CREATE TABLE x (v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                        """
                                INSERT INTO x VALUES
                                (1.0, '2021-03-27T23:30:00.000000Z'),
                                (2.0, '2021-03-28T00:30:00.000000Z'),
                                (3.0, '2021-03-28T02:30:00.000000Z'),
                                (4.0, '2021-03-28T06:30:00.000000Z'),
                                (5.0, '2021-03-28T09:30:00.000000Z')
                                """
                )
                .timestamp("ts")
                .noRandomAccess()
                .assertBinds(cases);
    }

    @Test
    public void testFillRejectInvalidOffsetAtRuntime() throws Exception {
        // Bind-variable OFFSET with an unparseable runtime value on a
        // keyed FILL(PREV) shape. The SampleByBinder.bindSampleBy path threads the
        // offset through timestamp_floor_utc as an AGB key function; the
        // function's init() validates the offset and surfaces SqlException
        // before SampleByFillCursor.of() gets to evaluate its own offset
        // copy. Diversifies testFillOffsetInvalidString (WAL + 1d stride)
        // to a non-WAL keyed shape so the error continuity guarantee
        // covers both routes through the rewrite.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (key SYMBOL, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO x VALUES " +
                    "('A', 1.0, '2024-01-01T00:00:00.000000Z')," +
                    "('A', 2.0, '2024-01-01T01:00:00.000000Z')");
            bindVariableService.clear();
            bindVariableService.setStr(0, "not_an_offset");
            assertQuery(
                    "SELECT ts, key, sum(val) FROM x " +
                            "SAMPLE BY 1h FILL(PREV) ALIGN TO CALENDAR WITH OFFSET $1"
            )
                    .noLeakCheck()
                    .failsWith("invalid offset: not_an_offset");
        });
    }

    @Test
    public void testFillRejectInvalidQuotedTimestamp() throws Exception {
        // Quoted-but-malformed timestamp literal hits parseQuotedLiteral's
        // NumericException catch in generateFill, which rethrows as
        // SqlException("invalid fill value: ..."). Pins the error path on the
        // new fast path; testTimestampFillValueUnquoted (in SampleByTest)
        // covers the unquoted-literal sibling rejection.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (val DOUBLE, mark TIMESTAMP, ts TIMESTAMP) " +
                    "TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES " +
                    "(1.0, '2024-01-01T00:00:00.000000Z'::TIMESTAMP, '2024-01-01T00:00:00.000000Z')," +
                    "(2.0, '2024-01-01T01:00:00.000000Z'::TIMESTAMP, '2024-01-01T01:00:00.000000Z')");
            String sql = "SELECT ts, first(val), first(mark) " +
                    "FROM t SAMPLE BY 1h FILL(NULL, 'not-a-timestamp') ALIGN TO CALENDAR";
            int badLiteralPos = sql.indexOf("'not-a-timestamp'");
            assertQuery(sql)
                    .noLeakCheck()
                    .fails(badLiteralPos, "invalid fill value: 'not-a-timestamp'");
        });
    }

    @Test
    public void testFillRejectInvalidTimezoneAtRuntime() throws Exception {
        // Bind-variable TIME ZONE with an unparseable runtime value on a
        // keyed FILL(PREV) 1d shape. As with testFillRejectInvalidOffsetAtRuntime,
        // the SampleByBinder.bindSampleBy path threads the timezone through
        // timestamp_floor_utc as an AGB key function; that function's
        // init() validates the zone and throws before SampleByFillCursor.of()
        // gets to its own tz-resolution branch. Diversifies
        // testFillNullTimezoneBindVariableInvalidString (FILL(NULL),
        // sum/ts shape) to a keyed FILL(PREV) shape so error continuity
        // covers both routes through the rewrite.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (key SYMBOL, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO x VALUES " +
                    "('A', 1.0, '2024-01-01T00:00:00.000000Z')," +
                    "('A', 2.0, '2024-01-02T00:00:00.000000Z')");
            bindVariableService.clear();
            bindVariableService.setStr(0, "Mars/Olympus_Mons");
            assertQuery(
                    "SELECT ts, key, sum(val) FROM x " +
                            "SAMPLE BY 1d FILL(PREV) ALIGN TO CALENDAR TIME ZONE $1"
            )
                    .noLeakCheck()
                    .failsWith("invalid timezone: Mars/Olympus_Mons");
        });
    }

    @Test
    public void testFillRejectNonDeterministicFunction() throws Exception {
        // rnd_double() reports isNonDeterministic=true. Without the gate in
        // generateFill, the function would be stored verbatim into constantFills
        // and produce a different value on every cursor read for synthesized
        // fill rows -- not a fill value. The check rejects only non-deterministic
        // functions so deterministic non-folded wrappers like cast(literal) keep
        // working as fill values.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (val DOUBLE, ts TIMESTAMP) " +
                    "TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES " +
                    "(1.0, '2024-01-01T00:00:00.000000Z')," +
                    "(2.0, '2024-01-01T02:00:00.000000Z')");
            String sql = "SELECT ts, first(val) FROM t " +
                    "SAMPLE BY 1h FILL(rnd_double()) ALIGN TO CALENDAR";
            int badPos = sql.indexOf("rnd_double()");
            assertQuery(sql)
                    .noLeakCheck()
                    .fails(badPos, "fill value must be a constant expression");
        });
    }

    @Test
    public void testFillSemanticsSameOnBothShapes() throws Exception {
        assertMemoryLeak(() -> {
            createFillValueTable();
            final String[][] cases = {
                    {"sum(i), avg(d)", "FILL(0)"},
                    {"sum(i), first(str)", "FILL(NULL)"},
                    {"sum(i), first(str)", "FILL(PREV)"},
                    {"sum(i) a, sum(l) b", "FILL(PREV(b), PREV)"},
                    {"sum(i) a, sum(l) b", "FILL(PREV, PREV(a))"},
                    {"sym, sum(i) a, sum(l) b", "FILL(PREV, PREV(a)) ORDER BY ts, sym"},
                    {"sum(i)", "FROM '2024-01-01T01:00:00.000000Z' TO '2024-01-01T05:00:00.000000Z' FILL(5)"},
                    {"sym, sum(i)", "FROM '2024-01-01' TO '2024-01-01T04:00:00.000000Z' FILL(5) ORDER BY ts, sym"},
                    {"sum(i)", "FROM '2023-12-31T22:00:00.000000Z' TO '2024-01-01T04:00:00.000000Z' FILL(PREV)"},
            };
            final StringSink bucket = new StringSink();
            for (String[] c : cases) {
                final String sql = "SELECT ts, " + c[0] + " FROM t_fv SAMPLE BY %s " + c[1];
                printSql(String.format(sql, "1h"), bucket);
                printSql(String.format(sql, "(0+1)h"));
                TestUtils.assertEquals(sql, bucket, sink);
            }
            assertFillCompileErrorOnAllShapes("SELECT ts, sum(i), avg(d) FROM t_fv SAMPLE BY 1h FILL(1 + 1)", "+", "not enough fill values");
            assertFillCompileErrorOnAllShapes("SELECT ts, sum(i) a, sum(l) b FROM t_fv SAMPLE BY 1h FILL(PREV(missing), PREV)", "missing",
                    "PREV(col): column not found in output: missing");
            assertFillCompileErrorOnAllShapes("SELECT ts, sum(i) a, sum(l) b FROM t_fv SAMPLE BY 1h FILL(PREV(b), 7)", "PREV(b)",
                    "FILL(PREV) cannot reference a column that is itself filled with a constant");
            assertQuery("SELECT ts, sum(i) a, sum(l) b FROM t_fv SAMPLE BY 1h FILL(PREV, PREV(a)) ALIGN TO FIRST OBSERVATION")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\ta\tb
                            2024-01-01T00:00:00.000000Z\t1\t1
                            2024-01-01T01:00:00.000000Z\t1\t1
                            2024-01-01T02:00:00.000000Z\t3\t3
                            """);
        });
    }

    @Test
    public void testFillSingleConstantBroadcastFunctionRejected() throws Exception {
        assertMemoryLeak(() -> {
            // FUNCTION-typed expressions (function calls, casts, bind variables)
            // are deliberately not in the broadcast set: per-aggregate type
            // coercion for those would need to run per target. Pin this boundary
            // -- a single rnd_int() against multiple aggregates must keep
            // hitting the "not enough fill values" path, not silently broadcast.
            execute("CREATE TABLE t (ts TIMESTAMP, a DOUBLE, b DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 1, 2)");
            String sql = "SELECT ts, sum(a), sum(b) FROM t SAMPLE BY 1h FILL(rnd_int()) ALIGN TO CALENDAR";
            assertQuery(sql)
                    .noLeakCheck()
                    .fails(sql.indexOf("rnd_int"), "not enough fill values");
        });
    }

    @Test
    public void testFillSingleConstantBroadcastNumeric() throws Exception {
        assertMemoryLeak(() -> {
            // A single numeric CONSTANT fills every non-key aggregate. Two
            // DOUBLE-output aggregates broadcast the INT 0 via the standard
            // INT->DOUBLE convertibility path; the gap bucket emits 0.0 in both
            // columns.
            execute("CREATE TABLE x (a DOUBLE, b DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO x VALUES " +
                    "(1.0, 10.0, '2024-01-01T00:00:00.000000Z')," +
                    "(3.0, 30.0, '2024-01-01T02:00:00.000000Z')");
            assertQuery("SELECT first(a), first(b), ts FROM x SAMPLE BY 1h FILL(0) ALIGN TO CALENDAR")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            first\tfirst1\tts
                            1.0\t10.0\t2024-01-01T00:00:00.000000Z
                            0.0\t0.0\t2024-01-01T01:00:00.000000Z
                            3.0\t30.0\t2024-01-01T02:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testFillSingleConstantBroadcastString() throws Exception {
        assertMemoryLeak(() -> {
            // String CONSTANT broadcasts across two VARCHAR-output aggregates.
            // Verifies the new fast-path broadcast path correctly threads the
            // parsed VARCHAR Function through every non-key column.
            execute("CREATE TABLE x (a VARCHAR, b VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO x VALUES " +
                    "('one', 'ten', '2024-01-01T00:00:00.000000Z')," +
                    "('three', 'thirty', '2024-01-01T02:00:00.000000Z')");
            assertQuery("SELECT first(a), first(b), ts FROM x SAMPLE BY 1h FILL('xx') ALIGN TO CALENDAR")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            first\tfirst1\tts
                            one\tten\t2024-01-01T00:00:00.000000Z
                            xx\txx\t2024-01-01T01:00:00.000000Z
                            three\tthirty\t2024-01-01T02:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testFillSingleConstantBroadcastTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            // Quoted-timestamp CONSTANT broadcasts across two TIMESTAMP-output
            // aggregates. The TIMESTAMP coercion path runs once per aggregate,
            // producing a unit-correct TimestampConstant for each target.
            execute("CREATE TABLE x (a TIMESTAMP, b TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO x VALUES " +
                    "('2024-02-01T00:00:00.000000Z', '2024-03-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000Z')," +
                    "('2024-02-01T05:00:00.000000Z', '2024-03-01T05:00:00.000000Z', '2024-01-01T02:00:00.000000Z')");
            assertQuery("SELECT first(a), first(b), ts FROM x SAMPLE BY 1h FILL('2024-06-15T00:00:00.000000Z') ALIGN TO CALENDAR")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            first\tfirst1\tts
                            2024-02-01T00:00:00.000000Z\t2024-03-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z
                            2024-06-15T00:00:00.000000Z\t2024-06-15T00:00:00.000000Z\t2024-01-01T01:00:00.000000Z
                            2024-02-01T05:00:00.000000Z\t2024-03-01T05:00:00.000000Z\t2024-01-01T02:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testFillSingleConstantBroadcastTypeMismatch() throws Exception {
        assertMemoryLeak(() -> {
            // INT 0 is convertible to DOUBLE (widening) but not to VARCHAR. A
            // multi-aggregate broadcast where one target type is incompatible
            // surfaces a clean upfront error instead of producing garbage at
            // runtime via the Function dispatch.
            execute("CREATE TABLE x (a DOUBLE, s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO x VALUES " +
                    "(1.0, 'one', '2024-01-01T00:00:00.000000Z')," +
                    "(3.0, 'three', '2024-01-01T02:00:00.000000Z')");
            String sql = "SELECT first(a), first(s), ts FROM x SAMPLE BY 1h FILL(42) ALIGN TO CALENDAR";
            assertQuery(sql)
                    .noLeakCheck()
                    .fails(sql.indexOf("42"), "fill value of type INT cannot fill column of type VARCHAR");
        });
    }

    @Test
    public void testFillSingleConstantBroadcastUnquotedTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            // FILL(0) against a TIMESTAMP-output aggregate must reject in
            // broadcast mode just as it does per-column. The TIMESTAMP coercion
            // path requires a quoted literal so a unit-correct value can be
            // parsed.
            execute("CREATE TABLE x (a TIMESTAMP, b TIMESTAMP, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO x VALUES " +
                    "('2024-02-01T00:00:00.000000Z', '2024-03-01T00:00:00.000000Z', '2024-01-01T00:00:00.000000Z')");
            String sql = "SELECT first(a), first(b), ts FROM x SAMPLE BY 1h FILL(0) ALIGN TO CALENDAR";
            assertQuery(sql)
                    .noLeakCheck()
                    .fails(sql.indexOf("FILL(0)") + 5, "Timestamp fill value must be in quotes");
        });
    }

    @Test
    public void testFillSubDayTimezoneFromDense() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            // Dense data - four rows at London local 00:00, 01:00, 02:00, 03:00
            // (UTC 23:00Z previous day, 00:00Z, 01:00Z, 02:00Z). No gaps, no
            // leading fill. Case C locks in the dense-path behavior that was
            // already correct pre-fix because the firstTs anchor masked the
            // grid divergence. With the fill-range to_utc wrap in place, this
            // test continues to pass and documents the intended invariant.
            execute("""
                    INSERT INTO t VALUES
                        ('2024-05-31T23:00:00.000000Z', 1.0),
                        ('2024-06-01T00:00:00.000000Z', 2.0),
                        ('2024-06-01T01:00:00.000000Z', 3.0),
                        ('2024-06-01T02:00:00.000000Z', 4.0)""");
            assertQuery("""
                    SELECT ts, sum(x) x FROM t
                    SAMPLE BY 1h FROM '2024-06-01' TO '2024-06-01T03:00:00.000000Z'
                    FILL(NULL) ALIGN TO CALENDAR TIME ZONE 'Europe/London'""")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tx
                            2024-05-31T23:00:00.000000Z\t1.0
                            2024-06-01T00:00:00.000000Z\t2.0
                            2024-06-01T01:00:00.000000Z\t3.0
                            """);
        });
    }

    @Test
    public void testFillSubDayTimezoneFromEmpty() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t (
                        ts TIMESTAMP,
                        sym SYMBOL,
                        x DOUBLE
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            // No data rows matching the WHERE predicate - empty base cursor.
            // The fill cursor alone emits the 24 hourly buckets at UTC
            // positions that correspond to London 00:00..23:00 local time.
            // During June 2024, London is on BST (UTC+1), so local 00:00 maps
            // to UTC 23:00 of the previous day. Pre-fix the buckets landed at
            // UTC 00:00..23:00 on 2024-06-01 (one-timezone-offset shifted).
            execute("""
                    INSERT INTO t VALUES
                        ('2024-06-01T00:00:00.000000Z', 'other', 1.0)""");
            assertQuery("""
                    SELECT ts, sum(x) x FROM t
                    WHERE sym = 'never_matches'
                    SAMPLE BY 1h FROM '2024-06-01' TO '2024-06-02'
                    FILL(NULL) ALIGN TO CALENDAR TIME ZONE 'Europe/London'""")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tx
                            2024-05-31T23:00:00.000000Z\tnull
                            2024-06-01T00:00:00.000000Z\tnull
                            2024-06-01T01:00:00.000000Z\tnull
                            2024-06-01T02:00:00.000000Z\tnull
                            2024-06-01T03:00:00.000000Z\tnull
                            2024-06-01T04:00:00.000000Z\tnull
                            2024-06-01T05:00:00.000000Z\tnull
                            2024-06-01T06:00:00.000000Z\tnull
                            2024-06-01T07:00:00.000000Z\tnull
                            2024-06-01T08:00:00.000000Z\tnull
                            2024-06-01T09:00:00.000000Z\tnull
                            2024-06-01T10:00:00.000000Z\tnull
                            2024-06-01T11:00:00.000000Z\tnull
                            2024-06-01T12:00:00.000000Z\tnull
                            2024-06-01T13:00:00.000000Z\tnull
                            2024-06-01T14:00:00.000000Z\tnull
                            2024-06-01T15:00:00.000000Z\tnull
                            2024-06-01T16:00:00.000000Z\tnull
                            2024-06-01T17:00:00.000000Z\tnull
                            2024-06-01T18:00:00.000000Z\tnull
                            2024-06-01T19:00:00.000000Z\tnull
                            2024-06-01T20:00:00.000000Z\tnull
                            2024-06-01T21:00:00.000000Z\tnull
                            2024-06-01T22:00:00.000000Z\tnull
                            """);
        });
    }

    @Test
    public void testFillSubDayTimezoneFromOffset() throws Exception {
        // Sub-day SAMPLE BY + FROM + TIME ZONE + WITH OFFSET + FILL(NULL).
        // The fill bucket grid must match timestamp_floor_utc's grid.
        // With FROM='2024-06-01' and TIME ZONE='Europe/London' (BST = UTC+1 in June),
        // to_utc('2024-06-01', 'Europe/London') = 2024-05-31T23:00:00Z. Adding the
        // 30-minute offset yields the grid anchor 2024-05-31T23:30:00Z, so buckets
        // land at UTC ...:30 boundaries. TO='2024-06-01T04:00:00Z' wraps to
        // 2024-06-01T03:00:00Z, so the last bucket is strictly below 03:00Z.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-06-01T01:45:00.000000Z', 42.0)""");
            assertQuery("""
                    SELECT ts, sum(x) x FROM t
                    SAMPLE BY 1h FROM '2024-06-01' TO '2024-06-01T04:00:00.000000Z'
                    FILL(NULL) ALIGN TO CALENDAR TIME ZONE 'Europe/London' WITH OFFSET '00:30'""")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tx
                            2024-05-31T23:30:00.000000Z\tnull
                            2024-06-01T00:30:00.000000Z\tnull
                            2024-06-01T01:30:00.000000Z\t42.0
                            2024-06-01T02:30:00.000000Z\tnull
                            """);
        });
    }

    @Test
    public void testFillSubDayTimezoneFromOffsetEmpty() throws Exception {
        // Sub-day SAMPLE BY + FROM + TIME ZONE + WITH OFFSET + FILL(NULL),
        // but WHERE filter yields zero base rows. The fill cursor must still
        // generate the pure-fill bucket grid anchored at to_utc(FROM, tz) + offset
        // so that leading/middle gap buckets align with timestamp_floor_utc.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-06-01T00:00:00.000000Z', 'other', 1.0)""");
            assertQuery("""
                    SELECT ts, sum(x) x FROM t
                    WHERE sym = 'never_matches'
                    SAMPLE BY 1h FROM '2024-06-01' TO '2024-06-01T04:00:00.000000Z'
                    FILL(NULL) ALIGN TO CALENDAR TIME ZONE 'Europe/London' WITH OFFSET '00:30'""")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tx
                            2024-05-31T23:30:00.000000Z\tnull
                            2024-06-01T00:30:00.000000Z\tnull
                            2024-06-01T01:30:00.000000Z\tnull
                            2024-06-01T02:30:00.000000Z\tnull
                            """);
        });
    }

    @Test
    public void testFillSubDayTimezoneFromOffsetPlan() throws Exception {
        // Guard the Async Group By + Sample By Fill fast path for the
        // sub-day + FROM + TIME ZONE + WITH OFFSET shape. The key-function
        // receives from=to_utc(FROM, tz) as a pre-resolved UTC instant and
        // offset='00:30' directly; no timezone is re-applied inside floor.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-06-01T01:45:00.000000Z', 42.0)");
            assertQuery("""
                    SELECT ts, sum(x) x FROM t
                    SAMPLE BY 1h FROM '2024-06-01' TO '2024-06-01T04:00:00.000000Z'
                    FILL(NULL) ALIGN TO CALENDAR TIME ZONE 'Europe/London' WITH OFFSET '00:30'""")
                    .noLeakCheck()
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation         | Table | Workers |
                            --------------------------------------------
                            |  0 | Fill              |       |       1 |
                            |  1 | └─Stream Group By |       |       1 |
                            |* 2 |   └─Interval Scan | t     |       1 |
                            --------------------------------------------
                            
                              0 - stride: 1h
                                  fill: [NULL]
                                  range: [1717196400000000::TIMESTAMP, 1717210800000000::TIMESTAMP)
                              1 - keys: [timestamp_floor_utc('1h', ts, 1717196400000000::TIMESTAMP, '00:30', null) AS ts]
                                  values: [sum(x) AS x]
                              2 - intervals: ts in [2024-05-31T23:00:00Z, 2024-06-01T03:00:00Z)
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Sample By Fill
                              range: (2024-05-31T23:00:00.000000Z,2024-06-01T03:00:00.000000Z)
                              stride: '1h'
                              fill: null
                                Async Stream Group By workers: 1
                                  keys: [ts]
                                  keyFunctions: [timestamp_floor_utc('1h',ts,'2024-05-31T23:30:00.000Z')]
                                  values: [sum(x)]
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: t
                                          intervals: [("2024-05-31T23:00:00.000000Z","2024-06-01T02:59:59.999999Z")]
                            """);
        });
    }

    @Test
    public void testFillSubDayTimezoneFromSparse() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            // Single data row at London 2024-06-01T03:00 local (UTC 02:00Z).
            // Query spans London 00:00..04:00 local via FROM/TO; expected 3
            // leading NULL fills at London 00:00/01:00/02:00 (UTC 23:00Z /
            // 00:00Z / 01:00Z) then the data row at UTC 02:00Z. Pre-fix this
            // missed the London 00:00 bucket entirely and emitted only 2
            // leading NULL fills at shifted UTC positions.
            execute("""
                    INSERT INTO t VALUES
                        ('2024-06-01T02:00:00.000000Z', 42.0)""");
            assertQuery("""
                    SELECT ts, sum(x) x FROM t
                    SAMPLE BY 1h FROM '2024-06-01' TO '2024-06-01T04:00:00.000000Z'
                    FILL(NULL) ALIGN TO CALENDAR TIME ZONE 'Europe/London'""")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tx
                            2024-05-31T23:00:00.000000Z\tnull
                            2024-06-01T00:00:00.000000Z\tnull
                            2024-06-01T01:00:00.000000Z\tnull
                            2024-06-01T02:00:00.000000Z\t42.0
                            """);
        });
    }

    @Test
    public void testFillThreeWayMixedModes() throws Exception {
        assertMemoryLeak(() -> {
            // FILL(PREV, 42.0, NULL) exercises three distinct fill modes on
            // three aggregates in a single query. Each gap bucket must carry
            // the previous value for agg1, the constant 42.0 for agg2, and
            // NULL for agg3. The plan must report "fill: mixed".
            execute("CREATE TABLE x (a DOUBLE, b DOUBLE, c DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO x VALUES " +
                    "(1.0, 10.0, 100.0, '2024-01-01T00:00:00.000000Z')," +
                    "(2.0, 20.0, 200.0, '2024-01-01T02:00:00.000000Z')");
            assertQuery("SELECT first(a), first(b), first(c), ts FROM x SAMPLE BY 1h FILL(PREV, 42.0, NULL) ALIGN TO CALENDAR")
                    .timestamp("ts")
                    .noRandomAccess()
                    .withBatchPlan("""
                            ----------------------------------------------
                            | Id | Operation           | Table | Workers |
                            ----------------------------------------------
                            |  0 | Projection          |       |       1 |
                            |  1 | └─Fill              |       |       1 |
                            |  2 |   └─Stream Group By |       |       1 |
                            |  3 |     └─Table Scan    | x     |       1 |
                            ----------------------------------------------
                            
                              0 - columns: [first, first1, first2, ts]
                              1 - stride: 1h
                                  fill: [PREV, 42.0, NULL]
                              2 - keys: [timestamp_floor_utc('1h', ts, null, '00:00', null) AS ts]
                                  values: [first(a), first(b) AS first1, first(c) AS first2]
                            
                            Note
                              - output ordered by ts
                            """)
                    .withPlan("""
                            SelectedRecord
                                Sample By Fill
                                  stride: '1h'
                                  fill: mixed
                                    Async Stream Group By workers: 1
                                      keys: [ts]
                                      keyFunctions: [timestamp_floor_utc('1h',ts)]
                                      values: [first(a),first(b),first(c)]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: x
                            """)
                    .returns("""
                            first\tfirst1\tfirst2\tts
                            1.0\t10.0\t100.0\t2024-01-01T00:00:00.000000Z
                            1.0\t42.0\tnull\t2024-01-01T01:00:00.000000Z
                            2.0\t20.0\t200.0\t2024-01-01T02:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testFillToNullTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            // A bind variable bound to null timestamp evaluates to LONG_NULL at
            // runtime. The optimizer rewrites FROM/TO into an interval filter,
            // which folds to empty rows when the upper bound is LONG_NULL, so the
            // fill cursor sees zero base rows. Critically, the fill cursor still
            // calls initialize() with toFunc != TimestampConstantNull (no
            // object-identity match) and toFunc.getTimestamp() == LONG_NULL.
            // Without the hasExplicitTo LONG_NULL guard, maxTimestamp would be
            // promoted to Long.MAX_VALUE while hasExplicitTo stays true; the
            // zero-base-row path would NOT take the maxTimestamp == LONG_NULL
            // short-circuit, leaving the cursor in an inconsistent state and
            // risking Long.MAX_VALUE-bounded emission in worst cases. With the
            // guard, maxTimestamp stays LONG_NULL, the short-circuit fires, and
            // emission terminates cleanly with zero rows. The test asserts
            // termination (no hang) and a bounded empty result.
            execute("CREATE TABLE t (ts TIMESTAMP, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES " +
                    "('2024-01-01T00:00:00.000000Z', 1.0)," +
                    "('2024-01-01T02:00:00.000000Z', 2.0)");
            bindVariableService.clear();
            bindVariableService.setTimestamp("upperBound", Numbers.LONG_NULL);
            assertQuery("SELECT ts, avg(v) FROM t SAMPLE BY 1h FROM '2024-01-01' TO :upperBound FILL(NULL)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("ts\tavg\n");
        });
    }

    @Test
    public void testFillUnderscoreStride() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO x VALUES
                        (1.0, '2024-01-01T00:00:00.000000Z'),
                        (3.0, '2024-01-01T01:00:00.000000Z')
                    """);
            assertQuery("SELECT ts, first(val) fv FROM x SAMPLE BY 1_200s FILL(NULL)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tfv
                            2024-01-01T00:00:00.000000Z\t1.0
                            2024-01-01T00:20:00.000000Z\tnull
                            2024-01-01T00:40:00.000000Z\tnull
                            2024-01-01T01:00:00.000000Z\t3.0
                            """);
        });
    }

    @Test
    public void testFillValueConvertsTextToAggregateType() throws Exception {
        // Text fill values parse once, at compile time, with INSERT's rules. LONG256 is covered by
        // testFillValueMatchesInsertForEveryTypePair: the returns() battery rejects a LONG256
        // constant, whose getLong256A and getLong256B return the same object.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t_fv_txt (
                        g GEOHASH(1c), dt DATE, b BYTE, k SYMBOL, ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("""
                    INSERT INTO t_fv_txt VALUES
                        (#u, '2024-01-01T00:00:00.000Z', 7, 'k1', '2024-01-01T00:00:00.000000Z'),
                        (#u, '2024-01-01T00:00:00.000Z', 7, 'k1', '2024-01-01T02:00:00.000000Z')""");
            assertQuery("SELECT ts, first(g) g, first(dt) dt, first(dt) dt5, first(b) b FROM t_fv_txt " +
                    "SAMPLE BY 1h FILL('s', '2024-01-05', '5', '12')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tg\tdt\tdt5\tb
                            2024-01-01T00:00:00.000000Z\tu\t2024-01-01T00:00:00.000Z\t2024-01-01T00:00:00.000Z\t7
                            2024-01-01T01:00:00.000000Z\ts\t2024-01-05T00:00:00.000Z\t1970-01-01T00:00:00.005Z\t12
                            2024-01-01T02:00:00.000000Z\tu\t2024-01-01T00:00:00.000Z\t2024-01-01T00:00:00.000Z\t7
                            """);
            // keyed SAMPLE BY folds the same way
            assertQuery("SELECT ts, k, first(b) b FROM t_fv_txt SAMPLE BY 1h FILL('12') ORDER BY ts, k")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            ts\tk\tb
                            2024-01-01T00:00:00.000000Z\tk1\t7
                            2024-01-01T01:00:00.000000Z\tk1\t12
                            2024-01-01T02:00:00.000000Z\tk1\t7
                            """);
        });
    }

    @Test
    public void testFillValueConvertsTimestampToDate() throws Exception {
        // TIMESTAMP -> DATE converts micros (or nanos) to millis, as INSERT does.
        assertQuery("SELECT ts, first(dt) a, first(dt) b, first(dt) c FROM t_fv_ts2d SAMPLE BY 1h " +
                "FILL(300_000::TIMESTAMP, '2024-01-05T00:00:00.000000Z'::TIMESTAMP, '2024-01-05T00:00:00.123456789Z'::TIMESTAMP_NS)")
                .ddl(
                        "CREATE TABLE t_fv_ts2d (dt DATE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                        """
                                INSERT INTO t_fv_ts2d VALUES
                                    ('2024-01-01T00:00:00.000Z', '2024-01-01T00:00:00.000000Z'),
                                    ('2024-01-01T00:00:00.000Z', '2024-01-01T02:00:00.000000Z')"""
                )
                .timestamp("ts")
                .noRandomAccess()
                .returns("""
                        ts\ta\tb\tc
                        2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000Z\t2024-01-01T00:00:00.000Z\t2024-01-01T00:00:00.000Z
                        2024-01-01T01:00:00.000000Z\t1970-01-01T00:00:00.300Z\t2024-01-05T00:00:00.000Z\t2024-01-05T00:00:00.123Z
                        2024-01-01T02:00:00.000000Z\t2024-01-01T00:00:00.000Z\t2024-01-01T00:00:00.000Z\t2024-01-01T00:00:00.000Z
                        """);
    }

    @Test
    public void testFillValueConvertsOnEveryShape() throws Exception {
        // Every SAMPLE BY shape converts a fill constant as INSERT does and rejects it at the literal where INSERT
        // rejects it: 1.5 truncates to INT 1, '12' parses as BYTE 12, 2.5 narrows to FLOAT and a TIMESTAMP fills a
        // DATE in milliseconds.
        // {head of the statement up to the fill values, tail after them, expected rows}
        final String values = "1.5, '12', 2.5, '2024-01-05T00:00:00.000000Z'::TIMESTAMP";
        final String select = "SELECT ts, first(i) i, first(b) b, first(f) f, first(dt) dt";
        final String keyedSelect = "SELECT ts, k, first(i) i, first(b) b, first(f) f, first(dt) dt";
        final String rows = """
                ts\ti\tb\tf\tdt
                2024-01-01T00:00:00.000000Z\t7\t7\t7.0\t2024-01-01T00:00:00.000Z
                2024-01-01T01:00:00.000000Z\t1\t12\t2.5\t2024-01-05T00:00:00.000Z
                2024-01-01T02:00:00.000000Z\t9\t9\t9.0\t2024-01-03T00:00:00.000Z
                """;
        final String keyedRows = """
                ts\tk\ti\tb\tf\tdt
                2024-01-01T00:00:00.000000Z\ta\t7\t7\t7.0\t2024-01-01T00:00:00.000Z
                2024-01-01T01:00:00.000000Z\ta\t1\t12\t2.5\t2024-01-05T00:00:00.000Z
                2024-01-01T02:00:00.000000Z\ta\t9\t9\t9.0\t2024-01-03T00:00:00.000Z
                """;
        final String[][] shapes = {
                {select + " FROM t_fv_shape SAMPLE BY 1h FILL(", ")", rows},
                {keyedSelect + " FROM t_fv_shape SAMPLE BY 1h FILL(", ")", keyedRows},
                {select + " FROM t_fv_shape SAMPLE BY (0+1)h FILL(", ")", rows},
                {select + " FROM (SELECT * FROM t_fv_shape WHERE i > 0) SAMPLE BY 1h FILL(", ")", rows},
                {select + " FROM t_fv_shape SAMPLE BY 1h FILL(", ") ALIGN TO FIRST OBSERVATION", rows},
                {keyedSelect + " FROM t_fv_shape SAMPLE BY 1h FILL(", ") ALIGN TO FIRST OBSERVATION", keyedRows},
                {
                        select + " FROM t_fv_shape SAMPLE BY 1h FILL(",
                        ") ALIGN TO CALENDAR TIME ZONE 'Europe/Berlin' WITH OFFSET '00:30'",
                        """
                        ts\ti\tb\tf\tdt
                        2023-12-31T23:30:00.000000Z\t7\t7\t7.0\t2024-01-01T00:00:00.000Z
                        2024-01-01T00:30:00.000000Z\t1\t12\t2.5\t2024-01-05T00:00:00.000Z
                        2024-01-01T01:30:00.000000Z\t9\t9\t9.0\t2024-01-03T00:00:00.000Z
                        """
                },
                {
                        select + " FROM t_fv_shape SAMPLE BY 1h FROM '2024-01-01' TO '2024-01-01T04:00:00.000000Z' FILL(",
                        ")",
                        """
                        ts\ti\tb\tf\tdt
                        2024-01-01T00:00:00.000000Z\t7\t7\t7.0\t2024-01-01T00:00:00.000Z
                        2024-01-01T01:00:00.000000Z\t1\t12\t2.5\t2024-01-05T00:00:00.000Z
                        2024-01-01T02:00:00.000000Z\t9\t9\t9.0\t2024-01-03T00:00:00.000Z
                        2024-01-01T03:00:00.000000Z\t1\t12\t2.5\t2024-01-05T00:00:00.000Z
                        """
                },
                {
                        "SELECT ts, avg(f) a, first(i) i, first(b) b, first(f) f, first(dt) dt FROM t_fv_shape SAMPLE BY 1h FILL(LINEAR, ",
                        ")",
                        """
                        ts\ta\ti\tb\tf\tdt
                        2024-01-01T00:00:00.000000Z\t7.0\t7\t7\t7.0\t2024-01-01T00:00:00.000Z
                        2024-01-01T01:00:00.000000Z\t8.0\t1\t12\t2.5\t2024-01-05T00:00:00.000Z
                        2024-01-01T02:00:00.000000Z\t9.0\t9\t9\t9.0\t2024-01-03T00:00:00.000Z
                        """
                }
        };
        // {fill values, offending literal, message}
        final String[][] failures = {
                {"'abc', '12', 2.5, 1", "'abc'", "inconvertible value: `abc` [STRING -> INT]"},
                {"1.5, '300', 2.5, 1", "'300'", "inconvertible value: `300` [STRING -> BYTE]"},
                {"1.5, 300, 2.5, 1", "300", "inconvertible value: 300 [INT -> BYTE]"},
                {"1.5, '12', 1e300, 1", "1e300", "inconvertible value: 1.0E300 [DOUBLE -> FLOAT]"},
                {"1.5, '12', 1e-50, 1", "1e-50", "inconvertible value: 1.0E-50 [DOUBLE -> FLOAT]"},
                {"1.5, '12', 2.5, 'abc'", "'abc'", "inconvertible value: `abc` [STRING -> DATE]"},
                {"1.5, '12', 2.5, 3.5", "3.5", "fill value of type DOUBLE cannot fill column of type DATE"},
                {"1.5, $1, 2.5, 1", "$1", "fill value must be a constant expression"}
        };
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_fv_shape (ts TIMESTAMP, k SYMBOL, i INT, b BYTE, f FLOAT, dt DATE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_fv_shape VALUES
                    ('2024-01-01T00:00:00.000000Z', 'a', 7, 7, 7.0, '2024-01-01T00:00:00.000Z'),
                    ('2024-01-01T02:00:00.000000Z', 'a', 9, 9, 9.0, '2024-01-03T00:00:00.000Z')
                    """);
            bindVariableService.clear();
            bindVariableService.setStr(0, "12");
            for (String[] shape : shapes) {
                assertQuery(shape[0] + values + shape[1])
                        .noLeakCheck()
                        .timestamp("ts")
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns(shape[2]);
                for (String[] failure : failures) {
                    final String sql = shape[0] + failure[0] + shape[1];
                    assertQuery(sql)
                            .noLeakCheck()
                            .fails(sql.indexOf(failure[1], shape[0].length()), failure[2]);
                }
            }
            // PREV and NULL next to converted constants, on the GROUP BY path and the SAMPLE BY cursor
            final String mixedRows = """
                    ts\ti\tb\tf\tdt
                    2024-01-01T00:00:00.000000Z\t7\t7\t7.0\t2024-01-01T00:00:00.000Z
                    2024-01-01T01:00:00.000000Z\t7\t12\tnull\t2024-01-05T00:00:00.000Z
                    2024-01-01T02:00:00.000000Z\t9\t9\t9.0\t2024-01-03T00:00:00.000Z
                    """;
            final String mixedFill = " FILL(PREV, '12', NULL, '2024-01-05T00:00:00.000000Z'::TIMESTAMP)";
            assertQuery(select + " FROM t_fv_shape SAMPLE BY 1h" + mixedFill)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns(mixedRows);
            assertQuery(select + " FROM t_fv_shape SAMPLE BY (0+1)h" + mixedFill)
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns(mixedRows);
        });
    }

    @Test
    public void testFillValueDoubleFillsFloatAggregate() throws Exception {
        // DOUBLE -> FLOAT has no cast factory; the fill folds the literal with INSERT's range check.
        assertQuery("SELECT ts, max(f) m FROM t_fv_d2f SAMPLE BY 1h FILL(1.5)")
                .ddl(
                        "CREATE TABLE t_fv_d2f (f FLOAT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                        "INSERT INTO t_fv_d2f VALUES (1.0, '2024-01-01T00:00:00.000000Z'), (3.0, '2024-01-01T02:00:00.000000Z')"
                )
                .timestamp("ts")
                .noRandomAccess()
                .returns("""
                        ts\tm
                        2024-01-01T00:00:00.000000Z\t1.0
                        2024-01-01T01:00:00.000000Z\t1.5
                        2024-01-01T02:00:00.000000Z\t3.0
                        """);
    }

    @Test
    public void testFillValueIntCastsToDecimalAggregate() throws Exception {
        // IntFunction has no typed DECIMAL accessor, so SampleByFillRecord would crash at runtime
        // with UnsupportedOperationException. The compiler wraps the fill value in an INT -> DECIMAL
        // implicit cast so it reads correctly at runtime.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_fv_dec_i (d DECIMAL(10,2), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t_fv_dec_i VALUES (1.5::DECIMAL(10,2), 0), (2.5::DECIMAL(10,2), 300_000_000)");
            execute("CREATE TABLE t_fv_dec_i_out AS (SELECT ts, avg(d) AS avg FROM t_fv_dec_i SAMPLE BY 1m FILL(0))");
        });
    }

    @Test
    public void testFillValueIntWidensToLongAggregate() throws Exception {
        // Sanity check: INT -> LONG is a built-in widening cast, no wrapper needed.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_fv_long (n INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t_fv_long VALUES (1, 0), (2, 300_000_000)");
            execute("CREATE TABLE t_fv_long_out AS (SELECT ts, sum(n) AS s FROM t_fv_long SAMPLE BY 1m FILL(0))");
        });
    }

    @Test
    public void testFillValueInvalidFailsAtCompileTimeOnBothShapes() throws Exception {
        assertMemoryLeak(() -> {
            createFillValueTable();
            // A text fill converts as INSERT converts it into a column of the aggregate's type and fails with INSERT's
            // message: sum(i) and sum(l) are LONG, min(i) is INT.
            // {aggregate, fill, message}
            final String[][] failures = {
                    {"sum(i)", "'abc'", "inconvertible value: `abc` [STRING -> LONG]"},
                    {"min(i)", "'abc'", "inconvertible value: `abc` [STRING -> INT]"},
                    {"sum(l)", "'abc'", "inconvertible value: `abc` [STRING -> LONG]"},
                    {"avg(d)", "'abc'", "inconvertible value: `abc` [STRING -> DOUBLE]"},
                    {"max(f)", "'abc'", "inconvertible value: `abc` [STRING -> FLOAT]"},
                    {"first(ip)", "'abc'", "invalid IPv4 format: abc"},
                    {"first(dt)", "'abc'", "inconvertible value: `abc` [STRING -> DATE]"},
                    {"first(ch)", "'abc'", "inconvertible value: `abc` [STRING -> CHAR]"},
                    {"first(dec)", "'abc'", "inconvertible value: `abc` [STRING -> DECIMAL(10,2)]"},
                    {"first(u)", "'abc'", "inconvertible value: `abc` [STRING -> UUID]"},
                    {"sum(i)", "'2024-01-01'", "inconvertible value: `2024-01-01` [STRING -> LONG]"},
                    {"min(i)", "'2024-01-01'", "inconvertible value: `2024-01-01` [STRING -> INT]"},
                    {"sum(l)", "'2024-01-01'", "inconvertible value: `2024-01-01` [STRING -> LONG]"},
                    {"avg(d)", "'2024-01-01'", "inconvertible value: `2024-01-01` [STRING -> DOUBLE]"},
                    {"max(f)", "'2024-01-01'", "inconvertible value: `2024-01-01` [STRING -> FLOAT]"},
                    {"first(ip)", "'2024-01-01'", "invalid IPv4 format: 2024-01-01"},
                    {"first(ch)", "'2024-01-01'", "inconvertible value: `2024-01-01` [STRING -> CHAR]"},
                    {"first(dec)", "'2024-01-01'", "inconvertible value: `2024-01-01` [STRING -> DECIMAL(10,2)]"},
                    {"first(u)", "'2024-01-01'", "inconvertible value: `2024-01-01` [STRING -> UUID]"},
                    {"sum(i)", "'1.5'", "inconvertible value: `1.5` [STRING -> LONG]"},
                    {"min(i)", "'1.5'", "inconvertible value: `1.5` [STRING -> INT]"},
                    {"sum(l)", "'1.5'", "inconvertible value: `1.5` [STRING -> LONG]"},
                    {"first(ch)", "'1.5'", "inconvertible value: `1.5` [STRING -> CHAR]"},
                    {"sum(i)", "''", "inconvertible value: `` [STRING -> LONG]"},
                    {"first(ch)", "1.5", "fill value of type DOUBLE cannot fill column of type CHAR"},
            };
            for (String[] failure : failures) {
                assertFillCompileErrorOnAllShapes("SELECT ts, " + failure[0] + " FROM t_fv SAMPLE BY 1h FILL(" + failure[1] + ")", failure[1], failure[2]);
            }
            final String abcAsDouble = "inconvertible value: `abc` [STRING -> DOUBLE]";
            assertFillCompileErrorOnAllShapes("SELECT ts, sum(i), avg(d) FROM t_fv SAMPLE BY 1h FILL(0, 'abc')", "'abc'", abcAsDouble);
            assertFillCompileErrorOnAllShapes("SELECT ts, sum(i), avg(d) FROM t_fv SAMPLE BY 1h FILL(PREV, 'abc')", "'abc'", abcAsDouble);
            final String abcAsLong = "inconvertible value: `abc` [STRING -> LONG]";
            assertFillCompileErrorOnAllShapes("SELECT ts, sym, sum(i) FROM t_fv SAMPLE BY 1h FILL('abc')", "'abc'", abcAsLong);
            assertFillCompileErrorOnAllShapes("SELECT ts, sum(i) FROM t_fv SAMPLE BY 1h FILL(zz)", "zz");
            assertFillCompileErrorOnAllShapes("SELECT ts, sum(i) FROM t_fv SAMPLE BY 1h FILL(sum(i))", "sum");
            assertFillCompileError("SELECT ts, sum(i) FROM t_fv SAMPLE BY 1h FROM '2024-01-01' TO '2024-01-02' FILL('abc')", "'abc'", abcAsLong);
            assertFillCompileError("SELECT ts, sum(i) FROM t_fv SAMPLE BY (0+1)h FROM '2024-01-01' TO '2024-01-02' FILL('abc')", "'abc'", abcAsLong);
            // FILL(1.5) on an integer aggregate truncates, as INSERT does, and a DATE parses the text INSERT parses
            final String expected = """
                    ts\tsum\tmin\tsum1\tfirst
                    2024-01-01T00:00:00.000000Z\t1\t1\t1\t2024-01-01T00:00:00.000Z
                    2024-01-01T01:00:00.000000Z\t1\t1\t1\t2024-01-01T00:00:00.000Z
                    2024-01-01T02:00:00.000000Z\t3\t3\t3\t2024-01-03T00:00:00.000Z
                    """;
            final String sql = "SELECT ts, sum(i), min(i), sum(l), first(dt) FROM t_fv SAMPLE BY 1h FILL(1.5, 1.5, 1.5, '2024-01-01')";
            assertQuery(sql).noLeakCheck().timestamp("ts").noRandomAccess().returns(expected);
            assertQuery(sql.replace("SAMPLE BY 1h", "SAMPLE BY (0+1)h")).noLeakCheck().timestamp("ts").noRandomAccess().returns(expected);
            assertQuery(sql + " ALIGN TO FIRST OBSERVATION").noLeakCheck().timestamp("ts").noRandomAccess().returns(expected);
        });
    }

    @Test
    public void testFillValueMatchesInsertForEveryTypePair() throws Exception {
        // INSERT INTO t VALUES (<literal>) is the oracle: FILL(<literal>) on an aggregate of the
        // same type must store the same value, or fail at compile time where INSERT fails. A fill
        // must never fail while the cursor emits rows.
        final String[] types = {
                "BOOLEAN", "BYTE", "SHORT", "CHAR", "INT", "LONG", "DATE", "FLOAT", "DOUBLE",
                "STRING", "VARCHAR", "SYMBOL", "UUID", "IPv4", "LONG256",
                "GEOHASH(3b)", "GEOHASH(1c)", "GEOHASH(2c)", "GEOHASH(5c)", "GEOHASH(8c)", "DECIMAL(10,2)"
        };
        final String[] literals = {
                "0", "1", "-1", "127", "128", "-129", "300", "32_767", "32_768", "-32_769", "70_000",
                "2_147_483_647", "2_147_483_648", "-2_147_483_648", "5_000_000_000",
                "1.5", "-1.5", "127.5", "-128.5", "300.5", "32767.5", "-32768.5",
                "2147483647.5", "-2147483648.5", "1e300", "1e-50", "-0.0",
                "NULL::INT", "NULL::LONG", "NULL::DOUBLE", "NULL::STRING", "NULL::CHAR",
                // ::FLOAT follows PostgreSQL and yields DOUBLE; ::FLOAT4 yields FLOAT
                "1.5::FLOAT4", "127.5::FLOAT4", "(-128.5)::FLOAT4", "300.5::FLOAT4",
                "32767.5::FLOAT4", "(-32768.5)::FLOAT4", "2_147_483_647::FLOAT4", "(-2_147_483_648)::FLOAT4",
                "65::BYTE", "65::SHORT", "true",
                "'5'", "'a'", "'s'", "''", "'300'", "'1.5'", "'abc'", "'5'::VARCHAR", "'abc'::VARCHAR", "'abc'::SYMBOL",
                "'2024-01-05'", "'2024-01-05T00:00:00.000Z'", "'0x01'", "'1.2.3.4'", "'11111111-1111-1111-1111-111111111111'",
                "'2024-01-05T00:00:00.000000Z'::TIMESTAMP", "300_000::TIMESTAMP",
                "'2024-01-05T00:00:00.000000001Z'::TIMESTAMP_NS", "'2024-01-05'::DATE",
                "#s", "#sp", "'1.2.3.4'::IPv4", "'11111111-1111-1111-1111-111111111111'::UUID",
                "'0x01'::LONG256", "1.50m"
        };
        assertMemoryLeak(() -> {
            final StringSink mismatches = new StringSink();
            for (int t = 0; t < types.length; t++) {
                final String type = types[t];
                final String src = "fv_src_" + t;
                final String dst = "fv_dst_" + t;
                execute("CREATE TABLE " + src + " (v " + type + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO " + src + " (ts) VALUES ('2024-01-01T00:00:00.000000Z'), ('2024-01-01T02:00:00.000000Z')");
                execute("CREATE TABLE " + dst + " (v " + type + ")");
                // first(LONG256) resolves to first(LONG); sum keeps the LONG256 type.
                final String agg = "LONG256".equals(type) ? "sum(v)" : "first(v)";
                for (String literal : literals) {
                    final String fill = fillOutcome("SELECT ts, " + agg + " v FROM " + src + " SAMPLE BY 1h FILL(" + literal + ")");
                    final String insert = insertOutcome(dst, literal);
                    // INSERT's copier generator asserts on a pair it has no conversion for; FILL
                    // must reject such a pair at compile time.
                    final boolean isRejectedByBoth = "error".equals(fill) && "assertion".equals(insert);
                    if (!fill.equals(insert) && !isRejectedByBoth) {
                        mismatches.put(type).put(" <- ").put(literal)
                                .put(": fill=").put(fill).put(", insert=").put(insert).put('\n');
                    }
                }
            }
            // Deliberate or pre-existing deviations, none of them a run-time failure:
            // - INSERT stores a BYTE or a SHORT into CHAR as its code point; FILL reads SHORT -> CHAR
            //   the same way, but has no BYTE -> CHAR conversion.
            // - FILL rejects IPv4 -> STRING/VARCHAR and SYMBOL -> UUID, which INSERT converts.
            // - A NULL CHAR fills a NULL VARCHAR/SYMBOL; INSERT stores the NUL character.
            // - Empty GEOHASH strings go through the implicit cast factory and fill NULL; INSERT
            //   rejects them.
            // - INSERT mis-parses VARCHAR -> LONG256; FILL parses it as INSERT parses STRING.
            TestUtils.assertEquals("""
                    CHAR <- 65::BYTE: fill=error, insert=A
                    STRING <- '1.2.3.4'::IPv4: fill=error, insert=1.2.3.4
                    VARCHAR <- NULL::CHAR: fill=, insert=\\u0000
                    VARCHAR <- '1.2.3.4'::IPv4: fill=error, insert=1.2.3.4
                    SYMBOL <- NULL::CHAR: fill=, insert=\\u0000
                    UUID <- 'abc'::SYMBOL: fill=error, insert=
                    LONG256 <- '5'::VARCHAR: fill=0x05, insert=0x00
                    LONG256 <- 'abc'::VARCHAR: fill=0x0abc, insert=0x0c
                    GEOHASH(3b) <- '': fill=, insert=error
                    GEOHASH(1c) <- '': fill=, insert=error
                    GEOHASH(2c) <- '': fill=, insert=error
                    GEOHASH(5c) <- '': fill=, insert=error
                    GEOHASH(8c) <- '': fill=, insert=error
                    """, mismatches);
        });
    }

    @Test
    public void testFillValueMessagesAreShapeIndependent() throws Exception {
        assertMemoryLeak(() -> {
            createFillValueTable();
            assertFillCompileErrorOnAllShapes("SELECT ts, sum(i) FROM t_fv SAMPLE BY 1h FILL(true)", "true",
                    "fill value of type BOOLEAN cannot fill column of type LONG");
            assertFillCompileErrorOnAllShapes("SELECT ts, first(str) FROM t_fv SAMPLE BY 1h FILL(0)", "0",
                    "fill value of type INT cannot fill column of type STRING");
            assertFillCompileErrorOnAllShapes("SELECT ts, sum(i) FROM t_fv SAMPLE BY 1h FILL(rnd_int())", "rnd_int",
                    "fill value must be a constant expression");
            assertFillCompileErrorOnAllShapes("SELECT ts, sum(i) FROM t_fv SAMPLE BY 1h FILL(now())", "now",
                    "fill value must be a constant expression");
            bindVariableService.clear();
            bindVariableService.setStr(0, "5");
            assertFillCompileErrorOnAllShapes("SELECT ts, avg(d) FROM t_fv SAMPLE BY 1h FILL($1)", "$1",
                    "fill value must be a constant expression");
            assertFillCompileErrorOnAllShapes("SELECT ts, first(bo) FROM t_fv SAMPLE BY 1h FILL(NULL)", "NULL",
                    "fill value of type NULL cannot fill column of type BOOLEAN");
            assertFillCompileErrorOnAllShapes("SELECT ts, first(ts) FROM t_fv SAMPLE BY 1h FILL(0)", "0",
                    "Invalid fill value: '0'. Timestamp fill value must be in quotes. Example: '2019-01-01T00:00:00.000Z'");
        });
    }

    @Test
    public void testFillValueNarrowsDoubleToLong() throws Exception {
        // DOUBLE -> LONG has no implicit cast factory; the fill constant is folded with the same
        // rules INSERT applies, so 1.5 fills 1 instead of reaching DoubleFunction.getLong.
        assertQuery("SELECT ts, count() c FROM t_fv_dbl SAMPLE BY 1h FILL(1.5)")
                .ddl(
                        "CREATE TABLE t_fv_dbl (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                        "INSERT INTO t_fv_dbl VALUES ('2024-01-01T00:00:00.000000Z'), ('2024-01-01T02:00:00.000000Z')"
                )
                .timestamp("ts")
                .noRandomAccess()
                .returns("""
                        ts\tc
                        2024-01-01T00:00:00.000000Z\t1
                        2024-01-01T01:00:00.000000Z\t1
                        2024-01-01T02:00:00.000000Z\t1
                        """);
    }

    @Test
    public void testFillValueNarrowsDoubleToLongInBroadcast() throws Exception {
        // Broadcast FILL(1.5) over count() (LONG) and sum(DOUBLE): each slot is folded to its own type.
        assertQuery("SELECT ts, count() c, sum(d) s FROM t_fv_dbl_bc SAMPLE BY 1h FILL(1.5)")
                .ddl(
                        "CREATE TABLE t_fv_dbl_bc (d DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                        "INSERT INTO t_fv_dbl_bc VALUES (1.0, '2024-01-01T00:00:00.000000Z'), (3.0, '2024-01-01T02:00:00.000000Z')"
                )
                .timestamp("ts")
                .noRandomAccess()
                .returns("""
                        ts\tc\ts
                        2024-01-01T00:00:00.000000Z\t1\t1.0
                        2024-01-01T01:00:00.000000Z\t1\t1.5
                        2024-01-01T02:00:00.000000Z\t1\t3.0
                        """);
    }

    @Test
    public void testFillValueNarrowsDoubleToNarrowIntegers() throws Exception {
        // DOUBLE -> INT, SHORT and BYTE truncate toward zero, as INSERT does. first() keeps the
        // column type; max() over BYTE or SHORT returns INT.
        assertQuery("SELECT ts, first(i) i, first(s) s, first(b) b, first(i) ni, first(s) ns, first(b) nb FROM t_fv_d2n " +
                "SAMPLE BY 1h FILL(1.5, 1.5, 1.5, -1.5, -1.5, -1.5)")
                .ddl(
                        "CREATE TABLE t_fv_d2n (i INT, s SHORT, b BYTE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                        """
                                INSERT INTO t_fv_d2n VALUES
                                    (7, 7, 7, '2024-01-01T00:00:00.000000Z'),
                                    (7, 7, 7, '2024-01-01T02:00:00.000000Z')"""
                )
                .timestamp("ts")
                .noRandomAccess()
                .returns("""
                        ts\ti\ts\tb\tni\tns\tnb
                        2024-01-01T00:00:00.000000Z\t7\t7\t7\t7\t7\t7
                        2024-01-01T01:00:00.000000Z\t1\t1\t1\t-1\t-1\t-1
                        2024-01-01T02:00:00.000000Z\t7\t7\t7\t7\t7\t7
                        """);
    }

    @Test
    public void testFillValueRejectedForArrayAggregate() throws Exception {
        // first(array) returns DOUBLE[]. FirstArrayGroupByFunction omits
        // SAMPLE_BY_FILL_VALUE from getSampleByFlags(), so the GroupByUtils
        // flag-validation in assembleGroupByFunctions rejects FILL(VALUE) up
        // front - before SqlCodeGenerator's INT->ARRAY type-coercion path
        // would have produced "fill value of type INT cannot fill column of
        // type DOUBLE[]". Both messages reject the same query; the flag-based
        // one is the active rejection point on the array_agg branch because
        // SampleByBinder validates the FILL list against each aggregate.
        assertQuery("SELECT ts, first(a) FROM t_fv_arr SAMPLE BY 1m FILL(0)")
                .ddl("CREATE TABLE t_fv_arr (a DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY")
                .fails(52, "support for VALUE fill is not yet implemented [function=first(a), class=io.questdb.griffin.engine.functions.groupby.FirstArrayGroupByFunction]");
    }

    @Test
    public void testFillValueRejectedForArrayFromVarchar() throws Exception {
        // STRING text converts to an array through an implicit cast function; VARCHAR text has none, so the fill
        // rejects it at compile time instead of reading the VARCHAR as an array while the cursor emits rows.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_fv_arr_vc (a DOUBLE[], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t_fv_arr_vc VALUES (ARRAY[1.0], '2024-01-01T00:00:00.000000Z'), (ARRAY[2.0], '2024-01-01T02:00:00.000000Z')");
            final String sql = "SELECT ts, array_elem_sum(a) a FROM t_fv_arr_vc SAMPLE BY 1h FILL('{9.0}'::VARCHAR)";
            assertQuery(sql)
                    .noLeakCheck()
                    .fails(sql.indexOf("::"), "fill value of type VARCHAR cannot fill column of type DOUBLE[]");
            assertQuery("SELECT ts, array_elem_sum(a) a FROM t_fv_arr_vc SAMPLE BY 1h FILL('{9.0}')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\ta
                            2024-01-01T00:00:00.000000Z\t[1.0]
                            2024-01-01T01:00:00.000000Z\t[9.0]
                            2024-01-01T02:00:00.000000Z\t[2.0]
                            """);
        });
    }

    @Test
    public void testFillValueRejectedForBindVariable() throws Exception {
        // A bind variable is not a constant, whatever its type; the type check must not run first
        // and report a type mismatch instead.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_fv_bind (f FLOAT, dt DATE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            bindVariableService.clear();
            bindVariableService.setDouble(0, 1.5);
            String sql = "SELECT ts, count() c FROM t_fv_bind SAMPLE BY 1h FILL($1)";
            assertQuery(sql).noLeakCheck().fails(sql.indexOf("$1"), "fill value must be a constant expression");

            bindVariableService.clear();
            bindVariableService.setDouble("v", 1.5);
            sql = "SELECT ts, max(f) m FROM t_fv_bind SAMPLE BY 1h FILL(:v)";
            assertQuery(sql).noLeakCheck().fails(sql.indexOf(":v"), "fill value must be a constant expression");

            bindVariableService.clear();
            bindVariableService.setTimestamp(0, 300_000);
            sql = "SELECT ts, first(dt) d FROM t_fv_bind SAMPLE BY 1h FILL($1)";
            assertQuery(sql).noLeakCheck().fails(sql.indexOf("$1"), "fill value must be a constant expression");

            // unbound
            bindVariableService.clear();
            sql = "SELECT ts, count() c FROM t_fv_bind SAMPLE BY 1h FILL($1)";
            assertQuery(sql).noLeakCheck().fails(sql.indexOf("$1"), "fill value must be a constant expression");
        });
    }

    @Test
    public void testFillValueRejectedForByteToChar() throws Exception {
        // INSERT has no BYTE -> CHAR conversion to mirror, so the pair is rejected at compile time.
        String sql = "SELECT ts, first(c) c FROM t_fv_b2c SAMPLE BY 1h FILL(65::BYTE)";
        assertQuery(sql)
                .ddl("CREATE TABLE t_fv_b2c (c CHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY")
                .fails(sql.indexOf("65::BYTE") + 2, "fill value of type BYTE cannot fill column of type CHAR");
    }

    @Test
    public void testFillValueRejectedForGeoHashAggregate() throws Exception {
        // first(geohash) returns GEOHASH; no INT -> GEOHASH implicit cast exists.
        assertQuery("SELECT ts, first(g) FROM t_fv_geo SAMPLE BY 1m FILL(0)")
                .ddl("CREATE TABLE t_fv_geo (g GEOHASH(5c), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY")
                .fails(52, "fill value of type INT cannot fill column of type GEOHASH(5c)");
    }

    @Test
    public void testFillValueRejectedForIPv4Aggregate() throws Exception {
        // first(ipv4) returns IPv4; no INT -> IPv4 implicit cast exists, and IntFunction.getIPv4
        // throws UnsupportedOperationException at runtime.
        assertQuery("SELECT ts, first(ip) FROM t_fv_ip SAMPLE BY 1m FILL(0)")
                .ddl("CREATE TABLE t_fv_ip (ip IPv4, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY")
                .fails(52, "fill value of type INT cannot fill column of type IPv4");
    }

    @Test
    public void testFillValueRejectedForInconvertibleValue() throws Exception {
        // INSERT rejects these values with the same messages; the fill rejects them at compile
        // time, pointing at the literal.
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t_fv_bad (
                        b BYTE, s SHORT, i INT, l LONG, f FLOAT, dt DATE, g GEOHASH(1c), ip IPv4, ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            assertInconvertibleFill("first(b)", "300", "inconvertible value: 300 [INT -> BYTE]");
            assertInconvertibleFill("first(s)", "70_000", "inconvertible value: 70000 [INT -> SHORT]");
            assertInconvertibleFill("first(b)", "300.5", "inconvertible value: 300.5 [DOUBLE -> BYTE]");
            assertInconvertibleFill("first(s)", "40000.5", "inconvertible value: 40000.5 [DOUBLE -> SHORT]");
            assertInconvertibleFill("first(i)", "1e300", "inconvertible value: 1.0E300 [DOUBLE -> INT]");
            assertInconvertibleFill("first(b)", "'300'", "inconvertible value: `300` [STRING -> BYTE]");
            assertInconvertibleFill("first(l)", "'abc'", "inconvertible value: `abc` [STRING -> LONG]");
            assertInconvertibleFill("first(f)", "1e300", "inconvertible value: 1.0E300 [DOUBLE -> FLOAT]");
            assertInconvertibleFill("first(dt)", "'a'", "inconvertible value: a [CHAR -> DATE]");
            assertInconvertibleFill("first(dt)", "'abc'", "inconvertible value: `abc` [STRING -> DATE]");
            assertInconvertibleFill("first(g)", "'a'", "inconvertible value: a [CHAR -> GEOHASH(1c)]");
            assertInconvertibleFill("first(ip)", "'1.2.3'", "invalid IPv4 format: 1.2.3");
            // a FLOAT is range-checked before truncation, as INSERT does; the error points at ::
            final String sql = "SELECT ts, first(s) v FROM t_fv_bad SAMPLE BY 1h FILL(32767.5::FLOAT4)";
            assertQuery(sql).noLeakCheck().fails(sql.indexOf("::"), "inconvertible value: 32767.5 [FLOAT -> SHORT]");
        });
    }

    @Test
    public void testFillValueRejectedForLong256Aggregate() throws Exception {
        // sum(long256) returns LONG256; no INT -> LONG256 implicit cast exists.
        assertQuery("SELECT ts, sum(l) FROM t_fv_l256 SAMPLE BY 1m FILL(0)")
                .ddl("CREATE TABLE t_fv_l256 (l LONG256, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY")
                .fails(51, "fill value of type INT cannot fill column of type LONG256");
    }

    @Test
    public void testFillValueRejectedForNonConstantNeedingConversion() throws Exception {
        // current_user() is deterministic but not a constant, so a fill that needs converting
        // cannot fold it.
        String sql = "SELECT ts, first(b) b FROM t_fv_nc SAMPLE BY 1h FILL(current_user())";
        assertQuery(sql)
                .ddl("CREATE TABLE t_fv_nc (b BYTE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY")
                .fails(sql.indexOf("current_user()"), "fill value must be a constant expression");
    }

    @Test
    public void testFillValueRejectedForOutOfRangeLongToInt() throws Exception {
        // Same range check INSERT applies when narrowing LONG -> INT.
        assertQuery("SELECT ts, max(i) m FROM t_fv_l2i SAMPLE BY 1m FILL(9_223_372_036_854_775_807)")
                .ddl("CREATE TABLE t_fv_l2i (i INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY")
                .fails(52, "inconvertible value: 9223372036854775807 [LONG -> INT]");
    }

    @Test
    public void testFillValueRejectedForStringAggregate() throws Exception {
        // first(string) returns STRING; no INT -> STRING implicit cast exists.
        assertQuery("SELECT ts, first(s) FROM t_fv_str SAMPLE BY 1m FILL(0)")
                .ddl("CREATE TABLE t_fv_str (s STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY")
                .fails(52, "fill value of type INT cannot fill column of type STRING");
    }

    @Test
    public void testFillValueRejectedForUuidAggregate() throws Exception {
        // first(uuid) returns UUID; no INT -> UUID implicit cast exists.
        assertQuery("SELECT ts, first(u) FROM t_fv_uuid SAMPLE BY 1m FILL(0)")
                .ddl("CREATE TABLE t_fv_uuid (u UUID, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY")
                .fails(53, "fill value of type INT cannot fill column of type UUID");
    }

    @Test
    public void testFillValueSameOnBothShapes() throws Exception {
        assertMemoryLeak(() -> {
            createFillValueTable();
            final String[][] cases = {
                    {"sum(i)", "-1"}, {"sum(i)", "'1'"}, {"sum(i)", "1 + 1"}, {"sum(i)", "NaN"}, {"sum(i)", "null::int"},
                    {"avg(d)", "'1.5'"}, {"avg(d)", "-0.5"}, {"avg(d)", "length('ab')"}, {"max(f)", "'2.5'"},
                    {"first(ip)", "'1.1.1.1'"}, {"first(ip)", "NULL"}, {"first(dt)", "0"}, {"first(dt)", "'2024-01-01'::date"},
                    {"first(dt)", "NULL"}, {"first(ch)", "'z'"}, {"first(str)", "'q'"}, {"first(str)", "NULL"},
                    {"first(vc)", "'q'"}, {"first(vc)", "NULL"}, {"first(sym)", "'q'"}, {"first(sym)", "NULL"},
                    {"first(bo)", "true"}, {"first(u)", "'11111111-1111-1111-1111-111111111111'"}, {"first(u)", "NULL"},
                    {"first(dec)", "1 + 1"}, {"first(dec)", "'1.5'"}, {"first(dec)", "1.5m"}, {"first(dec)", "NULL"},
                    {"first(ts)", "'2024-01-01T00:00:00.000Z'"}, {"first(tn)", "'2024-01-01T00:00:00.000000001Z'"},
                    {"sum(i), avg(d)", "NULL, '7'"}, {"sum(i), first(str)", "-1, 'q'"}
            };
            final StringSink bucket = new StringSink();
            for (String[] c : cases) {
                final String sql = "SELECT ts, " + c[0] + " FROM t_fv SAMPLE BY %s FILL(" + c[1] + ")";
                printSql(String.format(sql, "1h"), bucket);
                printSql(String.format(sql, "(0+1)h"));
                TestUtils.assertEquals(sql, bucket, sink);
            }
            assertQuery("SELECT ts, first(tn), first(str) FROM t_fv SAMPLE BY (0+1)h FILL('2024-01-01T00:00:00.000000001Z', 'q')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tfirst\tfirst1
                            2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000001Z\tx
                            2024-01-01T01:00:00.000000Z\t2024-01-01T00:00:00.000000001Z\tq
                            2024-01-01T02:00:00.000000Z\t2024-01-03T00:00:00.000000001Z\tz
                            """);
        });
    }

    @Test
    public void testFillValueDecimalWidthsAndOverflow() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t_fv_dec_w (
                        d8 DECIMAL(2,1),
                        d16 DECIMAL(4,1),
                        d32 DECIMAL(9,2),
                        d64 DECIMAL(18,2),
                        d128 DECIMAL(38,2),
                        d256 DECIMAL(76,2),
                        ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY""");
            execute("""
                    INSERT INTO t_fv_dec_w VALUES
                    (1.1m, 12.3m, 1234.56m, 1234567890.12m, 12345678901234567890.12m, 1234567890123456789012345678901234567890.12m, '2024-01-01T00:00:00.000000Z'),
                    (2.2m, 23.4m, 2345.67m, 2345678901.23m, 23456789012345678901.23m, 2345678901234567890123456789012345678901.23m, '2024-01-01T02:00:00.000000Z')
                    """);

            // Negative DECIMAL128 -> DECIMAL256 exercises two's-complement sign extension;
            // all 6 widths are exercised as both source and target decimal types.
            assertQuery("""
                    SELECT ts, first(d8), first(d16), first(d32), first(d64), first(d128), first(d256)
                    FROM t_fv_dec_w
                    SAMPLE BY 1h FILL(
                        (-1.5m)::DECIMAL(2,1),
                        (-12.5m)::DECIMAL(4,1),
                        (-123.45m)::DECIMAL(9,2),
                        (-123456789.01m)::DECIMAL(18,2),
                        (-98765432109876543210.5m)::DECIMAL(25,1),
                        (-98765432109876543210.5m)::DECIMAL(25,1)
                    )""")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tfirst\tfirst1\tfirst2\tfirst3\tfirst4\tfirst5
                            2024-01-01T00:00:00.000000Z\t1.1\t12.3\t1234.56\t1234567890.12\t12345678901234567890.12\t1234567890123456789012345678901234567890.12
                            2024-01-01T01:00:00.000000Z\t-1.5\t-12.5\t-123.45\t-123456789.01\t-98765432109876543210.50\t-98765432109876543210.50
                            2024-01-01T02:00:00.000000Z\t2.2\t23.4\t2345.67\t2345678901.23\t23456789012345678901.23\t2345678901234567890123456789012345678901.23
                            """);

            // DECIMAL256 source -> DECIMAL256 target, VARCHAR/STRING -> DECIMAL, NULL typed constants, integer -> DECIMAL.
            assertQuery("""
                    SELECT ts, first(d8), first(d32), first(d64), first(d128), first(d256)
                    FROM t_fv_dec_w
                    SAMPLE BY 1h FILL(
                        NULL::DECIMAL(2,1),
                        '42.5'::VARCHAR,
                        7,
                        'NaN'::VARCHAR,
                        (-1000000000000000000000000000000000000000.25m)::DECIMAL(45,2)
                    )""")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tfirst\tfirst1\tfirst2\tfirst3\tfirst4
                            2024-01-01T00:00:00.000000Z\t1.1\t1234.56\t1234567890.12\t12345678901234567890.12\t1234567890123456789012345678901234567890.12
                            2024-01-01T01:00:00.000000Z\t\t42.50\t7.00\t\t-1000000000000000000000000000000000000000.25
                            2024-01-01T02:00:00.000000Z\t2.2\t2345.67\t2345678901.23\t23456789012345678901.23\t2345678901234567890123456789012345678901.23
                            """);

            // Overflow and parse failures across integer, string, varchar, and decimal rescale/precision.
            String sql = "SELECT ts, first(d8) FROM t_fv_dec_w SAMPLE BY 1h FILL(10)";
            assertQuery(sql).noLeakCheck().fails(sql.indexOf("10"), "inconvertible value: 10 [INT -> DECIMAL(2,1)]");

            sql = "SELECT ts, first(d8) FROM t_fv_dec_w SAMPLE BY 1h FILL('abc'::VARCHAR)";
            assertQuery(sql).noLeakCheck().fails(sql.indexOf("::"), "inconvertible value: `abc` [VARCHAR -> DECIMAL(2,1)]");

            sql = "SELECT ts, first(d8) FROM t_fv_dec_w SAMPLE BY 1h FILL(12.3m)";
            assertQuery(sql).noLeakCheck().fails(sql.indexOf("12.3m"), "inconvertible value: 12.3 [DECIMAL(3,1) -> DECIMAL(2,1)]");

            sql = "SELECT ts, first(d8) FROM t_fv_dec_w SAMPLE BY 1h FILL(1.23m)";
            assertQuery(sql).noLeakCheck().fails(sql.indexOf("1.23m"), "inconvertible value: 1.23 [DECIMAL(3,2) -> DECIMAL(2,1)]");
        });
    }

    @Test
    public void testFillValueStringCastsToDecimalAggregate() throws Exception {
        // STRING -> DECIMAL implicit cast exists via CastStrToDecimalFunctionFactory.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_fv_dec_s (d DECIMAL(10,2), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t_fv_dec_s VALUES (1.5::DECIMAL(10,2), 0), (2.5::DECIMAL(10,2), 300_000_000)");
            execute("CREATE TABLE t_fv_dec_s_out AS (SELECT ts, avg(d) AS avg FROM t_fv_dec_s SAMPLE BY 1m FILL('1.5'))");
        });
    }

    @Test
    public void testFillValueUuidStringValidatedOnBothShapes() throws Exception {
        assertMemoryLeak(() -> {
            createFillValueTable();
            assertFillCompileErrorOnAllShapes("SELECT ts, first(u) FROM t_fv SAMPLE BY 1h FILL('not-a-uuid')", "'not-a-uuid'",
                    "inconvertible value: `not-a-uuid` [STRING -> UUID]");
            assertFillCompileErrorOnAllShapes("SELECT ts, first(u) FROM t_fv SAMPLE BY 1h FILL('1.1.1.1')", "'1.1.1.1'",
                    "inconvertible value: `1.1.1.1` [STRING -> UUID]");
            final String expected = """
                    ts\tfirst
                    2024-01-01T00:00:00.000000Z\t11111111-1111-1111-1111-111111111111
                    2024-01-01T01:00:00.000000Z\t22222222-2222-2222-2222-222222222222
                    2024-01-01T02:00:00.000000Z\t33333333-3333-3333-3333-333333333333
                    """;
            assertQuery("SELECT ts, first(u) FROM t_fv SAMPLE BY 1h FILL('22222222-2222-2222-2222-222222222222')")
                    .noLeakCheck().timestamp("ts").noRandomAccess().returns(expected);
            assertQuery("SELECT ts, first(u) FROM t_fv SAMPLE BY (0+1)h FILL('22222222-2222-2222-2222-222222222222')")
                    .noLeakCheck().timestamp("ts").noRandomAccess().returns(expected);
            assertFillCompileErrorOnAllShapes("SELECT ts, first(u) FROM t_fv SAMPLE BY 1h FILL('not-a-uuid'::VARCHAR)", "::",
                    "inconvertible value: `not-a-uuid` [STRING -> UUID]");
            assertQuery("SELECT ts, first(u) FROM t_fv SAMPLE BY 1h FILL('22222222-2222-2222-2222-222222222222'::VARCHAR)")
                    .noLeakCheck().timestamp("ts").noRandomAccess().returns(expected);
        });
    }

    @Test
    public void testFillValueWithSumMinusConstantOverFill() throws Exception {
        // AggregateRewrite would normally split sum(c - K) into sum(c) -
        // count(*) * K when K is an integer constant. Under SAMPLE BY FILL the rewrite
        // is unsafe: the per-aggregate FILL value would land on both inner aggregates
        // and the outer arithmetic would yield v - v * K instead of the user-visible
        // v. The optimiser therefore suppresses the rewrite when any FILL is set (see
        // testFillValueAppliesAfterAggregateArithmetic for the multiplicative form).
        // This test pins the no-rewrite plan and verifies the data path still produces
        // the expected fill rows when the inner aggregate computes sum(c - 1000)
        // directly. FILL(0) hides the bug because 0 propagates correctly through any
        // arithmetic; the multiplicative companion in the FillNullValue test class
        // catches the case where FILL(42) does not.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_fv_sum_minus (c SHORT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t_fv_sum_minus VALUES (10::SHORT, '2024-01-01T00:00:00.000000Z'), (20::SHORT, '2024-01-01T03:00:00.000000Z')");
            assertQuery("SELECT sum(c - 1000) AS s, ts FROM t_fv_sum_minus SAMPLE BY 1h FILL(0) ALIGN TO CALENDAR")
                    .timestamp("ts")
                    .noRandomAccess()
                    .withBatchPlan("""
                            -------------------------------------------------------
                            | Id | Operation           | Table          | Workers |
                            -------------------------------------------------------
                            |  0 | Projection          |                |       1 |
                            |  1 | └─Fill              |                |       1 |
                            |  2 |   └─Stream Group By |                |       1 |
                            |  3 |     └─Table Scan    | t_fv_sum_minus |       1 |
                            -------------------------------------------------------
                            
                              0 - columns: [s, ts]
                              1 - stride: 1h
                                  fill: [0]
                              2 - keys: [timestamp_floor_utc('1h', ts, null, '00:00', null) AS ts]
                                  values: [sum(c - 1000) AS s]
                            
                            Note
                              - output ordered by ts
                            """)
                    .withPlan("""
                            SelectedRecord
                                Sample By Fill
                                  stride: '1h'
                                  fill: value
                                    Async Stream Group By workers: 1
                                      keys: [ts]
                                      keyFunctions: [timestamp_floor_utc('1h',ts)]
                                      values: [sum(c-1000)]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t_fv_sum_minus
                            """)
                    .returns("""
                            s\tts
                            -990\t2024-01-01T00:00:00.000000Z
                            0\t2024-01-01T01:00:00.000000Z
                            0\t2024-01-01T02:00:00.000000Z
                            -980\t2024-01-01T03:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testFillValueWithSumPlusConstantOverFill() throws Exception {
        // Companion to testFillValueWithSumMinusConstantOverFill for the '+' branch:
        // sum(c + K) would split to sum(c) + count(*) * K but the rewrite is suppressed
        // under SAMPLE BY FILL for the same reason. See testFillValueAppliesAfter-
        // AggregateArithmetic for the value-propagation case.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_fv_sum_plus (c SHORT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t_fv_sum_plus VALUES (10::SHORT, '2024-01-01T00:00:00.000000Z'), (20::SHORT, '2024-01-01T03:00:00.000000Z')");
            assertQuery("SELECT sum(c + 1000) AS s, ts FROM t_fv_sum_plus SAMPLE BY 1h FILL(0) ALIGN TO CALENDAR")
                    .timestamp("ts")
                    .noRandomAccess()
                    .withBatchPlan("""
                            ------------------------------------------------------
                            | Id | Operation           | Table         | Workers |
                            ------------------------------------------------------
                            |  0 | Projection          |               |       1 |
                            |  1 | └─Fill              |               |       1 |
                            |  2 |   └─Stream Group By |               |       1 |
                            |  3 |     └─Table Scan    | t_fv_sum_plus |       1 |
                            ------------------------------------------------------
                            
                              0 - columns: [s, ts]
                              1 - stride: 1h
                                  fill: [0]
                              2 - keys: [timestamp_floor_utc('1h', ts, null, '00:00', null) AS ts]
                                  values: [sum(c + 1000) AS s]
                            
                            Note
                              - output ordered by ts
                            """)
                    .withPlan("""
                            SelectedRecord
                                Sample By Fill
                                  stride: '1h'
                                  fill: value
                                    Async Stream Group By workers: 1
                                      keys: [ts]
                                      keyFunctions: [timestamp_floor_utc('1h',ts)]
                                      values: [sum(c+1000)]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t_fv_sum_plus
                            """)
                    .returns("""
                            s\tts
                            1010\t2024-01-01T00:00:00.000000Z
                            0\t2024-01-01T01:00:00.000000Z
                            0\t2024-01-01T02:00:00.000000Z
                            1020\t2024-01-01T03:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testFillValueWithSumTimesConstantOverFill() throws Exception {
        // Companion for the '*' branch: sum(c * K) would lift the multiplier outside
        // as sum(c) * K, but the rewrite is suppressed under SAMPLE BY FILL because
        // the FILL value would multiply through K in empty buckets. The matching
        // value-propagation test in SampleByFillNullValueTest
        // (testFillValueAppliesAfterAggregateArithmetic) pins FILL(42) -> 42 in
        // empty buckets, not 42 * K.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_fv_sum_mul (c SHORT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t_fv_sum_mul VALUES (10::SHORT, '2024-01-01T00:00:00.000000Z'), (20::SHORT, '2024-01-01T03:00:00.000000Z')");
            assertQuery("SELECT sum(c * 1000) AS s, ts FROM t_fv_sum_mul SAMPLE BY 1h FILL(0) ALIGN TO CALENDAR")
                    .timestamp("ts")
                    .noRandomAccess()
                    .withBatchPlan("""
                            -----------------------------------------------------
                            | Id | Operation           | Table        | Workers |
                            -----------------------------------------------------
                            |  0 | Projection          |              |       1 |
                            |  1 | └─Fill              |              |       1 |
                            |  2 |   └─Stream Group By |              |       1 |
                            |  3 |     └─Table Scan    | t_fv_sum_mul |       1 |
                            -----------------------------------------------------
                            
                              0 - columns: [s, ts]
                              1 - stride: 1h
                                  fill: [0]
                              2 - keys: [timestamp_floor_utc('1h', ts, null, '00:00', null) AS ts]
                                  values: [sum(c * 1000) AS s]
                            
                            Note
                              - output ordered by ts
                            """)
                    .withPlan("""
                            SelectedRecord
                                Sample By Fill
                                  stride: '1h'
                                  fill: value
                                    Async Stream Group By workers: 1
                                      keys: [ts]
                                      keyFunctions: [timestamp_floor_utc('1h',ts)]
                                      values: [sum(c*1000)]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t_fv_sum_mul
                            """)
                    .returns("""
                            s\tts
                            10000\t2024-01-01T00:00:00.000000Z
                            0\t2024-01-01T01:00:00.000000Z
                            0\t2024-01-01T02:00:00.000000Z
                            20000\t2024-01-01T03:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testFillWithOffsetAndTimezoneAcrossDst() throws Exception {
        assertMemoryLeak(() -> {
            // Sub-day stride with ALIGN TO CALENDAR + TIME ZONE + WITH OFFSET
            // across Europe/Riga's DST fall-back (2021-10-31 04:00 local clocks
            // go back to 03:00 local). The offset shifts the bucket grid, the
            // timezone adjusts wall-clock buckets, and the fill cursor must
            // produce the expected fill rows without double-applying the offset.
            execute("CREATE TABLE z (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO z VALUES " +
                    "(1.0, '2021-10-31T00:00:00.000000Z')," +
                    "(5.0, '2021-10-31T04:00:00.000000Z')");
            // Buckets are 1h aligned to Riga calendar with a 30-minute offset.
            // Data exists at 00:00Z and 04:00Z; the gap buckets between them
            // are filled with NULL. The query must terminate (no infinite loop
            // under DST fall-back) and return a monotonic, non-overlapping
            // bucket sequence.
            try (
                    RecordCursorFactory factory = select(
                            "SELECT ts, sum(val) FROM z SAMPLE BY 1h FILL(NULL) " +
                                    "ALIGN TO CALENDAR TIME ZONE 'Europe/Riga' WITH OFFSET '00:30'"
                    );
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                long prevTs = Long.MIN_VALUE;
                int rowCount = 0;
                while (cursor.hasNext()) {
                    final Record record = cursor.getRecord();
                    final long ts = record.getTimestamp(0);
                    Assert.assertTrue("bucket sequence not monotonic at row " + rowCount, ts > prevTs);
                    prevTs = ts;
                    rowCount++;
                    // Bounded sanity: even with DST fall-back the output cannot
                    // exceed a handful of buckets in this narrow data range.
                    Assert.assertTrue("runaway fill emission at row " + rowCount, rowCount < 32);
                }
                // At least one row must be emitted (the real data bucket for
                // 00:00Z) and one NULL fill bucket between the two data points.
                Assert.assertTrue("expected multiple buckets, got " + rowCount, rowCount >= 2);
            }
        });
    }

    @Test
    public void testFillWithOffsetAndTimezoneAcrossDstSpringForward() throws Exception {
        assertMemoryLeak(() -> {
            // Spring-forward companion to testFillWithOffsetAndTimezoneAcrossDst.
            // Europe/Riga spring-forward fires on 2021-03-28 at 03:00 local:
            // clocks jump from 03:00 EET to 04:00 EEST, so local times 03:00..03:59
            // do not exist on that date. The UTC grid is linear and continuous --
            // timestamp_floor_utc emits buckets at every UTC hour boundary (plus the
            // 30-minute offset) regardless of the wall-clock discontinuity, so the
            // test invariant is that the bucket sequence is strictly monotonic in
            // UTC with no duplicate or extra bucket at the transition instant. The
            // query must terminate (no infinite loop under DST spring-forward) and
            // fill the gap between the pre- and post-transition data rows with
            // NULLs.
            execute("CREATE TABLE z (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            // 00:00Z = 02:00 EET pre-transition; 04:00Z = 07:00 EEST post-transition.
            execute("INSERT INTO z VALUES " +
                    "(1.0, '2021-03-28T00:00:00.000000Z')," +
                    "(5.0, '2021-03-28T04:00:00.000000Z')");
            // Buckets land at UTC :30 boundaries because of the 30-minute offset.
            // Between the pre- and post-transition data rows (UTC 23:30 and 03:30)
            // the cursor emits three NULL fills. No bucket corresponds to 03:xx EET
            // wall-clock time because that hour does not exist; but the UTC
            // grid is unaffected.
            assertQuery("SELECT ts, sum(val) FROM z SAMPLE BY 1h FILL(NULL) " +
                    "ALIGN TO CALENDAR TIME ZONE 'Europe/Riga' WITH OFFSET '00:30'")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2021-03-27T23:30:00.000000Z\t1.0
                            2021-03-28T00:30:00.000000Z\tnull
                            2021-03-28T01:30:00.000000Z\tnull
                            2021-03-28T02:30:00.000000Z\tnull
                            2021-03-28T03:30:00.000000Z\t5.0
                            """);
        });
    }

    @Test
    public void testRoutingAlignToFirstObservationFillsAboveSampleBy() throws Exception {
        assertMemoryLeak(() -> {
            // ALIGN TO FIRST OBSERVATION keeps the Sample By cursor, because
            // timestamp_floor_utc cannot express observation-anchored buckets;
            // the unified fill cursor fills its gaps.
            execute("CREATE TABLE x (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertQuery("SELECT first(val) FROM x SAMPLE BY 1h FILL(NULL) ALIGN TO FIRST OBSERVATION")
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |  1 | └─Fill           |       |       1 |
                            |  2 |   └─Sample By    |       |       1 |
                            |  3 |     └─Table Scan | x     |       1 |
                            -------------------------------------------
                            
                              0 - columns: [first]
                              1 - stride: 1h
                                  fill: [NULL]
                              2 - stride: 1h
                                  keys: [ts]
                                  values: [first(val)]
                                  align: first observation
                            """)
                    .assertsPlan("""
                            SelectedRecord
                                Sample By Fill
                                  stride: '1h'
                                  fill: null
                                    Sample By
                                      fill: none
                                      values: [first(val)]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: x
                            """);
        });
    }

    @Test
    public void testRoutingFillLinearStaysOnInterpolatePath() throws Exception {
        assertMemoryLeak(() -> {
            // FILL(LINEAR) needs forward-looking interpolation that the streaming
            // fast path cannot provide, so SampleByFactoryGenerator keeps it off
            // that path. The plan must show "Sample By" without the "Fill" suffix.
            execute("CREATE TABLE x (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            assertQuery("SELECT first(val) FROM x SAMPLE BY 1h FILL(LINEAR) ALIGN TO CALENDAR")
                    .noLeakCheck()
                    .withBatchPlan("""
                            -----------------------------------------
                            | Id | Operation      | Table | Workers |
                            -----------------------------------------
                            |  0 | Fill           |       |       1 |
                            |  1 | └─Sample By    |       |       1 |
                            |  2 |   └─Table Scan | x     |       1 |
                            -----------------------------------------
                            
                              0 - fill: [LINEAR]
                              1 - stride: 1h
                                  keys: []
                                  values: [first(val)]
                                  align: calendar
                                  offset: '00:00'
                            """)
                    .assertsPlan("""
                            Sample By
                              fill: linear
                                Async Stream Group By workers: 1
                                  keys: [__sample_by_bucket]
                                  keyFunctions: [timestamp_floor('hour',ts)]
                                  values: [first(val)]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: x
                            """);
        });
    }

    @Test
    public void testRoutingFromBindVariableKeepsSampleByCursor() throws Exception {
        assertMemoryLeak(() -> {
            // A bind variable as the FROM lower bound keeps the Sample By cursor
            // (GroupingPlan.isSampleByCursorRequired); the unified fill cursor fills it.
            execute("CREATE TABLE x (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO x VALUES " +
                    "(1.0, '2024-01-01T00:00:00.000000Z')," +
                    "(3.0, '2024-01-01T02:00:00.000000Z')");
            bindVariableService.clear();
            // 2024-01-01T00:00:00Z expressed as microseconds since epoch.
            bindVariableService.setTimestamp("lowerBound", 1_704_067_200_000_000L);
            // The query's correct output is the same regardless of which cursor
            // path executes it. If a future refactor routed bind-var FROM through
            // the fast path and broke it, this test would catch the regression.
            assertQuery("SELECT first(val), ts FROM x SAMPLE BY 1h FROM :lowerBound TO '2024-01-01T03:00:00.000000Z' FILL(NULL)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            first\tts
                            1.0\t2024-01-01T00:00:00.000000Z
                            null\t2024-01-01T01:00:00.000000Z
                            3.0\t2024-01-01T02:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testSampleByGroupingSetsEmptyLinearFillRejectedCleanly() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            String sql = "SELECT ts, sum(val) FROM x SAMPLE BY 1d GROUPING SETS (()) FILL(LINEAR)";
            assertExceptionNoLeakCheck(sql, sql.indexOf("LINEAR"),
                    "FILL(PREV) and FILL(LINEAR) are not supported with ROLLUP, CUBE, or GROUPING SETS");
        });
    }

    @Test
    public void testSampleByGroupingSetsEmptyNullFill() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO x VALUES (1.0, '2024-01-01T01:00:00.000000Z'), " +
                    "(3.0, '2024-01-03T01:00:00.000000Z')");
            assertQuery("SELECT ts, sum(val) FROM x SAMPLE BY 1d GROUPING SETS (()) FILL(NULL)")
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("ts\tsum\n" +
                            "2024-01-01T00:00:00.000000Z\t1.0\n" +
                            "2024-01-02T00:00:00.000000Z\tnull\n" +
                            "2024-01-03T00:00:00.000000Z\t3.0\n");
        });
    }

    @Test
    public void testSetOpExceptWithFillNull() throws Exception {
        // Smoke test: SAMPLE BY FILL(NULL) under EXCEPT should not crash and
        // should leave the fill cursor's per-key bucket grid intact on each
        // side of the set operation.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (city STRING, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute(
                    "INSERT INTO t VALUES " +
                            "('London', 10.0, '2024-01-01T00:00:00.000000Z'), " +
                            "('London', 20.0, '2024-01-01T02:00:00.000000Z'), " +
                            "('Paris', 10.0, '2024-01-01T00:00:00.000000Z'), " +
                            "('Paris', 40.0, '2024-01-01T03:00:00.000000Z')"
            );
            // London side: 00:00=10, 01:00=null, 02:00=20.
            // Paris side: 00:00=10, 01:00=null, 02:00=null, 03:00=40.
            // EXCEPT (set difference): rows in London not in Paris.
            // 00:00/10 matches; 01:00/null matches (NULL == NULL in EXCEPT).
            // Remaining: 02:00/20.
            assertQuery("(SELECT ts, sum(val) FROM t WHERE city='London' " +
                    "SAMPLE BY 1h FILL(NULL) ALIGN TO CALENDAR) " +
                    "EXCEPT " +
                    "(SELECT ts, sum(val) FROM t WHERE city='Paris' " +
                    "SAMPLE BY 1h FILL(NULL) ALIGN TO CALENDAR)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-01-01T02:00:00.000000Z\t20.0
                            """);
        });
    }

    @Test
    public void testSetOpIntersectWithFillNull() throws Exception {
        // Smoke test: SAMPLE BY FILL(NULL) under INTERSECT. Common rows
        // include NULL-fill buckets where both sides have a gap at the same
        // timestamp.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (city STRING, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute(
                    "INSERT INTO t VALUES " +
                            "('London', 10.0, '2024-01-01T00:00:00.000000Z'), " +
                            "('London', 20.0, '2024-01-01T02:00:00.000000Z'), " +
                            "('Paris', 10.0, '2024-01-01T00:00:00.000000Z'), " +
                            "('Paris', 30.0, '2024-01-01T02:00:00.000000Z')"
            );
            // London buckets: 00:00=10, 01:00=null, 02:00=20.
            // Paris buckets: 00:00=10, 01:00=null, 02:00=30.
            // INTERSECT (set intersection, dedup): rows present on both sides.
            // 00:00/10 and 01:00/null match; 02:00 differs (20 vs 30).
            assertQuery("(SELECT ts, sum(val) FROM t WHERE city='London' " +
                    "SAMPLE BY 1h FILL(NULL) ALIGN TO CALENDAR) " +
                    "INTERSECT " +
                    "(SELECT ts, sum(val) FROM t WHERE city='Paris' " +
                    "SAMPLE BY 1h FILL(NULL) ALIGN TO CALENDAR)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-01-01T00:00:00.000000Z\t10.0
                            2024-01-01T01:00:00.000000Z\tnull
                            """);
        });
    }

    @Test
    public void testSetOpUnionAllWithFillNull() throws Exception {
        // Smoke test: SAMPLE BY FILL(NULL) under UNION ALL emits both sides'
        // bucket grids back-to-back, NULL-fill rows preserved per side.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (city STRING, val DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute(
                    "INSERT INTO t VALUES " +
                            "('London', 10.0, '2024-01-01T00:00:00.000000Z'), " +
                            "('London', 20.0, '2024-01-01T02:00:00.000000Z'), " +
                            "('Paris', 30.0, '2024-01-01T01:00:00.000000Z'), " +
                            "('Paris', 40.0, '2024-01-01T03:00:00.000000Z')"
            );
            // London: 00:00=10, 01:00=null, 02:00=20.
            // Paris: 01:00=30, 02:00=null, 03:00=40.
            // UNION ALL preserves duplicates and emits side 1, then side 2.
            assertQuery("(SELECT ts, sum(val) FROM t WHERE city='London' " +
                    "SAMPLE BY 1h FILL(NULL) ALIGN TO CALENDAR) " +
                    "UNION ALL " +
                    "(SELECT ts, sum(val) FROM t WHERE city='Paris' " +
                    "SAMPLE BY 1h FILL(NULL) ALIGN TO CALENDAR)")
                    .noLeakCheck()
                    .timestamp(// UNION ALL output has no designated timestamp column.
                            null)
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-01-01T00:00:00.000000Z\t10.0
                            2024-01-01T01:00:00.000000Z\tnull
                            2024-01-01T02:00:00.000000Z\t20.0
                            2024-01-01T01:00:00.000000Z\t30.0
                            2024-01-01T02:00:00.000000Z\tnull
                            2024-01-01T03:00:00.000000Z\t40.0
                            """);
        });
    }

    @Test
    public void testSortedRecordCursorFactoryHandlesKeyHeapOverflow() throws Exception {
        // DISTINCT keeps hash aggregation and its full_recordchain sort so the key heap cap fires.
        setProperty(PropertyKey.CAIRO_SQL_SAMPLEBY_FILL_SORT_STRATEGY, "full_recordchain");
        setProperty(PropertyKey.CAIRO_SQL_SORT_KEY_PAGE_SIZE, 64);
        setProperty(PropertyKey.CAIRO_SQL_SORT_KEY_MAX_BYTES, 64);

        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (" +
                    "ts TIMESTAMP, " +
                    "k SYMBOL, " +
                    "x DOUBLE" +
                    ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t SELECT " +
                    "timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L) ts, " +
                    "rnd_symbol(64, 4, 4, 0) k, " +
                    "rnd_double() x " +
                    "FROM long_sequence(512)");

            final String sql = "SELECT ts, k, count_distinct(x::long) FROM t SAMPLE BY 1h FILL(PREV) ALIGN TO CALENDAR";
            assertQuery(sql).noLeakCheck()
                    .withBatchPlanContaining("Fill", "Stream Group By", "fill: [PREV]")
                    .assertsPlanContaining("Sort");
            assertQuery(sql).noLeakCheck()
                    .withBatchPlanNotContaining("Sort")
                    .assertsPlanNotContaining("Stream Group By");
            if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                // LEGACY enforces cairo.sql.sort.key.max.bytes on its full_recordchain sort; BATCH streams without a sort and enforces cairo.query.memory.limit.bytes.
                try {
                    assertQuery(sql)
                            .noLeakCheck()
                            .timestamp("ts")
                            .noRandomAccess()
                            .returns("");
                    fail("expected LimitOverflowException from constrained sort.key budget");
                } catch (CairoException ex) {
                    TestUtils.assertContains(ex.getFlyweightMessage(), "Maximum number of pages");
                    TestUtils.assertContains(ex.getFlyweightMessage(), "(raise cairo.sql.sort.key.max.bytes)");
                }
            }
            assertBatchMemoryLimit(sql, 4 * 1024L);
        });
    }

    @Test
    public void testSortedRecordCursorFactoryHandlesValueHeapOverflow() throws Exception {
        // DISTINCT keeps the same sort path while the value heap reaches its cap.
        setProperty(PropertyKey.CAIRO_SQL_SAMPLEBY_FILL_SORT_STRATEGY, "full_recordchain");
        setProperty(PropertyKey.CAIRO_SQL_SORT_VALUE_PAGE_SIZE, 64);
        setProperty(PropertyKey.CAIRO_SQL_SORT_VALUE_MAX_BYTES, 64);

        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (" +
                    "ts TIMESTAMP, " +
                    "k SYMBOL, " +
                    "x DOUBLE" +
                    ") TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t SELECT " +
                    "timestamp_sequence('2024-01-01T00:00:00.000000Z', 3_600_000_000L) ts, " +
                    "rnd_symbol(64, 4, 4, 0) k, " +
                    "rnd_double() x " +
                    "FROM long_sequence(512)");

            final String sql = "SELECT ts, k, count_distinct(x::long) FROM t SAMPLE BY 1h FILL(PREV) ALIGN TO CALENDAR";
            assertQuery(sql).noLeakCheck()
                    .withBatchPlanContaining("Fill", "Stream Group By", "fill: [PREV]")
                    .assertsPlanContaining("Sort");
            assertQuery(sql).noLeakCheck()
                    .withBatchPlanNotContaining("Sort")
                    .assertsPlanNotContaining("Stream Group By");
            if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                // LEGACY enforces cairo.sql.sort.value.max.bytes on its full_recordchain sort; BATCH streams without a sort and enforces cairo.query.memory.limit.bytes.
                try {
                    assertQuery(sql)
                            .noLeakCheck()
                            .timestamp("ts")
                            .noRandomAccess()
                            .returns("");
                    fail("expected LimitOverflowException from constrained sort.value budget");
                } catch (CairoException ex) {
                    TestUtils.assertContains(ex.getFlyweightMessage(), "breached in VirtualMemory");
                    TestUtils.assertContains(ex.getFlyweightMessage(), "(raise cairo.sql.sort.value.max.bytes)");
                }
            }
            assertBatchMemoryLimit(sql, 4 * 1024L);
        });
    }

    @Test
    public void testNonKeyedFillGapRowsPollCircuitBreaker() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, k SYMBOL, x DOUBLE) TIMESTAMP(ts) PARTITION BY YEAR");
            execute("""
                    INSERT INTO t VALUES
                    ('2000-01-01T00:00:00.000000Z', 'a', 1.0),
                    ('2100-01-01T00:00:00.000000Z', 'a', 2.0)
                    """);
            execute("CREATE TABLE t1 (ts TIMESTAMP, x DOUBLE) TIMESTAMP(ts) PARTITION BY YEAR");
            execute("INSERT INTO t1 VALUES ('2000-01-01T00:00:00.000000Z', 1.0)");
            execute("CREATE TABLE t_lin_cb (ts TIMESTAMP, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_lin_cb VALUES
                    ('2000-01-01T00:00:00.000000Z', 1.0),
                    ('2000-01-01T01:00:00.000000Z', 2.0)
                    """);
            final AtomicLong clockTime = new AtomicLong(0);
            final DefaultSqlExecutionCircuitBreakerConfiguration cbConfig = new DefaultSqlExecutionCircuitBreakerConfiguration() {
                @Override
                public @NotNull MillisecondClock getClock() {
                    return clockTime::get;
                }

                @Override
                public long getQueryTimeout() {
                    return 1;
                }
            };
            final String[] streamingQueries = {
                    "SELECT ts, avg(x) a FROM t SAMPLE BY 1s FILL(PREV)",
                    "SELECT ts, avg(x) a FROM t SAMPLE BY 1s FILL(0)",
                    "SELECT ts, avg(x) a FROM t SAMPLE BY 1s FILL(PREV) ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, avg(x) a FROM t SAMPLE BY 1s FILL(0) ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, k, avg(x) a FROM t SAMPLE BY 1s FILL(0) ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, k, avg(x) a FROM t SAMPLE BY 1s FILL(PREV) ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, avg(x) a, sum(x) s FROM t SAMPLE BY 1s FILL(LINEAR, 0)",
                    "SELECT ts, avg(x) a, sum(x) s FROM t1 SAMPLE BY 1s FROM '2000-01-01' TO '2100-01-01' FILL(LINEAR, 0)",
                    "SELECT ts, avg(x) a FROM t_lin_cb SAMPLE BY 1s FILL(LINEAR)"
            };
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
                final NetworkSqlExecutionCircuitBreaker cb = new NetworkSqlExecutionCircuitBreaker(engine, cbConfig);
                ctx.with(AllowAllSecurityContext.INSTANCE, null, null, -1, cb);
                for (String sql : streamingQueries) {
                    clockTime.set(0);
                    cb.resetTimer();
                    try (RecordCursorFactory factory = select(sql, ctx)) {
                        try (RecordCursor cursor = factory.getCursor(ctx)) {
                            // Advance past the first 1,024-row poll while clockTime == 0 so the check
                            // runs cleanly before tripping, then advance the clock so the next 1,024-row
                            // poll fires inside the gap-row loop rather than during base cursor init.
                            for (int i = 0; i < 1_025; i++) {
                                Assert.assertTrue(sql, cursor.hasNext());
                            }
                            clockTime.set(100);
                            int gapRows = 0;
                            while (gapRows < 2_048 && cursor.hasNext()) {
                                gapRows++;
                            }
                            fail("expected timeout while emitting gap rows for: " + sql + " (emitted " + gapRows + ")");
                        } catch (CairoException e) {
                            Assert.assertTrue(sql, e.isInterruption());
                        }
                    }
                }
                // Pure FILL(LINEAR) builds its interpolated map eagerly inside the first hasNext().
                final String interpolateSql = "SELECT ts, avg(x) a FROM t SAMPLE BY 1s FILL(LINEAR)";
                clockTime.set(0);
                cb.resetTimer();
                try (RecordCursorFactory factory = select(interpolateSql, ctx)) {
                    try (RecordCursor cursor = factory.getCursor(ctx)) {
                        clockTime.set(100);
                        cursor.hasNext();
                        fail("expected timeout for: " + interpolateSql);
                    } catch (CairoException e) {
                        Assert.assertTrue(interpolateSql, e.isInterruption());
                    }
                }
            }
        });
    }

    @Test
    public void testSymbolConstantFillNotStaticAndConsistentAcrossConsumers() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, k SYMBOL, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('2025-01-01T00:00:00.000000Z', 'k1', 'alpha'),
                    ('2025-01-01T02:00:00.000000Z', 'k1', 'beta')
                    """);
            final String[] shapes = {
                    "SELECT ts, k, first(s) AS f FROM t SAMPLE BY 1h FILL('missing')",
                    "SELECT ts, first(s) AS f FROM t SAMPLE BY 1h FILL('missing')",
                    "SELECT ts, first(s) AS f FROM t SAMPLE BY 1h FILL('missing') ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, k, first(s) AS f FROM t SAMPLE BY 1h FILL('missing') ALIGN TO FIRST OBSERVATION"
            };
            for (String shape : shapes) {
                try (
                        RecordCursorFactory factory = select(shape);
                        RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                ) {
                    final int col = factory.getMetadata().getColumnIndex("f");
                    final boolean isBatch = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH;
                    Assert.assertFalse(shape, factory.getMetadata().isSymbolTableStatic(col));
                    Assert.assertNull(shape, cursor.getSymbolTable(col).getStaticSymbolTable());
                    if (!isBatch) {
                        // BATCH lowers FILL('constant') SYMBOL via STRING -> Fill -> Cast, whose dynamic dictionary supports non-negative key-value access.
                        Assert.assertFalse(shape, cursor.getSymbolTable(col).supportsKeyValueAccess());
                    }
                    final SymbolTable cloned = cursor.newSymbolTable(col);
                    try {
                        Assert.assertNull(shape, cloned.getStaticSymbolTable());
                        if (!isBatch) {
                            Assert.assertFalse(shape, cloned.supportsKeyValueAccess());
                        }
                    } finally {
                        Misc.freeIfCloseable(cloned);
                    }
                }
                assertQuery("SELECT ts, f FROM (" + shape + ") WHERE f = 'missing'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .returns("""
                                ts\tf
                                2025-01-01T01:00:00.000000Z\tmissing
                                """);
                assertQuery("SELECT ts, f FROM (" + shape + ") WHERE f = 'alpha'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .returns("""
                                ts\tf
                                2025-01-01T00:00:00.000000Z\talpha
                                """);
                assertQuery("SELECT f, count() c FROM (" + shape + ") GROUP BY f ORDER BY f")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                f\tc
                                alpha\t1
                                beta\t1
                                missing\t1
                                """);
            }

            // Existing fill literals (both key 0 and non-zero keys) reuse their existing key instead
            // of splitting into duplicate groups across all four fill cursor paths, including when
            // NULL rows are present alongside non-null values.
            execute("CREATE TABLE t_lin (ts TIMESTAMP, k SYMBOL, v DOUBLE, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_lin VALUES
                    ('2025-01-01T00:00:00.000000Z', 'k1', 1.0, 'alpha'),
                    ('2025-01-01T02:00:00.000000Z', 'k1', 3.0, 'beta'),
                    ('2025-01-01T03:00:00.000000Z', 'k1', 4.0, NULL)
                    """);
            // Absent literal on SampleByFillValueNotKeyedRecordCursor (mixed LINEAR + symbol fill).
            final String linearMissing = "SELECT ts, avg(v) a, last(s) AS f FROM t_lin SAMPLE BY 1h FILL(LINEAR, 'missing')";
            try (
                    RecordCursorFactory factory = select(linearMissing);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                final int col = factory.getMetadata().getColumnIndex("f");
                Assert.assertNull(cursor.getSymbolTable(col).getStaticSymbolTable());
                final SymbolTable cloned = cursor.newSymbolTable(col);
                try {
                    Assert.assertNull(cloned.getStaticSymbolTable());
                } finally {
                    Misc.freeIfCloseable(cloned);
                }
            }
            for (String literal : new String[]{"alpha", "beta"}) {
                final String[] existingShapes = {
                        "SELECT ts, k, last(s) AS f FROM t_lin SAMPLE BY 1h FILL('" + literal + "')",
                        "SELECT ts, last(s) AS f FROM t_lin SAMPLE BY 1h FILL('" + literal + "')",
                        "SELECT ts, last(s) AS f FROM t_lin SAMPLE BY 1h FILL('" + literal + "') ALIGN TO FIRST OBSERVATION",
                        "SELECT ts, k, last(s) AS f FROM t_lin SAMPLE BY 1h FROM '2025-01-01T00:00:00Z' TO '2025-01-01T04:00:00Z' FILL('" + literal + "')",
                        "SELECT ts, last(s) AS f FROM (SELECT ts, s FROM t_lin) SAMPLE BY 1h FILL('" + literal + "')",
                        "SELECT ts, k, last(s) AS f FROM t_lin SAMPLE BY 1h FILL('" + literal + "') ALIGN TO FIRST OBSERVATION",
                        "SELECT ts, k, last(s) AS f FROM (SELECT ts, k, s FROM t_lin) SAMPLE BY 1h FILL('" + literal + "')",
                        "SELECT ts, avg(v) a, last(s) AS f FROM t_lin SAMPLE BY 1h FILL(LINEAR, '" + literal + "')"
                };
                final String expectedGroupBy = "alpha".equals(literal)
                        ? """
                        f\tc
                        \t1
                        alpha\t2
                        beta\t1
                        """
                        : """
                        f\tc
                        \t1
                        alpha\t1
                        beta\t2
                        """;
                for (String shape : existingShapes) {
                    if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                        // BATCH FillSpec lowers FILL('constant') SYMBOL via STRING -> Fill -> Cast, exposing a dynamic symbol table rather than a static one.
                        try (
                                RecordCursorFactory factory = select(shape);
                                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
                        ) {
                            final int col = factory.getMetadata().getColumnIndex("f");
                            Assert.assertNotNull(shape, cursor.getSymbolTable(col).getStaticSymbolTable());
                            final SymbolTable cloned = cursor.newSymbolTable(col);
                            try {
                                Assert.assertNotNull(shape, cloned.getStaticSymbolTable());
                            } finally {
                                Misc.freeIfCloseable(cloned);
                            }
                        }
                    }
                    assertQuery("SELECT f, count() c FROM (" + shape + ") GROUP BY f ORDER BY f")
                            .noLeakCheck()
                            .expectSize()
                            .returns(expectedGroupBy);
                    assertQuery("SELECT DISTINCT f FROM (" + shape + ") ORDER BY f")
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    f
                                    
                                    alpha
                                    beta
                                    """);
                    assertQuery("SELECT count_distinct(f) cd FROM (" + shape + ")")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("""
                                    cd
                                    2
                                    """);
                }
            }

            // Reusing compiled factories across a new insert that introduces the fill literal must
            // resolve the new symbol key on reopen across SampleByFillCursor, SampleByFillNoneRecordCursor,
            // and SampleByFillValueNotKeyedRecordCursor.
            final String[] reuseQueries = {
                    "SELECT f, count() c FROM (SELECT ts, k, last(s) AS f FROM t_lin SAMPLE BY 1h FILL('gamma')) GROUP BY f ORDER BY f",
                    "SELECT f, count() c FROM (SELECT ts, k, last(s) AS f FROM t_lin SAMPLE BY 1h FILL('gamma') ALIGN TO FIRST OBSERVATION) GROUP BY f ORDER BY f",
                    "SELECT f, count() c FROM (SELECT ts, avg(v) a, last(s) AS f FROM t_lin SAMPLE BY 1h FILL(LINEAR, 'gamma')) GROUP BY f ORDER BY f"
            };
            final ObjList<RecordCursorFactory> reuseFactories = new ObjList<>(reuseQueries.length);
            try {
                for (String sql : reuseQueries) {
                    final RecordCursorFactory factory = select(sql);
                    reuseFactories.add(factory);
                    assertFactory(factory)
                            .withContext(sqlExecutionContext)
                            .expectSize()
                            .returns("""
                                    f\tc
                                    \t1
                                    alpha\t1
                                    beta\t1
                                    gamma\t1
                                    """);
                }
                execute("INSERT INTO t_lin VALUES ('2025-01-01T05:00:00.000000Z', 'k1', 6.0, 'gamma')");
                for (int i = 0, n = reuseFactories.size(); i < n; i++) {
                    assertFactory(reuseFactories.getQuick(i))
                            .withContext(sqlExecutionContext)
                            .expectSize()
                            .returns("""
                                    f\tc
                                    \t1
                                    alpha\t1
                                    beta\t1
                                    gamma\t3
                                    """);
                }
            } finally {
                Misc.freeObjList(reuseFactories);
            }

            // FILL(LINEAR, NULL) on a table whose SYMBOL column has no NULLs must expose
            // containsNullValue() == true on both getSymbolTable() and newSymbolTable().
            execute("CREATE TABLE t_lin_nonull (ts TIMESTAMP, v DOUBLE, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_lin_nonull VALUES
                        ('2025-01-01T00:00:00.000000Z', 1.0, 'alpha'),
                        ('2025-01-01T02:00:00.000000Z', 3.0, 'beta')
                    """);
            final String linearNullSql = "SELECT ts, avg(v) a, last(s) f FROM t_lin_nonull SAMPLE BY 1h FILL(LINEAR, NULL)";
            try (
                    RecordCursorFactory factory = select(linearNullSql);
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertTrue(cursor.getSymbolTable(2).getStaticSymbolTable().containsNullValue());
                final SymbolTable cloned = cursor.newSymbolTable(2);
                try {
                    Assert.assertTrue(cloned.getStaticSymbolTable().containsNullValue());
                } finally {
                    Misc.freeIfCloseable(cloned);
                }
            }
            assertQuery("SELECT f, count() c FROM (" + linearNullSql + ") GROUP BY f ORDER BY f")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            f\tc
                            \t1
                            alpha\t1
                            beta\t1
                            """);

            // Non-filled INT and SYMBOL columns alongside a constant-filled SYMBOL column must never shift by +1.
            execute("CREATE TABLE t_int (ts TIMESTAMP, k INT, ks SYMBOL, v INT, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_int VALUES
                        ('2025-01-01T00:00:00.000000Z', 10, 'g1', 100, 'alpha'),
                        ('2025-01-01T02:00:00.000000Z', 10, 'g1', 200, 'beta')
                    """);
            final String expectedIntAndSym = """
                    ts\tk\tks\tmv\tsv\tf
                    2025-01-01T00:00:00.000000Z\t10\tg1\t100\t100\talpha
                    2025-01-01T01:00:00.000000Z\t10\tg1\t0\t0\tmissing
                    2025-01-01T02:00:00.000000Z\t10\tg1\t200\t200\tbeta
                    """;
            assertQuery("SELECT ts, k, ks, min(v) mv, sum(v) sv, first(sym) f FROM t_int SAMPLE BY 1h FILL(0, 0, 'missing')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns(expectedIntAndSym);
            assertQuery("SELECT ts, k, ks, min(v) mv, sum(v) sv, first(sym) f FROM t_int SAMPLE BY 1h FILL(0, 0, 'missing') ALIGN TO FIRST OBSERVATION")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns(expectedIntAndSym);
            assertQuery("SELECT ts, avg(v) a, min(v) mv, first(sym) f FROM t_int SAMPLE BY 1h FILL(LINEAR, 0, 'missing')")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\ta\tmv\tf
                            2025-01-01T00:00:00.000000Z\t100.0\t100\talpha
                            2025-01-01T01:00:00.000000Z\t150.0\t0\tmissing
                            2025-01-01T02:00:00.000000Z\t200.0\t200\tbeta
                            """);

            // Dynamic (non-static) SYMBOL sources (e.g. v::SYMBOL or UNION ALL of stored SYMBOL columns)
            // must assign the same key to data rows matching the fill literal and gap rows so GROUP BY,
            // DISTINCT, count_distinct, and window partitions do not split the literal into two groups.
            execute("CREATE TABLE t_dyn (ts TIMESTAMP, k INT, v STRING, d DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_dyn VALUES
                        ('2025-01-01T00:00:00.000000Z', 1, 'a', 1.0),
                        ('2025-01-01T02:00:00.000000Z', 1, 'b', 3.0),
                        ('2025-01-01T03:00:00.000000Z', 1, NULL, 4.0)
                    """);
            execute("CREATE TABLE t_u1 (ts TIMESTAMP, k INT, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE t_u2 (ts TIMESTAMP, k INT, s SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t_u1 VALUES ('2025-01-01T00:00:00.000000Z', 1, 'a')");
            execute("""
                    INSERT INTO t_u2 VALUES
                        ('2025-01-01T02:00:00.000000Z', 1, 'b'),
                        ('2025-01-01T03:00:00.000000Z', 1, NULL)
                    """);
            final String[] dynamicShapes = {
                    "SELECT ts, first(s) f FROM (SELECT ts, v::SYMBOL s FROM t_dyn) SAMPLE BY 1h FILL('a')",
                    "SELECT ts, first(s) f FROM (SELECT ts, v::SYMBOL s FROM t_dyn) SAMPLE BY 1h FILL('a') ALIGN TO FIRST OBSERVATION",
                    "SELECT ts, k, first(s) f FROM (SELECT ts, k, v::SYMBOL s FROM t_dyn) SAMPLE BY 1h FILL('a')",
                    "SELECT ts, k, first(s) f FROM (SELECT ts, k, v::SYMBOL s FROM t_dyn) SAMPLE BY 1h FROM '2025-01-01T00:00:00Z' TO '2025-01-01T04:00:00Z' FILL('a')",
                    "SELECT ts, avg(d) a, first(s) f FROM (SELECT ts, d, v::SYMBOL s FROM t_dyn) SAMPLE BY 1h FILL(LINEAR, 'a')",
                    "SELECT ts, first(s) f FROM (SELECT ts, s FROM t_u1 UNION ALL SELECT ts, s FROM t_u2 ORDER BY ts) TIMESTAMP(ts) SAMPLE BY 1h FILL('a')",
                    "SELECT ts, k, first(s) f FROM (SELECT ts, k, s FROM t_u1 UNION ALL SELECT ts, k, s FROM t_u2 ORDER BY ts) TIMESTAMP(ts) SAMPLE BY 1h FILL('a')"
            };
            for (String shape : dynamicShapes) {
                assertQuery("SELECT f, count() c FROM (" + shape + ") GROUP BY f ORDER BY f")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                f\tc
                                \t1
                                a\t2
                                b\t1
                                """);
                assertQuery("SELECT DISTINCT f FROM (" + shape + ") ORDER BY f")
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                f
                                
                                a
                                b
                                """);
                assertQuery("SELECT count_distinct(f) cd FROM (" + shape + ")")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                cd
                                2
                                """);
                assertQuery("SELECT ts, f, count() OVER (PARTITION BY f) cnt FROM (" + shape + ") ORDER BY ts")
                        .noLeakCheck()
                        .timestamp("ts")
                        .expectSize()
                        .returns("""
                                ts\tf\tcnt
                                2025-01-01T00:00:00.000000Z\ta\t2
                                2025-01-01T01:00:00.000000Z\ta\t2
                                2025-01-01T02:00:00.000000Z\tb\t1
                                2025-01-01T03:00:00.000000Z\t\t1
                                """);
            }
        });
    }

    private static void assertFillCompileError(String sql, String fill) throws Exception {
        assertFillCompileError(sql, fill, "invalid fill value: " + fill);
    }

    private static void assertFillCompileError(String sql, String fill, String message) throws Exception {
        try (
                SqlCompiler compiler = engine.getSqlCompiler();
                RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            Assert.fail("expected compile-time error: " + sql);
        } catch (SqlException e) {
            Assert.assertEquals(sql, sql.lastIndexOf(fill), e.getPosition());
            TestUtils.assertEquals(message, e.getFlyweightMessage());
        }
    }

    private static void assertFillCompileErrorOnAllShapes(String sql, String fill) throws Exception {
        assertFillCompileErrorOnAllShapes(sql, fill, "invalid fill value: " + fill);
    }

    private static void assertFillCompileErrorOnAllShapes(String sql, String fill, String message) throws Exception {
        assertFillCompileError(sql, fill, message);
        assertFillCompileError(sql.replace("SAMPLE BY 1h", "SAMPLE BY (0+1)h"), fill, message);
        assertFillCompileError(sql + " ALIGN TO FIRST OBSERVATION", fill, message);
    }

    private void assertInconvertibleFill(String aggregate, String literal, String message) throws Exception {
        final String sql = "SELECT ts, " + aggregate + " v FROM t_fv_bad SAMPLE BY 1h FILL(" + literal + ")";
        assertQuery(sql).noLeakCheck().fails(sql.indexOf("FILL(") + 5, message);
    }

    private static void createFillValueTable() throws SqlException {
        execute("""
                CREATE TABLE t_fv (i INT, l LONG, d DOUBLE, f FLOAT, ip IPv4, dt DATE, ch CHAR, bo BOOLEAN, sym SYMBOL,
                str STRING, vc VARCHAR, u UUID, dec DECIMAL(10,2), tn TIMESTAMP_NS, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY""");
        execute("""
                INSERT INTO t_fv VALUES
                (1, 1, 1.0, 1.0, '1.1.1.1', '2024-01-01', 'a', true, 'a', 'x', 'x', '11111111-1111-1111-1111-111111111111', 1.25m,
                 '2024-01-01T00:00:00.000000001Z', '2024-01-01T00:00:00.000000Z'),
                (3, 3, 3.0, 3.0, '3.3.3.3', '2024-01-03', 'c', false, 'b', 'z', 'z', '33333333-3333-3333-3333-333333333333', 3.75m,
                 '2024-01-03T00:00:00.000000001Z', '2024-01-01T02:00:00.000000Z')
                """);
    }

    @Test
    public void testRuntimeNullFromPreservesOffsetAcrossFillModes() throws Exception {
        // When FROM evaluates to NULL at runtime (non-constant fromFunc returning LONG_NULL),
        // AbstractSampleByCursor.anchorCalendarGrid() must preserve OFFSET instead of dropping it,
        // and SampleByFillGrid.firstBucket() must stay on the upstream sub-day (offset - tzOffset)
        // grid without crashing with dataRowBeforeBucket for non-whole-stride zones like Asia/Kolkata.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t_utc (k INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_utc VALUES
                    (1, 10, '2026-01-01T00:20:00.000000Z'),
                    (1, 30, '2026-01-01T02:20:00.000000Z')
                    """);
            execute("CREATE TABLE t_ist (k INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t_ist VALUES
                    (1, 10, '2026-01-01T00:50:00.000000Z'),
                    (1, 30, '2026-01-01T02:50:00.000000Z')
                    """);

            final int[] modes = {
                    SampleByFillRecordCursorFactory.FILL_CONSTANT,
                    SampleByFillRecordCursorFactory.FILL_PREV_SELF,
                    SampleByFillRecordCursorFactory.FILL_CONSTANT
            };
            final Function[] fillConstants = {
                    LongConstant.NULL,
                    NullConstant.NULL,
                    LongConstant.newInstance(42)
            };
            final String[] gapValues = {"null", "10", "42"};

            for (int i = 0; i < modes.length; i++) {
                final String expectedUtc = "ts\ts\n"
                        + "2026-01-01T00:15:00.000000Z\t10\n"
                        + "2026-01-01T01:15:00.000000Z\t" + gapValues[i] + "\n"
                        + "2026-01-01T02:15:00.000000Z\t30\n";
                try (RecordCursorFactory factory = buildSubDayFillFactory("t_utc", null, false, modes[i], fillConstants[i])) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertCursorTwoPass(expectedUtc, cursor, factory.getMetadata());
                    }
                }

                // Asia/Kolkata (+05:30) + OFFSET '00:15' on 1h: 06:15/07:15/08:15 IST = 00:45/01:45/02:45 UTC
                final String expectedIst = "ts\ts\n"
                        + "2026-01-01T00:45:00.000000Z\t10\n"
                        + "2026-01-01T01:45:00.000000Z\t" + gapValues[i] + "\n"
                        + "2026-01-01T02:45:00.000000Z\t30\n";
                try (RecordCursorFactory factory = buildSubDayFillFactory("t_ist", "Asia/Kolkata", false, modes[i], fillConstants[i])) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertCursorTwoPass(expectedIst, cursor, factory.getMetadata());
                    }
                }

                final String expectedIstKeyed = "ts\tk\ts\n"
                        + "2026-01-01T00:45:00.000000Z\t1\t10\n"
                        + "2026-01-01T01:45:00.000000Z\t1\t" + gapValues[i] + "\n"
                        + "2026-01-01T02:45:00.000000Z\t1\t30\n";
                try (RecordCursorFactory factory = buildSubDayFillFactory("t_ist", "Asia/Kolkata", true, modes[i], fillConstants[i])) {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        assertCursorTwoPass(expectedIstKeyed, cursor, factory.getMetadata());
                    }
                }
            }
        });
    }

    @Test
    public void testSubDayNonWholeStrideTzWithOffsetAndFill() throws Exception {
        // Sub-day SAMPLE BY + FILL + non-whole-stride TIME ZONE ('Asia/Kolkata', +05:30) + OFFSET ('00:15')
        // without FROM must stay on the (:45 UTC / :15 IST) grid instead of snapping to :15 UTC and crashing.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k INT, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    (1, 10, '2026-01-01T00:50:00.000000Z'),
                    (1, 30, '2026-01-01T02:50:00.000000Z')
                    """);
            final String[][] fills = {
                    {"FILL(NULL)", "null"},
                    {"FILL(PREV)", "10"},
                    {"FILL(42)", "42"}
            };
            final String[] sources = {"t", "(SELECT * FROM t)"};
            for (String src : sources) {
                for (String[] fill : fills) {
                    final String expectedNotKeyed = "ts\ts\n"
                            + "2026-01-01T00:45:00.000000Z\t10\n"
                            + "2026-01-01T01:45:00.000000Z\t" + fill[1] + "\n"
                            + "2026-01-01T02:45:00.000000Z\t30\n";
                    assertQuery("SELECT ts, sum(v) s FROM " + src
                            + " SAMPLE BY 1h " + fill[0] + " ALIGN TO CALENDAR TIME ZONE 'Asia/Kolkata' WITH OFFSET '00:15'")
                            .noLeakCheck()
                            .timestamp("ts")
                            .noRandomAccess()
                            .returns(expectedNotKeyed);

                    final String expectedKeyed = "ts\tk\ts\n"
                            + "2026-01-01T00:45:00.000000Z\t1\t10\n"
                            + "2026-01-01T01:45:00.000000Z\t1\t" + fill[1] + "\n"
                            + "2026-01-01T02:45:00.000000Z\t1\t30\n";
                    assertQuery("SELECT ts, k, sum(v) s FROM " + src
                            + " SAMPLE BY 1h " + fill[0] + " ALIGN TO CALENDAR TIME ZONE 'Asia/Kolkata' WITH OFFSET '00:15'")
                            .noLeakCheck()
                            .timestamp("ts")
                            .noRandomAccess()
                            .returns(expectedKeyed);
                }
            }
        });
    }

    private static RecordCursorFactory buildSubDayFillFactory(
            String tableName,
            String timezoneName,
            boolean keyed,
            int valueFillMode,
            Function valueFillConst
    ) throws Exception {
        final RecordCursorFactory selected = select("SELECT * FROM " + tableName);
        final RecordCursorFactory base = selected instanceof QueryProgress
                ? ((QueryProgress) selected).getBaseFactory()
                : selected;
        final Function nullTs = MicrosTimestampDriver.INSTANCE.getTimestampConstantNull();
        final Function tzFunc = timezoneName == null ? StrConstant.NULL : new StrConstant(timezoneName);

        final GenericRecordMetadata meta = new GenericRecordMetadata();
        meta.add(new TableColumnMetadata("ts", ColumnType.TIMESTAMP));
        if (keyed) {
            meta.add(new TableColumnMetadata("k", ColumnType.INT));
        }
        meta.add(new TableColumnMetadata("s", ColumnType.LONG));
        meta.setTimestampIndex(0);

        final ArrayColumnTypes valueTypes = new ArrayColumnTypes();
        if (keyed) {
            valueTypes.add(ColumnType.LONG); // BUCKET_SLOT
        }
        final SumLongGroupByFunction sumFn = new SumLongGroupByFunction(LongColumn.newInstance(1));
        sumFn.initValueTypes(valueTypes);
        final ObjList<GroupByFunction> groupByFunctions = new ObjList<>();
        groupByFunctions.add(sumFn);

        final ObjList<Function> recordFunctions = new ObjList<>();
        recordFunctions.add(null);
        if (keyed) {
            recordFunctions.add(IntColumn.newInstance(valueTypes.getColumnCount()));
        }
        recordFunctions.add(sumFn);

        final RecordCursorFactory sampleBySource;
        if (keyed) {
            final ArrayColumnTypes keyTypes = new ArrayColumnTypes();
            keyTypes.add(ColumnType.INT);
            final ListColumnFilter listColumnFilter = new ListColumnFilter();
            listColumnFilter.add(1); // 1-based index of column k (index 0)
            sampleBySource = new SampleByFillNoneRecordCursorFactory(
                    new BytecodeAssembler(),
                    configuration,
                    base,
                    meta,
                    groupByFunctions,
                    recordFunctions,
                    TimestampSamplerFactory.getInstance(MicrosTimestampDriver.INSTANCE, "1h", 0),
                    listColumnFilter,
                    keyTypes,
                    valueTypes,
                    2,
                    ColumnType.TIMESTAMP,
                    tzFunc,
                    0,
                    new StrConstant("00:15"),
                    0,
                    runtimeNullFromFunction(),
                    0,
                    nullTs,
                    0,
                    'h'
            );
        } else {
            sampleBySource = new SampleByFillNoneNotKeyedRecordCursorFactory(
                    new BytecodeAssembler(),
                    configuration,
                    base,
                    TimestampSamplerFactory.getInstance(MicrosTimestampDriver.INSTANCE, "1h", 0),
                    meta,
                    groupByFunctions,
                    recordFunctions,
                    valueTypes.getColumnCount(),
                    2,
                    ColumnType.TIMESTAMP,
                    tzFunc,
                    0,
                    new StrConstant("00:15"),
                    0,
                    runtimeNullFromFunction(),
                    0,
                    nullTs,
                    0,
                    'h'
            );
        }

        final IntList fillModes = new IntList();
        final ObjList<Function> constantFills = new ObjList<>();
        final IntList keyColIndices = new IntList();
        final IntList prevValueSlot = new IntList();
        fillModes.add(SampleByFillRecordCursorFactory.FILL_CONSTANT);
        constantFills.add(NullConstant.NULL);
        prevValueSlot.add(-1);
        if (keyed) {
            fillModes.add(SampleByFillRecordCursorFactory.FILL_KEY);
            constantFills.add(NullConstant.NULL);
            keyColIndices.add(1);
            prevValueSlot.add(-1);
        }
        fillModes.add(valueFillMode);
        constantFills.add(valueFillConst);
        prevValueSlot.add(-1);

        return new SampleByFillRecordCursorFactory(
                new BytecodeAssembler(),
                configuration,
                meta,
                sampleBySource,
                runtimeNullFromFunction(),
                nullTs,
                0,
                1L,
                'h',
                TimestampSamplerFactory.getInstance(MicrosTimestampDriver.INSTANCE, "1h", 0),
                fillModes,
                constantFills,
                0,
                ColumnType.TIMESTAMP,
                null,
                null,
                null,
                keyColIndices,
                new IntList(),
                new StrConstant("00:15"),
                0,
                null,
                0,
                new IntList(),
                new IntList(),
                prevValueSlot,
                false,
                true
        );
    }

    private static Function runtimeNullFromFunction() {
        return new TimestampFunction(ColumnType.TIMESTAMP) {
            @Override
            public long getTimestamp(Record rec) {
                return Numbers.LONG_NULL;
            }

            @Override
            public boolean isRuntimeConstant() {
                return true;
            }
        };
    }

    private void assertDroppedAggregate(String sql, String fill, String expected) throws Exception {
        final String sampleBy = String.format(sql, fill);
        assertQuery("SELECT ts, ls FROM (" + sampleBy + ")")
                .noLeakCheck()
                .timestamp("ts")
                .noRandomAccess()
                .returns(expected);
        assertQuery("WITH c AS (" + sampleBy + ") SELECT ts, ls FROM c")
                .noLeakCheck()
                .timestamp("ts")
                .noRandomAccess()
                .returns(expected);
        assertQuery("SELECT count() FROM (" + sampleBy + ")")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("""
                        count
                        4
                        """);
    }


    private static String fillOutcome(String sql) {
        final RecordCursorFactory factory;
        try {
            factory = select(sql);
        } catch (SqlException e) {
            return "error";
        } catch (Throwable e) {
            return "compile crash: " + e;
        }
        try (factory; RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final StringSink rows = new StringSink();
            println(factory.getMetadata(), cursor, rows);
            // header, 00:00 row, 01:00 gap row, 02:00 row
            final String gapRow = rows.toString().split("\n", -1)[2];
            return gapRow.substring(gapRow.indexOf('\t') + 1);
        } catch (Throwable e) {
            return "runtime crash: " + e;
        }
    }

    private static String insertOutcome(String table, String literal) throws SqlException {
        execute("TRUNCATE TABLE " + table);
        try {
            execute("INSERT INTO " + table + " VALUES (" + literal + ")");
        } catch (SqlException | CairoException | ImplicitCastException e) {
            return "error";
        } catch (AssertionError e) {
            return "assertion";
        }
        final StringSink rows = new StringSink();
        printSql("SELECT v FROM " + table, rows);
        final String value = rows.toString().split("\n", -1)[1];
        return value.replace("\u0000", "\\u0000");
    }
}
