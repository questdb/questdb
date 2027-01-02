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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.lv.LiveViewInMemoryTier;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.pool.ex.EntryLockedException;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.DelegatingRecord;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.FunctionExtension;
import io.questdb.cairo.sql.NetworkSqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerConfiguration;
import io.questdb.cairo.sql.StaticSymbolTable;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.CheckWalTransactionsJob;
import io.questdb.griffin.AggregateLowering;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.expr.HostFunctionFactory;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchSource;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.PlanAnalysis;
import io.questdb.griffin.batch.QueryBudget;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.griffin.batch.StageChain;
import io.questdb.griffin.engine.LimitOverflowException;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.griffin.engine.functions.IntFunction;
import io.questdb.griffin.engine.functions.Long256Function;
import io.questdb.griffin.engine.functions.LongFunction;
import io.questdb.griffin.engine.functions.RecordFunction;
import io.questdb.griffin.engine.functions.SelectedFunction;
import io.questdb.griffin.engine.functions.StrArrayFunction;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.engine.functions.UuidFunction;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.griffin.engine.functions.catalogue.TxIDCurrentFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.ArgMaxDoubleLongGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.groupby.FirstDoubleGroupByFunctionFactory;
import io.questdb.griffin.engine.functions.table.WaitWalFunction;
import io.questdb.griffin.engine.functions.test.TestConstructionCounterFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestTimestampCounterFactory;
import io.questdb.griffin.engine.join.RecordAsAFieldRecordCursorFactory;
import io.questdb.griffin.engine.lv.LiveViewRecordCursorFactory;
import io.questdb.griffin.engine.lv.LiveViewRouting;
import io.questdb.griffin.engine.table.ConcurrentTimeFrameState;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetDecodeProgress;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetVersion;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.jit.JitUtil;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.mp.continuation.FiberCancellationSignal;
import io.questdb.mp.continuation.FiberRuntime;
import io.questdb.mp.continuation.FiberTask;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.LaunchResult;
import io.questdb.mp.continuation.SuspensionScope;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.mp.continuation.TaskWalWait;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.Chars;
import io.questdb.std.DirectIntList;
import io.questdb.std.Files;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.Hash;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Long256;
import io.questdb.std.Long256Impl;
import io.questdb.std.LongHashSet;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.NumericException;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.datetime.NanosecondClock;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.griffin.CustomisableRunnable;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.CountingSqlExecutionCircuitBreaker;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.LongPredicate;
import java.util.function.LongUnaryOperator;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;


public abstract class AbstractBatchEngineTest extends AbstractCairoTest {
    // rendered by the EXPLAIN oracle from the plan of a parallel LEFT join step whose probing input is no table scan,
    // whose build the scan drivers of u feed directly (document 22, section 2); the probing input is a keyed aggregate
    // whose groups no consumer reads as they are, so the gather has no order to restore (document 21, section 1); the
    // drivers of t keep partial groups, although they hold no value besides the key
    protected static final String EXPLAIN_RELAYED_JOIN = """
            ---------------------------------------------------------
            | Id | Seg | Operation                | Table | Workers |
            ---------------------------------------------------------
            |  0 | S0  | Gather                   |       |       1 |
            ---------------------------------------------------------
            |  1 | S1  | └─Projection             |       |       4 |
            |* 2 | S1  |   └─Hash Left Join       |       |       4 |
            |  3 | S1  |     ├─Group By           |       |       4 |
            ---------------------------------------------------------
            |  4 | S2  |     │ └─Partial Group By |       |       4 |
            |  5 | S2  |     │   └─Table Scan     | t     |       4 |
            ---------------------------------------------------------
            |  6 | S3  |     └─Hash Build         |       |       4 |
            |  7 | S3  |       └─Table Scan       | u     |       4 |
            ---------------------------------------------------------
            
              1 - columns: [x.k, u.v]
              2 - condition: x.k = u.k
              3 - keys: [k]
                  values: []
            
            Note
              - operation 0 delivers ready batches to the result, as its input has no order
              - operation 3 merges partial groups
            """;

    // rendered by the EXPLAIN oracle from the plan the parallel RIGHT join step makes, whose build the scan drivers of
    // u feed directly (document 22, section 2)
    protected static final String EXPLAIN_RIGHT_JOIN = """
            ----------------------------------------------------
            | Id | Seg | Operation           | Table | Workers |
            ----------------------------------------------------
            |  0 | S0  | Ordered Gather      |       |       1 |
            ----------------------------------------------------
            |  1 | S1  | └─Projection        |       |       4 |
            |* 2 | S1  |   └─Hash Right Join |       |       4 |
            |  3 | S1  |     ├─Table Scan    | t     |       4 |
            ----------------------------------------------------
            |  4 | S2  |     └─Hash Build    |       |       4 |
            |  5 | S2  |       └─Table Scan  | u     |       4 |
            ----------------------------------------------------
            
              1 - columns: [t.id, u.v]
              2 - condition: t.k = u.k
                  filter: t.id < u.v
            
            Note
              - operation 0 restores scan order for the result
            """;

    // the frame lookups of testFrameLookupInputsReopenWithLegacyRows: each query, the operation of its plan and the drivers
    // the operation runs on
    protected static final String[][] FRAME_LOOKUP_SHAPES = {
            {"SELECT l.id, r.id, r.s FROM fl_l l ASOF JOIN fl_r r ON (sk)", "Asof Join Frame Lookup", "4"},
            {"SELECT l.id, r.id, r.s FROM fl_l l LT JOIN fl_r r ON (vk) TOLERANCE 10m", "Lt Join Frame Lookup", "4"},
            {"SELECT l.id, r.id, r.s FROM fl_l l ASOF JOIN (fl_r WHERE s <> 'v3') r ON (k)", "Asof Join Frame Lookup", "4"},
            {"SELECT l.id, h.offset, r.id, r.s FROM fl_l l HORIZON JOIN fl_r r ON (sk) LIST (-30s, 0s, 30s) AS h", "Horizon Join", "4"},
            {"SELECT h.offset, count() c, sum(r.id) t FROM fl_l l HORIZON JOIN fl_r r ON (k) LIST (-30s, 0s) AS h ORDER BY h.offset",
                    "FusedHorizonAggregate", "4"},
            {"SELECT h.offset, r.s, count() c, sum(r.id) t FROM fl_l l HORIZON JOIN fl_r r ON (k) LIST (-30s, 0s) AS h ORDER BY h.offset, r.s",
                    "Horizon Join", "4"},
            {"SELECT l.id, h.offset, r.id, r.s FROM fl_l l HORIZON JOIN (fl_r WHERE s <> 'v5') r ON (vk) LIST (0s, 30s) AS h", "Horizon Join", "4"}
    };

    // {column, source type, target types separated by '>', values of the source}
    protected static final String[][] PARQUET_CONVERSIONS = {
            // fixed -> fixed, which the decoder converts
            {"int_long", "INT", "LONG", "NULL", "0", "-1", "1", "-2_147_483_647", "2_147_483_647"},
            {"short_double", "SHORT", "DOUBLE", "0", "-32_768", "32_767", "7"},
            {"byte_int", "BYTE", "INT", "0", "-128", "127", "1"},
            {"boolean_long", "BOOLEAN", "LONG", "true", "false"},
            {"long_int", "LONG", "INT", "NULL", "0", "-1", "2_147_483_648", "9_223_372_036_854_775_807"},
            {"double_float", "DOUBLE", "FLOAT", "NULL", "0.0", "-0.0", "1e300", "4.9e-324", "1.5"},
            {"date_timestamp", "DATE", "TIMESTAMP", "NULL", "-1", "0", "1_709_208_000_001", "253_402_300_799_999"},
            {"timestamp_date", "TIMESTAMP", "DATE", "NULL", "-1", "0", "1_709_208_000_000_123"},
            {"timestamp_nanos", "TIMESTAMP", "TIMESTAMP_NS", "NULL", "-1", "1_704_067_200_000_001"},
            {"int_decimal", "INT", "DECIMAL(12,2)", "NULL", "0", "-2_147_483_647", "2_147_483_647"},
            {"decimal_wider", "DECIMAL(10,3)", "DECIMAL(20,5)", "NULL", "'0'", "'-9999999.999'", "'1.5'"},
            // var -> var, which the decoder converts
            {"string_varchar", "STRING", "VARCHAR", "NULL", "''", "'abc'", "'é€😀'", "'a value longer than the inline prefix'"},
            {"varchar_string", "VARCHAR", "STRING", "NULL", "''", "'abc'", "'é€😀'", "'a value longer than the inline prefix'"},
            // fixed -> var
            {"int_string", "INT", "STRING", "NULL", "0", "-2_147_483_647", "2_147_483_647"},
            {"long_varchar", "LONG", "VARCHAR", "NULL", "0", "-9_223_372_036_854_775_807", "9_223_372_036_854_775_807"},
            {"double_varchar", "DOUBLE", "VARCHAR", "NULL", "-0.0", "0.1", "1.7976931348623157e308", "4.9e-324", "-1e-300", "123456789.125"},
            {"float_string", "FLOAT", "STRING", "NULL", "1.5", "-3.4028235e38", "1.4e-45"},
            {"boolean_varchar", "BOOLEAN", "VARCHAR", "true", "false"},
            {"byte_string", "BYTE", "STRING", "0", "-128", "127"},
            {"short_varchar", "SHORT", "VARCHAR", "0", "-32_768", "32_767"},
            {"char_string", "CHAR", "STRING", "'a'", "'é'", "'€'"},
            {"char_varchar", "CHAR", "VARCHAR", "'a'", "'é'", "'€'"},
            {"ipv4_varchar", "IPv4", "VARCHAR", "NULL", "'0.0.0.1'", "'255.255.255.255'", "'10.0.0.1'"},
            {"uuid_string", "UUID", "STRING", "NULL", "'00000000-0000-0000-0000-000000000001'", "'ffffffff-ffff-ffff-ffff-ffffffffffff'"},
            {"timestamp_varchar", "TIMESTAMP", "VARCHAR", "NULL", "-1", "1_709_164_800_000_001", "-9_223_372_036_854_775_807", "9_223_372_036_854_775_807"},
            {"nanos_string", "TIMESTAMP_NS", "STRING", "NULL", "1_704_067_200_000_000_001", "-1", "9_223_372_036_854_775_807"},
            {"date_varchar", "DATE", "VARCHAR", "NULL", "-1", "-9_223_372_036_854_775_807", "9_223_372_036_854_775_807"},
            {"decimal_string", "DECIMAL(10,3)", "STRING", "NULL", "'0'", "'-9999999.999'", "'1.5'"},
            {"decimal_varchar", "DECIMAL(76,10)", "VARCHAR", "NULL", "'-1'", "'999999999999999999999999999999999999999999999999999999999999999999.9999999999'"},
            {"decimal8_varchar", "DECIMAL(2,1)", "VARCHAR", "NULL", "'-9.9'", "'0.1'"},
            // var -> fixed
            {"varchar_int", "VARCHAR", "INT", "NULL", "''", "'abc'", "'12'", "'-2147483647'", "'2147483648'", "'1_000'", "' 7'", "'-2147483648'"},
            {"string_long", "STRING", "LONG", "NULL", "'9223372036854775807'", "'-9223372036854775808'", "'1e3'", "'0x10'", "'-5'"},
            {"varchar_double", "VARCHAR", "DOUBLE", "NULL", "'NaN'", "'-0.0'", "'1e308'", "'1e309'", "'Infinity'", "'4.9e-324'", "'x'"},
            {"string_float", "STRING", "FLOAT", "NULL", "'3.4028235e38'", "'1e39'", "'1.4e-45'", "'abc'"},
            {"varchar_boolean", "VARCHAR", "BOOLEAN", "NULL", "'true'", "'TRUE'", "'false'", "'1'", "''"},
            {"string_byte", "STRING", "BYTE", "NULL", "'127'", "'128'", "'-129'", "'x'", "''"},
            {"varchar_short", "VARCHAR", "SHORT", "NULL", "'32767'", "'32768'", "'-1'"},
            {"string_char", "STRING", "CHAR", "NULL", "''", "'xyz'", "'é'", "'😀'"},
            {"varchar_char", "VARCHAR", "CHAR", "NULL", "''", "'xyz'", "'é'"},
            {"varchar_ipv4", "VARCHAR", "IPv4", "NULL", "'1.2.3.4'", "'255.255.255.255'", "'256.1.1.1'", "'bad'", "''"},
            {"string_uuid", "STRING", "UUID", "NULL", "'11111111-2222-3333-4444-555555555555'", "'not a uuid'", "'11111111-2222-3333-4444-55555555555x'"},
            {"varchar_timestamp", "VARCHAR", "TIMESTAMP", "NULL", "'2024-02-29T23:59:59.999999Z'", "'1969-12-31'", "'2024-01-01T00:00:00.123456789Z'", "'bad'"},
            {"string_date", "STRING", "DATE", "NULL", "'2024-02-29T23:59:59.999Z'", "'1960-01-01'", "'2024-01-01T00:00:00.123456Z'", "'bad'"},
            {"varchar_nanos", "VARCHAR", "TIMESTAMP_NS", "NULL", "'2024-01-01T00:00:00.123456789Z'", "'1969-12-31T23:59:59.999999999Z'", "'bad'"},
            {"varchar_decimal8", "VARCHAR", "DECIMAL(2,1)", "NULL", "'9.9'", "'-9.9'", "'99'", "'0.05'", "'x'"},
            {"string_decimal16", "STRING", "DECIMAL(4,2)", "NULL", "'99.99'", "'-99.99'", "'100'"},
            {"varchar_decimal32", "VARCHAR", "DECIMAL(9,3)", "NULL", "'999999.999'", "'1000000'", "'-0.001'"},
            {"string_decimal64", "STRING", "DECIMAL(18,4)", "NULL", "'99999999999999.9999'", "'-1.5'"},
            {"varchar_decimal128", "VARCHAR", "DECIMAL(30,6)", "NULL", "'123456789012345678901234.123456'", "'-0.000001'"},
            {"string_decimal256", "STRING", "DECIMAL(76,10)", "NULL", "'-999999999999999999999999999999999999999999999999999999999999999999.9999999999'", "'0'"},
            // SYMBOL -> fixed through the strings the file stores, and SYMBOL -> var, which the decoder converts
            {"symbol_int", "SYMBOL", "INT", "NULL", "'1'", "'-5'", "'x'"},
            {"symbol_double", "SYMBOL", "DOUBLE", "NULL", "'1.5'", "'x'"},
            {"symbol_timestamp", "SYMBOL", "TIMESTAMP", "NULL", "'2024-01-01T00:00:00.000001Z'", "'bad'"},
            {"symbol_boolean", "SYMBOL", "BOOLEAN", "NULL", "'true'", "'false'"},
            {"symbol_varchar", "SYMBOL", "VARCHAR", "NULL", "'a'", "'é😀'"},
            {"symbol_string", "SYMBOL", "STRING", "NULL", "'a'", "'é😀'"},
            // chained conversions that stay lazy, because STRING and VARCHAR store alike
            {"varchar_string_int", "VARCHAR", "STRING>INT", "NULL", "'42'", "'x'"},
            {"string_varchar_double", "STRING", "VARCHAR>DOUBLE", "NULL", "'2.5'", "''"},
    };

    protected static final String SHARED_AGGREGATE_READERS = " o JOIN LATERAL (SELECT count() c FROM rates WHERE rates.min_amount <= o.total) l ON true"
            + " JOIN LATERAL (SELECT count() c FROM rates WHERE rates.min_amount < o.total) r ON true ORDER BY 1, 2";

    protected static final String ALL_TYPES_COLUMNS = """
            rnd_boolean() a_boolean,
            rnd_byte(-10, 10) a_byte,
            rnd_short(-10, 10) a_short,
            rnd_char() a_char,
            rnd_int(-1_000, 1_000, 5) a_int,
            rnd_ipv4('10.0.0.0/8', 5) a_ipv4,
            rnd_float(5) a_float,
            rnd_long(-1_000, 1_000, 5) a_long,
            rnd_date(to_date('2020', 'yyyy'), to_date('2030', 'yyyy'), 5) a_date,
            rnd_double(5) a_double,
            rnd_geohash(5) a_geobyte,
            rnd_geohash(15) a_geoshort,
            rnd_geohash(30) a_geoint,
            rnd_geohash(60) a_geolong,
            rnd_decimal(2, 1, 5) a_decimal8,
            rnd_decimal(4, 2, 5) a_decimal16,
            rnd_decimal(9, 3, 5) a_decimal32,
            rnd_decimal(18, 4, 5) a_decimal64,
            rnd_decimal(38, 5, 5) a_decimal128,
            rnd_decimal(76, 6, 5) a_decimal256,
            rnd_uuid4(5) a_uuid,
            to_long128(rnd_long(), rnd_long()) a_long128,
            rnd_long256(5) a_long256,
            rnd_str(1, 8, 5) a_string,
            rnd_varchar(1, 40, 5) a_varchar,
            rnd_bin(1, 16, 5) a_binary,
            rnd_symbol(5, 1, 4, 5) a_symbol,
            rnd_double_array(1, 5) a_array,
            """;

    protected static final int BATCH_ROW_COUNT = 2_048;

    protected static final String[] INDEX_TABLES = {"bt", "pt", "bc", "pc"};

    // what a GROUP BY keeps from one execution to the next: all that a query may keep, where it is the only operator
    protected static final long MAX_IDLE_GROUP_BYTES = 63 * 1024;

    // the smallest limit the memory floor tests assert: legacy computes a projected value into a sink no tracker charges,
    // so where it charges nothing the batch engine, which charges the batches it computes, runs at this limit
    protected static final long MEMORY_FLOOR_MIN_LIMIT = 1L << 20;

    // the values of s of a partition of MEMORY_FLOOR_TABLE, which a Parquet partition has in one page
    protected static final long MEMORY_FLOOR_PAYLOAD_PAGE_BYTES = 3_600 << 10;

    protected static final int MEMORY_FLOOR_ROWS = 12_000;

    // wide rows: a 1 KiB VARCHAR payload computed per row and one stored, in 4 partitions, of 3_600 rows but the last
    // 20,000 rows of one key each, every row of rr before the rows of l
    protected static final String MEMORY_FLOOR_TEMPORAL_LEFT = "CREATE TABLE l AS (SELECT x id, x::int k, timestamp_sequence('2024-01-01', 1_000_000) ts"
            + " FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR";

    protected static final String MEMORY_FLOOR_TEMPORAL_RIGHT = "CREATE TABLE rr AS (SELECT x id, x::int k, rnd_varchar(100, 200, 0) s,"
            + " timestamp_sequence('2023-12-31', 1_000_000) ts FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR";

    // ASOF and LT frame lookups over the tables of MEMORY_FLOOR_LOOKUP_TABLES: on an INT key, LT, and on a SYMBOL key with
    // a tolerance that keeps every match
    protected static final String[] MEMORY_FLOOR_ASOF_SHAPES = {
            "SELECT l.id, r.s FROM l ASOF JOIN r ON (k)",
            "SELECT l.id, r.s FROM l LT JOIN r ON (k)",
            "SELECT l.id, r.s FROM l ASOF JOIN r ON (sk) TOLERANCE 1d"
    };

    // frame lookups of every kind over the tables of MEMORY_FLOOR_FULL_CACHE_TABLES, whose slave has 5_000 keys: ASOF and LT
    // on INT, SYMBOL, VARCHAR and two keys, with a tolerance, over a filtered slave, without a key, and HORIZON JOIN in the
    // drivers of the master's scan, aggregated, and over a filtered slave on one driver
    protected static final String[] MEMORY_FLOOR_FULL_CACHE_SHAPES = {
            "SELECT m.id, q.id FROM m ASOF JOIN q ON (k)",
            "SELECT m.id, q.id FROM m LT JOIN q ON (k)",
            "SELECT m.id, q.id FROM m ASOF JOIN q ON (sk) TOLERANCE 30m",
            "SELECT m.id, q.id FROM m LT JOIN q ON (vk)",
            "SELECT m.id, q.id FROM m ASOF JOIN q ON (k, sk)",
            "SELECT m.id, q.id FROM m ASOF JOIN (q WHERE id % 3 <> 0) q ON (k)",
            "SELECT m.id, q.id FROM m ASOF JOIN q",
            "SELECT m.id, h.offset, q.id FROM m HORIZON JOIN q ON (k) LIST (-5s, 0s, 5s) AS h",
            "SELECT h.offset, count(q.id) c, sum(q.id) s FROM m HORIZON JOIN q ON (sk) LIST (-5s, 0s) AS h ORDER BY h.offset",
            "SELECT m.id, h.offset, q.id FROM m HORIZON JOIN (q WHERE id % 3 <> 0) q ON (k) LIST (0s, 5s) AS h"
    };

    // m of 10_000 rows, one every 10 seconds, whose every 50th row looks up a key q lacks; q of 100_000 rows, one a second
    // over the same time, whose 5_000 keys repeat in turn; in hourly partitions
    protected static final String[] MEMORY_FLOOR_FULL_CACHE_TABLES = {
            """
            CREATE TABLE q AS (
                SELECT x id, (x % 5_000)::INT k, ('s' || (x % 5_000))::SYMBOL sk, (x % 5_000)::VARCHAR vk,
                    timestamp_sequence('2024-01-01', 1_000_000) ts
                FROM long_sequence(100_000)
            ) TIMESTAMP(ts) PARTITION BY HOUR""",
            """
            CREATE TABLE m AS (
                SELECT id, k, ('s' || k)::SYMBOL sk, k::VARCHAR vk, ts FROM (
                    SELECT x id, (x * 7 % 5_000 + CASE WHEN x % 50 = 0 THEN 10_000 ELSE 0 END)::INT k,
                        timestamp_sequence('2024-01-01T00:00:05', 10_000_000) ts
                    FROM long_sequence(10_000)
                )
            ) TIMESTAMP(ts) PARTITION BY HOUR"""
    };

    // HORIZON JOIN in the drivers of the master's scan over the tables of MEMORY_FLOOR_LOOKUP_TABLES, on an INT and a SYMBOL
    // key
    protected static final String[] MEMORY_FLOOR_HORIZON_SHAPES = {
            "SELECT l.id, h.offset, r.s FROM l HORIZON JOIN r ON (k) LIST (-1s, 1s) AS h",
            "SELECT l.id, h.offset, r.s FROM l HORIZON JOIN r ON (sk) LIST (0s) AS h"
    };

    // l of 20_000 rows, whose every 500th row looks up the oldest key of r, every 500th from the 251st a key r lacks, and
    // the others one of the 100 newest keys; r of 20_000 rows, one key a row, all before the rows of l, with a VARCHAR
    // payload of 100 to 199 bytes; in hourly partitions. The first search of each driver reads every key of r.
    protected static final String[] MEMORY_FLOOR_LOOKUP_TABLES = {
            """
            CREATE TABLE l AS (
                SELECT id, k, ('k' || k)::SYMBOL sk, ts FROM (
                    SELECT x id, (CASE WHEN x % 500 = 1 THEN 1 WHEN x % 500 = 251 THEN -1 ELSE 20_000 - x % 100 END)::INT k,
                        timestamp_sequence('2024-01-01', 1_000_000) ts
                    FROM long_sequence(20_000)
                )
            ) TIMESTAMP(ts) PARTITION BY HOUR""",
            """
            CREATE TABLE r AS (
                SELECT x id, x::INT k, ('k' || x)::SYMBOL sk, rpad(x::VARCHAR, (100 + x % 100)::INT, 's')::VARCHAR s,
                    timestamp_sequence('2023-12-31', 1_000_000) ts
                FROM long_sequence(20_000)
            ) TIMESTAMP(ts) PARTITION BY HOUR"""
    };

    protected static final int MEMORY_FLOOR_NARROW_ROWS = 200_000;

    // rows of fixed-size columns, 28 bytes of id, r, k and v a row, in hourly partitions of 36_000 rows
    protected static final String MEMORY_FLOOR_NARROW_TABLE = """
            CREATE TABLE n AS (
                SELECT x id, rnd_long() r, (x % 100)::INT k, rnd_double() v, timestamp_sequence('2024-01-01', 100_000) ts
                FROM long_sequence(""" + MEMORY_FLOOR_NARROW_ROWS + """
            )) TIMESTAMP(ts) PARTITION BY HOUR""";

    protected static final String MEMORY_FLOOR_TABLE = """
            CREATE TABLE t AS (
                SELECT x id, rnd_long() r, (x % 11)::INT k, rpad(x::VARCHAR, 1024, 'p')::VARCHAR s,
                    timestamp_sequence('2024-01-01', 1_000_000) ts
                FROM long_sequence(""" + MEMORY_FLOOR_ROWS + """
            )) TIMESTAMP(ts) PARTITION BY HOUR""";

    // the decompressed pages a window of each of MEMORY_FLOOR_PAGE_SHAPES reserves, from the layout of
    // MEMORY_FLOOR_PAGES_TABLE: a day's chunk of each column it reads is a single page, of 8 bytes a value for id and r,
    // and for s, of 64 bytes a value and lengths that take less than a byte a value, a few bytes of definition levels
    // aside
    protected static final long[] MEMORY_FLOOR_PAGE_BYTES = {8 * 86_400, 2 * 8 * 86_400, 2 * 8 * 86_400 + 65 * 86_400};

    // a computed 1 KiB payload, alone and under a filter, and a stored 64-byte one under a filter
    protected static final String[] MEMORY_FLOOR_PAGE_SHAPES = {
            "SELECT id, rpad(id::VARCHAR, 1024, 'p')::VARCHAR p FROM t",
            "SELECT id, rpad(id::VARCHAR, 1024, 'p')::VARCHAR p FROM t WHERE r > 0",
            "SELECT id, s FROM t WHERE r > 0"
    };

    // days of 86_400 rows, each a parquet row group whose chunks are single pages: 691_200 bytes of id values, 5.9 MB of
    // s values; the last day holds 27_200 rows
    protected static final String MEMORY_FLOOR_PAGES_TABLE = """
            CREATE TABLE t AS (
                SELECT x id, rnd_long() r, rpad(x::VARCHAR, 64, 's')::VARCHAR s, timestamp_sequence('2024-01-01', 1_000_000) ts
                FROM long_sequence(200_000)
            ) TIMESTAMP(ts) PARTITION BY DAY""";

    // a wide projection, a wide filter, a sort of wide rows and a parallel aggregate over wide rows
    protected static final String[] MEMORY_FLOOR_SHAPES = {
            "SELECT id, rpad(id::VARCHAR, 1024, 'p')::VARCHAR p FROM t",
            "SELECT id, rpad(id::VARCHAR, 1024, 'p')::VARCHAR p FROM t WHERE r > 0",
            "SELECT id, r, s FROM t ORDER BY r",
            "SELECT k, count() c, max(rpad(id::VARCHAR, 1024, 'p')) m FROM t GROUP BY k ORDER BY k"
    };

    protected static final String[][] FOLLOWING_ROWS_CALLS = {
            {"sum(v)", "sum(b.v)"}, {"avg(v)", "avg(b.v)"}, {"count(v)", "count(b.v)"}, {"count(*)", "count()"},
            {"min(v)", "min(b.v)"}, {"max(v)", "max(b.v)"}, {"first_value(v)", "max(CASE WHEN b.rn = $lo THEN b.v END)"},
            {"last_value(v)", "max(CASE WHEN b.rn = $hi THEN b.v END)"}, {"nth_value(v, 2)", "max(CASE WHEN b.rn = $lo + 1 THEN b.v END)"},
            {"sum(d)", "sum(b.d)"}, {"min(l)", "min(b.l)"}, {"max(l)", "max(b.l)"}, {"count(l)", "count(b.l)"},
            {"first_value(l)", "max(CASE WHEN b.rn = $lo THEN b.l END)"}, {"last_value(l)", "max(CASE WHEN b.rn = $hi THEN b.l END)"}
    };

    // preceding (-1 for UNBOUNDED) and following: frames inside partitions, longer than some, and longer than all
    protected static final long[][] FOLLOWING_ROWS_FRAMES = {
            {1, 1}, {0, 1}, {0, 3}, {-1, 2}, {4, 2}, {2, 40}, {60, 3_000}, {-1, 3_000}, {3_000, 1}
    };

    protected static final String[] SORT_KEY_COLUMNS = {
            "a_boolean", "a_byte", "a_short", "a_char", "a_int", "a_ipv4", "a_float", "a_long", "a_date", "a_double",
            "a_geobyte", "a_geoshort", "a_geoint", "a_geolong", "a_decimal8", "a_decimal16", "a_decimal32",
            "a_decimal64", "a_decimal128", "a_decimal256", "a_uuid", "a_long128", "a_long256", "a_string",
            "a_varchar", "a_symbol"
    };

    // the id of the row at which aggregateParFailing() failed
    protected static final Pattern AGGREGATE_PAR_FAILURE = Pattern.compile("^error: inconvertible value: (\\d+)00000 \\[LONG -> DECIMAL\\(5,0\\)]$", Pattern.MULTILINE);

    // a LIMIT of the whole query
    protected static final Pattern LIMITED = Pattern.compile("\\s+LIMIT [^()]*$", Pattern.CASE_INSENSITIVE);

    // a join whose rows of one probing row have no order among each other
    protected static final Pattern RELATIONAL_JOIN = Pattern.compile("(?<!(ASOF|LT|SPLICE|WINDOW|HORIZON) )JOIN ", Pattern.CASE_INSENSITIVE);

    // an ORDER BY of the whole query, which no bracket follows
    protected static final Pattern SORTED = Pattern.compile("ORDER BY [^()]*$", Pattern.CASE_INSENSITIVE);

    // DISTINCT, GROUP BY and the set operations without ALL
    protected static final Pattern UNORDERED_SETS = Pattern.compile("DISTINCT|GROUP BY|(UNION|EXCEPT|INTERSECT)\\s+(?!ALL)");

    // the storages of windows a driver of explicit reads holds at most, each of half its window budget or a partition at
    // most: the window it serves with the payload window of the rows a filter keeps of it, the window it reads ahead,
    // and a warm one
    protected static final int WINDOW_STORAGES = 3;

    protected static final String EXPRESSION_PART = "expression_part";

    // the note of the plan of a HORIZON JOIN whose offsets span more master rows than a step of the drivers holds
    // the rows of HORIZON_PARALLEL_TABLES' s
    protected static final long HORIZON_PARALLEL_SLAVE_ROWS = 40_000;

    // m of 50_000 rows, ten a second from 5_000s on, over two hourly partitions, of 2_000 keys; s of 40_000 rows, four
    // a second from 0.25s on, of the even keys of m, the latest of each 1_000 rows back
    protected static final String[] HORIZON_PARALLEL_TABLES = {
            "CREATE TABLE m AS (SELECT x id, x % 2_000 k, (5_000_000_000L + x * 100_000L)::TIMESTAMP ts FROM long_sequence(50_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR",
            "CREATE TABLE s AS (SELECT x id, (x * 2) % 2_000 k, (x * 250_000L)::TIMESTAMP ts FROM long_sequence(40_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR"
    };

    // wide arguments of aggregates, which a batch computes: text of 1 KiB a row computed from id, and arrays of 128 DOUBLEs
    // computed from a, over MEMORY_FLOOR_ROWS rows of 11 keys k and of 300 keys g in hourly partitions
    protected static final String MERGE_FIX_WIDE_TABLE = """
            CREATE TABLE t AS (
                SELECT x id, (x % 11)::INT k, (x % 300)::INT g, rnd_double_array(1, 0, 0, 128) a, timestamp_sequence('2024-01-01', 1_000_000) ts
                FROM long_sequence(""" + MEMORY_FLOOR_ROWS + """
            )) TIMESTAMP(ts) PARTITION BY HOUR""";

    protected static final String MERGE_FIX_COMPUTED_GROUPS = "SELECT id % 300 g, max(rpad(id::VARCHAR, 256, 'p')) m FROM t GROUP BY g ORDER BY g";

    // keyed VARCHAR and STRING arguments, keyless ones, a map that takes new groups in slices past the first of a batch,
    // grouping sets, and an array argument
    protected static final String[] MERGE_FIX_WIDE_SHAPES = {
            "SELECT k, max(rpad(id::VARCHAR, 1024, 'p')::VARCHAR) m, count(rpad(id::VARCHAR, 1024, 'q')) c FROM t GROUP BY k ORDER BY k",
            "SELECT min(rpad(id::VARCHAR, 1024, 'p')) m, max(rpad(id::VARCHAR, 1024, 'q')::VARCHAR) x FROM t",
            MERGE_FIX_COMPUTED_GROUPS,
            "SELECT k, min(rpad(id::VARCHAR, 1024, 'p')) m FROM t GROUP BY GROUPING SETS ((k), ()) ORDER BY k",
            "SELECT k, array_elem_max(a + a) m FROM t GROUP BY k ORDER BY k"
    };

    // a batch of new groups whose fourth key outgrows a small map page so far that the map grows past what one doubling
    // gives, and the look-up of that key again does not fit after the last group either, see
    // testMergeFixOrderGroupingSetsKeepTheirStatesWhenALookUpGrowsTheMapAgain
    protected static final String MERGE_FIX_ORDER_GROWING_KEYS = """
            CREATE TABLE t AS (
                SELECT x::INT k, x - 0.5 c0, CASE WHEN x IN (1, 2, 5) THEN 'a' WHEN x = 3 THEN 'b' ELSE rpad('x', 1000, 'x') END::VARCHAR c4,
                    CASE WHEN x = 5 THEN '2024-01-01T02:30'::TIMESTAMP ELSE '2024-01-01'::TIMESTAMP + (x - 1) * 600_000_000 END ts
                FROM long_sequence(5)
            ) TIMESTAMP(ts) PARTITION BY DAY""";

    protected static final AtomicInteger OPERAND_WIDE_CONSTRUCTIONS = new AtomicInteger();

    // the rows of the table of the task-wait arming tests, which read it in eight morsels
    protected static final long TASK_WAIT_ARMING_ROWS = 16_000;

    // HORIZON JOIN in the drivers of the scan of FRAME_KEEP_HORIZON_TABLES' m, on an INT key and by time alone
    protected static final String[] FRAME_KEEP_HORIZON_SHAPES = {
            "SELECT m.id, h.offset, u.id FROM m HORIZON JOIN u ON (k) LIST (-1s, 1s) AS h",
            "SELECT m.id, h.offset, h.timestamp, u.id FROM m HORIZON JOIN u u LIST (-1s, 1s) AS h"
    };

    // m of 216,000 rows, ten a second, in 6 hourly partitions of 36,000 rows; u of 31,000 rows, one every 0.7s from a
    // minute before m, over m's 6 hours; both of 100 keys
    protected static final String[] FRAME_KEEP_HORIZON_TABLES = {
            "CREATE TABLE m AS (SELECT x id, (x % 100)::INT k, timestamp_sequence('2024-01-01', 100_000) ts FROM long_sequence(216_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR",
            "CREATE TABLE u AS (SELECT x id, (x % 100)::INT k, timestamp_sequence('2023-12-31T23:59', 700_000) ts FROM long_sequence(31_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR"
    };

    // the bytes a frame of SEGMENT_FRAME_LOOKUP_TABLES' q decodes to: 36,000 rows of an 8-byte id, an 8-byte timestamp
    // and a 64-byte VARCHAR of 16 bytes of offsets and 64 of data, and a descriptor for each of its three columns
    protected static final long FRAME_ADMISSION_FRAME_BYTES = 36_000L * (Long.BYTES + Long.BYTES + 16 + 64) + 3 * RowGroupBuffers.CHUNK_STRUCT_SIZE;

    // the query memory limit at which only the head of a frame lookup's ordered gather holds the frames of
    // SEGMENT_FRAME_LOOKUP_TABLES' Parquet slave
    protected static final long FRAME_ADMISSION_LIMIT = 16L << 20;

    // the most bytes the pages of the decode of a frame of q take: what its rows take plain encoded
    protected static final long FRAME_ADMISSION_PAGE_BYTES = 36_000L * (Long.BYTES + Long.BYTES + Integer.BYTES + 64);

    // {query, a line of its plan} over SEGMENT_SHAPE_ROW_ID_TABLE, whose stages read the frame row ids of the rows of its scan
    protected static final String[][] SEGMENT_SHAPE_ROW_ID_SHAPES = {
            {"SELECT ts, first(v), last(v) FROM t SAMPLE BY 10m ALIGN TO FIRST OBSERVATION", "operation 0 restores scan order for the result"},
            {"SELECT ts, first(v), last(v) FROM t WHERE v > 2 SAMPLE BY 10m ALIGN TO FIRST OBSERVATION", "operation 0 restores scan order for the result"},
            // keyed groups come out in no order (legacy's parallel GROUP BY varies it), so the outer sort fixes it
            {"SELECT * FROM (SELECT s, first(v), last(v) FROM t WHERE v > 2) ORDER BY s", "Partial Group By"},
            // a sort over the rows a LIMIT keeps of a backward scan orders the rows of equal keys by their frame row ids
            {"SELECT * FROM (SELECT * FROM t ORDER BY ts DESC LIMIT 5_000) ORDER BY v, id", "order: ts desc"},
            {"SELECT * FROM (SELECT * FROM t WHERE v > 3 ORDER BY ts DESC LIMIT 5_000) ORDER BY v, id LIMIT 7", "order: ts desc"},
            {"SELECT * FROM (SELECT id, v + 1 w, ts FROM t WHERE v > 3 ORDER BY ts DESC LIMIT 5_000) ORDER BY w, id LIMIT 7", "order: ts desc"},
            {"SELECT * FROM (SELECT * FROM t WHERE s = 'k1' ORDER BY ts DESC LIMIT 900) ORDER BY v, id", "order: ts desc"}
    };

    // 20_000 rows a second apart in hourly partitions, whose ten values of v repeat, and a SYMBOL of seven values
    protected static final String SEGMENT_SHAPE_ROW_ID_TABLE = "CREATE TABLE t AS (SELECT x id, ('k' || (x % 7))::SYMBOL s, x * 7 % 10 v, "
            + "timestamp_sequence(0, 1_000_000) ts FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR";

    // {query, the plan line of its frame lookups} over SEGMENT_FRAME_LOOKUP_TABLES
    protected static final String[][] SEGMENT_FRAME_LOOKUP_SHAPES = {
            {"SELECT m.id, q.id FROM m ASOF JOIN q ON (vk)", "Frame Lookup"},
            {"SELECT m.id, h.offset, q.id FROM m HORIZON JOIN q ON (vk) LIST (-1s, 0s) AS h", "Horizon Join"}
    };

    // q of 1M rows, ten a second, whose 5_000 64-byte VARCHAR keys repeat in turn, in hourly partitions of 36,000 rows;
    // m of 100_000 rows, one a second over the same time, whose rows look up q's keys in another order
    protected static final String[] SEGMENT_FRAME_LOOKUP_TABLES = {
            "CREATE TABLE q (id LONG, vk VARCHAR PARQUET(DELTA_LENGTH_BYTE_ARRAY), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR",
            """
            INSERT INTO q
            SELECT x id, rpad((x % 5_000)::VARCHAR, 64, 'k')::VARCHAR vk, timestamp_sequence('2024-01-01', 100_000) ts
            FROM long_sequence(1_000_000)""",
            """
            CREATE TABLE m AS (
                SELECT x id, rpad((x * 7 % 5_000)::VARCHAR, 64, 'k')::VARCHAR vk, timestamp_sequence('2024-01-01T00:00:05', 1_000_000) ts
                FROM long_sequence(100_000)
            ) TIMESTAMP(ts) PARTITION BY HOUR"""
    };

    // the query memory limit at which the drivers of the scan of createSegmentFailureTable's table decode in windows
    protected static final long SEGMENT_FAILURE_LIMIT = 8L << 20;

    // a live view whose input filters and projects through runtime constants that count their closes
    protected static final String SERIAL_SCAN_BORROWING_VIEW = "SELECT ts, x * length(test_close_counter('p')) p, avg(x) OVER "
            + "(ORDER BY ts ROWS 10 PRECEDING) ma FROM base WHERE x > length(test_close_counter('w'))";

    protected static final String AGGREGATE_ORDERED_PARTITIONING = " TIMESTAMP(ts) PARTITION BY HOUR";

    // a value that fails at every third row past the first rows of the groups of k: a CHAR that is no digit
    protected static final String AGGREGATE_ORDERED_FAILS_OFTEN = "(CASE WHEN id % 3 = 0 AND id > 7 THEN 'x' ELSE '1' END::INT + id::INT)";

    // a table of every fixed type the ordered families take, with NULLs and special values; w and uw key arg_max() and
    // arg_min() with many ties, u with UUIDs whose words order otherwise as signed and as unsigned values; a name, a row
    // count and the partitioning clause format it
    protected static final String AGGREGATE_ORDERED_TABLE = """
            CREATE TABLE %s AS (SELECT x id, (x %% 7)::INT k, x %% 5_000 h, rnd_symbol('a', 'b', 'c', NULL) s,
            CASE WHEN x %% 11 = 0 THEN NULL ELSE rnd_long() END v,
            CASE x %% 13 WHEN 0 THEN NULL WHEN 1 THEN 1.7976931348623157e308 * (x + 1) WHEN 2 THEN -0.0 ELSE rnd_double() * 100 - 50 END d,
            CASE WHEN x %% 9 = 0 THEN NULL ELSE rnd_float() END f, CASE WHEN x %% 6 = 0 THEN NULL ELSE rnd_int() END i,
            x %% 9 = 0 t, rnd_byte() b, rnd_short() e, CASE WHEN x %% 5 = 0 THEN NULL ELSE rnd_char() END a,
            CASE WHEN x %% 8 = 0 THEN NULL ELSE rnd_date('1950-01-01', '2050-01-01', 0) END m, timestamp_sequence(0, 1_000_000) ts,
            CASE WHEN x %% 7 = 0 THEN NULL ELSE rnd_timestamp('1950-01-01', '2050-01-01', 0) END::TIMESTAMP_NS n,
            CASE WHEN x %% 4 = 0 THEN NULL ELSE rnd_ipv4() END x, CASE WHEN x %% 10 = 0 THEN NULL ELSE rnd_geohash(30) END g,
            CASE WHEN x %% 17 = 0 THEN NULL ELSE x %% 13 END w,
            CASE x %% 6 WHEN 0 THEN NULL WHEN 1 THEN 'ffffffff-ffff-ffff-ffff-ffffffffffff'::UUID WHEN 2 THEN '00000000-0000-0001-8000-000000000000'::UUID
              WHEN 3 THEN '00000000-0000-0001-7fff-ffffffffffff'::UUID ELSE rnd_uuid4() END u,
            CASE x %% 3 WHEN 0 THEN '11111111-1111-1111-1111-111111111111'::UUID WHEN 1 THEN NULL ELSE 'ffffffff-ffff-ffff-0000-000000000000'::UUID END uw,
            CASE WHEN x %% 6 = 0 THEN NULL ELSE rnd_long256() END hl, rnd_decimal(2, 1, 4) q1, rnd_decimal(4, 2, 4) q2, rnd_decimal(9, 3, 4) q4,
            rnd_decimal(18, 4, 4) q8, rnd_decimal(38, 5, 4) q16, rnd_decimal(76, 6, 4) q32
            FROM long_sequence(%d))%s""";

    // a table of text and array values for the ordered families of values of variable size: empty and NULL text,
    // non-ASCII and 4-byte UTF-8 characters, values past any inline part, arrays of one, two and three dimensions, empty
    // and NULL; d, i, l and n key arg_max() and arg_min() with NULLs and many ties; a name, a row count and the
    // partitioning clause format it
    protected static final String AGGREGATE_TEXT_TABLE = """
            CREATE TABLE %s AS (SELECT x id, (x %% 7)::INT k, x %% 5_000 h, rnd_symbol('a', 'b', 'c', NULL) s,
            CASE x %% 9 WHEN 0 THEN NULL WHEN 1 THEN '' WHEN 2 THEN 'ünï' WHEN 3 THEN '𝄞 four bytes' WHEN 4 THEN rpad('long ', 300, 'é')
              ELSE rnd_str('a', 'b', 'Bc', 'abcdefghijkl') END st,
            CASE x %% 8 WHEN 0 THEN NULL WHEN 1 THEN '' WHEN 2 THEN 'ünï' WHEN 3 THEN '𝄞 four bytes' WHEN 4 THEN rpad('long ', 300, 'é')
              ELSE rnd_str('a', 'b', 'Bc', 'abcdefghijkl') END::VARCHAR vc,
            CASE x %% 6 WHEN 0 THEN NULL WHEN 1 THEN '{}'::DOUBLE[] WHEN 2 THEN ARRAY[1.5, NULL, 1.7976931348623157e308 * (x + 1), -0.0] ELSE ARRAY[x * 1.0, x / 3.0] END a1,
            CASE x %% 5 WHEN 0 THEN NULL WHEN 1 THEN '{}'::DOUBLE[][] ELSE ARRAY[[x * 1.0, 2.0], [x / 7.0, NULL]] END a2,
            CASE x %% 4 WHEN 0 THEN NULL ELSE ARRAY[[[x * 1.0]], [[-1.0 * x]]] END a3,
            CASE WHEN x %% 13 = 0 THEN NULL ELSE (x %% 11) / 2.0 END d, CASE WHEN x %% 10 = 0 THEN NULL ELSE (x %% 17)::INT END i,
            CASE WHEN x %% 12 = 0 THEN NULL ELSE x %% 23 END l, CASE WHEN x %% 14 = 0 THEN NULL ELSE (x %% 29)::TIMESTAMP END n,
            timestamp_sequence(0, 1_000_000) ts FROM long_sequence(%d))%s""";

    // the ordered calls of variable-size values over every type and key they take
    protected static final String AGGREGATE_TEXT_CALLS = "first(st) fst, last(st) lst, first_not_null(st) fnst, last_not_null(st) lnst, first(vc) fvc, "
            + "last(vc) lvc, first_not_null(vc) fnvc, last_not_null(vc) lnvc, first(a1) fa1, last(a1) la1, first_not_null(a1) fna1, "
            + "last_not_null(a1) lna1, first(a2) fa2, last(a2) la2, first_not_null(a2) fna2, last_not_null(a2) lna2, first(a3) fa3, "
            + "last_not_null(a3) lna3, arg_max(vc, d) xd, arg_min(vc, d) nd, arg_max(vc, i) xi, arg_min(vc, i) ni, arg_max(vc, l) xl, "
            + "arg_min(vc, l) nl, arg_max(vc, n) xn, arg_min(vc, n) nn";

    // a VARCHAR that fails at every third row past the first rows of the groups of k: a CHAR that is no digit
    protected static final String AGGREGATE_TEXT_FAILS_OFTEN = "(CASE WHEN id % 3 = 0 AND id > 7 THEN 'x' ELSE '1' END::INT + id::INT)::VARCHAR";

    // every family of AG-SETS over a column of each type it reads, with its constant arguments
    protected static final String AGGREGATE_SETS_CALLS = """
            count_distinct(i) cdi, count_distinct(l) cdl, count_distinct(x4) cdx, count_distinct(s) cds, count_distinct(u) cdu,
            count_distinct(w) cdw, count_distinct(st) cdst, count_distinct(vc) cdvc,
            approx_count_distinct(i) aci, approx_count_distinct(l) acl, approx_count_distinct(x4) acx, approx_count_distinct(s) acs,
            approx_count_distinct(i, 4) aci4, approx_count_distinct(l, 18) acl18, approx_count_distinct(x4, 5) acx5, approx_count_distinct(s, 10) acs10,
            mode(t) mt, mode(l) ml, mode(d) md, mode(st) mst, mode(s) ms, mode(vc) mvc,
            string_distinct_agg(st, ',') sdst, string_distinct_agg(s, ';') sds, string_distinct_agg(vc, ',') sdvc, string_distinct_agg(vc, 'é') sdve,
            min(st) mist, max(st) mast, min(vc) mivc, max(vc) mavc""";

    // every family of AG-SEQ over a column of each type it reads, with its constant arguments
    // the zeros that a percentile of a DOUBLE may return lose their sign: of equal zeros the kernels take the one that
    // sorts first, and legacy the one that its quickselect leaves there
    protected static final String AGGREGATE_SEQ_CALLS = """
            string_agg(st, ',') sast, string_agg(vc, ';') savc, string_agg(vc, 'é') save, isOrdered(l) iol, isOrdered(x4) iox, isOrdered(id) ioi,
            percentile_cont(d, 0.5) + 0.0 pc, percentile_disc(d, 0.25) + 0.0 pd, percentile_disc(l, 0.9) pdl, quantile_cont(d, 0.1) + 0.0 qc, quantile_disc(d, 1.0) + 0.0 qd,
            quantile_disc(l, 0.0) qdl, percentile_cont(d, ARRAY[0.1, 0.5, 0.99]) + 0.0 mpc, percentile_disc(d, ARRAY[0.0, 1.0, 0.33]) + 0.0 mpd,
            quantile_cont(d, ARRAY[0.5]) + 0.0 mqc, quantile_disc(d, ARRAY[0.75, 0.25]) + 0.0 mqd, approx_percentile(p, 0.5) ap, approx_median(p) am,
            approx_percentile(p, ARRAY[0.25, 0.75, 1.0]) amp, array_agg(d) aa, array_agg(arr) aaa, array_elem_sum(arr) aes,
            array_elem_avg(arr2) aea, array_elem_max(arr2) aem, array_elem_min(arr) aen, array_elem_avg(arr) aea1, array_elem_sum(arr2) aes2,
            sparkline(d) sp, sparkline(d, 0, 100, 5) spw, sparkline(d, NULL, 50, 30) spn, twap(d, ts) tw""";

    // the calls of AGGREGATE_HDR_CALLS of at most 3 digits, whose histograms legacy's functions read back fast enough for
    // many groups: a packed histogram of 5 digits reads its millions of indexes one by one
    protected static final String AGGREGATE_HDR_LOW_PRECISION_CALLS = """
            approx_median(d) amd, approx_median(d, 0) amd0, approx_median(d, 2) amd2, approx_median(d, 3) amd3, approx_median(l) aml,
            approx_median(l, 1) aml1, approx_median(p, 3) amp3, approx_percentile(d, 0.99) apd, approx_percentile(d, 0.25, 1) apd1,
            approx_percentile(d, 0.75, 3) apd3, approx_percentile(l, 0.0, 0) apl0, approx_percentile(l, 0.5, 2) apl2, approx_percentile(p, 0.75, 3) app3,
            approx_percentile(d, ARRAY[0.0, 0.5, 1.0]) mpd, approx_percentile(d, ARRAY[0.25, 0.75], 3) mpd3, approx_percentile(p, ARRAY[0.1, 0.99], 0) mpp0""";

    // every routed signature of approx_median() and approx_percentile() over a DOUBLE and a LONG, at each precision
    protected static final String AGGREGATE_HDR_CALLS = """
            approx_median(d) amd, approx_median(d, 0) amd0, approx_median(d, 1) amd1, approx_median(d, 2) amd2, approx_median(d, 3) amd3,
            approx_median(d, 4) amd4, approx_median(d, 5) amd5, approx_median(l) aml, approx_median(l, 0) aml0, approx_median(l, 1) aml1,
            approx_median(p, 2) amp2, approx_median(l, 3) aml3, approx_median(l, 4) aml4, approx_median(p, 5) amp5,
            approx_percentile(d, 0.99) apd, approx_percentile(d, 0.0, 0) apd0, approx_percentile(d, 0.25, 1) apd1, approx_percentile(d, 0.5, 2) apd2,
            approx_percentile(d, 0.75, 3) apd3, approx_percentile(d, 0.9, 4) apd4, approx_percentile(d, 1.0, 5) apd5,
            approx_percentile(l, 0.99) apl, approx_percentile(l, 0.0, 0) apl0, approx_percentile(p, 0.25, 1) app1, approx_percentile(l, 0.5, 2) apl2,
            approx_percentile(p, 0.75, 3) app3, approx_percentile(l, 0.9, 4) apl4, approx_percentile(l, 1.0, 5) apl5,
            approx_percentile(d, ARRAY[0.0, 0.5, 1.0]) mpd, approx_percentile(d, ARRAY[0.1, 0.99], 2) mpd2, approx_percentile(d, ARRAY[0.25, 0.75], 3) mpd3,
            approx_percentile(d, ARRAY[0.5], 5) mpd5, approx_percentile(l, ARRAY[0.0, 0.5, 1.0]) mpl, approx_percentile(p, ARRAY[0.1, 0.99], 0) mpp0,
            approx_percentile(l, ARRAY[0.25, 0.75], 4) mpl4, approx_percentile(l, ARRAY[0.5], 5) mpl5""";

    /**
     * Every statistical aggregate over the columns of {@link #createAggregateStatsTable}, then over converted columns,
     * computed values, constants and bind variable $1, a DOUBLE.
     */
    /**
     * The keys of {@link #aggregateParTableQuery}'s column k, once each, which a join on k = kk matches every row of
     * such a table to once, keeping its rows and their order.
     */
    protected static final String AGGREGATE_PAR_KEYS = "CREATE TABLE ak AS (SELECT (x - 1)::INT kk FROM long_sequence(13))";

    // the sum of a narrow DECIMAL of a table of aggregateParTableQuery()
    protected static final String AGGREGATE_PAR_DECIMAL_SUM = "sum(dec::DECIMAL(4, 2)) os";

    // the elements, the commas and the brackets of an array, one by one
    protected static final Pattern ARRAY_PART = Pattern.compile("(?<=[\\[\\],])|(?=[\\[\\],])");

    // how a printed cell ends that tells its type
    protected static final String DOUBLE_CELL = ":DOUBLE";

    protected static final String FLOAT_CELL = ":FLOAT";

    // what the latest rows of the first 4 LATEST_ROWS_SCAN_SHAPES hold over a native scan, measured at 3.0 to 3.4 MB:
    // the map of the 10,000 keys, a scan row id and an input ordinal for each, and an emitted batch of 2,048 payloads
    protected static final long LATEST_ROWS_MEMORY_LIMIT = 6L << 20;

    // LATEST ON over lw, which keeps the scan row id of the latest row of each key: over a derived input, whose winners
    // come out in the order of their keys' first rows; over the table read newest first, through a filter that passes
    // the scan's rows on, and over an input read backward, whose winners come out in table order; and over SYMBOL keys,
    // whose scan stops once every key the table holds, or every listed key, has won
    protected static final String[] LATEST_ROWS_SCAN_SHAPES = {
            "SELECT * FROM (SELECT * FROM lw WHERE x > 0) LATEST ON ts PARTITION BY k",
            "SELECT * FROM lw LATEST ON ts PARTITION BY k",
            "SELECT * FROM lw WHERE x % 3 <> 1 LATEST ON ts PARTITION BY k",
            "SELECT * FROM (SELECT * FROM lw ORDER BY ts DESC) LATEST ON ts PARTITION BY k",
            "SELECT * FROM lw LATEST ON ts PARTITION BY s",
            "SELECT * FROM lw WHERE s IN ('s3', 's17', 's40') LATEST ON ts PARTITION BY s"
    };

    // 30,000 rows of a 512-byte VARCHAR payload in 9 hourly partitions: 10,000 keys k of 3 rows each, 50 keys s
    protected static final String LATEST_ROWS_WIDE = latestRowsWide(30_000);

    /**
     * Queries whose batch plans have parallel stages where a context offers several drivers, over the tables
     * {@link #planCapacityTables} creates: a filtered scan, aggregates by key, a hash join, an ASOF join, a sort with a
     * limit and a distinct.
     */
    protected static final String[] PLAN_CAPACITY_QUERIES = {
            "SELECT x, k FROM plan_capacity WHERE x % 7 = 0",
            "SELECT k, count(), sum(x) FROM plan_capacity GROUP BY k ORDER BY k",
            "SELECT s, max(x), min(ts) FROM plan_capacity WHERE k > 10 GROUP BY s ORDER BY s",
            "SELECT c.k, c.v, count() FROM plan_capacity p JOIN plan_capacity_keys c ON (k) GROUP BY c.k, c.v ORDER BY c.k",
            "SELECT p.x, q.x, q.ts FROM plan_capacity p ASOF JOIN plan_capacity q ON (s) WHERE p.x % 997 = 0",
            "SELECT x, ts FROM plan_capacity ORDER BY x DESC LIMIT 5",
            "SELECT DISTINCT k FROM plan_capacity ORDER BY k"
    };

    // the shapes whose stages share objects of an execution by handle: the builds of hash steps, over a scan and over a
    // fan-out that relays the first build, the copies of block join steps, the rows nothing matched of FULL and RIGHT
    // steps, the counts of a counting probe, the frames of a lookup's, a horizon join's and a window join's table,
    // top-k candidates, partial aggregates and buckets, the preparation of a parallel SAMPLE BY, the symbol keys and
    // the scalar copies of filters, the directory and the partials of a set operation and a shared result
    protected static final String[] SHARED_OBJECT_SHAPES = {
            "SELECT so_t.id, so_u.w, so_b.c FROM so_t JOIN so_u ON so_t.k = so_u.k JOIN so_b ON so_t.k = so_b.lo",
            "SELECT so_t.id, so_u.k, so_u.w FROM so_t FULL JOIN so_u ON so_t.k = so_u.k",
            "SELECT so_t.id, so_u.k, so_b.c FROM so_t FULL JOIN so_u ON so_t.k = so_u.k LEFT JOIN so_b ON so_u.k = so_b.lo",
            "SELECT so_t.id, so_u.k, so_b.c FROM so_t FULL JOIN so_u ON so_t.k = so_u.k JOIN so_b ON so_u.k > so_b.lo + 100",
            "SELECT so_t.id, so_b.c FROM so_t FULL JOIN so_b ON so_t.k > so_b.lo + 90",
            "SELECT so_t.id, so_b.c, so_u.w FROM so_t JOIN so_b ON so_t.k > so_b.lo + 80 FULL JOIN so_u ON so_t.k = so_u.k - 50",
            "SELECT count() FROM so_t JOIN so_u ON so_t.k = so_u.k",
            "SELECT count() FROM so_t RIGHT JOIN so_u ON so_t.k = so_u.k",
            "SELECT a.id, so_u.w FROM (SELECT id, k FROM so_t WHERE id % 3 = 0 LIMIT 5_000) a JOIN so_u ON a.k = so_u.k",
            "SELECT so_t.id, so_q.x FROM so_t ASOF JOIN so_q ON (k)",
            "SELECT so_t.id, so_q.x, so_u.w FROM so_t ASOF JOIN so_q ON (k) JOIN so_u ON so_t.k = so_u.k",
            "SELECT id, v FROM so_t ORDER BY v DESC LIMIT 10",
            "SELECT k, sum(id) total FROM so_t GROUP BY k ORDER BY k",
            "SELECT ts, count() c, sum(id) total FROM so_t SAMPLE BY 10m ALIGN TO FIRST OBSERVATION",
            // the preparation that reads the first observation builds the projection the plan described with it
            "SELECT ts, count() c, sum(r) total FROM (SELECT ts, id * 2 r FROM so_t) SAMPLE BY 10m FILL(NULL) ALIGN TO FIRST OBSERVATION",
            "SELECT id FROM so_t WHERE s ~ '^a'",
            "SELECT id FROM so_t WHERE v > (SELECT max(w) FROM so_u)",
            "SELECT k, count() c FROM (SELECT k FROM so_t UNION ALL SELECT k FROM so_t WHERE id < 5_000) GROUP BY k ORDER BY k",
            "SELECT count() FROM (SELECT k FROM so_t INTERSECT SELECT k FROM so_u)",
            "SELECT so_t.id, h.offset, so_q.x FROM so_t HORIZON JOIN so_q ON (k) LIST (-5s, 0s) AS h",
            "SELECT so_t.id, sum(so_q.x) s FROM so_t WINDOW JOIN so_q ON (k) RANGE BETWEEN 10 seconds PRECEDING AND 10 seconds FOLLOWING",
            "SELECT u.k, l.id FROM so_u u JOIN LATERAL (SELECT id FROM so_t WHERE k = u.k AND id < 300 UNION ALL SELECT id FROM so_t WHERE k = u.k AND id > 19_900) l ORDER BY 1, 2"
    };

    // the bytes a warm execution over ten times the driving rows may allocate beyond one over the rows, on the consumer
    // and on the workers, whose drivers also take a lease or a buffer more now and then as more batches are in flight
    // at once: an allocation in each batch would add one for each of the hundreds of batches more
    protected static final long ZERO_GC_CONSUMER_SLACK = 4_096;

    protected static final long ZERO_GC_WORKER_SLACK = 16_384;

    // a STRING s of 22 texts and NULLs, the same as a table SYMBOL sy, over hourly partitions
    protected static final String SUPPORT_SOURCE_SYMBOLS_TABLE = "CREATE TABLE ds AS (SELECT x, CASE WHEN x % 7 = 0 THEN NULL ELSE 'v' || (x % 23) END s,"
            + " (CASE WHEN x % 7 = 0 THEN NULL ELSE 'v' || (x % 23) END)::SYMBOL sy, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(20_000))"
            + " TIMESTAMP(ts) PARTITION BY HOUR";

    protected static final String[] WAIT_PREDICATE_JOINS = {"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"};

    @Override
    @Before
    public void setUp() {
        super.setUp();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        // the drivers of a few rows show what those of many do
        engine.getBatchTestHooks().setSmallDataShared(true);
    }

    @Override
    @After
    public void tearDown() throws Exception {
        sqlExecutionContext.setQueryEngine(configuration.getSqlQueryEngine());
        sqlExecutionContext.restoreToDefaultPageFrameSizes();
        super.tearDown();
    }

    /**
     * Asserts that the least an execution over more rows allocates, {@code large}, is no more than the least one over
     * fewer rows does, {@code small}, which runs first: the JIT compiler can remove an allocation between the two.
     */
    protected static void assertAllocatesNoMore(String shape, long small, long large) {
        Assert.assertTrue(shape + ": " + small + " then " + large, large <= small);
    }

    protected static void assertBufferOwnerPinnedValues(String sql, LongList addresses, LongList values) {
        for (int i = 0, n = addresses.size(); i < n; i++) {
            Assert.assertEquals(sql, values.getQuick(i), Unsafe.getLong(addresses.getQuick(i)));
        }
    }

    /**
     * Checks that a GROUP BY whose execution ended keeps no more than a few KiB of kernel objects for the next one. The memory
     * of the groups was {@code before} bytes before the first execution.
     */
    protected static void assertIdleGroupMemory(String message, long before) {
        final long idle = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION) - before;
        Assert.assertTrue(message + ", idle=" + idle, idle <= MAX_IDLE_GROUP_BYTES);
    }

    /**
     * Asserts that {@code plan} shows {@code operation} once, on one worker, with {@code note} as a note of its own.
     */
    protected static void assertJoinChainCoverageNote(String plan, String operation, String note) {
        final List<String[]> table = plan.lines().filter(line -> line.startsWith("|")).map(line -> line.split("\\|")).toList();
        final int workers = Arrays.asList(table.get(0)).indexOf(" Workers ");
        int opCol = 2;
        for (int c = 1; c < table.get(0).length; c++) {
            if ("Operation".equals(table.get(0)[c].strip())) {
                opCol = c;
                break;
            }
        }
        final int operationCol = opCol;
        final List<String[]> rows = table.stream().skip(1).filter(cells -> {
            final String cell = cells[operationCol].strip();
            return cell.substring(cell.lastIndexOf('\u2500') + 1).equals(operation);
        }).toList();
        Assert.assertEquals(plan, 1, rows.size());
        Assert.assertEquals(plan, "1", rows.get(0)[workers].strip());
        TestUtils.assertContains(plan, "  - operation " + rows.get(0)[1].replace('*', ' ').strip() + " " + note + "\n");
    }

    /**
     * Compiles each of {@code queries} on the batch engine once for every event of each kind its generation passes,
     * failing that event, see {@link PlanningFailure}: each failure fails the compilation with its error and leaves no
     * reader open, and a generation that recovers from one returns legacy's rows; the plan then compiles and returns
     * legacy's rows.
     */
    /**
     * Opens the batch factory of each of {@code queries} once for every step of its open, failing that step through
     * {@link BatchTestHooks#setPendingInjection}, which throws at it: each failure fails the open with its error after
     * the drivers before it attached to the objects of the execution they share and before the others did, and leaves
     * no reader open; the same factory then returns legacy's rows, so the readers that attached released each shared
     * object, and the next execution opens it again.
     */
    /**
     * The tables of the queries of the open failures of the objects that the drivers of an execution share, see
     * {@link #hashSplitAssertOpenFailuresReleaseSharedObjects}: a probe table {@code t} in hourly partitions with the
     * builds {@code u} and {@code w} of its keys {@code k} and {@code j}, a slave {@code s} of its time, a master
     * {@code m} with a slave {@code q} of its time, and the inputs {@code a}, {@code b} and {@code c} of an OUTER CROSS
     * join.
     */
    protected static void hashSplitTables(CairoEngine engine, SqlExecutionContext context) throws SqlException {
        engine.execute("CREATE TABLE t AS (SELECT x::INT id, (x % 6)::INT k, (x % 4)::INT j, timestamp_sequence('2024-01-01', 60_000_000L) ts"
                + " FROM long_sequence(2_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
        engine.execute("CREATE TABLE u AS (SELECT (x % 5)::INT k, (x * 10)::INT v FROM long_sequence(10))", context);
        engine.execute("CREATE TABLE w AS (SELECT (x / 2 * 7 - 300)::INT lo, (x % 4)::INT j, x * 100 c FROM long_sequence(700))", context);
        engine.execute("CREATE TABLE s AS (SELECT (x % 4)::INT j, x v, timestamp_sequence('2024-01-01', 90_000_000L) ts"
                + " FROM long_sequence(300)) TIMESTAMP(ts) PARTITION BY HOUR", context);
        engine.execute("CREATE TABLE m AS (SELECT x id, (x % 5)::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts"
                + " FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
        engine.execute("CREATE TABLE q AS (SELECT x id, (x % 5)::INT k, timestamp_sequence('2024-01-01', 3_000_000) ts"
                + " FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
        engine.execute("CREATE TABLE a AS (SELECT x::INT x FROM long_sequence(2))", context);
        engine.execute("CREATE TABLE b AS (SELECT (x * 2 - 1)::INT x FROM long_sequence(2))", context);
        engine.execute("CREATE TABLE c AS (SELECT x::INT x FROM long_sequence(4))", context);
    }

    /**
     * Asserts that the batch factory of {@code sql}, compiled with a request for the row ids of {@code table}, keeps
     * none and returns legacy's rows.
     */
    protected static void assertSupportErrorOnBothEngines(String sql, int position, String message) throws Exception {
        assertSupportErrorOnBothEngines(sql, position, message, sqlExecutionContext);
    }

    /**
     * Asserts that both engines fail {@code sql} in {@code context} with {@code message} at {@code position}.
     */
    protected static void assertSupportErrorOnBothEngines(String sql, int position, String message, SqlExecutionContext context) throws Exception {
        assertExceptionNoLeakCheck(sql, position, message, context);
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            assertExceptionNoLeakCheck(sql, position, message, context);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * Asserts that the join of {@code sql}, the first operation EXPLAIN names a join, runs on {@code workers} drivers.
     */
    protected static void assertWaitPredicateJoinWorkers(SqlCompiler compiler, SqlExecutionContext context, String sql, int workers) throws SqlException {
        final StringSink plan = new StringSink();
        // the drivers call the function as well
        TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
            @Override
            public boolean canReadAhead() {
                return true;
            }
        });
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
        } finally {
            TestLatchedCounterFunctionFactory.reset(null);
            context.setQueryEngine(previousEngine);
        }
        final String join = plan.toString().lines().filter(line -> line.contains("Join")).findFirst().orElseThrow();
        Assert.assertTrue(plan.toString(), join.endsWith("|       " + workers + " |"));
    }

    /**
     * The position and message of the error that the open of a cursor of {@code factory} fails with, or null.
     */
    protected static @Nullable String correctOpenFailure(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(context)) {
            Assert.assertNotNull(cursor.getRecord());
            return null;
        } catch (CairoException e) {
            return e.getPosition() + ": " + e.getFlyweightMessage();
        }
    }

    /**
     * Tables {@code sx}, whose symbol k is indexed, and {@code sy}, whose k is not.
     */
    protected static void createOpenWaitKeyTables() throws SqlException {
        execute("CREATE TABLE sx AS (SELECT x::TIMESTAMP ts, ('k' || (x % 4))::SYMBOL k, x v FROM long_sequence(20)), INDEX(k) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE sy AS (SELECT x::TIMESTAMP ts, ('k' || (x % 4))::SYMBOL k, x v FROM long_sequence(20)) TIMESTAMP(ts) PARTITION BY DAY");
    }

    /**
     * The message of the failure of an open of {@code factory} under {@code context} while {@code isDenied} denies
     * every read of a table, see {@link #testDescribedEmptiedInputChecksItsReadsInOneOrder}.
     */
    protected static String describedDenial(RecordCursorFactory factory, SqlExecutionContext context, boolean[] isDenied) {
        isDenied[0] = true;
        try {
            return Assert.assertThrows(CairoException.class, () -> factory.getCursor(context).close()).getFlyweightMessage().toString();
        } finally {
            isDenied[0] = false;
        }
    }

    /**
     * Runs {@code code} while a guard applies the WAL after five seconds, which ends a wait that waits in place, and
     * fails then: the open of {@code sql} must suspend at its waits instead.
     */
    protected static void guardOpenWait(String sql, TestUtils.LeakProneCode code) throws Exception {
        final AtomicBoolean isInPlace = new AtomicBoolean();
        final CountDownLatch done = new CountDownLatch(1);
        final Thread guard = new Thread(() -> {
            try {
                if (!done.await(5, TimeUnit.SECONDS)) {
                    isInPlace.set(true);
                    drainWalQueue();
                }
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            } finally {
                Path.clearThreadLocals();
            }
        });
        guard.start();
        try {
            code.run();
        } finally {
            done.countDown();
            guard.join();
        }
        Assert.assertFalse(sql + " waited in place", isInPlace.get());
    }

    /**
     * What the latest rows of the joins of one batch execution of {@code sql} keep, once it read every row: how many
     * keep the scan row ids of their rows over a table's frames, and how many keep locators and copies of their rows.
     */
    protected static String latestRows(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (
                BatchMetrics metrics = BatchMetrics.open();
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            while (cursor.hasNext()) {
                Assert.assertNotNull(cursor.getRecord());
            }
            return "frames=" + metrics.get(PlanAnalysis.Metric.FRAME_LATEST_ROWS)
                    + " copies=" + metrics.get(PlanAnalysis.Metric.COPIED_LATEST_ROWS);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * What {@link #latestRows} reads where the latest rows of {@code frames} joins keep the scan row ids of their rows
     * and those of {@code copies} joins keep copies of them; explicit reads keep no frames to read a row by its row id,
     * so the latest rows of every join keep copies.
     */
    protected static String latestRowStores(int frames, int copies) {
        return isExplicitRead() ? "frames=0 copies=" + (frames + copies) : "frames=" + frames + " copies=" + copies;
    }

    /**
     * Queries whose scan reads, as it opens, the bound of its intervals from a sub-query whose own open waits on
     * {@code waits}, the start of a CASE that waits for the WAL of {@code waiting}; one reads bind variable $1.
     */
    protected static String[] openWaitBoundQueries(String waits) {
        final String first = "(SELECT min(ts) FROM (SELECT ts FROM w LIMIT " + waits + "4 END))";
        return new String[]{
                "SELECT v FROM w WHERE ts BETWEEN 2::TIMESTAMP AND (SELECT max(ts) FROM w WHERE v IN (" + waits + "10 ELSE 2 END, 3))",
                "SELECT v FROM w WHERE ts > " + first + " ORDER BY ts DESC",
                "SELECT v FROM w WHERE ts < (SELECT max(ts) FROM w WHERE v IN (" + waits + "10 ELSE 2 END, 3)) AND v > 3",
                "SELECT v FROM w WHERE ts > (SELECT min(ts) FROM (SELECT ts FROM w LIMIT " + waits + "$1 END))",
                "SELECT a.v, b.v FROM w a JOIN (w WHERE ts > " + first + ") b ON a.v = b.v ORDER BY a.v",
                "SELECT ts, count() FROM w WHERE ts > " + first + " SAMPLE BY 10U",
                "SELECT v FROM w WHERE v < 3 UNION ALL SELECT v FROM w WHERE ts > " + first
        };
    }

    /**
     * Queries whose scan or LATEST ON reads its keys, as it opens, from a sub-query whose own open waits on
     * {@code waits}, the start of a CASE that waits for the WAL of {@code waiting}: index reads of {@code sx} and a
     * LATEST ON of {@code sy}, which filters its keys.
     */
    protected static String[] openWaitKeyQueries(String waits) {
        final String keys = "(SELECT k FROM sx LIMIT " + waits + "2 END)";
        return new String[]{
                "SELECT v FROM sx WHERE k IN (SELECT k FROM sx WHERE v IN (" + waits + "1 ELSE 2 END, 3))",
                "SELECT v FROM sx WHERE k IN " + keys + " ORDER BY v DESC",
                "SELECT * FROM sx WHERE k IN " + keys + " LATEST ON ts PARTITION BY k",
                "SELECT * FROM sy WHERE k IN (SELECT k FROM sy LIMIT " + waits + "2 END) LATEST ON ts PARTITION BY k",
                "WITH c AS (SELECT k, v FROM sx WHERE k IN " + keys + ") SELECT k, count() FROM c GROUP BY k ORDER BY k",
                "SELECT v FROM sx WHERE v < 3 UNION ALL SELECT v FROM sx WHERE k IN " + keys
        };
    }

    protected static String printFactoryRows(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        final StringSink sink = new StringSink();
        final StringSink row = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(factory.getMetadata(), sink);
            while (cursor.hasNext()) {
                row.clear();
                CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), row);
                sink.put(row);
            }
        }
        return sink.toString();
    }

    /**
     * The rows of {@code sql} as legacy prints them.
     */
    protected static String printed(String sql) throws SqlException {
        final StringSink rows = new StringSink();
        printSql(sql, rows);
        return rows.toString();
    }

    /**
     * Registers {@code name(L)}, which returns its argument and fails at values 4 and 6, each with a message of its own,
     * with {@code EntryLockedException} or, {@code isLimit}, {@code LimitOverflowException}: the flyweight of the
     * fiber that evaluates the value. Legacy calls the function, and so does the batch engine where it evaluates a
     * value for one row, as a Top K's projection of the rows it emits; elsewhere the batch engine evaluates the kernel.
     */
    protected static void registerCorrectFlyweightFailure(String name, boolean isLimit) throws SqlException {
        final ObjList<FunctionFactoryDescriptor> descriptors = new ObjList<>();
        descriptors.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
            @Override
            public int getResultType(IntList argTypes) {
                return ColumnType.LONG;
            }

            @Override
            public String getSignature() {
                return name + "(L)";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList positions, CairoConfiguration configuration, SqlExecutionContext context) {
                final Function arg = args.getQuick(0);
                return new LongFunction() {
                    @Override
                    public void close() {
                        arg.close();
                    }

                    @Override
                    public long getLong(Record rec) {
                        return correctFlyweightValue(arg.getLong(rec), isLimit);
                    }

                    @Override
                    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
                        arg.init(symbolTableSource, executionContext);
                    }
                };
            }
        }));
        engine.getFunctionFactoryCache().getFactories().put(name, descriptors);
    }

    protected static long correctFlyweightValue(long value, boolean isLimit) {
        if (value == 4 || value == 6) {
            throw isLimit ? LimitOverflowException.instance().put("limit at row ").put(value) : EntryLockedException.instance("row " + value);
        }
        return value;
    }

    /**
     * A JSON array of {@code n} objects {"s":"k1"} to {"s":"kn"}, which {@code end} closes.
     */
    protected static String correctJsonObjects(int n, String end) {
        final StringSink sink = new StringSink();
        sink.put('[');
        for (int i = 1; i <= n; i++) {
            if (i > 1) {
                sink.put(',');
            }
            sink.put("{\"s\":\"k").put(i).put("\"}");
        }
        return sink.put(end).toString();
    }

    protected static void assertSpliceParquetParallel(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected,
            int maxDecodes
    ) throws Exception {
        final StringSink actual = new StringSink();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final PlanAnalysis evidence;
            try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                CursorPrinter.println(factory.getMetadata(), actual);
                while (cursor.hasNext()) {
                    CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                }
                evidence = metrics.metrics();
            }
            TestUtils.assertEquals(sql, expected, actual);
            final long morsels = evidence.getMetric(PlanAnalysis.Metric.MORSELS);
            Assert.assertTrue(sql + " expected parallel ranges, morsels=" + morsels,
                    morsels > 1);
            final long frameDecodes = evidence.getMetric(PlanAnalysis.Metric.FRAME_DECODES);
            Assert.assertTrue(sql + " expected minimal Parquet decodes <= " + maxDecodes + ", actual=" + frameDecodes,
                    frameDecodes > 0 && frameDecodes <= maxDecodes);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    protected static long measureSpliceNativeAllocs(
            SqlCompiler compiler,
            SqlExecutionContext context,
            String sql,
            String expected
    ) throws Exception {
        final StringSink actual = new StringSink();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            long allocs = 0;
            for (int run = 0; run < 2; run++) {
                actual.clear();
                final PlanAnalysis evidence;
                try (BatchMetrics metrics = BatchMetrics.open()) {
                    final long before = Unsafe.getMallocCount() + Unsafe.getReallocCount();
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        CursorPrinter.println(factory.getMetadata(), actual);
                        while (cursor.hasNext()) {
                            CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                        }
                    }
                    allocs = Unsafe.getMallocCount() + Unsafe.getReallocCount() - before;
                    evidence = metrics.metrics();
                }
                TestUtils.assertEquals(sql, expected, actual);
                final long morsels = evidence.getMetric(PlanAnalysis.Metric.MORSELS);
                Assert.assertTrue(sql + " must run parallel ranges, morsels=" + morsels,
                        morsels > 1);
            }
            return allocs;
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * Registers {@code signature}, a function of {@code type} whose kernel is its own function, whose value for its LONG
     * argument x is the UUID (x, -x) or the LONG256 (x, 2x, 3x, -x), and which counts the functions it builds in
     * OPERAND_WIDE_CONSTRUCTIONS.
     */
    protected static void registerOperandWideCounter(String signature, int type) throws SqlException {
        final ObjList<FunctionFactoryDescriptor> descriptors = new ObjList<>();
        descriptors.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
            @Override
            public int getResultType(IntList argTypes) {
                return type;
            }

            @Override
            public String getSignature() {
                return signature;
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList positions, CairoConfiguration configuration, SqlExecutionContext context) {
                OPERAND_WIDE_CONSTRUCTIONS.incrementAndGet();
                final Function arg = args.getQuick(0);
                if (type == ColumnType.UUID) {
                    return new UuidFunction() {
                        @Override
                        public void close() {
                            arg.close();
                        }

                        @Override
                        public long getLong128Hi(Record rec) {
                            return -arg.getLong(rec);
                        }

                        @Override
                        public long getLong128Lo(Record rec) {
                            return arg.getLong(rec);
                        }
                    };
                }
                return new Long256Function() {
                    private final Long256Impl a = new Long256Impl();
                    private final Long256Impl b = new Long256Impl();

                    @Override
                    public void close() {
                        arg.close();
                    }

                    @Override
                    public void getLong256(Record rec, CharSink<?> sink) {
                        Numbers.appendLong256(getLong256A(rec), sink);
                    }

                    @Override
                    public Long256 getLong256A(Record rec) {
                        return value(rec, a);
                    }

                    @Override
                    public Long256 getLong256B(Record rec) {
                        return value(rec, b);
                    }

                    private Long256 value(Record rec, Long256Impl sink) {
                        final long x = arg.getLong(rec);
                        sink.setAll(x, 2 * x, 3 * x, -x);
                        return sink;
                    }
                };
            }
        }));
        engine.getFunctionFactoryCache().getFactories().put(signature.substring(0, signature.indexOf('(')), descriptors);
    }

    /**
     * Applies the WAL of every table as the WAL apply job of a server with four shared query workers does.
     */
    protected static void parallelismApplyWal() {
        try (ApplyWal2TableJob apply = new ApplyWal2TableJob(engine, 4); CheckWalTransactionsJob check = new CheckWalTransactionsJob(engine)) {
            apply.drain(0);
            check.run();
            apply.drain(0);
        }
    }

    /**
     * Asserts that the frame lookups of the execution of {@code sql} kept decoded two frames of
     * SEGMENT_FRAME_LOOKUP_TABLES' q, the frames their records and frame memories read, and the rows a publish decodes
     * alone, fewer than a frame, and that a driver reserved them and the pages of a decode, see
     * {@link #FRAME_ADMISSION_FRAME_BYTES} and {@link #FRAME_ADMISSION_PAGE_BYTES}.
     */
    protected static void assertFrameAdmissionEvidence(String sql, PlanAnalysis evidence) {
        final long frameBytes = evidence.getMetric(PlanAnalysis.Metric.FRAME_BYTES);
        Assert.assertTrue(sql + ": " + frameBytes, frameBytes >= 2 * FRAME_ADMISSION_FRAME_BYTES && frameBytes < 3 * FRAME_ADMISSION_FRAME_BYTES);
        Assert.assertTrue(sql, evidence.getMetric(PlanAnalysis.Metric.FRAME_PAGE_BYTES) > frameBytes);
        Assert.assertTrue(sql, evidence.getMetric(PlanAnalysis.Metric.FRAME_PAGE_BYTES) <= frameBytes + FRAME_ADMISSION_PAGE_BYTES);
    }

    /**
     * Fails the first read of every morsel of the batch execution of {@code sql} under a query memory limit at which its
     * drivers reserve the pages of their decode windows, see {@link #createSegmentFailureTable}, and asserts that the
     * consumer raises the morsel's error, that the drivers let go of their pages before the cursor closes, that nothing
     * stays open, and that the next execution of the factory returns legacy's rows. {@code drivers}: the drivers the
     * execution runs.
     */
    /**
     * Table {@code t} of a Parquet partition of 100_000 rows, which its scan reads as one morsel, and a native last
     * partition of one row: an id, a SYMBOL {@code s} of 7 values with an index and a 64-byte VARCHAR {@code v}. At
     * {@link #SEGMENT_FAILURE_LIMIT} its drivers decode the Parquet morsel in windows.
     */
    protected static void createSegmentFailureTable(CairoEngine engine, SqlExecutionContext context) throws SqlException {
        engine.execute("CREATE TABLE t (id LONG, s SYMBOL INDEX, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
        engine.execute("INSERT INTO t SELECT x, 'k' || (x % 7), rpad(x::VARCHAR, 64, 'v'), timestamp_sequence('2024-01-01', 500_000)"
                + " FROM long_sequence(100_000)", context);
        engine.execute("INSERT INTO t VALUES (100_001, 'k1', 'last', '2024-01-02T12:00:00')", context);
        engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'", context);
    }

    /**
     * The rows {@code cursor} returns to its end, or -1 when a cancellation of its query stops it.
     */
    protected static long budgetFixRowsUntilCancelled(RecordCursor cursor) {
        long rows = 1;
        try {
            while (cursor.hasNext()) {
                rows++;
            }
            return rows;
        } catch (CairoException e) {
            Assert.assertTrue(e.getFlyweightMessage().toString(), e.isCancellation());
            return -1;
        }
    }

    /**
     * The count of the rows of {@code sql} and the sum of its first column, a LONG, that legacy returns.
     */
    /**
     * The count of the rows {@code cursor} returns, past {@code count} rows read before whose first columns sum to
     * {@code sum}, and the sum of their first column, a LONG.
     */
    protected static long[] budgetFixCountAndSum(RecordCursor cursor, long count, long sum) {
        final Record record = cursor.getRecord();
        while (cursor.hasNext()) {
            count++;
            sum += record.getLong(0);
        }
        return new long[]{count, sum};
    }

    /**
     * The binder folds {@code x - null} to a NULL constant whose source, the call it folded, still reads {@code x}, and
     * the JIT serializes that source: the compiled filter reads a column the predicate no longer references. Asserts,
     * with the JIT off and on, that both engines return legacy's rows without the JIT: a folded BYTE, INT, LONG and
     * DOUBLE operand over native and Parquet
     * partitions, one over a column the older partitions lack, one the query reads only through the fold, and the
     * grouping of the fuzz reproduction over the folded column.
     */
    /**
     * Asserts that legacy and the batch engine, each with the JIT off and on, return the rows of {@code sql} that legacy
     * returns without the JIT, twice from one factory, and that the JIT, when it is on, compiles the filter of legacy
     * exactly when {@code isCompiled}, and none of the batch engine.
     */
    /**
     * Asserts that both engines return {@code expected} for {@code sql}, and how often each of them computes its
     * test_latched_counter(): legacy where a group still needs the value, the batch engine for the rows of a batch at once.
     */
    protected static void createAggregateOrderedTable(String name, int rows) throws SqlException {
        execute(AGGREGATE_ORDERED_TABLE.formatted(name, rows, AGGREGATE_ORDERED_PARTITIONING));
    }

    protected static void createAggregateKernelTable(int rows) throws SqlException {
        execute("CREATE TABLE ak AS (SELECT x id, (x % 7)::INT k, x % 5_000 h, rnd_symbol('a', 'b', 'c', NULL) s, "
                + "CASE WHEN x % 11 = 0 THEN NULL ELSE rnd_long() END v, CASE WHEN x % 13 = 0 THEN NULL ELSE rnd_double() * 100 - 50 END d, "
                + "rnd_byte() b, rnd_short() e, rnd_float() f, x % 9 = 0 t, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(" + rows + ")) "
                + "TIMESTAMP(ts) PARTITION BY HOUR");
    }

    protected static AtomicInteger countLegacyAggregateCalls(BatchTestHooks hooks) {
        final AtomicInteger calls = new AtomicInteger();
        hooks.setCompileObserver(new BatchTestHooks.CompileObserver() {
            @Override
            public void onGenerate() {
            }

            @Override
            public void onLegacyAggregate() {
                calls.incrementAndGet();
            }
        });
        return calls;
    }

    protected static CairoEngine engineWithAggregateFactory(FunctionFactory... additional) {
        return new CairoEngine(configuration) {
            @Override
            public Iterable<FunctionFactory> getFunctionFactories() {
                final ArrayList<FunctionFactory> factories = new ArrayList<>();
                super.getFunctionFactories().forEach(factories::add);
                java.util.Collections.addAll(factories, additional);
                return factories;
            }
        };
    }

    protected static void createAggregateTextTable(String name, int rows) throws SqlException {
        execute(AGGREGATE_TEXT_TABLE.formatted(name, rows, AGGREGATE_ORDERED_PARTITIONING));
    }

    /**
     * A table for the set families: keys of low and high cardinality, each argument type they read with NULL, the
     * extremes, UUID and LONG256 values with some NULL words, empty and multi-byte text, values past VARCHAR's inline
     * part, -0.0 and an infinity, and values from small domains, so that groups repeat values and mode() meets ties.
     */
    protected static String aggregateSetsTable(String name, int rows, String partitionBy) {
        return "CREATE TABLE " + name + " AS (SELECT x id, (x % 7)::INT k, x % 3_000 h, rnd_symbol('a', 'b', 'ünï', 'dd', NULL) s, "
                + "CASE x % 11 WHEN 0 THEN NULL WHEN 1 THEN 2_147_483_647 WHEN 2 THEN -2_147_483_647 ELSE rnd_int(-50, 500, 0) END i, "
                + "CASE x % 13 WHEN 0 THEN NULL WHEN 1 THEN 9_223_372_036_854_775_807 WHEN 2 THEN -9_223_372_036_854_775_807 ELSE rnd_long(0, 2_000, 0) END l, "
                + "CASE x % 9 WHEN 0 THEN NULL WHEN 1 THEN '255.255.255.255'::IPv4 ELSE rnd_ipv4('10.1.0.0/20', 0) END x4, "
                + "CASE x % 10 WHEN 0 THEN NULL WHEN 1 THEN to_uuid(-9_223_372_036_854_775_807, -1) WHEN 2 THEN '80000000-0000-0000-0000-000000000005'::UUID "
                + "WHEN 3 THEN '00000000-0000-0005-8000-000000000000'::UUID ELSE to_uuid(x % 101, x % 3 - 1) END u, "
                + "CASE x % 10 WHEN 0 THEN NULL WHEN 1 THEN to_long256(-1, -1, -1, -1) WHEN 2 THEN to_long256(NULL::LONG, x % 3, NULL::LONG, NULL::LONG) "
                + "ELSE to_long256(x % 97, 0, x % 2, -1) END w, "
                + "CASE x % 8 WHEN 0 THEN NULL WHEN 1 THEN '' WHEN 2 THEN 'ünï' WHEN 3 THEN '𝄞x' ELSE 'v' || (x % 300) END st, "
                + "CASE x % 8 WHEN 0 THEN NULL WHEN 1 THEN '' WHEN 2 THEN 'ünï' WHEN 3 THEN '𝄞x' WHEN 4 THEN 'a varchar past the inline part ' || (x % 50) "
                + "ELSE 'v' || (x % 300) END::VARCHAR vc, "
                + "CASE x % 9 WHEN 0 THEN NULL WHEN 1 THEN -0.0 WHEN 2 THEN 1.7976931348623157e308 * (x + 1) WHEN 3 THEN 0.0 ELSE rnd_int(0, 20, 0) / 4.0 END d, "
                + "x % 3 = 0 OR x % 5 = 0 t, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(" + rows + ")) TIMESTAMP(ts) PARTITION BY " + partitionBy;
    }

    protected static void createAggregateSetsTable(String name, int rows) throws SqlException {
        execute(aggregateSetsTable(name, rows, "HOUR"));
    }

    /**
     * A table for the sequence families: keys of low and high cardinality; a DOUBLE with NULL, both infinities, both
     * zeros and repeated values; a LONG with NULL and the extremes, and one of positive values for the histograms; an
     * IPv4 with NULL and the largest value; empty and multi-byte text; one- and two-dimensional arrays with NULL, empty,
     * infinite and NULL elements, whose shapes differ by row; and the designated timestamp, whose rows share timestamps.
     */
    protected static String aggregateSeqTable(String name, int rows, String partitionBy) {
        return "CREATE TABLE " + name + " AS (SELECT x id, (x % 7)::INT k, x % 3_000 h, "
                + "CASE x % 11 WHEN 0 THEN NULL WHEN 1 THEN 1.7976931348623157e308 * (x + 1) WHEN 2 THEN -1.7976931348623157e308 * (x + 1) WHEN 3 THEN -0.0 WHEN 4 THEN 0.0 "
                + "ELSE rnd_int(-50, 500, 0) / 4.0 END d, "
                + "CASE x % 13 WHEN 0 THEN NULL WHEN 1 THEN 9_223_372_036_854_775_807 WHEN 2 THEN -9_223_372_036_854_775_807 ELSE rnd_long(0, 2_000, 0) END l, "
                + "CASE x % 9 WHEN 0 THEN NULL ELSE rnd_long(1, 100_000, 0) END p, "
                + "CASE x % 9 WHEN 0 THEN NULL WHEN 1 THEN '255.255.255.255'::IPv4 ELSE rnd_ipv4('10.1.0.0/20', 0) END x4, "
                + "CASE x % 8 WHEN 0 THEN NULL WHEN 1 THEN '' WHEN 2 THEN 'ünï' WHEN 3 THEN '𝄞x' ELSE 'v' || (x % 300) END st, "
                + "CASE x % 8 WHEN 0 THEN NULL WHEN 1 THEN '' WHEN 2 THEN 'ünï' WHEN 3 THEN '𝄞x' WHEN 4 THEN 'a varchar past the inline part ' || (x % 50) "
                + "ELSE 'v' || (x % 300) END::VARCHAR vc, "
                + "CASE x % 6 WHEN 0 THEN NULL WHEN 1 THEN ARRAY[1.5, NULL, 3.0] WHEN 2 THEN ARRAY[x * 1.0] WHEN 3 THEN ARRAY[-0.0, 1.7976931348623157e308 * (x + 1)] "
                + "WHEN 4 THEN '{}'::DOUBLE[] ELSE ARRAY[x / 2.0, x / 3.0, x / 5.0, 1e300] END arr, "
                + "CASE x % 5 WHEN 0 THEN NULL WHEN 1 THEN ARRAY[[1.0, 2.0], [3.0, 4.0]] WHEN 2 THEN ARRAY[[x * 1.0], [2.0], [3.0]] "
                + "WHEN 3 THEN ARRAY[[x / 3.0, NULL, 1e308]] ELSE ARRAY[[x * 1e307, -1.0]] END arr2, "
                + "timestamp_sequence(0, (x % 3) * 500_000) ts FROM long_sequence(" + rows + ")) TIMESTAMP(ts) PARTITION BY " + partitionBy;
    }

    /**
     * A table for the histogram families: keys of low and high cardinality; a DOUBLE with NULL, both infinities, both
     * zeros and positive values over four decimal orders, whose ranges shift and grow; a LONG with NULL, zero and values
     * up to a billion, and one of positive values up to 100_000. The extremes of each type meet legacy's functions in
     * GeneratedAggregateKernelTest.
     */
    protected static String aggregateHdrTable(String name, int rows, String partitionBy) {
        return "CREATE TABLE " + name + " AS (SELECT x id, (x % 7)::INT k, x % 500 h, "
                + "CASE x % 13 WHEN 0 THEN NULL WHEN 1 THEN 1.7976931348623157e308 * (x + 1) WHEN 2 THEN -1.7976931348623157e308 * (x + 1) WHEN 3 THEN 0.0 WHEN 4 THEN -0.0 "
                + "ELSE power(10, rnd_double() * 4 - 1) END d, "
                + "CASE x % 11 WHEN 0 THEN NULL WHEN 1 THEN 0 WHEN 2 THEN 1_000_000_000 ELSE rnd_long(1, 10_000_000, 0) END l, "
                + "CASE x % 9 WHEN 0 THEN NULL ELSE rnd_long(1, 100_000, 0) END p, "
                + "timestamp_sequence(0, 1_000_000) ts FROM long_sequence(" + rows + ")) TIMESTAMP(ts) PARTITION BY " + partitionBy;
    }

    /**
     * A table of the types the wide kernels read: DECIMALs of every width whose sums leave their narrow slots, LONG256
     * up to its largest value, UUID, SYMBOL, and STRING and VARCHAR with empty values and values past a VARCHAR's
     * inline size, each with NULLs; {@code k} keys 7 groups and {@code h} 5,000.
     */
    protected static String aggregateWideTable(String name, int rows) {
        return aggregateWideTable(name, rows, "HOUR");
    }

    protected static String aggregateWideTable(String name, int rows, String partitionBy) {
        return "CREATE TABLE " + name + " AS (SELECT x id, (x % 7)::INT k, x % 5_000 h, rnd_symbol('a', 'b', 'c', NULL) sym, "
                + "CASE x % 6 WHEN 0 THEN NULL WHEN 1 THEN 9.9m WHEN 2 THEN -9.9m ELSE rnd_decimal(2, 1, 0) END::DECIMAL(2, 1) d8, "
                + "CASE x % 6 WHEN 0 THEN NULL WHEN 1 THEN 99.99m ELSE rnd_decimal(4, 2, 0) END::DECIMAL(4, 2) d16, "
                + "CASE x % 6 WHEN 0 THEN NULL WHEN 1 THEN -999999.999m ELSE rnd_decimal(9, 3, 0) END::DECIMAL(9, 3) d32, "
                + "CASE x % 5 WHEN 0 THEN NULL WHEN 1 THEN 99999999999999.9999m WHEN 2 THEN -99999999999999.9999m "
                + "ELSE rnd_decimal(18, 4, 0) END::DECIMAL(18, 4) d64, "
                + "CASE x % 5 WHEN 0 THEN NULL WHEN 1 THEN 999999999999999999999999999999999.99999m "
                + "ELSE rnd_decimal(38, 5, 0) END::DECIMAL(38, 5) d128, "
                + "CASE x % 7 WHEN 0 THEN NULL WHEN 1 THEN -1m ELSE rnd_decimal(60, 6, 0) END::DECIMAL(76, 6) d256, "
                + "CASE x % 5 WHEN 0 THEN NULL WHEN 1 THEN '0xffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff'::LONG256 "
                + "ELSE rnd_long256() END l256, "
                + "rnd_uuid4(5) u, CASE x % 5 WHEN 0 THEN NULL WHEN 1 THEN '' ELSE rnd_str(1, 6, 0) END s, "
                + "CASE x % 5 WHEN 0 THEN NULL WHEN 1 THEN ''::VARCHAR ELSE rnd_varchar(1, 40, 0) END v, "
                + "timestamp_sequence(0, 1_000_000) ts FROM long_sequence(" + rows + ")) TIMESTAMP(ts) PARTITION BY " + partitionBy;
    }

    protected static void createAggregateWideTable(String name, int rows) throws SqlException {
        execute(aggregateWideTable(name, rows));
    }

    /**
     * The raw DOUBLE and LONG values of a keyless aggregate's single result row.
     */
    protected static long[] aggregateParKeylessBits(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        final RecordMetadata metadata = factory.getMetadata();
        final long[] bits = new long[metadata.getColumnCount()];
        try (RecordCursor cursor = factory.getCursor(context)) {
            Assert.assertTrue(cursor.hasNext());
            final Record record = cursor.getRecord();
            for (int i = 0; i < bits.length; i++) {
                bits[i] = switch (ColumnType.tagOf(metadata.getColumnType(i))) {
                    case ColumnType.DOUBLE -> Double.doubleToRawLongBits(record.getDouble(i));
                    case ColumnType.LONG -> record.getLong(i);
                    default -> throw new AssertionError(ColumnType.nameOf(metadata.getColumnType(i)));
                };
            }
            Assert.assertFalse(cursor.hasNext());
        }
        return bits;
    }

    /**
     * Asserts that {@code actual}, printed groups of a key, sum(d), count(*) and sum(n), are those of {@code expected},
     * which have sum(abs(d)) after them, in any order. The kernels add the values of a group in another order than legacy,
     * so the sums of the DOUBLE d may differ by the rounding of the additions of either side, each at most half a unit in
     * the last place of a partial sum, which sum(abs(d)) bounds.
     */
    protected static void assertNumericGroups(String sql, String expected, String actual) {
        // a line starts with its key, which no other line has, so the keys alone order the lines
        final String[] expectedLines = sortedRows(expected).split("\n", -1);
        final String[] actualLines = sortedRows(actual).split("\n", -1);
        Assert.assertEquals(sql, expectedLines.length, actualLines.length);
        for (int i = 1; i < expectedLines.length - 1; i++) {
            final String[] group = expectedLines[i].split("\t", -1);
            final String[] cells = actualLines[i].split("\t", -1);
            final String message = sql + ": " + expectedLines[i] + " vs " + actualLines[i];
            Assert.assertEquals(message, 4, cells.length);
            Assert.assertEquals(message, group[0], cells[0]);
            Assert.assertEquals(message, group[2], cells[2]);
            Assert.assertEquals(message, group[3], cells[3]);
            if (!group[1].equals(cells[1])) {
                final double error = Long.parseLong(group[2]) * Math.ulp(1.0) * Double.parseDouble(group[4]);
                Assert.assertEquals(message, Double.parseDouble(group[1]), Double.parseDouble(cells[1]), error);
            }
        }
    }

    /**
     * Asserts that {@code actual}, printed rows, equals {@code expected} cell by cell but for the rounding of the DOUBLE
     * and FLOAT results of aggregates: the kernels add the rows of a group in lanes and legacy one after the other, and
     * the drivers of a parallel plan each add some. The numeric rule of document 16 allows a DOUBLE a relative difference
     * of 1e-12, a FLOAT, which only rows printed with their types tell, one of 1e-5, and either the rounding of terms
     * of a few units that cancel each other out, such as those of the correlation of unrelated columns or of a kurtosis.
     */
    protected static void assertWithinNumericRule(String expected, String actual) {
        final String[] expectedLines = expected.split("\n", -1);
        final String[] actualLines = actual.split("\n", -1);
        Assert.assertEquals(actual, expectedLines.length, actualLines.length);
        final String[] columns = expectedLines[0].split("\t", -1);
        for (int i = 0; i < expectedLines.length; i++) {
            final String[] expectedCells = expectedLines[i].split("\t", -1);
            final String[] actualCells = actualLines[i].split("\t", -1);
            Assert.assertEquals(actual, expectedCells.length, actualCells.length);
            for (int j = 0; j < expectedCells.length; j++) {
                if (!isWithinNumericRule(expectedCells[j], actualCells[j])) {
                    Assert.fail(columns[j] + " of row " + i + ": " + expectedCells[j] + " vs " + actualCells[j] + " in\n" + actual);
                }
            }
        }
    }

    /**
     * Whether two cells hold the same value, numbers that differ by the rounding of a sum, or arrays of one shape with
     * such elements.
     */
    protected static boolean isWithinNumericRule(String expected, String actual) {
        if (expected.equals(actual)) {
            return true;
        }
        if (expected.contains(DOUBLE_CELL + '[')) {
            final String[] expectedParts = ARRAY_PART.split(expected);
            final String[] actualParts = ARRAY_PART.split(actual);
            boolean isWithin = expectedParts.length == actualParts.length;
            for (int i = 0; isWithin && i < expectedParts.length; i++) {
                isWithin = isWithinNumericRule(expectedParts[i], actualParts[i]);
            }
            return isWithin;
        }
        final double e = parseDoubleCell(expected);
        final double a = parseDoubleCell(actual);
        final double rule = expected.endsWith(FLOAT_CELL) ? 1e-5 : 1e-12;
        return Math.abs(e - a) <= Math.max(rule * Math.max(Math.abs(e), Math.abs(a)), 1e-14);
    }

    /**
     * The DOUBLE or FLOAT of a printed cell, with or without its type, or NaN for a cell of another type or NULL.
     */
    protected static double parseDoubleCell(String cell) {
        final String text = cell.endsWith(DOUBLE_CELL) ? cell.substring(0, cell.length() - DOUBLE_CELL.length())
                : cell.endsWith(FLOAT_CELL) ? cell.substring(0, cell.length() - FLOAT_CELL.length()) : cell;
        try {
            return Double.parseDouble(text);
        } catch (NumberFormatException e) {
            return Double.NaN;
        }
    }

    /**
     * A context of the engine whose queries {@code workers} workers help, of the security context of {@code context}, which
     * the caller closes.
     */
    protected static SqlExecutionContextImpl aggregateParContext(CairoEngine engine, SqlExecutionContext context, int workers) {
        final SqlExecutionContextImpl result = new SqlExecutionContextImpl(engine, workers);
        result.with(context.getSecurityContext(), context.getBindVariableService(), null, -1, SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
        return result;
    }

    /**
     * The calls of {@code sql} that a batch execution evaluates through legacy's functions, which the compile observer
     * counts.
     */
    protected static int aggregateParLegacyCalls(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final AtomicInteger calls = new AtomicInteger();
        final BatchTestHooks hooks = engine.getBatchTestHooks();
        hooks.setCompileObserver(new BatchTestHooks.CompileObserver() {
            @Override
            public void onGenerate() {
            }

            @Override
            public void onLegacyAggregate() {
                calls.incrementAndGet();
            }
        });
        try {
            printRows(compiler, context, sql, QueryEngine.BATCH);
        } finally {
            hooks.setCompileObserver(null);
        }
        return calls.get();
    }

    /**
     * Asserts that {@code outcome} is the error of a row that {@link #aggregateParFailing} makes fail with the first row
     * and the period of one of {@code failures}.
     */
    protected static void assertAggregateParFailure(String sql, String outcome, int[]... failures) {
        final Matcher matcher = AGGREGATE_PAR_FAILURE.matcher(outcome);
        Assert.assertTrue(sql + ": " + outcome, matcher.find());
        final long id = Long.parseLong(matcher.group(1));
        boolean isFailing = false;
        for (int[] failure : failures) {
            isFailing |= id >= failure[0] && id % failure[1] == failure[0] % failure[1];
        }
        Assert.assertTrue(sql + ": " + outcome, isFailing);
    }

    /**
     * A DECIMAL(5, 0) of the rows of a table of {@link #aggregateParTableQuery}: k, except from the row {@code first} on,
     * at every row whose id leaves the remainder of {@code first} divided by {@code period}, where the value overflows the
     * precision and the cast fails, with the row's id times 100_000 in its message.
     */
    protected static String aggregateParFailing(int first, int period) {
        return "(CASE WHEN id >= " + first + " AND id % " + period + " = " + first % period + " THEN id * 100_000 ELSE k END)::DECIMAL(5, 0)";
    }

    /**
     * The rows of {@code table}, a table or a sub-query, and its first row again, in one stream.
     */
    protected static String aggregateParStream(String table) {
        return "(SELECT * FROM " + table + " UNION ALL (SELECT * FROM " + table + " LIMIT 1))";
    }

    /**
     * The rows of {@code table}, a table of {@link #aggregateParTableQuery}, as a UNION ALL of the rows up to id
     * {@code split} and the rows after it, whose lanes deliver them in the table's order.
     */
    protected static String aggregateParUnion(String table, int split) {
        return "(SELECT * FROM " + table + " WHERE id <= " + split + " UNION ALL SELECT * FROM " + table + " WHERE id > " + split + ")";
    }

    /**
     * Asserts that {@code sql}, an aggregate without keys over floating-point values, returns the same bits for every
     * number of drivers that its plan is compiled for or opened with, and that they agree with legacy within the numeric
     * rule.
     */
    /**
     * Asserts that {@code sql}, a GROUP BY without ORDER BY whose sums are exact in any order of the rows, runs on the
     * drivers of {@code context} and returns the groups of legacy's serial plan within each of the query memory limits,
     * see {@link #assertAggregateParRowsWithinBudgets(RecordCursorFactory, SqlExecutionContext, String, long...)}.
     */
    /**
     * Asserts that {@code factory} returns {@code expected}, sorted rows, within each of the query memory limits, one
     * execution after the other; a negative limit is one that the query exceeds.
     */
    protected static void assertAggregateParRowsWithinBudgets(RecordCursorFactory factory, SqlExecutionContext context, String expected, long... limits)
            throws Exception {
        final StringSink actual = new StringSink();
        for (long limit : limits) {
            final boolean isEnough = memoryFloorRows(factory, context, Math.abs(limit), actual) != null;
            Assert.assertEquals("query memory limit " + limit, limit >= 0, isEnough);
            if (isEnough) {
                TestUtils.assertEquals("query memory limit " + limit, expected, sortedRows(actual));
            }
        }
    }

    /**
     * The rows of an execution of {@code factory} for {@code context}, printed.
     */
    protected static String aggregateParRows(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink, true, false);
        }
        return sink.toString();
    }

    /**
     * A context of the engine whose GROUP BY runs serially on legacy, of the security context of {@code context}, which
     * the caller closes.
     */
    protected static SqlExecutionContextImpl aggregateParSerialContext(CairoEngine engine, SqlExecutionContext context) {
        final SqlExecutionContextImpl serial = aggregateParContext(engine, context, 0);
        serial.setParallelGroupByEnabled(false);
        return serial;
    }

    /**
     * The rows of a table for the parallel aggregation tests: keys {@code k} (13 values), {@code h} (1009 values) and a
     * SYMBOL {@code s} with NULL; a DOUBLE {@code d} of skewed, finite values with NULLs, a LONG {@code v} with NULLs, a
     * positive weight {@code w}, a FLOAT {@code f}, a DECIMAL {@code dec} of 29 values and a timestamp a second apart.
     */
    protected static String aggregateParTableQuery(int rows) {
        return "SELECT x id, (x % 13)::INT k, x % 1_009 h, rnd_symbol('a', 'b', 'c', NULL) s, "
                + "CASE WHEN x % 29 = 0 THEN NULL ELSE rnd_double() * rnd_double() * rnd_double() * 1_000 - 7.5 END d, "
                + "CASE WHEN x % 31 = 0 THEN NULL ELSE rnd_long(-1_000_000, 1_000_000, 0) END v, rnd_double() * 5 + 0.5 w, rnd_float() * 100 f, "
                + "(x % 29)::DECIMAL(12, 2) dec, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(" + rows + ")";
    }

    /**
     * {@code count} rows from id {@code first} on for the tests of the merge of partial groups: keys of few and of many
     * values with NULL, zero and the type's extreme values; positive values that hold NULL, those of {@code y} the
     * infinities too, and nothing else in one group; FLOAT quarters, which a FLOAT sums up exactly; a timestamp a second
     * apart.
     */
    protected static String mergeOrderRows(int first, int count) {
        return "SELECT id, CASE id % 5 WHEN 0 THEN NULL ELSE 'f' || id % 5 END::SYMBOL few, CASE id % 701 WHEN 0 THEN NULL ELSE 'm' || id % 701 END::SYMBOL many, "
                + "(CASE id % 701 WHEN 0 THEN NULL WHEN 1 THEN 0 WHEN 2 THEN -2_147_483_647 WHEN 3 THEN 2_147_483_647 ELSE id % 701 - 350 END)::INT i, "
                + "CASE id % 701 WHEN 0 THEN NULL WHEN 1 THEN 0 WHEN 2 THEN -9_223_372_036_854_775_807 WHEN 3 THEN 9_223_372_036_854_775_807 ELSE (id % 701 - 350) * 5_000_000_000 END l, "
                + "CASE id % 701 WHEN 0 THEN NULL ELSE 'a longer text key ' || id % 701 END::VARCHAR vc, "
                + "CASE WHEN id % 29 = 0 OR id % 701 = 7 THEN NULL ELSE id * 0.37 + 0.1 END d, CASE WHEN id % 31 = 0 THEN NULL ELSE id % 101 + 0.25 END::FLOAT f, "
                + "(id * 7_919) % 1_000 / 7.0 + 0.5 w, CASE id % 701 WHEN 11 THEN 'Infinity'::DOUBLE WHEN 12 THEN '-Infinity'::DOUBLE WHEN 13 THEN NULL ELSE id / 7.0 END y, "
                + "CASE WHEN id % 37 = 0 THEN NULL ELSE id * 3 END v, (id * 1_000_000)::TIMESTAMP ts FROM (SELECT x + " + (first - 1) + " id FROM long_sequence(" + count + "))";
    }

    protected static String aggregateStatsCalls() {
        return """
                stddev(y) a1, stddev_pop(y) a2, stddev_samp(y) a3, variance(y) a4, var_pop(y) a5, var_samp(y) a6, skewness(y) a7,
                skewness_pop(y) a8, skewness_samp(y) a9, kurtosis(y) a10, kurtosis_pop(y) a11, kurtosis_samp(y) a12, covar_pop(y, z) a13,
                covar_samp(y, z) a14, corr(y, z) a15, regr_slope(y, z) a16, regr_intercept(y, z) a17, regr_r2(y, z) a18,
                weighted_avg(y, w) a19, weighted_stddev(y, w) a20, weighted_stddev_rel(y, w) a21, weighted_stddev_freq(y, w) a22,
                vwap(y, w) a23, haversine_dist_deg(lat, lon, pt) a24,
                stddev(i) b1, var_samp(f) b2, corr(l, i) b3, covar_samp(y * 2, z + id) b4, weighted_avg(y, 2.0) b5, vwap(1.5, w) b6,
                regr_slope(y, $1) b7, skewness(CASE WHEN k > 2 THEN y END) b8, kurtosis_pop(2.5) b9, haversine_dist_deg(lat, lon, ts) b10,
                haversine_dist_deg(lat, 0.5, pt::TIMESTAMP_NS) b11, corr(y, y) b12, regr_r2(1.0, z) b13, weighted_stddev_rel(y, $1) b14
                """;
    }

    /**
     * The rows of a table for the statistical aggregates: a dependent y and an independent z holding NULL, the
     * infinities, -0.0, the smallest DOUBLE, 1e17 and the largest DOUBLE; a weight w that is NULL, zero, or negative in
     * group k = 3 only; coordinates and a timestamp pt with NULLs; and INT, FLOAT and LONG columns for conversions.
     */
    protected static String aggregateStatsTableQuery(int rows) {
        return "SELECT x id, (x % 7)::INT k, x % 5_000 h, rnd_symbol('a', 'b', 'c', NULL) s, "
                + "CASE x % 17 WHEN 0 THEN NULL WHEN 1 THEN 1.7976931348623157e308 * (x + 1) WHEN 2 THEN -1.7976931348623157e308 * (x + 1) WHEN 3 THEN -0.0 WHEN 4 THEN 4.9e-324 "
                + "WHEN 5 THEN 1e17 ELSE rnd_double() * 100 - 50 END y, "
                + "CASE x % 13 WHEN 0 THEN NULL WHEN 1 THEN 1.7976931348623157e308 WHEN 2 THEN 0.0 WHEN 3 THEN -1.7976931348623157e308 * (x + 1) "
                + "ELSE rnd_double() * 10 END z, "
                + "CASE WHEN x % 11 = 0 THEN NULL WHEN x % 11 = 1 THEN 0.0 WHEN x % 77 = 3 THEN -1.0 ELSE rnd_double() * 5 END w, "
                + "CASE WHEN x % 23 = 0 THEN NULL ELSE rnd_double() * 180 - 90 END lat, rnd_double() * 360 - 180 lon, "
                + "CASE WHEN x % 19 = 0 THEN NULL ELSE (x * 1_000_000)::TIMESTAMP END pt, "
                + "CASE WHEN x % 9 = 0 THEN NULL ELSE rnd_int(-100, 100, 0) END i, rnd_float() * 10 f, rnd_long(-1_000, 1_000, 2) l, "
                + "timestamp_sequence(0, 1_000_000) ts FROM long_sequence(" + rows + ")";
    }

    protected static void createAggregateStatsTable(String name, int rows) throws SqlException {
        execute("CREATE TABLE " + name + " AS (" + aggregateStatsTableQuery(rows) + ") TIMESTAMP(ts) PARTITION BY HOUR");
    }

    /**
     * Asserts that the drivers of {@code plan}, that of {@code sql}, hand on their rows with no gather, but for the one
     * that restores the order of a parallel sort for the result.
     */
    protected static void assertGathersSortedResultOnly(String sql, String plan) {
        Assert.assertEquals(sql, sql.contains("ORDER BY") ? 1 : 0, plan.lines().filter(line -> line.contains("Gather")).count());
        if (sql.contains("ORDER BY")) {
            TestUtils.assertContains(sql, plan, "operation 0 restores sort order for the result");
        }
    }

    /**
     * Over tables {@code m} and {@code s} of a row a second, in hourly partitions, asserts the sorts that an execution
     * reports stopped reading their input before it ended: a Top K over the order of its first key, once a row past its
     * LIMIT starts a new value of it, and no sort that reads all of its input.
     */
    protected static void assertHorizonFaultEarlyStoppedSorts(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context) throws SqlException {
        engine.execute("CREATE TABLE m AS (SELECT x::INT x, (x % 3)::STRING::SYMBOL sym, (x * 1_000_000)::TIMESTAMP ts "
                + "FROM long_sequence(12_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
        engine.execute("CREATE TABLE s AS (SELECT x::INT x, (x % 3)::STRING::SYMBOL sym, (x * 1_000_000 + 500_000)::TIMESTAMP ts "
                + "FROM long_sequence(12_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
        final String[] stopping = {
                "SELECT m.ts, h.offset o, s.x FROM m HORIZON JOIN s ON (sym) LIST (0s, 1s) AS h ORDER BY m.ts, o DESC LIMIT 16",
                "SELECT ts, x FROM m ORDER BY ts, x DESC LIMIT 16",
                "SELECT ts, x FROM m ORDER BY ts DESC, x LIMIT 16",
                "SELECT m.ts, m.x, s.x sx FROM m ASOF JOIN s ON (sym) ORDER BY m.ts, sx DESC LIMIT 16"
        };
        // a Top K over another order, over a SPLICE JOIN, whose rows do not follow the order of m, or with a LIMIT that
        // keeps every row, and a LIMIT without a sort
        final String[] reading = {
                "SELECT ts, x FROM m ORDER BY x DESC, ts LIMIT 16",
                "SELECT m.ts, m.x, s.x sx FROM m SPLICE JOIN s ON (sym) ORDER BY m.ts, sx DESC LIMIT 16",
                "SELECT ts, x FROM m ORDER BY ts, x DESC LIMIT 20_000",
                "SELECT ts, x FROM m LIMIT 16"
        };
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            for (String sql : stopping) {
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    Assert.assertEquals(sql, 1, horizonFaultEarlyStoppedSorts(factory, context));
                }
            }
            for (String sql : reading) {
                try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
                    Assert.assertEquals(sql, 0, horizonFaultEarlyStoppedSorts(factory, context));
                }
            }
            // each execution reports its own stop
            final BindVariableService bindVariables = context.getBindVariableService();
            bindVariables.clear();
            bindVariables.setLong(0, 16);
            try (RecordCursorFactory factory = compiler.compile("SELECT ts, x FROM m ORDER BY ts, x DESC LIMIT $1", context).getRecordCursorFactory()) {
                for (long limit : new long[]{16, 20_000, 16}) {
                    bindVariables.setLong(0, limit);
                    Assert.assertEquals(limit == 16 ? 1 : 0, horizonFaultEarlyStoppedSorts(factory, context));
                }
            } finally {
                bindVariables.clear();
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
        engine.execute("DROP TABLE m", context);
        engine.execute("DROP TABLE s", context);
    }

    /**
     * The sorts that the execution of {@code factory}, a batch plan, reports stopped reading their input before it
     * ended, once its cursor read every row.
     */
    protected static long horizonFaultEarlyStoppedSorts(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
            while (cursor.hasNext()) {
                cursor.getRecord();
            }
            return metrics.get(PlanAnalysis.Metric.EARLY_STOPPED_SORTS);
        }
    }

    /**
     * Over tables {@code m} and {@code s} of a row a second, in hourly partitions, asserts that a query that stops
     * reading its input early raises the error of a row it reads, after the rows of its result before that row, and
     * returns, for a row past the stop, the rows it returns where no row fails, as legacy computes them; a query that
     * reads every row raises the error of any row. Each query fails on the row whose value is the number it formats.
     */
    /**
     * The rows of {@code sql} on {@code queryEngine}, after a line of the column names, and the error that ends them, if
     * any.
     */
    protected static String horizonFaultRows(SqlCompiler compiler, SqlExecutionContext context, String sql, QueryEngine queryEngine) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(queryEngine);
        final StringSink sink = new StringSink();
        final StringSink row = new StringSink();
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final RecordMetadata metadata = factory.getMetadata();
            CursorPrinter.println(metadata, sink);
            try (RecordCursor cursor = factory.getCursor(context)) {
                while (cursor.hasNext()) {
                    // a row whose value fails prints none of its values
                    row.clear();
                    CursorPrinter.println(cursor.getRecord(), metadata, row);
                    sink.put(row);
                }
            } catch (CairoException | ImplicitCastException e) {
                sink.put("error: ").put(e.getFlyweightMessage()).put('\n');
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
        return sink.toString();
    }

    /**
     * The rows {@code sql} returns on {@code queryEngine} up to its failure, which ends them.
     */
    protected static String joinRowsBeforeFailure(SqlCompiler compiler, SqlExecutionContext context, String sql, QueryEngine queryEngine)
            throws SqlException {
        final StringSink sink = new StringSink();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(queryEngine);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            while (cursor.hasNext()) {
                CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
            }
        } catch (CairoException | ImplicitCastException e) {
            sink.put("error: ").put(e.getFlyweightMessage()).put('\n');
        } finally {
            context.setQueryEngine(previousEngine);
        }
        return sink.toString();
    }

    /**
     * The decodes of Parquet frames that the latest rows of one batch execution of {@code sql} made to publish the rows
     * they kept, once it read every row.
     */
    protected static long latestRowsFetchDecodes(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            final PlanAnalysis evidence;
            try (
                    BatchMetrics metrics = BatchMetrics.open();
                    RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                    RecordCursor cursor = factory.getCursor(context)
            ) {
                while (cursor.hasNext()) {
                    Assert.assertNotNull(cursor.getRecord());
                }
                evidence = metrics.metrics();
            }
            return evidence.getMetric(PlanAnalysis.Metric.FETCH_DECODES);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * {@code rows} rows of table lw, see {@link #LATEST_ROWS_WIDE}, over the same 30,000 seconds: 10,000 keys k of
     * {@code rows / 10_000} rows each.
     */
    protected static String latestRowsWide(int rows) {
        return "CREATE TABLE lw AS (SELECT x, (x % 10_000)::INT k, ('s' || (x % 50))::SYMBOL s, lpad(x::VARCHAR, 512, 'z') payload,"
                + " timestamp_sequence('2024-01-01', " + 30_000_000_000L / rows + ") ts FROM long_sequence(" + rows + ")) TIMESTAMP(ts) PARTITION BY HOUR";
    }

    /**
     * Asserts that the plan of {@code sql} runs its outer or cross step as a block join on four drivers.
     */
    protected static void assertRowAccessBlockJoin(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final StringSink plan = new StringSink();
        TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
        Assert.assertTrue(plan.toString(), plan.toString().lines().anyMatch(line -> line.contains("Join") && !line.contains("Hash") && line.endsWith("4 |")));
    }

    /**
     * Runs {@code code} under {@link #assertMemoryLeak} with {@link PlanCapacityWorkers} of {@code workers} workers on
     * the test engine: the fixture of a test whose contexts of several shared query workers want parallel batch plans
     * that real drivers run.
     */
    protected static void assertMemoryLeakOnPlanCapacityWorkers(int workers, TestUtils.LeakProneCode code) throws Exception {
        assertMemoryLeak(() -> {
            try (PlanCapacityWorkers ignored = new PlanCapacityWorkers(workers)) {
                code.run();
            }
        });
    }

    /**
     * Prepares the batch plan of {@code sql} for {@code context} while {@link PlanCapacityWorkers} of the context's
     * shared query workers serve the engine, so that the plan describes that many drivers, and returns it once they
     * left: each later execution runs one driver, on the calling thread, as an engine without a dispatcher offers one.
     * A test that steps the owner through each suspension of a parallel plan's driver takes its plan here, where
     * workers would race its steps.
     */
    protected static RecordCursorFactory planCapacityPrepared(String sql, SqlExecutionContext context) throws Exception {
        try (PlanCapacityWorkers ignored = new PlanCapacityWorkers(context.getSharedQueryWorkerCount())) {
            return select(sql, context);
        }
    }

    /**
     * The batch plan of {@code sql} in {@code context}.
     */
    protected static String planCapacityPlan(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            final StringSink plan = new StringSink();
            TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
            return plan.toString();
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * Runs the batch plan of {@code sql} in {@code context} twice, asserts that each execution returns {@code expected}
     * and that the most drivers one of its segments built is {@code drivers}, and returns the memory the query held once
     * its first row was ready.
     */
    protected static long planCapacityRun(SqlCompiler compiler, SqlExecutionContext context, String sql, String expected, int drivers) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            long used = -1;
            for (int run = 0; run < 2; run++) {
                final StringSink actual = new StringSink();
                try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                    CursorPrinter.println(factory.getMetadata(), actual);
                    while (cursor.hasNext()) {
                        if (used < 0) {
                            used = context.getMemoryTracker().getUsed();
                        }
                        CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), actual);
                    }
                    Assert.assertEquals(sql, drivers, metrics.get(PlanAnalysis.Metric.DRIVERS));
                }
                TestUtils.assertEquals(sql, expected, actual);
            }
            return used;
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * Creates the tables of {@link #PLAN_CAPACITY_QUERIES}: {@code plan_capacity}, of 100,000 rows in hourly partitions,
     * and {@code plan_capacity_keys}, of the 97 keys of its column {@code k}.
     */
    protected static void planCapacityTables() throws SqlException {
        execute("""
                CREATE TABLE plan_capacity AS (
                    SELECT x, (x % 97)::INT k, rnd_symbol('a', 'b', 'c') s, timestamp_sequence('2024-01-01', 1_000_000) ts
                    FROM long_sequence(100_000)
                ) TIMESTAMP(ts) PARTITION BY HOUR""");
        execute("CREATE TABLE plan_capacity_keys AS (SELECT x::INT k, x * 10 v FROM long_sequence(97))");
    }

    /**
     * The table of the SAMPLE BY kernel tests: a row a second for 3,000 seconds, then a row every 10 ms for a minute,
     * whose buckets span batches, then a row a minute for 50 hours, whose buckets of a second leave gaps; k keys the rows
     * by a SYMBOL with NULL, v and d hold NULL at some rows, i is never NULL, st and vc hold text with NULL.
     */
    protected static String sampleByKernelTable(String name) {
        return "CREATE TABLE " + name + """
                 AS (SELECT x id, rnd_symbol('a', 'b', 'c', NULL) k, CASE WHEN x % 11 = 0 THEN NULL ELSE rnd_long() END v,
                CASE WHEN x % 13 = 0 THEN NULL ELSE rnd_double() * 100 - 50 END d, (x % 100)::INT i, rnd_str('p', 'q', 'rr', NULL) st,
                rnd_varchar('x', 'yy', 'ünï', NULL) vc,
                (CASE WHEN x < 3_000 THEN x * 1_000_000 WHEN x < 9_000 THEN 3_000_000_000 + x * 10_000 ELSE 3_090_000_000 + (x - 9_000) * 60_000_000 END)::TIMESTAMP ts
                FROM long_sequence(12_000)) TIMESTAMP(ts) PARTITION BY HOUR""";
    }

    /**
     * Asserts that two executions of the batch plan of {@code sql} return legacy's rows, in legacy's order where
     * {@code sql} orders them, on two passes each: the one the plan built as it was described, and the one the open of
     * a second query builds while the first is open.
     */
    protected static void sharedObjectTables(CairoEngine engine, SqlExecutionContext context) throws SqlException {
        engine.execute("CREATE TABLE so_t AS (SELECT x::INT id, (x % 100)::INT k, (CASE WHEN x % 2 = 0 THEN 'a' ELSE 'b' END || (x % 5))::SYMBOL s,"
                + " (x * 7_919) % 20_011 v, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
        engine.execute("CREATE TABLE so_u AS (SELECT (x - 1)::INT k, (x * 10)::INT w FROM long_sequence(150))", context);
        engine.execute("CREATE TABLE so_b AS (SELECT (x * 3)::INT lo, x c FROM long_sequence(40))", context);
        engine.execute("CREATE TABLE so_q AS (SELECT timestamp_sequence('2024-01-01', 7_000_000) ts, (x % 100)::INT k, x FROM long_sequence(3_000))"
                + " TIMESTAMP(ts) PARTITION BY HOUR", context);
        context.changePageFrameSizes(256, 256);
    }

    /**
     * The results of the calls of {@link #testWindowKernelVolatileArgumentsFollowRowAndProjectionOrder} at the row that the
     * window visits as number {@code visit}, on the batch engine: it computes the four values of each input row before the
     * window reads one, in the order of the calls.
     */
    protected static long[] valuesOncePerRow(int visit, boolean isDescending, boolean isLagFirst) {
        // the values before those of input row n, from 0
        final LongUnaryOperator before = n -> 4 * (isDescending ? 8 - n : n);
        final int start = visit % 3;
        final long first = before.applyAsLong(start) + (isLagFirst ? 4 : 1);
        final long nth = visit < 3 ? Numbers.LONG_NULL : before.applyAsLong(start + 3) + (isLagFirst ? 3 : 2);
        final long lag = (visit < 3 ? before.applyAsLong(visit) + 1 : before.applyAsLong(visit - 3)) + (isLagFirst ? 1 : 3);
        return isLagFirst ? new long[]{lag, nth, first} : new long[]{first, nth, lag};
    }

    /**
     * The bytes the batch execution of {@code sql}, a materialized window, holds in its query's memory tracker once it
     * evaluated its rows.
     */
    /**
     * Asserts that WINDOW JOIN {@code sql} over {@code $s}, which is {@code slave}, returns what the LEGACY engine does over
     * {@code table}, a table of the same rows, and that its drivers read the slave where it is.
     */
    /**
     * A table of {@code rows} rows with a DECIMAL column of each width: NULL, zero, the extremes of the width and one
     * step inside them, values one step apart, and random values; the DECIMAL256 values have 70 digits, whose sums over
     * the table fit 76. dn holds NULLs alone, k and g partition and order the rows, and every two rows share a second of
     * ts.
     */
    protected static void createWindowFollowupDecimalTable(String name, int rows) throws SqlException {
        final StringSink columns = new StringSink();
        // a width's maximum, one step inside it, and two values one step apart, which differ in the sign bit of the low
        // limb of a DECIMAL128 or a DECIMAL256 alone: 2^63 and 2^63 - 1 unscaled
        final String[][] widths = {
                {"d8", "2, 1", "9.9m", "9.8m", "0.1m", "-0.1m"}, {"d16", "4, 2", "99.99m", "99.98m", "0.01m", "-0.01m"},
                {"d32", "9, 3", "999999.999m", "999999.998m", "0.001m", "-0.001m"},
                {"d64", "18, 4", "99999999999999.9999m", "99999999999999.9998m", "0.0001m", "-0.0001m"},
                {"d128", "38, 5", "9".repeat(33) + ".99999m", "9".repeat(33) + ".99998m", "92233720368547.75808m", "92233720368547.75807m"},
                {"d256", "70, 6", "9".repeat(64) + ".999999m", "9".repeat(64) + ".999998m", "9223372036854.775808m", "9223372036854.775807m"}
        };
        for (String[] width : widths) {
            final String type = width[0].equals("d256") ? "76, 6" : width[1];
            columns.put("(CASE x % 13 WHEN 0 THEN NULL WHEN 1 THEN ").put(width[2]).put(" WHEN 2 THEN -").put(width[2]).put(" WHEN 3 THEN ")
                    .put(width[3]).put(" WHEN 4 THEN -").put(width[3]).put(" WHEN 5 THEN 0m WHEN 6 THEN ").put(width[4]).put(" WHEN 7 THEN ").put(width[5])
                    .put(" ELSE rnd_decimal(").put(width[1]).put(", 0) END)::DECIMAL(").put(type).put(") ").put(width[0]).put(", ");
        }
        execute("CREATE TABLE " + name + " AS (SELECT x id, (x % 7)::INT k, (x % 5)::INT g, " + columns + "NULL::DECIMAL(18, 4) dn, "
                + "(x / 2 * 1_000_000)::TIMESTAMP ts FROM long_sequence(" + rows + ")) TIMESTAMP(ts) PARTITION BY HOUR");
    }

    // the values of d and f have so few digits that the sums of them and of their products are exact, in whatever order
    // an engine adds them
    protected static void createWindowKernelTable(int rows) throws SqlException {
        execute("CREATE TABLE wk AS (SELECT x id, (x % 7)::INT k, (x % 5)::INT g, rnd_symbol('a', 'b', 'c', NULL) s, rnd_symbol('p', 'q', NULL) y, "
                + "CASE WHEN x % 11 = 0 THEN NULL ELSE rnd_long(-1_000_000, 1_000_000, 0) END v, CASE WHEN x % 10 = 0 THEN NULL ELSE rnd_int() END i, "
                + "CASE x % 13 WHEN 0 THEN NULL WHEN 1 THEN 1.7976931348623157e308 * (x + 1) WHEN 2 THEN -1.7976931348623157e308 * (x + 1) WHEN 3 THEN -0.0 "
                + "ELSE (rnd_int() % 25_600) / 512.0 END d, CASE WHEN x % 9 = 0 THEN NULL ELSE (abs(rnd_int() % 4_096) / 4096.0)::FLOAT END f, "
                + "CASE WHEN x % 7 = 0 THEN NULL ELSE rnd_date('1950-01-01', '2050-01-01', 0) END m, "
                + "CASE WHEN x % 6 = 0 THEN NULL ELSE rnd_timestamp('1950-01-01', '2050-01-01', 0) END n, "
                + "CASE WHEN x % 6 = 1 THEN NULL ELSE rnd_timestamp('1950-01-01', '2050-01-01', 0) END::TIMESTAMP_NS nn, "
                + "rnd_decimal(2, 1, 5) e8, rnd_decimal(4, 2, 5) e16, rnd_decimal(9, 3, 5) e32, rnd_decimal(18, 4, 5) e64, "
                + "rnd_decimal(38, 5, 5) e128, rnd_decimal(76, 6, 5) e256, (x / 3 * 1_000_000)::TIMESTAMP ts FROM long_sequence(" + rows + ")) "
                + "TIMESTAMP(ts) PARTITION BY HOUR");
    }

    // compares rows with relative floating-point tolerance on named statistic columns
    protected static void assertRowsWithStatistics(String sql, CharSequence expected, CharSequence actual, String... statistics) {
        final String[] expectedRows = expected.toString().split("\n");
        final String[] actualRows = actual.toString().split("\n");
        Assert.assertEquals(sql, expectedRows[0], actualRows[0]);
        Assert.assertEquals(sql, expectedRows.length, actualRows.length);
        final String[] names = expectedRows[0].split("\t");
        for (int row = 1; row < expectedRows.length; row++) {
            final String[] expectedCells = expectedRows[row].split("\t", -1);
            final String[] actualCells = actualRows[row].split("\t", -1);
            for (int c = 0; c < names.length; c++) {
                final String e = expectedCells[c];
                final String a = actualCells[c];
                if (!e.equals(a)) {
                    final String message = names[c] + " of row " + row + " in " + sql;
                    if (Arrays.stream(statistics).noneMatch(names[c]::startsWith) || e.equals("null") || a.equals("null")) {
                        Assert.assertEquals(message, e, a);
                    }
                    final double value = Double.parseDouble(e);
                    Assert.assertEquals(message, value, Double.parseDouble(a), 1e-9 * Math.max(Math.abs(value), 1));
                }
            }
        }
    }

    /**
     * Creates the tables of the WINDOW JOIN kernel tests: master rows wm every 2 seconds and slave rows ws every 100 ms,
     * whose windows of seconds span the batches of the slave rows; k keys both by a SYMBOL, NULL among the slave rows, v
     * and d hold NULL at some slave rows, i is never NULL, st holds text with NULL.
     */
    protected static void createWindowJoinKernelTables() throws SqlException {
        execute("CREATE TABLE wm AS (SELECT x id, rnd_symbol('a', 'b', 'c') k, (x * 2_000_000 + x % 3)::TIMESTAMP ts FROM long_sequence(3_000)) "
                + "TIMESTAMP(ts) PARTITION BY HOUR");
        execute("""
                CREATE TABLE ws AS (SELECT x id, rnd_symbol('a', 'b', 'c', NULL) k, CASE WHEN x % 11 = 0 THEN NULL ELSE rnd_long() END v,
                CASE WHEN x % 13 = 0 THEN NULL ELSE rnd_double() * 100 - 50 END d, (x % 100)::INT i, rnd_str('p', 'q', NULL) st,
                (x * 100_000)::TIMESTAMP ts FROM long_sequence(60_000)) TIMESTAMP(ts) PARTITION BY HOUR""");
    }

    /**
     * Asserts that warm executions of each of {@code shapes}, a query memory limit, or 0 for none, the operation of the
     * plan that runs on {@code workerCount} workers, and the query, allocate on the consumer and on the workers of the pool
     * what they did over ten times fewer driving rows: each factory reads l of 20,000 rows, then of 200,000, as many
     * result rows as legacy counts each time; {@code $1} is a hundredth of l's rows. Of ten executions at each size, the
     * least of the last seven counts: the JVM's own allocations, which a recompiled method makes, do not recur, and
     * neither do the buffers the first executions over more rows add to those in flight.
     */
    protected static long zeroGcAllocatedBytes(com.sun.management.ThreadMXBean bean, LongList threads) {
        long bytes = 0;
        for (int i = 0, n = threads.size(); i < n; i++) {
            bytes += bean.getThreadAllocatedBytes(threads.getQuick(i));
        }
        return bytes;
    }

    /**
     * Reads the rows of an execution of {@code factory} under query memory limit {@code limit}, or none for 0, and
     * returns the evidence its exchanges recorded.
     */
    protected static PlanAnalysis zeroGcEvidence(RecordCursorFactory factory, long limit) throws SqlException {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
        try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            long rows = 0;
            while (cursor.hasNext()) {
                rows++;
            }
            Assert.assertEquals(100_000, rows);
            return metrics.metrics();
        }
    }

    /**
     * Asserts that the rows of the batch engine's {@code sql}, under query memory limit {@code limit}, or none for 0,
     * are legacy's rows without a limit, in any order, and adds the rows of each batch
     * the consumer reads to {@code sizes}.
     */
    /**
     * The query memory limit under which an operator that keeps the rows of {@code located} by locator runs over explicit
     * reads, whatever the read mode of the suite, where {@code limit} holds it over mapped frames, see
     * {@link #locatorWindowLimit(CairoEngine, long, LocatedRows)}.
     */
    static long locatorReadLimit(CairoEngine engine, long limit, LocatedRows located) {
        return isExplicitRead() ? locatorWindowLimit(engine, limit, located) : limit;
    }

    /**
     * The query memory limit under which a sort over a scan of {@code table} that one driver reads explicitly runs, where
     * {@code limit} holds it over mapped frames, see
     * {@link #locatorWindowLimit(CairoEngine, String, long, long, boolean, int, String[], long...)}.
     */
    static long locatorReadLimit(CairoEngine engine, String table, long limit, long rows, boolean isSized, int copies, String[] locatedColumns,
                                 long... copiedWidths) {
        return isExplicitRead() ? locatorWindowLimit(engine, table, limit, rows, isSized, copies, locatedColumns, copiedWidths) : limit;
    }

    /**
     * Compares {@code executions} executions of one batch factory of {@code sql} with legacy's rows, in legacy's order
     * when {@code isOrdered}: each reads the rows, reads them again after toTop() and counts them with calculateSize().
     */
    protected static void assertFailure(SqlException expected, Throwable actual) {
        Assert.assertTrue(actual.toString(), actual instanceof CairoException);
        TestUtils.assertEquals(expected.getFlyweightMessage(), ((CairoException) actual).getFlyweightMessage());
        Assert.assertEquals(expected.getPosition(), ((CairoException) actual).getPosition());
    }

    /**
     * Asserts that the batch engine returns legacy's rows of {@code sql} under query memory limit {@code limit}.
     */
    /**
     * Asserts the transaction ids a query that failed at a row read: legacy reads those of the rows before the failure,
     * and the batch engine, which evaluates a batch before it raises its first error, may read those of the rest of it.
     */
    /**
     * Expects {@code factory} to return {@code expected}, reading by the index of its table exactly when
     * {@code isIndexed}.
     */
    protected static void assertIndexUsage(boolean isIndexed, String sql, StringSink expected, RecordCursorFactory factory) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            Assert.assertEquals(sql, isIndexed, cursor.isUsingIndex());
            TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, new StringSink());
        }
    }

    /**
     * Asserts that the batch engine returns legacy's rows of {@code sql} at the smallest query memory limit legacy runs
     * it at, or at {@link #MEMORY_FLOOR_MIN_LIMIT} where legacy charges less, also after the same factory ran without a
     * limit, in batches of the most rows; that the exchanges then hold at most half the limit; that a limit below one
     * row of the payload fails it with legacy's error and releases everything; and that the factory runs again.
     */
    /**
     * {@link #assertMemoryFloorAt} for a sort that keeps the rows of a scan of {@code table} by their scan row ids, at
     * {@code limit}, over Parquet partitions where {@code isParquet}. Explicit reads of native partitions
     * keep no frames for row ids, see {@link #rowIdReadLimit}, so that over them the batch engine returns legacy's rows
     * under the limit that rowIdReadLimit measures on one worker, and fails under a limit below one row. Over Parquet ones
     * they keep one row group that they read rows back of, and read those of one other at a time.
     */
    /**
     * Asserts that the batch engine sorts the rows of {@code sql}, which reads n, as legacy does in the memory of
     * {@code copiedBytes} bytes of copies and the entries of {@code entryCount} rows, a key word and a slot each, beside
     * the batches of the scan and of the emission.
     */
    /**
     * Asserts that the batch engine returns legacy's rows of {@code sql} under query memory limit {@code limit}, as
     * {@link #assertMemoryFloor} does at legacy's floor; a limit of 0 asserts the rows without a limit alone.
     */
    /**
     * Asserts that the batch engine returns {@code expectedRows} rows of {@code sql} under query memory limit
     * {@code limit}, in batches of at most {@code expectedMaxRows} rows, one of which has as many, and returns the
     * evidence of the execution.
     */
    protected static PlanAnalysis assertMemoryFloorBatchRows(SqlCompiler compiler, SqlExecutionContext context, String sql, long limit, long expectedRows, int expectedMaxRows) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
            try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
                final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
                int maxRows = 0;
                long rows = 0;
                while (result.poll() == ResultBatch.Status.READY) {
                    maxRows = Math.max(maxRows, result.remaining());
                    rows += result.remaining();
                    result.skip(result.remaining());
                }
                Assert.assertEquals(sql, ResultBatch.Status.END, result.poll());
                Assert.assertEquals(sql, expectedRows, rows);
                Assert.assertEquals(sql, expectedMaxRows, maxRows);
                return metrics.metrics();
            } finally {
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * Runs each of {@code shapes}, joins of l with r on a key, over the tables of {@link #MEMORY_FLOOR_LOOKUP_TABLES} on
     * {@code workers} workers, whose drivers each run {@code operation}, at {@link #latestRowsLimit}, see
     * {@link #assertMemoryFloorAt}.
     */
    /**
     * Compares the result with legacy's in sequence, or as a multiset where legacy's plan advertises no order: its
     * covering read of several keys emits them in the order the query lists them.
     */
    /**
     * Asserts that the batch plan of {@code sql} has an operation containing {@code operation} that runs in
     * {@code workers} workers.
     */
    protected static void assertPlanLine(SqlCompiler compiler, SqlExecutionContext context, String sql, String operation, int workers) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            final StringSink plan = new StringSink();
            TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
            Assert.assertTrue(plan.toString(), plan.toString().lines().anyMatch(line -> line.contains(operation) && line.endsWith(" " + workers + " |")));
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * Runs {@link #assertRowIdMemoryFloor} at {@code limit} for each of {@code shapes}, sorts of the rows of table
     * {@code t}, which {@code ddl} creates, with {@code workers} workers, over Parquet partitions where {@code isParquet}.
     */
    /**
     * Runs each of {@code shapes}, joins of the tables of {@link #MEMORY_FLOOR_TEMPORAL_LEFT} and
     * {@link #MEMORY_FLOOR_TEMPORAL_RIGHT}, on one, four and eight workers at {@link #latestRowsLimit}, see
     * {@link #assertMemoryFloorAt}. {@code isShared}: each driver keeps the latest rows, rather than one that joins all rows,
     * as it does in a SPLICE JOIN whose limit is too small for ranges of time.
     */
    protected static void assertUnreadable(Runnable read, String message) {
        try {
            read.run();
            Assert.fail("expected " + message);
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), message);
        }
    }

    protected static CharSequence assertCastFails(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        long rowCount = 0;
        try (RecordCursor cursor = factory.getCursor(context)) {
            while (cursor.hasNext()) {
                Assert.assertEquals(++rowCount, cursor.getRecord().getLong(0));
            }
            Assert.fail("expected cast failure");
            return null;
        } catch (ImplicitCastException e) {
            Assert.assertTrue(rowCount <= 9_000);
            return e.getFlyweightMessage();
        }
    }

    protected static long assertMultiplesOfThree(RecordCursor cursor) {
        long count = 0;
        while (cursor.hasNext()) {
            Assert.assertEquals(3 * ++count, cursor.getRecord().getLong(0));
        }
        return count;
    }

    protected static String allTypesTable(int rowCount, String partitionBy) {
        final String step = partitionBy.equals("HOUR") ? "10_000_000" : "30_000_000";
        return "CREATE TABLE all_types AS (SELECT " + ALL_TYPES_COLUMNS + "timestamp_sequence('2024-01-01', " + step
                + ") ts FROM long_sequence(" + rowCount + ")) TIMESTAMP(ts) PARTITION BY " + partitionBy;
    }

    /**
     * Asserts that a pin on a compacted batch of a backward read, which decodes each frame whole, keeps its values
     * after the batches move on.
     */
    protected static void assertCompactedParquetPin(SqlCompiler compiler, SqlExecutionContext context, TestWorkerPool pool, int frameRows, int rowCount) throws SqlException {
        try (RecordCursorFactory factory = compiler.compile("SELECT x, x+2 n, x xx FROM t WHERE x % 8192 = 1 ORDER BY ts DESC", context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            final ResultBatch batch = ResultBatch.of(cursor);
            Assert.assertNotNull(batch);
            Assert.assertTrue(batch.ensureRows());
            awaitDriversParked(pool);
            Assert.assertEquals(rowCount - frameRows + 1, batch.nextRow().getLong(0));
            Assert.assertTrue(batch.ensureRows());
            final ColumnView column = batch.denseColumn(0);
            Assert.assertNotNull(column);
            final long address = batch.contiguousAddress(0, 3);
            Assert.assertNotEquals(0, address);
            Assert.assertEquals(address, batch.contiguousAddress(2, 3));
            final long pinned = rowCount - 2L * frameRows + 1;
            try (QuietCloseable pin = column.retainData()) {
                Assert.assertNotNull(pin);
                for (long expected = pinned; expected > 0; expected -= frameRows) {
                    Assert.assertTrue(batch.ensureRows());
                    final Record record = batch.nextRow();
                    Assert.assertEquals(expected, record.getLong(0));
                    Assert.assertEquals(expected + 2, record.getLong(1));
                    Assert.assertEquals(expected, record.getLong(2));
                }
                Assert.assertFalse(batch.ensureRows());
                Assert.assertEquals(pinned, Unsafe.getLong(address));
            }
        }
    }

    /**
     * Waits up to 10 seconds for {@code signal} to cancel {@code generation} and tells whether it did: the stop signal
     * of a driver tells when its segment stops it.
     */
    protected static boolean awaitCancelled(FiberCancellationSignal signal, long generation) {
        final long deadline = System.nanoTime() + 10_000_000_000L;
        while (!signal.isCancelled(generation) && System.nanoTime() < deadline) {
            Os.pause();
        }
        return signal.isCancelled(generation);
    }

    protected static void awaitDriversParked(TestWorkerPool pool) {
        final long deadline = System.nanoTime() + 60_000_000_000L;
        while (pool.getFiberRuntime().getOutstandingTaskCount() > 0) {
            Assert.assertTrue("drivers did not park", System.nanoTime() < deadline);
            Os.pause();
        }
    }

    protected static void awaitDriversParked(TestWorkerPool pool, CairoEngine engine) {
        final long deadline = System.nanoTime() + 60_000_000_000L;
        while (true) {
            awaitDriversParked(pool);
            Assert.assertTrue("file reads did not finish", engine.awaitFileReadPoolIdle(60_000));
            if (pool.getFiberRuntime().getOutstandingTaskCount() == 0) {
                return;
            }
            Assert.assertTrue("drivers did not park", System.nanoTime() < deadline);
        }
    }

    /**
     * Waits until every fiber of {@code pool} is a driver stopped in the middle of a batch, counted by {@code blocked}:
     * the drivers without a fiber are parked, and only their consumer or the release of the stopped ones wakes them.
     */
    protected static void awaitDriversStopped(TestWorkerPool pool, AtomicInteger blocked) {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (blocked.get() == 0 || pool.getFiberRuntime().getOutstandingTaskCount() != blocked.get()) {
            Assert.assertTrue("drivers did not stop", System.nanoTime() < deadline);
            Os.pause();
        }
    }

    /**
     * Asserts that both engines return {@code expected}, the batch engine on two executions of one factory, without the
     * battery of {@code assertQuery}, which clears the engine and with it the lead of a live view.
     */
    protected static void assertLiveView(String sql, String expected) throws Exception {
        final StringSink actual = new StringSink();
        printSql(sql, actual);
        TestUtils.assertEquals(sql, expected, actual);
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql)) {
            for (int i = 0; i < 2; i++) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    TestUtils.assertCursor(expected, cursor, factory.getMetadata(), true, actual);
                }
            }
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    protected static void assertWindowSums(CairoEngine db, SqlExecutionContext context, String sql, double[][] expected) throws SqlException {
        try (RecordCursorFactory factory = db.select(sql, context)) {
            for (int col = 0; col < expected[0].length; col++) {
                Assert.assertEquals(ColumnType.DOUBLE, factory.getMetadata().getColumnType(col));
            }
            for (int pass = 0; pass < 2; pass++) {
                try (RecordCursor cursor = factory.getCursor(context)) {
                    for (double[] row : expected) {
                        Assert.assertTrue(sql, cursor.hasNext());
                        for (int col = 0; col < row.length; col++) {
                            Assert.assertEquals(sql, row[col], cursor.getRecord().getDouble(col), 0);
                        }
                    }
                    Assert.assertFalse(sql, cursor.hasNext());
                }
            }
        }
    }

    protected static void appendSubstrings(StringBuilder rows, int id, String substring) {
        final String text = substring == null ? "" : substring;
        final int length = substring == null ? -1 : substring.length();
        rows.append(id).append('\t').append(text).append('\t').append(text).append('\t').append(length).append('\t').append(length).append('\n');
    }

    protected static String substringFrom(String text, Integer start) {
        return text == null || start == null ? null : text.substring((int) Math.min(text.length(), Math.max(0L, start - 1L)));
    }

    /**
     * Compares the rows of {@code sql} with legacy's, in their order where {@link #hasOrder}.
     */
    /**
     * Asserts that the plan runs every operation on {@code drivers} drivers but those named {@code serial}.
     */
    protected static void assertRunsInDrivers(String plan, int drivers, String... serial) {
        for (String line : plan.split("\n")) {
            if (line.startsWith("|") && !line.contains("| Operation ") && !line.endsWith(" " + drivers + " |")) {
                Assert.assertTrue(plan, Arrays.stream(serial).anyMatch(line::contains));
            }
        }
    }

    /**
     * Asserts that the stages over {@code sources}, queries over {@code ds} with a column x and a SYMBOL column f, return
     * what legacy's return: joins whose drivers read f, and stages that compare its texts or keys.
     */
    /**
     * As {@link #assertSymbolReadersMatchLegacy}, where legacy reads {@code reference}, a query with the rows of
     * {@code source}.
     */
    /**
     * Asserts that the batch result of {@code sql} matches legacy's result of {@code reference}, an equivalent query
     * that legacy runs, over two cursors of each.
     */
    protected static void assertParquetPartitions(String table, int expectedCount) throws Exception {
        final StringSink sink = new StringSink();
        printSql("SELECT count() FROM table_partitions('" + table + "') WHERE isParquet", sink);
        TestUtils.assertEquals("count\n" + expectedCount + "\n", sink);
    }

    /**
     * Asserts that {@code actual} is a result of {@code sql}, of which legacy returns {@code expected}: the same rows, in
     * the same order where {@link #hasMatchOrder}. A LIMIT that takes rows without an order takes as many as legacy, of
     * the rows of the query without the LIMIT, whose text has no types.
     */
    /**
     * Asserts that the batch result of {@code sql} matches legacy's while a {@link MorselHold} of {@code hold} holds
     * the first morsel the batch delivers.
     */
    /**
     * Awaits {@code latch} for at most 10 seconds and records a timeout in {@code isGuardFired}, so a test that holds a
     * driver cannot hang when the overlap it waits for never comes.
     */
    protected static void awaitGuarded(CountDownLatch latch, AtomicBoolean isGuardFired) {
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) {
                isGuardFired.set(true);
            }
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    protected static void createUnionTables(CairoEngine engine, SqlExecutionContext context) throws SqlException {
        engine.execute("CREATE TABLE t AS (SELECT (x % 10)::INT k, x v FROM long_sequence(160_000))", context);
        engine.execute("CREATE TABLE d AS (SELECT (x % 400)::INT k, x id FROM long_sequence(16_000))", context);
        engine.execute("CREATE TABLE a AS (SELECT (x % 12)::INT k, x v FROM long_sequence(40))", context);
    }

    /**
     * The tables of the tests of lookups with many keys: {@link #MEMORY_FLOOR_LOOKUP_TABLES}, d, whose rows look up 2_000 keys
     * of r after its last row, and e, whose one row looks up r's oldest key, which its search finds past all 20_000.
     */
    protected static void createLookupTables(CairoEngine engine, SqlExecutionContext context) throws SqlException {
        for (String ddl : MEMORY_FLOOR_LOOKUP_TABLES) {
            engine.execute(ddl, context);
        }
        engine.execute("CREATE TABLE d AS (SELECT x id, x::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(2_000)) "
                + "TIMESTAMP(ts) PARTITION BY HOUR", context);
        engine.execute("CREATE TABLE e AS (SELECT 1L id, 1 k, '2024-01-01'::TIMESTAMP ts FROM long_sequence(1)) TIMESTAMP(ts) PARTITION BY DAY", context);
    }

    protected static void createOpenWaitTables() throws SqlException {
        execute("CREATE TABLE waiting (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE TABLE w AS (SELECT x::TIMESTAMP ts, x v, (x % 3)::INT k FROM long_sequence(50)) TIMESTAMP(ts) PARTITION BY DAY");
    }

    /**
     * The lines of a printed batch plan whose operation is {@code operation} and that run in {@code workers} workers.
     */
    protected static long countPlanLines(String plan, String operation, int workers) {
        return plan.lines().filter(line -> (line.contains("\u2500" + operation + " ") || line.contains("| " + operation + " "))
                && line.endsWith(" " + workers + " |")).count();
    }

    /**
     * Table {@code d}: ids in scan order, a key whose first rows come in an order of their own, values with NULLs.
     */
    protected static void createDeliveryTable(CairoEngine engine, SqlExecutionContext context) throws SqlException {
        engine.execute("CREATE TABLE d AS (SELECT x id, ((x * 62) % 97)::int k, CASE WHEN x % 7 = 0 THEN NULL ELSE x * 3 - 30_000 END v, "
                + "x % 5 = 0 keep, timestamp_sequence('2024-01-01', 1_000_000) ts FROM long_sequence(20_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
    }

    protected static void createLoweringTables() throws Exception {
        execute("CREATE TABLE t AS (SELECT x, x * 2 y, ('k' || (x % 2))::SYMBOL s, (x * 3_600_000_000)::TIMESTAMP ts FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE u AS (SELECT x, x + 1 y, (x * 3_600_000_000)::TIMESTAMP ts FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY DAY");
    }

    /**
     * The rows of {@code sql} on {@code engine}, followed by the message of the error that ends them, if any.
     */
    /**
     * Runs {@code sql} on the batch engine, asserts that it returns {@code expected}, and returns the evidence of the
     * execution, read before its cursor closes.
     */
    protected static PlanAnalysis decodeEvidence(SqlCompiler compiler, SqlExecutionContext context, String sql, String expected) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (
                BatchMetrics metrics = BatchMetrics.open();
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            final StringSink sink = new StringSink();
            final StringSink row = new StringSink();
            CursorPrinter.println(factory.getMetadata(), sink);
            while (cursor.hasNext()) {
                row.clear();
                CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), row);
                sink.put(row);
            }
            TestUtils.assertEquals(sql, expected, sink);
            return metrics.metrics();
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * Registers a wait with {@code sink} and returns the pending exception to throw, as {@link #deferredWait} does.
     */
    /**
     * Runs {@code SELECT x FROM t WHERE test_latched_counter()} over {@link #TASK_WAIT_ARMING_ROWS} rows in morsels of
     * 2,000 on the parallel drivers of {@code context}, where the first row of a morsel that a driver on a worker reads
     * registers {@code wait}, once, and hands the result to {@code consumer} once the run of that driver arms the wait,
     * which counts down {@code armEntered} as it begins, then closes the cursor.
     */
    protected static void taskWaitArmingQuery(CairoEngine engine, SqlCompiler compiler, SqlExecutionContext context, TaskWait wait,
                                              CountDownLatch armEntered, TaskWaitArmingConsumer consumer) throws Exception {
        engine.execute("CREATE TABLE t AS (SELECT x FROM long_sequence(" + TASK_WAIT_ARMING_ROWS + "))", context);
        context.changePageFrameSizes(2_000, 2_000);
        final Thread consumerThread = Thread.currentThread();
        final AtomicBoolean isRegistered = new AtomicBoolean();
        TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
            @Override
            public boolean canReadAhead() {
                return true;
            }

            @Override
            public boolean onGet(Record rec, int count) {
                if (rec.getLong(0) % 2_000 != 1) {
                    return true;
                }
                if (Thread.currentThread() == consumerThread) {
                    // the consumer's thread runs drivers as well: it leaves a morsel to a driver on a worker
                    awaitLatch(armEntered);
                    return true;
                }
                final TaskWait.Sink sink = TaskWait.current();
                if (sink != null && isRegistered.compareAndSet(false, true)) {
                    sink.accept(wait);
                    throw QueryPendingException.INSTANCE;
                }
                return true;
            }
        });
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        final TaskWait.Sink previous = TaskWait.enter(registered -> {
        });
        try (RecordCursorFactory factory = compiler.compile("SELECT x FROM t WHERE test_latched_counter()", context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
            Assert.assertNotEquals(ResultBatch.Status.END, result.poll());
            Assert.assertTrue("no driver on a worker armed the wait", armEntered.await(1, TimeUnit.MINUTES));
            consumer.accept(result);
        } finally {
            TaskWait.enter(previous);
            TestLatchedCounterFunctionFactory.reset(null);
            context.setQueryEngine(previousEngine);
            context.restoreToDefaultPageFrameSizes();
        }
    }

    protected static QueryPendingException deferredWait(TaskWait.Sink sink, ConcurrentLinkedQueue<Runnable> wakes) {
        sink.accept(new TaskWait() {
            @Override
            public void arm(Runnable wake) {
                wakes.add(wake);
            }

            @Override
            public void close() {
            }

            @Override
            public int getReason() {
                return FiberWaitCoordinator.REASON_PROGRESS;
            }
        });
        return QueryPendingException.INSTANCE;
    }

    /**
     * The header and rows of {@code sql} on {@code queryEngine}, or the header and the error that ends the rows.
     */
    protected static String fuzzFixRows(SqlCompiler compiler, SqlExecutionContext context, String sql, QueryEngine queryEngine) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(queryEngine);
        final StringSink sink = new StringSink();
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            CursorPrinter.println(factory.getMetadata(), sink);
            final StringSink rows = new StringSink();
            try (RecordCursor cursor = factory.getCursor(context)) {
                while (cursor.hasNext()) {
                    CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), rows);
                }
                sink.put(rows);
            } catch (CairoException | ImplicitCastException e) {
                sink.put("error: ").put(((FlyweightMessageContainer) e).getFlyweightMessage()).put('\n');
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
        return sink.toString();
    }

    /**
     * The BATCH plan of {@code sql}; {@code context} keeps the engine it has.
     */
    protected static String explainBatch(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final QueryEngine engine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try {
            final StringSink plan = new StringSink();
            TestUtils.printSql(compiler, context, "EXPLAIN " + sql, plan);
            return plan.toString();
        } finally {
            context.setQueryEngine(engine);
        }
    }

    /**
     * The query memory limit L that leaves a test the room {@code limit} leaves it over mapped scans, which charge
     * nothing, when {@code drivers} drivers read {@code table} explicitly: each holds the window it serves and the one it
     * reads ahead, half its budget W = L / 4 / drivers each but never less than a batch of rows, and spare windows up to
     * W. The reads then take at most max(L / 4, R) + L / 4, so L = max(2 limit, 4 (limit + R) / 3), where R is what the
     * windows of the batch-row floor hold, rows read once and so no more than the table; or only R, so L = limit + R,
     * when even the smallest of them exceeds W and no spare fits.
     */
    protected static long explicitReadLimit(CairoEngine engine, String table, long limit, int drivers) {
        if (!isExplicitRead()) {
            return limit;
        }
        // a window of the floor takes a batch of rows, or the rest of its partition when that would not fill another
        long held = 0;
        long smallest = Long.MAX_VALUE;
        long tableBytes = 0;
        try (TableReader reader = engine.getReader(table)) {
            for (int partition = 0, n = reader.getPartitionCount(); partition < n; partition++) {
                final long rows = reader.openPartition(partition);
                for (long lo = 0; lo < rows; lo += BATCH_ROW_COUNT) {
                    tableBytes += readWindowBytes(reader, partition, rows, Math.min(BATCH_ROW_COUNT, rows - lo));
                }
                if (rows >= 2 * BATCH_ROW_COUNT) {
                    final long ahead = Math.min(rows - BATCH_ROW_COUNT, 2 * BATCH_ROW_COUNT - 1);
                    final long batchBytes = readWindowBytes(reader, partition, rows, BATCH_ROW_COUNT);
                    held = Math.max(held, batchBytes + readWindowBytes(reader, partition, rows, ahead));
                    smallest = Math.min(smallest, batchBytes);
                } else if (rows > 0) {
                    final long bytes = readWindowBytes(reader, partition, rows, rows);
                    held = Math.max(held, bytes);
                    smallest = Math.min(smallest, bytes);
                }
            }
        }
        final long floorLimit = limit + Math.min(drivers * held, tableBytes);
        return smallest > floorLimit / 4 / drivers ? floorLimit : Math.max(2 * limit, 4 * floorLimit / 3);
    }

    /**
     * The bytes a column of a copy holds once it grew to {@code rows} rows of {@code valueBytes}-byte values as they
     * came, without a reservation: past its first page of 64 KiB, a copy doubles its pages as it grows.
     */
    protected static long grownCopyBytes(long rows, int valueBytes) {
        final long bytes = rows * valueBytes;
        Assert.assertTrue(bytes > 64 << 10);
        return Numbers.ceilPow2((bytes + (64 << 10) - 1) >> 16) << 16;
    }

    /**
     * The bytes the lists of the locators of {@code rows} rows hold once they grew with them a batch at a time, without
     * a reservation: each list doubles from the capacity of a batch as it fills.
     */
    protected static long grownLocatorBytes(long rows) {
        return Numbers.ceilPow2((rows + BATCH_ROW_COUNT - 1) / BATCH_ROW_COUNT) * BATCH_ROW_COUNT * 16;
    }

    /**
     * Whether {@code sql} fixes the order of the rows that a relational join finds for one row, unless no such join is part
     * of it: its builds keep none, so nothing but an ORDER BY of the whole query does.
     */
    protected static boolean hasMatchOrder(String sql) {
        return SORTED.matcher(sql).find() || !RELATIONAL_JOIN.matcher(sql).find();
    }

    /**
     * Whether {@code sql} fixes the order of its rows. DISTINCT, GROUP BY and the set operations without ALL put them out
     * in the order of a hash table, unless an ORDER BY sorts them.
     */
    protected static boolean hasOrder(String sql) {
        return SORTED.matcher(sql).find() || !UNORDERED_SETS.matcher(sql).find();
    }

    /**
     * The groups that {@code sql}, an aggregation, printed as {@code rows}, in their order where the query fixes it, by an
     * ORDER BY or the buckets of a SAMPLE BY, and otherwise in that of their text; the text of an error, one line, as it is.
     */
    protected static String inGroupOrder(String sql, CharSequence rows) {
        return isGroupOrdered(sql) || Chars.indexOf(rows, '\n') < 0 ? rows.toString() : sortedRows(rows);
    }

    /**
     * The query memory that {@code sql} holds in the batch engine once its first row is there.
     */
    protected static long heldBytes(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 256L << 20);
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory(); RecordCursor cursor = factory.getCursor(context)) {
            Assert.assertTrue(sql, cursor.hasNext());
            return context.getMemoryTracker().getUsed();
        } finally {
            context.setQueryEngine(previousEngine);
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        }
    }

    /**
     * Whether the batch scans of the suite read column files explicitly, run with
     * {@code -Dquestdb.test.batch.read.mode=io}, rather than mapping them.
     */
    protected static boolean isExplicitRead() {
        return configuration.getBatchReadMode().isExplicit();
    }

    protected static boolean isGroupOrdered(String sql) {
        return sql.contains("SAMPLE BY") || sql.contains("WINDOW JOIN") || SORTED.matcher(sql).find();
    }

    /**
     * Whether a frame of {@code method} of {@code className} is on the calling thread's stack.
     */
    protected static boolean isOnStack(String className, String method) {
        return StackWalker.getInstance().walk(frames -> frames.anyMatch(f -> f.getClassName().equals(className) && f.getMethodName().equals(method)));
    }

    /**
     * The memory limit of a join by time whose {@code drivers} each keep the latest row of 20_000 keys: the columns that
     * the join puts out, the key, and what the driver knows of it take about 84 bytes, up to twice that while they grow,
     * beside the batches of a driver.
     */
    protected static long latestRowsLimit(int drivers) {
        return (3L * drivers + 2) << 20;
    }

    /**
     * The query memory limit that an operator that retains {@code keptRows} rows of {@code rowBytes} bytes, as the data
     * gives them, runs under over explicit reads, where {@code limit} holds it over mapped scans: it keeps the values of
     * the rows in the windows it read, or in copies of them, which the limit charges where mapped pages leave them in
     * place, an accepted compromise until it reads them by locator. The limit adds those rows and a batch of them more,
     * the rows read past the last the operator took; nothing else.
     */
    protected static long keepingReadLimit(long limit, long keptRows, long rowBytes) {
        return isExplicitRead() ? limit + (keptRows + 2_048) * rowBytes : limit;
    }

    /**
     * The query memory limit under which a join that builds the rows of a scan of {@code table} on {@code drivers} drivers
     * runs over explicit reads, where {@code limit} holds it over mapped scans, whose pages keep the values of the wide
     * {@code column} in place: the build copies those, see {@link #builtValueBytes}, from the windows of its drivers.
     */
    protected static long buildReadLimit(CairoEngine engine, String table, String column, long limit, int drivers) {
        return isExplicitRead() ? explicitReadLimit(engine, table, limit + builtValueBytes(engine, table, column, drivers), drivers) : limit;
    }

    /**
     * The most bytes that a hash build of {@code drivers} drivers holds for the values of {@code column}, one of variable
     * size, of the rows of {@code table}: a copy of them, and the rest of the last chunk of each driver, of 1 MiB.
     */
    protected static long builtValueBytes(CairoEngine engine, String table, String column, int drivers) {
        return columnBytes(engine, table, column) + ((long) drivers << 20);
    }

    /**
     * Has consumers keep the wide values of a Parquet file that a scan reads explicitly by locator, as they do over mapped
     * frames: they tell the width of a column from the bytes of its chunks, which compression takes to a few bytes a value
     * for the repeated characters of the tests, see IoRetainedRows.LOCATED_MIN_WIDTH.
     */
    protected static void keepWideFileValues() {
        if (isExplicitRead()) {
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_COMPRESSION_CODEC, "uncompressed");
        }
    }

    /**
     * The query memory limit {@link #locatorReadLimit} gives over explicit reads, whatever the read mode of the suite, of
     * a sort that keeps {@code rows} rows of a scan of {@code table} that one driver reads, where {@code limit} holds it
     * over mapped frames, see {@link #locatorWindowLimit(CairoEngine, long, LocatedRows)}: the scan skips the
     * {@code locatedColumns}, which the batch the sort emits reads back; a row keeps a locator with its copy row and
     * secondary row, 16 bytes, in lists the sort reserves at its input's size, {@code isSized}, or that double from a
     * batch, and a copy of its other columns, a buffer of each of {@code copiedWidths} bytes a row, a NULL entry of a
     * located column of variable size included, {@code copies} times where a LIMIT compacts its candidates into a second.
     */
    protected static long locatorWindowLimit(CairoEngine engine, String table, long limit, long rows, boolean isSized, int copies,
                                             String[] locatedColumns, long... copiedWidths) {
        return locatorWindowLimit(engine, limit, new LocatedRows(table).skipping(locatedColumns).emitting(1, locatedColumns)
                .keeping(rows, 16, isSized).copying(copies, copiedWidths));
    }

    /**
     * The query memory limit under which an operator that keeps rows by locator runs over explicit reads, where
     * {@code limit} holds it over mapped frames, which keep its rows on their pages: the least L that holds
     * <ul>
     *     <li>{@code limit};</li>
     *     <li>the windows of the scans, of the columns they read: {@link #WINDOW_STORAGES} storages a driver at most, each
     *     of half its window budget, L / 4 over the drivers of the scan, see {@code SegmentDelivery.decodeWindowBytes},
     *     but no more than the largest partition, as a window lies in one, see {@link #partitionWindowBytes}; those of
     *     scans that read one after another, as a hash build and its probe do, at once only one scan's;</li>
     *     <li>a locator of each row the operator keeps, in lists it reserves at its input's size, or that double from a
     *     batch, see {@link #grownLocatorBytes};</li>
     *     <li>a copy of the columns of the rows that are not located, a buffer of each copied width, which doubles past
     *     64 KiB, see {@link #grownCopyBytes}, the copies of it a LIMIT compacts into included;</li>
     *     <li>the values of variable size that a hash build copies, see {@link #builtValueBytes};</li>
     *     <li>the batches the operator emits, see {@code EmittedBatches}: their rows take the bytes the emitted located
     *     columns take of their files a row, and the windows that read them back at most four times those and two
     *     aligned blocks of each file, but no more than the share of a batch of each thread that emits them, which an
     *     eighth of the limit gives each driver of a scan and the consumer its delivery counts as writers of batches,
     *     see {@code MemoryTracker.getBatchByteLimit}, L / 16 over one driver, and an eighth more, as a batch rounds to
     *     whole rows of the bytes the batch before it measured.</li>
     * </ul>
     */
    protected static long locatorWindowLimit(CairoEngine engine, long limit, LocatedRows located) {
        long copyBytes = 0;
        for (int i = 0, n = located.copiedWidths.size(); i < n; i++) {
            final long width = located.copiedWidths.getQuick(i);
            copyBytes += width * located.rows <= 64 << 10 ? 64 << 10 : grownCopyBytes(located.rows, (int) width);
        }
        final long locatorBytes = located.isSized ? located.locatorBytes * located.rows
                : grownLocatorBytes(located.rows) / 16 * located.locatorBytes;
        final long rest = limit + (located.rows > 0 ? locatorBytes : 0) + located.copies * copyBytes + located.keptBytes;
        final LongList partitionWindows = new LongList();
        for (int i = 0, n = located.scans.size(); i < n; i++) {
            partitionWindows.add(partitionWindowBytes(engine, located.scans.getQuick(i), located.skipped));
        }
        final long alignment = configuration.getBatchReadMode().isDirectIo() ? Files.DIRECT_IO_ALIGNMENT : Long.BYTES;
        long batchRowBytes = 0;
        for (int i = 0, n = located.emitted.size(); i < n; i++) {
            final String column = located.emitted.getQuick(i);
            final String table = located.tableOf(engine, column);
            final long tableRows;
            try (TableReader reader = engine.getReader(table)) {
                tableRows = reader.size();
            }
            batchRowBytes += 5 * ((columnBytes(engine, table, column) + tableRows - 1) / tableRows) + 2 * 2 * alignment;
        }
        final long batchBytes = located.emitters * BATCH_ROW_COUNT * batchRowBytes;
        // what the parts take grows with L by less than L where the windows of one scan alone grow with it
        long lo = rest;
        long hi = 64 * (rest + batchBytes);
        Assert.assertTrue(locatorTaken(hi, located, rest, partitionWindows, batchBytes) <= hi);
        while (lo < hi) {
            final long mid = (lo + hi) >>> 1;
            if (locatorTaken(mid, located, rest, partitionWindows, batchBytes) <= mid) {
                hi = mid;
            } else {
                lo = mid + 1;
            }
        }
        return lo;
    }

    /**
     * What an operator that keeps the rows of {@code located} by locator takes under query memory limit {@code limit},
     * see {@link #locatorWindowLimit(CairoEngine, long, LocatedRows)}: {@code rest}, the windows of the scans, whose
     * largest partitions take {@code partitionWindows}, and its emitted batches of {@code batchBytes}, no more than their
     * shares.
     */
    protected static long locatorTaken(long limit, LocatedRows located, long rest, LongList partitionWindows, long batchBytes) {
        final int drivers = located.drivers;
        long taken = rest + Math.min(batchBytes, located.emitters * 9 * limit / (64 * (drivers + 1)));
        long windows = 0;
        for (int i = 0, n = partitionWindows.size(); i < n; i++) {
            final long scanWindows = drivers * WINDOW_STORAGES * Math.min(partitionWindows.getQuick(i), limit / 8 / drivers);
            windows = located.isPhased ? Math.max(windows, scanWindows) : windows + scanWindows;
        }
        return taken + windows;
    }

    /**
     * The query memory limit under which the frame lookups of {@code sql} run on {@code drivers} drivers over explicit
     * reads, where {@code limit} holds them over mapped scans. A HORIZON JOIN reads its master, {@code master},
     * explicitly, which an execution without a limit tells by the bytes it reads so: its drivers claim the morsels a
     * scan of the master's frames would, so its lookups and batches hold what they hold over mapped scans, and the
     * windows of the drivers come on top, see {@link #explicitReadLimit}, or a row group for each driver over Parquet
     * partitions, see {@link #parquetReadLimit}. The lookups of an ASOF or LT JOIN read the frames of their master, which
     * charge nothing, under {@code limit}.
     */
    protected static long lookupReadLimit(SqlCompiler compiler, SqlExecutionContext context, String sql, String master, long limit, int drivers) throws Exception {
        if (!isExplicitRead()) {
            return limit;
        }
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final PlanAnalysis evidence = memoryFloorRows(factory, context, 0, new StringSink());
            Assert.assertNotNull(sql, evidence);
            if (evidence.getMetric(PlanAnalysis.Metric.READ_BYTES) == 0) {
                return limit;
            }
            final boolean isParquet;
            try (TableReader reader = context.getCairoEngine().getReader(master)) {
                isParquet = reader.hasParquetPartitions();
            }
            return isParquet ? parquetReadLimit(context, master, limit, drivers) : explicitReadLimit(context.getCairoEngine(), master, limit, drivers);
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * The batches {@code factory} delivers under query memory limit {@code limit}, read as they become ready.
     */
    protected static long memoryFloorBatches(RecordCursorFactory factory, SqlExecutionContext context, long limit) throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
        try (RecordCursor cursor = factory.getCursor(context)) {
            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
            long batches = 0;
            for (ResultBatch.Status status = result.poll(); status != ResultBatch.Status.END; status = result.poll()) {
                Assert.assertNotEquals(ResultBatch.Status.FAILED, status);
                if (status == ResultBatch.Status.READY) {
                    batches++;
                    result.skip(result.remaining());
                } else {
                    Os.pause();
                }
            }
            return batches;
        } finally {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        }
    }

    /**
     * The smallest query memory limit, to 16 KiB, at which {@code queryEngine} runs {@code sql} to its end; 1 when it
     * charges nothing to the limit.
     */
    protected static long memoryFloorOf(SqlCompiler compiler, SqlExecutionContext context, String sql, QueryEngine queryEngine) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(queryEngine);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final StringSink rows = new StringSink();
            if (memoryFloorRows(factory, context, 1, rows) != null) {
                return 1;
            }
            long lo = 1;
            long hi = 1L << 30;
            while (hi - lo > 16 << 10) {
                final long mid = (lo + hi) >>> 1;
                if (memoryFloorRows(factory, context, mid, rows) != null) {
                    hi = mid;
                    // Drop kept idle ExecutionMemory after a successful probe so the next probe
                    // measures the cold memory floor monotonically rather than inheriting uncharged buffers.
                    Assert.assertNull(memoryFloorRows(factory, context, 1, rows));
                } else {
                    lo = mid;
                }
            }
            return hi;
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    /**
     * Prints the rows of {@code factory} into {@code sink} under a query memory limit of {@code limit} and returns the
     * evidence of its exchanges, which only a batch factory has; null when the limit stops it, which raises the error
     * legacy raises for a limit.
     */
    protected static @Nullable PlanAnalysis memoryFloorRows(RecordCursorFactory factory, SqlExecutionContext context, long limit, StringSink sink) throws Exception {
        return memoryFloorRows(factory, context, limit, sink, PlanAnalysis.forMetrics());
    }

    protected static @Nullable PlanAnalysis memoryFloorRows(RecordCursorFactory factory, SqlExecutionContext context, long limit, StringSink sink, PlanAnalysis metrics) throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
        sink.clear();
        try (BatchMetrics ignored = BatchMetrics.open(metrics); RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(factory.getMetadata(), sink);
            while (cursor.hasNext()) {
                CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
            }
            return metrics;
        } catch (CairoException e) {
            Assert.assertTrue(e.isOutOfMemory());
            TestUtils.assertContains(e.getFlyweightMessage(), "query memory limit exceeded");
            return null;
        } finally {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        }
    }

    /**
     * Prints the rows of batch factory {@code factory} into {@code sink} under a query memory limit of {@code limit},
     * running {@code onOpen} with the query's tracker once the cursor opened, before the rows are read, and
     * {@code onRead} once they are read, before the cursor closes and the evidence of the execution is read.
     */
    protected static PlanAnalysis memoryFloorRowsAround(RecordCursorFactory factory, SqlExecutionContext context, long limit, StringSink sink,
                                                        TrackerHook onOpen, TrackerHook onRead) throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
        sink.clear();
        try (BatchMetrics metrics = BatchMetrics.open(); RecordCursor cursor = factory.getCursor(context)) {
            final MemoryTracker tracker = context.getMemoryTracker();
            onOpen.run(tracker);
            CursorPrinter.println(factory.getMetadata(), sink);
            while (cursor.hasNext()) {
                CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), sink);
            }
            onRead.run(tracker);
            return metrics.metrics();
        } finally {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        }
    }

    /**
     * A files facade that adds to {@code partitions} the partitions of the tables whose paths contain {@code table} as
     * their column files or Parquet files open, once each, in the order they first open: the number that follows
     * {@code partitionPrefix} in the path, less {@code firstNumber}.
     */
    protected static TestFilesFacadeImpl partitionReads(String table, String partitionPrefix, int firstNumber, IntList partitions) {
        return new TestFilesFacadeImpl() {
            @Override
            public long openRO(LPSZ name) {
                record(name);
                return super.openRO(name);
            }

            @Override
            public long openRODirect(LPSZ name) {
                record(name);
                return super.openRODirect(name);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                record(name);
                return super.openRONoCache(name);
            }

            private void record(LPSZ name) {
                final int at = Utf8s.indexOfAscii(name, 0, name.size(), partitionPrefix);
                if (at > -1 && Utf8s.containsAscii(name, table) && (Utf8s.endsWithAscii(name, ".d") || Utf8s.endsWithAscii(name, "data.parquet"))) {
                    int number = 0;
                    for (int i = at + partitionPrefix.length(), n = name.size(); i < n && Character.isDigit(name.byteAt(i)); i++) {
                        number = number * 10 + name.byteAt(i) - '0';
                    }
                    synchronized (partitions) {
                        if (!partitions.contains(number - firstNumber)) {
                            partitions.add(number - firstNumber);
                        }
                    }
                }
            }
        };
    }

    /**
     * What a window of every row of the largest partition of {@code table} holds of its columns but the {@code skipped}
     * ones: a window lies in one partition.
     */
    protected static long partitionWindowBytes(CairoEngine engine, String table, ObjList<String> skipped) {
        long bytes = 0;
        try (TableReader reader = engine.getReader(table)) {
            final IntHashSet columns = new IntHashSet();
            for (int i = 0, n = reader.getMetadata().getColumnCount(); i < n; i++) {
                if (skipped.indexOf(reader.getMetadata().getColumnName(i)) < 0) {
                    columns.add(i);
                }
            }
            for (int partition = 0, n = reader.getPartitionCount(); partition < n; partition++) {
                final long rows = reader.openPartition(partition);
                if (rows > 0) {
                    bytes = Math.max(bytes, readWindowBytes(reader, partition, rows, rows, columns));
                }
            }
        }
        return bytes;
    }

    /**
     * The windows a scan counts for a native partition of one row: one over explicit reads, which read it into a window,
     * none over mapped frames.
     */
    protected static int nativeRowWindows() {
        return isExplicitRead() ? 1 : 0;
    }

    /**
     * The query memory limit L under which a read of the Parquet partitions of {@code table}, of one row group each, runs
     * over explicit reads, where {@code limit} holds it over mapped files, which charge nothing: the read holds the chunks
     * of {@code rowGroups} row groups at once, of F bytes at most, those of the largest file; and the shares of the limit
     * that its windows and batches take, L / 4 and L / 8, grow with it. So L = limit + F + 3 (L - limit) / 8, and
     * L = limit + 8 F / 5.
     */
    protected static long parquetReadLimit(SqlExecutionContext context, String table, long limit, int rowGroups) throws SqlException {
        if (!isExplicitRead()) {
            return limit;
        }
        final QueryEngine queryEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = context.getCairoEngine().select("SELECT max(parquetFileSize) FROM table_partitions('" + table + "')", context);
             RecordCursor cursor = factory.getCursor(context)) {
            Assert.assertTrue(cursor.hasNext());
            return limit + 8 * rowGroups * cursor.getRecord().getLong(0) / 5;
        } finally {
            context.setQueryEngine(queryEngine);
        }
    }

    /**
     * The most memory a Parquet scan of single-page chunks through an ordered gather may take on {@code workers}
     * drivers, n, computed from its floor on one driver, {@code oneWorkerFloor}, and never measured, as the shares of
     * the limit the drivers draw on are separate budgets whose sum timing decides. Beyond the floor on one driver, the
     * scan may take one decode page more, {@code pageBytes}, which the gather's head reserves while another driver
     * holds its own, and the shares of the limit L it runs at: L / 8 for the batches being written, L / 4 for the
     * batches the gather holds ahead of its head, and L / (8 (n + 1)) for the decode window of each driver, the half
     * of its slot of the gather's L / 4. So L = oneWorkerFloor + pageBytes + L / 8 + L / 4 + n L / (8 (n + 1)), and
     * L = (oneWorkerFloor + pageBytes) 8 (n + 1) / (4n + 5).
     */
    protected static long parquetPagesMemoryFloor(long oneWorkerFloor, long pageBytes, int workers) {
        return (oneWorkerFloor + pageBytes) * 8 * (workers + 1) / (4L * workers + 5);
    }

    protected static String printRows(SqlCompiler compiler, SqlExecutionContext context, String sql, QueryEngine queryEngine) throws SqlException {
        return printRows(compiler, context, sql, queryEngine, false);
    }

    /**
     * As {@link #printRows}, each value followed by its type.
     */
    protected static String printTypedRows(SqlCompiler compiler, SqlExecutionContext context, String sql, QueryEngine queryEngine) throws SqlException {
        return printRows(compiler, context, sql, queryEngine, true);
    }

    protected static String printRows(SqlCompiler compiler, SqlExecutionContext context, String sql, QueryEngine queryEngine, boolean isTyped) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(queryEngine);
        final StringSink sink = new StringSink();
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            final StringSink row = new StringSink();
            try (RecordCursor cursor = factory.getCursor(context)) {
                CursorPrinter.println(factory.getMetadata(), sink);
                while (cursor.hasNext()) {
                    row.clear();
                    CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), row, isTyped);
                    sink.put(row);
                }
            } catch (CairoException e) {
                sink.put("error: ").put(e.getFlyweightMessage()).put('\n');
            }
        } finally {
            context.setQueryEngine(previousEngine);
        }
        return sink.toString();
    }

    protected static void awaitLatch(CountDownLatch latch) {
        try {
            Assert.assertTrue("latch timed out", latch.await(30, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    /**
     * A source of one batch per array of (timestamp, id) pairs.
     */
    protected static BatchSource batchSource(long[][] batches) {
        return batchSource(batches, null);
    }

    protected static BatchSource batchSource(long[][] batches, @Nullable Runnable onNext) {
        final ObjList<BatchView> views = new ObjList<>();
        for (long[] pairs : batches) {
            final BatchView view = new BatchView(2);
            final ColumnBuffer timestamps = view.getBuffer(0, ColumnType.TIMESTAMP);
            final ColumnBuffer ids = view.getBuffer(1, ColumnType.LONG);
            for (int i = 0; i < pairs.length; i += 2) {
                timestamps.appendLong(pairs[i]);
                ids.appendLong(pairs[i + 1]);
            }
            timestamps.publish(view.getColumn(0), null);
            ids.publish(view.getColumn(1), null);
            view.setRowCount(pairs.length / 2);
            views.add(view);
        }
        return new BatchSource() {
            private int next;

            @Override
            public void close() {
                Misc.freeObjListAndClear(views);
            }

            @Override
            public BatchView next() {
                if (onNext != null) {
                    onNext.run();
                }
                return next < views.size() ? views.getQuick(next++) : null;
            }

            @Override
            public void beginOpen(BatchOpen open) {
                next = 0;
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                return failure;
            }
        };
    }

    /**
     * A table {@code fr} of rows a minute apart in daily partitions: partitions {@code k0} to {@code k4} of about a fifth
     * of the rows each, a partition of three rows and partitions of one row, DOUBLE {@code v}, LONG {@code l} and
     * DECIMAL {@code d} of whole and quarter values with NULLs.
     */
    protected static void createFollowingRowsTable(int rowCount) throws Exception {
        execute("""
                CREATE TABLE fr AS (
                    SELECT timestamp_sequence('2024-01-01', 60_000_000) ts,
                        CASE WHEN x % 1_000 = 0 THEN 'single' || x WHEN x % 1_400 = 1 THEN 'few' ELSE 'k' || (x % 5) END::SYMBOL p,
                        CASE WHEN x % 7 = 0 THEN NULL ELSE (x % 13 - 6)::DOUBLE END v,
                        CASE WHEN x % 11 = 0 THEN NULL ELSE x % 17 - 8 END l,
                        CASE WHEN x % 6 = 0 THEN NULL ELSE ((x % 400 - 200) / 4.0)::DECIMAL(18, 2) END d
                    FROM long_sequence(""" + rowCount + """
                )) TIMESTAMP(ts) PARTITION BY DAY""");
    }

    /**
     * Registers a wait with the current task-wait sink and returns the pending exception to throw. Arming the wait
     * adds its wake to {@code wakes}, and running that wake makes the wait ready.
     */
    protected static QueryPendingException deferredWait(ConcurrentLinkedQueue<Runnable> wakes) {
        return deferredWait(Objects.requireNonNull(TaskWait.current()), wakes);
    }

    /**
     * The plan EXPLAIN shows for {@code plan}, the plan of a query whose scans map the column files but for the columns
     * a scan that reads them explicitly reads after its filter, when the suite reads them as it does: every table scan
     * but the operations {@code mappedScans} reads the column files explicitly, which its last detail shows, or the one
     * before the columns it reads after its filter. The scans of a live view, of the rows of an UPDATE, those a join reads
     * directly, as the probe of a hash join and the table on the right of an ASOF, LT, HORIZON or WINDOW JOIN, and those
     * whose frames or table rows a consumer reads, map them in either mode.
     */
    protected static String explicitReads(String plan, int... mappedScans) {
        if (!isExplicitRead()) {
            return plan.replaceAll("\n +read after filter: [^\n]*", "");
        }
        final String[] lines = plan.split("\n", -1);
        // the operation table lies between the second border and the last one, which ends its last box
        int borders = 0;
        int tableEnd = -1;
        int opCol = 2;
        final IntList scans = new IntList();
        int rows = 0;
        for (int i = 0; i < lines.length && tableEnd < 0; i++) {
            if (!lines[i].isEmpty() && lines[i].chars().allMatch(c -> c == '-')) {
                if (++borders > 2 && (i + 1 == lines.length || !lines[i + 1].startsWith("|"))) {
                    tableEnd = i;
                }
            } else if (borders == 1) {
                final String[] header = lines[i].split("\\|");
                if (header.length > 2 && "Seg".equals(header[2].trim())) {
                    opCol = 3;
                }
            } else if (borders >= 2) {
                final String[] cells = lines[i].split("\\|");
                final int id = Integer.parseInt(cells[1].replace('*', ' ').trim());
                final String operation = cells[opCol].replaceAll("[│├└─]", " ").trim();
                if ((operation.equals("Table Scan") || operation.equals("Interval Scan")) && Arrays.stream(mappedScans).noneMatch(m -> m == id)) {
                    scans.add(id);
                }
                rows++;
            }
        }
        if (borders == 0) {
            // the plan of a statement without a query has no operations, so no scan
            return plan;
        }
        Assert.assertTrue(plan, tableEnd > 0);
        // the details of each operation, by id, each without the prefix of its line
        final int prefixWidth = 2 + String.valueOf(rows - 1).length() + 3;
        final ObjList<ObjList<String>> details = new ObjList<>();
        int rest = tableEnd + 1;
        if (rest + 1 < lines.length && lines[rest].isEmpty() && lines[rest + 1].startsWith("  ") && !lines[rest + 1].startsWith("  -")) {
            int id = -1;
            for (rest = rest + 1; rest < lines.length && !lines[rest].isEmpty(); rest++) {
                final String prefix = lines[rest].substring(0, prefixWidth);
                if (!prefix.isBlank()) {
                    id = Integer.parseInt(prefix.substring(0, prefixWidth - 3).trim());
                }
                ObjList<String> entry = details.getQuiet(id);
                if (entry == null) {
                    details.extendAndSet(id, entry = new ObjList<>());
                }
                entry.add(lines[rest].substring(prefixWidth));
            }
        }
        for (int i = 0, n = scans.size(); i < n; i++) {
            final int id = scans.getQuick(i);
            ObjList<String> entry = details.getQuiet(id);
            if (entry == null) {
                details.extendAndSet(id, entry = new ObjList<>());
            }
            // the columns read after the filter and the output columns follow the details
            int at = entry.size() > 0 && entry.getLast().startsWith("output: ") ? entry.size() - 1 : entry.size();
            if (at > 0 && entry.getQuick(at - 1).startsWith("read after filter: ")) {
                at--;
            }
            entry.insert(at, 1, configuration.getBatchReadMode().isDirectIo() ? "read: direct_io" : "read: io");
        }
        final StringBuilder sink = new StringBuilder();
        for (int i = 0; i <= tableEnd; i++) {
            sink.append(lines[i]).append('\n');
        }
        boolean hasDetails = false;
        for (int id = 0, n = details.size(); id < n; id++) {
            final ObjList<String> entry = details.getQuiet(id);
            if (entry == null) {
                continue;
            }
            if (!hasDetails) {
                sink.append('\n');
                hasDetails = true;
            }
            for (int j = 0, m = entry.size(); j < m; j++) {
                final String prefix = j == 0 ? id + " - " : "";
                sink.append(" ".repeat(prefixWidth - prefix.length())).append(prefix).append(entry.getQuick(j)).append('\n');
            }
        }
        for (int i = rest; i < lines.length; i++) {
            sink.append(lines[i]);
            if (i < lines.length - 1) {
                sink.append('\n');
            }
        }
        return sink.toString();
    }

    protected static BatchSource failingSource(RuntimeException releaseFailure, RuntimeException closeFailure) {
        return new BatchSource() {
            @Override
            public void close() {
                throw closeFailure;
            }

            @Override
            public BatchView next() {
                return null;
            }

            @Override
            public void beginOpen(BatchOpen open) {
            }

            @Override
            public @Nullable Throwable release(@Nullable Throwable failure) {
                throw releaseFailure;
            }
        };
    }

    protected static String bucketOf(String line) {
        final int tab = line.indexOf('\t');
        return tab < 0 ? line : line.substring(0, tab);
    }

    protected static String caseProjection() {
        final StringSink projection = new StringSink();
        for (String column : new String[]{
                "a_boolean", "a_byte", "a_short", "a_char", "a_int", "a_ipv4", "a_float", "a_long", "a_date",
                "a_double", "a_geobyte", "a_geoshort", "a_geoint", "a_geolong", "a_decimal8", "a_decimal16",
                "a_decimal32", "a_decimal64", "a_decimal128", "a_decimal256", "a_uuid", "a_long128", "a_long256",
                "a_string", "a_varchar", "a_binary", "a_array", "ts"
        }) {
            projection.put("CASE WHEN a_boolean THEN ").put(column).put(" END AS c_").put(column).put(", ");
        }
        return projection.put("a_symbol").toString();
    }

    /**
     * A query of each catalogue function over the objects of {@link #createCatalogueObjects()}.
     */
    protected static String[] catalogueFunctionQueries() {
        return new String[]{
                "SELECT * FROM wal_tables()",
                "SELECT view_name, base_table_name, view_status, invalidation_reason FROM materialized_views()",
                "SELECT view_name, view_sql FROM views()",
                "SELECT view_name, view_status FROM live_views()",
                "SELECT sequencerTxn, structureVersion, rowCount FROM wal_transactions('base')",
                "SELECT path, diskSize FROM glob('data/*.parquet')",
                "SELECT * FROM files('" + inputRoot + "')",
                "SELECT relname, relkind FROM pg_class()",
                "SHOW CREATE TABLE base",
                "SHOW CREATE VIEW v",
                "SHOW CREATE MATERIALIZED VIEW mv",
                "SHOW CREATE LIVE VIEW lv",
                "SHOW CREATE DATABASE",
                "SELECT table_name, table_type FROM information_schema.tables()",
                "SELECT table_name, column_name, data_type FROM information_schema.columns()",
                "SELECT attrelid, attname, atttypid FROM pg_attribute()",
                "SELECT * FROM pg_namespace()",
                "SELECT * FROM table_storage()",
                "SELECT query FROM query_activity()",
                "SHOW PARAMETERS",
                "SHOW TIME ZONE",
                "SELECT name, numRows FROM table_partitions('base')"
        };
    }

    /**
     * A WAL table with a materialized view, a view and a live view over it, a table without WAL, and files under the
     * input root.
     */
    protected static void createCatalogueObjects() throws Exception {
        inputRoot = temp.newFolder().getAbsolutePath();
        try (Path path = new Path()) {
            Assert.assertEquals(0, Files.mkdirs(path.of(inputRoot).concat("data").concat("nested").slash(), 493));
            for (String file : new String[]{"a.parquet", "b.parquet", "c.csv", "nested/d.parquet"}) {
                Assert.assertTrue(Files.touch(path.of(inputRoot).concat("data").concat(file).$()));
                Assert.assertTrue(Files.setLastModified(path.$(), 1_700_000_000_000L));
            }
        }
        execute("CREATE TABLE base (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE TABLE plain (a INT, b STRING)");
        execute("CREATE MATERIALIZED VIEW mv AS SELECT sym, last(price) price, ts FROM base SAMPLE BY 1h");
        execute("CREATE VIEW v AS SELECT sym, price FROM base WHERE price > 1");
        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM NOW AS SELECT ts, price, count(*) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS c FROM base");
        execute("INSERT INTO base VALUES ('a', 1.0, '2024-01-01T00:10'), ('b', 2.0, '2024-01-01T00:20')");
        execute("INSERT INTO base VALUES ('a', 3.0, '2024-01-02T01:10')");
        drainWalAndMatViewQueues();
    }

    /**
     * Creates table t with a column of each of {@link #PARQUET_CONVERSIONS}, holding value i in row i of each of two days,
     * converts the first day to Parquet and alters each column through its target types, which the native partition
     * of the second day takes eagerly. Returns the names of the columns.
     */
    protected static String createConvertedTable() throws Exception {
        final StringSink select = new StringSink();
        final StringSink names = new StringSink();
        for (String[] conversion : PARQUET_CONVERSIONS) {
            select.put("CASE (x - 1) % 12");
            for (int i = 3; i < conversion.length; i++) {
                select.put(" WHEN ").put(i - 3).put(" THEN ").put(conversion[i]);
            }
            select.put(" END::").put(conversion[1]).put(' ').put(conversion[0]).put(", ");
            names.put(names.length() > 0 ? ", " : "").put(conversion[0]);
        }
        execute("CREATE TABLE t AS (SELECT " + select + "timestamp_sequence('2024-01-01', 7_200_000_000) ts FROM long_sequence(24)) TIMESTAMP(ts) PARTITION BY DAY");
        execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'");
        for (String[] conversion : PARQUET_CONVERSIONS) {
            for (String target : conversion[2].split(">")) {
                execute("ALTER TABLE t ALTER COLUMN " + conversion[0] + " TYPE " + target);
            }
        }
        return names.toString();
    }

    /**
     * Tables of the OUTER CROSS join tests: {@code c}, {@code o} and {@code e} hold three rows, one and none to join
     * across {@code a} before its RIGHT or FULL join to {@code d}.
     */
    protected static void createOuterCrossTables() throws Exception {
        execute("CREATE TABLE a (k INT, x INT, s SYMBOL)");
        execute("CREATE TABLE c (y INT, v VARCHAR)");
        execute("CREATE TABLE o (y INT, v VARCHAR)");
        execute("CREATE TABLE e (y INT, v VARCHAR)");
        execute("CREATE TABLE d (k INT, w INT)");
        execute("INSERT INTO a VALUES (1, 1, 'p'), (2, 2, 'q'), (3, 3, NULL), (NULL, 4, 'p'), (2, 5, 'q')");
        execute("INSERT INTO c VALUES (10, 'ten'), (20, NULL), (NULL, 'n')");
        execute("INSERT INTO o VALUES (7, 'seven')");
        execute("INSERT INTO d VALUES (2, 1), (5, 2), (NULL, 3), (2, 4), (9, 5)");
    }

    protected static void createSymbolSources() throws Exception {
        // 'k' || x % 3_000 brings new values into every batch, v and str mix NULL and the empty string
        execute("""
                CREATE TABLE t AS (
                    SELECT timestamp_sequence('2024-01-01', 1_000_000) ts, rnd_int(-5, 5, 3) a, rnd_symbol('p', 'q', NULL) s,
                    rnd_varchar('x', 'y', 'zz', '', 'ü', NULL) v, rnd_str('m', 'n', '', NULL) str, 'k' || (x % 3_000) w
                    FROM long_sequence(5_000)
                ) TIMESTAMP(ts) PARTITION BY HOUR
                """);
        execute("CREATE TABLE ti AS (SELECT timestamp_sequence('2024-01-01', 1_000_000) ts, rnd_symbol('p', 'zz', 'x', NULL) s, x a FROM long_sequence(100)), INDEX(s) TIMESTAMP(ts) PARTITION BY HOUR");
    }

    protected static String distinctLines(CharSequence text) {
        final TreeSet<String> lines = new TreeSet<>(Arrays.asList(text.toString().split("\n")));
        lines.remove("");
        return String.join("\n", lines);
    }

    protected static void createLiveViewWithLead(int leadRows) throws Exception {
        createLiveViewWithLead(leadRows == 2
                ? "INSERT INTO base (ts, x, g) VALUES ('2026-05-12T00:00:04.000000Z', 4, 'cc'), ('2026-05-12T00:00:05.000000Z', 5, 'bb')"
                : "INSERT INTO base (ts, x, g) SELECT '2026-05-12T00:00:03'::TIMESTAMP + x * 100_000, (x + 3)::INT, 'k' || (x % 7) FROM long_sequence(" + leadRows + ")");
    }

    protected static void createLiveViewWithLead(String insertLead) throws Exception {
        execute("CREATE TABLE base (ts TIMESTAMP, x INT, g SYMBOL, pg SYMBOL) TIMESTAMP(ts) PARTITION BY DAY WAL");
        setCurrentMicros(0);
        execute("CREATE LIVE VIEW lv FLUSH EVERY 1s IN MEMORY 30m START FROM NOW AS "
                + "SELECT ts, x, g, count(*) OVER (PARTITION BY pg ORDER BY ts ROWS BETWEEN 1000000 PRECEDING AND CURRENT ROW) AS rn FROM base");
        try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
            execute("""
                    INSERT INTO base (ts, x, g) VALUES
                        ('2026-05-12T00:00:01.000000Z', 1, 'aa'),
                        ('2026-05-12T00:00:02.000000Z', 2, 'bb'),
                        ('2026-05-12T00:00:03.000000Z', 3, 'aa')
                    """);
            drainWalQueue();
            // the first refresh flushes at once
            drainLiveViewJob(job);
            execute(insertLead);
            drainWalQueue();
            // the clock has not moved, so the refresh keeps the rows in the tier
            drainLiveViewJob(job);
        }
    }

    protected static void drainLiveViewJob(LiveViewRefreshJob job) {
        for (int i = 0; i < 64 && job.run(); i++) {
        }
    }

    protected static boolean isPublishedSlotPinned(LiveViewInMemoryTier tier) {
        final int index = tier.getPublishedIdx();
        if (tier.tryAcquireWrite(index) == null) {
            return true;
        }
        tier.releaseWriteWithoutPublish(index);
        return false;
    }

    /**
     * The bytes of the files of column {@code column} of {@code table}, its aux and data files for a column of variable
     * size.
     */
    protected static long columnBytes(CairoEngine engine, String table, String column) {
        long bytes = 0;
        try (TableReader reader = engine.getReader(table)) {
            final int columnIndex = reader.getMetadata().getColumnIndex(column);
            for (int partition = 0, n = reader.getPartitionCount(); partition < n; partition++) {
                reader.openPartition(partition);
                final int index = TableReader.getPrimaryColumnIndex(reader.getColumnBase(partition), columnIndex);
                bytes += reader.getColumn(index).size();
                if (ColumnType.isVarSize(reader.getMetadata().getColumnType(columnIndex))) {
                    bytes += reader.getColumn(index + 1).size();
                }
            }
        }
        return bytes;
    }

    protected static long count(RecordCursorFactory factory, SqlExecutionContext context) throws Exception {
        long count = 0;
        try (RecordCursor cursor = factory.getCursor(context)) {
            while (cursor.hasNext()) {
                count++;
            }
        }
        return count;
    }

    protected static long count(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory()) {
            return count(factory, context);
        }
    }

    protected static void createAllTypes(int rowCount, String partitionBy) throws Exception {
        execute(allTypesTable(rowCount, partitionBy));
    }

    protected static void createAsofTables() throws Exception {
        execute("""
                CREATE TABLE l AS (
                    SELECT x id, rnd_symbol('a', 'b', 'c', NULL) k, rnd_symbol('a', 'b', NULL) k2, rnd_varchar('a', 'b', 'c', NULL) vk,
                        rnd_str('a', 'b', NULL) sk, ('2024-01-01'::timestamp + (x / 2) * 6_000_000)::timestamp ts
                    FROM long_sequence(2_000)
                ) TIMESTAMP(ts) PARTITION BY HOUR""");
        execute("""
                CREATE TABLE r AS (
                    SELECT x id, rnd_symbol('c', 'b', 'a', 'e', NULL) k, rnd_varchar('a', 'c', 'e', NULL) vk, rnd_str('a', 'b', 'c', NULL) sk,
                        rnd_double() v, rnd_varchar(1, 10, 1) s, ('2023-12-31T23:30:00'::timestamp + (x / 3) * 4_000_000)::timestamp ts
                    FROM long_sequence(6_000)
                ) TIMESTAMP(ts) PARTITION BY HOUR""");
    }

    /**
     * Tables with a bitmap index ({@code bt}, {@code bc}) and a posting index ({@code pt}, which includes {@code v},
     * {@code pc}) on {@code sym}: daily partitions, symbols whose keys do not follow their
     * values, nine rows in ten of symbol {@code Q}, and in {@code bc} and {@code pc} the indexed column added after
     * two partitions and part of a third. The first two partitions of {@code bt} and {@code pt} are Parquet, and the
     * first of {@code bc} and {@code pc}.
     */
    protected static void createIndexTables(CairoEngine engine, SqlExecutionContext context, int rowCount) throws SqlException {
        engine.execute("CREATE TABLE keys (k SYMBOL)", context);
        engine.execute("INSERT INTO keys VALUES ('C'), ('Z'), ('C'), (NULL), ('AA')", context);
        for (String table : INDEX_TABLES) {
            final String index = table.startsWith("b") ? "INDEX" : table.endsWith("t") ? "INDEX TYPE POSTING INCLUDE (v)" : "INDEX TYPE POSTING";
            final String step = Long.toString(480_000_000_000L / rowCount);
            if (table.endsWith("t")) {
                engine.execute("CREATE TABLE " + table + " (ts TIMESTAMP, sym SYMBOL " + index + ", v LONG) TIMESTAMP(ts) PARTITION BY DAY", context);
                engine.execute("INSERT INTO " + table + " VALUES ('2024-01-01T00:00:00', 'C', 0), ('2024-01-01T00:00:01', 'B', 1), "
                        + "('2024-01-01T00:00:02', 'AB', 2), ('2024-01-01T00:00:03', 'AA', 3)", context);
                engine.execute("INSERT INTO " + table + " SELECT timestamp_sequence('2024-01-01T01', " + step + ") ts, "
                        + "CASE WHEN x % 10 = 0 THEN rnd_symbol('AA', 'AB', 'B', 'C', 'D', NULL) ELSE 'Q' END sym, x v FROM long_sequence(" + rowCount + ")", context);
                engine.execute("ALTER TABLE " + table + " ADD COLUMN w INT", context);
                engine.execute("INSERT INTO " + table + " SELECT timestamp_sequence('2024-01-07', " + step + ") ts, "
                        + "CASE WHEN x % 10 = 0 THEN rnd_symbol('AA', 'B', 'E', NULL) ELSE 'Q' END sym, x v, x::INT w FROM long_sequence(" + rowCount / 2 + ")", context);
            } else {
                engine.execute("CREATE TABLE " + table + " (ts TIMESTAMP, v LONG, w INT) TIMESTAMP(ts) PARTITION BY DAY", context);
                engine.execute("INSERT INTO " + table + " SELECT timestamp_sequence('2024-01-01', " + step + ") ts, x v, x::INT w "
                        + "FROM long_sequence(" + rowCount / 2 + ")", context);
                engine.execute("ALTER TABLE " + table + " ADD COLUMN sym SYMBOL " + index, context);
                engine.execute("INSERT INTO " + table + " SELECT timestamp_sequence('2024-01-03T20', " + step + ") ts, x v, x::INT w, "
                        + "CASE WHEN x % 10 = 0 THEN rnd_symbol('C', 'B', 'AB', 'AA', 'D', NULL) ELSE 'Q' END sym FROM long_sequence(" + rowCount + ")", context);
            }
            engine.execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-0" + (table.endsWith("t") ? 3 : 2) + "'", context);
        }
    }

    /**
     * The failure that executing {@code sql} under {@code queryEngine} in {@code context} raises, or null for none.
     */
    protected static @Nullable String failureOf(SqlCompiler compiler, SqlExecutionContext context, String sql, QueryEngine queryEngine) throws SqlException {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(queryEngine);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory(); RecordCursor cursor = factory.getCursor(context)) {
            while (cursor.hasNext()) {
                cursor.getRecord();
            }
            return null;
        } catch (CairoException | ImplicitCastException e) {
            return e.getFlyweightMessage().toString();
        } finally {
            context.setQueryEngine(previousEngine);
        }
    }

    protected static String failureOf(RecordCursorFactory factory) throws SqlException {
        return failureOf(factory, false);
    }

    protected static String failureOf(RecordCursorFactory factory, boolean expectNoRows) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (cursor.hasNext()) {
                Assert.assertFalse("unexpected row before cursor failure", expectNoRows);
                cursor.getRecord();
            }
            return null;
        } catch (SqlException e) {
            return e.getPosition() + ": " + e.getFlyweightMessage();
        } catch (CairoException | ImplicitCastException e) {
            return e.getFlyweightMessage().toString();
        }
    }

    /**
     * Every key set of an index read, selecting few rows and most of them, each alone, with a residual filter, an
     * interval, both key orders over many partitions and over one, a backward read and a LIMIT from either end, and
     * reading only the columns a posting index includes. Bind variable 0 holds a value the tables lack.
     */
    protected static ObjList<String> indexQueries(String table) {
        final ObjList<String> queries = new ObjList<>();
        for (String keys : new String[]{"sym = 'AB'", "sym = $1", "sym IN ('AA', 'C', 'AA')", "sym != 'AB'", "sym NOT IN ('AB', NULL)",
                "sym IN (SELECT k FROM keys)", "sym LIKE 'A%'", "sym NOT LIKE 'A%'", "sym !~ '^A'", "sym = NULL", "sym = 'Q'", "sym IN ('Q', 'AA')"}) {
            final String scan = "SELECT * FROM " + table + " WHERE " + keys;
            queries.add(scan);
            queries.add(scan + " AND v % 3 = 0");
            queries.add(scan + " AND ts IN '2024-01-04'");
            queries.add(scan + " AND ts > '2024-01-02T12' AND ts < '2024-01-07T12'");
            queries.add(scan + " ORDER BY sym, ts");
            queries.add(scan + " ORDER BY sym DESC, ts");
            queries.add(scan + " AND ts IN '2024-01-04' ORDER BY sym, ts");
            queries.add(scan + " AND ts IN '2024-01-08' ORDER BY sym DESC, ts DESC");
            queries.add(scan + " ORDER BY ts DESC");
            queries.add(scan + " LIMIT 5");
            queries.add(scan + " LIMIT -5");
            queries.add("SELECT sym, v FROM " + table + " WHERE " + keys);
            queries.add("SELECT v, w FROM " + table + " WHERE " + keys + " AND v > 1_000");
        }
        queries.add("SELECT * FROM " + table + " WHERE ts IN '2024-01-04' ORDER BY sym, ts");
        queries.add("SELECT * FROM " + table + " WHERE ts IN '2024-01-01' ORDER BY sym DESC, ts DESC");
        return queries;
    }

    /**
     * Creates tables {@code m} and {@code s}, whose timestamps interleave over several hour partitions, with a value of
     * each column type a join carries, the keys {@code k}, three symbols and NULL, and {@code n}, 2,500 integers, and a
     * VARCHAR {@code late} that {@code s} adds after its first rows.
     */
    protected static void createTemporalPayloads(CairoEngine engine, SqlExecutionContext context) throws SqlException {
        final String columns = """
                rnd_varchar(1, 40, 5) v, rnd_str(1, 8, 5) st, rnd_double(5) d, rnd_long256(5) l256, rnd_uuid4(5) u,
                rnd_ipv4('10.0.0.0/8', 5) ip, rnd_geohash(30) g, rnd_char() c, rnd_decimal(18, 4, 5) dc, rnd_decimal(76, 6, 5) dw,
                rnd_double_array(1, 5) a, rnd_bin(1, 16, 5) bin, rnd_symbol('x', 'y', NULL) sy,""";
        engine.execute("CREATE TABLE m AS (SELECT x::INT id, rnd_symbol('a', 'b', 'c', NULL) k, (x % 2_500)::INT n, " + columns
                + " ('2024-01-01'::timestamp + (x / 2) * 3_000_000)::timestamp ts FROM long_sequence(3_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
        engine.execute("CREATE TABLE s AS (SELECT x::INT id, rnd_symbol('b', 'a', 'c', NULL) k, (x % 2_500)::INT n, " + columns
                + " ('2023-12-31T23:50'::timestamp + (x / 3) * 2_000_000)::timestamp ts FROM long_sequence(4_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
        engine.execute("ALTER TABLE s ADD COLUMN late VARCHAR", context);
        engine.execute("INSERT INTO s (id, k, n, v, late, ts) SELECT 4_000 + x::INT, rnd_symbol('a', 'b', NULL), (x % 2_500)::INT, rnd_varchar(1, 9, 3),"
                + " rnd_varchar(1, 9, 3), '2024-01-01T00:34:30'::timestamp + x * 1_000_000 FROM long_sequence(3_000)", context);
    }

    protected static void insertSpliceRows(String table, long[] timestamps, String[] keys) throws Exception {
        if (timestamps.length == 0) {
            return;
        }
        final StringSink sql = new StringSink();
        sql.put("INSERT INTO ").put(table).put(" VALUES ");
        for (int i = 0; i < timestamps.length; i++) {
            sql.put(i > 0 ? ", (" : "(").put(i + 1).put(", ");
            if (keys[i] == null) {
                sql.put("NULL");
            } else {
                sql.put('\'').put(keys[i]).put('\'');
            }
            sql.put(", ").put(timestamps[i]).put("::timestamp)");
        }
        execute(sql);
    }

    /**
     * Every key set of a LATEST ON through an index: one key, a bound key the tables lack, NULL, a key in most rows, a
     * list with a duplicate, a list with NULL, sub-queries and every key, each alone, with a residual filter, one no row
     * passes, intervals, and the columns a posting index includes. Bind variable 0 holds a value the tables lack.
     */
    protected static ObjList<String> latestIndexQueries(String table) {
        final ObjList<String> queries = new ObjList<>();
        final String latest = " LATEST ON ts PARTITION BY sym";
        for (String keys : new String[]{"sym = 'AB'", "sym = $1", "sym = NULL", "sym = 'Q'", "sym IN ('AA', 'C', 'AA')", "sym IN ('E', NULL, 'Z')",
                "sym IN (SELECT k FROM keys)", "sym IN (SELECT k FROM keys WHERE k != 'C')"}) {
            final String scan = "SELECT * FROM " + table + " WHERE " + keys;
            queries.add(scan + latest);
            queries.add(scan + " AND v % 7 = 0" + latest);
            queries.add(scan + " AND v > 1_000_000" + latest);
            queries.add(scan + " AND ts < '2024-01-04T12'" + latest);
            // before the rows of the partition where the key column was added, which read NULL below its column top
            queries.add(scan + " AND ts < '2024-01-03T19'" + latest);
            queries.add(scan + " AND ts < '2024-01-03T19' AND v % 7 = 0" + latest);
            queries.add(scan + " AND v > (SELECT count() FROM keys)" + latest);
            queries.add(scan + " AND ts IN '2024-01-02'" + latest);
            queries.add("SELECT sym, v FROM " + table + " WHERE " + keys + latest);
            queries.add("SELECT v, w FROM " + table + " WHERE " + keys + " AND w > 100" + latest);
        }
        queries.add("SELECT * FROM " + table + latest);
        queries.add("SELECT * FROM " + table + " WHERE ts < '2024-01-05'" + latest);
        queries.add("SELECT sym, w FROM " + table + " WHERE ts IN '2024-01-02'" + latest);
        final String keyed = "SELECT * FROM " + table + " WHERE sym IN ('AA', 'C', 'Q')" + latest;
        queries.add("SELECT count() c, max(v) m FROM (" + keyed + ")");
        queries.add("WITH l AS (" + keyed + ") SELECT l.sym, l.v, keys.k FROM l JOIN keys ON l.sym = keys.k ORDER BY l.sym");
        queries.add("(SELECT * FROM " + table + " WHERE sym = 'AA'" + latest + ") UNION ALL (SELECT * FROM " + table + " WHERE sym = 'Q'" + latest + ")");
        queries.add(keyed + " ORDER BY v DESC LIMIT 2");
        queries.add(keyed + " LIMIT -1");
        return queries;
    }

    protected static int occurrences(String text, String part) {
        int count = 0;
        for (int i = text.indexOf(part); i >= 0; i = text.indexOf(part, i + part.length())) {
            count++;
        }
        return count;
    }

    protected static String outcome(RecordCursorFactory factory) throws SqlException {
        return outcome(factory, sqlExecutionContext);
    }

    protected static String outcome(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        try {
            return print(factory, context);
        } catch (SqlException e) {
            return e.getPosition() + ": " + e.getFlyweightMessage();
        } catch (CairoException e) {
            return e.getFlyweightMessage().toString();
        }
    }

    protected static String print(RecordCursorFactory factory) throws SqlException {
        return print(factory, sqlExecutionContext);
    }

    protected static String print(RecordCursorFactory factory, SqlExecutionContext context) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(context)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink, true, false);
        }
        return sink.toString();
    }

    /**
     * The rows legacy returns for {@code sql} in a serial execution, without parallel filters and aggregates, while
     * {@code test_latched_counter()} fails at the rows whose first column is {@code earlyId} or {@code lateId},
     * followed by the message of the error that ends them.
     */
    protected static String printSorted(RecordCursorFactory factory, boolean printTypes) throws SqlException {
        final StringSink sink = new StringSink();
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            CursorPrinter.println(cursor, factory.getMetadata(), sink, true, printTypes);
        }
        return sortedRows(sink);
    }

    protected static StringSink putLong(StringSink sink, long value) {
        if (value == Numbers.LONG_NULL) {
            sink.put("null");
        } else {
            sink.put(value);
        }
        return sink;
    }

    /**
     * A random decimal of at most {@code precision} digits, at most 38, or, {@code isExtreme}, one next to the largest.
     */
    protected static BigDecimal randomDecimal(Rnd rnd, int precision, int scale, boolean isExtreme) {
        final BigInteger bound = BigInteger.TEN.pow(precision);
        final BigInteger unscaled = isExtreme ? bound.subtract(BigInteger.valueOf(1 + rnd.nextInt(3)))
                : BigInteger.valueOf(rnd.nextLong()).multiply(BigInteger.valueOf(rnd.nextLong())).remainder(bound);
        return new BigDecimal(unscaled, scale);
    }

    /**
     * The number of the rows of {@code factory} and sums over the hashes of their texts, the same whatever their order.
     */
    protected static String rowsDigest(RecordCursorFactory factory) throws SqlException {
        final StringSink row = new StringSink();
        long count = 0;
        long sum = 0;
        long squares = 0;
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (cursor.hasNext()) {
                row.clear();
                CursorPrinter.println(cursor.getRecord(), factory.getMetadata(), row, true);
                long hash = 0;
                for (int i = 0, n = row.length(); i < n; i++) {
                    hash = 1_000_003 * hash + row.charAt(i);
                }
                count++;
                sum += hash;
                squares += hash * hash;
            }
        }
        return count + " rows, " + sum + ", " + squares;
    }

    /**
     * Prints {@code x} and the aggregates of the numbers {@code first} to {@code last}, one of which is NULL in {@code sn}.
     */
    protected static void putNumbersOfFrame(StringSink sink, int x, int first, int last, int nullRow) {
        sink.put(x);
        if (first > last) {
            sink.put("\tnull\tnull\tnull\tnull\tnull\tnull\t0\t\n");
            return;
        }
        final long sum = (long) (first + last) * (last - first + 1) / 2;
        final boolean hasNull = first <= nullRow && nullRow <= last;
        sink.put('\t').put((double) sum);
        sink.put('\t').put((double) (hasNull ? sum - nullRow : sum));
        sink.put('\t').put((first + last) / 2.0);
        sink.put('\t').put((double) sum);
        sink.put('\t').put(first).put('\t').put(last).put('\t').put(last - first + 1);
        sink.put('\t').put(sum).put('\n');
    }

    /**
     * Reads column files on the driver in explicit-read mode, so the only waits of a test are those it stages.
     */
    protected static void readOnTheDriver() {
        setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_WORKER_COUNT, 0);
    }

    protected static long readSleepTimestamp(ResultBatch result, ResultBatch.Status status) {
        Assert.assertEquals(ResultBatch.Status.READY, status);
        Assert.assertEquals(1, result.remaining());
        return result.nextRow().getTimestamp(0);
    }

    /**
     * The bytes a window of {@code windowRows} of the {@code rows} rows of open partition {@code partition} of
     * {@code reader} takes when read explicitly: the bytes its column files take for those rows, each read from an
     * aligned offset into a buffer of whole 4 KiB blocks, see {@code ColumnWindow}.
     */
    protected static long readWindowBytes(TableReader reader, int partition, long rows, long windowRows) {
        return readWindowBytes(reader, partition, rows, windowRows, null);
    }

    /**
     * What a window of {@code windowRows} of the {@code rows} rows of a partition holds of the {@code columns}, every
     * column where it is null.
     */
    protected static long readWindowBytes(TableReader reader, int partition, long rows, long windowRows, @Nullable IntHashSet columns) {
        final int base = reader.getColumnBase(partition);
        final long alignment = configuration.getBatchReadMode().isDirectIo() ? Files.DIRECT_IO_ALIGNMENT : Long.BYTES;
        long bytes = 0;
        for (int i = 0, n = reader.getMetadata().getColumnCount(); i < n; i++) {
            if (columns != null && !columns.contains(i)) {
                continue;
            }
            final int index = TableReader.getPrimaryColumnIndex(base, i);
            final int buffers = ColumnType.isVarSize(reader.getMetadata().getColumnType(i)) ? 2 : 1;
            for (int j = 0; j < buffers; j++) {
                bytes += (reader.getColumn(index + j).size() * windowRows / rows + 3 * alignment + 4095) & -4096;
            }
        }
        return bytes;
    }

    /**
     * The message of the failure that reports the file the factory reads as changed since the factory compiled.
     */
    protected static String referenceOutOfDate(RecordCursorFactory factory) throws SqlException {
        try {
            print(factory);
        } catch (TableReferenceOutOfDateException e) {
            return e.getFlyweightMessage().toString();
        }
        throw new AssertionError("expected the factory to be out of date");
    }

    /**
     * Registers {@code name(L)}, which returns its argument. Legacy reads the argument itself; the batch engine passes
     * each value through {@code observer} on the driver that evaluates the row, as a filter of a parallel scan does.
     */
    protected static void registerRowObserver(CairoEngine engine, String name, LongUnaryOperator observer) throws SqlException {
        registerRowObserver(engine, name, true, observer);
    }

    /**
     * {@code supportsParallelism}: false makes the function one that does not support parallel execution, which keeps
     * the stage that evaluates it on one driver.
     */
    protected static void registerRowObserver(CairoEngine engine, String name, boolean supportsParallelism, LongUnaryOperator observer) throws SqlException {
        final ObjList<FunctionFactoryDescriptor> descriptors = new ObjList<>();
        descriptors.add(new FunctionFactoryDescriptor(new HostFunctionFactory() {
            @Override
            public boolean canReadAhead() {
                // else a filter stays with the consumer, see BatchPredicate#isByRow
                return true;
            }

            @Override
            public int getResultType(IntList argTypes) {
                return ColumnType.LONG;
            }

            @Override
            public String getSignature() {
                return name + "(L)";
            }

            @Override
            public boolean supportsParallelism() {
                return supportsParallelism;
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList positions, CairoConfiguration configuration, SqlExecutionContext context) {
                final Function arg = args.getQuick(0);
                final LongUnaryOperator reader = context.getQueryEngine() == QueryEngine.BATCH ? observer : LongUnaryOperator.identity();
                return new LongFunction() {
                    @Override
                    public void close() {
                        arg.close();
                    }

                    @Override
                    public long getLong(Record rec) {
                        return reader.applyAsLong(arg.getLong(rec));
                    }

                    @Override
                    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
                        arg.init(symbolTableSource, executionContext);
                    }

                    @Override
                    public boolean supportsParallelism() {
                        return supportsParallelism;
                    }
                };
            }
        }));
        engine.getFunctionFactoryCache().getFactories().put(name, descriptors);
    }

    /**
     * Asserts that the sorts and windows of one batch execution of {@code sql} copied rows to keep them,
     * when {@code isCopied}, and otherwise kept every row they hold in place, see {@link #retainedCopyBytes}.
     */
    protected static void assertRetainedCopy(SqlCompiler compiler, SqlExecutionContext context, String sql, boolean isCopied) throws Exception {
        final long copied = retainedCopyBytes(compiler, context, sql);
        if (isCopied) {
            Assert.assertTrue(sql, copied > 0);
        } else {
            Assert.assertEquals(sql, 0, copied);
        }
    }

    /**
     * Asserts that the sorts and windows of one batch execution of {@code sql} kept every row they hold in
     * place over mapped pages, and that over explicit reads, which leave no pages to keep them on, they copied a whole
     * number of rows whose variable-size values take {@code rowBytes} each, as the column files hold them, from
     * {@code minRows} to {@code maxRows} of them.
     */
    protected static void assertRetainedCopy(SqlCompiler compiler, SqlExecutionContext context, String sql, long rowBytes, long minRows,
                                             long maxRows) throws Exception {
        final long copied = retainedCopyBytes(compiler, context, sql);
        if (isExplicitRead()) {
            Assert.assertEquals(sql + ", copied " + copied, 0, copied % rowBytes);
            Assert.assertTrue(sql + ", copied " + copied, copied >= minRows * rowBytes && copied <= maxRows * rowBytes);
        } else {
            Assert.assertEquals(sql, 0, copied);
        }
    }

    /**
     * Registers on {@code db} the functions of the support tests, whose kernels are their own functions, and none of
     * which serves batches: {@code support_echo(v)}, which returns its argument, of any type, and fails at the LONG 1013; the functions of
     * the values no kernel family holds, {@code support_text_array(i)}, {@code support_regclass(i)}, {@code support_record(i)},
     * and {@code support_text_length(a)}, which reads a text[]; and
     * {@code support_rows(sql)}, a table function whose cursor reads the rows of a legacy factory of {@code sql}, which
     * waits and fails as {@code hooks} say.
     */
    protected static void registerSupportSourceFunctions(CairoEngine db, SupportSourceHooks hooks) throws SqlException {
        final ObjList<FunctionFactoryDescriptor> echoes = new ObjList<>();
        for (String type : new String[]{"T", "B", "E", "A", "I", "X", "F", "L", "M", "N", "D", "G", "Ξ", "Z", "J", "H", "S", "Ø", "U", "K", "D[]"}) {
            echoes.add(new FunctionFactoryDescriptor(new SupportSourceEchoFactory(type)));
        }
        db.getFunctionFactoryCache().getFactories().put("support_echo", echoes);
        for (FunctionFactory factory : new FunctionFactory[]{new SupportSourceTextArrayFactory(), new SupportSourceRegClassFactory(),
                new SupportSourceRecordFactory(), new SupportSourceTextLengthFactory(), new SupportSourceDynamicSymbolFactory()}) {
            final ObjList<FunctionFactoryDescriptor> descriptors = new ObjList<>();
            descriptors.add(new FunctionFactoryDescriptor(factory));
            db.getFunctionFactoryCache().getFactories().put(factory.getSignature().substring(0, factory.getSignature().indexOf('(')), descriptors);
        }
        final ObjList<FunctionFactoryDescriptor> rows = new ObjList<>();
        rows.add(new FunctionFactoryDescriptor(new SupportSourceRowsFactory(hooks)));
        db.getFunctionFactoryCache().getFactories().put("support_rows", rows);
    }

    /**
     * The bytes a column of a copy holds once it reserved {@code rows} rows of {@code valueBytes}-byte values: a copy
     * past its first page of 64 KiB grows by whole pages.
     */
    protected static long reservedCopyBytes(long rows, int valueBytes) {
        final long bytes = rows * valueBytes;
        Assert.assertTrue(bytes > 64 << 10);
        return (bytes + (64 << 10) - 1) & -(64L << 10);
    }

    /**
     * The bytes of variable-size values the sorts and windows of one batch execution of {@code sql}
     * copied into storage of their own to keep rows, the rows they hold in place copying none.
     */
    protected static long retainedCopyBytes(SqlCompiler compiler, SqlExecutionContext context, String sql) throws Exception {
        final AtomicLong copied = new AtomicLong();
        final BatchTestHooks hooks = context.getCairoEngine().getBatchTestHooks();
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        hooks.setRetainedCopyObserver(copied::addAndGet);
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(context)) {
            while (cursor.hasNext()) {
                Assert.assertNotNull(cursor.getRecord());
            }
        } finally {
            hooks.setRetainedCopyObserver(null);
            context.setQueryEngine(previousEngine);
        }
        return copied.get();
    }

    /**
     * The query memory limit under which {@code sql}, whose operator keeps the rows of a scan of {@code table} by their
     * scan row ids, runs over explicit reads, where {@code limit} holds it over mapped scans. Explicit reads keep no
     * frames to read a row by its row id: the operator keeps the windows that hold its rows, and a copy and a locator of
     * each, which the limit charges where mapped pages leave them in place, an accepted compromise until it reads them
     * by locator. That is the smallest limit the query runs under, measured, and an eighth more for the drivers that
     * share it; asserts that it exceeds {@code limit} by no more than five times the bytes of the table, as narrow rows,
     * whose copies and locators weigh most against their values, take up to about four and a half.
     */
    protected static long rowIdReadLimit(SqlCompiler compiler, SqlExecutionContext context, String sql, String table, long limit) throws Exception {
        if (!isExplicitRead()) {
            return limit;
        }
        final long floor = memoryFloorOf(compiler, context, sql, QueryEngine.BATCH);
        final long tableBytes = tableBytes(context.getCairoEngine(), table);
        Assert.assertTrue(sql + ": floor " + floor + ", table " + tableBytes, floor <= limit + 5 * tableBytes);
        return floor + floor / 8;
    }

    /**
     * The query memory limit under which one driver sorts {@code rows} rows of a mapped scan, which it keeps by their row
     * ids: the entries of the rows, of {@code words} words each, and beside them the state of the operators, which the plan
     * sizes and not the rows, less than 16 KiB for the few columns of these tests.
     */
    protected static long rowIdSortLimit(long rows, int words) {
        return rows * words * Long.BYTES + (16 << 10);
    }

    protected static void runOnFiber(CairoEngine engine, FiberRuntime runtime, TestUtils.LeakProneCode body) throws Exception {
        final AtomicReference<Throwable> error = new AtomicReference<>();
        final CountDownLatch finished = new CountDownLatch(1);
        final FiberTask task = new FiberTask() {
            @Override
            protected void onDone() {
                finished.countDown();
            }

            @Override
            protected void onError(Throwable th) {
                error.set(th);
                finished.countDown();
            }

            @Override
            protected boolean runStep() {
                SuspensionScope.enterTimerShards(engine.getTimerShards());
                try {
                    body.run();
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
                return true;
            }
        };
        Assert.assertSame(LaunchResult.LAUNCHED, runtime.launch(task));
        Assert.assertTrue(finished.await(60, TimeUnit.SECONDS));
        if (error.get() != null) {
            throw new AssertionError(error.get());
        }
    }

    protected static boolean openingTimeFramePartition() {
        return StackWalker.getInstance().walk(stack -> stack.anyMatch(
                frame -> frame.getClassName().equals(ConcurrentTimeFrameState.class.getName())
        ));
    }

    protected static void runParallel(TestWorkerPool pool, CairoConfiguration engineConfiguration, CustomisableRunnable runnable) throws Exception {
        assertMemoryLeak(() -> TestUtils.execute(
                pool,
                (engine, compiler, context) -> {
                    // the drivers of a few rows show what those of many do
                    engine.getBatchTestHooks().setSmallDataShared(true);
                    final long launches = pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED);
                    withQueryEngine(QueryEngine.BATCH, context, () -> runnable.run(engine, compiler, context));
                    // one worker runs the plans of one thread, which launch no task
                    Assert.assertTrue(pool.getWorkerCount() == 1 || pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED) > launches);
                },
                engineConfiguration,
                LOG
        ));
    }

    /**
     * The rows of the tables sp and sn, 10 minutes apart, that the {@link #sampleByFromQueries} read.
     */
    protected static void insertSampleByFromRows(SqlExecutionContext context) throws SqlException {
        for (String table : new String[]{"sp", "sn"}) {
            context.getCairoEngine().execute("INSERT INTO " + table + " SELECT timestamp_sequence('2024-03-30T18:05:00', 600_000_000) ts, "
                    + "CASE WHEN x % 5 = 0 THEN NULL WHEN x % 3 = 0 THEN 'x' ELSE 'y' END, x::INT FROM long_sequence(400) WHERE x % 90 < 70", context);
        }
    }

    /**
     * The clauses after the columns of SAMPLE BY queries over {@code table} whose FROM has an offset, so that rows lie
     * before the first bucket or in none before it: each fill, unit and zone, with and without an end.
     */
    protected static List<String> sampleByFromQueries(String table) {
        final List<String> queries = new ArrayList<>();
        for (String align : new String[]{
                "WITH OFFSET '00:30'",
                "WITH OFFSET '-00:30'",
                "TIME ZONE 'Europe/Berlin' WITH OFFSET '00:30'",
                "TIME ZONE 'America/New_York' WITH OFFSET '05:00'",
                "TIME ZONE '+03:00' WITH OFFSET '01:15'"
        }) {
            for (String stride : new String[]{"2h", "1d", "1w", "1M"}) {
                for (String fill : new String[]{"", "FILL(NONE)", "FILL(NULL)", "FILL(PREV)", "FILL(LINEAR)", "FILL(7)"}) {
                    for (String to : new String[]{"", " TO '2024-04-03'"}) {
                        queries.add(" FROM (SELECT * FROM " + table + ") SAMPLE BY " + stride + " FROM '2024-03-30T22:00:00'" + to + " " + fill + " ALIGN TO CALENDAR " + align);
                    }
                }
            }
        }
        return queries;
    }

    protected static String[] sharedAggregateMasters() {
        return new String[]{
                "SELECT category, region, sum(amount) total FROM orders WHERE %s GROUP BY category, region",
                "SELECT sum(amount) total FROM orders WHERE %s",
                "SELECT (amount %% 3)::INT k, sum(amount) total FROM orders WHERE %s GROUP BY k UNION ALL SELECT 7, 1e9 FROM rates WHERE rate = 0.1",
                "SELECT ts, sum(amount) total FROM orders WHERE %s GROUP BY ts"
        };
    }

    /**
     * Runs {@code runnable} with a context whose queries no worker helps.
     */
    protected static void runOnOneThread(CustomisableRunnable runnable) throws Exception {
        runParallel(1, (engine, compiler, context) -> {
            try (SqlExecutionContextImpl alone = aggregateParContext(engine, context, 0)) {
                runnable.run(engine, compiler, alone);
            }
        });
    }

    protected static void runParallel(int workerCount, CustomisableRunnable runnable) throws Exception {
        runParallel(new TestWorkerPool("batch-parallel", workerCount, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST), runnable);
    }

    protected static void runParallel(TestWorkerPool pool, CustomisableRunnable runnable) throws Exception {
        runParallel(pool, configuration, runnable);
    }

    /**
     * A table {@code t} of {@code rows} rows of a random LONG {@code r}, an INT {@code k} of 100 values and a
     * timestamp, in hourly partitions.
     */
    protected static String sortMemoryTable(int rows) {
        return "CREATE TABLE t AS (SELECT x id, rnd_long() r, (x % 100)::INT k, timestamp_sequence('2024-01-01', 1_000_000) ts "
                + "FROM long_sequence(" + rows + ")) TIMESTAMP(ts) PARTITION BY HOUR";
    }

    /**
     * Sorts the rows of each bucket of a printed result whose first column is the bucket, keeping the buckets in order.
     */
    protected static String sortedBuckets(CharSequence text) {
        final String[] lines = text.toString().split("\n", -1);
        int lo = 1;
        for (int i = 2; i < lines.length; i++) {
            if (i == lines.length - 1 || !Chars.equals(bucketOf(lines[i]), bucketOf(lines[lo]))) {
                Arrays.sort(lines, lo, i);
                lo = i;
            }
        }
        return String.join("\n", lines);
    }

    protected static String sortedRows(CharSequence text) {
        final String[] lines = text.toString().split("\n", -1);
        Arrays.sort(lines, 1, lines.length - 1);
        return String.join("\n", lines);
    }

    /**
     * Sorts each run of rows with one value in column {@code column}, after the header line of a printed result.
     */
    protected static String sortedRuns(CharSequence text, int column) {
        final String[] lines = text.toString().split("\n", -1);
        int runLo = 1;
        for (int i = 2; i <= lines.length - 1; i++) {
            if (i == lines.length - 1 || !lines[i].split("\t", -1)[column].equals(lines[runLo].split("\t", -1)[column])) {
                Arrays.sort(lines, runLo, i);
                runLo = i;
            }
        }
        return String.join("\n", lines);
    }

    /**
     * Sorts the last rows of a printed result that ends with a line break whose column {@code column} is NULL.
     */
    protected static String sortedUnmatchedRows(CharSequence text, int column) {
        final String[] lines = text.toString().split("\n", -1);
        int lo = lines.length - 1;
        while (lo > 1 && "null".equals(lines[lo - 1].split("\t", -1)[column])) {
            lo--;
        }
        Arrays.sort(lines, lo, lines.length - 1);
        return String.join("\n", lines);
    }

    /**
     * The result of {@code m SPLICE JOIN s ON (k)} as the design states the join: rows of both inputs in timestamp
     * order, the master row first at one timestamp unless the two rows share the key, each with the newest emitted row
     * of the other input with its key. A row prints as its position in its input, from 1.
     */
    protected static String spliceJoinModel(long[] masterTimestamps, String[] masterKeys, long[] slaveTimestamps, String[] slaveKeys) {
        final StringSink sink = new StringSink();
        sink.put("mv\tsv\n");
        final HashMap<String, Integer> masterLatest = new HashMap<>();
        final HashMap<String, Integer> slaveLatest = new HashMap<>();
        final ObjList<String> pendingKeys = new ObjList<>();
        final IntList pendingMasterIds = new IntList();
        int master = 0;
        int slave = 0;
        while (master < masterTimestamps.length || slave < slaveTimestamps.length) {
            final int order = slave == slaveTimestamps.length ? -1 : master == masterTimestamps.length ? 1
                                                                     : Long.compare(masterTimestamps[master], slaveTimestamps[slave]);
            if (order < 0) {
                final Integer partner = slaveLatest.get(masterKeys[master]);
                masterLatest.put(masterKeys[master], ++master);
                sink.put(master).put('\t').put(partner != null ? partner.toString() : "null").put('\n');
                continue;
            }
            if (order > 0) {
                final Integer partner = masterLatest.get(slaveKeys[slave]);
                slaveLatest.put(slaveKeys[slave], ++slave);
                sink.put(partner != null ? partner.toString() : "null").put('\t').put(slave).put('\n');
                continue;
            }
            final long groupTs = masterTimestamps[master];
            pendingKeys.clear();
            pendingMasterIds.clear();
            while (master < masterTimestamps.length && masterTimestamps[master] == groupTs
                    && slave < slaveTimestamps.length && slaveTimestamps[slave] == groupTs) {
                final String sKey = slaveKeys[slave];
                int matchedPending = -1;
                for (int p = 0, pn = pendingMasterIds.size(); p < pn; p++) {
                    if (pendingMasterIds.getQuick(p) > 0 && Objects.equals(pendingKeys.getQuick(p), sKey)) {
                        matchedPending = p;
                        break;
                    }
                }
                if (matchedPending >= 0) {
                    final int mId = pendingMasterIds.getQuick(matchedPending);
                    pendingMasterIds.setQuick(matchedPending, 0);
                    slaveLatest.put(sKey, ++slave);
                    sink.put(mId).put('\t').put(slave).put('\n');
                    continue;
                }
                final String mKey = masterKeys[master];
                final int mId = ++master;
                masterLatest.put(mKey, mId);
                if (Objects.equals(mKey, sKey)) {
                    slaveLatest.put(sKey, ++slave);
                    sink.put(mId).put('\t').put(slave).put('\n');
                } else {
                    pendingKeys.add(mKey);
                    pendingMasterIds.add(mId);
                }
            }
            while (slave < slaveTimestamps.length && slaveTimestamps[slave] == groupTs) {
                final String sKey = slaveKeys[slave];
                int matchedPending = -1;
                for (int p = 0, pn = pendingMasterIds.size(); p < pn; p++) {
                    if (pendingMasterIds.getQuick(p) > 0 && Objects.equals(pendingKeys.getQuick(p), sKey)) {
                        matchedPending = p;
                        break;
                    }
                }
                final Integer partner;
                if (matchedPending >= 0) {
                    partner = pendingMasterIds.getQuick(matchedPending);
                    pendingMasterIds.setQuick(matchedPending, 0);
                } else {
                    partner = masterLatest.get(sKey);
                }
                slaveLatest.put(sKey, ++slave);
                sink.put(partner != null ? partner.toString() : "null").put('\t').put(slave).put('\n');
            }
            for (int p = 0, pn = pendingMasterIds.size(); p < pn; p++) {
                final int mId = pendingMasterIds.getQuick(p);
                if (mId > 0) {
                    final Integer partner = slaveLatest.get(pendingKeys.getQuick(p));
                    sink.put(mId).put('\t').put(partner != null ? partner.toString() : "null").put('\n');
                }
            }
            while (master < masterTimestamps.length && masterTimestamps[master] == groupTs) {
                final Integer partner = slaveLatest.get(masterKeys[master]);
                masterLatest.put(masterKeys[master], ++master);
                sink.put(master).put('\t').put(partner != null ? partner.toString() : "null").put('\n');
            }
        }
        return sink.toString();
    }

    /**
     * The bytes of the column files of the partitions of {@code table}.
     */
    protected static long tableBytes(CairoEngine engine, String table) {
        long bytes = 0;
        try (TableReader reader = engine.getReader(table)) {
            for (int i = 0, n = reader.getMetadata().getColumnCount(); i < n; i++) {
                bytes += columnBytes(engine, table, reader.getMetadata().getColumnName(i));
            }
        }
        return bytes;
    }

    protected static void supportArrayTypes(RecordMetadata metadata, StringSink sink) {
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            sink.put(metadata.getColumnType(i)).put(i < n - 1 ? '\t' : '\n');
        }
    }

    protected static void unregisterSupportSourceFunctions(CairoEngine db) {
        db.getFunctionFactoryCache().getFactories().remove("support_echo");
        db.getFunctionFactoryCache().getFactories().remove("support_text_array");
        db.getFunctionFactoryCache().getFactories().remove("support_regclass");
        db.getFunctionFactoryCache().getFactories().remove("support_record");
        db.getFunctionFactoryCache().getFactories().remove("support_text_length");
        db.getFunctionFactoryCache().getFactories().remove("support_dynamic_symbol");
        db.getFunctionFactoryCache().getFactories().remove("support_rows");
    }

    /**
     * The rows of {@code SELECT a.v, b.v FROM w a <kind> u b ON a.v < b.v AND a.v % skipped <> 0}, where w and u hold
     * the values 1 to {@code n}, in legacy's order: an INNER, LEFT or FULL join pairs each value of w but the multiples
     * of {@code skipped} with every greater value of u, a RIGHT join each value of u with every smaller such value of
     * w; the multiples, the greatest value of w and the least value of u have no partner.
     */
    protected static String waitPredicateLessThanPairs(String kind, int n, int skipped) {
        final StringSink rows = new StringSink();
        rows.put("v\tv1\n");
        if (kind.equals("RIGHT JOIN")) {
            rows.put("null\t1\n");
            for (int b = 2; b <= n; b++) {
                for (int a = 1; a < b; a++) {
                    if (a % skipped != 0) {
                        rows.put(a).put('\t').put(b).put('\n');
                    }
                }
            }
            return rows.toString();
        }
        for (int a = 1; a <= n; a++) {
            if (a % skipped != 0 && a < n) {
                for (int b = a + 1; b <= n; b++) {
                    rows.put(a).put('\t').put(b).put('\n');
                }
            } else if (!kind.equals("JOIN")) {
                rows.put(a).put("\tnull\n");
            }
        }
        if (kind.equals("FULL JOIN")) {
            rows.put("null\t1\n");
        }
        return rows.toString();
    }

    /**
     * {@code value} of the row unless its {@code v} is {@code row}, where it waits for the WAL first, counting its
     * computations through {@code test_latched_counter()}. Legacy reads a UUID through two getters, which compute the
     * expression twice, while the batch engine computes it once, so a UUID counts nothing.
     */
    protected static String waitingValue(String value, int row) {
        final String counted = "u".equals(value) ? "" : "test_latched_counter() AND ";
        return "CASE WHEN " + counted + "(v <> " + row + " OR wait_wal_table('waiting')) THEN " + value + " END";
    }

    /**
     * The rows of {@link #allTypesTable(int, String)} without partitions, written to {@code all.parquet} under the
     * input root in row groups of {@code rowGroupSize} rows, or of the default size for 0.
     */
    protected static void writeAllTypesParquet(int rowCount, int rowGroupSize) throws Exception {
        execute(allTypesTable(rowCount, "NONE"));
        writeParquet(engine, "all_types", "all.parquet", rowGroupSize);
    }

    /**
     * Writes the rows of a table without partitions to a Parquet file under the input root, in row groups of
     * {@code rowGroupSize} rows of LZ4 compressed V2 pages of {@code dataPageSize} bytes.
     */
    protected static void writeCompressedParquet(CairoEngine engine, String table, String file, int rowGroupSize, int dataPageSize) throws Exception {
        if (inputRoot == null) {
            inputRoot = temp.newFolder().getAbsolutePath();
        }
        try (Path path = new Path(); PartitionDescriptor descriptor = new PartitionDescriptor(); TableReader reader = engine.getReader(table)) {
            PartitionEncoder.populateFromTableReader(reader, descriptor, 0);
            PartitionEncoder.encodeWithOptions(descriptor, path.of(inputRoot).concat(file), ParquetCompression.WRITER_COMPRESSION_LZ4_RAW,
                    true, false, rowGroupSize, dataPageSize, ParquetVersion.PARQUET_VERSION_V2, 0.0);
        }
    }

    /**
     * Writes the rows of a table without partitions to a Parquet file under the input root, in row groups of
     * {@code rowGroupSize} rows, or of the default size for 0.
     */
    protected static void writeParquet(CairoEngine engine, String table, String file, int rowGroupSize) throws Exception {
        if (inputRoot == null) {
            inputRoot = temp.newFolder().getAbsolutePath();
        }
        try (Path path = new Path(); PartitionDescriptor descriptor = new PartitionDescriptor(); TableReader reader = engine.getReader(table)) {
            PartitionEncoder.populateFromTableReader(reader, descriptor, 0);
            PartitionEncoder.encodeWithOptions(descriptor, path.of(inputRoot).concat(file), ParquetCompression.COMPRESSION_UNCOMPRESSED,
                    true, false, rowGroupSize, 0, ParquetVersion.PARQUET_VERSION_V1, 0.0);
        }
    }

    /**
     * Asserts that the batch compile of {@code sql} fails on the contract of a batch function, with {@code message}:
     * the guard of a contract no factory of the registry breaks.
     */
    protected void assertExpressionRouteContractBroken(String sql, String message) {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            final SqlException e = Assert.assertThrows(SqlException.class, () -> select(sql).close());
            Assert.assertEquals(sql, sql.indexOf("route_unknown"), e.getPosition());
            TestUtils.assertEquals(sql, message, e.getFlyweightMessage());
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    /**
     * Asserts that the batch result of {@code sql} equals legacy's, and that its slave filter, a
     * {@code test_latched_counter()}, evaluates at most {@code most} times with and without a task-wait sink. Under the
     * sink, a scan that reads explicitly may park its driver until the reads of a window complete, and the cursor then
     * resumes once the wait fires.
     */
    /**
     * Counts the rows of {@code factory} under the task-wait sink that sets {@code registered}: a cursor that parks on
     * the reads of a scan that reads explicitly resumes once the wait it registered fires. Over mapped scans no read
     * parks.
     */
    protected long countResumingWaits(RecordCursorFactory factory, AtomicReference<TaskWait> registered) throws Exception {
        long count = 0;
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (true) {
                try {
                    if (!cursor.hasNext()) {
                        return count;
                    }
                    count++;
                } catch (QueryPendingException e) {
                    Assert.assertTrue(isExplicitRead());
                    final TaskWait wait = registered.getAndSet(null);
                    Assert.assertNotNull(wait);
                    final CountDownLatch fired = new CountDownLatch(1);
                    wait.arm(fired::countDown);
                    Assert.assertTrue(fired.await(60, TimeUnit.SECONDS));
                }
            }
        }
    }

    /**
     * The rows of {@code factory} under a query memory limit of {@code limit}, or the message of the failure it raises.
     */
    protected String mergeFixOutcome(RecordCursorFactory factory, long limit) throws Exception {
        setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, limit);
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final StringSink sink = new StringSink();
            CursorPrinter.println(cursor, factory.getMetadata(), sink, true, false);
            return "rows " + sink;
        } catch (CairoException | ImplicitCastException e) {
            return e.getFlyweightMessage().toString();
        } finally {
            setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 0);
        }
    }

    /**
     * The rows of {@code sql}, or the message of the failure it raises.
     */
    protected String aggregateOrderedOutcome(String sql) throws Exception {
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final StringSink sink = new StringSink();
            CursorPrinter.println(cursor, factory.getMetadata(), sink, true, false);
            return "rows " + sink;
        } catch (CairoException | ImplicitCastException e) {
            return e.getFlyweightMessage().toString();
        }
    }

    /**
     * The calls of the aggregations of {@code sql} that a batch build evaluates through legacy's functions, see
     * {@link BatchTestHooks.CompileObserver#onLegacyAggregate}.
     */
    protected AtomicInteger countLegacyAggregateCalls() {
        return countLegacyAggregateCalls(engine.getBatchTestHooks());
    }

    protected int aggregateKernelLegacyCalls(String sql) throws Exception {
        final AtomicInteger calls = countLegacyAggregateCalls();
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            CursorPrinter.println(cursor, factory.getMetadata(), new StringSink(), true, false);
        } catch (CairoException | ImplicitCastException ignore) {
            // the calls of an aggregation that fails count as well
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
            engine.getBatchTestHooks().setCompileObserver(null);
        }
        return calls.get();
    }

    /**
     * The failure of {@code sql} on the context's engine, with its position.
     */
    protected String aggregateSeqFailure(String sql) throws Exception {
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            CursorPrinter.println(cursor, factory.getMetadata(), new StringSink(), true, false);
        } catch (SqlException e) {
            return "[" + e.getPosition() + "] " + e.getFlyweightMessage();
        } catch (CairoException e) {
            return "[" + e.getPosition() + "] " + e.getFlyweightMessage();
        } catch (ImplicitCastException e) {
            return "[" + e.getPosition() + "] " + e.getFlyweightMessage();
        }
        throw new AssertionError("expected a failure: " + sql);
    }

    protected RecordCursorFactory aggregateSeqBatchFactory(String sql) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            return select(sql);
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    /**
     * The bytes the histograms of {@code sql} hold as its execution returns its first row, for each of two executions of
     * one factory.
     */
    protected long aggregateHdrHeldBytes(String sql) throws Exception {
        long held = -1;
        try (RecordCursorFactory factory = select(sql)) {
            final long before = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION);
            for (int execution = 0; execution < 2; execution++) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    final long bytes = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_GROUP_BY_FUNCTION) - before;
                    if (held < 0) {
                        held = bytes;
                    }
                    // but for what the first execution left
                    Assert.assertTrue(sql + ": " + held + ", " + bytes, Math.abs(held - bytes) <= MAX_IDLE_GROUP_BYTES);
                }
                assertIdleGroupMemory(sql, before);
            }
        }
        return held;
    }

    /**
     * The DOUBLE columns after the first of the rows of {@code sql} on {@code queryEngine}.
     */
    protected double[][] aggregateHdrValues(String sql, QueryEngine queryEngine) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(queryEngine);
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final ObjList<double[]> rows = new ObjList<>();
            final int columnCount = factory.getMetadata().getColumnCount();
            while (cursor.hasNext()) {
                final double[] row = new double[columnCount - 1];
                for (int i = 1; i < columnCount; i++) {
                    row[i - 1] = cursor.getRecord().getDouble(i);
                }
                rows.add(row);
            }
            final double[][] values = new double[rows.size()][];
            for (int i = 0; i < values.length; i++) {
                values[i] = rows.getQuick(i);
            }
            return values;
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    /**
     * The rows of {@code sql} on the context's engine, or its error with the error's position.
     */
    protected String aggregateWideOutcome(String sql) throws Exception {
        final StringSink rows = new StringSink();
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            CursorPrinter.println(cursor, factory.getMetadata(), rows, true, false);
        } catch (CairoException e) {
            return "[" + e.getPosition() + "] " + e.getFlyweightMessage();
        } catch (ImplicitCastException e) {
            return "[" + e.getPosition() + "] " + e.getFlyweightMessage();
        }
        return rows.toString();
    }

    protected void assertTimestampArgumentRows(String sql, @Nullable String failure, long... expected) throws Exception {
        try (RecordCursorFactory factory = select(sql)) {
            final int value = factory.getMetadata().getColumnCount() - 1;
            Assert.assertTrue(sql, ColumnType.isTimestampNano(factory.getMetadata().getColumnType(value)));
            for (int open = 0; open < 2; open++) {
                final LongList actual = new LongList();
                String error = null;
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        actual.add(cursor.getRecord().getTimestamp(value));
                    }
                } catch (ImplicitCastException e) {
                    error = e.getFlyweightMessage().toString();
                }
                if (failure == null) {
                    Assert.assertNull(sql, error);
                } else {
                    Assert.assertNotNull(sql, error);
                    TestUtils.assertContains(error, failure);
                }
                Assert.assertEquals(sql + " " + actual, expected.length, actual.size());
                for (int i = 0; i < expected.length; i++) {
                    Assert.assertEquals(sql, expected[i], actual.getQuick(i));
                }
            }
        }
    }

    protected void setTimestampTextParameter(boolean varchar, @Nullable String text) throws SqlException {
        if (varchar) {
            bindVariableService.setVarchar(0, text == null ? null : new Utf8String(text));
        } else {
            bindVariableService.setStr(0, text);
        }
    }

    protected void assertTimestampParameterOpens(String sql, boolean varchar, boolean demanded, int expectedRows) throws Exception {
        bindVariableService.clear();
        if (varchar) {
            bindVariableService.setVarchar(0, new Utf8String("initial"));
        } else {
            bindVariableService.setStr(0, "initial");
        }
        try (RecordCursorFactory factory = select(sql)) {
            final int value = factory.getMetadata().getColumnCount() - 1;
            Assert.assertTrue(sql, ColumnType.isTimestampNano(factory.getMetadata().getColumnType(value)));
            for (int tick : new int[]{7, 0, 9}) {
                final String text = tick == 0 ? "invalid_bound_timestamp" : "1970-01-01T00:00:00.00000000" + tick + "Z";
                if (varchar) {
                    bindVariableService.setVarchar(0, new Utf8String(text));
                } else {
                    bindVariableService.setStr(0, text);
                }
                // Both LEGACY and BATCH parse a runtime timestamp constant when the cursor opens.
                if (tick == 0) {
                    final ImplicitCastException failure = Assert.assertThrows(ImplicitCastException.class, () -> printFactoryRows(factory, sqlExecutionContext));
                    TestUtils.assertContains(failure.getFlyweightMessage(), text);
                } else {
                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        for (int row = 0; row < expectedRows; row++) {
                            Assert.assertTrue(sql, cursor.hasNext());
                            Assert.assertEquals(sql, demanded ? tick : Numbers.LONG_NULL, cursor.getRecord().getTimestamp(value));
                        }
                        Assert.assertFalse(sql, cursor.hasNext());
                    }
                }
            }
        }
    }

    /**
     * Compares the frame aggregates over the columns of {@link #createWindowKernelTable} and over values that hold the
     * special values of their types in {@code window} with frame {@code frame} with legacy, and checks that the batch
     * runs every call on kernels and streams the window where legacy does.
     */
    /**
     * Compares sum(), avg(), min() and max() over each DECIMAL column of {@link #createWindowFollowupDecimalTable}, and
     * avg(x, scale) into a wider and into the same width, in {@code window} with frame {@code frame} with legacy, and
     * checks that the batch runs every call on kernels and streams the window where legacy does.
     */
    /**
     * Compares the batch rows of {@code sql}, a SUBSAMPLE or a keep flag's window call, with legacy's in sequence, and
     * checks that the batch runs every window call on kernels.
     */
    /**
     * Asserts that WINDOW JOINs whose rows match by {@code condition} return what the legacy engine does, and that their
     * plans show {@code matching}: windows of the rows of a table, with those that prevail in them, too, and of the rows
     * that a filter over both sides leaves.
     */
    /**
     * Checks the windows of {@link #testWindowJoinIndexesKeysAcrossOverlappingWindows} and that the join reads the rows of
     * each key once, and not every row of every window.
     */
    protected void assertWindowKeysIndexed(String sql) throws Exception {
        final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
        final int[] checks = {0};
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql)) {
            ((SqlExecutionContextImpl) sqlExecutionContext).with(new AtomicBooleanCircuitBreaker(engine) {
                @Override
                public void statefulThrowExceptionIfTrippedNoThrottle() {
                    checks[0]++;
                    super.statefulThrowExceptionIfTrippedNoThrottle();
                }
            });
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                for (int i = 1; i <= 256; i++) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(i, cursor.getRecord().getLong(0));
                    Assert.assertEquals(i + 8192, cursor.getRecord().getLong(1));
                    Assert.assertEquals(65, cursor.getRecord().getLong(2));
                }
                Assert.assertFalse(cursor.hasNext());
            }
            Assert.assertTrue("candidate checks: " + checks[0], checks[0] < 100_000);
        } finally {
            ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    protected long windowFrameHeldBytes(String sql) throws Exception {
        return windowFrameHeldBytes(sql, 1);
    }

    /**
     * The bytes that the query holds after its first {@code rows} rows.
     */
    protected long windowFrameHeldBytes(String sql, int rows) throws Exception {
        try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0).with(AllowAllSecurityContext.INSTANCE)) {
            context.setQueryEngine(QueryEngine.BATCH);
            try (RecordCursorFactory factory = engine.select(sql, context); RecordCursor cursor = factory.getCursor(context)) {
                for (int row = 0; row < rows; row++) {
                    Assert.assertTrue(sql, cursor.hasNext());
                }
                return context.getMemoryTracker().getUsed();
            }
        }
    }

    /**
     * Compares the value families over each column of {@code types} in {@code window} with frame {@code frame} with
     * legacy, and checks that the batch runs every call on kernels.
     */
    /**
     * Asserts the rows of {@code template} on the batch engine, which computes each value that stands in braces once per
     * input row, in the order of the rows and, within a row, of the text. Legacy computes the reference over a copy of the
     * table with these values as columns, those of txid_current() from the number x of the row. {@code statistics}: see
     * {@link #assertWindowStatisticsMatchLegacy}.
     */
    /**
     * Compares the batch rows of {@code sql} with legacy's in sequence, checks that the batch runs every window call on
     * kernels and that it streams the windows legacy streams, see {@link #windowKernelCachedWindows}.
     */
    protected void assertWindowAllocatesNothingPerBatch(String prefix, String[] shapes, Consumer<Record> readFirstColumn) throws Exception {
        assertMemoryLeak(() -> {
            final String small = prefix + "_small";
            final String large = prefix + "_large";
            for (String table : new String[]{small, large}) {
                execute("CREATE TABLE " + table + " AS (SELECT x id, (x % 7)::INT k, (x % 5)::INT g, rnd_long() v, rnd_double() d, "
                        + "timestamp_sequence(0, 1_000_000) ts FROM long_sequence(" + (table.equals(small) ? 10_000 : 80_000) + ")) "
                        + "TIMESTAMP(ts) PARTITION BY YEAR");
            }
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (TestUtils.ThreadMetricsScope<com.sun.management.ThreadMXBean> scope = TestUtils.threadAllocationScope()) {
                final long threadId = Thread.currentThread().threadId();
                for (String shape : shapes) {
                    final long[] leastAllocated = {Long.MAX_VALUE, Long.MAX_VALUE};
                    try (RecordCursorFactory smallFactory = select(String.format(shape, small));
                         RecordCursorFactory largeFactory = select(String.format(shape, large))) {
                        // Warm both sizes before measuring and alternate which factory opens first.
                        for (int execution = 0; execution < 10; execution++) {
                            for (int visit = 0; visit < 2; visit++) {
                                final int size = (execution + visit) & 1;
                                final RecordCursorFactory factory = size == 0 ? smallFactory : largeFactory;
                                final long before = scope.getBean().getThreadAllocatedBytes(threadId);
                                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                    while (cursor.hasNext()) {
                                        readFirstColumn.accept(cursor.getRecord());
                                    }
                                }
                                if (execution >= 3) {
                                    leastAllocated[size] = Math.min(leastAllocated[size], scope.getBean().getThreadAllocatedBytes(threadId) - before);
                                }
                            }
                        }
                    }
                    assertAllocatesNoMore(shape, leastAllocated[0], leastAllocated[1]);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    /**
     * The windows of {@code sql} that the EXPLAIN of {@code queryEngine} shows as cached, which retain their rows rather
     * than stream them.
     */
    protected int windowKernelCachedWindows(String sql, QueryEngine queryEngine) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(queryEngine);
        try {
            final String plan = explain(sql);
            final String node = queryEngine == QueryEngine.BATCH ? "Cached Window" : "CachedWindow";
            int count = 0;
            for (int i = plan.indexOf(node); i >= 0; i = plan.indexOf(node, i + node.length())) {
                count++;
            }
            return count;
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    /**
     * Asserts the row counts of the batches of the batch result of {@code sql}, in order.
     */
    protected void assertBatchRowCounts(String sql, String expected) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final ResultBatch batches = Objects.requireNonNull(ResultBatch.of(cursor));
            final IntList rowCounts = new IntList();
            while (batches.ensureRows()) {
                rowCounts.add(batches.remaining());
                batches.skip(batches.remaining());
            }
            Assert.assertEquals(sql, expected, rowCounts.toString());
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    protected void assertFactoryFails(String sql, String message) throws Exception {
        try (RecordCursorFactory factory = select(sql)) {
            assertFactoryFails(factory, message);
        }
    }

    /**
     * Polls the batch result of {@code sql} under a task-wait sink while the pipelines' pending-injection hook pauses
     * on a wait at every position of every pipeline once, before each source read, stage and consumer: the pipeline
     * resumes the position, which the hook then lets pass. The waits become ready when a poll returns pending. Compares
     * the rows and the number of {@code test_latched_counter()} calls with those of a run under the same sink without
     * injected waits: every stage resumes with all completed work intact. That run takes its batches through the stages
     * one by one, too: a run of neighbouring stages in one call puts out other batches, for which a join searches its
     * table in other steps.
     */
    protected void assertInjectedPendingMatches(String sql) throws Exception {
        final StringSink expected = new StringSink();
        final int calls;
        engine.getBatchTestHooks().setStageRunsDeclined(true);
        try {
            calls = pollPendingRows(sql, null, expected);
        } finally {
            engine.getBatchTestHooks().setStageRunsDeclined(false);
        }
        // per pipeline and stage, whether the last visit paused
        final IdentityHashMap<StageChain, IntHashSet> paused = new IdentityHashMap<>();
        final AtomicLong injected = new AtomicLong();
        final ConcurrentLinkedQueue<Runnable> wakes = new ConcurrentLinkedQueue<>();
        final StringSink actual = new StringSink();
        final int injectedCalls = pollPendingRows(sql, (pipeline, sink, stage) -> {
            synchronized (paused) {
                final IntHashSet stages = paused.computeIfAbsent(pipeline, p -> new IntHashSet());
                // the source read is stage -1, which the set cannot hold
                if (stages.remove(stage + 1) >= 0) {
                    return;
                }
                stages.add(stage + 1);
            }
            injected.incrementAndGet();
            throw deferredWait(sink, wakes);
        }, actual, wakes);
        TestUtils.assertEquals(sql, expected, actual);
        Assert.assertEquals(sql, calls, injectedCalls);
        Assert.assertTrue(sql, injected.get() > 0);
    }

    protected void assertLiveViewDiskOnlyRetrySnapshot(QueryEngine selected) throws Exception {
        assertMemoryLeak(() -> {
            createLiveViewWithLead(2);
            final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
            final LiveViewInMemoryTier tier = instance.getInMemoryTier();
            final var slot = tier.getSlot(tier.getPublishedIdx());
            final long seqTxn = slot.lvSeqTxn();
            final AtomicInteger opens = new AtomicInteger();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(selected);
            try (RecordCursorFactory factory = select("SELECT x FROM lv");
                 LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1)) {
                slot.setLvSeqTxn(seqTxn + 1);
                LiveViewRecordCursorFactory.setOnDiskCursorOpenedHook(new Runnable() {
                    @Override
                    public void run() {
                        Assert.assertTrue(opens.incrementAndGet() <= 1 + LiveViewRouting.MAX_STALE_DISK_RETRIES);
                        LiveViewRecordCursorFactory.setOnDiskCursorOpenedHook(this);
                    }
                });
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1, cursor.getRecord().getInt(0));
                    Assert.assertEquals(1 + LiveViewRouting.MAX_STALE_DISK_RETRIES, opens.get());
                    Assert.assertFalse("the disk-only reader still pins the tier", isPublishedSlotPinned(tier));
                    LiveViewRecordCursorFactory.setOnDiskCursorOpenedHook(null);
                    slot.setLvSeqTxn(seqTxn);
                    setCurrentMicros(1_000_000);
                    drainLiveViewJob(job);
                    drainWalQueue();
                    Assert.assertEquals(0, instance.getLeadRowCount());
                    execute("INSERT INTO base (ts,x,g) VALUES ('2026-05-12T00:00:02.500000',9,'zz')");
                    drainWalQueue();
                    drainLiveViewJob(job);
                    drainWalQueue();
                    final StringSink fresh = new StringSink();
                    printSql("SELECT x FROM lv", fresh);
                    TestUtils.assertEquals("x\n1\n2\n9\n3\n4\n5\n", fresh);
                    execute("DROP LIVE VIEW lv");
                    Assert.assertNull(engine.getLiveViewRegistry().getViewInstance("lv"));
                    final StringSink remaining = new StringSink();
                    println(factory.getMetadata(), cursor, remaining);
                    TestUtils.assertEquals("x\n2\n3\n", remaining);
                }
            } finally {
                LiveViewRecordCursorFactory.setOnDiskCursorOpenedHook(null);
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    /**
     * Asserts that the HORIZON JOIN of each query runs on one driver, which reads its right input as a stream.
     */
    protected void assertSerialHorizon(String... queries) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            for (String sql : queries) {
                final String plan = explain(sql);
                Assert.assertTrue(sql + "\n" + plan, Pattern.compile("Horizon Join\\s*\\|\\s*\\|\\s*1\\s*\\|").matcher(plan).find());
            }
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    /**
     * Asserts that the ASOF or LT JOIN of each query runs through the sweep on the batch engine.
     */
    protected void assertSweeps(String... queries) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            for (String sql : queries) {
                TestUtils.assertContains(sql, explain(sql), (sql.contains(" LT JOIN ") ? "Lt" : "Asof") + " Join Sweep");
            }
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    protected void assertBatch(String sql, String expected, String timestamp) throws Exception {
        assertBatch(sql, expected, timestamp, false);
    }

    protected void assertBatch(String sql, String expected, String timestamp, boolean isDescending) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            final QueryAssertion assertion = assertQuery(sql).noRandomAccess().sizeMayVary();
            (isDescending ? assertion.timestampDesc(timestamp) : assertion.timestamp(timestamp)).returns(expected);
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    protected void assertBatchUnordered(String sql, String expected) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        final StringSink actual = new StringSink();
        try (
                RecordCursorFactory batch = select(sql);
                RecordCursor cursor = batch.getCursor(sqlExecutionContext)
        ) {
            CursorPrinter.println(cursor, batch.getMetadata(), actual, true, false);
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
        TestUtils.assertEquals(sortedRows(expected), sortedRows(actual));
        assertBatch(sql, actual.toString(), null);
    }

    /**
     * Asserts the plan EXPLAIN shows for {@code sql}: {@code expected} where scans map the column files, and where the
     * suite reads them explicitly, with every table scan but the operations {@code mappedScans} reading them so, see
     * {@link #explicitReads}, in the text formats that show details.
     */
    protected void assertExplainNoLeakCheck(String sql, String expected) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            assertQuery("EXPLAIN " + sql).noLeakCheck().noRandomAccess().expectSize().returns("QUERY PLAN\n" + explicitReads(expected));
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    protected void assertExplain(String sql, String expected, int... mappedScans) throws Exception {
        // the BASIC format shows no details, and the plan of the JSON format states each one
        final String plan = sql.regionMatches(true, 0, "(FORMAT BASIC)", 0, 14) || sql.regionMatches(true, 0, "(FORMAT JSON)", 0, 13)
                ? expected : explicitReads(expected, mappedScans);
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            assertQuery("EXPLAIN " + sql).noRandomAccess().expectSize().returns("QUERY PLAN\n" + plan);
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    /**
     * Compares the result with legacy's in sequence, and the designated timestamp with legacy's.
     */
    /**
     * Asserts that legacy returns {@code expected} for {@code sql}, in its order, and the batch engine the same rows: the
     * matches of one row in any order, and the rows themselves in the order of an ORDER BY.
     */
    /**
     * Compares the result with legacy's in sequence, or as a multiset where legacy's plan advertises no order: its
     * covering read of several keys emits them in the order the query lists them.
     */
    /**
     * A live view over {@code base} whose table holds three flushed rows, x = 1 to 3, and whose in-memory tier holds them
     * and {@code leadRows} rows not yet flushed, x = 4 onwards, one second apart from 2026-05-12T00:00:01, or 100ms apart
     * after the third for more than two. The two-row lead is (4, 'cc'), a symbol only the tier's cache holds, and
     * (5, 'bb'); a longer one cycles g through k0 to k6. rn numbers the rows in timestamp order.
     */
    /**
     * Compiles the query on the batch engine and runs it twice, the second execution while the first one's cursor is
     * open, then compares its rows with legacy's: the batch engine lowers every call of the counting test factory
     * without constructing its legacy function.
     */
    /**
     * Compares each window call over {@code ROWS BETWEEN preceding PRECEDING AND following FOLLOWING}, preceding -1 and
     * following {@code Long.MAX_VALUE} for UNBOUNDED, in both engines with its reference aggregate over a self-join of
     * the rows on their row numbers, where {@code $lo} and {@code $hi} stand for the row numbers the frame of row
     * {@code a} starts and ends at.
     */
    protected void assertFactory(CharSequence expected, RecordCursorFactory factory) throws Exception {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            assertCursor(expected, cursor, factory.getMetadata(), true);
        }
    }

    protected void assertFactoryFails(RecordCursorFactory factory, String message) throws Exception {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (cursor.hasNext()) {
                cursor.getRecord().getInt(0);
            }
            Assert.fail("expected " + message);
        } catch (CairoException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), message);
        }
    }

    protected void assertRowsEvaluated(String sql, String expected, int expectedRowCount) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql)) {
            TestLatchedCounterFunctionFactory.reset(null);
            assertFactory(expected, factory);
            Assert.assertEquals(expectedRowCount, TestLatchedCounterFunctionFactory.getCount());
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    protected void assertRowsBeforeError(String sql, String prefix, String error) throws Exception {
        final StringSink actual = new StringSink();
        try (RecordCursorFactory factory = select(sql + " LIMIT 1")) {
            printRowsBeforeError(factory, actual);
            TestUtils.assertEquals(sql, prefix.substring(0, prefix.indexOf('\n') + 1), actual);
        }
        try (RecordCursorFactory factory = select(sql + " LIMIT " + prefix.lines().count())) {
            printRowsBeforeError(factory, actual);
            TestUtils.assertEquals(sql, prefix, actual);
        }
        try (RecordCursorFactory factory = select(sql)) {
            for (int i = 0; i < 2; i++) {
                printRowsBeforeError(factory, actual);
                TestUtils.assertEquals(sql, prefix + "error: " + error + '\n', actual);
            }
        }
    }

    protected void assertSpliceErrorPrefix(String sql, String prefix) throws Exception {
        assertRowsBeforeError(sql, prefix, "inconvertible value: 10413792000000000 [TIMESTAMP -> TIMESTAMP_NS]");
    }

    protected void assertLiveViewAliasSnapshot(boolean beforeFirst, boolean flush) throws Exception {
        assertMemoryLeak(() -> {
            createLiveViewWithLead(2);
            execute("INSERT INTO base (ts,x,g) VALUES ('2026-05-12T00:00:06Z',6,'aa'),('2026-05-12T00:00:07Z',7,'dd')");
            drainWalQueue();
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try (LiveViewRefreshJob job = new LiveViewRefreshJob(0, engine, 1);
                 RecordCursorFactory factory = select("SELECT 1 side, a.x, a.g FROM lv a UNION ALL SELECT 2 side, b.x, b.g "
                         + "FROM lv b WHERE ts >= '2026-05-12T00:00:02Z'")) {
                final AtomicBoolean published = new AtomicBoolean();
                final Runnable publish = () -> {
                    if (flush) {
                        setCurrentMicros(2_000_000);
                    }
                    drainLiveViewJob(job);
                    drainWalQueue();
                    published.set(true);
                };
                LiveViewRecordCursorFactory.setOnDiskCursorOpenedHook(beforeFirst ? publish : () -> LiveViewRecordCursorFactory.setOnDiskCursorOpenedHook(publish));
                final String initial = "side\tx\tg\n1\t1\taa\n1\t2\tbb\n1\t3\taa\n1\t4\tcc\n1\t5\tbb\n"
                        + "2\t2\tbb\n2\t3\taa\n2\t4\tcc\n2\t5\tbb\n";
                final String refreshed = initial.replace("2\t2\tbb", "1\t6\taa\n1\t7\tdd\n2\t2\tbb") + "2\t6\taa\n2\t7\tdd\n";
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(published.get());
                    final StringSink rows = new StringSink();
                    println(factory.getMetadata(), cursor, rows);
                    TestUtils.assertEquals(beforeFirst ? refreshed : initial, rows);
                    cursor.toTop();
                    rows.clear();
                    println(factory.getMetadata(), cursor, rows);
                    TestUtils.assertEquals(beforeFirst ? refreshed : initial, rows);
                } finally {
                    LiveViewRecordCursorFactory.setOnDiskCursorOpenedHook(null);
                }
                Assert.assertEquals(0, engine.getBusyReaderCount());
                assertFactory(refreshed, factory);
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    protected void assertTableSnapshot(String sql, String initial, String afterCommit) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, y INT, s SYMBOL)");
            execute("INSERT INTO t VALUES (1, 10, 'old')");
            final AtomicBoolean commitAfterBorrow = new AtomicBoolean();
            try (
                    TableWriter writer = getWriter("t");
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 0) {
                        @Override
                        public TableReader getReader(TableToken tableToken, long version) {
                            final TableReader reader = super.getReader(tableToken, version);
                            if (commitAfterBorrow.compareAndSet(true, false)) {
                                final TableWriter.Row row = writer.newRow();
                                row.putInt(0, 2);
                                row.putInt(1, 20);
                                row.putSym(2, "new");
                                row.append();
                                writer.commit();
                            }
                            return reader;
                        }
                    }
            ) {
                context.with(sqlExecutionContext.getSecurityContext());
                context.setQueryEngine(QueryEngine.BATCH);
                try (RecordCursorFactory factory = select(sql, context)) {
                    commitAfterBorrow.set(true);
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        final StringSink rows = new StringSink();
                        println(factory.getMetadata(), cursor, rows);
                        TestUtils.assertEquals(initial, rows);
                        Assert.assertFalse(commitAfterBorrow.get());
                        // toTop() rewinds within the cursor's pinned transaction snapshot.
                        cursor.toTop();
                        rows.clear();
                        println(factory.getMetadata(), cursor, rows);
                        TestUtils.assertEquals(initial, rows);
                    }
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    // A new cursor observes the commit that happened after the previous snapshot was pinned.
                    try (RecordCursor cursor = factory.getCursor(context)) {
                        Assert.assertTrue(engine.getBusyReaderCount() > 0);
                        final StringSink rows = new StringSink();
                        println(factory.getMetadata(), cursor, rows);
                        TestUtils.assertEquals(afterCommit, rows);
                    }
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                }
            }
        });
    }

    /**
     * Asserts that {@code m SPLICE JOIN s ON (k)} over the rows of the timestamps and keys, in hour partitions, Parquet
     * where {@code isParquet}, pairs the rows as {@link #spliceJoinModel} states and publishes each row's values, which
     * a plain join of the model's pairs with the tables reads back.
     */
    protected void assertSplicePayloads(long[] masterTimestamps, String[] masterKeys, long[] slaveTimestamps, String[] slaveKeys,
                                        boolean isParquet) throws Exception {
        for (String table : new String[]{"m0", "s0", "m", "s", "pairs"}) {
            execute("DROP TABLE IF EXISTS " + table);
        }
        execute("CREATE TABLE m0 (v INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE s0 (v INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        insertSpliceRows("m0", masterTimestamps, masterKeys);
        insertSpliceRows("s0", slaveTimestamps, slaveKeys);
        execute("CREATE TABLE m AS (SELECT v, k, rpad('p' || v, 1 + v % 37, 'p')::VARCHAR p, v * 1_000_000_007L l, ts FROM m0) TIMESTAMP(ts) PARTITION BY HOUR");
        execute("CREATE TABLE s AS (SELECT v, k, ('q' || v)::VARCHAR q, ARRAY[v::DOUBLE, -v] a, ts FROM s0) TIMESTAMP(ts) PARTITION BY HOUR");
        if (isParquet) {
            execute("ALTER TABLE m CONVERT PARTITION TO PARQUET WHERE ts >= 0");
            execute("ALTER TABLE s CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-01T01'");
        }
        final String model = spliceJoinModel(masterTimestamps, masterKeys, slaveTimestamps, slaveKeys);
        final StringSink pairs = new StringSink();
        pairs.put("INSERT INTO pairs VALUES ");
        final String[] lines = model.split("\n");
        for (int i = 1; i < lines.length; i++) {
            final String[] pair = lines[i].split("\t");
            pairs.put(i > 1 ? ", (" : "(").put(i).put(", ").put(pair[0]).put(", ").put(pair[1]).put(')');
        }
        execute("CREATE TABLE pairs (i INT, mv INT, sv INT)");
        execute(pairs);
        final StringSink expected = new StringSink();
        printSql("SELECT p.mv mv, p.sv sv, m.p, m.l, s.q, s.a FROM pairs p LEFT JOIN m ON p.mv = m.v LEFT JOIN s ON p.sv = s.v ORDER BY p.i", expected);
        assertBatch("SELECT m.v mv, s.v sv, m.p, m.l, s.q, s.a FROM m SPLICE JOIN s ON (k)", expected.toString(), null);
    }

    /**
     * Reads {@code sql} on the batch engine, asserts {@code expected}, and returns how often reading it consulted the
     * circuit breaker.
     */
    protected long breakerChecks(String sql, String expected) throws Exception {
        final SqlExecutionCircuitBreaker previous = sqlExecutionContext.getCircuitBreaker();
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try (RecordCursorFactory factory = select(sql)) {
            final CountingSqlExecutionCircuitBreaker breaker = new CountingSqlExecutionCircuitBreaker(previous);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(breaker);
            assertFactory(expected, factory);
            return breaker.getCheckCount();
        } finally {
            ((SqlExecutionContextImpl) sqlExecutionContext).with(previous);
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    protected String castFailure(String sql) throws Exception {
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            CursorPrinter.println(cursor, factory.getMetadata(), new StringSink(), true, false);
        } catch (ImplicitCastException e) {
            return "[" + e.getPosition() + "] " + e.getFlyweightMessage();
        }
        throw new AssertionError("expected an implicit cast failure: " + sql);
    }

    /**
     * The position and message of the error that compiling and reading {@code sql} on {@code queryEngine} raises, or
     * null.
     */
    protected @Nullable String compileFailure(String sql, QueryEngine queryEngine) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(queryEngine);
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (cursor.hasNext()) {
                cursor.getRecord();
            }
            return null;
        } catch (SqlException e) {
            return e.getPosition() + ": " + e.getFlyweightMessage();
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    protected String correctBatchPlan(String sql) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        try {
            final StringSink plan = new StringSink();
            printSql("EXPLAIN " + sql, plan);
            return plan.toString();
        } finally {
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    protected String explain(String sql) throws Exception {
        final StringSink plan = new StringSink();
        printSql("EXPLAIN " + sql, plan);
        return plan.toString();
    }

    protected String failure(String sql) throws Exception {
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            CursorPrinter.println(cursor, factory.getMetadata(), new StringSink(), true, false);
        } catch (SqlException e) {
            return "[" + e.getPosition() + "] " + e.getFlyweightMessage();
        } catch (CairoException | ImplicitCastException e) {
            return e.getFlyweightMessage().toString();
        } catch (NumericException e) {
            return e.getFlyweightMessage().toString();
        }
        throw new AssertionError("expected a failure: " + sql);
    }

    /**
     * Prints the batch result of {@code sql} into {@code rows} as {@link #openInjectedRows} does, pausing the steps of
     * each open, a sub-query's included, on every other visit of their own. An injected wait fires as it arms: a
     * sub-query read in place blocks the consumer, which then runs no wake.
     */
    protected void openInjectedNestedRows(String sql, AtomicLong injected, StringSink rows) throws Exception {
        final IdentityHashMap<Object, IntHashSet> paused = new IdentityHashMap<>();
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
            synchronized (paused) {
                final IntHashSet stages = paused.computeIfAbsent(pipeline != null ? pipeline : sink, p -> new IntHashSet());
                if (stages.remove(stage + 1) >= 0) {
                    return;
                }
                stages.add(stage + 1);
            }
            if (stage == BatchTestHooks.OPEN_STEP) {
                injected.incrementAndGet();
            }
            sink.accept(new TaskWait() {
                @Override
                public void arm(Runnable wake) {
                    wake.run();
                }

                @Override
                public void close() {
                }

                @Override
                public int getReason() {
                    return FiberWaitCoordinator.REASON_PROGRESS;
                }
            });
            throw QueryPendingException.INSTANCE;
        });
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, wait -> {
            }));
            CursorPrinter.println(factory.getMetadata(), rows);
            for (ResultBatch.Status status; (status = result.poll()) != ResultBatch.Status.END; ) {
                if (status == ResultBatch.Status.FAILED) {
                    throw result.getFailure();
                }
                while (result.remaining() > 0) {
                    CursorPrinter.println(result.nextRow(), factory.getMetadata(), rows);
                }
            }
        } finally {
            engine.getBatchTestHooks().setPendingInjection(null);
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    /**
     * Prints the batch result of {@code sql} into {@code rows}, polled under a task-wait sink of the consumer, with a
     * wait injected before every other visit of each open step and pipeline position; counts the waits injected before
     * open steps into {@code injected}.
     */
    protected void openInjectedRows(String sql, AtomicLong injected, StringSink rows) throws Exception {
        final IdentityHashMap<StageChain, IntHashSet> paused = new IdentityHashMap<>();
        final ConcurrentLinkedQueue<Runnable> wakes = new ConcurrentLinkedQueue<>();
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
            synchronized (paused) {
                final IntHashSet stages = paused.computeIfAbsent(pipeline, p -> new IntHashSet());
                if (stages.remove(stage + 1) >= 0) {
                    return;
                }
                stages.add(stage + 1);
            }
            if (stage == BatchTestHooks.OPEN_STEP) {
                Assert.assertNull(pipeline);
                injected.incrementAndGet();
            }
            throw deferredWait(sink, wakes);
        });
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, wait -> {
            }));
            CursorPrinter.println(factory.getMetadata(), rows);
            for (ResultBatch.Status status; (status = result.poll()) != ResultBatch.Status.END; ) {
                if (status == ResultBatch.Status.FAILED) {
                    throw result.getFailure();
                }
                for (Runnable wake; (wake = wakes.poll()) != null; ) {
                    wake.run();
                }
                while (result.remaining() > 0) {
                    CursorPrinter.println(result.nextRow(), factory.getMetadata(), rows);
                }
            }
        } finally {
            engine.getBatchTestHooks().setPendingInjection(null);
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    /**
     * Prints the batch result of {@code sql} into {@code rows}, polled under a task-wait sink of the consumer, with a
     * wait injected before every other visit of each step of each open, a sub-query's included, and returns how many it
     * injected. Every injected wait must reach the consumer's sink, which fires it as it arms: one armed by another
     * waits in place, which fails the query.
     */
    protected long openInjectedSuspendedRows(String sql, StringSink rows) throws Exception {
        final IdentityHashMap<Object, IntHashSet> paused = new IdentityHashMap<>();
        final AtomicLong injected = new AtomicLong();
        final AtomicLong suspended = new AtomicLong();
        final AtomicBoolean isInPlace = new AtomicBoolean();
        final AtomicBoolean isConsumerArming = new AtomicBoolean();
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
            if (stage != BatchTestHooks.OPEN_STEP) {
                return;
            }
            synchronized (paused) {
                final IntHashSet visits = paused.computeIfAbsent(sink, p -> new IntHashSet());
                if (visits.remove(0) >= 0) {
                    return;
                }
                visits.add(0);
            }
            injected.incrementAndGet();
            sink.accept(new TaskWait() {
                @Override
                public void arm(Runnable wake) {
                    if (!isConsumerArming.get()) {
                        isInPlace.set(true);
                    }
                    wake.run();
                }

                @Override
                public void close() {
                }

                @Override
                public int getReason() {
                    return FiberWaitCoordinator.REASON_PROGRESS;
                }
            });
            throw QueryPendingException.INSTANCE;
        });
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, wait -> {
                suspended.incrementAndGet();
                isConsumerArming.set(true);
                try {
                    wait.arm(() -> {
                    });
                } finally {
                    isConsumerArming.set(false);
                }
            }));
            CursorPrinter.println(factory.getMetadata(), rows);
            for (ResultBatch.Status status; (status = result.poll()) != ResultBatch.Status.END; ) {
                if (status == ResultBatch.Status.FAILED) {
                    throw result.getFailure();
                }
                while (result.remaining() > 0) {
                    CursorPrinter.println(result.nextRow(), factory.getMetadata(), rows);
                }
            }
        } finally {
            engine.getBatchTestHooks().setPendingInjection(null);
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
        Assert.assertFalse(sql + " waited in place", isInPlace.get());
        Assert.assertEquals(sql, injected.get(), suspended.get());
        return injected.get();
    }

    /**
     * Prints the batch result of {@code sql} into {@code rows}, polled under a task-wait sink of the consumer, and applies
     * the WAL each time a poll returns pending with a wait registered; returns how many times it waited. The cursor
     * opens without waiting: an open that meets a wait returns the cursor with its open pending.
     */
    protected int openWaitRows(String sql, StringSink rows) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        final AtomicReference<TaskWait> registered = new AtomicReference<>();
        // an open that waits in place would wait for good: the guard applies the WAL, and the count of waits then fails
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
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, registered::set));
            CursorPrinter.println(factory.getMetadata(), rows);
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
                    CursorPrinter.println(result.nextRow(), factory.getMetadata(), rows);
                }
            }
            return waits;
        } finally {
            done.countDown();
            guard.join();
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    protected int openWaitSuspendedRows(String sql, StringSink rows) throws Exception {
        return openWaitSuspendedRows(sql, rows, AbstractCairoTest::drainWalQueue);
    }

    /**
     * Prints the batch result of {@code sql} into {@code rows}, polled under a task-wait sink of the consumer that arms
     * each wait a poll returns pending with, runs {@code onWait} and requires the wait to fire, as a protocol consumer
     * resumes on it; returns how many times it waited. Fails when a wait waits in place: the guard that ends such a
     * wait by applying the WAL fails the query.
     */
    protected int openWaitSuspendedRows(String sql, StringSink rows, TestUtils.LeakProneCode onWait) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        final AtomicReference<TaskWait> registered = new AtomicReference<>();
        final AtomicBoolean isInPlace = new AtomicBoolean();
        final CountDownLatch done = new CountDownLatch(1);
        final Thread guard = new Thread(() -> {
            try {
                if (!done.await(5, TimeUnit.SECONDS)) {
                    isInPlace.set(true);
                    drainWalQueue();
                }
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            } finally {
                Path.clearThreadLocals();
            }
        });
        guard.start();
        int waits = 0;
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor, registered::set));
            CursorPrinter.println(factory.getMetadata(), rows);
            for (ResultBatch.Status status; (status = result.poll()) != ResultBatch.Status.END; ) {
                if (status == ResultBatch.Status.PENDING) {
                    final TaskWait wait = registered.getAndSet(null);
                    Assert.assertNotNull(sql, wait);
                    final CountDownLatch fired = new CountDownLatch(1);
                    wait.arm(fired::countDown);
                    waits++;
                    onWait.run();
                    Assert.assertTrue(sql + " wait did not fire", fired.await(5, TimeUnit.SECONDS));
                    continue;
                }
                if (status == ResultBatch.Status.FAILED) {
                    throw result.getFailure();
                }
                while (result.remaining() > 0) {
                    CursorPrinter.println(result.nextRow(), factory.getMetadata(), rows);
                }
            }
        } finally {
            done.countDown();
            guard.join();
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
        Assert.assertFalse(sql + " waited in place", isInPlace.get());
        return waits;
    }

    /**
     * Prints the batch result of {@code sql} into {@code rows} and the row count of each batch into {@code batches},
     * applying the WAL each time the result waits on it, and returns how many times it waited.
     */
    protected int pollFilterBatches(String sql, IntList batches, StringSink rows) throws Exception {
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        final AtomicReference<TaskWait> registered = new AtomicReference<>();
        final TaskWait.Sink previous = TaskWait.enter(registered::set);
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
            CursorPrinter.println(factory.getMetadata(), rows);
            int waits = 0;
            for (ResultBatch.Status status; (status = result.poll()) != ResultBatch.Status.END; ) {
                if (status == ResultBatch.Status.PENDING) {
                    Assert.assertNotNull(registered.getAndSet(null));
                    waits++;
                    drainWalQueue();
                    continue;
                }
                Assert.assertEquals(ResultBatch.Status.READY, status);
                batches.add(result.remaining());
                while (result.remaining() > 0) {
                    CursorPrinter.println(result.nextRow(), factory.getMetadata(), rows);
                }
            }
            return waits;
        } finally {
            TaskWait.enter(previous);
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    /**
     * Prints the batch result of {@code sql}, polled under a task-wait sink with {@code injection} installed, running the
     * wakes of the waits it registers in {@code wakes} when a poll returns pending, and returns the number of
     * {@code test_latched_counter()} calls.
     */
    protected int pollPendingRows(String sql, @Nullable BatchTestHooks.PendingInjection injection, StringSink rows,
                                  ConcurrentLinkedQueue<Runnable> wakes) throws Exception {
        TestLatchedCounterFunctionFactory.reset(null);
        final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
        final TaskWait.Sink previous = TaskWait.enter(wait -> {
        });
        engine.getBatchTestHooks().setPendingInjection(injection);
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
            final RecordMetadata metadata = factory.getMetadata();
            CursorPrinter.println(metadata, rows);
            ResultBatch.Status status;
            while ((status = result.poll()) != ResultBatch.Status.END) {
                if (status == ResultBatch.Status.FAILED) {
                    throw result.getFailure();
                }
                for (Runnable wake; (wake = wakes.poll()) != null; ) {
                    wake.run();
                }
                while (result.remaining() > 0) {
                    CursorPrinter.println(result.nextRow(), metadata, rows);
                }
            }
            return TestLatchedCounterFunctionFactory.getCount();
        } finally {
            engine.getBatchTestHooks().setPendingInjection(null);
            TaskWait.enter(previous);
            TestLatchedCounterFunctionFactory.reset(null);
            sqlExecutionContext.setQueryEngine(previousEngine);
        }
    }

    protected int pollPendingRows(String sql, @Nullable BatchTestHooks.PendingInjection injection, StringSink rows) throws Exception {
        return pollPendingRows(sql, injection, rows, new ConcurrentLinkedQueue<>());
    }

    /**
     * Prints the batch result of {@code sql} on {@code context} into {@code rows}, applying the WAL each time the result
     * waits on it, and returns how many times it waited on the WAL; it polls again on other waits, which its drivers end.
     */
    /**
     * Asserts that the batch engine returns legacy's rows of {@code sql} and calls {@code test_latched_counter()} as
     * often as legacy does with a serial filter, which evaluates only the rows its consumer reads.
     */
    protected int pollWalWaits(SqlCompiler compiler, SqlExecutionContext context, String sql, StringSink rows) throws Exception {
        return pollWalWaits(compiler, context, sql, rows, false);
    }

    /**
     * As {@link #pollWalWaits(SqlCompiler, SqlExecutionContext, String, StringSink)}. With {@code isDriverWaiting} a
     * driver waits for the WAL, which the consumer does not see: it applies the WAL whenever it waits for the driver.
     */
    protected int pollWalWaits(SqlCompiler compiler, SqlExecutionContext context, String sql, StringSink rows, boolean isDriverWaiting) throws Exception {
        final QueryEngine previousEngine = context.getQueryEngine();
        context.setQueryEngine(QueryEngine.BATCH);
        final AtomicInteger walWaits = new AtomicInteger();
        final TaskWait.Sink previous = TaskWait.enter(wait -> {
            if (wait instanceof TaskWalWait) {
                walWaits.incrementAndGet();
            }
        });
        try (RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory(); RecordCursor cursor = factory.getCursor(context)) {
            final ResultBatch result = Objects.requireNonNull(ResultBatch.of(cursor));
            CursorPrinter.println(factory.getMetadata(), rows);
            int drained = 0;
            for (ResultBatch.Status status; (status = result.poll()) != ResultBatch.Status.END; ) {
                if (status == ResultBatch.Status.PENDING) {
                    if (walWaits.get() > drained) {
                        drained++;
                        drainWalQueue();
                    } else if (isDriverWaiting) {
                        drainWalQueue();
                    }
                    continue;
                }
                while (result.remaining() > 0) {
                    CursorPrinter.println(result.nextRow(), factory.getMetadata(), rows);
                }
            }
            return walWaits.get();
        } finally {
            TaskWait.enter(previous);
            context.setQueryEngine(previousEngine);
        }
    }

    protected void printRowsBeforeError(RecordCursorFactory factory, StringSink sink) throws Exception {
        sink.clear();
        final StringSink row = new StringSink();
        final RecordMetadata metadata = factory.getMetadata();
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (cursor.hasNext()) {
                row.clear();
                CursorPrinter.println(cursor.getRecord(), metadata, row);
                sink.put(row);
            }
        } catch (Throwable th) {
            sink.put("error: ").put(th instanceof FlyweightMessageContainer e ? e.getFlyweightMessage() : th.toString()).put('\n');
        }
    }

    protected void assertRetainedCopy(String sql, boolean isCopied) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            assertRetainedCopy(compiler, sqlExecutionContext, sql, isCopied);
        }
    }

    protected void assertRetainedCopy(String sql, long rowBytes, long minRows, long maxRows) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            assertRetainedCopy(compiler, sqlExecutionContext, sql, rowBytes, minRows, maxRows);
        }
    }

    protected long retainedCopyBytes(String sql) throws Exception {
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            return retainedCopyBytes(compiler, sqlExecutionContext, sql);
        }
    }

    /**
     * The row groups that an execution of the query skips on {@code engine}.
     */
    protected long rowGroupsSkipped(String sql, QueryEngine queryEngine) throws Exception {
        final QueryEngine previous = sqlExecutionContext.getQueryEngine();
        sqlExecutionContext.setQueryEngine(queryEngine);
        try (RecordCursorFactory factory = select(sql)) {
            ParquetRowGroupFilter.resetRowGroupsSkipped();
            Assert.assertTrue(count(factory, sqlExecutionContext) >= 0);
            return ParquetRowGroupFilter.getRowGroupsSkipped();
        } finally {
            sqlExecutionContext.setQueryEngine(previous);
        }
    }

    /**
     * A circuit breaker that leaves a hash build of the query a chosen headroom below the query memory limit as the
     * build plans the tasks that insert its partitions: when the build seals, it charges the query's memory tracker
     * with what leaves {@code headroom} bytes of the limit, which {@link #release} frees once a partition inserts.
     */
    /**
     * What an operator that keeps rows by locator holds over explicit reads beside what it holds over mapped frames,
     * see {@link #locatorWindowLimit(CairoEngine, long, LocatedRows)}: the tables its scans read, the drivers of each,
     * one by default, and whether the scans read one after another, the located columns the scans skip, the located
     * columns its emitted batches read back and the threads that emit them, the rows it keeps and the bytes of a locator
     * of each, the widths of the copies of their other columns, whether it pins windows within its shares of the limit, and
     * the bytes that a hash build copies.
     */
    static final class LocatedRows {
        final LongList copiedWidths = new LongList();
        final ObjList<String> emitted = new ObjList<>();
        final ObjList<String> scans = new ObjList<>();
        final ObjList<String> skipped = new ObjList<>();
        int copies = 1;
        int drivers = 1;
        int emitters;
        boolean isPhased;
        boolean isSized;
        long keptBytes;
        int locatorBytes;
        long rows;

        LocatedRows(String... scans) {
            for (String table : scans) {
                this.scans.add(table);
            }
        }

        LocatedRows copying(int copies, long... widths) {
            this.copies = copies;
            for (long width : widths) {
                copiedWidths.add(width);
            }
            return this;
        }

        LocatedRows driving(int drivers) {
            this.drivers = drivers;
            return this;
        }

        LocatedRows emitting(int emitters, String... columns) {
            this.emitters = emitters;
            for (String column : columns) {
                emitted.add(column);
            }
            return this;
        }

        LocatedRows holding(long keptBytes) {
            this.keptBytes = keptBytes;
            return this;
        }

        LocatedRows keeping(long rows, int locatorBytes, boolean isSized) {
            this.rows = rows;
            this.locatorBytes = locatorBytes;
            this.isSized = isSized;
            return this;
        }

        LocatedRows phased() {
            isPhased = true;
            return this;
        }

        LocatedRows skipping(String... columns) {
            for (String column : columns) {
                skipped.add(column);
            }
            return this;
        }

        /**
         * The table of the scans that holds {@code column}.
         */
        String tableOf(CairoEngine engine, String column) {
            for (int i = 0, n = scans.size(); i < n; i++) {
                try (TableReader reader = engine.getReader(scans.getQuick(i))) {
                    if (reader.getMetadata().getColumnIndexQuiet(column) >= 0) {
                        return scans.getQuick(i);
                    }
                }
            }
            throw new AssertionError("no scan reads " + column);
        }
    }

    /**
     * Cancels an execution at a check of its drivers after test_timestamp_counter() has seen {@code rows} values: with
     * all rows of a GROUP BY, as the drivers merge its groups.
     */
    protected static final class CounterCanceller extends AtomicBooleanCircuitBreaker {
        final AtomicInteger checksLeft = new AtomicInteger();
        final long rows;

        CounterCanceller(CairoEngine engine, long rows) {
            super(engine);
            this.rows = rows;
        }

        @Override
        public int getState(long millis, long fd) {
            if (TestTimestampCounterFactory.COUNTER.get() >= rows && checksLeft.decrementAndGet() == 0) {
                cancel();
            }
            return super.getState(millis, fd);
        }

        /**
         * Cancels executions of {@code factory}, each one a few checks later than the last, until one ends first.
         */
        void assertCancels(SqlExecutionContext context, RecordCursorFactory factory) throws Exception {
            final SqlExecutionCircuitBreaker previous = context.getCircuitBreaker();
            ((SqlExecutionContextImpl) context).with(this);
            try {
                boolean isCancelled = true;
                for (int check = 1; isCancelled; check *= 2) {
                    TestTimestampCounterFactory.COUNTER.set(0);
                    checksLeft.set(check);
                    try {
                        Assert.assertTrue(count(factory, context) > 0);
                        isCancelled = false;
                    } catch (CairoException e) {
                        Assert.assertTrue(e.isInterruption());
                    } finally {
                        reset();
                    }
                    Assert.assertTrue("the first check after the rows cancels, rows=" + TestTimestampCounterFactory.COUNTER.get(), isCancelled || check > 1);
                }
            } finally {
                ((SqlExecutionContextImpl) context).with(previous);
                TestTimestampCounterFactory.COUNTER.set(0);
            }
        }
    }

    /**
     * Fails one event of a generation, the {@code failedEvent}-th of {@code failedKind}: a class the assembler defines,
     * a plan or sub-query generated, a descriptor instantiated, a program of the Rust engine built; it counts the events since {@link #failAt}.
     */
    protected static final class PlanningFailure implements BatchTestHooks.CompileObserver, Runnable, QuietCloseable {
        static final int CLASS_DEFINITION = 0;
        static final int GENERATION = 1;
        static final int INSTANTIATION = 2;
        static final int NATIVE_PROGRAM = 3;
        static final int KINDS = 4;
        final AtomicIntegerArray events = new AtomicIntegerArray(KINDS);
        final BatchTestHooks hooks;
        volatile int failedEvent;
        volatile int failedKind = -1;
        volatile boolean hasFired;

        PlanningFailure(CairoEngine engine) {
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
            observe(GENERATION);
        }

        @Override
        public void onInstantiate() {
            observe(INSTANTIATION);
        }

        @Override
        public void onNativeProgram() {
            observe(NATIVE_PROGRAM);
        }

        @Override
        public void run() {
            observe(CLASS_DEFINITION);
        }

        void failAt(int kind, int event) {
            failedKind = -1;
            for (int i = 0; i < KINDS; i++) {
                events.set(i, 0);
            }
            hasFired = false;
            failedEvent = event;
            failedKind = kind;
        }

        boolean hasFired() {
            return hasFired;
        }

        void observe(int kind) {
            if (kind == failedKind && events.incrementAndGet(kind) == failedEvent) {
                hasFired = true;
                throw CairoException.nonCritical().put("injected planning failure");
            }
        }
    }

    /**
     * Keeps each input batch past the call that delivered it through a pin on its column 0, which only storage with an
     * owner gives.
     */
    protected static class BufferOwnerKeeper extends RowCountOperator {
        final LongList addresses = new LongList();
        final ObjList<BufferOwner> owners = new ObjList<>();
        final ObjList<QuietCloseable> pins = new ObjList<>();
        final IntList rowCounts = new IntList();

        @Override
        public Progress execute(BatchView input, BatchView output) {
            final ColumnView values = input.getColumn(0);
            final QuietCloseable pin = values.retainData();
            Assert.assertNotNull("a kept batch reads storage with an owner", pin);
            pins.add(pin);
            owners.add(values.getDataOwner());
            addresses.add(values.getDataAddress() + (long) values.getIdentityStart() * Long.BYTES);
            rowCounts.add(input.getRowCount());
            output.setRowCount(0);
            return Progress.NEED_INPUT;
        }

        @Override
        public boolean retainsInput() {
            return true;
        }
    }

    @FunctionalInterface
    protected interface OperandFixedBinding {
        void bind(BindVariableService bindings) throws SqlException;
    }

    /**
     * {@code expression_part(L)}, which returns its argument through a kernel that registers a part of its own with
     * the compiler, or through a function that is the part, and counts the part's constructions, opens, releases and
     * closes. A compile that fails does so after it built a part.
     */
    protected static final class ExpressionPartProbe implements HostFunctionFactory {
        int closes;
        int constructions;
        boolean isCompileFailing;
        boolean isOpenFailing;
        int opens;
        int releases;

        @Override
        public int getResultType(IntList argTypes) {
            return ColumnType.LONG;
        }

        @Override
        public String getSignature() {
            return EXPRESSION_PART + "(L)";
        }

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList positions, CairoConfiguration configuration, SqlExecutionContext context) throws SqlException {
            if (isCompileFailing && constructions > 0) {
                throw SqlException.$(position, "part compile failed");
            }
            constructions++;
            final Function arg = args.getQuick(0);
            return new LongFunction() {
                @Override
                public void close() {
                    closes++;
                    arg.close();
                }

                @Override
                public void cursorClosed() {
                    releases++;
                    arg.cursorClosed();
                }

                @Override
                public long getLong(Record rec) {
                    return arg.getLong(rec);
                }

                @Override
                public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
                    start(position);
                    arg.init(symbolTableSource, executionContext);
                }
            };
        }

        void start(int position) throws SqlException {
            opens++;
            if (isOpenFailing) {
                throw SqlException.$(position, "part open failed");
            }
        }
    }

    /**
     * {@code count_reads(i)}: its INT argument, which it counts the reads of.
     */
    protected static final class ReadProbe implements HostFunctionFactory {
        final AtomicLong reads = new AtomicLong();

        @Override
        public boolean canReadAhead() {
            return true;
        }

        @Override
        public int getResultType(IntList argTypes) {
            return ColumnType.INT;
        }

        @Override
        public String getSignature() {
            return "count_reads(I)";
        }

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList positions, CairoConfiguration configuration, SqlExecutionContext context) {
            final Function value = args.getQuick(0);
            class Read extends IntFunction implements UnaryFunction {
                @Override
                public Function getArg() {
                    return value;
                }

                @Override
                public int getInt(Record record) {
                    reads.incrementAndGet();
                    return value.getInt(record);
                }
            }
            return new Read();
        }
    }

    /**
     * A stage over rows of a TIMESTAMP and a LONG that passes them on, and that ends its output at its first batch and
     * declares it with {@code isEndingEarly}, see {@link BatchTraits#hasEarlyEnd()}.
     */
    protected static final class SegmentHookStage extends RowCountOperator {
        final boolean isEndingEarly;

        SegmentHookStage(boolean isEndingEarly) {
            this.isEndingEarly = isEndingEarly;
        }

        @Override
        public Progress execute(BatchView input, BatchView output) {
            for (int i = 0; i < 2; i++) {
                output.getColumn(i).copyFrom(input.getColumn(i));
            }
            output.setRowCount(input.getRowCount());
            return isEndingEarly ? Progress.FINISHED : Progress.NEED_INPUT;
        }

        @Override
        public int getColumnCount() {
            return 2;
        }

        @Override
        public BatchTraits traits() {
            return BatchTraits.BLOCKING.earlyEnd(isEndingEarly);
        }
    }

    /**
     * A query dispatcher with {@code workers} fiber workers on the test engine from its construction to its close, the
     * fixture of a test on that engine that wants parallel batch plans: a context of as many shared query workers then
     * plans parallel stages for that many drivers and runs them on the workers, while a context on an engine without a
     * dispatcher plans one driver, see {@code BatchRuntime.driverCount}. Its pool also runs legacy's parallel query jobs,
     * as the shared query pool of a server does.
     */
    static final class PlanCapacityWorkers implements QuietCloseable {
        final TestWorkerPool pool;

        PlanCapacityWorkers(int workers) {
            pool = new TestWorkerPool("plan-capacity", workers, Metrics.DISABLED, WorkerPoolMode.FIBER_HOST);
            try {
                WorkerPoolUtils.setupQueryJobs(pool, engine, true);
                pool.start(LOG);
            } catch (Throwable th) {
                pool.halt();
                throw th;
            }
        }

        @Override
        public void close() {
            pool.halt();
        }

        /**
         * The query tasks the workers' runtime launched so far.
         */
        long getLaunches() {
            return pool.getFiberRuntime().getLaunchCount(LaunchResult.LAUNCHED);
        }
    }

    /**
     * {@code support_echo(v)} of a SYMBOL: its keys and dictionary are its argument's.
     */
    protected static final class SupportSourceEchoSymbol extends SymbolFunction implements UnaryFunction {
        final SymbolFunction arg;

        SupportSourceEchoSymbol(SymbolFunction arg) {
            this.arg = arg;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public int getInt(Record rec) {
            return arg.getInt(rec);
        }

        @Override
        public String getName() {
            return "support_echo";
        }

        @Override
        public @Nullable StaticSymbolTable getStaticSymbolTable() {
            return null;
        }

        @Override
        public CharSequence getSymbol(Record rec) {
            return arg.getSymbol(rec);
        }

        @Override
        public CharSequence getSymbolB(Record rec) {
            return arg.getSymbolB(rec);
        }

        @Override
        public boolean isSymbolTableStatic() {
            return false;
        }

        @Override
        public @Nullable SymbolTable newSymbolTable() {
            return arg.newSymbolTable();
        }

        @Override
        public boolean supportsKeyValueAccess() {
            return arg.supportsKeyValueAccess();
        }

        @Override
        public CharSequence valueBOf(int key) {
            return arg.valueBOf(key);
        }

        @Override
        public CharSequence valueOf(int key) {
            return arg.valueOf(key);
        }
    }

    /**
     * Records each read it checks, one line each, and denies those of table {@code l} and of its view {@code lv} while
     * {@link #isDenied} is set.
     */
    protected static final class CorrectReadRecorder extends AllowAllSecurityContext {
        final StringSink authorized = new StringSink();
        boolean isDenied;

        @Override
        public void authorizeSelect(ViewDefinition viewDefinition) {
            check("view " + viewDefinition.getViewToken().getTableName());
        }

        @Override
        public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
            check(tableToken.getTableName() + ' ' + columnNames);
        }

        @Override
        public void authorizeSelectOnAnyColumn(TableToken tableToken) {
            check(tableToken.getTableName() + " any");
        }

        void check(String read) {
            authorized.put("\nselect ").put(read);
            if (isDenied && (read.startsWith("l ") || read.startsWith("view lv"))) {
                throw CairoException.authorization().put("permission denied [read=").put(read).put(']');
            }
        }
    }

    /**
     * Writes ten times the ids of its input, its column 1, into a column of its own.
     */
    protected static class BufferOwnerTimesTen extends RowCountOperator {
        @Override
        public Progress execute(BatchView input, BatchView output) {
            final ColumnBuffer values = output.getBuffer(0, ColumnType.LONG);
            values.clear();
            final ColumnView ids = input.getColumn(1);
            for (int row = 0, n = input.getRowCount(); row < n; row++) {
                values.appendLong(10 * Unsafe.getLong(ids.getDataAddress() + ids.physicalRow(row) * Long.BYTES));
            }
            values.publish(output.getColumn(0), null);
            output.setRowCount(input.getRowCount());
            return Progress.NEED_INPUT;
        }

        @Override
        public int getColumnCount() {
            return 1;
        }
    }

    /**
     * {@code support_dynamic_symbol(s)}: a SYMBOL of its argument's text, with a dictionary of its own that it fills as
     * it meets each text, and no key access: it has no static table, and its keys are those it minted.
     */
    protected static final class SupportSourceDynamicSymbolFactory implements HostFunctionFactory {
        @Override
        public int getResultType(IntList argTypes) {
            return ColumnType.SYMBOL;
        }

        @Override
        public String getSignature() {
            return "support_dynamic_symbol(S)";
        }

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext context) {
            final Function arg = args.getQuick(0);
            return new SymbolFunction() {
                private final ObjList<String> texts = new ObjList<>();
                private final io.questdb.std.CharSequenceIntHashMap keys = new io.questdb.std.CharSequenceIntHashMap();

                @Override
                public void close() {
                    arg.close();
                }

                @Override
                public int getInt(Record rec) {
                    final CharSequence text = arg.getStrA(rec);
                    if (text == null) {
                        return SymbolTable.VALUE_IS_NULL;
                    }
                    final int index = keys.keyIndex(text);
                    if (index < 0) {
                        return keys.valueAt(index);
                    }
                    final String value = text.toString();
                    keys.putAt(index, value, texts.size());
                    texts.add(value);
                    return texts.size() - 1;
                }

                @Override
                public CharSequence getSymbol(Record rec) {
                    return arg.getStrA(rec);
                }

                @Override
                public CharSequence getSymbolB(Record rec) {
                    return arg.getStrB(rec);
                }

                @Override
                public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
                    arg.init(symbolTableSource, executionContext);
                }

                @Override
                public boolean isSymbolTableStatic() {
                    return false;
                }

                @Override
                public CharSequence valueBOf(int key) {
                    return valueOf(key);
                }

                @Override
                public CharSequence valueOf(int key) {
                    return key == SymbolTable.VALUE_IS_NULL ? null : texts.getQuick(key);
                }
            };
        }
    }

    /**
     * The cursor of {@code support_rows}: the rows of a legacy cursor, which fails and, under a task-wait sink, waits
     * as its hooks say. A call that waits returns its outcome when it runs again, as a legacy cursor's does.
     */
    protected static final class SupportSourceCursor implements NoRandomAccessRecordCursor {
        final SupportSourceHooks hooks;
        RecordCursor base;
        boolean hasRow;
        boolean isRead;
        long pausedRow;
        long row;

        SupportSourceCursor(SupportSourceHooks hooks) {
            this.hooks = hooks;
        }

        @Override
        public void close() {
            base = Misc.free(base);
        }

        @Override
        public Record getRecord() {
            final Record record = base.getRecord();
            return hooks.recordWrapper != null ? hooks.recordWrapper.apply(record) : record;
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return base.getSymbolTable(columnIndex);
        }

        @Override
        public boolean hasNext() {
            if (!isRead) {
                hasRow = base.hasNext();
                isRead = true;
                if (hasRow) {
                    hooks.rows.incrementAndGet();
                    if (++row == hooks.failingRow) {
                        isRead = false;
                        throw CairoException.nonCritical().put("support_rows fails at row ").put(row);
                    }
                }
            }
            final long period = hooks.pausePeriod;
            if (hasRow && period > 0 && row % period == 0 && row != pausedRow && TaskWait.current() != null) {
                pausedRow = row;
                hooks.waits.incrementAndGet();
                throw deferredWait(hooks.wakes);
            }
            isRead = false;
            return hasRow;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return base.newSymbolTable(columnIndex);
        }

        @Override
        public long preComputedStateSize() {
            return base.preComputedStateSize();
        }

        @Override
        public long size() {
            return base.size();
        }

        @Override
        public void toTop() {
            base.toTop();
            isRead = false;
            pausedRow = 0;
            row = 0;
        }

        void of(RecordCursor base) {
            this.base = base;
            isRead = false;
            pausedRow = 0;
            row = 0;
        }
    }

    /**
     * The factory of {@code support_rows(sql)}, which implements neither batch provider interface: its cursor reads the
     * rows of a legacy factory of {@code sql}, which it owns.
     */
    protected static final class SupportSourceFactory implements RecordCursorFactory {
        final RecordCursorFactory base;
        final SupportSourceCursor cursor;
        final SupportSourceHooks hooks;
        boolean hasPausedOpen;

        SupportSourceFactory(RecordCursorFactory base, SupportSourceHooks hooks) {
            this.base = base;
            this.hooks = hooks;
            this.cursor = new SupportSourceCursor(hooks);
            hooks.instances.incrementAndGet();
        }

        @Override
        public void close() {
            hooks.closes.incrementAndGet();
            base.close();
            if (hooks.onClose != null) {
                hooks.onClose.run();
            }
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
            if (hooks.isOpenPaused && !hasPausedOpen && TaskWait.current() != null) {
                hasPausedOpen = true;
                hooks.waits.incrementAndGet();
                throw deferredWait(hooks.wakes);
            }
            hasPausedOpen = false;
            if (hooks.isOpenFailing) {
                throw CairoException.nonCritical().put("support_rows cannot open");
            }
            hooks.opens.incrementAndGet();
            cursor.of(base.getCursor(executionContext));
            return cursor;
        }

        @Override
        public RecordMetadata getMetadata() {
            if (hooks.onMetadata != null) {
                hooks.onMetadata.run();
            }
            return base.getMetadata();
        }

        @Override
        public int getScanDirection() {
            return base.getScanDirection();
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.type("support_rows");
        }
    }

    /**
     * Sees a worker run a task that merges what drivers found, and cancels the query there with {@code isCancelling}. The
     * owner of the tasks runs every task that no worker has started, so on a busy runtime it would run all of them
     * itself: in its first task it waits until a worker has run one, which a guard ends after 10 seconds.
     */
    protected static final class MergeWorkerProbe implements BatchTestHooks.MergeObserver {
        final AtomicBoolean hasWorkerMerged = new AtomicBoolean();
        final boolean isCancelling;
        final AtomicBoolean isGuardFired = new AtomicBoolean();
        final Thread owner = Thread.currentThread();
        final CountDownLatch workerMerged = new CountDownLatch(1);

        MergeWorkerProbe(boolean isCancelling) {
            this.isCancelling = isCancelling;
        }

        @Override
        public void onMerge(RecordMetadata build, int task, int tasks) {
            if (Thread.currentThread() != owner) {
                if (!hasWorkerMerged.getAndSet(true)) {
                    workerMerged.countDown();
                    if (isCancelling) {
                        throw CairoException.queryCancelled(-1);
                    }
                }
            } else if (workerMerged.getCount() > 0) {
                awaitGuarded(workerMerged, isGuardFired);
                // a guard that fired lets the owner's later tasks go on
                workerMerged.countDown();
            }
        }

        boolean hasWorkerMerged() {
            return hasWorkerMerged.get();
        }

        boolean isGuardFired() {
            return isGuardFired.get();
        }
    }

    /**
     * What the cursors of {@code support_rows} do, and what they and their factories did.
     */
    protected static final class SupportSourceHooks {
        final AtomicInteger closes = new AtomicInteger();
        final AtomicInteger instances = new AtomicInteger();
        final AtomicInteger opens = new AtomicInteger();
        final AtomicLong rows = new AtomicLong();
        final AtomicInteger waits = new AtomicInteger();
        final ConcurrentLinkedQueue<Runnable> wakes = new ConcurrentLinkedQueue<>();
        // the row at which a read fails, or -1
        volatile long failingRow = -1;
        volatile boolean isOpenFailing;
        // whether an open under a task-wait sink waits once before it opens its cursor
        volatile boolean isOpenPaused;
        // a read under a task-wait sink waits once at each row that is a multiple of it, or 0
        volatile long pausePeriod;
        // The legacy factory wraps each input row in this many RECORD columns.
        int recordDepth;
        UnaryOperator<Record> recordWrapper;
        Runnable onClose;
        Runnable onMetadata;
        // A sub-query shares its caller's query registration and memory tracker.
        boolean useSubqueryPlan;
    }

    /**
     * Holds the evaluation of {@code test_latched_counter()} for each row whose id is in {@code [heldLo, heldHi)}, the
     * rows of the first morsel a parallel scan delivers, until a row whose id is in {@code [releaseLo, releaseHi)} has
     * been evaluated, so a later morsel finishes first. A guard releases the hold after ten seconds and records it.
     * With {@code failingId}, the row with that id fails.
     */
    /**
     * Two failing rows of the delivery table in different morsels of 64 rows. Of rows 36, 100 and so on, one a morsel
     * up to the one before row {@code lateId}'s, the first that a driver reads holds that driver, then fails as well.
     * With {@code isEarlyAfterLate} any driver can hold it, the consumer's included, and it fails once row
     * {@code lateId} failed. Otherwise only a driver other than the constructing consumer holds it, while the consumer,
     * which helps the drivers, waits at each such row until one does, so it cannot read them all first; row
     * {@code lateId} fails once it is held, and it is released by {@link #stopFailing}, after which no row fails, in
     * any execution of a factory compiled with the callback. A guard of 10 seconds bounds each hold.
     */
    protected static final class CompetingFailures implements TestLatchedCounterFunctionFactory.Callback {
        final Thread consumer = Thread.currentThread();
        final CountDownLatch earlyHeld = new CountDownLatch(1);
        final CountDownLatch earlyRelease;
        final AtomicLong heldId = new AtomicLong(-1);
        final boolean isEarlyAfterLate;
        final AtomicBoolean isGuardFired = new AtomicBoolean();
        final CountDownLatch lateFailed = new CountDownLatch(1);
        final long lateId;
        volatile boolean isFailing = true;

        CompetingFailures(long lateId, boolean isEarlyAfterLate) {
            this.lateId = lateId;
            this.isEarlyAfterLate = isEarlyAfterLate;
            earlyRelease = isEarlyAfterLate ? lateFailed : new CountDownLatch(1);
            TestLatchedCounterFunctionFactory.reset(this);
        }

        @Override
        public boolean canReadAhead() {
            return true;
        }

        @Override
        public boolean onGet(Record rec, int count) {
            final long id = rec.getLong(0);
            if (!isFailing) {
                return true;
            }
            if (id == lateId) {
                if (!isEarlyAfterLate) {
                    awaitGuarded(earlyHeld, isGuardFired);
                }
                lateFailed.countDown();
                throw CairoException.nonCritical().put("fails at ").put(id);
            }
            if (id < lateId - 64 && id % 64 == 36) {
                if (!isEarlyAfterLate && Thread.currentThread() == consumer) {
                    awaitGuarded(earlyHeld, isGuardFired);
                    // a guard that fired lets the consumer's later rows go on
                    earlyHeld.countDown();
                } else if (heldId.compareAndSet(-1, id)) {
                    earlyHeld.countDown();
                    awaitGuarded(earlyRelease, isGuardFired);
                    throw CairoException.nonCritical().put("fails at ").put(id);
                }
            }
            return true;
        }

        /**
         * The early row that held its driver and failed, or -1.
         */
        long heldId() {
            return heldId.get();
        }

        boolean isGuardFired() {
            return isGuardFired.get();
        }

        void stopFailing() {
            isFailing = false;
            earlyRelease.countDown();
        }
    }

    protected static final class MorselHold implements TestLatchedCounterFunctionFactory.Callback {
        final long failingId;
        final long heldHi;
        final long heldLo;
        final AtomicBoolean hasWaited = new AtomicBoolean();
        final AtomicBoolean isGuardFired = new AtomicBoolean();
        final CountDownLatch release = new CountDownLatch(1);
        final long releaseHi;
        final long releaseLo;

        MorselHold(long heldLo, long heldHi, long releaseLo, long releaseHi) {
            this(heldLo, heldHi, releaseLo, releaseHi, -1);
        }

        MorselHold(long heldLo, long heldHi, long releaseLo, long releaseHi, long failingId) {
            this.heldLo = heldLo;
            this.heldHi = heldHi;
            this.releaseLo = releaseLo;
            this.releaseHi = releaseHi;
            this.failingId = failingId;
            TestLatchedCounterFunctionFactory.reset(this);
        }

        @Override
        public boolean canReadAhead() {
            return true;
        }

        @Override
        public boolean onGet(Record rec, int count) {
            final long id = rec.getLong(0);
            if (id >= releaseLo && id < releaseHi) {
                release.countDown();
            } else if (id >= heldLo && id < heldHi && release.getCount() > 0 && hasWaited.compareAndSet(false, true)) {
                try {
                    if (!release.await(10, TimeUnit.SECONDS)) {
                        isGuardFired.set(true);
                        release.countDown();
                    }
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                }
            }
            if (id == failingId) {
                throw CairoException.nonCritical().put("fails at ").put(id);
            }
            return true;
        }

        boolean isGuardFired() {
            return isGuardFired.get();
        }
    }

    /**
     * A files facade that refuses to open the files {@link #isRefused} names, as the table readers open them, and as the
     * explicit reads of a scan open column files: past the page cache, or through it outside the descriptor cache, which
     * the writers open the directories they sync through as well.
     */
    protected abstract static class RefusedOpens extends TestFilesFacadeImpl {
        @Override
        public long openRO(LPSZ name) {
            return isRefused(name) ? -1 : super.openRO(name);
        }

        @Override
        public long openRODirect(LPSZ name) {
            return isRefused(name) ? -1 : super.openRODirect(name);
        }

        @Override
        public long openRONoCache(LPSZ name) {
            return isColumnFile(name) && isRefused(name) ? -1 : super.openRONoCache(name);
        }

        static boolean isColumnFile(LPSZ name) {
            return Utf8s.endsWithAscii(name, ".d") || Utf8s.endsWithAscii(name, ".i");
        }

        abstract boolean isRefused(LPSZ name);
    }

    protected static class RowCountOperator implements BatchOperator {
        @Override
        public void close() {
        }

        @Override
        public Progress execute(BatchView input, BatchView output) {
            output.setRowCount(input.getRowCount());
            return Progress.NEED_INPUT;
        }

        @Override
        public Progress finish(BatchView output) {
            output.setRowCount(0);
            return Progress.FINISHED;
        }

        @Override
        public int getColumnCount() {
            return 0;
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            throw new AssertionError();
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            throw new AssertionError();
        }

        @Override
        public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) {
        }

        @Override
        public @Nullable Throwable release(@Nullable Throwable failure) {
            return failure;
        }
    }

    protected static final class ParquetReadCounts extends DefaultTestCairoConfiguration {
        final AtomicLong fullBytes = new AtomicLong();
        final AtomicLong selectedFrames = new AtomicLong();
        final AtomicLong selectedRows = new AtomicLong();
        private final int rowGroupSize;

        ParquetReadCounts(String root) {
            this(root, 4096);
        }

        ParquetReadCounts(String root, int rowGroupSize) {
            super(root);
            this.rowGroupSize = rowGroupSize;
        }

        @Override
        public int getPartitionEncoderParquetCompressionCodec() {
            // see keepWideFileValues
            return isExplicitRead() ? ParquetCompression.COMPRESSION_UNCOMPRESSED : super.getPartitionEncoderParquetCompressionCodec();
        }

        @Override
        public int getPartitionEncoderParquetRowGroupSize() {
            return rowGroupSize;
        }

        @Override
        public ParquetPartitionDecoder newParquetPartitionDecoder() {
            return new ParquetPartitionDecoder() {
                @Override
                public int decodeRowGroup(RowGroupBuffers buffers, DirectIntList columns, int group, int lo, int hi) {
                    final int n = super.decodeRowGroup(buffers, columns, group, lo, hi);
                    fullBytes.addAndGet(buffers.sumChunkBytes(0, (int) (columns.size() / 2)));
                    return n;
                }

                @Override
                public void decodeRowGroupPacked(RowGroupBuffers buffers, int offset, DirectIntList columns, int group, int lo, int hi,
                                                 long rows, long count, boolean isCopyingVarchars, @Nullable ParquetDecodeProgress progress,
                                                 boolean allowBorrowedData) {
                    super.decodeRowGroupPacked(buffers, offset, columns, group, lo, hi, rows, count, isCopyingVarchars, progress, allowBorrowedData);
                    selectedFrames.incrementAndGet();
                    selectedRows.addAndGet(count);
                }

                @Override
                public void decodeRowGroupWithRowFilterFillNulls(RowGroupBuffers buffers, int offset, DirectIntList columns,
                                                                 int group, int lo, int hi, long rows, long count) {
                    super.decodeRowGroupWithRowFilterFillNulls(buffers, offset, columns, group, lo, hi, rows, count);
                    selectedFrames.incrementAndGet();
                    selectedRows.addAndGet(count);
                }
            };
        }

        void clearCounts() {
            fullBytes.set(0);
            selectedFrames.set(0);
            selectedRows.set(0);
        }
    }

    /**
     * The hold of a row that a driver evaluates on its own fiber, until a release, for a row hook whose test needs the
     * consumer free while a worker holds: the consumer, which helps the drivers, is the one thread that starts builds
     * and decides their failures. It never holds, and waits at the rows it evaluates until a worker holds, so it cannot
     * evaluate every row before a worker does. A guard ends either wait after 10 seconds.
     */
    protected static final class WorkerHold {
        final CountDownLatch held = new CountDownLatch(1);
        final AtomicBoolean isGuardFired = new AtomicBoolean();
        final AtomicBoolean isHeld = new AtomicBoolean();
        final CountDownLatch release;

        WorkerHold(CountDownLatch release) {
            this.release = release;
        }

        /**
         * Holds the calling row when it is the first that a driver evaluates on its own fiber, and tells whether it
         * did, once the release came.
         */
        boolean hold() {
            if (TaskWait.current() != TaskWait.currentTaskSink()) {
                awaitGuarded(held, isGuardFired);
                // a guard that fired lets the consumer's later rows go on
                held.countDown();
                return false;
            }
            if (isHeld.compareAndSet(false, true)) {
                held.countDown();
                awaitGuarded(release, isGuardFired);
                return true;
            }
            return false;
        }

        boolean isGuardFired() {
            return isGuardFired.get();
        }

        boolean isHeld() {
            return isHeld.get();
        }
    }

    protected static final class SupportSourceRowsFactory implements TestUtils.CursorFunctionFactory {
        final SupportSourceHooks hooks;

        SupportSourceRowsFactory(SupportSourceHooks hooks) {
            this.hooks = hooks;
        }

        @Override
        public String getSignature() {
            return "support_rows(s)";
        }

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext context)
                throws SqlException {
            final CharSequence sql = args.getQuick(0).getStrA(null);
            RecordCursorFactory base;
            try (SqlCompiler compiler = context.getCairoEngine().getSqlCompiler(); SqlExecutionContext legacy = TestUtils.createSqlExecutionCtx(context.getCairoEngine())) {
                legacy.setQueryEngine(QueryEngine.LEGACY);
                base = hooks.useSubqueryPlan
                        ? compiler.generateSelectWithRetries(compiler.generateExecutionModel(sql, legacy).getQueryModel(), legacy, false)
                        : compiler.compile(sql, legacy).getRecordCursorFactory();
            }
            for (int i = 0; i < hooks.recordDepth; i++) {
                base = new RecordAsAFieldRecordCursorFactory(base, "r");
            }
            return new CursorFunction(new SupportSourceFactory(base, hooks));
        }
    }

    /**
     * A circuit breaker that a probe checks: when the owner thread checks it from within every one of {@code methods} of
     * {@code className}, it holds the owner until a worker thread checked it from within them too.
     */
    protected static final class ProbeWitness extends AtomicBooleanCircuitBreaker {
        final String className;
        final String[] methods;
        final Thread owner = Thread.currentThread();
        final CountDownLatch workerRun = new CountDownLatch(1);

        ProbeWitness(CairoEngine engine, String className, String... methods) {
            super(engine);
            this.className = className;
            this.methods = methods;
        }

        @Override
        public int getState(long millis, long fd) {
            observeCheck();
            return super.getState(millis, fd);
        }

        @Override
        public void statefulThrowExceptionIfTrippedTimeThrottled() {
            observeCheck();
            super.statefulThrowExceptionIfTrippedTimeThrottled();
        }

        private void observeCheck() {
            if (isInProbe()) {
                if (Thread.currentThread() != owner) {
                    workerRun.countDown();
                } else {
                    try {
                        workerRun.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        throw new AssertionError(e);
                    }
                }
            }
        }

        boolean hasWorkerRun() {
            return workerRun.getCount() == 0;
        }

        boolean isInProbe() {
            for (String method : methods) {
                if (!StackWalker.getInstance().walk(frames -> frames.anyMatch(f -> f.getClassName().equals(className)
                        && f.getMethodName().equals(method)))) {
                    return false;
                }
            }
            return true;
        }
    }

    /**
     * A breaker that fails a check made on another thread than the query's: a task of its own checks a breaker of its own.
     */
    protected static final class OwnerBreaker extends NetworkSqlExecutionCircuitBreaker {
        final Thread ownerThread;

        OwnerBreaker(CairoEngine engine, SqlExecutionCircuitBreakerConfiguration configuration, Thread ownerThread) {
            super(engine, configuration);
            this.ownerThread = ownerThread;
        }

        @Override
        public void statefulThrowExceptionIfTripped() {
            Assert.assertSame(ownerThread, Thread.currentThread());
            super.statefulThrowExceptionIfTripped();
        }

        @Override
        public void statefulThrowExceptionIfTrippedNoThrottle() {
            Assert.assertSame(ownerThread, Thread.currentThread());
            super.statefulThrowExceptionIfTrippedNoThrottle();
        }

        @Override
        public void statefulThrowExceptionIfTrippedTimeThrottled() {
            Assert.assertSame(ownerThread, Thread.currentThread());
            super.statefulThrowExceptionIfTrippedTimeThrottled();
        }
    }

    @FunctionalInterface
    protected interface TaskWaitArmingConsumer {
        void accept(ResultBatch result) throws Exception;
    }

    @FunctionalInterface
    protected interface TrackerHook {
        void run(MemoryTracker tracker) throws Exception;
    }

    /**
     * {@code support_echo(v)}: returns its argument, and fails at the LONG 1013. It has no batch kernel.
     */
    protected static final class SupportSourceEcho extends SelectedFunction implements UnaryFunction {
        final Function arg;

        SupportSourceEcho(Function arg) {
            this.arg = arg;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public long getLong(Record rec) {
            final long value = arg.getLong(rec);
            if (value == 1_013 && ColumnType.tagOf(arg.getType()) == ColumnType.LONG) {
                throw CairoException.nonCritical().put("support_echo fails at 1013");
            }
            return value;
        }

        @Override
        public String getName() {
            return "support_echo";
        }

        @Override
        public RecordCursorFactory getRecordCursorFactory() {
            return arg.getRecordCursorFactory();
        }

        @Override
        public int getType() {
            return arg.getType();
        }

        @Override
        protected Function select(Record record) {
            return arg;
        }
    }

    protected static final class SupportSourceEchoFactory implements HostFunctionFactory {
        final String signature;

        SupportSourceEchoFactory(String type) {
            this.signature = "support_echo(" + type + ")";
        }

        @Override
        public int getResultType(IntList argTypes) {
            return argTypes.getQuick(0);
        }

        @Override
        public String getSignature() {
            return signature;
        }

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext context) {
            final Function arg = args.getQuick(0);
            return arg instanceof SymbolFunction symbol ? new SupportSourceEchoSymbol(symbol) : new SupportSourceEcho(arg);
        }
    }

    /**
     * The nanosecond clock of an engine whose stepping consumer reads, each time, a second after its last read, so
     * each driver step it helps yields at its first batch, see {@code DriverSegment.isYieldDue}; other threads read
     * the time.
     */
    protected static final class SteppedClock implements NanosecondClock {
        final AtomicLong skew = new AtomicLong();
        volatile @Nullable Thread consumer;

        @Override
        public long getTicks() {
            return System.nanoTime() + (Thread.currentThread() == consumer ? skew.addAndGet(1_000_000_000L) : skew.get());
        }

        /**
         * The configuration {@code delegate} with this clock as its nanosecond clock.
         */
        CairoConfiguration configuration(CairoConfiguration delegate) {
            return new CairoConfigurationWrapper(delegate) {
                @Override
                public NanosecondClock getNanosecondClock() {
                    return SteppedClock.this;
                }
            };
        }

        /**
         * Makes {@code consumer} step until the next call, or no thread with null.
         */
        void step(@Nullable Thread consumer) {
            this.consumer = consumer;
        }
    }

    protected static final class SupportSourceRecord extends RecordFunction implements UnaryFunction {
        final Function arg;
        final RecordMetadata fields;
        final Record nested = new Record() {
            @Override
            public int getInt(int col) {
                return arg.getInt(outer);
            }
        };
        Record outer;

        SupportSourceRecord(Function arg, RecordMetadata fields) {
            this.arg = arg;
            this.fields = fields;
        }

        @Override
        public FunctionExtension extendedOps() {
            return this;
        }

        @Override
        public Function getArg() {
            return arg;
        }

        @Override
        public int getArrayLength() {
            throw new UnsupportedOperationException();
        }

        @Override
        public RecordMetadata getMetadata() {
            return fields;
        }

        @Override
        public Record getRecord(Record rec) {
            outer = rec;
            return nested;
        }

        @Override
        public CharSequence getStrA(Record rec, int arrayIndex) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CharSequence getStrB(Record rec, int arrayIndex) {
            throw new UnsupportedOperationException();
        }

        @Override
        public int getStrLen(Record rec, int arrayIndex) {
            throw new UnsupportedOperationException();
        }
    }

    /**
     * {@code support_record(i)}: a RECORD of one INT field {@code v}, the argument.
     */
    protected static final class SupportSourceRecordFactory implements HostFunctionFactory {
        @Override
        public int getResultType(IntList argTypes) {
            return ColumnType.RECORD;
        }

        @Override
        public String getSignature() {
            return "support_record(I)";
        }

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext context) {
            final Function arg = args.getQuick(0);
            final GenericRecordMetadata fields = new GenericRecordMetadata();
            fields.add(new TableColumnMetadata("v", ColumnType.INT));
            return new SupportSourceRecord(arg, fields);
        }
    }

    /**
     * {@code support_regclass(i)}: a regclass of the argument's value.
     */
    protected static final class SupportSourceRegClassFactory implements HostFunctionFactory {
        @Override
        public int getResultType(IntList argTypes) {
            return ColumnType.REGCLASS;
        }

        @Override
        public String getSignature() {
            return "support_regclass(I)";
        }

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext context) {
            final Function arg = args.getQuick(0);
            return new SelectedFunction() {
                @Override
                public void close() {
                    arg.close();
                }

                @Override
                public RecordCursorFactory getRecordCursorFactory() {
                    throw new UnsupportedOperationException();
                }

                @Override
                public int getType() {
                    return ColumnType.REGCLASS;
                }

                @Override
                public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
                    arg.init(symbolTableSource, executionContext);
                }

                @Override
                protected Function select(Record record) {
                    return arg;
                }
            };
        }
    }

    /**
     * {@code support_text_array(i)}: the text[] {@code {i,b}}, NULL for a NULL argument.
     */
    protected static final class SupportSourceTextArrayFactory implements HostFunctionFactory {
        @Override
        public int getResultType(IntList argTypes) {
            return ColumnType.ARRAY_STRING;
        }

        @Override
        public String getSignature() {
            return "support_text_array(I)";
        }

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext context) {
            final Function arg = args.getQuick(0);
            final StringSink a = new StringSink();
            final StringSink b = new StringSink();
            return new StrArrayFunction() {
                @Override
                public void close() {
                    arg.close();
                }

                @Override
                public FunctionExtension extendedOps() {
                    return this;
                }

                @Override
                public int getArrayLength() {
                    return 2;
                }

                @Override
                public Record getRecord(Record rec) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public CharSequence getStrA(Record rec) {
                    return text(rec, a);
                }

                @Override
                public CharSequence getStrA(Record rec, int arrayIndex) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public CharSequence getStrB(Record rec) {
                    return text(rec, b);
                }

                @Override
                public CharSequence getStrB(Record rec, int arrayIndex) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public int getStrLen(Record rec) {
                    final CharSequence text = text(rec, a);
                    return text == null ? TableUtils.NULL_LEN : text.length();
                }

                @Override
                public int getStrLen(Record rec, int arrayIndex) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
                    arg.init(symbolTableSource, executionContext);
                }

                private @Nullable CharSequence text(Record rec, StringSink sink) {
                    final int value = arg.getInt(rec);
                    if (value == Numbers.INT_NULL) {
                        return null;
                    }
                    sink.clear();
                    sink.put('{').put(value).put(",b}");
                    return sink;
                }
            };
        }
    }

    /**
     * The rows of a cursor, in whose {@code columns} an infinity, which is NULL, reads as NaN.
     */
    protected static final class NullDoubleCursor extends DelegatingRecord implements NoRandomAccessRecordCursor {
        final IntHashSet columns;
        final RecordCursor cursor;

        NullDoubleCursor(RecordCursor cursor, IntHashSet columns) {
            this.base = cursor.getRecord();
            this.columns = columns;
            this.cursor = cursor;
        }

        @Override
        public void close() {
            cursor.close();
        }

        @Override
        public double getDouble(int col) {
            final double value = base.getDouble(col);
            return Numbers.isNull(value) && columns.contains(col) ? Double.NaN : value;
        }

        @Override
        public Record getRecord() {
            return this;
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return cursor.getSymbolTable(columnIndex);
        }

        @Override
        public boolean hasNext() {
            return cursor.hasNext();
        }

        @Override
        public long preComputedStateSize() {
            return cursor.preComputedStateSize();
        }

        @Override
        public long size() {
            return cursor.size();
        }

        @Override
        public void toTop() {
            cursor.toTop();
        }
    }

    /**
     * {@code support_text_length(a)}: the length of the text of a text[].
     */
    protected static final class SupportSourceTextLengthFactory implements HostFunctionFactory {
        @Override
        public int getResultType(IntList argTypes) {
            return ColumnType.INT;
        }

        @Override
        public String getSignature() {
            return "support_text_length(W)";
        }

        @Override
        public Function newInstance(int position, ObjList<Function> args, IntList argPositions, CairoConfiguration configuration, SqlExecutionContext context) {
            final Function arg = args.getQuick(0);
            return new IntFunction() {
                @Override
                public void close() {
                    arg.close();
                }

                @Override
                public int getInt(Record rec) {
                    return arg.getStrLen(rec);
                }

                @Override
                public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
                    arg.init(symbolTableSource, executionContext);
                }
            };
        }
    }

    /**
     * A wait that fires as it is armed, after it ran {@code onArm}.
     */
    protected static final class WokenWait extends TaskWait {
        final Runnable onArm;

        WokenWait(Runnable onArm) {
            this.onArm = onArm;
        }

        @Override
        public void arm(Runnable wake) {
            onArm.run();
            wake.run();
        }

        @Override
        public void close() {
        }

        @Override
        public int getReason() {
            return FiberWaitCoordinator.REASON_PROGRESS;
        }
    }
}
