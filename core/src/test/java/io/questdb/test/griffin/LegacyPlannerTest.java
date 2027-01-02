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

package io.questdb.test.griffin;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.file.BlockFileReader;
import io.questdb.cairo.pool.SqlCompilerPool;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.OperationFuture;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.TableMetadata;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.griffin.BatchCallback;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.EmptyRecordMetadata;
import io.questdb.griffin.LegacyPlanner;
import io.questdb.griffin.LegacySqlCompiler;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlCompilerFactory;
import io.questdb.griffin.SqlCompilerFactoryImpl;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.ops.Operation;
import io.questdb.griffin.engine.table.CoveringIndexRecordCursorFactory;
import io.questdb.legacy.griffin.FunctionParser;
import io.questdb.legacy.griffin.LegacyPlannerImpl;
import io.questdb.legacy.griffin.SqlOptimiser;
import io.questdb.legacy.griffin.SqlUtil;
import io.questdb.legacy.griffin.model.IQueryModel;
import io.questdb.legacy.griffin.model.QueryModel;
import io.questdb.mp.SOCountDownLatch;
import io.questdb.std.Chars;
import io.questdb.std.IntHashSet;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.FaultInjectedException;
import io.questdb.test.tools.FaultInjectingConfiguration;
import io.questdb.test.tools.FaultInjectingConfiguration.FaultMethod;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.File;
import java.lang.ref.WeakReference;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

public class LegacyPlannerTest extends AbstractCairoTest {
    private static final String LEGACY_PLAN = """
            QUERY PLAN
            VirtualRecord
              functions: [x+1]
                SelectedRecord
                    Hash Join Light
                      condition: u.v=t.x
                        PageFrame
                            Row forward scan
                            Frame forward scan on: t
                        Hash
                            PageFrame
                                Row forward scan
                                Frame forward scan on: u
            """;
    private static final CountingSqlCompilerFactory COMPILER_FACTORY = new CountingSqlCompilerFactory();
    private static final Set<String> CONTROL_STATEMENTS = Set.of("catch", "for", "if", "switch", "synchronized", "try", "while");
    private static final String PLAN_SQL = "EXPLAIN SELECT t.x + 1 FROM t JOIN u ON t.x = u.v";
    // Every stability and determinism answer a shared function declares, which the legacy planner reads to plan and to
    // accept materialized view SQL. A changed or new answer changes the legacy planner too, so the legacy planner keeps
    // master's answer or follows the change on purpose, as for each of these:
    // - CursorFunction declares none, where master asked its factory; LegacyCursorFunction asks it.
    // - ScalarSubQueryTimestampFunction reports itself stable, where master asked its factory; the legacy
    //   WhereClauseParser asks the sub-query before wrapping it.
    // - ScalarSubQueryTimestampFunction reports its factory's determinism from the constructor the legacy planner calls.
    // - list() and rnd_bin(lo, hi, nullRate) report themselves non-deterministic, where master reported them
    //   deterministic, so the legacy planner neither streams over them nor accepts them in a materialized view.
    // - IN on SYMBOL, geo_distance_meters and json_extract propagate their arguments' determinism and within-execution
    //   stability.
    // - sleep() reports itself non-deterministic, where master reported it deterministic; the legacy FunctionParser
    //   wraps its CursorFunction in a LegacyCursorFunction, which keeps master's answer.
    private static final String SHARED_FUNCTION_STABILITY = """
            cairo.sql.Function.isNonDeterministic: return isRandom();
            cairo.sql.Function.isStableWithinExecution: return !isNonDeterministic() && !isRandom();
            griffin.engine.functions.BinaryFunction.isNonDeterministic: return getLeft().isNonDeterministic() || getRight().isNonDeterministic();
            griffin.engine.functions.BinaryFunction.isStableWithinExecution: return getLeft().isStableWithinExecution() && getRight().isStableWithinExecution();
            griffin.engine.functions.MultiArgFunction.isNonDeterministic: final ObjList<Function> args = args(); for (int i = 0, n = args.size(); i < n; i++) { final Function function = args.getQuick(i); if (function.isNonDeterministic()) { return true; } } return false;
            griffin.engine.functions.MultiArgFunction.isStableWithinExecution: final ObjList<Function> args = args(); for (int i = 0, n = args.size(); i < n; i++) { if (!args.getQuick(i).isStableWithinExecution()) { return false; } } return true;
            griffin.engine.functions.QuaternaryFunction.isNonDeterministic: return getFunc0().isNonDeterministic() || getFunc1().isNonDeterministic() || getFunc2().isNonDeterministic() || getFunc3().isNonDeterministic();
            griffin.engine.functions.QuaternaryFunction.isStableWithinExecution: return getFunc0().isStableWithinExecution() && getFunc1().isStableWithinExecution() && getFunc2().isStableWithinExecution() && getFunc3().isStableWithinExecution();
            griffin.engine.functions.ScalarSubQueryBoundRefFunction.isStableWithinExecution: return true;
            griffin.engine.functions.ScalarSubQueryTimestampFunction.isNonDeterministic: return isFactoryDeterminismReported && factory.isNonDeterministic();
            griffin.engine.functions.ScalarSubQueryTimestampFunction.isStableWithinExecution: return true;
            griffin.engine.functions.TernaryFunction.isNonDeterministic: return getLeft().isNonDeterministic() || getCenter().isNonDeterministic() || getRight().isNonDeterministic();
            griffin.engine.functions.TernaryFunction.isStableWithinExecution: return getLeft().isStableWithinExecution() && getCenter().isStableWithinExecution() && getRight().isStableWithinExecution();
            griffin.engine.functions.UnaryFunction.isNonDeterministic: return getArg().isNonDeterministic();
            griffin.engine.functions.UnaryFunction.isStableWithinExecution: return getArg().isStableWithinExecution();
            griffin.engine.functions.activity.CancelQueryFunctionFactory$Func.isStableWithinExecution: return false;
            griffin.engine.functions.bind.BinBindVariable.isNonDeterministic: return true;
            griffin.engine.functions.bind.BinBindVariable.isStableWithinExecution: return true;
            griffin.engine.functions.bind.BooleanBindVariable.isNonDeterministic: return true;
            griffin.engine.functions.bind.BooleanBindVariable.isStableWithinExecution: return true;
            griffin.engine.functions.bind.ByteBindVariable.isNonDeterministic: return true;
            griffin.engine.functions.bind.ByteBindVariable.isStableWithinExecution: return true;
            griffin.engine.functions.bind.CharBindVariable.isNonDeterministic: return true;
            griffin.engine.functions.bind.CharBindVariable.isStableWithinExecution: return true;
            griffin.engine.functions.bind.CompiledFilterSymbolBindVariable.isNonDeterministic: return true;
            griffin.engine.functions.bind.CompiledFilterSymbolBindVariable.isStableWithinExecution: return true;
            griffin.engine.functions.bind.CompiledFilterTickBoundBindVariable.isNonDeterministic: return true;
            griffin.engine.functions.bind.CompiledFilterTickBoundBindVariable.isStableWithinExecution: return true;
            griffin.engine.functions.bind.DateBindVariable.isNonDeterministic: return true;
            griffin.engine.functions.bind.DateBindVariable.isStableWithinExecution: return true;
            griffin.engine.functions.bind.DecimalBindVariable.isNonDeterministic: return true;
            griffin.engine.functions.bind.DecimalBindVariable.isStableWithinExecution: return true;
            griffin.engine.functions.bind.DoubleBindVariable.isNonDeterministic: return true;
            griffin.engine.functions.bind.DoubleBindVariable.isStableWithinExecution: return true;
            griffin.engine.functions.bind.FloatBindVariable.isNonDeterministic: return true;
            griffin.engine.functions.bind.FloatBindVariable.isStableWithinExecution: return true;
            griffin.engine.functions.bind.GeoHashBindVariable.isNonDeterministic: return true;
            griffin.engine.functions.bind.GeoHashBindVariable.isStableWithinExecution: return true;
            griffin.engine.functions.bind.IPv4BindVariable.isNonDeterministic: return true;
            griffin.engine.functions.bind.IPv4BindVariable.isStableWithinExecution: return true;
            griffin.engine.functions.bind.IndexedParameterLinkFunction.isNonDeterministic: return true;
            griffin.engine.functions.bind.IndexedParameterLinkFunction.isStableWithinExecution: return true;
            griffin.engine.functions.bind.IntBindVariable.isNonDeterministic: return true;
            griffin.engine.functions.bind.IntBindVariable.isStableWithinExecution: return true;
            griffin.engine.functions.bind.Long256BindVariable.isNonDeterministic: return true;
            griffin.engine.functions.bind.Long256BindVariable.isStableWithinExecution: return true;
            griffin.engine.functions.bind.LongBindVariable.isNonDeterministic: return true;
            griffin.engine.functions.bind.LongBindVariable.isStableWithinExecution: return true;
            griffin.engine.functions.bind.NamedParameterLinkFunction.isNonDeterministic: return true;
            griffin.engine.functions.bind.NamedParameterLinkFunction.isStableWithinExecution: return true;
            griffin.engine.functions.bind.ShortBindVariable.isNonDeterministic: return true;
            griffin.engine.functions.bind.ShortBindVariable.isStableWithinExecution: return true;
            griffin.engine.functions.bind.StrBindVariable.isNonDeterministic: return true;
            griffin.engine.functions.bind.StrBindVariable.isStableWithinExecution: return true;
            griffin.engine.functions.bind.TimestampBindVariable.isNonDeterministic: return true;
            griffin.engine.functions.bind.TimestampBindVariable.isStableWithinExecution: return true;
            griffin.engine.functions.bind.UuidBindVariable.isNonDeterministic: return true;
            griffin.engine.functions.bind.UuidBindVariable.isStableWithinExecution: return true;
            griffin.engine.functions.bind.VarcharBindVariable.isNonDeterministic: return true;
            griffin.engine.functions.bind.VarcharBindVariable.isStableWithinExecution: return true;
            griffin.engine.functions.bool.InSymbolFunctionFactory$Func.isNonDeterministic: if (arg.isNonDeterministic()) { return true; } if (deferredValues != null) { for (int i = 0, n = deferredValues.size(); i < n; i++) { if (deferredValues.getQuick(i).isNonDeterministic()) { return true; } } } return false;
            griffin.engine.functions.bool.InSymbolFunctionFactory$Func.isStableWithinExecution: if (!arg.isStableWithinExecution()) { return false; } if (deferredValues != null) { for (int i = 0, n = deferredValues.size(); i < n; i++) { if (!deferredValues.getQuick(i).isStableWithinExecution()) { return false; } } } return true;
            griffin.engine.functions.date.AbstractDayIntervalFunction.isNonDeterministic: return true;
            griffin.engine.functions.date.NowFunctionFactory$Func.isNonDeterministic: return true;
            griffin.engine.functions.date.NowFunctionFactory$Func.isStableWithinExecution: return true;
            griffin.engine.functions.date.NowNanoFunctionFactory$Func.isNonDeterministic: return true;
            griffin.engine.functions.date.NowNanoFunctionFactory$Func.isStableWithinExecution: return true;
            griffin.engine.functions.date.SleepFunctionFactory$SleepCursorFunction.isNonDeterministic: return true;
            griffin.engine.functions.date.SysdateFunctionFactory$Func.isNonDeterministic: return true;
            griffin.engine.functions.date.SystimestampFunctionFactory$Func.isNonDeterministic: return true;
            griffin.engine.functions.date.TimestampSequenceFunctionFactory$TimestampSequenceFunction.isNonDeterministic: return true;
            griffin.engine.functions.date.TimestampSequenceFunctionFactory$TimestampSequenceFunction.isStableWithinExecution: return false;
            griffin.engine.functions.date.TimestampSequenceFunctionFactory$TimestampSequenceVariableFunction.isNonDeterministic: return true;
            griffin.engine.functions.date.TimestampSequenceFunctionFactory$TimestampSequenceVariableFunction.isStableWithinExecution: return false;
            griffin.engine.functions.date.TimestampShuffleFunctionFactory$TimestampShuffleFunction.isNonDeterministic: return true;
            griffin.engine.functions.geo.GeoDistanceMetersFunctionFactory$ConstPoint1GeoDistanceFunction.isNonDeterministic: return lat2Func.isNonDeterministic() || lon2Func.isNonDeterministic();
            griffin.engine.functions.geo.GeoDistanceMetersFunctionFactory$ConstPoint1GeoDistanceFunction.isStableWithinExecution: return lat2Func.isStableWithinExecution() && lon2Func.isStableWithinExecution();
            griffin.engine.functions.geo.GeoDistanceMetersFunctionFactory$GeoDistanceFunction.isNonDeterministic: return lat1Func.isNonDeterministic() || lon1Func.isNonDeterministic() || lat2Func.isNonDeterministic() || lon2Func.isNonDeterministic();
            griffin.engine.functions.geo.GeoDistanceMetersFunctionFactory$GeoDistanceFunction.isStableWithinExecution: return lat1Func.isStableWithinExecution() && lon1Func.isStableWithinExecution() && lat2Func.isStableWithinExecution() && lon2Func.isStableWithinExecution();
            griffin.engine.functions.groupby.InterpolationGroupByFunction.isNonDeterministic: return wrappedFunction.isNonDeterministic();
            griffin.engine.functions.groupby.InterpolationGroupByFunction.isStableWithinExecution: return wrappedFunction.isStableWithinExecution();
            griffin.engine.functions.json.JsonExtractFunction.isNonDeterministic: return json.isNonDeterministic() || path.isNonDeterministic();
            griffin.engine.functions.json.JsonExtractFunction.isStableWithinExecution: return json.isStableWithinExecution() && path.isStableWithinExecution();
            griffin.engine.functions.rnd.ListFunctionFactory$Func.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndBinCCCFunctionFactory$FixLenFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndBinCCCFunctionFactory$VarLenFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndBinFunctionFactory$FixLenFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndBooleanFunctionFactory$RndFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndByteCCFunctionFactory$RndFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndByteFunctionFactory$RndFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndCharFunctionFactory$RndFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndDateCCCFunctionFactory$Func.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndDateFunctionFactory$Func.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndDecimalFunctionFactory$BaseFunc.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndDoubleArrayFunctionFactory$FixDimLenFunc.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndDoubleArrayFunctionFactory$RndDimLenFunc.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndDoubleCCFunctionFactory$RndFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndDoubleFunctionFactory$RndDoubleFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndFloatCFunctionFactory$RndFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndFloatFunctionFactory$RndFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndGeoHashFunctionFactory$RndByteFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndGeoHashFunctionFactory$RndGeoIntFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndGeoHashFunctionFactory$RndLongFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndGeoHashFunctionFactory$RndShortFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndIPv4CCFunctionFactory$RndFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndIPv4FunctionFactory$RndFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndIntCCFunctionFactory$RndFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndIntFunctionFactory$RndIntFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndIntervalFunctionFactory$RndFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndLogFunctionFactory$TestLogFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndLong256FunctionFactory$RndFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndLong256NFunctionFactory$RndFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndLongCCFunctionFactory$Func.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndLongFunctionFactory$RndLongFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndShortCCFunctionFactory$RndFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndShortFunctionFactory$RndShortFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndStrFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndStrFunctionFactory$FixedFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndStrRndListFunctionFactory$Func.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndStringListFunctionFactory$Func.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndSymbolFunctionFactory$Func.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndSymbolListFunctionFactory$Func.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndSymbolWeightedFunctionFactory$Func.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndSymbolZipfFunctionFactory$Func.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndSymbolZipfNFunctionFactory$Func.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndTimestampFunctionFactory$Func.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndUuidCCFunctionFactory$RndFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndUuidFunctionFactory$RndFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndVarcharFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndVarcharFunctionFactory$RndFixedVarcharFunction.isNonDeterministic: return true;
            griffin.engine.functions.rnd.RndVarcharListFunctionFactory$RndVarcharListFunction.isNonDeterministic: return true;
            griffin.engine.functions.table.WaitWalFunction$WithSeqTxn.isStableWithinExecution: return false;
            griffin.engine.functions.table.WaitWalFunction.isNonDeterministic: return true;
            griffin.engine.functions.window.CadenceFunctionFactory$CadenceFunction.isNonDeterministic: return seedMode == SEED_MODE_RANDOM;
            griffin.model.CompiledTickExpression.isNonDeterministic: return true;
            griffin.model.TimestampMonotonicInverter.isNonDeterministic: return true;
            """;
    // only the new planner builds an outer cross join
    private static final Set<String> TYPE_CHECKS_OF_NEW_PLANNER_OBJECTS = Set.of("griffin/engine/join/OuterCrossJoinRecordCursorFactory.java#RightOuterJoinRecord");

    @BeforeClass
    public static void setUpStatic() throws Exception {
        engineFactory = COMPILER_FACTORY.engineFactory();
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testCatalogueFunctionReadAsValueIsUnstableAsOnMaster() throws Exception {
        // A catalogue function reports itself a runtime constant, and its factory is not stable within an execution,
        // so the legacy planner does not stream a SAMPLE BY over a filter that reads it as a value, as master did not.
        // The filter of a table function whose factory is stable streams, see testSubQueryStabilityMatchesMaster().
        assertMemoryLeak(() -> {
            execute("CREATE TABLE si (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO si VALUES ('2024-01-01T11:30', 1), ('2024-01-01T12:00', 2), ('2024-01-01T12:10', 4)");
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            assertQuery("SELECT ts, sum(v) FROM si WHERE v::STRING < all_tables() SAMPLE BY 1h")
                    .withPlan("""
                            Encode sort light
                              keys: [ts]
                                Async Group By workers: 1
                                  keys: [ts]
                                  keyFunctions: [timestamp_floor_utc('1h',ts)]
                                  values: [sum(v)]
                                  filter: v::string < cursor\s
                                    all_tables() [state-shared]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: si
                            """)
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tsum
                            2024-01-01T11:00:00.000000Z\t1
                            2024-01-01T12:00:00.000000Z\t6
                            """);
        });
    }

    @Test
    public void testCompileBatch() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            final StringSink log = new StringSink();
            final int compilesBefore = COMPILER_FACTORY.getLegacyCompiles();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final SqlCompiler delegate = ((SqlCompilerPool.C) compiler).getDelegate();
                compiler.compileBatch("""
                        CREATE TABLE b (x INT);
                        INSERT INTO b VALUES (1), (2), (3);
                        SELECT x FROM b WHERE x > 1;
                        """, sqlExecutionContext, new BatchCallback() {
                    @Override
                    public void postCompile(SqlCompiler callbackCompiler, CompiledQuery cq, CharSequence queryText) throws Exception {
                        // the callback gets the compiler it called, never the legacy compiler that compiled for it
                        Assert.assertSame(delegate, callbackCompiler);
                        Assert.assertFalse(cq.isCompiledByLogicalPlanner());
                        log.put('[').put(queryText).put("]\n");
                        switch (cq.getType()) {
                            case CompiledQuery.SELECT -> {
                                try (RecordCursorFactory factory = cq.getRecordCursorFactory()) {
                                    printCursor(factory, log);
                                }
                            }
                            case CompiledQuery.CREATE_TABLE -> {
                                try (Operation op = cq.getOperation(); OperationFuture future = op.execute(sqlExecutionContext, null)) {
                                    future.await();
                                }
                            }
                            default -> {
                                try (OperationFuture future = cq.execute(null)) {
                                    future.await();
                                }
                            }
                        }
                    }

                    @Override
                    public boolean preCompile(SqlCompiler callbackCompiler, CharSequence sqlText) {
                        Assert.assertSame(delegate, callbackCompiler);
                        return true;
                    }
                });
            }
            TestUtils.assertEquals("""
                    [CREATE TABLE b (x INT);]
                    [INSERT INTO b VALUES (1), (2), (3);]
                    [SELECT x FROM b WHERE x > 1;]
                    x
                    2
                    3
                    """, log);
            Assert.assertEquals(compilesBefore + 1, COMPILER_FACTORY.getLegacyCompiles());
        });
    }

    @Test
    public void testCompileBatchTellsThePlannerOfEachStatement() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final StringSink log = new StringSink();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (String isLegacy : new String[]{"false", "true", "false"}) {
                    setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, isLegacy);
                    compiler.compileBatch("SELECT x FROM t; INSERT INTO t (x, ts) VALUES (1, 1);", sqlExecutionContext, new BatchCallback() {
                        @Override
                        public void postCompile(SqlCompiler callbackCompiler, CompiledQuery cq, CharSequence queryText) {
                            log.put(cq.getType()).put(':').put(cq.isCompiledByLogicalPlanner()).put('\n');
                            cq.closeAllButSelect();
                            Misc.free(cq.getRecordCursorFactory());
                        }

                        @Override
                        public boolean preCompile(SqlCompiler callbackCompiler, CharSequence sqlText) {
                            return true;
                        }
                    });
                }
            }
            TestUtils.assertEquals(
                    CompiledQuery.SELECT + ":true\n" + CompiledQuery.INSERT + ":true\n"
                            + CompiledQuery.SELECT + ":false\n" + CompiledQuery.INSERT + ":false\n"
                            + CompiledQuery.SELECT + ":true\n" + CompiledQuery.INSERT + ":true\n",
                    log
            );
        });
    }

    @Test
    public void testCompilerSwitchesPlannerBetweenStatements() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (int i = 0; i < 4; i++) {
                    final boolean isLegacy = i % 2 == 0;
                    setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, Boolean.toString(isLegacy));
                    final int compilesBefore = COMPILER_FACTORY.getLegacyCompiles();
                    try (RecordCursorFactory ignored = compiler.compile("SELECT * FROM t WHERE x > 5", sqlExecutionContext).getRecordCursorFactory()) {
                        Assert.assertEquals(isLegacy ? compilesBefore + 1 : compilesBefore, COMPILER_FACTORY.getLegacyCompiles());
                    }
                }
            }
        });
    }

    @Test
    public void testConcurrentFirstUseCreatesOnePlanner() throws Exception {
        assertMemoryLeak(() -> {
            final SOCountDownLatch creating = new SOCountDownLatch(1);
            final SOCountDownLatch release = new SOCountDownLatch(1);
            final AtomicInteger created = new AtomicInteger();
            final SqlCompilerFactory factory = new SqlCompilerFactory() {
                @Override
                public SqlCompilerImpl getInstance(CairoEngine engine) {
                    return SqlCompilerFactoryImpl.INSTANCE.getInstance(engine);
                }

                @Override
                public LegacyPlanner newLegacyPlanner(CairoEngine engine) {
                    created.incrementAndGet();
                    creating.countDown();
                    release.await();
                    return SqlCompilerFactory.super.newLegacyPlanner(engine);
                }
            };
            try (CairoEngine planningEngine = new CairoEngine(configuration) {
                @Override
                public SqlCompilerFactory getSqlCompilerFactory() {
                    return factory;
                }
            }) {
                final LegacyPlanner[] planners = new LegacyPlanner[2];
                final Thread first = new Thread(() -> planners[0] = planningEngine.getLegacyPlanner());
                first.start();
                creating.await();
                final Thread second = new Thread(() -> planners[1] = planningEngine.getLegacyPlanner());
                second.start();
                // the second caller waits on the engine while the first creates the planner, then finds it
                while (second.getState() != Thread.State.BLOCKED) {
                    Os.pause();
                }
                release.countDown();
                first.join();
                second.join();
                Assert.assertEquals(1, created.get());
                Assert.assertNotNull(planners[0]);
                Assert.assertSame(planners[0], planners[1]);
                Assert.assertSame(planners[0], planningEngine.getLegacyPlanner());
            }
        });
    }

    @Test
    public void testCompilerFactoryMustCreateLegacyPlannerImpl() throws Exception {
        // Legacy classes reach the planner's function cache and compiler pool through the engine, so a
        // factory that wraps the planner in its own LegacyPlanner must fail where the engine creates it,
        // naming the contract, instead of with a ClassCastException deep inside a legacy compile.
        assertMemoryLeak(() -> {
            final AtomicInteger closedDelegates = new AtomicInteger();
            final SqlCompilerFactory factory = new SqlCompilerFactory() {
                @Override
                public SqlCompilerImpl getInstance(CairoEngine engine) {
                    return SqlCompilerFactoryImpl.INSTANCE.getInstance(engine);
                }

                @Override
                public LegacyPlanner newLegacyPlanner(CairoEngine engine) {
                    final LegacyPlanner delegate = SqlCompilerFactory.super.newLegacyPlanner(engine);
                    return new LegacyPlanner() {
                        @Override
                        public void close() {
                            closedDelegates.incrementAndGet();
                            delegate.close();
                        }

                        @Override
                        public LegacySqlCompiler getSqlCompiler() {
                            return delegate.getSqlCompiler();
                        }
                    };
                }
            };
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            try (
                    CairoEngine planningEngine = new CairoEngine(configuration) {
                        @Override
                        public SqlCompilerFactory getSqlCompilerFactory() {
                            return factory;
                        }
                    };
                    SqlExecutionContextImpl context = new SqlExecutionContextImpl(planningEngine, 1)
                            .with(AllowAllSecurityContext.INSTANCE, null, null, -1, null)
            ) {
                for (int i = 0; i < 2; i++) {
                    try (SqlCompiler compiler = planningEngine.getSqlCompiler()) {
                        compiler.compile("SELECT 1", context);
                        Assert.fail("the engine must refuse a planner that is not a LegacyPlannerImpl");
                    } catch (CairoException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "legacy planner must be io.questdb.legacy.griffin.LegacyPlannerImpl");
                        TestUtils.assertContains(e.getFlyweightMessage(), "LegacyPlannerTest$");
                    }
                    Assert.assertEquals("the refused planner must be closed", i + 1, closedDelegates.get());
                }
                setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "false");
                try (SqlCompiler compiler = planningEngine.getSqlCompiler()) {
                    TestUtils.assertEquals("x\n1\n", printSql(compiler, context, "SELECT 1 x"));
                }
            }
        });
    }

    @Test
    public void testConstructorFailureClosesAsOfJoinStolenFilterOnce() throws Exception {
        assertConstructorFailuresCloseOnce(FaultMethod.SQL_AS_OF_JOIN_LOOK_AHEAD, (config, faultEngine, context, fixture) ->
                assertConstructorFailureClosesOnce(
                        config,
                        faultEngine,
                        context,
                        fixture,
                        "SELECT a.v, b.v FROM t a ASOF JOIN (SELECT * FROM t WHERE owned_long(v) > 1) b",
                        "Filtered AsOf Join Fast",
                        """
                                v\tv1
                                1\tnull
                                2\t2
                                3\t3
                                """
                )
        );
    }

    @Test
    public void testConstructorFailureClosesCachedWindowBaseOnce() throws Exception {
        assertConstructorFailuresCloseOnce(FaultMethod.SQL_WINDOW_STORE_PAGE_SIZE, (config, faultEngine, context, fixture) -> {
            assertConstructorFailureClosesOnce(
                    config,
                    faultEngine,
                    context,
                    fixture,
                    "SELECT id, row_number() OVER (ORDER BY id DESC) FROM owned_table(0)",
                    "CachedWindowLight",
                    "id\trow_number\n"
            );
            assertConstructorFailureClosesOnce(
                    config,
                    faultEngine,
                    context,
                    fixture,
                    "SELECT id, row_number() OVER (ORDER BY id DESC) FROM owned_table(1)",
                    "CachedWindow\n",
                    "id\trow_number\n"
            );
        });
    }

    @Test
    public void testConstructorFailureClosesGroupByBaseOnce() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
        assertMemoryLeak(() -> {
            final String sql = "SELECT sum(id) s, min(id) lo, max(id) hi, count(id) c FROM owned_table(0)";
            try (OwnershipFixture fixture = new OwnershipFixture(LegacyPlannerImpl.getFunctionFactoryCache(engine));
                 SqlCompiler compiler = engine.getSqlCompiler()) {
                fixture.table("id", ColumnType.LONG);
                fixture.assertCompileOomSweep(compiler, sqlExecutionContext, sql);
                assertLegacyRows(sql, "s\tlo\thi\tc\nnull\tnull\tnull\t0\n");
            }
        });
    }

    @Test
    public void testConstructorFailureClosesIndexScanFramesOnce() throws Exception {
        assertConstructorFailuresCloseOnce(FaultMethod.SQL_PARQUET_CACHE_MEMORY_SIZE, (config, faultEngine, context, fixture) -> {
            // a runtime-constant interval bound lives in the scan's frame factory
            fixture.setLongRuntimeConstant(true);
            assertConstructorFailureClosesOnce(config, faultEngine, context, fixture,
                    "SELECT * FROM ti WHERE ts >= owned_long(0)::TIMESTAMP AND s = 'b'",
                    "DeferredSingleSymbolFilterPageFrame", """
                            ts\ts\tv
                            2024-01-02T00:00:00.000000Z\tb\t2
                            """);
            assertConstructorFailureClosesOnce(config, faultEngine, context, fixture,
                    "SELECT * FROM ti WHERE ts >= owned_long(0)::TIMESTAMP AND s = 'a' ORDER BY ts DESC",
                    "DeferredSingleSymbolFilterPageFrame", """
                            ts\ts\tv
                            2024-01-03T00:00:00.000000Z\ta\t3
                            2024-01-01T00:00:00.000000Z\ta\t1
                            """);
            assertConstructorFailureClosesOnce(config, faultEngine, context, fixture,
                    "SELECT * FROM ti WHERE ts >= owned_long(0)::TIMESTAMP AND s = 'a' ORDER BY s",
                    "DeferredSingleSymbolFilterPageFrame", """
                            ts\ts\tv
                            2024-01-01T00:00:00.000000Z\ta\t1
                            2024-01-03T00:00:00.000000Z\ta\t3
                            """);
            assertConstructorFailureClosesOnce(config, faultEngine, context, fixture,
                    "SELECT * FROM ti WHERE ts >= owned_long(0)::TIMESTAMP AND s = 'b' AND v > 0",
                    "Index forward scan on: s deferred: true", """
                            ts\ts\tv
                            2024-01-02T00:00:00.000000Z\tb\t2
                            """);
            // a key that can be null gets the plain index scan as the covering scan's backup
            assertConstructorFailureClosesOnce(config, faultEngine, context, fixture,
                    "SELECT sym, val FROM tc WHERE ts >= owned_long(0)::TIMESTAMP AND sym = null",
                    "CoveringIndex backup: true", """
                            sym\tval
                            \t10.0
                            \t20.0
                            """);
            // so does an IN list with such a key, the scan of its values, which frees no frame when it fails
            assertConstructorFailureClosesOnce(config, faultEngine, context, fixture,
                    "SELECT sym, val FROM tc WHERE ts >= owned_long(0)::TIMESTAMP AND sym IN (null, 'A')",
                    "CoveringIndex backup: true", """
                            sym\tval
                            \t10.0
                            \t20.0
                            A\t30.0
                            """);
            assertConstructorFailureClosesOnce(config, faultEngine, context, fixture,
                    "SELECT * FROM ti WHERE ts >= owned_long(0)::TIMESTAMP",
                    "Interval forward scan on: ti", """
                            ts\ts\tv
                            2024-01-01T00:00:00.000000Z\ta\t1
                            2024-01-02T00:00:00.000000Z\tb\t2
                            2024-01-03T00:00:00.000000Z\ta\t3
                            """);
            // the key column orders the index scan of one partition, which owns no function this fault could leak
            try (SqlCompiler compiler = faultEngine.getSqlCompiler()) {
                final String sql = "SELECT * FROM ti WHERE ts IN '2024-01-03' AND s = 'a' ORDER BY s";
                TestUtils.assertContains(printSql(compiler, context, "EXPLAIN " + sql), "DeferredSingleSymbolFilterPageFrame");
                TestUtils.assertEquals(sql, "ts\ts\tv\n2024-01-03T00:00:00.000000Z\ta\t3\n", printSql(compiler, context, sql));
            }
        });
    }

    @Test
    public void testConstructorFailureClosesLatestByFilterOnce() throws Exception {
        assertConstructorFailuresCloseOnce(FaultMethod.SQL_PARQUET_CACHE_MEMORY_SIZE, (config, faultEngine, context, fixture) -> {
            final String latestRows = """
                    ts\ts\ts2\tv
                    2024-01-02T00:00:00.000000Z\tb\ty\t2
                    2024-01-03T00:00:00.000000Z\ta\ty\t3
                    """;
            final String allRows = """
                    ts\ts\ts2\tv
                    2024-01-01T00:00:00.000000Z\ta\tx\t1
                    2024-01-02T00:00:00.000000Z\tb\ty\t2
                    2024-01-03T00:00:00.000000Z\ta\ty\t3
                    """;
            assertConstructorFailureClosesOnce(config, faultEngine, context, fixture,
                    "SELECT * FROM t WHERE owned_long(v) > 0 LATEST ON ts PARTITION BY s",
                    "LatestByDeferredListValuesFiltered", latestRows);
            assertConstructorFailureClosesOnce(config, faultEngine, context, fixture,
                    "SELECT * FROM t WHERE s IN ('a', 'b') AND owned_long(v) > 0 LATEST ON ts PARTITION BY s",
                    "LatestByDeferredListValuesFiltered", latestRows);
            assertConstructorFailureClosesOnce(config, faultEngine, context, fixture,
                    "SELECT * FROM t WHERE owned_long(v) > 0 LATEST ON ts PARTITION BY s, s2",
                    "LatestByAllSymbolsFiltered", allRows);
            assertConstructorFailureClosesOnce(config, faultEngine, context, fixture,
                    "SELECT * FROM t WHERE owned_long(v) > 0 LATEST ON ts PARTITION BY s, v",
                    "LatestByAllFiltered", allRows);
            assertConstructorFailureClosesOnce(config, faultEngine, context, fixture,
                    "SELECT * FROM (SELECT * FROM ti WHERE s IN ('a', 'b') AND owned_long(v) > 0 LATEST ON ts PARTITION BY s) ORDER BY ts",
                    "Index backward scan on: s", """
                            ts\ts\tv
                            2024-01-02T00:00:00.000000Z\tb\t2
                            2024-01-03T00:00:00.000000Z\ta\t3
                            """);
            assertConstructorFailureClosesOnce(config, faultEngine, context, fixture,
                    "SELECT * FROM ti WHERE s IN (SELECT 'b'::STRING FROM long_sequence(1)) AND owned_long(v) > 0 LATEST ON ts PARTITION BY s",
                    "LatestBySubQuery", """
                            ts\ts\tv
                            2024-01-02T00:00:00.000000Z\tb\t2
                            """);
            assertConstructorFailureClosesOnce(config, faultEngine, context, fixture,
                    "SELECT * FROM (SELECT sym, val FROM tc WHERE sym IN (null, 'A') AND owned_long(val::LONG) > 0 LATEST ON ts PARTITION BY sym) ORDER BY val",
                    "CoveringIndex backup: true", """
                            sym\tval
                            \t20.0
                            A\t30.0
                            """);
        });
    }

    @Test
    public void testConstructorFailureClosesLatestByLightBaseOnce() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
        assertMemoryLeak(() -> {
            final String sql = "SELECT * FROM (SELECT * FROM owned_table(0)) LATEST ON ts PARTITION BY k";
            try (OwnershipFixture fixture = new OwnershipFixture(LegacyPlannerImpl.getFunctionFactoryCache(engine));
                 SqlCompiler compiler = engine.getSqlCompiler()) {
                final OwnershipFixture.TableSpec spec = fixture.table("ts", ColumnType.TIMESTAMP, "k", ColumnType.VARCHAR, "id", ColumnType.LONG).timestamp(0);
                spec.isRandomAccess = true;
                spec.scanDirection = RecordCursorFactory.SCAN_DIRECTION_BACKWARD;
                fixture.assertMetadataFaultSweep(compiler, sqlExecutionContext, sql);
                assertLegacyRows(sql, "ts\tk\tid\n");
            }
        });
    }

    @Test
    public void testConstructorFailureClosesNestedLoopLeftAndRightJoinSidesOnce() throws Exception {
        // the NULL record of the outer side reads its metadata before the join takes its sides and filter over
        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
        assertMemoryLeak(() -> {
            try (OwnershipFixture fixture = new OwnershipFixture(LegacyPlannerImpl.getFunctionFactoryCache(engine));
                 SqlCompiler compiler = engine.getSqlCompiler()) {
                fixture.table("id", ColumnType.LONG);
                fixture.table("v", ColumnType.LONG);
                for (String join : new String[]{"LEFT", "RIGHT"}) {
                    final String sql = "SELECT a.id, b.v FROM owned_table(0) a " + join + " JOIN owned_table(1) b ON a.id < b.v";
                    TestUtils.assertContains(printSql(compiler, sqlExecutionContext, "EXPLAIN " + sql), "Nested Loop " + (join.equals("LEFT") ? "Left" : "Right") + " Join");
                    fixture.assertMetadataFaultSweep(compiler, sqlExecutionContext, sql);
                    assertLegacyRows(sql, "id\tv\n");
                }
            }
        });
    }

    @Test
    public void testConstructorFailureClosesNestedLoopJoinFilterOnce() throws Exception {
        assertConstructorFailuresCloseOnce(FaultMethod.SQL_SMALL_MAP_KEY_CAPACITY, (config, faultEngine, context, fixture) ->
                assertConstructorFailureClosesOnce(config, faultEngine, context, fixture,
                        "SELECT a.v, b.v FROM t a FULL JOIN t b ON a.v < owned_long(b.v)",
                        "Nested Loop Full Join", """
                                v\tv1
                                1\t2
                                1\t3
                                2\t3
                                3\tnull
                                null\t1
                                """)
        );
    }

    @Test
    public void testConstructorFailureClosesSortBaseOnce() throws Exception {
        assertConstructorFailuresCloseOnce(FaultMethod.SQL_SORT_KEY_MAX_BYTES, (config, faultEngine, context, fixture) -> {
            assertConstructorFailureClosesOnce(config, faultEngine, context, fixture,
                    "SELECT * FROM owned_table(1) ORDER BY id", "Encode sort\n", "id\n");
            assertConstructorFailureClosesOnce(config, faultEngine, context, fixture,
                    "SELECT * FROM owned_table(0) ORDER BY id", "Encode sort light\n", "ts\tk\tid\n");
            assertConstructorFailureClosesOnce(config, faultEngine, context, fixture,
                    "SELECT * FROM owned_table(0) ORDER BY id LIMIT 3", "Encode sort light lo: 3", "ts\tk\tid\n");
            assertConstructorFailureClosesOnce(config, faultEngine, context, fixture,
                    "SELECT * FROM owned_table(1) ORDER BY id LIMIT 3", "Encode sort lo: 3", "id\n");
        });
    }

    @Test
    public void testConstructorFailureClosesTopKStolenFilterOnce() throws Exception {
        assertConstructorFailuresCloseOnce(FaultMethod.SQL_SORT_KEY_MAX_BYTES, (config, faultEngine, context, fixture) ->
                assertConstructorFailureClosesOnce(config, faultEngine, context, fixture,
                        "SELECT * FROM t WHERE owned_long(v) > 0 ORDER BY v LIMIT 2", "Async Top K lo: 2", """
                                ts\ts\ts2\tv
                                2024-01-01T00:00:00.000000Z\ta\tx\t1
                                2024-01-02T00:00:00.000000Z\tb\ty\t2
                                """)
        );
    }

    @Test
    public void testCoveringIndexClosedTwiceClosesItsFilterOnce() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tc (ts TIMESTAMP, sym SYMBOL, val DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO tc VALUES ('2024-01-01T00:00:00', 'A', 10.0), ('2024-01-01T01:00:00', 'B', 20.0), ('2024-01-01T02:00:00', 'A', 30.0)");
            execute("ALTER TABLE tc ALTER COLUMN sym ADD INDEX TYPE POSTING INCLUDE (ts, val)");
            // a key that cannot be null needs no backup, so the covering factory owns the LATEST ON filter itself
            final String sql = "SELECT * FROM tc WHERE sym = 'A' AND owned_long(val::LONG) < 25 LATEST ON ts PARTITION BY sym";
            try (OwnershipFixture fixture = new OwnershipFixture(LegacyPlannerImpl.getFunctionFactoryCache(engine));
                 SqlCompiler compiler = engine.getSqlCompiler()) {
                fixture.setLongRuntimeConstant(false);
                TestUtils.assertEquals("""
                        QUERY PLAN
                        CoveringIndex op: latest on: sym with: ts, val
                          filter: sym='A'
                        """, printSql(compiler, sqlExecutionContext, "EXPLAIN " + sql));
                fixture.reset();
                try (RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()) {
                    final RecordCursorFactory covering = factory.getBaseFactory();
                    Assert.assertTrue(covering instanceof CoveringIndexRecordCursorFactory);
                    covering.close();
                    covering.close();
                }
                fixture.assertAllClosedOnce();
                TestUtils.assertEquals("""
                        ts\tsym\tval
                        2024-01-01T00:00:00.000000Z\tA\t10.0
                        """, printSql(compiler, sqlExecutionContext, sql));
                // the hint drops the backup a key that can be null gets, and the column has no top to break its promise
                final String forced = "SELECT /*+ force_use_covering */ ts, sym, val FROM tc WHERE sym = null";
                TestUtils.assertContains(printSql(compiler, sqlExecutionContext, "EXPLAIN " + forced), "CoveringIndex on: sym with: ts, val");
                TestUtils.assertEquals("ts\tsym\tval\n", printSql(compiler, sqlExecutionContext, forced));
            }
        });
    }

    @Test
    public void testCoveringIndexNegativeLimit() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (s SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO x VALUES
                        ('a', 1, '2024-01-01'), ('b', 2, '2024-01-01T06:00'), ('a', 3, '2024-01-01T12:00'),
                        ('c', 4, '2024-01-02'), ('a', 5, '2024-01-02T06:00'), ('b', 6, '2024-01-02T12:00')
                    """);
            execute("ALTER TABLE x ALTER COLUMN s ADD INDEX TYPE POSTING INCLUDE (v)");
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            // a single key scans the covering index backward for the last rows
            assertQuery("SELECT v FROM x WHERE s = 'a' AND v > 1 LIMIT -1")
                    .withPlanContaining("CoveringIndex on: s with: v")
                    .expectSize()
                    .returns("""
                            v
                            5
                            """);
            // several keys cannot, so the last rows come from a serial scan
            assertQuery("SELECT v FROM x WHERE s IN ('a', 'b') AND v > 1 LIMIT -2")
                    .withPlanContaining("CoveringIndex on: s with: v")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            v
                            5
                            6
                            """);
        });
    }

    @Test
    public void testDdlAndDml() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            execute("CREATE TABLE c AS (SELECT x, ts, s FROM t WHERE x <= 3) TIMESTAMP(ts) PARTITION BY HOUR");
            execute("INSERT INTO c SELECT x, ts, s FROM t WHERE x = 10");
            execute("UPDATE c SET s = 'k9' WHERE x = 2");
            execute("ALTER TABLE c ADD COLUMN y INT");
            execute("UPDATE c SET y = x::INT * 10 WHERE x > 1");
            execute("CREATE VIEW cv AS (SELECT x, s, y FROM c WHERE x > 1)");
            assertQuery("SELECT * FROM cv")
                    .noLeakCheck()
                    .returns("""
                            x\ts\ty
                            2\tk9\t20
                            3\tk0\t30
                            10\tk1\t100
                            """);
            assertQuery("SELECT x, ts, s, y FROM c")
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            x\tts\ts\ty
                            1\t2024-01-01T00:00:00.000000Z\tk1\tnull
                            2\t2024-01-01T00:15:00.000000Z\tk9\t20
                            3\t2024-01-01T00:30:00.000000Z\tk0\t30
                            10\t2024-01-01T02:15:00.000000Z\tk1\t100
                            """);
        });
    }

    @Test
    public void testExplain() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            printSql(PLAN_SQL);
            TestUtils.assertEquals(LEGACY_PLAN, sink);
        });
    }

    @Test
    public void testLeasedLegacyCompilerFollowsTestSwitches() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (sym SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE b (sym SYMBOL, w INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO a VALUES
                    ('x', 1, '2024-01-01T00:00:01'),
                    ('y', NULL, '2024-01-01T00:00:02'),
                    ('x', -1, '2024-01-01T00:00:03')
                    """);
            execute("INSERT INTO b VALUES ('x', 10, '2024-01-01T00:00:00'), ('y', 20, '2024-01-01T00:00:00')");
            final String asOfPlan = "EXPLAIN SELECT a.v, b.w FROM a ASOF JOIN b ON (sym)";
            // Without null checks the compiled filter compares the INT NULL sentinel as the smallest
            // INT, so it keeps the NULL row that a filter with null checks drops.
            final String filter = "SELECT v FROM a WHERE v < 0";
            final int jitMode = sqlExecutionContext.getJitMode();
            sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                try {
                    TestUtils.assertContains(printSql(compiler, sqlExecutionContext, asOfPlan), "AsOf Join Fast");
                    TestUtils.assertEquals("v\n-1\n", printSql(compiler, sqlExecutionContext, filter));
                    // set while the compiler holds a lease, and kept across the next lease
                    for (int lease = 0; lease < 2; lease++) {
                        compiler.setFullFatJoins(true);
                        compiler.setEnableJitNullChecks(false);
                        final CharSequence plan = printSql(compiler, sqlExecutionContext, asOfPlan);
                        TestUtils.assertContains(plan, "AsOf Join");
                        Assert.assertFalse(plan.toString(), Chars.contains(plan, "AsOf Join Fast"));
                        TestUtils.assertEquals("v\nnull\n-1\n", printSql(compiler, sqlExecutionContext, filter));
                        compiler.clear();
                    }
                } finally {
                    compiler.setFullFatJoins(false);
                    compiler.setEnableJitNullChecks(true);
                }
                // the lease the switches were set on goes back to the pool with them undone
                TestUtils.assertContains(printSql(compiler, sqlExecutionContext, asOfPlan), "AsOf Join Fast");
                TestUtils.assertEquals("v\n-1\n", printSql(compiler, sqlExecutionContext, filter));
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testLegacyPlannerFollowsMemoizationSwitch() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
        assertMemoryLeak(() -> {
            // AbstractTest switches memoization off for every test, and the legacy planner must follow
            allowFunctionMemoization();
            execute("CREATE TABLE m (d DOUBLE)");
            execute("INSERT INTO m VALUES (1.0), (2.0)");
            final String sql = "SELECT d + 1.0 v, v * 2 w FROM m";
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                TestUtils.assertContains(printSql(compiler, sqlExecutionContext, "EXPLAIN " + sql), "memoize(d+1.0)");
                io.questdb.griffin.codegen.SqlCodeGenerator.ALLOW_FUNCTION_MEMOIZATION = false;
                try {
                    final CharSequence plan = printSql(compiler, sqlExecutionContext, "EXPLAIN " + sql);
                    Assert.assertFalse(plan.toString(), Chars.contains(plan, "memoize"));
                    TestUtils.assertEquals("v\tw\n2.0\t4.0\n3.0\t6.0\n", printSql(compiler, sqlExecutionContext, sql));
                } finally {
                    io.questdb.griffin.codegen.SqlCodeGenerator.ALLOW_FUNCTION_MEMOIZATION = true;
                }
            }
        });
    }

    @Test
    public void testMatViewRefresh() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            execute("CREATE TABLE base (ts TIMESTAMP, s SYMBOL, d DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T00:10', 'a', 1.0),
                        ('2024-01-01T00:20', 'b', 2.0),
                        ('2024-01-01T01:30', 'a', 4.0)
                    """);
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, s, sum(d) sd FROM base SAMPLE BY 1h) PARTITION BY DAY");
            drainWalAndMatViewQueues();
            final String reference = "SELECT timestamp_floor('h', ts) ts, s, sum(d) sd FROM base GROUP BY 1, 2 ORDER BY 1, 2";
            assertSqlCursors(reference, "SELECT * FROM mv ORDER BY ts, s");
            execute("""
                    INSERT INTO base VALUES
                        ('2024-01-01T00:50', 'a', 8.0),
                        ('2024-01-01T03:00', 'c', 16.0)
                    """);
            drainWalAndMatViewQueues();
            assertSqlCursors(reference, "SELECT * FROM mv ORDER BY ts, s");
            assertQuery("SELECT * FROM mv ORDER BY ts, s")
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\ts\tsd
                            2024-01-01T00:00:00.000000Z\ta\t9.0
                            2024-01-01T00:00:00.000000Z\tb\t2.0
                            2024-01-01T01:00:00.000000Z\ta\t4.0
                            2024-01-01T03:00:00.000000Z\tc\t16.0
                            """);
        });
    }

    @Test
    public void testParseErrorKeepsCompilerUsable() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                try {
                    compiler.compile("SELECT nope FROM t", sqlExecutionContext);
                    Assert.fail();
                } catch (SqlException e) {
                    Assert.assertEquals(7, e.getPosition());
                    TestUtils.assertContains(e.getFlyweightMessage(), "Invalid column: nope");
                }
                final int compilesBefore = COMPILER_FACTORY.getLegacyCompiles();
                try (RecordCursorFactory ignored = compiler.compile("SELECT x FROM t WHERE x = 1", sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertEquals(compilesBefore + 1, COMPILER_FACTORY.getLegacyCompiles());
                }
            }
        });
    }

    @Test
    public void testPooledCompilerReturnsLegacyLeaseWithItself() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            final SqlCompilerImpl compiled;
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                compiled = (SqlCompilerImpl) ((SqlCompilerPool.C) compiler).getDelegate();
                final int compilesBefore = COMPILER_FACTORY.getLegacyCompiles();
                try (RecordCursorFactory ignored = compiler.compile("SELECT x FROM t WHERE x = 1", sqlExecutionContext).getRecordCursorFactory()) {
                    Assert.assertEquals(compilesBefore + 1, COMPILER_FACTORY.getLegacyCompiles());
                }
                Assert.assertTrue(compiled.hasLegacyCompilerLease());
            }
            Assert.assertFalse(compiled.hasLegacyCompilerLease());

            final SqlCompilerImpl failed;
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                failed = (SqlCompilerImpl) ((SqlCompilerPool.C) compiler).getDelegate();
                try {
                    compiler.compile("SELECT nope FROM t", sqlExecutionContext);
                    Assert.fail();
                } catch (SqlException e) {
                    Assert.assertEquals(7, e.getPosition());
                    TestUtils.assertContains(e.getFlyweightMessage(), "Invalid column: nope");
                }
                Assert.assertTrue(failed.hasLegacyCompilerLease());
            }
            Assert.assertFalse(failed.hasLegacyCompilerLease());
        });
    }

    @Test
    public void testQueriesMatchTheNewPlanner() throws Exception {
        // The legacy planner is master's front end and the new planner an independent rewrite of it, so each is the
        // other's oracle: the rows must agree for every query shape whose order both planners define.
        assertMemoryLeak(() -> {
            createTables();
            for (String sql : new String[]{
                    "SELECT s, sum(d) sd, count() c FROM t GROUP BY s ORDER BY s",
                    "SELECT count_distinct(s), first(x), last(x), min(d), max(d) FROM t",
                    "SELECT DISTINCT s FROM t ORDER BY s",
                    "SELECT ts, avg(d) FROM t SAMPLE BY 2h",
                    "SELECT ts, avg(d) FROM t WHERE s = 'k1' SAMPLE BY 30m FILL(PREV)",
                    "SELECT ts, s, sum(d) FROM t SAMPLE BY 1h FILL(NULL) ORDER BY ts, s",
                    "SELECT x, s, row_number() OVER (PARTITION BY s ORDER BY ts) rn, sum(d) OVER (ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) w FROM t ORDER BY x",
                    "SELECT * FROM (t LATEST ON ts PARTITION BY s) ORDER BY s",
                    "SELECT t.x, u.v FROM t JOIN u ON (s) ORDER BY t.x, u.v",
                    "SELECT t.x, t.ts, u.v FROM t ASOF JOIN u ON (s)",
                    "SELECT t.x, t.ts, u.v FROM t LT JOIN u ON (s)",
                    "SELECT t.x, u.v FROM t LEFT JOIN u ON t.x = u.v ORDER BY t.x",
                    "SELECT t.x, u.v FROM t LEFT JOIN u ON t.x < u.v ORDER BY t.x, u.v",
                    "SELECT t.x, u.v FROM t RIGHT JOIN u ON t.x < u.v ORDER BY t.x, u.v",
                    "SELECT t.x, u.v FROM t FULL JOIN u ON t.x > u.v + 35 ORDER BY t.x, u.v",
                    "SELECT t.x, u.v FROM t CROSS JOIN u WHERE t.x < 3 ORDER BY t.x, u.v",
                    "SELECT s FROM t UNION SELECT s FROM u ORDER BY s",
                    "SELECT x FROM t WHERE x < 3 UNION ALL SELECT v FROM u WHERE v > 4 ORDER BY x",
                    "SELECT s FROM u EXCEPT SELECT s FROM t WHERE x > 39 ORDER BY s",
                    "SELECT s FROM t INTERSECT SELECT s FROM u WHERE v > 3 ORDER BY s",
                    "WITH w AS (SELECT s, max(d) m FROM t GROUP BY s) SELECT t.x FROM t JOIN w ON t.s = w.s AND t.d = w.m ORDER BY t.x",
                    "SELECT * FROM t WHERE ts IN '2024-01-01T02' AND s = 'k1'",
                    "SELECT x, d FROM t ORDER BY d DESC, x LIMIT 5",
                    "SELECT x FROM t ORDER BY x LIMIT -3",
                    "SELECT x FROM t LIMIT 3, 6",
                    "SELECT x FROM t WHERE s IN (SELECT s FROM u WHERE v > 4) ORDER BY x",
                    "SELECT ts, s, d FROM t WHERE d > 5 AND s != 'k0' ORDER BY ts DESC LIMIT 4",
                    "SELECT s, x % 2 p, count() FROM t GROUP BY s, x % 2 ORDER BY s, p",
            }) {
                assertPlannersAgree(sql);
            }
        });
    }

    @Test
    public void testSampleByFillSortsMatchTheNewPlanner() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // a GROUP BY that does not stream delivers its buckets out of order, so the fill sorts them; this checks the
            // rows of each strategy, not its hand-over of the GROUP BY on failure, a second close of which is idempotent
            sqlExecutionContext.setStreamGroupByEnabled(false);
            final String sql = "SELECT ts, s, sum(d) FROM t SAMPLE BY 1h FILL(NULL) ORDER BY ts, s";
            final String[][] strategies = {
                    {"light_encoded", "Encode sort light"},
                    {"full_encoded", "Encode sort\n"},
                    {"light_recordchain", "Sort light"},
                    {"full_recordchain", "Sort\n"}
            };
            for (String[] strategy : strategies) {
                setProperty(PropertyKey.CAIRO_SQL_SAMPLEBY_FILL_SORT_STRATEGY, strategy[0]);
                setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
                final StringSink plan = new StringSink();
                printSql("EXPLAIN " + sql, plan);
                TestUtils.assertContains(strategy[0], plan, "Sample By Fill");
                TestUtils.assertContains(strategy[0], plan, strategy[1]);
                assertPlannersAgree(sql);
            }
        });
    }

    @Test
    public void testSampleByCursorRoundsUpToTheGridStartAsMasterDid() throws Exception {
        // The SAMPLE BY cursor of the legacy planner rounds a value between 0 and the grid start up to the grid line
        // above it, as master did. FROM and TO read NULL during code generation, so the cursor samples 24h in the time
        // zone and adds the offset of the first row to FROM, which in a zone behind UTC falls before the grid start.
        // A floor would add a bucket before FROM. The expected rows are those of the GROUP BY path with constant
        // bounds, see SampleByTest.testSampleBySubDayUnitDayLongStrideDstEndFillRuntimeBounds().
        assertMemoryLeak(() -> {
            for (String type : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                final String fraction = "TIMESTAMP".equals(type) ? "000000Z" : "000000000Z";
                final String ny = "ny_" + type;
                execute("CREATE TABLE " + ny + " (ts " + type + ", v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO " + ny + """
                         VALUES
                            ('2021-03-10T12:00:00.000000Z', 1.0),
                            ('2021-03-14T06:45:00.000000Z', 4.0),
                            ('2021-03-14T07:30:00.000000Z', 8.0)
                        """);
                assertLegacyCursorRows(
                        "SELECT ts, count() c, sum(v) s FROM " + ny + " SAMPLE BY 24h"
                                + " FROM CASE WHEN now() > '1971-01-01' THEN '2021-03-08'::timestamp END"
                                + " TO CASE WHEN now() > '1971-01-01' THEN '2021-03-15T00:30'::timestamp END"
                                + " FILL(NULL) ALIGN TO CALENDAR TIME ZONE 'America/New_York'",
                        """
                                ts\tc\ts
                                2021-03-08T05:00:00.#\tnull\tnull
                                2021-03-09T05:00:00.#\tnull\tnull
                                2021-03-10T05:00:00.#\t1\t1.0
                                2021-03-11T05:00:00.#\tnull\tnull
                                2021-03-12T05:00:00.#\tnull\tnull
                                2021-03-13T05:00:00.#\tnull\tnull
                                2021-03-14T05:00:00.#\t2\t12.0
                                """.replace("#", fraction)
                );

                // WITH OFFSET starts the grid at 00:30 and the first row falls before it: master's cursor rounded it
                // up into the bucket at 00:30, where the new planner floors it into the bucket before
                final String epoch = "epoch_" + type;
                execute("CREATE TABLE " + epoch + " (ts " + type + ", v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO " + epoch + """
                         VALUES
                            ('1970-01-01T00:10:00.000000Z', 1.0),
                            ('1970-01-01T00:40:00.000000Z', 2.0),
                            ('1970-01-01T01:50:00.000000Z', 4.0)
                        """);
                final String sql = "SELECT ts, count() c, sum(v) s FROM (SELECT ts, v FROM " + epoch + " WHERE v > 0)"
                        + " SAMPLE BY 1h FILL(NULL) ALIGN TO CALENDAR WITH OFFSET '00:30'";
                setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
                final StringSink plan = new StringSink();
                printSql("EXPLAIN " + sql, plan);
                TestUtils.assertContains(sql, plan, "Sample By\n");
                assertLegacyRows(sql, """
                        ts\tc\ts
                        1970-01-01T00:30:00.#\t2\t3.0
                        1970-01-01T01:30:00.#\t1\t4.0
                        """.replace("#", fraction));
            }
        });
    }

    @Test
    public void testTableFunctionKeepsItsRuntimeConstness() throws Exception {
        // The legacy FunctionParser wraps a table function's CursorFunction in a LegacyCursorFunction, which keeps the
        // runtime constness the function reports, as master's CursorFunction did: a catalogue function reports itself a
        // runtime constant, long_sequence() does not.
        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
        assertMemoryLeak(() -> {
            try (io.questdb.legacy.griffin.SqlCompiler compiler = LegacyPlannerImpl.getSqlCompiler(engine)) {
                final FunctionParser parser = new FunctionParser(configuration, engine.getFunctionFactoryCache());
                assertTableFunctionConstness(compiler, parser, "all_tables()", true);
                assertTableFunctionConstness(compiler, parser, "long_sequence(3)", false);
            }
        });
    }

    @Test
    public void testTimestampFloorRejectsNonConstantOffsetAndTimeZone() throws Exception {
        // The legacy planner builds timestamp_floor() and timestamp_floor_utc() without the bind-time checks of the
        // new planner, so the factory rejects an offset or a time zone that is neither a constant nor a runtime
        // constant on both planners, at the position of that argument, and runs a runtime constant as its value.
        assertMemoryLeak(() -> {
            bindVariableService.clear();
            bindVariableService.setStr("o", "00:10");
            bindVariableService.setStr("tz", "Europe/Berlin");
            for (String type : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
                final String fraction = "TIMESTAMP".equals(type) ? "000000Z" : "000000000Z";
                final String table = "tf_" + type;
                execute("CREATE TABLE " + table + " (ts " + type + ", o STRING, z STRING) TIMESTAMP(ts) PARTITION BY DAY");
                execute("INSERT INTO " + table + " VALUES ('2024-01-01T10:17:00.000000Z', '00:10', 'Europe/Berlin')");
                for (String function : new String[]{"timestamp_floor", "timestamp_floor_utc"}) {
                    // Berlin reads 11:17 at 10:17Z in January, which floors to 11:10 on the hourly grid that the
                    // offset moves to ten past: timestamp_floor() returns that local time, timestamp_floor_utc()
                    // its UTC instant
                    final String expected = "f\n" + ("timestamp_floor".equals(function) ? "2024-01-01T11:10:00." : "2024-01-01T10:10:00.") + fraction + '\n';
                    for (String isLegacy : new String[]{"true", "false"}) {
                        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, isLegacy);
                        final String head = "SELECT " + function + "('1h', ts, null, ";
                        assertException(head + "o, null) FROM " + table, head.length(), "const or runtime const expected");
                        assertException(head + "o, 'UTC') FROM " + table, head.length(), "const or runtime const expected");
                        assertException(head + "o, :tz) FROM " + table, head.length(), "const or runtime const expected");
                        assertException(head + "o || '', 'Europe/Berlin') FROM " + table, head.length() + 2, "const or runtime const expected");
                        assertException(head + "'00:10', z) FROM " + table, head.length() + 9, "const or runtime const expected");
                        assertException(head + ":o, z) FROM " + table, head.length() + 4, "const or runtime const expected");
                        assertException(head + "o, z) FROM " + table, head.length() + 3, "const or runtime const expected");
                    }
                    for (String arguments : new String[]{"'00:10', 'Europe/Berlin'", ":o, 'Europe/Berlin'", "'00:10', :tz", ":o, :tz"}) {
                        final String sql = "SELECT " + function + "('1h', ts, null, " + arguments + ") f FROM " + table;
                        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
                        assertLegacyRows(sql, expected);
                        assertPlannersAgree(sql);
                    }
                }
            }
        });
    }

    @Test
    public void testSharedCodeKeepsMastersResults() throws Exception {
        assertMemoryLeak(() -> {
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            execute("CREATE TABLE l256 (l LONG256, i INT, j LONG)");
            execute("INSERT INTO l256 VALUES ('0x05', 5, 5), ('0x0100000000000000000000000000000000000000000000000000000000000005', 7, 7)");
            final String bothRows = """
                    l\ti\tj
                    0x05\t5\t5
                    0x0100000000000000000000000000000000000000000000000000000000000005\t7\t7
                    """;
            assertLegacyRows("SELECT * FROM l256 WHERE l = i", """
                    l\ti\tj
                    0x05\t5\t5
                    """);
            assertLegacyRows("SELECT * FROM l256 WHERE l = j", """
                    l\ti\tj
                    0x05\t5\t5
                    """);
            assertLegacyRows("SELECT * FROM l256 WHERE l = 5", bothRows);
            assertLegacyRows("SELECT * FROM l256 WHERE l < 0", "l\ti\tj\n");
            assertLegacyRows("SELECT l + 1 FROM l256", """
                    column
                    6
                    6
                    """);
            assertLegacyRows("SELECT nullif(l, 5) FROM l256", """
                    nullif
                    null
                    null
                    """);
            assertLegacyRows("SELECT abs(l) FROM l256", """
                    abs
                    5
                    5
                    """);

            execute("CREATE TABLE x AS (SELECT x % 40 k FROM long_sequence(100))");
            assertLegacyRows("SELECT count() FROM (SELECT DISTINCT k, max(k) OVER () m FROM x)", """
                    count
                    40
                    """);
            assertLegacyRows("SELECT DISTINCT k, max(k) OVER () m FROM x LIMIT 3", """
                    k\tm
                    1\t39
                    2\t39
                    3\t39
                    """);
            assertLegacyRows("SELECT DISTINCT k, max(k) OVER () m FROM x LIMIT 2, 4", """
                    k\tm
                    3\t39
                    4\t39
                    """);
            assertLegacyRows("SELECT DISTINCT k, max(k) OVER () m FROM x LIMIT -2", """
                    k\tm
                    39\t39
                    0\t39
                    """);

            assertLegacyRows("SELECT 2 x UNION ALL SELECT 1 INTERSECT SELECT 1 FROM long_sequence(1) ORDER BY 1", """
                    x
                    1
                    """);
            assertLegacyRows("SELECT x FROM long_sequence(3) EXCEPT SELECT x FROM long_sequence(1) ORDER BY 1 DESC", """
                    x
                    3
                    2
                    """);

            execute("CREATE TABLE orders (id INT, n INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE trades (id INT, order_id INT, qty DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO orders VALUES
                    (1, 2, '2024-01-01T00:00:00.000000Z'),
                    (2, 1, '2024-01-01T01:00:00.000000Z'),
                    (3, null, '2024-01-01T02:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO trades VALUES
                    (1, 1, 10.0, '2024-01-01T00:10:00.000000Z'),
                    (2, 1, 20.0, '2024-01-01T00:20:00.000000Z'),
                    (3, 1, 30.0, '2024-01-01T00:30:00.000000Z'),
                    (4, 2, 40.0, '2024-01-01T01:10:00.000000Z'),
                    (5, 2, 50.0, '2024-01-01T01:20:00.000000Z'),
                    (6, 3, 60.0, '2024-01-01T02:10:00.000000Z')
                    """);
            assertLegacyRows("""
                    SELECT o.id, t.qty
                    FROM orders o
                    JOIN LATERAL (SELECT qty FROM trades WHERE order_id = o.id ORDER BY qty LIMIT o.n) t
                    ORDER BY o.id, t.qty
                    """, """
                    id\tqty
                    1\t10.0
                    1\t20.0
                    2\t40.0
                    """);
        });
    }

    @Test
    public void testScansAnswerWhetherARewindReplaysTheirRows() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE r (ts TIMESTAMP, s SYMBOL INDEX, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO r VALUES ('2024-01-01', 'a', 1), ('2024-01-02', 'b', 2), ('2024-01-03', 'a', 3)");
            execute("CREATE TABLE w (s SYMBOL, v LONG)");
            execute("INSERT INTO w VALUES ('a', 10), ('b', 20)");
            execute("CREATE TABLE tc (ts TIMESTAMP, val DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("INSERT INTO tc VALUES ('2024-01-01T00:00:00', 10.0), ('2024-01-01T01:00:00', 20.0)");
            execute("ALTER TABLE tc ADD COLUMN sym SYMBOL");
            execute("INSERT INTO tc VALUES ('2024-01-01T02:00:00', 30.0, 'A')");
            execute("ALTER TABLE tc ALTER COLUMN sym ADD INDEX TYPE POSTING INCLUDE (ts, val)");
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");

            // a scan computes its frames and its index key when the cursor opens, so only a filter that it evaluates
            // for each row can select other rows on another pass
            assertStableAcrossRewinds("SELECT * FROM r", "Row forward scan", true);
            assertStableAcrossRewinds("SELECT * FROM r WHERE ts > dateadd('y', -100, now())", "Interval forward scan on: r", true);
            assertStableAcrossRewinds("SELECT * FROM r WHERE s = 'a' AND v > now()::long", "filter: now()::long<v", true);
            assertStableAcrossRewinds("SELECT * FROM r WHERE s = 'a' AND v > rnd_long(0, 3, 0)", "filter: rnd_long(0,3,0)<v", false);
            // a join replays its rows when both of its inputs do
            assertStableAcrossRewinds("SELECT * FROM r a JOIN w b ON a.s = b.s", "Hash Join", true);
            assertStableAcrossRewinds(
                    "SELECT * FROM (SELECT * FROM r WHERE s = 'a' AND v > rnd_long(0, 3, 0)) a JOIN w b ON a.s = b.s",
                    "Hash Join",
                    false
            );
            assertStableAcrossRewinds(
                    "SELECT * FROM w a JOIN (SELECT * FROM r WHERE s = 'a' AND v > rnd_long(0, 3, 0)) b ON a.s = b.s",
                    "Hash Join",
                    false
            );

            // only a single key without a backup scans the covering index backward
            assertCoveringReverseFrames("SELECT sym, val FROM tc WHERE sym = 'A'", true);
            assertCoveringReverseFrames("SELECT sym, val FROM tc WHERE sym IN ('A', 'B')", false);
            assertCoveringReverseFrames("SELECT sym, val FROM tc WHERE sym = null", false);

            // the page frame scan of the legacy planner reads its last frames first for a negative LIMIT over a join
            final String sql = "SELECT r.v, w.v FROM r LEFT JOIN w ON r.s = w.s LIMIT -2";
            final StringSink plan = new StringSink();
            printSql("EXPLAIN " + sql, plan);
            TestUtils.assertContains(plan, "tail-window: true");
            assertLegacyRows(sql, """
                    v\tv1
                    2\t20
                    3\t10
                    """);
        });
    }

    @Test
    public void testServerPropertySelectsPlanner() throws Exception {
        assertMemoryLeak(() -> {
            Assert.assertFalse(new DefaultCairoConfiguration(root).isSqlLegacyPlannerEnabled());
            createTables();
            assertLegacy(false);
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            assertLegacy(true);
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "false");
            assertLegacy(false);
        });
    }

    @Test
    public void testNewPlannerCallsNoLegacyOnlyApi() throws Exception {
        // Code outside the legacy planner calls an API only the legacy planner may ask solely to delegate it, from a
        // method of the same name.
        final Path root = mainSources();
        final Path legacy = root.resolve("legacy");
        // a qualified call or method reference, or an unqualified call, which no boolean return type declares
        final String names = "isLegacyStableWithinExecution|supportsNegativeLimitPageFrame";
        final Pattern legacyOnly = Pattern.compile("(?:\\.|::)\\s*(" + names + ")\\b|(?<![\\w$.:])(?<!\\bboolean\\s{1,40})(" + names + ")\\s*\\(");
        for (String call : new String[]{"f.isLegacyStableWithinExecution()", "F::supportsNegativeLimitPageFrame", "return isLegacyStableWithinExecution();",
                "x && supportsNegativeLimitPageFrame ()"}) {
            Assert.assertTrue(call, legacyOnly.matcher(call).find());
        }
        Assert.assertFalse(legacyOnly.matcher("public boolean isLegacyStableWithinExecution() {").find());
        Assert.assertFalse(legacyOnly.matcher("default boolean\n    supportsNegativeLimitPageFrame() {").find());
        final StringSink violations = new StringSink();
        int delegations = 0;
        try (Stream<Path> files = Files.walk(root)) {
            for (Path file : (Iterable<Path>) files.filter(f -> f.toString().endsWith(".java") && !f.startsWith(legacy))::iterator) {
                final String source = stripCommentsAndStrings(Files.readString(file));
                final Matcher call = legacyOnly.matcher(source);
                while (call.find()) {
                    final String method = enclosingMethod(source, call.start());
                    final String called = call.group(1) != null ? call.group(1) : call.group(2);
                    if (called.equals(method)) {
                        delegations++;
                    } else {
                        violations.put(root.relativize(file).toString().replace(File.separatorChar, '/'))
                                .put(" calls ").put(called).put(" in ").put(method).put('\n');
                    }
                }
            }
        }
        TestUtils.assertEquals("", violations);
        Assert.assertTrue("the scan found none of the delegating overrides", delegations > 0);
    }

    @Test
    public void testSharedFunctionsKeepTheStabilityLegacyReads() throws Exception {
        TestUtils.assertEquals(SHARED_FUNCTION_STABILITY, sharedFunctionAnswers(mainSources()));
    }

    @Test
    public void testSharedCodeTypeChecksNoForkedClass() throws Exception {
        // A class the legacy planner forks has a legacy copy of another type, so a type check on the shared class in
        // code both planners reach misses what the legacy planner builds, unless the copy is a subtype of the shared
        // class. The new planner's own packages, and shared
        // code the legacy planner forks as well, only meet the shared class.
        final Path root = mainSources();
        final Path legacy = root.resolve("legacy");
        final Map<String, String> forkedByFqn = new HashMap<>();
        final Map<String, List<String>> forkedByPackage = new HashMap<>();
        final Set<String> forkedPaths = new HashSet<>();
        final Set<String> forkedSubtypes = new HashSet<>();
        try (Stream<Path> files = Files.walk(legacy)) {
            for (Path file : (Iterable<Path>) files.filter(f -> f.toString().endsWith(".java"))::iterator) {
                final String path = legacy.relativize(file).toString().replace(File.separatorChar, '/');
                if (Files.exists(root.resolve(path))) {
                    forkedPaths.add(path);
                    final String name = path.substring(path.lastIndexOf('/') + 1, path.length() - ".java".length());
                    final String pkg = "io.questdb." + path.substring(0, path.lastIndexOf('/')).replace('/', '.');
                    forkedByFqn.put(pkg + '.' + name, name);
                    final ClassLoader loader = getClass().getClassLoader();
                    final Class<?> shared = Class.forName(pkg + '.' + name, false, loader);
                    if (shared.isAssignableFrom(Class.forName("io.questdb.legacy." + pkg.substring("io.questdb.".length()) + '.' + name, false, loader))) {
                        forkedSubtypes.add(name);
                    }
                    forkedByPackage.computeIfAbsent(pkg, k -> new ArrayList<>()).add(name);
                }
            }
        }
        final Pattern imports = Pattern.compile("^import (io\\.questdb\\.[\\w.]+);", Pattern.MULTILINE);
        final Pattern comments = Pattern.compile("/\\*.*?\\*/|//[^\n]*", Pattern.DOTALL);
        final StringSink violations = new StringSink();
        final Map<String, List<String>> sharedSubclasses = new HashMap<>();
        try (Stream<Path> files = Files.walk(root)) {
            for (Path file : (Iterable<Path>) files.filter(f -> f.toString().endsWith(".java") && !f.startsWith(legacy))::iterator) {
                final String path = root.relativize(file).toString().replace(File.separatorChar, '/');
                if (forkedPaths.contains(path) || path.startsWith("griffin/bind/") || path.startsWith("griffin/codegen/")
                        || path.startsWith("griffin/optimiser/") || path.startsWith("griffin/plan/")) {
                    continue;
                }
                final String source = comments.matcher(Files.readString(file)).replaceAll("");
                final List<String> names = new ArrayList<>();
                final List<String> samePackage = forkedByPackage.get(packageOf(path));
                if (samePackage != null) {
                    names.addAll(samePackage);
                }
                final Matcher imported = imports.matcher(source);
                while (imported.find()) {
                    final String name = forkedByFqn.get(imported.group(1));
                    if (name != null) {
                        names.add(name);
                    }
                }
                for (int i = 0, n = names.size(); i < n; i++) {
                    final String name = names.get(i);
                    if (!source.contains(name)) {
                        continue;
                    }
                    if (isTypeChecked(source, name) && !forkedSubtypes.contains(name) && !TYPE_CHECKS_OF_NEW_PLANNER_OBJECTS.contains(path + '#' + name)) {
                        violations.put(path).put(" checks ").put(name).put('\n');
                    }
                    final String subclass = subclassOf(source, name);
                    if (subclass != null && !forkedByPackage.getOrDefault(packageOf(path), List.of()).contains(subclass)) {
                        sharedSubclasses.computeIfAbsent(name, k -> new ArrayList<>()).add(subclass);
                    }
                }
            }
        }
        // A legacy type check on a forked class misses the shared subclasses of the shared class, which the legacy
        // planner builds as well.
        try (Stream<Path> files = Files.walk(legacy)) {
            for (Path file : (Iterable<Path>) files.filter(f -> f.toString().endsWith(".java"))::iterator) {
                final String path = legacy.relativize(file).toString().replace(File.separatorChar, '/');
                final String source = comments.matcher(Files.readString(file)).replaceAll("");
                for (Map.Entry<String, List<String>> entry : sharedSubclasses.entrySet()) {
                    final String name = entry.getKey();
                    final String pkg = forkedByFqn.entrySet().stream().filter(e -> e.getValue().equals(name)).map(e -> e.getKey().substring(0, e.getKey().lastIndexOf('.'))).findFirst().orElseThrow();
                    final boolean isForkInScope = packageOf(path).equals(pkg) || source.contains("import io.questdb.legacy." + pkg.substring("io.questdb.".length()) + '.' + name + ';');
                    if (isForkInScope && isTypeChecked(source, name)) {
                        violations.put("legacy/").put(path).put(" checks the fork of ").put(name).put(", not ").put(entry.getValue().toString()).put('\n');
                    }
                }
            }
        }
        TestUtils.assertEquals("", violations);
        // the shared compiler casts the operations either planner compiles to the shared types
        Assert.assertTrue(io.questdb.griffin.engine.ops.CreateViewOperation.class.isAssignableFrom(io.questdb.legacy.griffin.engine.ops.CreateViewOperation.class));
        Assert.assertTrue(io.questdb.griffin.engine.ops.CreateMatViewOperation.class.isAssignableFrom(io.questdb.legacy.griffin.engine.ops.CreateMatViewOperation.class));
    }

    @Test
    public void testStreamGroupByOverExecutionStableInterval() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE si (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO si VALUES
                        ('2024-01-01T11:30', 1), ('2024-01-01T12:00', 2), ('2024-01-01T12:10', 4),
                        ('2024-01-01T12:50', 8), ('2024-01-02T03:20', 16)
                    """);
            setCurrentMicros(1_704_196_800_000_000L);
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            // now() and bind variables vary between executions but not within one, so the interval scan can stream
            assertQuery("SELECT ts, sum(v) FROM si WHERE ts > dateadd('d', -1, now()) SAMPLE BY 1h")
                    .withPlan("""
                            Async Stream Group By workers: 1
                              keys: [ts]
                              keyFunctions: [timestamp_floor_utc('1h',ts)]
                              values: [sum(v)]
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: si
                                      intervals: [("2024-01-01T12:00:00.000001Z","MAX")]
                            """)
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-01-01T12:00:00.000000Z\t12
                            2024-01-02T03:00:00.000000Z\t16
                            """);
            bindVariableService.clear();
            bindVariableService.setTimestamp(0, 1_704_110_400_000_000L);
            assertQuery("SELECT ts, sum(v) FROM si WHERE ts > $1 SAMPLE BY 1h")
                    .withPlan("""
                            Async Stream Group By workers: 1
                              keys: [ts]
                              keyFunctions: [timestamp_floor_utc('1h',ts)]
                              values: [sum(v)]
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: si
                                      intervals: [("2024-01-01T12:00:00.000001Z","MAX")]
                            """)
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-01-01T12:00:00.000000Z\t12
                            2024-01-02T03:00:00.000000Z\t16
                            """);
            assertQuery("SELECT ts, sum(v) FROM si WHERE ts > dateadd('d', -1, now()) AND v > 4 SAMPLE BY 1h")
                    .withPlan("""
                            Async JIT Stream Group By workers: 1
                              keys: [ts]
                              keyFunctions: [timestamp_floor_utc('1h',ts)]
                              values: [sum(v)]
                              filter: 4<v
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: si
                                      intervals: [("2024-01-01T12:00:00.000001Z","MAX")]
                            """)
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-01-01T12:00:00.000000Z\t8
                            2024-01-02T03:00:00.000000Z\t16
                            """);
        });
    }

    @Test
    public void testSubQueryKeptWholeByReadsOfChainedColumns() throws Exception {
        // the legacy planner keeps the sub-query whole, which this test covers
        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w_chain (ts TIMESTAMP, c1 LONG, c2 LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();
            // Each column of the sub-query reads the one before it, and a read that names one of the columns of the
            // view needs every column before it. The second compile adds the outputs a column serves to the columns
            // it reads once for the SELECT list, so its work grows with the columns, not with their square.
            final long work100 = keptWholeWork(chainedColumns(100, "1"), "{w_chain=[c1]}");
            final long work400 = keptWholeWork(chainedColumns(400, "1"), "{w_chain=[c1]}");
            Assert.assertTrue(work400 + " outputs added with 400 columns, " + work100 + " with 100", work400 < 8 * work100);
            assertReads(chainedColumns(5, "1"), "{w_chain=[c1]}", "SELECT one FROM v", "SELECT a3 FROM v");
            // Each column also reads c1, so each one serves the outputs of every column after it, and the outputs the
            // second compile records grow with the square of the columns. Past a bound it gives every column every
            // output instead, and its work stops growing with the columns.
            final long readingWork400 = keptWholeWork(chainedColumns(400, "c1"), "{w_chain=[c1]}");
            final long readingWork1600 = keptWholeWork(chainedColumns(1600, "c1"), "{w_chain=[c1]}");
            Assert.assertTrue(
                    readingWork1600 + " outputs added with 1600 columns, " + readingWork400 + " with 400",
                    readingWork1600 < 4 * readingWork400
            );
            assertReads(chainedColumns(5, "c1"), "{w_chain=[c1]}", "SELECT one FROM v", "SELECT a3 FROM v");
        });
    }

    @Test
    public void testSubQueryKeptWholeByReadsOfManyOutputs() throws Exception {
        // the legacy planner keeps the sub-query whole, which this test covers
        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
        assertMemoryLeak(() -> {
            for (int width : new int[]{100, 400}) {
                final StringSink ddl = new StringSink();
                ddl.put("CREATE TABLE w").put(width).put(" (ts TIMESTAMP");
                for (int i = 1; i <= width; i++) {
                    ddl.put(", c").put(i).put(" LONG");
                }
                ddl.put(") TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute(ddl);
            }
            drainWalQueue();
            // A read that names one of the constant outputs alone keeps the sub-query whole, so the second compile gives
            // every column of the sub-query, at each level of it, the outputs such reads name. The columns share those
            // outputs, so its work grows with the columns plus the outputs, not with their product.
            for (String subQuery : new String[]{"(SELECT * FROM %s)", "(SELECT * FROM (SELECT * FROM (SELECT * FROM %s)))"}) {
                final StringSink viewSql = new StringSink();
                for (int i = 1; i <= 200; i++) {
                    viewSql.put(i == 1 ? "SELECT " : ", ").put(i).put(" o").put(i);
                }
                viewSql.put(", c1 FROM ").put(subQuery);
                final long work100 = keptWholeWork(String.format(viewSql.toString(), "w100"), "{w100=[?*, c1]}");
                final long work400 = keptWholeWork(String.format(viewSql.toString(), "w400"), "{w400=[?*, c1]}");
                Assert.assertTrue(subQuery + ": " + work400 + " outputs added with 400 columns, " + work100 + " with 100", work400 < 3 * work100);
            }
            // Each output that reads the same column adds itself to the outputs of the column, so the work grows with
            // the outputs, not with their square.
            final long work100 = keptWholeWork(sameColumnOutputs(100), "{w100=[?*, c1]}");
            final long work400 = keptWholeWork(sameColumnOutputs(400), "{w100=[?*, c1]}");
            Assert.assertTrue(work400 + " outputs added with 400 outputs, " + work100 + " with 100", work400 < 8 * work100);
        });
    }

    @Test
    public void testSubQueryKeptWholePastWorkLimit() throws Exception {
        // the legacy planner keeps the sub-query whole, which this test covers
        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w_chain (ts TIMESTAMP, c1 LONG, c2 LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO w_chain VALUES (0, 1, 2)");
            drainWalQueue();
            // A read that names one alone gives the sub-query of the second branch no column, so its plan computes
            // c2 + 1 and scans c2. The columns of the first branch each read the one before them and c1, and with 1000
            // of them the second compile runs out of work in the first branch, before it decides on the sub-query of
            // the second one. It keeps that sub-query whole all the same.
            final String subQuery = "SELECT c1 b1, c2 + 1 e FROM w_chain";
            final long work1000 = keptWholeWork(chainedColumnsUnion(1000, "SELECT", "1", subQuery), "{w_chain=[?c2, c1]}");
            final long work2000 = keptWholeWork(chainedColumnsUnion(2000, "SELECT", "1", subQuery), "{w_chain=[?c2, c1]}");
            Assert.assertTrue(work2000 + " outputs added with 2000 columns, " + work1000 + " with 1000", work2000 < 2 * work1000);
            for (int columnCount : new int[]{5, 1000}) {
                final String viewSql = chainedColumnsUnion(columnCount, "DECLARE OVERRIDABLE @d := 1 SELECT", "@d", subQuery);
                // the scans of the reads check the dependencies of the view below the limit only: they read each output
                // of the view alone, which takes too long with 1000 of them
                assertReads(
                        columnCount < 1000,
                        viewSql,
                        "{w_chain=[?c2, c1]}",
                        "SELECT one FROM v",
                        "SELECT a3 FROM v",
                        "SELECT one FROM v LIMIT 1",
                        "SELECT sum(one) FROM v",
                        "SELECT count() FROM v"
                );
                // a read that sets the variable of the second branch reads c2 as the reader
                assertOverrideDenied(viewSql, "DECLARE @d := 2 SELECT one FROM v", "permission denied [table=w_chain, columns=c2]");
            }
        });
    }

    @Test
    public void testSubQueryKeptWholePastWorkLimitByConstantSumOutputs() throws Exception {
        // the legacy planner keeps the sub-query whole, which this test covers
        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w_constants (x LONG, b LONG)");
            // Each of the 2048 outputs reads all 1024 constants through m, and a read that names one of them alone
            // keeps the sub-query under the constants whole. The second compile runs out of work as it walks the
            // outputs of the constants, and keeps whole every sub-query it decides on from then on, so the outputs of
            // the columns of that sub-query no longer matter: the sets of the propagation hold entries in proportion to
            // the constants and the outputs, not to their product.
            final ObjList<IntHashSet> sets = new ObjList<>();
            SqlOptimiser.setKeptWholePoolListenerForTesting(object -> {
                if (object instanceof IntHashSet set) {
                    sets.add(set);
                }
            });
            try {
                execute("CREATE VIEW v AS (" + constantSumOutputs(1024, 2048) + ")");
            } finally {
                SqlOptimiser.setKeptWholePoolListenerForTesting(null);
            }
            drainWalAndViewQueues();
            Assert.assertEquals("{w_constants=[?x, b]}", dependenciesOf("v"));
            long entryCount = 0;
            for (int i = 0, n = sets.size(); i < n; i++) {
                entryCount += sets.getQuick(i).size();
            }
            Assert.assertTrue(entryCount + " entries in the sets of the propagation", entryCount < 16 * (1024 + 2048));
        });
    }

    @Test
    public void testSubQueryKeptWholeReleasesItsMemory() throws Exception {
        // the legacy planner keeps the sub-query whole, which this test covers
        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
        assertMemoryLeak(() -> {
            createViewTables();
            execute("CREATE TABLE w_chain (ts TIMESTAMP, c1 LONG, c2 LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();
            // The pooled compilers, of which CREATE VIEW takes one for each compile, first optimise a join with a
            // filter that reads both of its sides. The analysis of the filter takes sets from the pool the propagation
            // in kept-whole mode takes its sets from too.
            final ObjList<io.questdb.legacy.griffin.SqlCompiler> compilers = new ObjList<>();
            try {
                for (int i = 0; i < 30; i++) {
                    final io.questdb.legacy.griffin.SqlCompiler compiler = LegacyPlannerImpl.getSqlCompiler(engine);
                    compilers.add(compiler);
                    compiler.generateExecutionModel("SELECT * FROM x JOIN y ON (k) WHERE x.a > y.c AND x.b < y.d", sqlExecutionContext);
                }
            } finally {
                Misc.freeObjList(compilers);
            }
            // The second compile of the SELECT keeps the sub-query whole, and fills containers, maps and sets of
            // outputs that grow with the columns. The compilers live on in the pool once the statement ends, and keep
            // none of them: a later statement would otherwise clear containers sized for this one.
            final ObjList<WeakReference<Object>> references = new ObjList<>();
            SqlOptimiser.setKeptWholePoolListenerForTesting(object -> references.add(new WeakReference<>(object)));
            try {
                execute("CREATE VIEW v AS (" + chainedColumns(100, "c1") + ")");
            } finally {
                SqlOptimiser.setKeptWholePoolListenerForTesting(null);
            }
            Assert.assertEquals("{w_chain=[c1]}", dependenciesOf("v"));
            // the containers, the two sets of outputs of the projections, and a map of the columns of each model the
            // outputs reach
            Assert.assertTrue(references.size() + " objects filled or taken from the pools", references.size() > 12);
            assertCollected(references);
        });
    }

    @Test
    public void testSubQueryKeptWholeReleasesItsMemoryWhenItFails() throws Exception {
        // the legacy planner keeps the sub-query whole, which this test covers
        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
        assertMemoryLeak(() -> {
            createViewTables();
            final String createViewSql = "CREATE VIEW v AS (SELECT count() n, sum(a) s FROM (SELECT * FROM x))";
            final int[] objectCount = {0};
            SqlOptimiser.setKeptWholePoolListenerForTesting(object -> objectCount[0]++);
            try {
                execute(createViewSql);
            } finally {
                SqlOptimiser.setKeptWholePoolListenerForTesting(null);
            }
            // the read SELECT n FROM v keeps the sub-query whole
            Assert.assertEquals("{x=[?*, a]}", dependenciesOf("v"));
            execute("DROP VIEW v");
            drainWalAndViewQueues();
            // The propagation in kept-whole mode fails at each object it fills or takes from the pools in turn, as it
            // starts or later. The statement fails with the error, the compiler keeps nothing of the propagation, and
            // the statement then records the view as before.
            Assert.assertTrue(objectCount[0] + " objects filled or taken from the pools", objectCount[0] > 10);
            final ObjList<WeakReference<Object>> references = new ObjList<>();
            for (int failingObject = 0; failingObject < objectCount[0]; failingObject++) {
                final int failAt = failingObject;
                final int[] handedCount = {0};
                SqlOptimiser.setKeptWholePoolListenerForTesting(object -> {
                    if (handedCount[0]++ == failAt) {
                        throw CairoException.nonCritical().put("kept-whole failure");
                    }
                    references.add(new WeakReference<>(object));
                });
                try {
                    execute(createViewSql);
                    Assert.fail("the statement did not fail at object " + failAt);
                } catch (CairoException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "kept-whole failure");
                } finally {
                    SqlOptimiser.setKeptWholePoolListenerForTesting(null);
                }
                execute(createViewSql);
                Assert.assertEquals("failure at object " + failAt, "{x=[?*, a]}", dependenciesOf("v"));
                execute("DROP VIEW v");
                drainWalAndViewQueues();
            }
            assertCollected(references);
        });
    }

    @Test
    public void testSubQueryStabilityMatchesMaster() throws Exception {
        assertMemoryLeak(() -> {
            // the plan below is the server's, which memoizes; AbstractTest switches memoization off for tests
            allowFunctionMemoization();
            execute("CREATE TABLE si (ts TIMESTAMP, v LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO si VALUES
                        ('2024-01-01T11:30', 1), ('2024-01-01T12:00', 2), ('2024-01-01T12:10', 4),
                        ('2024-01-01T12:50', 8), ('2024-01-02T03:20', 16)
                    """);
            execute("CREATE TABLE su (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO su VALUES ('2024-01-01T12:00', 1), ('2024-01-02T00:00', 4)");
            execute("CREATE TABLE sw (y LONG)");
            execute("INSERT INTO sw VALUES (1), (2)");
            setCurrentMicros(1_704_196_800_000_000L);
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            // a sub-query over rnd_* or a cross join may yield another value on each open, so it neither prunes a
            // monotonic bound nor lets SAMPLE BY stream; one over a plain scan does both
            assertQuery("SELECT * FROM si WHERE dateadd('h', 1, ts) >= (SELECT rnd_timestamp('2024-01-01'::TIMESTAMP, '2024-01-02'::TIMESTAMP, 0))")
                    .assertsPlan("""
                            Async Filter workers: 1
                              filter: dateadd('h',1,ts) [thread-safe] >= cursor\s
                                VirtualRecord
                                  functions: [memoize(rnd_timestamp(1704067200000000,1704153600000000,0))]
                                    long_sequence count: 1
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: si
                            """);
            assertQuery("SELECT * FROM si WHERE dateadd('h', 1, ts) >= (SELECT max(su.ts) FROM su CROSS JOIN sw)")
                    .withPlan("""
                            Async Filter workers: 1
                              filter: dateadd('h',1,ts) [thread-safe] >= cursor\s
                                GroupBy vectorized: false
                                  values: [max(ts)]
                                    SelectedRecord
                                        Cross Join
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: su
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: sw
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: si
                            """)
                    .timestamp("ts")
                    .returns("""
                            ts\tv
                            2024-01-02T03:20:00.000000Z\t16
                            """);
            // the timestamp bound that wraps a sub-query reports itself stable, so an unstable sub-query never becomes
            // one: the filter keeps the sub-query, the scan is not pruned, and SAMPLE BY does not stream
            assertQuery("SELECT ts, sum(v) FROM si WHERE dateadd('h', 1, ts) >= (SELECT max(su.ts) FROM su CROSS JOIN sw) SAMPLE BY 1h")
                    .withPlan("""
                            Encode sort light
                              keys: [ts]
                                Async Group By workers: 1
                                  keys: [ts]
                                  keyFunctions: [timestamp_floor_utc('1h',ts)]
                                  values: [sum(v)]
                                  filter: dateadd('h',1,ts) [thread-safe] >= cursor\s
                                    GroupBy vectorized: false
                                      values: [max(ts)]
                                        SelectedRecord
                                            Cross Join
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: su
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: sw
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: si
                            """)
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tsum
                            2024-01-02T03:00:00.000000Z\t16
                            """);
            // a table function read as a value is stable within an execution only when its factory is, as a sub-query is
            assertQuery("SELECT ts, sum(v) FROM si WHERE v > generate_series(1, 1) SAMPLE BY 1h")
                    .assertsPlan("""
                            Encode sort light
                              keys: [ts]
                                Async Group By workers: 1
                                  keys: [ts]
                                  keyFunctions: [timestamp_floor_utc('1h',ts)]
                                  values: [sum(v)]
                                  filter: v [thread-safe] > cursor\s
                                    generate_series start: 1 end: 1 step: 1L
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: si
                            """);
            assertQuery("SELECT ts, sum(v) FROM si WHERE v > long_sequence(1) SAMPLE BY 1h")
                    .assertsPlan("""
                            Async Stream Group By workers: 1
                              keys: [ts]
                              keyFunctions: [timestamp_floor_utc('1h',ts)]
                              values: [sum(v)]
                              filter: v [thread-safe] > cursor\s
                                long_sequence count: 1
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: si
                            """);
            // an unstable bound declines pruning only once both ends of a BETWEEN resolve, so a NULL end still empties it
            assertQuery("SELECT * FROM si WHERE dateadd('h', 1, ts) BETWEEN (SELECT rnd_timestamp('2024-01-01'::TIMESTAMP, '2024-01-02'::TIMESTAMP, 0)) AND NULL::TIMESTAMP")
                    .assertsPlan("Empty table\n");
            assertQuery("SELECT * FROM si WHERE dateadd('h', 1, ts) BETWEEN NULL::TIMESTAMP AND (SELECT rnd_timestamp('2024-01-01'::TIMESTAMP, '2024-01-02'::TIMESTAMP, 0))")
                    .assertsPlan("Empty table\n");
            // a sub-query that returns no timestamp bounds nothing
            assertQuery("SELECT * FROM si WHERE dateadd('h', 1, ts) >= (SELECT max(ts)::STRING FROM su)")
                    .withPlanContaining("Frame forward scan on: si")
                    .timestamp("ts")
                    .returns("""
                            ts\tv
                            2024-01-02T03:20:00.000000Z\t16
                            """);
            assertQuery("SELECT * FROM si WHERE dateadd('h', 1, ts) >= (SELECT max(x) FROM su)")
                    .fails(47, "cannot compare TIMESTAMP and LONG");
            assertQuery("SELECT * FROM si WHERE dateadd('h', 1, ts) >= (SELECT max(ts) FROM su)")
                    .withPlan("""
                            Async Filter workers: 1
                              filter: dateadd('h',1,ts)>=scalar_subquery_bound
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: si
                                      intervals: [("2024-01-01T23:00:00.000000Z","294247-01-10T03:00:54.775807Z")]
                            """)
                    .timestamp("ts")
                    .returns("""
                            ts\tv
                            2024-01-02T03:20:00.000000Z\t16
                            """);
            assertQuery("SELECT ts, sum(v) FROM si WHERE ts > dateadd('d', -1, now()) AND v > (SELECT rnd_long(0, 3, 0)) SAMPLE BY 1h")
                    .assertsPlan("""
                            Encode sort light
                              keys: [ts]
                                Async Group By workers: 1
                                  keys: [ts]
                                  keyFunctions: [timestamp_floor_utc('1h',ts)]
                                  values: [sum(v)]
                                  filter: v [thread-safe] > cursor\s
                                    VirtualRecord
                                      functions: [memoize(rnd_long(0,3,0))]
                                        long_sequence count: 1
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: si
                                          intervals: [("2024-01-01T12:00:00.000001Z","MAX")]
                            """);
            assertQuery("SELECT ts, sum(v) FROM si WHERE ts > dateadd('d', -1, now()) AND v > (SELECT max(su.x) FROM su CROSS JOIN sw) SAMPLE BY 1h")
                    .withPlan("""
                            Encode sort light
                              keys: [ts]
                                Async Group By workers: 1
                                  keys: [ts]
                                  keyFunctions: [timestamp_floor_utc('1h',ts)]
                                  values: [sum(v)]
                                  filter: v [thread-safe] > cursor\s
                                    GroupBy vectorized: false
                                      values: [max(x)]
                                        SelectedRecord
                                            Cross Join
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: su
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: sw
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: si
                                          intervals: [("2024-01-01T12:00:00.000001Z","MAX")]
                            """)
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tsum
                            2024-01-01T12:00:00.000000Z\t8
                            2024-01-02T03:00:00.000000Z\t16
                            """);
            assertQuery("SELECT ts, sum(v) FROM si WHERE ts > dateadd('d', -1, now()) AND v > (SELECT max(x) FROM su) SAMPLE BY 1h")
                    .withPlan("""
                            Async Stream Group By workers: 1
                              keys: [ts]
                              keyFunctions: [timestamp_floor_utc('1h',ts)]
                              values: [sum(v)]
                              filter: v [thread-safe] > cursor\s
                                Async Group By workers: 1
                                  vectorized: true
                                  values: [max(x)]
                                  filter: null
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: su
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: si
                                      intervals: [("2024-01-01T12:00:00.000001Z","MAX")]
                            """)
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-01-01T12:00:00.000000Z\t8
                            2024-01-02T03:00:00.000000Z\t16
                            """);
            // a sub-query bound of the designated timestamp itself prunes either way, but SAMPLE BY streams only
            // over a stable one
            assertQuery("SELECT ts, sum(v) FROM si WHERE ts >= (SELECT max(su.ts) FROM su CROSS JOIN sw) SAMPLE BY 1h")
                    .withPlan("""
                            Encode sort light
                              keys: [ts]
                                Async Group By workers: 1
                                  keys: [ts]
                                  keyFunctions: [timestamp_floor_utc('1h',ts)]
                                  values: [sum(v)]
                                  filter: null
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: si
                                          intervals: [("2024-01-02T00:00:00.000000Z","MAX")]
                            """)
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tsum
                            2024-01-02T03:00:00.000000Z\t16
                            """);
            assertQuery("SELECT ts, sum(v) FROM si WHERE ts = (SELECT max(ts) FROM su) SAMPLE BY 1h")
                    .withPlan("""
                            Async Stream Group By workers: 1
                              keys: [ts]
                              keyFunctions: [timestamp_floor_utc('1h',ts)]
                              values: [sum(v)]
                                PageFrame
                                    Row forward scan
                                    Interval forward scan on: si
                                      intervals: [("2024-01-02T00:00:00.000000Z","2024-01-02T00:00:00.000000Z")]
                            """)
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("ts\tsum\n");
        });
    }

    @Test
    public void testSubsampleKeepFlagFusion() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_keep (id INT, flag BOOLEAN, ts TIMESTAMP) TIMESTAMP(ts)");
            execute("""
                    INSERT INTO lp_keep VALUES
                        (1, true, '2024-01-01T00:00:01'), (2, false, '2024-01-01T00:00:02'), (3, true, '2024-01-01T00:00:03'),
                        (4, false, '2024-01-01T00:00:04'), (5, true, '2024-01-01T00:00:05')
                    """);
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            // the window that computes the keep flag also drops the rows the flag rejects
            assertQuery("SELECT id, flag FROM (SELECT id, flag, ts FROM lp_keep SUBSAMPLE uniform(3))")
                    .withPlanContaining("CachedWindowLightSelect")
                    .returns("""
                            id\tflag
                            1\ttrue
                            3\ttrue
                            5\ttrue
                            """);
        });
    }

    @Test
    public void testUnreachableWildcardHolder() throws Exception {
        // the legacy planner keeps the sub-query whole, which this test covers
        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (a LONG, b LONG)");
            try (
                    io.questdb.legacy.griffin.SqlCompiler parsedCompiler = LegacyPlannerImpl.getSqlCompiler(engine);
                    io.questdb.legacy.griffin.SqlCompiler optimisedCompiler = LegacyPlannerImpl.getSqlCompiler(engine)
            ) {
                final IQueryModel parsed = parsedCompiler.testParseExpression(
                        "(SELECT count() FROM (SELECT * FROM x))",
                        QueryModel.FACTORY.newInstance()
                ).queryModel;
                final LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = new LowerCaseCharSequenceObjHashMap<>();
                final SqlUtil.ViewWildcardSources wildcardSources = new SqlUtil.ViewWildcardSources();
                SqlUtil.collectTableAndColumnReferences(engine, parsed, dependencies, wildcardSources);
                Assert.assertEquals("{x=[]}", dependenciesOf(dependencies));

                // The recorded holder is outside this graph: it must not lend '*' just because it has no top-down columns.
                final IQueryModel optimised = optimisedCompiler.generateExecutionModel("SELECT a FROM x", sqlExecutionContext).getQueryModel();
                SqlUtil.collectTableColumnReads(engine, optimised, dependencies, wildcardSources, new SqlUtil.ViewCompileRecord(), true);
                Assert.assertEquals("{x=[a]}", dependenciesOf(dependencies));
            }
        });
    }

    @Test
    public void testViewRevalidation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lb (x INT, y INT)");
            execute("CREATE TABLE nb (x INT, y INT)");
            execute("INSERT INTO lb VALUES (1, 2)");
            // a new view queues its check, which the view job runs with the planner the server selects
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "false");
            execute("CREATE VIEW nv AS (SELECT x, y FROM nb)");
            execute("CREATE VIEW nx AS (SELECT x FROM nb)");
            execute("ALTER TABLE nb DROP COLUMN y");
            final int compilesBeforeNewCheck = COMPILER_FACTORY.getLegacyCompiles();
            drainViewQueue();
            Assert.assertEquals(compilesBeforeNewCheck, COMPILER_FACTORY.getLegacyCompiles());
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            execute("CREATE VIEW lv AS (SELECT x, y FROM lb)");
            execute("ALTER TABLE lb DROP COLUMN y");
            final int compilesBeforeLegacyCheck = COMPILER_FACTORY.getLegacyCompiles();
            drainViewQueue();
            Assert.assertTrue(COMPILER_FACTORY.getLegacyCompiles() > compilesBeforeLegacyCheck);
            assertViewState("""
                    lv\tInvalid column: y\tinvalid
                    nv\tInvalid column: y\tinvalid
                    nx\t\tvalid
                    """);
            execute("ALTER TABLE lb ADD COLUMN y LONG");
            execute("COMPILE VIEW lv");
            drainViewQueue();
            assertViewState("""
                    lv\t\tvalid
                    nv\tInvalid column: y\tinvalid
                    nx\t\tvalid
                    """);
            assertQuery("SELECT * FROM lv")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\ty
                            1\tnull
                            """);
        });
    }

    // Compiles sql on the legacy planner with the configuration getter of faultMethod failing, expecting the factory
    // constructor that reads it to throw after adopting its inputs, then checks every owned function and table function
    // closed once, and that the statement still runs.
    private static void assertConstructorFailureClosesOnce(
            FaultInjectingConfiguration config,
            CairoEngine faultEngine,
            SqlExecutionContext context,
            OwnershipFixture fixture,
            String sql,
            String planFragment,
            String expected
    ) throws Exception {
        try (SqlCompiler compiler = faultEngine.getSqlCompiler()) {
            TestUtils.assertContains(printSql(compiler, context, "EXPLAIN " + sql), planFragment);
            fixture.reset();
            config.setArmed(true);
            try {
                Assert.assertThrows(sql, FaultInjectedException.class, () -> compiler.compile(sql, context));
            } finally {
                config.setArmed(false);
            }
            fixture.assertAllClosedOnce();
            TestUtils.assertEquals(sql, expected, printSql(compiler, context, sql));
        }
    }

    private static void assertConstructorFailuresCloseOnce(FaultMethod faultMethod, ConstructorFailures failures) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
        final FaultInjectingConfiguration config = new FaultInjectingConfiguration(configuration, faultMethod, null, false);
        assertMemoryLeak(() -> {
            try (
                    CairoEngine faultEngine = new CairoEngine(config);
                    SqlExecutionContext context = new SqlExecutionContextImpl(faultEngine, 4)
                            .with(faultEngine.getConfiguration().getFactoryProvider().getSecurityContextFactory().getRootContext(), null);
                    OwnershipFixture fixture = new OwnershipFixture(LegacyPlannerImpl.getFunctionFactoryCache(faultEngine))
            ) {
                faultEngine.execute("CREATE TABLE t (ts TIMESTAMP, s SYMBOL, s2 SYMBOL, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
                faultEngine.execute("""
                        INSERT INTO t VALUES
                        ('2024-01-01T00:00:00', 'a', 'x', 1),
                        ('2024-01-02T00:00:00', 'b', 'y', 2),
                        ('2024-01-03T00:00:00', 'a', 'y', 3)
                        """, context);
                faultEngine.execute("CREATE TABLE ti (ts TIMESTAMP, s SYMBOL INDEX, v LONG) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
                faultEngine.execute("INSERT INTO ti SELECT ts, s, v FROM t", context);
                faultEngine.execute("CREATE TABLE tc (ts TIMESTAMP, val DOUBLE) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
                faultEngine.execute("INSERT INTO tc VALUES ('2024-01-01T00:00:00', 10.0), ('2024-01-01T01:00:00', 20.0)", context);
                faultEngine.execute("ALTER TABLE tc ADD COLUMN sym SYMBOL", context);
                faultEngine.execute("INSERT INTO tc VALUES ('2024-01-01T02:00:00', 30.0, 'A')", context);
                faultEngine.execute("ALTER TABLE tc ALTER COLUMN sym ADD INDEX TYPE POSTING INCLUDE (ts, val)", context);
                faultEngine.releaseAllWriters();
                faultEngine.releaseAllReaders();
                fixture.table("ts", ColumnType.TIMESTAMP, "k", ColumnType.VARCHAR, "id", ColumnType.LONG).timestamp(0).isRandomAccess = true;
                fixture.table("id", ColumnType.LONG);
                fixture.setLongRuntimeConstant(false);
                failures.assertCloseOnce(config, faultEngine, context, fixture);
            }
        });
    }

    private static void assertLegacy(boolean expected) throws SqlException {
        final int compilesBefore = COMPILER_FACTORY.getLegacyCompiles();
        try (SqlCompiler compiler = engine.getSqlCompiler()) {
            final CompiledQuery cq = compiler.compile("SELECT * FROM t WHERE x > 5", sqlExecutionContext);
            try (RecordCursorFactory ignored = cq.getRecordCursorFactory()) {
                Assert.assertEquals(!expected, cq.isCompiledByLogicalPlanner());
                Assert.assertEquals(expected ? compilesBefore + 1 : compilesBefore, COMPILER_FACTORY.getLegacyCompiles());
            }
        }
    }

    // The name of the method or constructor whose body holds pos in a source stripped of comments and strings, or null
    // when no method holds it.
    private static void assertCoveringReverseFrames(String sql, boolean expected) throws SqlException {
        try (RecordCursorFactory factory = select(sql)) {
            RecordCursorFactory covering = factory;
            while (covering != null && !(covering instanceof CoveringIndexRecordCursorFactory)) {
                covering = covering.getBaseFactory();
            }
            Assert.assertNotNull(sql, covering);
            Assert.assertEquals(sql, expected, covering.supportsReversePageFrameCursor());
        }
    }

    private static void assertStableAcrossRewinds(String sql, String planFragment, boolean expected) throws SqlException {
        final int compilesBefore = COMPILER_FACTORY.getLegacyCompiles();
        final StringSink plan = new StringSink();
        printSql("EXPLAIN " + sql, plan);
        TestUtils.assertContains(sql, plan, planFragment);
        try (RecordCursorFactory factory = select(sql)) {
            Assert.assertEquals(sql, compilesBefore + 2, COMPILER_FACTORY.getLegacyCompiles());
            Assert.assertEquals(sql + '\n' + plan, expected, factory.isStableAcrossRewinds());
        }
    }

    private static void assertTableFunctionConstness(
            io.questdb.legacy.griffin.SqlCompiler compiler,
            FunctionParser parser,
            String expression,
            boolean isRuntimeConstant
    ) throws SqlException {
        final Function function = parser.parseFunction(
                compiler.testParseExpression(expression, QueryModel.FACTORY.newInstance()),
                EmptyRecordMetadata.INSTANCE,
                sqlExecutionContext
        );
        try {
            Assert.assertEquals(ColumnType.CURSOR, function.getType());
            Assert.assertEquals(isRuntimeConstant, function.isRuntimeConstant());
        } finally {
            Misc.free(function);
        }
    }

    private static String enclosingMethod(String source, int pos) {
        int depth = 0;
        for (int i = pos - 1; i >= 0; i--) {
            final char c = source.charAt(i);
            if (c == '}') {
                depth++;
            } else if (c == '{') {
                if (depth > 0) {
                    depth--;
                } else {
                    final String name = methodNameBefore(source, i);
                    if (name != null) {
                        return name;
                    }
                }
            }
        }
        return null;
    }

    private static boolean isTypeChecked(String source, String name) {
        return Pattern.compile("instanceof\\s+" + name + "\\b|\\(\\s*" + name + "\\s*\\)\\s*[\\w(]|\\bcase\\s+" + name + "\\s+\\w+\\s*(?:->|:|when)"
                + "|[!=]=\\s*" + name + "\\.class\\b|\\b" + name + "\\.class\\s*(?:[!=]=|\\.isInstance|\\.isAssignableFrom|\\.cast)").matcher(source).find();
    }

    private static int skipWhitespaceBackward(String source, int i) {
        while (i >= 0 && Character.isWhitespace(source.charAt(i))) {
            i--;
        }
        return i;
    }

    // The source with its comments dropped and its string and character literals emptied.
    private static String stripCommentsAndStrings(String source) {
        final StringBuilder stripped = new StringBuilder(source.length());
        for (int i = 0, n = source.length(); i < n; ) {
            final char c = source.charAt(i);
            if (source.startsWith("//", i)) {
                while (i < n && source.charAt(i) != '\n') {
                    i++;
                }
            } else if (source.startsWith("/*", i)) {
                final int end = source.indexOf("*/", i + 2);
                i = end < 0 ? n : end + 2;
                stripped.append(' ');
            } else if (source.startsWith("\"\"\"", i)) {
                for (i += 3; i < n && !source.startsWith("\"\"\"", i); ) {
                    i += source.charAt(i) == '\\' ? 2 : 1;
                }
                i += 3;
                stripped.append("\"\"");
            } else if (c == '"' || c == '\'') {
                for (i++; i < n && source.charAt(i) != c; ) {
                    i += source.charAt(i) == '\\' ? 2 : 1;
                }
                i++;
                stripped.append(c).append(c);
            } else {
                stripped.append(c);
                i++;
            }
        }
        return stripped.toString();
    }

    // The binary name of the type that declares a method at pos, which the type holds directly, not in a nested block.
    private static String declaringType(Path file, String source, List<int[]> typeBodies, List<String> typeNames, int pos) {
        int inner = -1;
        for (int i = 0, n = typeBodies.size(); i < n; i++) {
            final int[] body = typeBodies.get(i);
            if (body[0] < pos && pos < body[1] && (inner < 0 || body[0] > typeBodies.get(inner)[0])) {
                inner = i;
            }
        }
        Assert.assertTrue(file + ": no type declares the method at " + pos, inner >= 0);
        final int[] innerBody = typeBodies.get(inner);
        int depth = 0;
        for (int i = innerBody[0] + 1; i < pos; i++) {
            final char c = source.charAt(i);
            depth += c == '{' ? 1 : c == '}' ? -1 : 0;
        }
        Assert.assertEquals(file + ": " + typeNames.get(inner) + " declares the method at " + pos + " in a nested block, such as an anonymous class", 0, depth);
        final StringBuilder name = new StringBuilder(typeNames.get(inner));
        for (int i = inner - 1; i >= 0; i--) {
            final int[] body = typeBodies.get(i);
            if (body[0] < innerBody[0] && innerBody[1] < body[1]) {
                name.insert(0, '$').insert(0, typeNames.get(i));
            }
        }
        return name.toString();
    }

    // Every isStableWithinExecution() and isNonDeterministic() a function outside the legacy planner declares, one line
    // each and sorted: the binary name past io.questdb., the method and its body with its whitespace collapsed.
    private static String sharedFunctionAnswers(Path root) throws Exception {
        final Path legacy = root.resolve("legacy");
        final Pattern answer = Pattern.compile("\\bboolean\\s+(isStableWithinExecution|isNonDeterministic)\\s*\\(\\s*\\)\\s*\\{");
        final Pattern type = Pattern.compile("(?<![.\\w])(class|interface|enum|record)\\s+([A-Za-z_]\\w*)\\s*([(<{]|extends|implements|permits)");
        final List<String> answers = new ArrayList<>();
        try (Stream<Path> files = Files.walk(root)) {
            for (Path file : (Iterable<Path>) files.filter(f -> f.toString().endsWith(".java") && !f.startsWith(legacy))::iterator) {
                final String source = stripCommentsAndStrings(Files.readString(file));
                final Matcher method = answer.matcher(source);
                if (!method.find()) {
                    continue;
                }
                final List<int[]> typeBodies = new ArrayList<>();
                final List<String> typeNames = new ArrayList<>();
                final Matcher declaration = type.matcher(source);
                while (declaration.find()) {
                    final int open = source.indexOf('{', declaration.start(3));
                    typeBodies.add(new int[]{open, matchingBrace(source, open)});
                    typeNames.add(declaration.group(2));
                }
                final String directory = root.relativize(file.getParent()).toString().replace(File.separatorChar, '.');
                final String pkg = directory.isEmpty() ? "io.questdb" : "io.questdb." + directory;
                do {
                    final String typeName = declaringType(file, source, typeBodies, typeNames, method.start());
                    if (Function.class.isAssignableFrom(Class.forName(pkg + '.' + typeName, false, LegacyPlannerTest.class.getClassLoader()))) {
                        final int open = method.end() - 1;
                        final String body = source.substring(open + 1, matchingBrace(source, open)).replaceAll("\\s+", " ").trim();
                        answers.add(pkg.substring("io.questdb.".length()) + '.' + typeName + '.' + method.group(1) + ": " + body);
                    }
                } while (method.find());
            }
        }
        answers.sort(String::compareTo);
        final StringBuilder sorted = new StringBuilder();
        for (int i = 0, n = answers.size(); i < n; i++) {
            sorted.append(answers.get(i)).append('\n');
        }
        return sorted.toString();
    }

    // The class or interface of the source that extends or implements the named type, past type parameters and arguments.
    private static String subclassOf(String source, String name) {
        final Matcher declaration = Pattern.compile("\\b(?:class|interface)\\s+(\\w+)\\s*(?:<[^{]*?>)?\\s*((?:extends|implements)[^{]*)\\{").matcher(source);
        final Pattern type = Pattern.compile("\\b" + name + "\\b");
        while (declaration.find()) {
            String supertypes = declaration.group(2);
            for (String previous = null; !supertypes.equals(previous); ) {
                previous = supertypes;
                supertypes = supertypes.replaceAll("<[^<>]*>", "");
            }
            if (type.matcher(supertypes).find()) {
                return declaration.group(1);
            }
        }
        return null;
    }

    // The main sources of io.questdb, found from the working directory or the test classes, so a scan never passes
    // for want of sources.
    private static Path mainSources() throws Exception {
        final Path workingDirectory = Paths.get(System.getProperty("user.dir")).toAbsolutePath();
        final Path testClasses = Paths.get(LegacyPlannerTest.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        for (Path start : new Path[]{workingDirectory, testClasses}) {
            for (Path dir = start; dir != null; dir = dir.getParent()) {
                for (Path module : new Path[]{dir, dir.resolve("core")}) {
                    final Path sources = module.resolve(Paths.get("src", "main", "java", "io", "questdb"));
                    if (Files.isRegularFile(sources.resolve(Paths.get("legacy", "package-info.java")))) {
                        return sources;
                    }
                }
            }
        }
        throw new AssertionError("no main sources above " + workingDirectory + " or " + testClasses);
    }

    private static int matchingBrace(String source, int open) {
        int depth = 0;
        for (int i = open, n = source.length(); i < n; i++) {
            final char c = source.charAt(i);
            if (c == '{') {
                depth++;
            } else if (c == '}' && --depth == 0) {
                return i;
            }
        }
        throw new AssertionError("unbalanced braces");
    }

    // The name of the method or constructor whose body opens at brace, or null when the brace opens another block: a
    // type, a lambda, an anonymous class, a control statement or an initializer.
    private static String methodNameBefore(String source, int brace) {
        int i = skipWhitespaceBackward(source, brace - 1);
        int clauseStart = i;
        while (clauseStart >= 0 && (Character.isJavaIdentifierPart(source.charAt(clauseStart)) || Character.isWhitespace(source.charAt(clauseStart))
                || source.charAt(clauseStart) == '.' || source.charAt(clauseStart) == ',')) {
            clauseStart--;
        }
        if (source.substring(clauseStart + 1, i + 1).trim().startsWith("throws ")) {
            i = skipWhitespaceBackward(source, clauseStart);
        }
        if (i < 0 || source.charAt(i) != ')') {
            return null;
        }
        for (int parens = 0; i >= 0; i--) {
            final char c = source.charAt(i);
            if (c == ')') {
                parens++;
            } else if (c == '(' && --parens == 0) {
                break;
            }
        }
        final int nameEnd = skipWhitespaceBackward(source, i - 1);
        int nameStart = nameEnd;
        while (nameStart >= 0 && Character.isJavaIdentifierPart(source.charAt(nameStart))) {
            nameStart--;
        }
        final String name = source.substring(nameStart + 1, nameEnd + 1);
        if (name.isEmpty() || CONTROL_STATEMENTS.contains(name)) {
            return null;
        }
        final int previous = skipWhitespaceBackward(source, nameStart);
        if (previous >= 2 && source.startsWith("new", previous - 2) && (previous == 2 || !Character.isJavaIdentifierPart(source.charAt(previous - 3)))) {
            return null;
        }
        return name;
    }

    private static String packageOf(String path) {
        final int slash = path.lastIndexOf('/');
        return "io.questdb" + (slash < 0 ? "" : '.' + path.substring(0, slash).replace('/', '.'));
    }

    private static void assertLegacyRows(String sql, String expected) throws SqlException {
        final int compilesBefore = COMPILER_FACTORY.getLegacyCompiles();
        final StringSink actual = new StringSink();
        printSql(sql, actual);
        Assert.assertEquals(sql, compilesBefore + 1, COMPILER_FACTORY.getLegacyCompiles());
        TestUtils.assertEquals(sql, expected, actual);
    }

    // Asserts the rows of a SAMPLE BY statement that the legacy planner runs on its SAMPLE BY cursor, and that the new
    // planner returns the same rows.
    private static void assertLegacyCursorRows(String sql, String expected) throws SqlException {
        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
        final StringSink plan = new StringSink();
        printSql("EXPLAIN " + sql, plan);
        TestUtils.assertContains(sql, plan, "Sample By\n");
        assertLegacyRows(sql, expected);
        assertPlannersAgree(sql);
    }

    private static void assertPlannersAgree(String sql) throws SqlException {
        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "false");
        final int compilesBefore = COMPILER_FACTORY.getLegacyCompiles();
        final StringSink expected = new StringSink();
        printSql(sql, expected);
        Assert.assertEquals(sql, compilesBefore, COMPILER_FACTORY.getLegacyCompiles());
        Assert.assertTrue(sql + '\n' + expected, expected.toString().indexOf('\n') < expected.length() - 1);
        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
        final StringSink actual = new StringSink();
        printSql(sql, actual);
        Assert.assertEquals(sql, compilesBefore + 1, COMPILER_FACTORY.getLegacyCompiles());
        TestUtils.assertEquals(sql, expected, actual);
    }

    private static void createTables() throws SqlException {
        execute("""
                CREATE TABLE t AS (
                    SELECT x, timestamp_sequence('2024-01-01', 15 * 60 * 1_000_000L) ts, ('k' || (x % 3))::SYMBOL s, (x * 7 % 11)::DOUBLE d
                    FROM long_sequence(40)
                ) TIMESTAMP(ts) PARTITION BY HOUR
                """);
        execute("""
                CREATE TABLE u AS (
                    SELECT ('k' || (x % 4))::SYMBOL s, x v, timestamp_sequence('2024-01-01T00:07', 60 * 60 * 1_000_000L) ts
                    FROM long_sequence(6)
                ) TIMESTAMP(ts) PARTITION BY DAY
                """);
    }

    private static StringSink printSql(SqlCompiler compiler, SqlExecutionContext context, String sql) throws SqlException {
        final StringSink sink = new StringSink();
        try (
                RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            final RecordMetadata metadata = factory.getMetadata();
            CursorPrinter.println(metadata, sink);
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                CursorPrinter.println(record, metadata, sink);
            }
        }
        return sink;
    }

    private static void printCursor(RecordCursorFactory factory, StringSink sink) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            final RecordMetadata metadata = factory.getMetadata();
            CursorPrinter.println(metadata, sink);
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                CursorPrinter.println(record, metadata, sink);
            }
        }
    }

    // Asserts that no object the references hold outlives a few garbage collections: nothing, such as a pooled
    // compiler, keeps it.
    private static void assertCollected(ObjList<WeakReference<Object>> references) {
        int retainedCount = references.size();
        for (int attempt = 0; attempt < 10 && retainedCount > 0; attempt++) {
            System.gc();
            retainedCount = 0;
            for (int i = 0, n = references.size(); i < n; i++) {
                if (references.getQuick(i).get() != null) {
                    retainedCount++;
                }
            }
        }
        Assert.assertEquals("objects of the propagation that outlive it", 0, retainedCount);
    }

    // the sum of the columns a(lo) to a(hi - 1), added in pairs
    private static void balancedSum(StringSink sink, int lo, int hi) {
        if (hi - lo == 1) {
            sink.put('a').put(lo);
            return;
        }
        final int mid = (lo + hi) >>> 1;
        sink.put('(');
        balancedSum(sink, lo, mid);
        sink.put(" + ");
        balancedSum(sink, mid, hi);
        sink.put(')');
    }

    // the SELECT of the columns a1 to a(n-1) of a sub-query whose column a(i+1) adds the term to ai, and a constant
    private static String chainedColumns(int columnCount, String term) {
        final StringSink viewSql = new StringSink();
        viewSql.put("SELECT ");
        for (int i = 1; i < columnCount; i++) {
            viewSql.put('a').put(i).put(", ");
        }
        viewSql.put("1 one FROM (SELECT c1 a1");
        for (int i = 2; i <= columnCount; i++) {
            viewSql.put(", a").put(i - 1).put(" + ").put(term).put(" a").put(i);
        }
        return viewSql.put(" FROM w_chain)").toString();
    }

    // The SELECT of chainedColumns() with a UNION ALL branch over the sub-query, which the branch's own SELECT, such as
    // "SELECT DISTINCT", reads: its column b1 in place of a1, the constant 0 in place of each other column of the
    // chain, and the expression one in place of the constant one.
    private static String chainedColumnsUnion(int columnCount, String branchSelect, String one, String subQuery) {
        final StringSink viewSql = new StringSink();
        viewSql.put(chainedColumns(columnCount, "c1")).put(" UNION ALL ").put(branchSelect).put(" b1");
        for (int i = 2; i < columnCount; i++) {
            viewSql.put(", 0 z").put(i);
        }
        return viewSql.put(", ").put(one).put(" one FROM (").put(subQuery).put(')').toString();
    }

    // The SELECT of outputs that each add their number to m, the sum of the constants a1 to an of a SELECT that names
    // them like the columns of the sub-query under it, each of which takes x of w_constants. The sum adds the constants
    // in pairs: a chain of a thousand additions takes seconds to compile.
    private static String constantSumOutputs(int constantCount, int outputCount) {
        final StringSink viewSql = new StringSink();
        for (int i = 1; i <= outputCount; i++) {
            viewSql.put(i == 1 ? "SELECT " : ", ").put("m + ").put(i).put(" o").put(i);
        }
        viewSql.put(", b FROM (SELECT ");
        balancedSum(viewSql, 1, constantCount + 1);
        viewSql.put(" m, b FROM (SELECT ");
        for (int i = 1; i <= constantCount; i++) {
            viewSql.put("1 a").put(i).put(", ");
        }
        viewSql.put("b FROM (SELECT ");
        for (int i = 1; i <= constantCount; i++) {
            viewSql.put("x a").put(i).put(", ");
        }
        return viewSql.put("b FROM w_constants)))").toString();
    }

    private static void createViewTables() throws Exception {
        execute("CREATE TABLE x (ts TIMESTAMP, k SYMBOL, a LONG, b LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE TABLE y (ts TIMESTAMP, k SYMBOL, c LONG, d LONG) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("INSERT INTO x VALUES (0, 'k1', 1, 2), (3_600_000_000, 'k1', 3, 4)");
        execute("INSERT INTO y VALUES (0, 'k1', 5, 6), (3_600_000_000, 'k1', 7, 8)");
        drainWalQueue();
    }

    // the dependencies of the view, the tables and the columns of each, sorted
    private static String dependenciesOf(String viewName) {
        final ViewDefinition viewDefinition = getViewDefinition(viewName);
        Assert.assertNotNull(viewDefinition);
        return dependenciesOf(viewDefinition.getDependencies());
    }

    // the tables of the dependencies, and the columns of each, sorted
    private static String dependenciesOf(LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies) {
        final TreeMap<String, TreeSet<String>> sorted = new TreeMap<>();
        final ObjList<CharSequence> tableNames = dependencies.keys();
        for (int i = 0, n = tableNames.size(); i < n; i++) {
            final LowerCaseCharSequenceHashSet columnNames = dependencies.get(tableNames.getQuick(i));
            final TreeSet<String> columns = new TreeSet<>();
            for (int j = 0, m = columnNames.getKeyCount(); j < m; j++) {
                final CharSequence columnName = columnNames.getKey(j);
                if (columnName != null) {
                    columns.add(columnName.toString());
                }
            }
            sorted.put(tableNames.getQuick(i).toString(), columns);
        }
        return sorted.toString();
    }

    // A principal that reads a view, and a base table through it, only on the authority of the view: it is
    // denied SELECT on the columns of every table, and the error lists the columns the read needs.
    private static SqlExecutionContext denyBaseTableSelectContext() {
        return new SqlExecutionContextImpl(engine, 1).with(
                new DenyBaseTableSelectSecurityContext(),
                bindVariableService,
                null,
                -1,
                null
        );
    }

    // Records the SELECT as the definition of the view v with CREATE VIEW, ALTER VIEW and CREATE OR REPLACE
    // VIEW in turn, and runs the assertion after each.
    private static void forEachViewStatement(String viewSql, ViewStatementAssertion assertion) throws Exception {
        forEachViewStatement(viewSql, sqlExecutionContext, assertion);
    }

    // runs the statements in the context
    private static void forEachViewStatement(String viewSql, SqlExecutionContext context, ViewStatementAssertion assertion) throws Exception {
        execute("CREATE VIEW v AS (" + viewSql + ")", context);
        drainWalAndViewQueues();
        assertion.assertView("CREATE VIEW");

        // a definition that reads no table first, so that the statement records every dependency itself
        execute("ALTER VIEW v AS (SELECT x FROM long_sequence(1))", context);
        drainWalAndViewQueues();
        execute("ALTER VIEW v AS (" + viewSql + ")", context);
        drainWalAndViewQueues();
        assertion.assertView("ALTER VIEW");

        execute("ALTER VIEW v AS (SELECT x FROM long_sequence(1))", context);
        drainWalAndViewQueues();
        execute("CREATE OR REPLACE VIEW v AS (" + viewSql + ")", context);
        drainWalAndViewQueues();
        assertion.assertView("CREATE OR REPLACE VIEW");

        execute("DROP VIEW v", context);
        drainWalAndViewQueues();
    }

    private static ViewDefinition getViewDefinition(String viewName) {
        final TableToken viewToken = engine.getTableTokenIfExists(viewName);
        if (viewToken == null) {
            return null;
        }
        return engine.getViewGraph().getViewDefinition(viewToken);
    }

    // Records the SELECT as the definition of the view v, asserts its dependencies, and returns the outputs the second
    // compile, which keeps the sub-query whole, adds to the sets of outputs of the columns, see
    // SqlOptimiser.recordKeptWholeOrigins().
    private static long keptWholeWork(String viewSql, String expectedDependencies) throws Exception {
        final long addCount = SqlOptimiser.getKeptWholeOriginAddCountForTesting();
        execute("CREATE VIEW v AS (" + viewSql + ")");
        drainWalAndViewQueues();
        final long work = SqlOptimiser.getKeptWholeOriginAddCountForTesting() - addCount;
        Assert.assertEquals(expectedDependencies, dependenciesOf("v"));
        execute("DROP VIEW v");
        drainWalAndViewQueues();
        return work;
    }

    private static String print(SqlExecutionContext context, String sql) throws Exception {
        return TestUtils.printSqlToString(engine, context, sql, new StringSink());
    }

    // the SELECT of outputs that each read c1 of w100, and a constant
    private static String sameColumnOutputs(int outputCount) {
        final StringSink viewSql = new StringSink();
        for (int i = 1; i <= outputCount; i++) {
            viewSql.put(i == 1 ? "SELECT " : ", ").put("c1 + ").put(i).put(" o").put(i);
        }
        return viewSql.put(", 1 one FROM (SELECT * FROM w100)").toString();
    }

    // The columns the dependencies of the view lend, with the columns of a table a "*" lends listed in its place, and
    // null for a view that reads another view: those the view lends to every read, and, with isOtherReadLent, those it
    // lends only to the reads that set none of its variables, without their mark. A table the view lends no column of
    // is left out: a read through a view that scans no column of a table authorizes nothing of it.
    private static @Nullable String scannedDependenciesOf(String viewName, boolean isOtherReadLent) {
        final ViewDefinition viewDefinition = getViewDefinition(viewName);
        Assert.assertNotNull(viewDefinition);
        final LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = viewDefinition.getDependencies();
        final TreeMap<String, TreeSet<String>> sorted = new TreeMap<>();
        final ObjList<CharSequence> tableNames = dependencies.keys();
        for (int i = 0, n = tableNames.size(); i < n; i++) {
            final String tableName = tableNames.getQuick(i).toString();
            if (engine.verifyTableName(tableName).isView()) {
                return null;
            }
            final LowerCaseCharSequenceHashSet columnNames = dependencies.get(tableName);
            final TreeSet<String> columns = new TreeSet<>();
            if (columnNames.contains("*") || (isOtherReadLent && columnNames.contains(ViewDefinition.OTHER_READ_WILDCARD))) {
                try (TableMetadata metadata = engine.getTableMetadata(engine.verifyTableName(tableName))) {
                    for (int j = 0, m = metadata.getColumnCount(); j < m; j++) {
                        columns.add(metadata.getColumnName(j));
                    }
                }
            } else {
                for (int j = 0, m = columnNames.getKeyCount(); j < m; j++) {
                    final CharSequence columnName = columnNames.getKey(j);
                    if (columnName != null) {
                        if (columnName.charAt(0) != ViewDefinition.OTHER_READ_COLUMN_PREFIX) {
                            columns.add(columnName.toString());
                        } else if (isOtherReadLent) {
                            columns.add(columnName.subSequence(1, columnName.length()).toString());
                        }
                    }
                }
            }
            if (!columns.isEmpty()) {
                sorted.put(tableName, columns);
            }
        }
        return sorted.toString();
    }

    // the dependencies in the definition file of the view, which a restart reads back
    private static String storedDependenciesOf(String viewName) {
        try (BlockFileReader reader = new BlockFileReader(configuration); io.questdb.std.str.Path path = new io.questdb.std.str.Path()) {
            path.of(configuration.getDbRoot());
            final ViewDefinition viewDefinition = new ViewDefinition();
            ViewDefinition.readFrom(viewDefinition, reader, path, path.size(), engine.verifyTableName(viewName));
            return dependenciesOf(viewDefinition.getDependencies());
        }
    }

    private void assertViewState(String expected) throws Exception {
        // the view graph lives in memory, which assertQuery()'s leak check clears
        assertQuery("SELECT view_name, invalidation_reason, view_status FROM views() ORDER BY view_name")
                .noLeakCheck()
                .returns("view_name\tinvalidation_reason\tview_status\n" + expected);
    }

    // Asserts that the dependencies CREATE VIEW records for the SELECT of a view list, for each table, the columns
    // the reads of the view scan, with every column of a table a "*" lends: the read that counts the rows of the
    // view, and each read that names one output of it alone, without a filter and with a filter on the output, which
    // between them scan every column a read of the view scans, as a read that names several outputs scans what the
    // reads of each of them scan, or less. A filter on an output the SELECT computes stays with the SELECT, which
    // filters the computed output. Each of the reads runs on its own and on a side of a join after the first. The
    // reads go through a view of the same SELECT that lends no column, so that each authorizes every column it scans
    // as the reader. They do not select from the SELECT inline: the new planner authorizes an inline read of a table
    // by the columns its text references too, see ScanPlan.markReferencedColumns(), such as every column of x for
    // SELECT a FROM (SELECT * FROM x), while a read through the view authorizes only the columns it scans. A view
    // that reads another one authorizes the columns of the tables that view reads through it, and passes.
    // The columns the view lends to every read, a reader that sets a variable of the view included, are those the read
    // of every output scans, as the plan of the view's own SELECT does.
    private void assertDependenciesScanned(String viewSql) throws Exception {
        execute("CREATE VIEW v_scanned AS (" + viewSql + ")");
        drainWalAndViewQueues();
        try {
            final String expectedScans = scannedDependenciesOf("v_scanned", true);
            final String expectedPlanScans = scannedDependenciesOf("v_scanned", false);
            if (expectedScans == null) {
                return;
            }
            // the view lends no column of the tables it reads
            final LowerCaseCharSequenceObjHashMap<LowerCaseCharSequenceHashSet> dependencies = getViewDefinition("v_scanned").getDependencies();
            final ObjList<CharSequence> tableNames = dependencies.keys();
            for (int i = 0, n = tableNames.size(); i < n; i++) {
                dependencies.put(tableNames.getQuick(i), new LowerCaseCharSequenceHashSet());
            }
            final ScanRecordingSecurityContext planSecurityContext = new ScanRecordingSecurityContext();
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(planSecurityContext, bindVariableService, null, -1, null)) {
                print(context, "SELECT * FROM v_scanned");
            }
            Assert.assertEquals(viewSql, expectedPlanScans, planSecurityContext.toString());
            final ObjList<String> reads = new ObjList<>();
            reads.add("SELECT count() FROM v_scanned");
            reads.add("SELECT count() FROM long_sequence(1) CROSS JOIN v_scanned");
            try (RecordCursorFactory factory = select(viewSql)) {
                final RecordMetadata metadata = factory.getMetadata();
                for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                    reads.add("SELECT \"" + metadata.getColumnName(i) + "\" FROM v_scanned");
                    reads.add("SELECT v.\"" + metadata.getColumnName(i) + "\" FROM long_sequence(1) CROSS JOIN v_scanned v");
                    // an array has no IS NOT NULL
                    if (!ColumnType.isArray(metadata.getColumnType(i))) {
                        reads.add("SELECT \"" + metadata.getColumnName(i) + "\" FROM v_scanned WHERE \"" + metadata.getColumnName(i) + "\" IS NOT NULL");
                        reads.add("SELECT v.\"" + metadata.getColumnName(i) + "\" FROM long_sequence(1) CROSS JOIN v_scanned v WHERE v.\"" + metadata.getColumnName(i) + "\" IS NOT NULL");
                    }
                }
            }
            final ScanRecordingSecurityContext securityContext = new ScanRecordingSecurityContext();
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(securityContext, bindVariableService, null, -1, null)) {
                for (int i = 0, n = reads.size(); i < n; i++) {
                    print(context, reads.getQuick(i));
                }
            }
            Assert.assertEquals(viewSql, expectedScans, securityContext.toString());
        } finally {
            execute("DROP VIEW v_scanned");
            drainWalAndViewQueues();
        }
    }

    // Asserts that a principal with no permission on the columns of the base tables cannot read through
    // the view, by overriding a variable the view declares OVERRIDABLE, a column the view does not read.
    private void assertOverrideDenied(String viewSql, String readSql, String expectedFailure) throws Exception {
        assertReadDenied(viewSql, readSql, expectedFailure);
    }

    // Asserts that the read of the view fails for a principal with no permission on the columns of the base tables,
    // whether CREATE VIEW, ALTER VIEW or CREATE OR REPLACE VIEW records the view.
    private void assertReadDenied(String viewSql, String readSql, String expectedFailure) throws Exception {
        forEachViewStatement(viewSql, statement -> {
            try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                assertQuery(readSql).withContext(context).noLeakCheck().failsWith(expectedFailure);
            } catch (AssertionError e) {
                throw new AssertionError(statement + ": " + viewSql, e);
            }
        });
    }

    private void assertReads(String viewSql, String expectedDependencies, String... reads) throws Exception {
        assertReads(true, viewSql, expectedDependencies, reads);
    }

    // Asserts the dependency map CREATE VIEW, ALTER VIEW and CREATE OR REPLACE VIEW give the SELECT of a view, that,
    // when isScanned holds, it lists the columns the reads of the view scan, see assertDependenciesScanned(), and that
    // a principal with no permission on the columns of the base tables runs each of the reads of the view as a
    // principal with every permission does.
    private void assertReads(boolean isScanned, String viewSql, String expectedDependencies, String... reads) throws Exception {
        if (isScanned) {
            assertDependenciesScanned(viewSql);
        }
        forEachViewStatement(viewSql, statement -> {
            assertViewDependencies(viewSql, expectedDependencies, null, statement);
            try (SqlExecutionContext context = denyBaseTableSelectContext()) {
                for (String read : reads) {
                    final String expected = print(sqlExecutionContext, read);
                    assertQuery(read)
                            .withContext(context)
                            .noLeakCheck()
                            .inferTimestamp()
                            .inferRandomAccess()
                            .sizeMayVary()
                            .returns(expected);
                }
            } catch (AssertionError e) {
                throw new AssertionError(statement + ": " + viewSql, e);
            }
        });
    }

    private void assertViewDependencies(String viewSql, String expectedDependencies, @Nullable String expectedReadFailure, String statement) throws Exception {
        Assert.assertEquals(statement + ": " + viewSql, expectedDependencies, dependenciesOf("v"));
        Assert.assertEquals(statement + ": " + viewSql, expectedDependencies, storedDependenciesOf("v"));
        try (SqlExecutionContext context = denyBaseTableSelectContext()) {
            if (expectedReadFailure == null) {
                // The views differ in timestamp, size and random access, which the read infers. It returns the
                // rows a principal with every permission reads.
                final String expected = print(sqlExecutionContext, "SELECT * FROM v");
                assertQuery("SELECT * FROM v")
                        .withContext(context)
                        .noLeakCheck()
                        .inferTimestamp()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns(expected);
            } else {
                assertQuery("SELECT * FROM v").withContext(context).noLeakCheck().failsWith(expectedReadFailure);
            }
        } catch (AssertionError e) {
            throw new AssertionError(statement + ": " + viewSql, e);
        }
    }

    @FunctionalInterface
    private interface ConstructorFailures {
        void assertCloseOnce(FaultInjectingConfiguration config, CairoEngine faultEngine, SqlExecutionContext context, OwnershipFixture fixture) throws Exception;
    }

    @FunctionalInterface
    private interface ViewStatementAssertion {
        void assertView(String statement) throws Exception;
    }

    private static class DenyBaseTableSelectSecurityContext extends AllowAllSecurityContext {
        @Override
        public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
            final CairoException e = CairoException.nonCritical()
                    .put("permission denied [table=").put(tableToken.getTableName())
                    .put(", columns=");
            for (int i = 0, n = columnNames.size(); i < n; i++) {
                if (i > 0) {
                    e.put(',');
                }
                e.put(columnNames.getQuick(i));
            }
            throw e.put(']');
        }
    }

    /**
     * Grants everything, and records the columns of each table a read authorizes: a read that selects from a table
     * itself authorizes every column its scan reads, see {@code AbstractPartitionFrameCursorFactory.authorizeSelect()}.
     */
    private static final class ScanRecordingSecurityContext extends AllowAllSecurityContext {
        private final TreeMap<String, TreeSet<String>> scannedColumns = new TreeMap<>();

        @Override
        public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
            final TreeSet<String> columns = scannedColumns.computeIfAbsent(tableToken.getTableName(), tableName -> new TreeSet<>());
            for (int i = 0, n = columnNames.size(); i < n; i++) {
                columns.add(columnNames.getQuick(i).toString());
            }
        }

        @Override
        public void authorizeSelectOnAnyColumn(TableToken tableToken) {
            scannedColumns.computeIfAbsent(tableToken.getTableName(), tableName -> new TreeSet<>());
        }

        @Override
        public String toString() {
            return scannedColumns.toString();
        }
    }
}
