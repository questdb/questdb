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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryCache;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.constants.TimestampConstant;
import io.questdb.griffin.engine.groupby.vect.VectorAggregateConstructors;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.plan.logical.BoundExpression;
import io.questdb.griffin.plan.logical.FunctionExpression;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import java.time.Instant;
import java.time.ZoneOffset;
import java.util.TreeSet;

/**
 * Checks the declarations a vector GROUP BY plans from against the implementations it runs: the vector implementation
 * of a group by function, see {@link BoundExpression#VECTOR_AGGREGATE}, and the hour of day key, see
 * {@link FunctionFactory#isHourOfDay()}.
 */
public class VectorGroupByDeclarationTest extends AbstractCairoTest {

    @Test
    public void testEveryGroupByOverloadDeclaresItsVectorImplementation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE czw_prices (" + GroupByCallSweep.PRICES_COLUMNS + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            final FunctionFactoryCache cache = engine.getFunctionFactoryCache();
            final TreeSet<String> calls = new TreeSet<>();
            final TreeSet<String> functionNames = new TreeSet<>();
            GroupByCallSweep.collectCalls(cache, "", FunctionFactory::isGroupBy, calls, functionNames);
            final StringBuilder mismatches = new StringBuilder();
            final TreeSet<String> vectorCalls = new TreeSet<>();
            try (
                    RecordCursorFactory table = select("czw_prices");
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    FunctionBindingHarness harness = new FunctionBindingHarness(engine, new FunctionParser(configuration, cache))
            ) {
                final RecordMetadata metadata = table.getMetadata();
                final OutputSchema schema = FunctionBindingHarness.schema(metadata, 0);
                for (String name : functionNames) {
                    for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                        calls.add(name + '(' + metadata.getColumnName(i) + ')');
                    }
                }
                for (String call : calls) {
                    harness.clear();
                    final FunctionExpression bound;
                    try {
                        bound = harness.bindAggregate(compiler.testParseExpression(call, QueryModel.FACTORY.newInstance()), schema, null, sqlExecutionContext);
                    } catch (SqlException e) {
                        // the aggregate takes no such arguments
                        continue;
                    }
                    final int count = bound.getArgumentCount();
                    final boolean hasVectorImplementation = count == 0
                            ? VectorAggregateConstructors.of(bound.getName(), ColumnType.UNDEFINED, true) != null
                            : count == 1 && VectorAggregateConstructors.of(bound.getName(), bound.argumentAt(0).getDataType(), false) != null;
                    final boolean isDeclared = (bound.getFunctionFlags() & BoundExpression.VECTOR_AGGREGATE) != 0;
                    if (isDeclared != hasVectorImplementation) {
                        mismatches.append(call).append(" declared=").append(isDeclared).append('\n');
                    }
                    if (isDeclared) {
                        vectorCalls.add(call);
                    }
                }
            }
            Assert.assertEquals("", mismatches.toString());
            // every entry of the vector implementations: count(), and each name over a column of each type it reads; a
            // SYMBOL casts to the DOUBLE that avg() and sum() read, a cast the vector GROUP BY does not compute
            Assert.assertEquals(
                    "[avg(d), avg(i), avg(l), avg(sh), avg(sym), count(), count(d), count(dt), count(i), count(l), count(ts), count(tsn), count(tsx), "
                            + "ksum(d), max(d), max(dt), max(i), max(l), max(sh), max(ts), max(tsn), max(tsx), "
                            + "min(d), min(dt), min(i), min(l), min(sh), min(ts), min(tsn), min(tsx), "
                            + "nsum(d), sum(d), sum(i), sum(l), sum(l256), sum(sh), sum(sym)]",
                    vectorCalls.toString()
            );
        });
    }

    @Test
    public void testHourOfDayFactoriesReturnTheHourOfTheirTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            final TreeSet<String> signatures = new TreeSet<>();
            final ObjList<FunctionFactory> factories = new ObjList<>();
            engine.getFunctionFactoryCache().getFactories().forEach((name, descriptors) -> {
                for (int i = 0, n = descriptors.size(); i < n; i++) {
                    final FunctionFactoryDescriptor descriptor = descriptors.getQuick(i);
                    if (descriptor.getFactory().isHourOfDay()) {
                        signatures.add(descriptor.getFactory().getSignature());
                        factories.add(descriptor.getFactory());
                    }
                }
            });
            Assert.assertEquals("[hour(N)]", signatures.toString());
            final long[] micros = {0, 3_599_999_999L, 3_600_000_000L, 1_704_164_400_123_456L, -1, -3_600_000_001L};
            for (int i = 0, n = factories.size(); i < n; i++) {
                final FunctionFactory factory = factories.getQuick(i);
                for (long value : micros) {
                    final int expected = Instant.EPOCH.plusNanos(value * 1_000).atZone(ZoneOffset.UTC).getHour();
                    assertHour(factory, new TimestampConstant(value, ColumnType.TIMESTAMP_MICRO), expected);
                    assertHour(factory, new TimestampConstant(value * 1_000 + 999, ColumnType.TIMESTAMP_NANO), expected);
                }
            }
        });
    }

    private static void assertHour(FunctionFactory factory, Function timestamp, int expected) throws SqlException {
        final ObjList<Function> args = new ObjList<>();
        args.add(timestamp);
        final IntList positions = new IntList();
        positions.add(0);
        try (Function hour = factory.newInstance(0, args, positions, configuration, sqlExecutionContext)) {
            Assert.assertEquals(ColumnType.INT, hour.getType());
            Assert.assertEquals(timestamp.toString(), expected, hour.getInt(null));
        }
    }
}
