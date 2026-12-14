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

package io.questdb.test.griffin.engine.functions;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.functions.BinaryFunction;
import io.questdb.griffin.engine.functions.MultiArgFunction;
import io.questdb.griffin.engine.functions.TernaryFunction;
import io.questdb.griffin.engine.functions.UnaryFunction;
import io.questdb.griffin.model.QueryModel;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class FunctionEquivalenceTest extends AbstractCairoTest {

    @Test
    public void testFunctionsOverEquivalentArgsDiffer() throws Exception {
        // A function's value depends on its arguments and on what it does with them: its operation,
        // a constant it holds in a field, the keys of a CASE. Two functions of each arity over
        // equivalent arguments differ in one of those, so neither is equivalent to the other.
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("v", ColumnType.LONG));
            metadata.add(new TableColumnMetadata("i", ColumnType.INT));
            metadata.add(new TableColumnMetadata("d", ColumnType.DOUBLE));
            metadata.add(new TableColumnMetadata("s", ColumnType.STRING));
            final Object[][] pairs = {
                    {"abs(v)", "-v", UnaryFunction.class},
                    {"round(d, 0)", "round(d, -1)", UnaryFunction.class},
                    {"v + i", "v - i", BinaryFunction.class},
                    {"lpad(s, 3, '0')", "rpad(s, 3, '0')", TernaryFunction.class},
                    {"CASE i WHEN 1 THEN v ELSE 0 END", "CASE i WHEN 2 THEN v ELSE 0 END", MultiArgFunction.class}
            };
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                for (Object[] pair : pairs) {
                    final String a = (String) pair[0];
                    final String b = (String) pair[1];
                    final Class<?> arity = (Class<?>) pair[2];
                    try (
                            Function functionA = parseFunction(compiler, a, metadata);
                            Function functionB = parseFunction(compiler, b, metadata)
                    ) {
                        Assert.assertTrue(a, arity.isInstance(functionA));
                        Assert.assertTrue(b, arity.isInstance(functionB));
                        Assert.assertTrue(a, functionA.isEquivalentTo(functionA));
                        Assert.assertFalse(a + " vs " + b, functionA.isEquivalentTo(functionB));
                        Assert.assertFalse(b + " vs " + a, functionB.isEquivalentTo(functionA));
                    }
                }
            }
        });
    }

    private static Function parseFunction(SqlCompiler compiler, String expression, GenericRecordMetadata metadata) throws SqlException {
        return new FunctionParser(configuration, engine.getFunctionFactoryCache())
                .parseFunction(compiler.testParseExpression(expression, QueryModel.FACTORY.newInstance()), metadata, sqlExecutionContext);
    }
}
