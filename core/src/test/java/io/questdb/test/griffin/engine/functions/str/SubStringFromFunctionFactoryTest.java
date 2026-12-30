/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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
package io.questdb.test.griffin.engine.functions.str;

import io.questdb.cairo.sql.Function;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.engine.functions.columns.IntColumn;
import io.questdb.griffin.engine.functions.columns.StrColumn;
import io.questdb.griffin.engine.functions.str.SubStringFromFunctionFactory;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.test.griffin.engine.AbstractFunctionFactoryTest;
import org.junit.Assert;
import org.junit.Test;

/**
 * substring(s, start), also spelled substring(s FROM start). The expected values follow PostgreSQL, where a start before
 * the first character reads from the first one; DuckDB counts a negative start from the end instead.
 */
public class SubStringFromFunctionFactoryTest extends AbstractFunctionFactoryTest {

    @Test
    public void testKeywordSpellingsOverColumnsAndBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE t AS (
                        SELECT x id, CASE x WHEN 1 THEN 'hello' WHEN 2 THEN '' END s,
                               CASE x WHEN 1 THEN 'раз два' WHEN 2 THEN '' END::VARCHAR v
                        FROM long_sequence(3)
                    )""");
            bindVariableService.clear();
            bindVariableService.setInt(0, 3);
            bindVariableService.setInt(1, Numbers.INT_NULL);
            assertQuery("""
                    SELECT id, substring(s FROM 2) f, substring(s FROM 2 FOR 2) ff, substring(s FOR 2) r,
                           length(substring(s FROM 2)) fl, substring(v FROM 2) vf, length(substring(v FROM 2)) vl,
                           substring(s FROM $1) b, length(substring(s FROM $2)) bn, substring(s, 4) c
                    FROM t ORDER BY id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id	f	ff	r	fl	vf	vl	b	bn	c
                            1	ello	el	he	4	аз два	6	llo	-1	lo
                            2\t\t\t\t0\t\t0\t\t-1\t
                            3\t\t\t\t-1\t\t-1\t\t-1\t
                            """);
        });
    }

    @Test
    public void testFunctionProperties() throws Exception {
        final ObjList<Function> args = new ObjList<>();
        args.add(new StrColumn(0));
        args.add(IntColumn.newInstance(1));
        try (Function function = getFunctionFactory().newInstance(0, args, null, configuration, sqlExecutionContext)) {
            Assert.assertEquals("substring", function.getName());
            // a string operation over two columns
            Assert.assertEquals(Function.COMPLEXITY_STRING_OP + 2 * Function.COMPLEXITY_COLUMN, function.getComplexity());
            // the result sinks belong to the function, so each worker reads a clone
            Assert.assertFalse(function.isThreadSafe());
        }
        assertQuery("SELECT substring(s FROM 2) FROM t")
                .ddl("CREATE TABLE t (s STRING)")
                .withBatchPlan("""
                        ---------------------------------------
                        | Id | Operation    | Table | Workers |
                        ---------------------------------------
                        |  0 | Projection   |       |       1 |
                        |  1 | └─Table Scan | t     |       1 |
                        ---------------------------------------
                        
                          0 - columns: [substring(s, 2)]
                        """)
                .assertsPlan("""
                        VirtualRecord
                          functions: [substring(s,2)]
                            PageFrame
                                Row forward scan
                                Frame forward scan on: t
                        """);
    }

    @Test
    public void testMultiByte() throws Exception {
        call("раз два", 2).andAssert("аз два");
        call("раз два", 7).andAssert("а");
        call("раз два", 8).andAssert("");
    }

    @Test
    public void testNull() throws Exception {
        call(null, 2).andAssert(null);
        call(null, Numbers.INT_NULL).andAssert(null);
        call("hello", Numbers.INT_NULL).andAssert(null);
        // NULL constants fold to NULL at binding
        assertQuery("SELECT substring(NULL::STRING FROM 2) IS NULL a, substring('hello' FROM NULL::INT) IS NULL b")
                .expectSize()
                .returns("""
                        a\tb
                        true\ttrue
                        """);
    }

    @Test
    public void testStart() throws Exception {
        call("hello", 1).andAssert("hello");
        call("hello", 2).andAssert("ello");
        call("hello", 5).andAssert("o");
        call("hello", 6).andAssert("");
        call("hello", Integer.MAX_VALUE).andAssert("");
        // a start before the first character reads from the first one
        call("hello", 0).andAssert("hello");
        call("hello", -3).andAssert("hello");
        call("hello", Integer.MIN_VALUE + 1).andAssert("hello");
        call("", 1).andAssert("");
        call("", 0).andAssert("");
    }

    @Override
    protected FunctionFactory getFunctionFactory() {
        return new SubStringFromFunctionFactory();
    }
}
