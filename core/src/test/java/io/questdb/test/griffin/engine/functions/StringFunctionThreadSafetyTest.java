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
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.griffin.engine.functions.constants.CharConstant;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.engine.functions.constants.SymbolConstant;
import io.questdb.griffin.engine.functions.constants.VarcharConstant;
import io.questdb.std.Chars;
import io.questdb.std.Misc;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.griffin.BaseFunctionFactoryTest;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicReference;

/**
 * STRING, VARCHAR, SYMBOL and CHAR functions convert reads in another type through
 * per-instance sinks. Such a function reports {@code isThreadSafe() == false}, so the engine
 * clones it for every parallel worker. A function that reports true serves every getter from
 * state that no getter changes.
 */
public class StringFunctionThreadSafetyTest extends BaseFunctionFactoryTest {
    private static final int READER_COUNT = 4;
    private static final int READS_PER_READER = 500_000;

    @Test
    public void testBindVariablesSharedByReaders() throws Exception {
        // every clone of a query function reads the one instance the bind variable service owns
        assertMemoryLeak(() -> {
            final BindVariableServiceImpl bindVariableService = new BindVariableServiceImpl(configuration);
            bindVariableService.setChar(0, 'é');
            bindVariableService.setStr(1, "né");
            bindVariableService.setVarchar(2, new Utf8String("né"));
            final String[] values = {"é", "né", "né"};
            for (int i = 0; i < values.length; i++) {
                final Function function = bindVariableService.getFunction(i);
                Assert.assertTrue(function.getClass().getName(), function.isThreadSafe());
                assertConcurrentReads(function, values[i]);
            }
        });
    }

    @Test
    public void testConstantsSharedByReaders() throws Exception {
        assertMemoryLeak(() -> {
            final Function[] constants = {
                    CharConstant.newInstance('é'),
                    StrConstant.newInstance("né"),
                    new VarcharConstant("né"),
                    SymbolConstant.newInstance("né"),
            };
            final String[] values = {"é", "né", "né", "né"};
            for (int i = 0; i < constants.length; i++) {
                Assert.assertTrue(constants[i].getClass().getName(), constants[i].isThreadSafe());
                assertConcurrentReads(constants[i], values[i]);
            }
        });
    }

    @Test
    public void testNullCharConstantConversions() {
        final Function function = CharConstant.ZERO;
        Assert.assertNull(function.getStrA(null));
        Assert.assertNull(function.getStrB(null));
        Assert.assertNull(function.getVarcharA(null));
        Assert.assertNull(function.getVarcharB(null));
        Assert.assertEquals(-1, function.getStrLen(null));
        Assert.assertEquals(-1, function.getVarcharSize(null));
    }

    @Test
    public void testThreadSafetyOfStringLikeExpressions() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("x", ColumnType.LONG));
            final FunctionParser functionParser = new FunctionParser(configuration, engine.getFunctionFactoryCache());
            // a LONG column and a constant are thread-safe, so each flag below comes from the
            // function at the root of the expression or from a string-like function under it
            final Object[][] cases = {
                    // constants hold immutable values
                    {"'abc'", true},
                    {"'abc'::VARCHAR", true},
                    {"'a'", true},
                    {"'é'::CHAR", true},
                    // the user functions resolve the identity once, in init(), and only read it after
                    {"current_user()", true},
                    {"session_user()", true},
                    // functions with no string-like part
                    {"x + 1", true},
                    {"x > 0", true},
                    // pass-through functions convert through the sinks of their base class
                    {"CASE WHEN x > 0 THEN 'PNP' ELSE 'QQ' END", false},
                    {"CASE WHEN x > 0 THEN 'PNP'::VARCHAR ELSE 'QQ'::VARCHAR END", false},
                    {"CASE WHEN x > 0 THEN 'P' ELSE 'Q' END", false},
                    {"CASE x WHEN 1 THEN 'PNP' ELSE 'QQ' END", false},
                    {"coalesce(CASE WHEN x > 0 THEN 'PNP' END, 'QQ')", false},
                    {"coalesce(CASE WHEN x > 0 THEN 'PNP'::VARCHAR END, 'QQ'::VARCHAR)", false},
                    {"nullif(CASE WHEN x > 0 THEN 'PNP' ELSE 'QQ' END, 'QQ')", false},
                    {"nullif(CASE WHEN x > 0 THEN 'PNP'::VARCHAR ELSE 'QQ'::VARCHAR END, 'QQ'::VARCHAR)", false},
                    {"nullif(CASE WHEN x > 0 THEN 'P' ELSE 'Q' END, 'Q')", false},
                    // casts that used to follow their argument
                    {"(x > 0)::STRING", false},
                    {"(x > 0)::SYMBOL", false},
                    {"(x > 0)::CHAR", false},
                    {"x::CHAR", false},
                    {"(x > 0)::SYMBOL::STRING", false},
                    {"(x > 0)::SYMBOL::VARCHAR", false},
                    // a consumer follows its string-like argument
                    {"length(CASE WHEN x > 0 THEN 'PNP' ELSE 'QQ' END)", false},
                    {"length_bytes(CASE WHEN x > 0 THEN 'PNP' ELSE 'QQ' END) = 3", false},
            };
            for (Object[] c : cases) {
                final Function function = parseFunction((String) c[0], metadata, functionParser);
                try {
                    Assert.assertEquals((String) c[0], c[1], function.isThreadSafe());
                } finally {
                    Misc.free(function);
                }
            }
        });
    }

    @Test
    public void testCountReadsStayThreadSafeOverStringLikeArgument() throws Exception {
        // the parallel top-K reads count() results from map records without calling the argument
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("x", ColumnType.LONG));
            final FunctionParser functionParser = new FunctionParser(configuration, engine.getFunctionFactoryCache());
            final String[] expressions = {
                    "count(CASE WHEN x > 0 THEN 'PNP' END)",
                    "count(CASE WHEN x > 0 THEN 'PNP'::VARCHAR END)",
                    "count((x > 0)::SYMBOL)",
            };
            for (String expression : expressions) {
                final Function function = parseFunction(expression, metadata, functionParser);
                try {
                    // workers still aggregate through their own clones
                    Assert.assertFalse(expression, function.isThreadSafe());
                    Assert.assertTrue(expression, ((GroupByFunction) function).isReadThreadSafe());
                } finally {
                    Misc.free(function);
                }
            }
        });
    }

    private static void assertConcurrentReads(Function function, String expected) throws Exception {
        final Utf8String expectedUtf8 = new Utf8String(expected);
        final CyclicBarrier barrier = new CyclicBarrier(READER_COUNT);
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final Thread[] readers = new Thread[READER_COUNT];
        for (int i = 0; i < READER_COUNT; i++) {
            readers[i] = new Thread(() -> {
                try {
                    barrier.await();
                    for (int j = 0; j < READS_PER_READER && failure.get() == null; j++) {
                        assertValue(expected, expectedUtf8, function);
                    }
                } catch (Throwable th) {
                    failure.compareAndSet(null, th);
                }
            });
            readers[i].start();
        }
        for (int i = 0; i < READER_COUNT; i++) {
            readers[i].join();
        }
        if (failure.get() != null) {
            throw new AssertionError(function.getClass().getName() + " returned a wrong value to a concurrent reader", failure.get());
        }
    }

    private static void assertValue(String expected, Utf8String expectedUtf8, Function function) {
        final CharSequence strA = function.getStrA(null);
        final CharSequence strB = function.getStrB(null);
        final Utf8Sequence varcharA = function.getVarcharA(null);
        final Utf8Sequence varcharB = function.getVarcharB(null);
        if (strA == null || !Chars.equals(expected, strA)
                || strB == null || !Chars.equals(expected, strB)
                || varcharA == null || !Utf8s.equals(expectedUtf8, varcharA)
                || varcharB == null || !Utf8s.equals(expectedUtf8, varcharB)
                || function.getStrLen(null) != expected.length()
                || function.getVarcharSize(null) != expectedUtf8.size()) {
            throw new AssertionError("expected " + expected);
        }
    }
}
