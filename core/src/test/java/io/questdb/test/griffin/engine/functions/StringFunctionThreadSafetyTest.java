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
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.FunctionParser;
import io.questdb.griffin.engine.functions.CharFunction;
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
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicReference;

/**
 * STRING, VARCHAR, SYMBOL and CHAR functions convert reads in another type through
 * per-instance sinks. Such a function reports {@code isThreadSafe() == false}, so the engine
 * clones it for every parallel worker. A function that reports true serves every getter from
 * state that no getter changes: constants and bind variables hold their converted forms, and
 * CASE and the BOOLEAN casts take every value, in any type, from an argument.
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
    public void testCharConversionsReadTheValueOnce() {
        // a CHAR function may return another value on every read, as rnd_char() does; each
        // conversion must stand for the one value it read
        final SequenceCharFunction function = new SequenceCharFunction('a', 'é');
        TestUtils.assertEquals("a", function.getVarcharA(null));
        function.reset();
        TestUtils.assertEquals("a", function.getVarcharB(null));
        function.reset();
        Assert.assertEquals(1, function.getVarcharSize(null));
        // a NULL read ends the conversion
        final SequenceCharFunction nullFirst = new SequenceCharFunction((char) 0, 'a');
        Assert.assertNull(nullFirst.getVarcharA(null));
        nullFirst.reset();
        Assert.assertNull(nullFirst.getVarcharB(null));
        nullFirst.reset();
        Assert.assertEquals(-1, nullFirst.getVarcharSize(null));
    }

    @Test
    public void testCharVarcharSizeMatchesEncoding() {
        // getVarcharSize() counts the bytes getVarcharA() writes; a lone surrogate becomes '?'
        final char[] values = {'a', '\u007f', '\u0080', 'é', '\u07ff', '\u0800', '€', '\ud800', '\udfff', '\ue000', '\uffff'};
        for (char value : values) {
            final SequenceCharFunction function = new SequenceCharFunction(value);
            final int expectedSize = function.getVarcharA(null).size();
            Assert.assertEquals("char " + (int) value, expectedSize, function.getVarcharSize(null));
        }
        Assert.assertEquals(1, new SequenceCharFunction('a').getVarcharSize(null));
        Assert.assertEquals(2, new SequenceCharFunction('é').getVarcharSize(null));
        Assert.assertEquals(3, new SequenceCharFunction('€').getVarcharSize(null));
        Assert.assertEquals(1, new SequenceCharFunction('\ud800').getVarcharSize(null));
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
    public void testRoutersSharedByReaders() throws Exception {
        // CASE and the BOOLEAN casts report thread-safe over constant branches, so the workers of a
        // parallel query share one instance and read it in every type at once
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("x", ColumnType.LONG));
            final FunctionParser functionParser = new FunctionParser(configuration, engine.getFunctionFactoryCache());
            // expression, x, the expected value (null for NULL)
            final Object[][] cases = {
                    // STRING CASE: a multibyte value, the empty string, a 4-byte character, a missing ELSE
                    {"CASE WHEN x > 0 THEN 'né' ELSE '' END", 1L, "né"},
                    {"CASE WHEN x > 0 THEN 'né' ELSE '' END", -1L, ""},
                    {"CASE WHEN x > 0 THEN '😀' END", 1L, "😀"},
                    {"CASE WHEN x > 0 THEN '😀' END", -1L, null},
                    // a SYMBOL branch keeps its type in a STRING CASE
                    {"CASE WHEN x > 0 THEN 'né'::SYMBOL ELSE 'q' END", 1L, "né"},
                    // VARCHAR CASE, also over a STRING branch that keeps its type
                    {"CASE WHEN x > 0 THEN 'né'::VARCHAR ELSE '😀'::VARCHAR END", 1L, "né"},
                    {"CASE WHEN x > 0 THEN 'né'::VARCHAR ELSE '😀'::VARCHAR END", -1L, "😀"},
                    {"CASE WHEN x > 0 THEN 'né' ELSE ''::VARCHAR END", 1L, "né"},
                    {"CASE WHEN x > 0 THEN 'né'::VARCHAR END", -1L, null},
                    // CHAR CASE
                    {"CASE WHEN x > 0 THEN 'é' ELSE 'q' END", 1L, "é"},
                    {"CASE WHEN x > 0 THEN 'é' END", -1L, null},
                    // the switch form
                    {"CASE x WHEN 1 THEN 'né' ELSE '😀' END", 1L, "né"},
                    {"CASE x WHEN 1 THEN 'né'::VARCHAR ELSE '😀'::VARCHAR END", 2L, "😀"},
                    // nested CASE
                    {"CASE WHEN x > 0 THEN CASE WHEN x > 1 THEN 'né' ELSE '😀' END ELSE '' END", 1L, "😀"},
                    // the BOOLEAN casts
                    {"(x > 0)::STRING", 1L, "true"},
                    {"(x > 0)::STRING", -1L, "false"},
                    {"(x > 0)::SYMBOL", 1L, "true"},
                    {"(x > 0)::VARCHAR", -1L, "false"},
            };
            for (Object[] c : cases) {
                final Function function = parseFunction((String) c[0], metadata, functionParser);
                try {
                    Assert.assertTrue((String) c[0], function.isThreadSafe());
                    assertConcurrentReads(function, new LongRecord((Long) c[1]), (String) c[2]);
                } finally {
                    Misc.free(function);
                }
            }
        });
    }

    @Test
    public void testThreadSafetyOfStringLikeExpressions() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("x", ColumnType.LONG));
            metadata.add(new TableColumnMetadata("s", ColumnType.STRING));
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
                    // a STRING column converts through the sinks of its base class
                    {"s", false},
                    // CASE takes every value from a branch, so it follows its branches
                    {"CASE WHEN x > 0 THEN 'PNP' ELSE 'QQ' END", true},
                    {"CASE WHEN x > 0 THEN 'PNP' END", true},
                    {"CASE WHEN x > 0 THEN 'PNP'::VARCHAR ELSE 'QQ'::VARCHAR END", true},
                    {"CASE WHEN x > 0 THEN 'P' ELSE 'Q' END", true},
                    {"CASE x WHEN 1 THEN 'PNP' ELSE 'QQ' END", true},
                    {"CASE WHEN x > 0 THEN s ELSE 'QQ' END", false},
                    {"CASE WHEN x > 0 THEN 'PNP' ELSE x::STRING END", false},
                    // coalesce and nullif convert through the sinks of their base class
                    {"coalesce(CASE WHEN x > 0 THEN 'PNP' END, 'QQ')", false},
                    {"coalesce(CASE WHEN x > 0 THEN 'PNP'::VARCHAR END, 'QQ'::VARCHAR)", false},
                    {"nullif(CASE WHEN x > 0 THEN 'PNP' ELSE 'QQ' END, 'QQ')", false},
                    {"nullif(CASE WHEN x > 0 THEN 'PNP'::VARCHAR ELSE 'QQ'::VARCHAR END, 'QQ'::VARCHAR)", false},
                    {"nullif(CASE WHEN x > 0 THEN 'P' ELSE 'Q' END, 'Q')", false},
                    // the BOOLEAN casts take every value from the BOOLEAN's immutable text
                    {"(x > 0)::STRING", true},
                    {"(x > 0)::SYMBOL", true},
                    {"(x > 0)::VARCHAR", true},
                    // casts that compute a value convert it through the sinks of their base class
                    {"(x > 0)::CHAR", false},
                    {"x::CHAR", false},
                    {"x::STRING", false},
                    {"(x > 0)::SYMBOL::STRING", false},
                    {"(x > 0)::SYMBOL::VARCHAR", false},
                    // a consumer follows its string-like argument
                    {"length(CASE WHEN x > 0 THEN 'PNP' ELSE 'QQ' END)", true},
                    {"length_bytes(CASE WHEN x > 0 THEN 'PNP' ELSE 'QQ' END) = 3", true},
                    {"length_bytes(CASE WHEN x > 0 THEN s ELSE 'QQ' END) = 3", false},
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
    public void testVarcharCaseReadsStringBranchAsIs() throws Exception {
        // A VARCHAR CASE takes a STRING branch as it is, so reading it as STRING returns the branch's
        // own value. A lone surrogate, which UTF-8 writes as '?', stays itself, as it does in a
        // VARCHAR constant built from the same text.
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("x", ColumnType.LONG));
            final FunctionParser functionParser = new FunctionParser(configuration, engine.getFunctionFactoryCache());
            final String value = "a\ud800b";
            final Function function = parseFunction("CASE WHEN x > 0 THEN '" + value + "' ELSE ''::VARCHAR END", metadata, functionParser);
            try {
                Assert.assertEquals(ColumnType.VARCHAR, function.getType());
                final Record record = new LongRecord(1);
                TestUtils.assertEquals(value, function.getStrA(record));
                TestUtils.assertEquals(value, function.getStrB(record));
                Assert.assertEquals(3, function.getStrLen(record));
                TestUtils.assertEquals("a?b", function.getVarcharA(record));
                Assert.assertEquals(3, function.getVarcharSize(record));

                final VarcharConstant constant = new VarcharConstant(value);
                TestUtils.assertEquals(constant.getStrA(null), function.getStrA(record));
                TestUtils.assertEquals(constant.getVarcharA(null), function.getVarcharA(record));
            } finally {
                Misc.free(function);
            }
        });
    }

    private static void assertConcurrentReads(Function function, String expected) throws Exception {
        assertConcurrentReads(function, null, expected);
    }

    private static void assertConcurrentReads(Function function, Record record, String expected) throws Exception {
        final Utf8String expectedUtf8 = expected != null ? new Utf8String(expected) : null;
        final CyclicBarrier barrier = new CyclicBarrier(READER_COUNT);
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final Thread[] readers = new Thread[READER_COUNT];
        for (int i = 0; i < READER_COUNT; i++) {
            readers[i] = new Thread(() -> {
                try {
                    barrier.await();
                    for (int j = 0; j < READS_PER_READER && failure.get() == null; j++) {
                        assertValue(expected, expectedUtf8, function, record);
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

    private static void assertValue(String expected, Utf8String expectedUtf8, Function function, Record record) {
        final CharSequence strA = function.getStrA(record);
        final CharSequence strB = function.getStrB(record);
        final Utf8Sequence varcharA = function.getVarcharA(record);
        final Utf8Sequence varcharB = function.getVarcharB(record);
        if (expected == null) {
            if (strA != null || strB != null || varcharA != null || varcharB != null
                    || function.getStrLen(record) != -1 || function.getVarcharSize(record) != -1) {
                throw new AssertionError("expected NULL");
            }
            return;
        }
        if (strA == null || !Chars.equals(expected, strA)
                || strB == null || !Chars.equals(expected, strB)
                || varcharA == null || !Utf8s.equals(expectedUtf8, varcharA)
                || varcharB == null || !Utf8s.equals(expectedUtf8, varcharB)
                || function.getStrLen(record) != expected.length()
                || function.getVarcharSize(record) != expectedUtf8.size()) {
            throw new AssertionError("expected " + expected);
        }
    }

    // A record whose column 0 holds one LONG value.
    private static class LongRecord implements Record {
        private final long value;

        LongRecord(long value) {
            this.value = value;
        }

        @Override
        public long getLong(int col) {
            assert col == 0;
            return value;
        }
    }

    // A CHAR function that returns the next of its values on every read, as rnd_char() returns a
    // new character.
    private static class SequenceCharFunction extends CharFunction {
        private final char[] values;
        private int next;

        SequenceCharFunction(char... values) {
            this.values = values;
        }

        @Override
        public char getChar(Record rec) {
            return values[next++ % values.length];
        }

        void reset() {
            next = 0;
        }
    }
}
