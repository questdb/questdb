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

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.std.IntHashSet;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.fuzz.expr.BindContext;
import io.questdb.test.griffin.fuzz.expr.ConstantExpr;
import io.questdb.test.griffin.fuzz.expr.FuzzConstant;
import io.questdb.test.griffin.fuzz.types.CharType;
import io.questdb.test.griffin.fuzz.types.FuzzColumnType;
import io.questdb.test.griffin.fuzz.types.StringType;
import io.questdb.test.griffin.fuzz.types.SymbolType;
import io.questdb.test.griffin.fuzz.types.VarcharType;
import org.junit.Assert;
import org.junit.Test;

public class FuzzConstantTypeTest extends AbstractCairoTest {
    @Test
    public void testCharLiteralAndBindTypes() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = new Rnd(12_345, 67_890);
            final IntHashSet seen = new IntHashSet();
            for (int i = 0; i < 2048; i++) {
                final FuzzConstant constant = CharType.INSTANCE.generateConstant(rnd);
                final int value = constant.isBindable() ? constant.bindValue().charAt(0) : 0;
                if (seen.add(value)) {
                    assertConstant(CharType.INSTANCE, constant, ColumnType.CHAR);
                }
            }
            for (int value : new int[]{0, 1, 0x7f, 0x80, 0xff, 0x100, 0x7ffe, 0x7fff, 0x8000, 0x8001, 0xfffe, 0xffff}) {
                Assert.assertTrue("missing CHAR boundary " + value, seen.contains(value));
            }
        });
    }

    @Test
    public void testStringCaseLiteralAndBindNative() throws Exception {
        assertStringCaseLiteralAndBind(false);
    }

    @Test
    public void testStringCaseLiteralAndBindParquet() throws Exception {
        assertStringCaseLiteralAndBind(true);
    }

    @Test
    public void testStringLiteralAndBindTypes() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = new Rnd(12_345, 67_890);
            final IntHashSet seen = new IntHashSet();
            for (int i = 0; i < 1024; i++) {
                final FuzzConstant constant = StringType.INSTANCE.generateConstant(rnd);
                // NULL is 0 and a length is its value plus one, so the empty string has a key of its own
                final int key = constant.isBindable() ? constant.bindValue().length() + 1 : 0;
                if (seen.add(key)) {
                    assertConstant(StringType.INSTANCE, constant, ColumnType.STRING);
                }
            }
            Assert.assertEquals("NULL and every generated length", 8, seen.size());
        });
    }

    @Test
    public void testSymbolLiteralAndBindTypes() throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = new Rnd(12_345, 67_890);
            final IntHashSet seen = new IntHashSet();
            for (int i = 0; i < 1024; i++) {
                final FuzzConstant constant = SymbolType.INSTANCE.generateConstant(rnd);
                int value = 0;
                if (constant.isBindable()) {
                    value = -1;
                    for (int j = 0; j < SymbolType.DOMAIN.length; j++) {
                        if (SymbolType.DOMAIN[j].equals(constant.bindValue())) {
                            value = j + 1;
                            break;
                        }
                    }
                    Assert.assertTrue("constant is outside the symbol domain", value > 0);
                }
                if (seen.add(value)) {
                    assertConstant(SymbolType.INSTANCE, constant, ColumnType.SYMBOL);
                }
            }
            Assert.assertEquals("NULL and every symbol-domain member", SymbolType.DOMAIN.length + 1, seen.size());
        });
    }

    @Test
    public void testVarcharRndCallEmitsEmptyValues() throws Exception {
        // VarcharType's rnd call is the only source of empty VARCHAR values in fuzz tables: vk draws from
        // SymbolType.DOMAIN, and rnd_varchar(3, 8, 8) returns at least three characters. Without them,
        // EmptyCheckFunc, which a comparison with '' compiles to, never matches a fuzz row.
        assertMemoryLeak(() -> {
            // loaded the way FuzzTableFactory loads a fuzz table
            execute("CREATE TABLE t (v " + VarcharType.INSTANCE.getDdl() + ")");
            execute("INSERT INTO t SELECT " + VarcharType.INSTANCE.getRndCall() + " v FROM long_sequence(1_000)");
            // length() returns -1 for NULL and 0 for an empty value, so no class goes through EmptyCheckFunc
            assertQuery("""
                    SELECT DISTINCT
                        CASE WHEN v IS NULL THEN 'null' WHEN length(v) = 0 THEN 'empty' ELSE 'non-empty' END value_class
                    FROM t
                    ORDER BY value_class
                    """).expectSize().returns("""
                    value_class
                    empty
                    non-empty
                    null
                    """);
        });
    }

    @Test
    public void testVarcharRndCallHoldsLikeTexts() throws Exception {
        // The VARCHAR LIKE '%p%' patterns of PredicateGenerator match fuzz rows through the texts VarcharType's
        // rnd call mixes into the values: a random 3..8 character value almost never holds a pattern of two
        // bytes or more, so without a text that holds it, a pattern's scan meets no matching row.
        for (String pattern : PredicateGenerator.VARCHAR_LIKE_PATTERNS) {
            boolean isHeld = false;
            for (String text : VarcharType.LIKE_TEXTS) {
                if (text.contains(pattern)) {
                    isHeld = true;
                    break;
                }
            }
            Assert.assertTrue("no entry of VarcharType.LIKE_TEXTS holds the VARCHAR LIKE infix " + pattern, isHeld);
        }
        assertMemoryLeak(() -> {
            // loaded the way FuzzTableFactory loads a fuzz table
            execute("CREATE TABLE t (v " + VarcharType.INSTANCE.getDdl() + ")");
            execute("INSERT INTO t SELECT " + VarcharType.INSTANCE.getRndCall() + " v FROM long_sequence(1_000)");
            final StringSink texts = new StringSink();
            for (int i = 0; i < VarcharType.LIKE_TEXTS.length; i++) {
                if (i > 0) {
                    texts.put(", ");
                }
                texts.put('\'').put(VarcharType.LIKE_TEXTS[i]).put('\'');
            }
            // IN rather than LIKE, so the check does not go through the scans the texts feed. Each text is
            // one value in 64, so 1_000 rows miss one with a chance of about 1.5e-7, and the seed is fixed.
            assertQuery("SELECT DISTINCT v FROM t WHERE v IN (" + texts + ") ORDER BY v").expectSize().returns("""
                    v
                    café
                    err error
                    http://images.google.com/
                    https://img.google.com
                    server error
                    абвгд
                    \uD83D\uDE00\uD83D\uDE80
                    """);
        });
    }

    private void assertConstant(FuzzColumnType type, FuzzConstant constant, int expectedType) throws Exception {
        final ConstantExpr expr = new ConstantExpr(type.getKind(), constant);
        final StringSink literal = new StringSink();
        final StringSink bound = new StringSink();
        final BindContext ctx = new BindContext(new Rnd(11, 17), 100);
        expr.appendSql(literal);
        expr.appendSql(bound, ctx);
        if (!constant.isBindable()) {
            Assert.assertEquals("null", literal.toString());
            Assert.assertEquals(literal.toString(), bound.toString());
            Assert.assertEquals(0, ctx.getBindNames().size());
            return;
        }
        Assert.assertEquals(1, ctx.getBindNames().size());
        Assert.assertEquals(constant.bindValue(), ctx.getBindValues().getQuick(0));
        bindVariableService.clear();
        bindVariableService.setStr(ctx.getBindNames().getQuick(0), ctx.getBindValues().getQuick(0));
        assertTypeAndValue(literal.toString(), expectedType, constant.bindValue());
        assertTypeAndValue(bound.toString(), expectedType, constant.bindValue());
    }

    private void assertStringCaseLiteralAndBind(boolean isParquet) throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (k LONG, s SYMBOL, x SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    (2, NULL, NULL, '2020-01-01T00:00:00'),
                    (2, 'A', NULL, '2020-01-01T01:00:00'),
                    (1, 'A', NULL, '2020-01-01T02:00:00'),
                    (1, 'Z', NULL, '2020-01-01T03:00:00'),
                    (0, 'Z', NULL, '2020-01-02T00:00:00')
                    """);
            if (isParquet) {
                execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2020-01-01'");
            }
            final Rnd rnd = new Rnd(12_345, 67_890);
            FuzzConstant constant = null;
            for (int i = 0; i < 10_000; i++) {
                final FuzzConstant candidate = StringType.INSTANCE.generateConstant(rnd);
                if ("U".equals(candidate.bindValue())) {
                    constant = candidate;
                    break;
                }
            }
            Assert.assertNotNull("the fixed corpus must include the single-character STRING", constant);
            final ConstantExpr expr = new ConstantExpr(StringType.INSTANCE.getKind(), constant);
            final StringSink literal = new StringSink();
            final StringSink bound = new StringSink();
            final BindContext ctx = new BindContext(new Rnd(11, 17), 100);
            expr.appendSql(literal);
            expr.appendSql(bound, ctx);
            bindVariableService.setStr("b0", "U");
            final String suffix = " ELSE (CASE WHEN x IS NULL THEN NULL END) END";
            final String literalCase = "CASE k WHEN 1 THEN " + literal + suffix;
            final String boundCase = "CASE k WHEN 1 THEN " + bound + suffix;
            final String expected = "k\ts\n1\tA\n2\t\n";
            final int savedJitMode = sqlExecutionContext.getJitMode();
            try {
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    sqlExecutionContext.setJitMode(jitMode);
                    // The NULL-symbol row matches the NULL STRING; 'A' matches 'U', and 'Z' does not.
                    assertQuery("SELECT k, s FROM t WHERE ts < '2020-01-02' AND s <= " + literalCase + " ORDER BY k, s").returns(expected);
                    assertQuery("SELECT k, s FROM t WHERE ts < '2020-01-02' AND s <= " + boundCase + " ORDER BY k, s").returns(expected);
                    assertQuery("WITH q AS (SELECT * FROM t LATEST ON ts PARTITION BY k, s) " +
                            "SELECT k, s FROM q WHERE ts < '2020-01-02' AND s <= " + literalCase + " ORDER BY k, s").returns(expected);
                    assertQuery("WITH q AS (SELECT * FROM t LATEST ON ts PARTITION BY k, s) " +
                            "SELECT k, s FROM q WHERE ts < '2020-01-02' AND s <= " + boundCase + " ORDER BY k, s").returns(expected);
                }
            } finally {
                sqlExecutionContext.setJitMode(savedJitMode);
            }
        });
    }

    private void assertTypeAndValue(String expression, int expectedType, String value) throws Exception {
        final String sql = "SELECT " + expression + " AS v";
        try (RecordCursorFactory factory = select(sql)) {
            Assert.assertEquals(expression, expectedType, factory.getMetadata().getColumnType(0));
        }
        assertQuery(sql).expectSize().returns("v\n" + value + '\n');
    }
}
