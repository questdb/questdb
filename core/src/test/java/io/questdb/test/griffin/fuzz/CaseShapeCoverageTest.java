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

import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.fuzz.expr.BindContext;
import io.questdb.test.griffin.fuzz.expr.ExpressionGenerator;
import io.questdb.test.griffin.fuzz.expr.FuzzExpr;
import io.questdb.test.griffin.fuzz.types.BooleanType;
import io.questdb.test.griffin.fuzz.types.DateType;
import io.questdb.test.griffin.fuzz.types.DecimalType;
import io.questdb.test.griffin.fuzz.types.DoubleArrayType;
import io.questdb.test.griffin.fuzz.types.DoubleType;
import io.questdb.test.griffin.fuzz.types.IntType;
import io.questdb.test.griffin.fuzz.types.Long256Type;
import io.questdb.test.griffin.fuzz.types.LongType;
import io.questdb.test.griffin.fuzz.types.TimestampType;
import io.questdb.test.griffin.fuzz.types.UuidType;
import io.questdb.test.griffin.fuzz.types.VarcharType;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.List;
import java.util.regex.Pattern;

/**
 * Pins the CASE, extract() and cast() shapes {@link ExpressionGenerator} spells, and checks
 * that the parser accepts their keyword spelling exactly when it accepts their plain spelling.
 * The spelling axis in {@link QueryRunner} checks the same on whole queries, and their rows.
 * The shapes are the ones the parser once rejected inside a CASE: FROM in
 * {@code extract(day FROM ts)} and the multi-word type of {@code cast(x AS DOUBLE PRECISION)}
 * taken for column names, and the function-call operand of {@code CASE abs(x) WHEN ...} taken
 * for the searched form. The rest are the operands and keys switch() once matched wrongly,
 * slowly or not at all: negative keys, a NULL operand, DOUBLE operands that can be -0.0, more
 * DOUBLE keys than switch() compares one by one, and DECIMAL, UUID, LONG256 and DOUBLE[] operands
 * with the keys that switch() converts as '=' does.
 */
public class CaseShapeCoverageTest extends AbstractCairoTest {
    private static final int CORPUS_SIZE = 20_000;
    private static final Pattern KEYWORD_FORM = Pattern.compile("CASE [^W]| FROM | AS ");
    private static final Pattern[] SHAPES = {
            Pattern.compile("CASE .*extract\\([a-z]+ FROM "),
            Pattern.compile("CASE (abs|length|extract|cast)\\("),
            Pattern.compile("CASE -[0-9]+ WHEN "),
            Pattern.compile("CASE null WHEN "),
            Pattern.compile("CASE \\(round\\(.*\\) \\* -1\\.0\\) WHEN "),
            Pattern.compile("CASE \\S*c_double WHEN "),
            // a DOUBLE operand with more keys than switch() compares one by one
            Pattern.compile("CASE (\\S*c_double|\\(round\\(.*\\) \\* -1\\.0\\))( WHEN -?[0-9]+ THEN [^W]*){5}"),
            Pattern.compile("CASE .*cast\\(.* AS DOUBLE PRECISION\\)"),
            Pattern.compile("CASE .*cast\\(.* AS TIMESTAMP WITH TIME ZONE\\)"),
            Pattern.compile("CASE \\S*c_decimal WHEN "),
            Pattern.compile("(::DECIMAL\\(\\d+, \\d+\\)| AS DECIMAL\\(\\d+, \\d+\\)\\)) WHEN "),
            Pattern.compile(" WHEN -?\\d+\\.5m THEN "),
            Pattern.compile("CASE \\S*c_uuid WHEN '[0-9a-f-]{36}' THEN "),
            // a column cast to its own type, which the plain spelling compares with '='
            Pattern.compile("CASE (\\(\\S*c_uuid\\)::UUID|cast\\(\\S*c_uuid AS UUID\\)) WHEN "),
            // the remainder that keeps a cast to DECIMAL in the type's range
            Pattern.compile(" % 1(0)*\\)+(::DECIMAL\\(\\d+, \\d+\\)| AS DECIMAL\\(\\d+, \\d+\\)\\)) WHEN "),
            Pattern.compile("CASE \\S*c_long256 WHEN '?0x[0-9a-f]{2}'? THEN "),
            Pattern.compile("(::LONG256| AS LONG256\\)) WHEN '?0x[0-9a-f]{2}'? THEN "),
            Pattern.compile("CASE \\S*c_array WHEN ARRAY\\["),
            Pattern.compile(" WHEN ARRAY\\[\\] THEN "),
            // a key of other dimensionality than the DOUBLE[] operand
            Pattern.compile(" WHEN ARRAY\\[ARRAY\\["),
    };

    @Test
    public void testArrayKeysOfDifferentDimensionality() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            // Neither spelling needs to read c_array to rule out the two-dimensional key.
            assertFoldedCastError(
                    "inconvertible value: 490719 [LONG -> DECIMAL(2,2)]",
                    "(CASE c_array WHEN ARRAY[ARRAY[1.0]] THEN 69::BYTE ELSE 490_719L END)::DECIMAL(2, 2)",
                    "(CASE WHEN (c_array) = ARRAY[ARRAY[1.0]] THEN 69::BYTE ELSE 490_719L END)::DECIMAL(2, 2)"
            );
        });
    }

    @Test
    public void testFractionalKeysOfScaleZeroDecimal() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            // Neither key fits a scale-zero operand, but c_double still determines the result type.
            assertFoldedCastError(
                    "inconvertible value: 5.0 [DOUBLE -> DECIMAL(2,2)]",
                    """
                    (CASE CAST((NULL % 10_000) AS DECIMAL(4, 0))
                        WHEN 0.5m THEN c_long
                        WHEN 2.5m THEN c_double
                        ELSE length('ZWSOK'::VARCHAR) END)::DECIMAL(2, 2)""",
                    """
                    (CASE WHEN (((NULL % 10_000))::DECIMAL(4, 0)) = 0.5m THEN c_long
                          WHEN (((NULL % 10_000))::DECIMAL(4, 0)) = 2.5m THEN c_double
                          ELSE length('ZWSOK'::VARCHAR) END)::DECIMAL(2, 2)"""
            );
        });
    }

    @Test
    public void testKeywordAndPlainSpellingsAgree() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            final ObjList<FuzzColumn> columns = new ObjList<>();
            columns.add(new FuzzColumn("c_int", IntType.INSTANCE));
            columns.add(new FuzzColumn("c_long", LongType.INSTANCE));
            columns.add(new FuzzColumn("c_double", DoubleType.INSTANCE));
            columns.add(new FuzzColumn("c_varchar", VarcharType.INSTANCE));
            columns.add(new FuzzColumn("c_bool", BooleanType.INSTANCE));
            columns.add(new FuzzColumn("c_date", DateType.INSTANCE));
            columns.add(new FuzzColumn("c_decimal", new DecimalType(18, 2)));
            columns.add(new FuzzColumn("c_uuid", UuidType.INSTANCE));
            columns.add(new FuzzColumn("c_long256", Long256Type.INSTANCE));
            columns.add(new FuzzColumn("c_array", new DoubleArrayType(1)));
            columns.add(new FuzzColumn("ts", TimestampType.INSTANCE));

            final Rnd rnd = TestUtils.generateRandom(LOG);
            final ExpressionGenerator gen = new ExpressionGenerator(rnd, columns, null, 3);
            final StringSink keyword = new StringSink();
            final StringSink plain = new StringSink();
            final int[] shapeCounts = new int[SHAPES.length];
            int spelledTwice = 0;
            int bothCompiled = 0;
            for (int i = 0; i < CORPUS_SIZE; i++) {
                final FuzzExpr expr = gen.generateAnyKind();
                keyword.clear();
                expr.appendSql(keyword);
                plain.clear();
                expr.appendSql(plain, BindContext.plainSpelling());
                // the plain spelling has no simple CASE, no extract FROM and no cast AS
                Assert.assertFalse("plain spelling kept a keyword form: " + plain,
                        KEYWORD_FORM.matcher(plain).find());
                for (int s = 0; s < SHAPES.length; s++) {
                    if (SHAPES[s].matcher(keyword).find()) {
                        shapeCounts[s]++;
                    }
                }
                if (keyword.toString().equals(plain.toString())) {
                    continue;
                }
                spelledTwice++;
                final String keywordError = compileError("SELECT " + keyword + " FROM t");
                final String plainError = compileError("SELECT " + plain + " FROM t");
                Assert.assertEquals(
                        "keyword spelling: " + keyword + "\nplain spelling: " + plain
                                + "\nkeyword error: " + keywordError + "\nplain error: " + plainError,
                        plainError == null,
                        keywordError == null
                );
                if (keywordError == null) {
                    bothCompiled++;
                }
            }
            for (int s = 0; s < SHAPES.length; s++) {
                Assert.assertTrue("the generator produced no " + SHAPES[s] + " in " + CORPUS_SIZE + " expressions",
                        shapeCounts[s] > 0);
            }
            Assert.assertTrue("only " + bothCompiled + " of " + spelledTwice + " expressions spelled two ways compiled",
                    bothCompiled * 2 > spelledTwice);
        });
    }

    @Test
    public void testNestedCaseConstantOperand() throws Exception {
        assertMemoryLeak(() -> {
            createTable();
            // A cast of a constant fails during compilation, even inside an outer branch
            // that the row never takes. Both spellings must discover the constant.
            assertFoldedCastError(
                    "inconvertible value: 12732.0 [DOUBLE -> DECIMAL(4,4)]",
                    """
                    CASE WHEN c_int = 1 THEN
                        (CASE -931_270 WHEN 0 THEN c_double WHEN 3 THEN -138_304 ELSE 12_732::SHORT END)::DECIMAL(4, 4)
                    ELSE 0m END""",
                    """
                    CASE WHEN c_int = 1 THEN
                        (CASE WHEN -931_270 = 0 THEN c_double WHEN -931_270 = 3 THEN -138_304 ELSE 12_732::SHORT END)::DECIMAL(4, 4)
                    ELSE 0m END"""
            );
        });
    }

    private static void assertFoldedCastError(String expected, String keyword, String plain) {
        for (String expression : List.of(keyword, plain)) {
            final String sql = "SELECT " + expression + " FROM t";
            Assert.assertEquals(sql, expected, compileError(sql));
        }
    }

    // constant folding can fail a cast at compile time, as in '2024::DECIMAL(2, 1)'
    private static String compileError(String sql) {
        try (RecordCursorFactory ignore = select(sql)) {
            return null;
        } catch (SqlException | ImplicitCastException e) {
            return e.getFlyweightMessage().toString();
        }
    }

    private static void createTable() throws SqlException {
        execute("""
                CREATE TABLE t (
                    c_int INT, c_long LONG, c_double DOUBLE, c_varchar VARCHAR,
                    c_bool BOOLEAN, c_date DATE, c_decimal DECIMAL(18, 2), c_uuid UUID,
                    c_long256 LONG256, c_array DOUBLE[], ts TIMESTAMP
                ) TIMESTAMP(ts) PARTITION BY DAY
                """);
    }
}
