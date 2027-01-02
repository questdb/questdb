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

import io.questdb.PropertyKey;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.CursorPrinter;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.arr.DirectArray;
import io.questdb.cairo.arr.DoubleArrayParser;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.ScalarLowering;
import io.questdb.griffin.SqlException;
import io.questdb.std.Numbers;
import io.questdb.std.Rnd;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Set;
import java.util.TreeSet;

/**
 * Compares the array operations of the Rust expression engine with LEGACY's functions: each case is an
 * expression over the table {@code t}, which LEGACY runs as a query, and whose lowered program evaluates over
 * the columns the batch engine scans, in order, backwards, through an index and as one row for all. Every cell must hold
 * the same type, shape and bits, and a cell that fails on one side must fail on the other with the same message at the
 * same position.
 * <p>
 * The operands are arrays as the table stores them and views of them: slices, sub-arrays and transposes.
 */
public class NativeArrayExpressionTest extends AbstractCairoTest {
    private static final String COLUMNS = "id, flag, n, m, l, b, h, d, e, f, s, v, a1, b1, a2, b2, a3, b3, late";
    private static final int ROWS = 420;
    private static final String[] VIEWS_1D = {
            "a1", "b1", "late", "a1[2:]", "a1[3:6]", "b1[-4:]", "a1[n:m]", "a2[1]", "b2[-1]", "a2[1:, 1]", "b2[1:, -1]", "transpose(a2)[1]",
            "a3[1, 1]", "a3[1:, 1, 1]", "a3[1, 1:, 2]", "a1[1:1]"
    };
    private static final String[] VIEWS_2D = {
            "a2", "b2", "a2[2:]", "b2[1:4, 1:3]", "a2[1:, 2:]", "a2[n:]", "transpose(a2)", "transpose(b2)", "a3[1]", "b3[-1]", "a3[1:, 1]",
            "transpose(a3[1])", "transpose(a2)[1:3]"
    };
    private static final String[] VIEWS_3D = {"a3", "b3", "transpose(a3)", "a3[1:, 1:, 2:]", "b3[1:2]"};

    @Test
    public void testArithmetic() throws Exception {
        assertArrays((rnd, t) -> {
            for (String[] views : new String[][]{VIEWS_1D, VIEWS_2D, VIEWS_3D}) {
                for (int i = 0; i < views.length; i++) {
                    final String left = views[i];
                    final String right = views[(i * 7 + 1) % views.length];
                    for (String operator : new String[]{" + ", " - ", " * ", " / "}) {
                        t.compare(left + operator + right, left + operator + "d", "e" + operator + left, left + operator + "2.5",
                                "n" + operator + left, left + operator + "NULL");
                    }
                    t.compare("-" + left, "round(" + left + ", 2)", "round(" + left + ", 0)", "round(" + left + ", n)",
                            "round(" + left + ", -3)", "round(" + left + ", 16)", "round(" + left + ", NULL)");
                }
            }
            // the operands broadcast
            t.compare("a1 + a2", "a2 - b1", "a2 * a2[1]", "a3 / a2", "a2[1:, 1:2] + a2", "a2[1:2] * a3", "a1 + a3", "a3[1:, 1:2] - a3",
                    "late + b2", "transpose(a2) + a1", "ARRAY[[1.0], [2.0], [3.0]] * a1", "a1 * ARRAY[[1.0], [2.0], [3.0]]",
                    "(a1 + b1) * (a1 - b1) / 3 + late", "-(a2 + b2)", "a2 + ARRAY[]::DOUBLE[]");
            t.assertOperations("ARRAY_ADD", "ARRAY_DIV", "ARRAY_MUL", "ARRAY_NEG", "ARRAY_ROUND", "ARRAY_SUB");
            t.assertMessages("arrays have incompatible shapes [leftShape=[N], rightShape=[N]]",
                    "arrays have incompatible shapes [leftShape=[N], rightShape=[N,N]]",
                    "arrays have incompatible shapes [leftShape=[N,N], rightShape=[N,N]]");
        });
    }

    @Test
    public void testBindVariables() throws Exception {
        assertArrays((rnd, t) -> {
            for (int[] shape : new int[][]{null, {0}, {1}, {3}, {4}, {21}}) {
                for (String index : new String[]{null, "-2", "0", "2"}) {
                    try (DirectArray array = array(rnd, shape)) {
                        bindVariableService.clear();
                        bindVariableService.define(0, ColumnType.encodeArrayType(ColumnType.DOUBLE, 1), 0);
                        bindVariableService.setArray(0, shape == null ? null : array);
                        bindVariableService.setInt(1, index == null ? Numbers.INT_NULL : Integer.parseInt(index));
                        bindVariableService.setDouble(2, index == null ? Double.NaN : number(rnd));
                        bindVariableService.setStr(3, index == null ? null : "{1,NaN," + index + "}");
                        bindVariableService.setBoolean(4, index != null);
                        t.compare("a1 + $1", "$1 * a2", "$1 = a1", "array_sum($1)", "array_max($1)", "array_count($1)", "dot_product($1, b1)",
                                "array_elem_sum(a1, $1)", "array_elem_max($1, b1, $1)", "a1[$2]", "a1[$2:]", "a1[1:$2]", "dim_length(a2, $2)",
                                "shift(a1, $2)", "shift(a1, $2, $3)", "a1 / $3", "round(a1, $2)", "array_position(a1, $3)",
                                "insertion_point($1, d)", "insertion_point(a1, $3, $5)", "array_position($1, $3)", "$3::DOUBLE[]",
                                "$1::STRING", "CASE WHEN flag THEN $1 ELSE a1 END", "array_build(1, 3, $1)",
                                "array_build(2, $2, a1, $3)", "ARRAY[$3, d]", "l2price($3, $1, a1)", "array_cum_sum($1)", "array_reverse($1)",
                                "array_sort($1)", "shift($1, 1)", "round($1, 1)", "-$1", "array_avg($1)", "array_min($1)",
                                "array_stddev_pop($1)", "array_stddev_samp($1)");
                    }
                }
            }
        });
    }

    /**
     * A variable whose type does not tell the dimensions of its values.
     */
    @Test
    public void testBindVariablesOfUnknownDimensions() throws Exception {
        assertArrays((rnd, t) -> {
            // the batch engine fails an assertion where an array of unknown dimensions fails for a row: no root here does
            for (int[] shape : new int[][]{{0}, {4}, {2, 3}, {3, 3}, {2, 1, 2}}) {
                try (DirectArray array = array(rnd, shape)) {
                    for (String expression : new String[]{
                            "array_sum($1)", "array_max($1)", "array_count($1)", "array_stddev($1)", "dot_product($1, a1)", "dot_product(a2, $1)",
                            "a1 = $1", "$1 != a2", "dim_length($1, 1)", "dim_length($1, 2)", "dim_length($1, n)", "array_position($1, d)",
                            "array_position($1, NULL)", "insertion_point($1, d)", "insertion_point($1, d, flag)", "l2price(d, $1, a1)",
                            "l2price(d, a1, $1)", "matmul($1, a2)", "matmul(a1, $1)", "flatten($1)", "array_cum_sum($1)", "array_sum($1 + a1)", "array_max(a2 * $1)",
                            "transpose($1) - transpose($1)", "array_sum(transpose($1) / 2)", "array_elem_sum(transpose($1), a1)", "round(transpose($1), 1)", "transpose($1) * d"
                    }) {
                        t.withLateArray(array).compare(expression);
                    }
                }
            }
        });
    }

    @Test
    public void testChoices() throws Exception {
        assertArrays((rnd, t) -> {
            for (String[] views : new String[][]{VIEWS_1D, VIEWS_2D, VIEWS_3D}) {
                for (int i = 0; i < views.length; i++) {
                    final String left = views[i];
                    final String right = views[(i * 5 + 1) % views.length];
                    t.compare("CASE WHEN flag THEN " + left + " ELSE " + right + " END",
                            "CASE WHEN flag THEN " + left + " END",
                            "CASE WHEN flag THEN " + left + " + " + right + " WHEN n > 1 THEN " + right + " END");
                }
            }
            // an operand that is not selected does not fail
            t.compare("CASE WHEN dim_length(a1, 1) = dim_length(b1, 1) THEN a1 + b1 ELSE a1 END",
                    "array_sum(CASE WHEN flag THEN a1 ELSE b1 END)", "CASE WHEN flag THEN a1 WHEN n = 1 THEN b1 WHEN n = 2 THEN late END + a1",
                    "CASE WHEN flag THEN a1 ELSE NULL END", "CASE WHEN n <> 0 THEN a1[n] ELSE d END");
        });
    }

    /**
     * The WHEN values of a CASE over an array are calls in the plan, and the first equal one picks the arm.
     */
    @Test
    public void testChoicesByKey() throws Exception {
        assertArrays((rnd, t) -> {
            for (String key : new String[]{"a1", "a1[1:1]", "a1[1:3]", "late", "a2", "a2[1]", "transpose(a2)", "a3", "a1 + b1[1:1]"}) {
                t.compare("CASE " + key + " WHEN ARRAY[] THEN 'empty' WHEN ARRAY[1.0] THEN 'one' WHEN NULL THEN 'null' ELSE 'other' END",
                        "CASE " + key + " WHEN ARRAY[1.0, 2.0] THEN n WHEN '{}'::DOUBLE[][] THEN m WHEN ARRAY[[1.0, 2.0], [3.0, 4.0]] THEN 3 END",
                        "CASE " + key + " WHEN ARRAY[[1.0]] THEN 1 WHEN ARRAY[0.5 + 0.5] THEN 2 END",
                        "CASE " + key + " WHEN NULL THEN 1 ELSE 2 END");
            }
            t.compare("CASE ARRAY[1.0] WHEN ARRAY[] THEN n WHEN ARRAY[1.0] THEN m END", "CASE NULL WHEN ARRAY[1.0] THEN 1 WHEN NULL THEN 2 ELSE 3 END",
                    "CASE NULL WHEN ARRAY[] THEN 1 WHEN ARRAY[2.0] THEN 2 ELSE 3 END", "CASE from_base64(s) WHEN from_base64('AQAB') THEN 1 WHEN NULL THEN 2 ELSE 3 END");
        });
    }

    @Test
    public void testComparisons() throws Exception {
        assertArrays((rnd, t) -> {
            for (String[] views : new String[][]{VIEWS_1D, VIEWS_2D, VIEWS_3D}) {
                for (String left : views) {
                    for (String right : views) {
                        // the Java function compares the elements of a view with gaps exactly, and a NULL with no other, unlike
                        // those of an array without gaps: the reference compares copies
                        t.compareWith(left + " = " + right, "-(-" + left + ") = -(-" + right + ")");
                        t.compareWith(left + " != " + right, "-(-" + left + ") != -(-" + right + ")");
                    }
                }
            }
            t.compare("a1 = a2", "a1 = NULL::DOUBLE[]", "NULL::DOUBLE[][] != a2", "a1 = ARRAY[]::DOUBLE[]", "a2 = ARRAY[[d, e], [e, d]]");
            t.assertOperations("ARRAY_EQ");
        });
    }

    @Test
    public void testConstruction() throws Exception {
        assertArrays((rnd, t) -> {
            t.compare("ARRAY[d]", "ARRAY[d, e, 1, NULL, n, l, f, b, h]", "ARRAY[[d, e], [1.5, n]]", "ARRAY[[d, 2], [3]]", "ARRAY[[[d], [e]], [[1], [n]]]",
                    "ARRAY[1, 2.5, -3]", "ARRAY[[1, 2], [3, 4]]", "ARRAY[]", "ARRAY[]::DOUBLE[]", "ARRAY[flag, d > 1]", "ARRAY[d, l::TIMESTAMP]",
                    "ARRAY[ARRAY[d, e], ARRAY[e, 1] * 2]",
                    "array_build(1, 5, d)", "array_build(1, n, d)", "array_build(1, l, 0)", "array_build(1, a1, d)", "array_build(1, a1, b1)",
                    "array_build(2, 3, d, a1)", "array_build(2, b1, a1, 1.5)", "array_build(3, 4, a1, b1, late)", "array_build(1, 0, a1)",
                    "array_build(1, NULL, d)", "array_build(2, dim_length(a1, 1), a1, b1)", "array_build(1, 268435456, d)", "array_build(1, -1, d)",
                    "array_build(2, 4, a1[2:], NULL)", "array_build(2, a1[1:4], b1[-3:], d)", "array_build(1, h, a1)", "array_build(1, b, a1)");
            // a NULL among the arrays makes the array NULL
            for (String view : VIEWS_1D) {
                if (!view.contains(":m")) {
                    t.compare("ARRAY[" + view + "]", "ARRAY[" + view + ", " + view + " * 2, -" + view + "]",
                            "ARRAY[" + view + ", CASE WHEN flag THEN " + view + " END]", "ARRAY[[" + view + ", " + view + "], [" + view + " + 1, " + view + "]]");
                }
            }
            for (String view : VIEWS_2D) {
                if (!view.contains("n:")) {
                    t.compare("ARRAY[" + view + ", " + view + ']', "ARRAY[-" + view + ']', "ARRAY[NULL::DOUBLE[][], " + view + ']');
                }
            }
            // the arrays of these rows are not NULL
            for (String other : new String[]{"b1", "late", "a1[2:]", "ARRAY[d, e]", "a2[1]"}) {
                t.compare("CASE WHEN dim_length(a1, 1) >= 0 AND dim_length(" + other + ", 1) >= 0 THEN ARRAY[a1, " + other + "] END",
                        "CASE WHEN dim_length(a1, 1) >= 0 AND dim_length(" + other + ", 1) >= 0 THEN ARRAY[a1, a1, " + other + ", a1] END");
            }
            t.assertOperations("ARRAY_BUILD", "ARRAY_LITERAL");
            t.assertMessages("array shapes don't match", "size must not be negative [size=N]", "size exceeds maximum [size=N, max=N]");
        });
    }

    @Test
    public void testConversions() throws Exception {
        assertArrays((rnd, t) -> {
            for (String[] views : new String[][]{VIEWS_1D, VIEWS_2D, VIEWS_3D}) {
                final int dims = views == VIEWS_1D ? 1 : views == VIEWS_2D ? 2 : 3;
                for (String view : views) {
                    t.compare(view + "::STRING", view + "::VARCHAR", view + "::DOUBLE" + "[]".repeat(dims), view + "::DOUBLE" + "[]".repeat(dims + 1),
                            view + "::DOUBLE[][][][][]");
                }
            }
            t.compare("s::DOUBLE[]", "s::DOUBLE[][]", "v::DOUBLE[]", "v::DOUBLE[][]", "d::DOUBLE[]", "d::DOUBLE[][]",
                    "d::DOUBLE[][][]", "n::DOUBLE[]", "l::DOUBLE[][]", "f::DOUBLE[]", "b::DOUBLE[]", "h::DOUBLE[]", "NULL::DOUBLE[]", "NULL::DOUBLE[][]",
                    "'{1,2,NaN}'::DOUBLE[]", "'{{1,2},{3,null}}'::DOUBLE[][]", "'nothing'::DOUBLE[]", "1.5::DOUBLE[]", "a1::STRING::DOUBLE[]",
                    "a2::VARCHAR::DOUBLE[][]", "(a1 + b1)::STRING", "a1[2:]::DOUBLE[][] + a2", "length(a1::STRING)");
            // the Java parser leaves a length of an earlier text in the shape of an empty array of three dimensions
            t.compareWith("s::DOUBLE[][][]", "CASE WHEN s <> '{}' THEN s::DOUBLE[][][] ELSE '{}'::DOUBLE[][][] END");
            t.assertOperations("CAST");
        });
    }

    /**
     * The server limits the elements of an array that an operation computes, not those of a view.
     */
    @Test
    public void testElementLimit() throws Exception {
        assertArrays((rnd, t) -> {
            setProperty(PropertyKey.CAIRO_SQL_MAX_ARRAY_ELEMENT_COUNT, 12);
            t.compare("a1 + b1", "a1 * 2", "3 - a2", "ARRAY[[1.0], [2.0], [3.0]] + a1", "a2 * a3", "-a1", "round(a1, 1)", "round(a1, -1)",
                    "round(a2, n)", "round(a1, 16)", "array_cum_sum(a1)", "array_cum_sum(a2)", "array_reverse(a2)", "array_sort(a1)",
                    "array_sort(a2, true)", "shift(a1, 1)", "shift(a2, n, d)", "flatten(a2)", "flatten(a2[1:, 2:])", "transpose(a2)", "a1[2:]",
                    "a1::DOUBLE[][]", "s::DOUBLE[]", "matmul(a2, transpose(a2))", "matmul(transpose(a2), b2)", "array_build(1, 12, d)",
                    "array_build(1, 13, d)", "array_build(2, a1, b1, d)", "array_build(2, m, a1, d)", "array_elem_sum(a1, b1)",
                    "array_elem_avg(a2, b2, a2)", "array_elem_min(a3, a3)", "array_elem_max(a1, late)",
                    "CASE WHEN dim_length(a1, 1) >= 0 THEN ARRAY[a1, a1] END", "CASE WHEN dim_length(a2, 1) >= 0 THEN ARRAY[a2, -a2, a2] END");
            t.assertMessages("array element count exceeds max [max=N, shape=[N]]", "array element count exceeds max [max=N, shape=[N,N]]",
                    "array element count exceeds max [max=N, shape=[N,N,N]]");
            t.compareRejected("ARRAY[d, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]", 12, "array element count exceeds max [max=12, shape=[13]]");
        });
    }

    @Test
    public void testElementwise() throws Exception {
        assertArrays((rnd, t) -> {
            // a query of these functions groups by them, and fails as a whole where an argument fails for a row
            for (String name : new String[]{"array_elem_sum", "array_elem_avg", "array_elem_min", "array_elem_max"}) {
                for (String[] views : new String[][]{VIEWS_1D, VIEWS_2D, VIEWS_3D}) {
                    for (int i = 0; i < views.length; i++) {
                        final String next = views[(i * 5 + 1) % views.length];
                        if (views[i].contains("[n:") || next.contains("[n:")) {
                            continue;
                        }
                        t.compare(name + '(' + views[i] + ", " + next + ')', name + '(' + next + ", " + views[i] + ", " + views[0] + ')');
                    }
                }
                t.compare(name + "(a1, a1)", name + "(a1, a1 * 1e16, -a1, a1 / 3, a1 * -1e16)", name + "(a1, NULL::DOUBLE[])",
                        name + "(a1, b1, late, a1 + 1)", name + "(a2, transpose(a2))");
            }
            t.assertOperations("ARRAY_ELEMENTWISE");
        });
    }

    /**
     * A builder reads a view with gaps through its strides, unlike the Java function, which copies its first elements.
     */
    @Test
    public void testFillersWithGaps() throws Exception {
        assertArrays((rnd, t) -> {
            for (String view : new String[]{"a2[1:, 1]", "b2[1:, -1]", "a3[1:, 1, 1]", "transpose(a2)[1]"}) {
                for (String size : new String[]{"3", "n + 4", "a1", "9"}) {
                    // the negation is a copy without gaps
                    t.compareWith("array_build(1, " + size + ", " + view + ")", "array_build(1, " + size + ", -(-" + view + "))");
                    t.compareWith("array_build(2, " + size + ", " + view + ", b1)", "array_build(2, " + size + ", -(-" + view + "), b1)");
                }
            }
        });
    }

    /**
     * Texts on which the Java parser fails an assertion or reads past its numbers: they are no arrays, thus NULL.
     */
    @Test
    public void testMalformedTexts() throws Exception {
        assertArrays((rnd, t) -> {
            for (String text : new String[]{"}", "{1}}", "1,2", "1}", "\"1\"", "{{1},{2}}}", "]", "{{},{1,2}}", "{{1,2},{}}", "{{{1}},{}}"}) {
                bindVariableService.clear();
                bindVariableService.setStr(0, text);
                for (int dims = 1; dims <= 3; dims++) {
                    t.compareWith("$1::DOUBLE" + "[]".repeat(dims), "NULL::DOUBLE" + "[]".repeat(dims));
                }
            }
        });
    }

    @Test
    public void testReductions() throws Exception {
        assertArrays((rnd, t) -> {
            final String[] names = {"array_sum", "array_avg", "array_count", "array_min", "array_max", "array_stddev", "array_stddev_pop",
                    "array_stddev_samp"};
            for (String[] views : new String[][]{VIEWS_1D, VIEWS_2D, VIEWS_3D}) {
                for (int i = 0; i < views.length; i++) {
                    final String view = views[i];
                    final String next = views[(i * 5 + 1) % views.length];
                    for (String name : names) {
                        t.compare(name + '(' + view + ')');
                    }
                    t.compare("dot_product(" + view + ", " + next + ")", "dot_product(" + next + ", " + view + ")", "dot_product(" + view + ", d)",
                            "dot_product(d, " + view + ")", "dot_product(" + view + ", 0.1)", "dot_product(" + view + ", " + view + ")",
                            "dot_product(" + view + ", NULL)");
                }
            }
            t.compare("array_sum(a1 * b1)", "array_sum(ARRAY[d, e, 0.1, 0.2, n])", "array_max(ARRAY[-0.0, 0.0, d])",
                    "array_min(ARRAY[0.0, -0.0, e])", "dot_product(ARRAY[d, e, 1], ARRAY[e, d, 0.1])", "dot_product(a2, transpose(a2))");
            // Java's DoubleArrayParser inherits FlatArrayView.avgDouble (sequential), whereas native BorrowedFlatArrayView
            // and Rust's contiguous array reduction sum by 8 SIMD columns on x86-64: the double negation copies into a native array.
            t.compareWith("array_avg(s::DOUBLE[])", "array_avg(-(-(s::DOUBLE[])))");
            for (String view : new String[]{"a1", "b1[2:]", "a2[1]", "a2[1:, 1]", "late"}) {
                for (String other : new String[]{"b1", "a1", "a1[2:]", "a2[1:, -1]"}) {
                    t.compare("l2price(d, " + view + ", " + other + ")", "l2price(5, " + other + ", " + view + ")", "l2price(NULL, " + other + ", " + view + ")",
                            "l2price(n, round(" + view + ", 0), " + other + ")");
                }
            }
            t.compare("l2price(d, ARRAY[1, 2, 3, 4], ARRAY[d, e, n, 1])", "l2price(d, a1, a1 + b1)");
            t.assertOperations("ARRAY_AVG", "ARRAY_COUNT", "ARRAY_DOT_PRODUCT", "ARRAY_MAX", "ARRAY_MIN", "ARRAY_SCALAR_DOT_PRODUCT", "ARRAY_STDDEV_POP",
                    "ARRAY_STDDEV_SAMP", "ARRAY_SUM", "L2PRICE_ARRAY");
            t.assertMessages("arrays have different shapes [leftShape=[N], rightShape=[N]]", "prices array length doesn't match sizes array length");
        });
    }

    /**
     * Dimensions that only the value of a variable tells, or that no array of the type has, fail the query as it opens,
     * also over a table without rows, and a value of other dimensions opens it again.
     */
    @Test
    public void testDimensionsCheckedAtOpen() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE none (a DOUBLE[], m DOUBLE[][])");
            execute("CREATE TABLE nulls (a DOUBLE[], m DOUBLE[][])");
            execute("INSERT INTO nulls VALUES (NULL, NULL)");
            // an expression, and the position and the text of its error for a value of two dimensions
            final Object[][] cases = {
                    {"dot_product(a, $1)", 19, "arrays have different number of dimensions [dimsLeft=1, dimsRight=2]"},
                    {"1 + dot_product($1, a)", 23, "arrays have different number of dimensions [dimsLeft=2, dimsRight=1]"},
                    {"dim_length(a, 3)", 21, "array dimension out of bounds [dim=3, dims=1]"},
                    {"dim_length($1, 3)", 22, "array dimension out of bounds [dim=3, dims=2]"},
                    {"($1 + $1)::DOUBLE[]", 11, "inconvertible types: DOUBLE[][] -> DOUBLE[]"},
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            try (DoubleArrayParser matrix = new DoubleArrayParser(); DoubleArrayParser list = new DoubleArrayParser()) {
                matrix.of("{{1,2}}");
                list.of("{1,2}");
                for (QueryEngine engine : new QueryEngine[]{QueryEngine.LEGACY, QueryEngine.BATCH}) {
                    sqlExecutionContext.setQueryEngine(engine);
                    for (Object[] test : cases) {
                        for (String table : new String[]{"none", "nulls"}) {
                            final String sql = "SELECT " + test[0] + " FROM " + table;
                            bindVariableService.clear();
                            bindVariableService.define(0, ColumnType.encodeArrayTypeWithWeakDims(ColumnType.DOUBLE, true), 0);
                            try (RecordCursorFactory factory = select(sql)) {
                                bindVariableService.setArray(0, matrix);
                                for (int execution = 0; execution < 2; execution++) {
                                    try (RecordCursor ignored = factory.getCursor(sqlExecutionContext)) {
                                        Assert.fail(engine + ", " + sql);
                                    } catch (SqlException e) {
                                        Assert.assertEquals(engine + ", " + sql, "[" + test[1] + "] " + test[2], e.getMessage());
                                    }
                                }
                                if (sql.contains("$1") && !sql.contains("dim_length")) {
                                    // a variable without a type takes that of its next value
                                    bindVariableService.clear();
                                    bindVariableService.setArray(0, list);
                                    try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                                        Assert.assertEquals(sql, "nulls".equals(table), cursor.hasNext());
                                    }
                                }
                            } catch (SqlException e) {
                                throw new AssertionError(engine + ", " + sql, e);
                            }
                        }
                    }
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    /**
     * The lowering rejects what the batch kernels reject as they compile, with the same error.
     */
    @Test
    public void testRejectedExpressions() throws Exception {
        assertArrays((rnd, t) -> {
            t.compareRejected("a1[0:]", 11, "array slice bounds must be non-zero [dim=1, lowerBound=0, upperBound=9223372036854775807]");
            t.compareRejected("a2[1:, 1:0]", 15, "array slice bounds must be non-zero [dim=2, lowerBound=1, upperBound=0]");
        });
    }

    @Test
    public void testSearches() throws Exception {
        assertArrays((rnd, t) -> {
            for (int i = 0; i < VIEWS_1D.length; i++) {
                final String view = VIEWS_1D[i];
                t.compare("array_position(" + view + ", d)", "array_position(" + view + ", " + view + "[2])", "array_position(" + view + ", NULL)",
                        "array_position(" + view + ", n)", "insertion_point(" + view + ", d)", "insertion_point(" + view + ", d, true)",
                        "insertion_point(" + view + ", " + view + "[3], false)", "insertion_point(" + view + ", " + view + "[3], flag)",
                        "insertion_point(array_sort(" + view + "), n)", "insertion_point(array_sort(" + view + "), " + view + "[1], false)",
                        "insertion_point(array_sort(" + view + ", true), " + view + "[1], flag)", "insertion_point(" + view + ", NULL)",
                        "insertion_point(array_sort(" + view + ", true), " + view + "[2])", "array_position(" + view + ", 1 / 0.0)");
            }
            for (String[] views : new String[][]{VIEWS_1D, VIEWS_2D, VIEWS_3D}) {
                for (String view : views) {
                    t.compare("dim_length(" + view + ", 1)", "dim_length(" + view + ", 2)", "dim_length(" + view + ", 3)", "dim_length(" + view + ", n)",
                            "dim_length(" + view + ", NULL)", "dim_length(" + view + ", 32)");
                }
            }
            t.assertOperations("ARRAY_DIM_LENGTH", "ARRAY_INSERTION_POINT", "ARRAY_POSITION");
            t.assertMessages("array dimension out of bounds [dim=N, dims=N]");
        });
    }

    @Test
    public void testSubscripts() throws Exception {
        assertArrays((rnd, t) -> {
            final String[] indexes = {"1", "-1", "3", "n", "m", "l", "b", "NULL", "n + 1", "100"};
            final String[] ranges = {"1:", "2:", "-2:", "1:3", "2:2", "-3:-1", "n:", "1:n", "n:m", "m:n", "3:1", "50:60", "NULL:", "1:NULL"};
            for (String view : VIEWS_1D) {
                for (String index : indexes) {
                    t.compare(view + '[' + index + ']');
                }
                for (String range : ranges) {
                    t.compare(view + '[' + range + ']', "array_sum(" + view + '[' + range + "])");
                }
            }
            for (String view : VIEWS_2D) {
                for (int i = 0; i < indexes.length; i++) {
                    t.compare(view + '[' + indexes[i] + ']', view + '[' + indexes[i] + ", " + indexes[(i * 3 + 1) % indexes.length] + ']',
                            view + '[' + indexes[i] + ", " + ranges[i] + ']', view + '[' + ranges[i + 3] + ", " + indexes[i] + ']',
                            view + '[' + ranges[i + 2] + ", " + ranges[(i * 3 + 1) % ranges.length] + ']', view + '[' + indexes[i] + "][" + ranges[i] + ']',
                            view + '[' + indexes[i] + "][" + indexes[(i * 7 + 2) % indexes.length] + ']');
                }
            }
            for (String view : VIEWS_3D) {
                for (int i = 0; i < indexes.length; i++) {
                    final String index = indexes[i];
                    final String next = indexes[(i * 3 + 1) % indexes.length];
                    t.compare(view + '[' + index + ']', view + '[' + index + ", " + next + ']', view + '[' + index + ", " + next + ", 1]",
                            view + '[' + ranges[i] + ", " + index + ", " + ranges[i + 1] + ']', view + '[' + index + ", " + ranges[i] + "][" + next + ']',
                            view + "[1:, 1:, " + next + ']', view + '[' + index + "][" + next + "][n]");
                }
            }
            t.compare("a1[l * 1000000000]", "a1[l + 5000000000]", "a2[n, l * 1000000000]", "a1[n:n]", "a1[0]", "(a1 + b1)[1]", "(s::DOUBLE[])[2]");
            t.assertOperations("ARRAY_SUBSCRIPT", "INT_INTERVAL");
            t.assertMessages("array index must be non-zero [dim=N, index=N]", "int overflow on array index [dim=N, index=N]",
                    "array slice bounds must be non-zero [dim=N, lowerBound=N]", "array slice bounds must be non-zero [dim=N, upperBound=N]");
        });
    }

    @Test
    public void testTextArraySubscripts() throws Exception {
        assertArrays((rnd, t) -> {
            t.compare("('{ab,\"\",z z}'::TEXT[])[0]", "('{ab,\"\",z z}'::TEXT[])[1]", "('{ab,\"\",z z}'::TEXT[])[2]", "current_schemas(true)[1]", "current_schemas(true)[n]", "current_schemas(false)[NULL]", "n[1]", "n[m]");
        });
    }

    @Test
    public void testTransforms() throws Exception {
        assertArrays((rnd, t) -> {
            for (String[] views : new String[][]{VIEWS_1D, VIEWS_2D, VIEWS_3D}) {
                for (String view : views) {
                    t.compare("array_cum_sum(" + view + ")", "flatten(" + view + ")", "array_reverse(" + view + ")", "transpose(" + view + ")",
                            "shift(" + view + ", 1)", "shift(" + view + ", -2, 7.5)", "shift(" + view + ", n)", "shift(" + view + ", n, d)",
                            "shift(" + view + ", 0, d)", "shift(" + view + ", NULL)", "shift(" + view + ", m, NULL)", "array_sort(" + view + ")",
                            "array_sort(" + view + ", true)", "array_sort(" + view + ", false, true)", "array_sort(" + view + ", true, false)",
                            "array_reverse(array_sort(" + view + "))", "transpose(transpose(" + view + "))", "flatten(" + view + ")[2:]");
                }
            }
            for (int i = 0; i < VIEWS_2D.length; i++) {
                final String view = VIEWS_2D[i];
                t.compare("matmul(" + view + ", transpose(" + view + "))", "matmul(transpose(" + view + "), " + view + ")",
                        "matmul(" + view + ", " + VIEWS_2D[(i * 5 + 1) % VIEWS_2D.length] + ")", "matmul(" + view + ", a1)", "matmul(a1, " + view + ")",
                        "matmul(" + view + "[1], " + view + "[1:2])");
            }
            t.compare("matmul(a1, b1)", "matmul(a1, a1)", "matmul(a2, transpose(a2)) + 1", "matmul(a2, transpose(b2))[1, 1]");
            t.assertOperations("ARRAY_CUM_SUM", "ARRAY_FLATTEN", "ARRAY_MATMUL", "ARRAY_REVERSE", "ARRAY_SHIFT", "ARRAY_SORT", "ARRAY_TRANSPOSE");
            t.assertMessages("left array row length doesn't match right array column length [leftRowLen=N, rightColLen=N]");
        });
    }

    @Test
    public void testTestsCoverEveryArrayOperation() {
        // a new array operation must join the tests of this class, and the engine
        final Set<String> names = new TreeSet<>();
        for (ScalarLowering.Operation operation : ScalarLowering.Operation.values()) {
            if (operation.name().contains("ARRAY")) {
                names.add(operation.name());
            }
        }
        Assert.assertEquals(Set.of(
                "ARRAY_ADD", "ARRAY_AVG", "ARRAY_BUILD", "ARRAY_COUNT", "ARRAY_CUM_SUM", "ARRAY_DIM_LENGTH", "ARRAY_DIV", "ARRAY_DOT_PRODUCT",
                "ARRAY_ELEMENTWISE", "ARRAY_EQ", "ARRAY_FLATTEN", "ARRAY_INSERTION_POINT", "ARRAY_LITERAL", "ARRAY_MATMUL", "ARRAY_MAX", "ARRAY_MIN",
                "ARRAY_MUL", "ARRAY_NEG", "ARRAY_POSITION", "ARRAY_REVERSE", "ARRAY_ROUND", "ARRAY_SCALAR_DOT_PRODUCT", "ARRAY_SHIFT", "ARRAY_SORT",
                "ARRAY_STDDEV_POP", "ARRAY_STDDEV_SAMP", "ARRAY_SUB", "ARRAY_SUBSCRIPT", "ARRAY_SUM", "ARRAY_TRANSPOSE", "INT_ARRAY_DEREFERENCE",
                "IN_VARCHAR_ARRAY", "L2PRICE_ARRAY", "STRING_ARRAY_SUBSCRIPT"
        ), names);
    }

    /**
     * An array of {@code shape}, or NULL when it is null, whose elements are often ascending.
     */
    private static DirectArray array(Rnd rnd, int[] shape) {
        final DirectArray array = new DirectArray(configuration);
        fill(array, rnd, shape);
        return array;
    }

    /**
     * Two halves of rows in one partition, the second with values of the column {@code late}, which holds none before,
     * and one row in the next partition. The arrays of a row often have the same shape.
     */
    private static void createTable(Rnd rnd) throws Exception {
        execute("""
                CREATE TABLE t (ts TIMESTAMP, id INT, flag BOOLEAN, n INT, m INT, l LONG, b BYTE, h SHORT, d DOUBLE, e DOUBLE, f FLOAT, s STRING,
                v VARCHAR, a1 DOUBLE[], b1 DOUBLE[], a2 DOUBLE[][], b2 DOUBLE[][], a3 DOUBLE[][][], b3 DOUBLE[][][])
                TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL
                """);
        try (DirectArray array = new DirectArray(configuration)) {
            for (int half = 0; half < 2; half++) {
                try (TableWriter writer = getWriter("t")) {
                    for (int i = 0; i < ROWS / 2; i++) {
                        appendRow(writer.newRow(half * 1_000_000L + i), rnd, half * ROWS / 2 + i, array, half == 1);
                    }
                    if (half == 1) {
                        appendRow(writer.newRow(86_400_000_000L), rnd, ROWS, array, true);
                    }
                    writer.commit();
                }
                if (half == 0) {
                    execute("ALTER TABLE t ADD COLUMN late DOUBLE[]");
                }
            }
        }
    }

    private static void appendRow(TableWriter.Row row, Rnd rnd, int id, DirectArray array, boolean hasLate) {
        int column = 1;
        row.putInt(column++, id);
        row.putBool(column++, rnd.nextBoolean());
        row.putInt(column++, rnd.nextInt(12) == 0 ? Numbers.INT_NULL : rnd.nextInt(9) - 3);
        row.putInt(column++, rnd.nextInt(12) == 0 ? Numbers.INT_NULL : rnd.nextInt(30) == 0 ? rnd.nextInt() : rnd.nextInt(6) + 1);
        row.putLong(column++, rnd.nextInt(12) == 0 ? Numbers.LONG_NULL : rnd.nextInt(7) - 1);
        row.putByte(column++, (byte) (rnd.nextInt(7) - 1));
        row.putShort(column++, (short) (rnd.nextInt(12) - 1));
        row.putDouble(column++, number(rnd));
        row.putDouble(column++, number(rnd));
        row.putFloat(column++, (float) number(rnd));
        final String text = text(rnd);
        row.putStr(column++, text);
        final String other = text(rnd);
        row.putVarchar(column++, other == null ? null : new Utf8String(other));
        final int[][] shapes = new int[3][];
        for (int dims = 1; dims <= 3; dims++) {
            shapes[dims - 1] = shape(rnd, dims);
        }
        for (int dims = 1; dims <= 3; dims++) {
            for (int side = 0; side < 2; side++) {
                fill(array, rnd, rnd.nextInt(15) == 0 ? null : rnd.nextInt(5) == 0 ? shape(rnd, dims) : shapes[dims - 1]);
                row.putArray(column++, array);
            }
        }
        if (hasLate) {
            fill(array, rnd, rnd.nextInt(15) == 0 ? null : shapes[0]);
            row.putArray(column, array);
        }
        row.append();
    }

    private static void fill(DirectArray array, Rnd rnd, int[] shape) {
        if (shape == null) {
            array.setType(ColumnType.encodeArrayType(ColumnType.DOUBLE, 1));
            array.ofNull();
            return;
        }
        array.setType(ColumnType.encodeArrayType(ColumnType.DOUBLE, shape.length));
        int count = 1;
        for (int i = 0; i < shape.length; i++) {
            array.setDimLen(i, shape[i]);
            count *= shape[i];
        }
        array.applyShape();
        // ascending with repeats, descending, equal numbers, or any
        final int kind = rnd.nextInt(6);
        double value = rnd.nextInt(10) - 5;
        for (int i = 0; i < count; i++) {
            array.putDouble(i, kind < 3 ? value : number(rnd));
            value += kind == 0 ? rnd.nextInt(3) : kind == 1 ? -rnd.nextInt(3) : 0;
        }
    }

    /**
     * Small whole numbers, which repeat, numbers whose sums round, and the special values.
     */
    private static double number(Rnd rnd) {
        final double sign = rnd.nextInt(3) == 0 ? -1 : 1;
        return sign * switch (rnd.nextInt(12)) {
            case 0 -> Double.NaN;
            case 1 ->
                    new double[]{0, Double.MIN_VALUE, Double.MAX_VALUE, Double.POSITIVE_INFINITY, 1e16, 1e22, 0.1, 2.5, 1e-5, 123_456.785}[rnd.nextInt(10)];
            case 2, 3, 4, 5 -> rnd.nextInt(6);
            case 6, 7 -> rnd.nextInt(100_000) / 1000.0;
            case 8 -> rnd.nextDouble() * 1e15;
            default -> rnd.nextDouble() * 10;
        };
    }

    private static int[] shape(Rnd rnd, int dims) {
        final int[] shape = new int[dims];
        final boolean isEmpty = rnd.nextInt(12) == 0;
        for (int i = 0; i < dims; i++) {
            shape[i] = 1 + switch (dims) {
                case 1 -> rnd.nextInt(8) == 0 ? rnd.nextInt(70) : rnd.nextInt(9);
                case 2 -> rnd.nextInt(8) == 0 ? rnd.nextInt(20) : rnd.nextInt(5);
                default -> rnd.nextInt(4);
            };
        }
        if (isEmpty) {
            // an empty array has no length at all, as the writer of a column keeps it
            for (int i = 0; i < dims; i++) {
                shape[i] = 0;
            }
        }
        return shape;
    }

    /**
     * A text that reads as an array of up to three dimensions, or fails to.
     */
    private static String text(Rnd rnd) {
        return switch (rnd.nextInt(16)) {
            case 0 -> null;
            case 1 -> "";
            case 2 -> "{}";
            case 3 ->
                    new String[]{"{", "abc", "{1,2", "{1,x}", "{1,,2}", "{1 2}", "{{1},{2,3}}", "[1,2]", "{\"1\",\"2\"}", " {1}", "{ 1 , 2 }", "{1,{2}}",
                            "{{}}", "{1}x", "{1e400,1e-400}"}[rnd.nextInt(15)];
            case 4, 5, 6, 7, 8 -> list(rnd, 1);
            case 9, 10, 11, 12 -> list(rnd, 2);
            default -> list(rnd, 3);
        };
    }

    private static String list(Rnd rnd, int dims) {
        final int[] shape = shape(rnd, dims);
        final StringBuilder sink = new StringBuilder();
        list(rnd, shape, 0, sink);
        return sink.toString();
    }

    private static void list(Rnd rnd, int[] shape, int dim, StringBuilder sink) {
        sink.append('{');
        for (int i = 0; i < Math.max(shape[dim], 1); i++) {
            if (i > 0) {
                sink.append(',');
            }
            if (dim + 1 < shape.length) {
                list(rnd, shape, dim + 1, sink);
            } else {
                switch (rnd.nextInt(8)) {
                    case 0 -> sink.append("null");
                    case 1 -> sink.append("NaN");
                    case 2 -> sink.append(rnd.nextInt());
                    default -> sink.append(number(rnd));
                }
            }
        }
        sink.append('}');
    }

    @Test
    public void testArrayLiteralEndToEndWithFiltersAndNulls() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE arr_e2e AS (
                        SELECT
                            x,
                            (x % 3 != 0) flag,
                            CASE WHEN x % 7 = 0 THEN NULL::DOUBLE ELSE x * 1.5 END a,
                            CASE WHEN x % 5 = 0 THEN NULL::DOUBLE ELSE -x * 0.25 END b,
                            (x % 11)::DOUBLE c,
                            (x % 13)::DOUBLE d
                        FROM long_sequence(5_000)
                    )
                    """);
            final StringSink expected0 = new StringSink();
            final StringSink expected1 = new StringSink();
            final StringSink expected2 = new StringSink();
            final StringSink expected3 = new StringSink();
            for (int x = 1; x <= 5_000; x++) {
                final boolean flag = x % 3 != 0;
                final String a = x % 7 == 0 ? "null" : Double.toString(x * 1.5);
                final String b = x % 5 == 0 ? "null" : Double.toString(-x * 0.25);
                final String c = Double.toString(x % 11);
                final String d = Double.toString(x % 13);
                if (flag) {
                    expected0.put('[').put(a).put("]\t[")
                            .put(a).put(',').put(b).put("]\t[")
                            .put(a).put(',').put(b).put(',').put(c).put("]\t[")
                            .put(a).put(',').put(b).put(',').put(c).put(',').put(d).put("]\n");
                }
                if (x % 7 != 0) {
                    expected1.put('[').put(a).put(',').put(b).put(',').put(c).put(',').put(d).put(",5.0]\t[]\t[[")
                            .put(a).put(',').put(b).put("],[").put(c).put(',').put(d).put("]]\t[[[")
                            .put(a).put("],[").put(b).put("]],[[").put(c).put("],[").put(d).put("]]]\n");
                }
                expected2.put('[').put(flag ? "1.0" : "0.0").put(',').put(x % 7 != 0 ? "1.0" : "0.0").put("]\t");
                if (flag) {
                    expected2.put('[').put(a).put(',').put(b).put(',').put(c).put("]\n");
                } else {
                    expected2.put("null\n");
                }
                if (x <= 500) {
                    expected3.put("[1.0,2.0,3.0]\t");
                    if (x % 2 == 0) {
                        expected3.put('[').put(a).put(',').put(b).put(',').put(c).put("]\n");
                    } else {
                        expected3.put('[').put(c).put(',').put(b).put(',').put(a).put("]\n");
                    }
                }
            }
            final int d1 = ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);
            final int d2 = ColumnType.encodeArrayType(ColumnType.DOUBLE, 2);
            final int d3 = ColumnType.encodeArrayType(ColumnType.DOUBLE, 3);
            final Object[][] cases = {
                    {"SELECT ARRAY[a], ARRAY[a, b], ARRAY[a, b, c], ARRAY[a, b, c, d] FROM arr_e2e WHERE flag", expected0, new int[]{d1, d1, d1, d1}},
                    {"SELECT ARRAY[a, b, c, d, 5.0], ARRAY[]::DOUBLE[], ARRAY[[a, b], [c, d]], ARRAY[[[a], [b]], [[c], [d]]] FROM arr_e2e WHERE a IS NOT NULL", expected1, new int[]{d1, d1, d2, d3}},
                    {"SELECT ARRAY[flag, a > 0], CASE WHEN flag THEN ARRAY[a, b, c] END FROM arr_e2e", expected2, new int[]{d1, d1}},
                    {"SELECT ARRAY[1.0, 2.0, 3.0], CASE WHEN x % 2 = 0 THEN ARRAY[a, b, c] ELSE ARRAY[c, b, a] END FROM arr_e2e WHERE x <= 500", expected3, new int[]{d1, d1}},
            };
            final QueryEngine previousEngine = sqlExecutionContext.getQueryEngine();
            sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
            try {
                final StringSink actual = new StringSink();
                for (Object[] c : cases) {
                    final String sql = (String) c[0];
                    final StringSink expected = (StringSink) c[1];
                    final int[] expectedTypes = (int[]) c[2];
                    try (RecordCursorFactory factory = select(sql);
                         RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                        Assert.assertEquals(sql, expectedTypes.length, factory.getMetadata().getColumnCount());
                        for (int i = 0; i < expectedTypes.length; i++) {
                            Assert.assertEquals(sql + " col " + i, expectedTypes[i], factory.getMetadata().getColumnType(i));
                        }
                        CursorPrinter.println(cursor, factory.getMetadata(), actual, false, false);
                    }
                    TestUtils.assertEquals(sql, expected, actual);
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previousEngine);
            }
        });
    }

    private void assertArrays(ArrayTest test) throws Exception {
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            createTable(rnd);
            final NativeExpressionComparison t = new NativeExpressionComparison(sqlExecutionContext, COLUMNS, "t").keyed("id");
            test.run(rnd, t);
            LOG.info().$("arrays [compared=").$safe(t.toString()).I$();
            Assert.assertEquals("expressions the test must compile", Set.of(), t.uncompiled());
        });
    }

    @FunctionalInterface
    private interface ArrayTest {
        void run(Rnd rnd, NativeExpressionComparison t) throws Exception;
    }
}
