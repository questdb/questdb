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

package io.questdb.test.griffin.engine.functions.array;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.arr.DirectArray;
import io.questdb.cairo.vm.api.MemoryA;
import io.questdb.test.AbstractCairoTest;
import org.junit.Test;

public class ArrayCreateFunctionFactoryTest extends AbstractCairoTest {

    @Test
    public void testAllDecimalElements() throws Exception {
        assertException("SELECT ARRAY[1.5m, 2.5m]", 13, "unsupported array element type [type=DECIMAL(2,1)]");
    }

    @Test
    public void testBooleanColumnElement() throws Exception {
        assertQuery("SELECT ARRAY[b, true] arr FROM tango")
                .ddl("CREATE TABLE tango (b BOOLEAN)", "INSERT INTO tango VALUES (false), (true)")
                .expectSize()
                .returns("arr\n[0.0,1.0]\n[1.0,1.0]\n");
    }

    @Test
    public void testBooleanElementsStillWork() throws Exception {
        // BOOLEAN has no DOUBLE overload but BooleanFunction.getDouble() is implemented
        assertQuery("SELECT ARRAY[true, false] arr")
                .expectSize()
                .returns("arr\n[1.0,0.0]\n");
    }

    @Test
    public void testDecimalBindVariableElement() throws Exception {
        assertMemoryLeak(() -> {
            bindVariableService.setDecimal(0, 0, 0, 0, 125, ColumnType.getDecimalType(10, 2));
            assertExceptionNoLeakCheck("SELECT ARRAY[$1]", 13, "unsupported array element type [type=DECIMAL(10,2)]");
            assertExceptionNoLeakCheck("SELECT ARRAY[$1, 1.0]", 13, "unsupported array element type [type=DECIMAL(10,2)]");
            assertExceptionNoLeakCheck("SELECT ARRAY[1.0, $1]", 18, "unsupported array element type [type=DECIMAL(10,2)]");
        });
    }

    @Test
    public void testDecimalColumnElement() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tango (d DECIMAL(10, 2))");
            execute("INSERT INTO tango VALUES (1.25m)");
            assertExceptionNoLeakCheck(
                    "SELECT ARRAY[d] FROM tango",
                    13,
                    "unsupported array element type [type=DECIMAL(10,2)]"
            );
        });
    }

    @Test
    public void testDoubleBindVariableElement() throws Exception {
        assertMemoryLeak(() -> {
            bindVariableService.setDouble(0, 2.5);
            assertQuery("SELECT ARRAY[$1, 1.0] arr")
                    .noLeakCheck()
                    .expectSize()
                    .returns("arr\n[2.5,1.0]\n");
        });
    }

    @Test
    public void testDoubleElementsStillWork() throws Exception {
        assertQuery("SELECT ARRAY[[1.0, 2], [3, 4.5]] arr")
                .expectSize()
                .columnType(0, ColumnType.encodeArrayType(ColumnType.DOUBLE, 2))
                .returns("arr\n[[1.0,2.0],[3.0,4.5]]\n");
    }

    @Test
    public void testMixedDecimalAndDoubleElements() throws Exception {
        assertException("SELECT ARRAY[1.5, 2.5m]", 18, "unsupported array element type [type=DECIMAL(2,1)]");
        assertException("SELECT ARRAY[2.5m, 1.5]", 13, "unsupported array element type [type=DECIMAL(2,1)]");
    }

    @Test
    public void testNestedDecimalElements() throws Exception {
        assertException("SELECT ARRAY[[1.5m, 2.5m], [3.5m, 4.5m]]", 28, "unsupported array element type [type=DECIMAL(2,1)]");
    }

    @Test
    public void testNonNumericElements() throws Exception {
        assertException("SELECT ARRAY[rnd_uuid4()]", 13, "unsupported array element type [type=UUID]");
        assertException("SELECT ARRAY[rnd_long256()]", 13, "unsupported array element type [type=LONG256]");
    }

    @Test
    public void testConstantSubArraysOfDifferentShapes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (a DOUBLE[], a2 DOUBLE[][], a3 DOUBLE[][][])");
            execute("INSERT INTO t VALUES (ARRAY[1.0, 2.0], ARRAY[[1.0, 2.0], [3.0, 4.0]], ARRAY[[[1.0], [2.0]], [[3.0], [4.0]]])");
            // the column, the array, and the sub-array where it fails: the first one whose shape is
            // not the first sub-array's, at its '[', or a cast at its '::'
            final String[][] arrays = {
                    {"a2", "ARRAY[[1.0, 2.0], [3.0]]", "[3.0]"},
                    {"a2", "ARRAY[[1.0], [2.0, 3.0], [4.0, 5.0, 6.0]]", "[2.0, 3.0]"},
                    {"a2", "ARRAY[[1, 2.0], [true]]", "[true]"},
                    {"a2", "ARRAY['{1.0, 2.0}'::double[], '{3.0}'::double[]]", "::double[]]"},
                    {"a2", "ARRAY[ARRAY[1.0] * 2, ARRAY[1.0, 2.0]]", "[1.0, 2.0]"},
                    {"a3", "ARRAY[[[1.0], [2.0]], [[3.0]]]", "[[3.0]]"},
                    {"a3", "ARRAY[[[1.0]], [[2.0, 3.0]]]", "[[2.0, 3.0]]"},
                    {"a3", "ARRAY[[[1.0], [2.0, 3.0]]]", "[2.0, 3.0]"},
                    {"a3", "ARRAY['{{1.0}}'::double[][], ARRAY[[1.0, 2.0]]]", "[[1.0, 2.0]]"},
                    // an empty sub-array takes the element type of the others
                    {"a2", "ARRAY[[1.0], []]", "[]"},
                    {"a2", "ARRAY[[], [1.0]]", "[1.0]"},
                    {"a3", "ARRAY[[[1.0]], [[]]]", "[[]]"},
                    // a sub-array that differs before a NULL one
                    {"a2", "ARRAY[[1.0], [2.0, 3.0], NULL::double[]]", "[2.0, 3.0]"}
            };
            for (String[] row : arrays) {
                for (String sql : new String[]{
                        "SELECT " + row[1] + " arr FROM t",
                        "SELECT * FROM t WHERE " + row[0] + " = " + row[1] + " AND 1 = 2"
                }) {
                    assertExceptionNoLeakCheck(sql, sql.indexOf(row[1]) + row[1].indexOf(row[2]), "array shapes don't match");
                }
            }
            // sub-arrays of the same shape build the array
            assertQuery("SELECT ARRAY[[1.0, 2.0], '{3.0, 4.0}'::double[], ARRAY[2.5, 3.0] * 2] arr FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("arr\n[[1.0,2.0],[3.0,4.0],[5.0,6.0]]\n");
            assertQuery("SELECT * FROM t WHERE a3 = ARRAY[[[1.0], [2.0]], '{{3.0}, {4.0}}'::double[][]]")
                    .noLeakCheck()
                    .returns("""
                            a\ta2\ta3
                            [1.0,2.0]\t[[1.0,2.0],[3.0,4.0]]\t[[[1.0],[2.0]],[[3.0],[4.0]]]
                            """);
            // the binder does not read sub-arrays that are not constants, whose shapes the function
            // reads for each row
            bindVariableService.clear();
            bindVariableService.setDouble(0, 5.0);
            for (String array : new String[]{"ARRAY[[1.0, 2.0], [$1]]", "ARRAY[[$1], [1.0, 2.0]]", "ARRAY[[1.0], a]"}) {
                assertQuery("SELECT * FROM t WHERE a2 = " + array + " AND 1 = 2").noLeakCheck().returns("a\ta2\ta3\n");
                assertQuery("SELECT " + array + " arr FROM t").noLeakCheck().failsWith("array shapes don't match");
            }
            // as many elements in another shape
            for (String array : new String[]{"ARRAY[[[1.0], [2.0]], [[$1, 3.0]]]", "ARRAY[[[1.0], [$1]], [[$1, $1]]]"}) {
                assertQuery("SELECT * FROM t WHERE a3 = " + array + " AND 1 = 2").noLeakCheck().returns("a\ta2\ta3\n");
                assertQuery("SELECT " + array + " arr FROM t").noLeakCheck().failsWith("array shapes don't match");
            }
            assertQuery("SELECT ARRAY[[[1.0], [2.0]], [[$1], [3.0]]] arr FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("arr\n[[[1.0],[2.0]],[[5.0],[3.0]]]\n");
            // nor does it know the shape of a NULL sub-array, or of an array with one
            for (String array : new String[]{"ARRAY[[1.0, 2.0], NULL::double[]]", "ARRAY[[1.0, 2.0], '{abc}'::double[]]"}) {
                assertQuery("SELECT * FROM t WHERE a2 = " + array + " AND 1 = 2").noLeakCheck().returns("a\ta2\ta3\n");
            }
            assertQuery("SELECT * FROM t WHERE a3 = ARRAY[ARRAY['{1.0}'::double[], '{abc}'::double[]], [[1.0, 2.0]]] AND 1 = 2")
                    .noLeakCheck()
                    .returns("a\ta2\ta3\n");
        });
    }

    @Test
    public void testEmptySubArrays() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (a DOUBLE[])");
            execute("INSERT INTO t VALUES (ARRAY[]), (ARRAY[1.0])");
            // sub-arrays that are all empty and of no element type keep it
            assertQuery("SELECT ARRAY[[], []] arr, typeOf(ARRAY[[], []]) type FROM long_sequence(1)")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            arr\ttype
                            []\tunknown
                            """);
            assertQuery("SELECT ARRAY[a, []] arr FROM t WHERE dim_length(a, 1) = 0")
                    .noLeakCheck()
                    .returns("arr\n[]\n");
            final String sql = "SELECT ARRAY[a, []] arr FROM t";
            assertQuery(sql).noLeakCheck().fails(sql.indexOf("[]"), "array shapes don't match");
        });
    }

    @Test
    public void testNullSubArrays() throws Exception {
        // a NULL sub-array has no shape, so the array is NULL, as an array operator over a NULL
        // array is; a sub-array of another shape before it fails the array first
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (a DOUBLE[])");
            execute("INSERT INTO t VALUES (ARRAY[1.0, 2.0]), (NULL), (ARRAY[3.0, 4.0]), (ARRAY[5.0])");
            for (String array : new String[]{
                    "ARRAY[[1.0, 2.0], NULL::double[]]",
                    "ARRAY[NULL::double[], [1.0]]",
                    "ARRAY[[1.0], '{abc}'::double[]]",
                    "ARRAY[[1.0], NULL::double[], [2.0, 3.0]]",
                    "ARRAY[ARRAY['{1.0}'::double[], '{abc}'::double[]], [[1.0, 2.0]]]"
            }) {
                assertQuery("SELECT " + array + " arr FROM long_sequence(1)")
                        .noLeakCheck()
                        .expectSize()
                        .returns("arr\nnull\n");
                assertQuery("SELECT * FROM t WHERE dim_length(" + array + ", 1) = 1 AND 1 = 2").noLeakCheck().returns("a\n");
            }
            // the NULL row sits between rows that build an array
            assertQuery("SELECT ARRAY[a, ARRAY[7.0, 8.0]] arr1, ARRAY[ARRAY[7.0, 8.0], a] arr2 FROM t LIMIT 3")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            arr1\tarr2
                            [[1.0,2.0],[7.0,8.0]]\t[[7.0,8.0],[1.0,2.0]]
                            null\tnull
                            [[3.0,4.0],[7.0,8.0]]\t[[7.0,8.0],[3.0,4.0]]
                            """);
            final String ragged = "SELECT ARRAY[a, ARRAY[7.0, 8.0]] arr FROM t";
            assertQuery(ragged).noLeakCheck().fails(ragged.indexOf("[7.0"), "array shapes don't match");
            try (DirectArray value = new DirectArray(configuration)) {
                value.setType(ColumnType.encodeArrayType(ColumnType.DOUBLE, 1));
                value.setDimLen(0, 2);
                value.applyShape();
                final MemoryA mem = value.startMemoryA();
                mem.putDouble(7.0);
                mem.putDouble(8.0);
                bindVariableService.clear();
                bindVariableService.define(0, ColumnType.encodeArrayType(ColumnType.DOUBLE, 1), 0);
                bindVariableService.setArray(0, null);
                assertQuery("SELECT ARRAY[[1.0, 2.0], $1] arr FROM long_sequence(1)")
                        .noLeakCheck()
                        .expectSize()
                        .returns("arr\nnull\n");
                bindVariableService.setArray(0, value);
                assertQuery("SELECT ARRAY[[1.0, 2.0], $1] arr FROM long_sequence(1)")
                        .noLeakCheck()
                        .expectSize()
                        .returns("arr\n[[1.0,2.0],[7.0,8.0]]\n");
            }
        });
    }

    @Test
    public void testNullBindVariableElement() throws Exception {
        assertMemoryLeak(() -> {
            bindVariableService.define(0, ColumnType.DOUBLE, 0);
            assertQuery("SELECT ARRAY[$1, 1.0] arr")
                    .noLeakCheck()
                    .expectSize()
                    .returns("arr\n[null,1.0]\n");

            // the decimal bind variable is rejected on its type, whether or not it carries a value
            bindVariableService.clear();
            bindVariableService.define(0, ColumnType.getDecimalType(10, 2), 0);
            assertExceptionNoLeakCheck("SELECT ARRAY[$1, 1.0]", 13, "unsupported array element type [type=DECIMAL(10,2)]");
        });
    }
}
