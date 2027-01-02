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

package io.questdb.test.griffin.engine.orderby;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.engine.functions.constants.LongConstant;
import io.questdb.griffin.engine.orderby.EncodedSortLightRecordCursorFactory;
import io.questdb.griffin.engine.orderby.EncodedSortLimitedLightRecordCursorFactory;
import io.questdb.griffin.engine.orderby.SortColumn;
import io.questdb.griffin.engine.orderby.SortKeyEncoder;
import io.questdb.griffin.engine.orderby.SortKeyType;
import io.questdb.std.DirectIntList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.Arrays;

/**
 * A sort key column with a written NULLS FIRST or NULLS LAST puts NULL at that end of the order in
 * either direction, and NULL values tie with each other. The tests build the sort factories
 * directly, with a sort column filter that carries the placement.
 */
public class SortKeyEncoderNullsTest extends AbstractCairoTest {
    // type, lowest, middle, highest
    public static final String[][] TYPE_VALUES = {
            {"CHAR", "'a'", "'b'", "'c'"},
            {"INT", "-2147483647", "0", "2147483647"},
            {"LONG", "-9223372036854775807", "0", "9223372036854775807"},
            {"FLOAT", "-1.5", "0.0", "1.5"},
            {"DOUBLE", "-1.5", "0.0", "1.5"},
            {"DATE", "'1969-01-01'", "'1970-01-01'", "'2024-01-01'"},
            {"TIMESTAMP", "'1969-01-01'", "'1970-01-01'", "'2024-01-01'"},
            {"TIMESTAMP_NS", "'1969-01-01'", "'1970-01-01'", "'2024-01-01'"},
            {"IPv4", "'0.0.0.1'", "'127.0.0.1'", "'255.255.255.255'"},
            {"STRING", "''", "'a'", "'b'"},
            {"VARCHAR", "''", "'a'", "'b'"},
            {"SYMBOL", "''", "'a'", "'b'"},
            {"UUID", "'00000000-0000-0000-0000-000000000001'", "'7fffffff-ffff-ffff-ffff-ffffffffffff'",
                    "'ffffffff-ffff-ffff-ffff-ffffffffffff'"},
            // A step of one carries through no word, two words and three words of these values.
            {"LONG256", "0x01", "0x01" + "f".repeat(32), "0x01" + "f".repeat(48)},
            // The high word of the first two is the LONG NULL, as in the NULL of LONG128. Their low words are the lowest
            // and the highest there are, so the plain sort puts NULL between them.
            {"LONG128", "to_long128(0, NULL)", "to_long128(-1, NULL)", "to_long128(0, 1)"},
            {"GEOHASH(1c)", "#0", "#h", "#z"},
            {"GEOHASH(3c)", "#000", "#h00", "#zzz"},
            {"GEOHASH(6c)", "#000000", "#h00000", "#zzzzzz"},
            {"GEOHASH(12c)", "#000000000000", "#h00000000000", "#zzzzzzzzzzzz"},
            {"DECIMAL(2,1)", "-9.9m", "0.0m", "9.9m"},
            {"DECIMAL(4,1)", "-9.9m", "0.0m", "9.9m"},
            {"DECIMAL(9,1)", "-9.9m", "0.0m", "9.9m"},
            {"DECIMAL(18,1)", "-9.9m", "0.0m", "9.9m"},
            {"DECIMAL(38,1)", "-9.9m", "0.0m", "9.9m"},
            {"DECIMAL(76,1)", "-9.9m", "0.0m", "9.9m"},
    };
    private static final boolean[] BOOLEANS = {false, true};

    @Override
    @Before
    public void setUp() {
        super.setUp();
        // Directly constructs legacy EncodedSort*LightRecordCursorFactory over legacy base scans.
        sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
    }

    @Test
    public void testComputedSymbol() throws Exception {
        assertMemoryLeak(() -> {
            // A cast to SYMBOL has no static symbol table, so the key holds the text, not a rank.
            final String source = "(SELECT id, v::SYMBOL v FROM " + createTypeTable(typeIndex("VARCHAR")) + ")";
            try (RecordCursorFactory factory = select("SELECT id, v FROM " + source)) {
                Assert.assertEquals(ColumnType.SYMBOL, factory.getMetadata().getColumnType(1));
                Assert.assertFalse(factory.getMetadata().isSymbolTableStatic(1));
            }
            assertOrder(source, false, true, 2, 5, 3, 1, 4);
            assertOrder(source, false, false, 3, 1, 4, 2, 5);
            assertOrder(source, true, true, 2, 5, 4, 1, 3);
            assertOrder(source, true, false, 4, 1, 3, 2, 5);
        });
    }

    @Test
    public void testDefaultNullOrderMatchesPlainSort() throws Exception {
        assertMemoryLeak(() -> {
            // isDefaultNullOrder() is true exactly when the plain sort in that direction already gives the order of
            // the placement.
            for (int i = 0; i < TYPE_VALUES.length; i++) {
                final String type = TYPE_VALUES[i][0];
                final String query = "SELECT id, v FROM " + createTypeTable(i);
                final int columnType;
                try (RecordCursorFactory factory = select(query)) {
                    columnType = factory.getMetadata().getColumnType(1);
                }
                final int[] asc = sortIds(query, SortColumn.encode(1, false), SortColumn.encode(0, false));
                final int[] desc = sortIds(query, SortColumn.encode(1, true), SortColumn.encode(0, false));
                Assert.assertEquals(
                        type + " ASC NULLS FIRST",
                        Arrays.equals(new int[]{2, 5, 3, 1, 4}, asc),
                        SortKeyEncoder.isDefaultNullOrder(columnType, false, true)
                );
                Assert.assertEquals(
                        type + " ASC NULLS LAST",
                        Arrays.equals(new int[]{3, 1, 4, 2, 5}, asc),
                        SortKeyEncoder.isDefaultNullOrder(columnType, false, false)
                );
                Assert.assertEquals(
                        type + " DESC NULLS FIRST",
                        Arrays.equals(new int[]{2, 5, 4, 1, 3}, desc),
                        SortKeyEncoder.isDefaultNullOrder(columnType, true, true)
                );
                Assert.assertEquals(
                        type + " DESC NULLS LAST",
                        Arrays.equals(new int[]{4, 1, 3, 2, 5}, desc),
                        SortKeyEncoder.isDefaultNullOrder(columnType, true, false)
                );
            }
        });
    }

    @Test
    public void testEveryType() throws Exception {
        assertMemoryLeak(() -> {
            for (int i = 0; i < TYPE_VALUES.length; i++) {
                final String table = createTypeTable(i);
                assertOrder(table, false, true, 2, 5, 3, 1, 4);
                assertOrder(table, false, false, 3, 1, 4, 2, 5);
                assertOrder(table, true, true, 2, 5, 4, 1, 3);
                assertOrder(table, true, false, 4, 1, 3, 2, 5);
            }
        });
    }

    @Test
    public void testFilterHelpers() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE helpers (i INT, s SYMBOL, b BINARY)");
            try (RecordCursorFactory factory = select("SELECT i, s, b FROM helpers")) {
                final RecordMetadata metadata = factory.getMetadata();
                final IntList filter = new IntList();
                filter.add(SortColumn.encode(0, false, false));
                filter.add(SortColumn.encode(1, true, true));
                Assert.assertTrue(SortKeyEncoder.isSupported(metadata, filter));

                final IntHashSet indexes = SortKeyEncoder.extractSortKeyColumnIndexes(filter);
                Assert.assertEquals(2, indexes.size());
                Assert.assertTrue(indexes.contains(0));
                Assert.assertTrue(indexes.contains(1));

                // only the static SYMBOL gets a rank map, at its column index
                final ObjList<DirectIntList> rankMaps = SortKeyEncoder.createRankMaps(metadata, filter);
                try {
                    Assert.assertEquals(2, rankMaps.size());
                    Assert.assertNull(rankMaps.getQuick(0));
                    Assert.assertNotNull(rankMaps.getQuick(1));
                } finally {
                    Misc.freeObjList(rankMaps);
                }

                filter.add(SortColumn.encode(2, false, true));
                Assert.assertFalse(SortKeyEncoder.isSupported(metadata, filter));
            }
        });
    }

    @Test
    public void testInfinities() throws Exception {
        assertMemoryLeak(() -> {
            for (String type : new String[]{"DOUBLE", "FLOAT"}) {
                final String table = "inf_" + type;
                execute("CREATE TABLE " + table + " (id INT, v " + type + ")");
                execute(
                        "INSERT INTO " + table + " VALUES (1, 'Infinity'), (2, NULL), (3, '-Infinity'), (4, 1.5), (5, -1.5)"
                );
                // An infinity must be stored as one. 'Infinity'::DOUBLE folds to NaN; the bare string does not.
                assertQuery("SELECT id FROM " + table + " WHERE v > 100 OR v < -100")
                        .noLeakCheck()
                        .returns("id\n1\n3\n");
                assertOrder(table, false, true, 1, 2, 3, 5, 4);
                assertOrder(table, false, false, 5, 4, 1, 2, 3);
                assertOrder(table, true, true, 1, 2, 3, 4, 5);
                assertOrder(table, true, false, 4, 5, 1, 2, 3);
            }
        });
    }

    @Test
    public void testIsDefaultNullOrder() {
        // DECIMAL, GEOHASH and TIMESTAMP_NS carry more than the tag in the type.
        final int[] nullLowest = {
                ColumnType.INT, ColumnType.SYMBOL, ColumnType.VARCHAR, ColumnType.getDecimalType(76, 1),
                ColumnType.getGeoHashTypeWithBits(5), ColumnType.TIMESTAMP_NANO, ColumnType.DOUBLE, ColumnType.FLOAT
        };
        for (boolean isDesc : BOOLEANS) {
            for (boolean isNullsFirst : BOOLEANS) {
                final String form = (isDesc ? "DESC" : "ASC") + (isNullsFirst ? " NULLS FIRST" : " NULLS LAST");
                for (int type : new int[]{ColumnType.BOOLEAN, ColumnType.BYTE, ColumnType.SHORT, ColumnType.NULL}) {
                    Assert.assertTrue(
                            ColumnType.nameOf(type) + ' ' + form,
                            SortKeyEncoder.isDefaultNullOrder(type, isDesc, isNullsFirst)
                    );
                }
                for (int type : new int[]{ColumnType.LONG128}) {
                    Assert.assertFalse(
                            ColumnType.nameOf(type) + ' ' + form,
                            SortKeyEncoder.isDefaultNullOrder(type, isDesc, isNullsFirst)
                    );
                }
                for (int type : nullLowest) {
                    Assert.assertEquals(
                            ColumnType.nameOf(type) + ' ' + form,
                            isNullsFirst != isDesc,
                            SortKeyEncoder.isDefaultNullOrder(type, isDesc, isNullsFirst)
                    );
                }
            }
        }
    }

    @Test
    public void testOneKey() throws Exception {
        assertMemoryLeak(() -> {
            for (int i = 0; i < TYPE_VALUES.length; i++) {
                final String table = createTypeTable(i);
                for (boolean isNullsFirst : BOOLEANS) {
                    assertOneKey(table, false, isNullsFirst, new int[]{2, 5}, 3, 1, 4);
                    assertOneKey(table, true, isNullsFirst, new int[]{2, 5}, 4, 1, 3);
                }
            }
        });
    }

    @Test
    public void testPlacementKeepsKeyType() throws Exception {
        // NULL moves inside the key, so a placement never makes the key wider. A wider key means larger entries to sort.
        assertMemoryLeak(() -> {
            for (int i = 0; i < TYPE_VALUES.length; i++) {
                assertPlacementKeepsKeyType(createTypeTable(i));
            }
            for (String type : new String[]{"BOOLEAN", "BYTE", "SHORT"}) {
                execute("CREATE TABLE t_" + type + " (id INT, v " + type + ")");
                assertPlacementKeepsKeyType("t_" + type);
            }
            final int nullsLast = SortColumn.encode(1, false, false);
            Assert.assertSame(SortKeyType.FIXED_8, keyType("t_LONG", nullsLast));
            Assert.assertSame(SortKeyType.FIXED_16, keyType("t_UUID", nullsLast));
            Assert.assertSame(SortKeyType.FIXED_32, keyType("t_LONG256", nullsLast));
            Assert.assertSame(SortKeyType.FIXED_32, keyType("t_DECIMAL_76_1_", nullsLast));
        });
    }

    @Test
    public void testPlainColumnsBesideNullOrder() throws Exception {
        assertMemoryLeak(() -> {
            // A column without a placement keeps its plain order, NULL lowest, in a key with one.
            execute("CREATE TABLE mixed (id INT, v INT, s VARCHAR, i INT)");
            execute("""
                    INSERT INTO mixed VALUES
                    (1, 1, 'b', 1), (2, 1, NULL, NULL), (3, 1, 'a', 2), (4, NULL, NULL, NULL), (5, NULL, 'a', 1)""");
            final String query = "SELECT id, v, s, i FROM mixed";
            final int vNullsLast = SortColumn.encode(1, false, false);
            // fixed-width key
            Assert.assertArrayEquals(
                    new int[]{2, 1, 3, 4, 5},
                    sortIds(query, vNullsLast, SortColumn.encode(3, false), SortColumn.encode(0, false))
            );
            // variable-width key
            Assert.assertArrayEquals(
                    new int[]{2, 3, 1, 4, 5},
                    sortIds(query, vNullsLast, SortColumn.encode(2, false), SortColumn.encode(0, false))
            );
        });
    }

    @Test
    public void testSymbolRankWidths() throws Exception {
        assertMemoryLeak(() -> {
            // 198, 297 and 69,300 symbols give ranks of 1, 2 and 4 bytes. Every hundredth row is NULL, and the
            // padding keeps the text order of the values equal to the order of the ids.
            for (int n : new int[]{200, 300, 70_000}) {
                final String table = "sym_" + n;
                execute(
                        "CREATE TABLE " + table + " AS (SELECT x::INT id, (CASE WHEN x % 100 = 0 THEN NULL"
                                + " ELSE lpad(x::STRING, 6, '0') END)::SYMBOL v FROM long_sequence(" + n + "))"
                );
                final IntList nullIds = new IntList();
                final IntList valueIds = new IntList();
                final IntList reversedValueIds = new IntList();
                for (int id = 1; id <= n; id++) {
                    (id % 100 == 0 ? nullIds : valueIds).add(id);
                }
                for (int i = valueIds.size() - 1; i >= 0; i--) {
                    reversedValueIds.add(valueIds.getQuick(i));
                }
                assertOrder(table, false, true, concat(nullIds, valueIds));
                assertOrder(table, false, false, concat(valueIds, nullIds));
                assertOrder(table, true, true, concat(nullIds, reversedValueIds));
                assertOrder(table, true, false, concat(reversedValueIds, nullIds));
                for (boolean isNullsFirst : BOOLEANS) {
                    assertOneKey(table, false, isNullsFirst, nullIds.toArray(), valueIds.toArray());
                    assertOneKey(table, true, isNullsFirst, nullIds.toArray(), reversedValueIds.toArray());
                }
            }
        });
    }

    @Test
    public void testTopK() throws Exception {
        assertMemoryLeak(() -> {
            // The first rows fill the top K; the later rows meet its threshold, which compares the leading word of
            // a key before encoding the rest. Every value is longer than that word, and every seventh row is NULL.
            // The second key, s DESC, breaks ties for the larger id, so the winners come late in the scan.
            execute("""
                    CREATE TABLE top_rows AS (
                        SELECT x::INT id,
                               (CASE WHEN x % 7 = 0 THEN NULL ELSE lpad((x % 100)::STRING, 12, '0') END)::VARCHAR v,
                               lpad(x::STRING, 5, '0')::VARCHAR s
                        FROM long_sequence(10_000)
                    )""");
            final String query = "SELECT id, v, s FROM top_rows";
            // NULL rows are multiples of 7
            assertTopK(query, SortColumn.encode(1, false, true), 9996, 9989, 9982);
            assertTopK(query, SortColumn.encode(1, true, true), 9996, 9989, 9982);
            // '000000000000': multiples of 100 that are not multiples of 7
            assertTopK(query, SortColumn.encode(1, false, false), 10_000, 9900, 9700);
            // '000000000099': 99 more than a multiple of 100, not a multiple of 7
            assertTopK(query, SortColumn.encode(1, true, false), 9999, 9899, 9799);
            // without a placement NULL sorts lowest
            assertTopK(query, SortColumn.encode(1, false), 9996, 9989, 9982);
            assertTopK(query, SortColumn.encode(1, true), 9999, 9899, 9799);
        });
    }

    @Test
    public void testTypesWithoutNull() throws Exception {
        assertMemoryLeak(() -> {
            // These types hold no NULL, so a placement leaves the order of the values as it is.
            final String[][] typeValues = {
                    // type, then the values of ids 1, 2 and 3
                    {"BOOLEAN", "true", "false", "true"},
                    {"BYTE", "0", "-128", "127"},
                    {"SHORT", "0", "-32768", "32767"},
            };
            final int[][] ascIds = {{2, 1, 3}, {2, 1, 3}, {2, 1, 3}};
            final int[][] descIds = {{1, 3, 2}, {3, 1, 2}, {3, 1, 2}};
            for (int i = 0; i < typeValues.length; i++) {
                final String[] row = typeValues[i];
                final String table = "t_" + row[0];
                execute("CREATE TABLE " + table + " (id INT, v " + row[0] + ")");
                execute("INSERT INTO " + table + " VALUES (1, " + row[1] + "), (2, " + row[2] + "), (3, " + row[3] + ")");
                for (boolean isNullsFirst : BOOLEANS) {
                    assertOrder(table, false, isNullsFirst, ascIds[i]);
                    assertOrder(table, true, isNullsFirst, descIds[i]);
                }
            }
        });
    }

    private static int[] concat(IntList head, IntList tail) {
        final IntList ids = new IntList(head.size() + tail.size());
        ids.addAll(head);
        ids.addAll(tail);
        return ids.toArray();
    }

    // Rows enter as middle, NULL, lowest, highest, NULL, with ids 1 to 5.
    private static String createTypeTable(int typeIndex) throws Exception {
        final String[] row = TYPE_VALUES[typeIndex];
        final String table = "t_" + row[0].replaceAll("[^A-Za-z0-9]", "_");
        execute("CREATE TABLE " + table + " (id INT, v " + row[0] + ")");
        execute(
                "INSERT INTO " + table + " VALUES (1, " + row[2] + "), (2, NULL), (3, " + row[1] + "), (4, " + row[3]
                        + "), (5, NULL)"
        );
        return table;
    }

    private static String describe(String source, boolean isDesc, boolean isNullsFirst) {
        return "ORDER BY v" + (isDesc ? " DESC" : "") + (isNullsFirst ? " NULLS FIRST" : " NULLS LAST") + " on " + source;
    }

    private static SortKeyType keyType(String table, int... sortColumns) throws Exception {
        final IntList filter = new IntList();
        for (int sortColumn : sortColumns) {
            filter.add(sortColumn);
        }
        try (
                RecordCursorFactory factory = select("SELECT id, v FROM " + table);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext);
                SortKeyEncoder encoder = new SortKeyEncoder(factory.getMetadata(), filter)
        ) {
            return encoder.init(cursor);
        }
    }

    private static int[] readIds(RecordCursor cursor) {
        final IntList ids = new IntList();
        final Record record = cursor.getRecord();
        while (cursor.hasNext()) {
            ids.add(record.getInt(0));
        }
        return ids.toArray();
    }

    private static int[] sortIds(String query, int... sortColumns) throws Exception {
        final ListColumnFilter filter = new ListColumnFilter();
        for (int sortColumn : sortColumns) {
            filter.add(sortColumn);
        }
        final RecordCursorFactory base = select(query);
        try (
                RecordCursorFactory factory =
                        new EncodedSortLightRecordCursorFactory(configuration, base.getMetadata(), base, filter);
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            return readIds(cursor);
        }
    }

    private static int typeIndex(String type) {
        for (int i = 0; i < TYPE_VALUES.length; i++) {
            if (TYPE_VALUES[i][0].equals(type)) {
                return i;
            }
        }
        throw new AssertionError(type);
    }

    // Sorts by v alone. The NULL rows tie, so only their set is fixed: nullIds lists it in ascending order. The other
    // rows come in the order of valueIds.
    private void assertOneKey(
            String source,
            boolean isDesc,
            boolean isNullsFirst,
            int[] nullIds,
            int... valueIds
    ) throws Exception {
        final String message = describe(source, isDesc, isNullsFirst);
        final int[] ids = sortIds("SELECT id, v FROM " + source, SortColumn.encode(1, isDesc, isNullsFirst));
        Assert.assertEquals(message, nullIds.length + valueIds.length, ids.length);
        final int nullsAt = isNullsFirst ? 0 : valueIds.length;
        final int[] actualNullIds = Arrays.copyOfRange(ids, nullsAt, nullsAt + nullIds.length);
        Arrays.sort(actualNullIds);
        Assert.assertArrayEquals(message, nullIds, actualNullIds);
        final int valuesAt = isNullsFirst ? nullIds.length : 0;
        Assert.assertArrayEquals(message, valueIds, Arrays.copyOfRange(ids, valuesAt, valuesAt + valueIds.length));
    }

    // Sorts by v with the placement, then by id.
    private void assertOrder(String source, boolean isDesc, boolean isNullsFirst, int... ids) throws Exception {
        Assert.assertArrayEquals(
                describe(source, isDesc, isNullsFirst),
                ids,
                sortIds(
                        "SELECT id, v FROM " + source,
                        SortColumn.encode(1, isDesc, isNullsFirst),
                        SortColumn.encode(0, false)
                )
        );
    }

    // Compares the key of each placement with the key of the plain sort: by v alone, then by v and id.
    private void assertPlacementKeepsKeyType(String table) throws Exception {
        final int id = SortColumn.encode(0, false);
        for (boolean isDesc : BOOLEANS) {
            final int plain = SortColumn.encode(1, isDesc);
            for (boolean isNullsFirst : BOOLEANS) {
                final String message = describe(table, isDesc, isNullsFirst);
                final int placed = SortColumn.encode(1, isDesc, isNullsFirst);
                Assert.assertSame(message, keyType(table, plain), keyType(table, placed));
                Assert.assertSame(message + ", id", keyType(table, plain, id), keyType(table, placed, id));
            }
        }
    }

    // Keeps as many rows as ids holds, by the given sort column, then by s DESC.
    private void assertTopK(String query, int sortColumn, int... ids) throws Exception {
        final ListColumnFilter filter = new ListColumnFilter();
        filter.add(sortColumn);
        filter.add(SortColumn.encode(2, true));
        final RecordCursorFactory base = select(query);
        try (
                EncodedSortLimitedLightRecordCursorFactory factory = new EncodedSortLimitedLightRecordCursorFactory(
                        configuration,
                        base.getMetadata(),
                        base,
                        new LimitBounds(new LongConstant(ids.length), null, 0),
                        filter,
                        -1,
                        false,
                        null,
                        configuration.getSqlSortValueMaxBytes()
                );
                RecordCursor cursor = factory.getCursor(sqlExecutionContext)
        ) {
            Assert.assertArrayEquals("sort column " + sortColumn + " on " + query, ids, readIds(cursor));
            // the later rows met a threshold
            Assert.assertTrue(factory.getCompactionCount() > 0);
        }
    }
}
