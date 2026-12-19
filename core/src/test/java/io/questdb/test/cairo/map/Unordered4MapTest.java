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

package io.questdb.test.cairo.map;

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SingleColumnType;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapRecord;
import io.questdb.cairo.map.MapRecordCursor;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.map.Unordered4Map;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.griffin.engine.functions.columns.LongColumn;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.std.Chars;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongLongAscList;
import io.questdb.std.DirectLongLongSortedList;
import io.questdb.std.Hash;
import io.questdb.std.Long256Impl;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

public class Unordered4MapTest extends AbstractCairoTest {
    Decimal128 decimal128 = new Decimal128();
    Decimal256 decimal256 = new Decimal256();

    @Test
    public void testCountKeyPairsKeepPhysicalOrderAcrossWrapAndAnOddLastRow() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            for (boolean selected : new boolean[]{false, true}) {
                try (Unordered4Map actual = newCountMap(24); Unordered4Map reference = newCountMap(24);
                     DirectIntList keys = new DirectIntList(130, MemoryTag.NATIVE_DEFAULT);
                     DirectIntList indexes = new DirectIntList(65, MemoryTag.NATIVE_DEFAULT)) {
                    final int mask = actual.getKeyCapacity() - 1;
                    // Find two ordinary keys with the same starting slot at the end of the table.
                    int first = 1;
                    while ((Hash.hashInt64(first) & mask) != mask) {
                        first++;
                    }
                    int second = first + 1;
                    while ((Hash.hashInt64(second) & mask) != mask) {
                        second++;
                    }
                    final int[] pattern = {first, second, -7, -7, 0, first, second, 0, 0, 0, second, first};
                    for (int row = 0; row < 65; row++) {
                        if (selected) {
                            keys.add(-1000 - row);
                        }
                        indexes.add((int) keys.size());
                        final int key = row == 64 ? Integer.MIN_VALUE : pattern[row % pattern.length];
                        keys.add(key);
                        final MapKey expected = reference.withKey();
                        expected.putInt(key);
                        expected.createValue();
                    }
                    for (int pass = 0; pass < 2; pass++) {
                        Assert.assertTrue(actual.tryRegisterIntCountKeys(keys.getAddress(), selected ? indexes.getAddress() : 0, 65));
                        assertSameCountGroups(reference, actual);
                        if (pass == 0) {
                            for (int key : new int[]{first, second, 0, -7, Integer.MIN_VALUE}) {
                                long count = (1L << 50) + key;
                                Unsafe.putLong(reference.findValueAddress(key), count);
                                Unsafe.putLong(actual.findValueAddress(key), count);
                            }
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testDirectRegistrationKeepsCountsAndPhysicalOrderAcrossGrowth() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (Unordered4Map candidate = newCountMap(24); Unordered4Map reference = newCountMap(24);
                 DirectIntList keys = new DirectIntList(256, MemoryTag.NATIVE_DEFAULT);
                 DirectIntList indexes = new DirectIntList(256, MemoryTag.NATIVE_DEFAULT)) {
                for (int batch = 0; batch < 32; batch++) {
                    keys.clear();
                    indexes.clear();
                    boolean selected = (batch & 1) == 0;
                    for (int row = 0; row < 256; row++) {
                        int index = batch * 256 + row;
                        keys.add(index % 101 == 0 ? 0 : index % 97 == 0 ? Integer.MIN_VALUE : index * 7919 % 4093 - 2046);
                        if (row % 3 != 1) {
                            indexes.add(row);
                        }
                    }
                    int rows = selected ? (int) indexes.size() : 256;
                    for (int i = 0; i < rows; i++) {
                        MapKey key = reference.withKey();
                        key.putInt(keys.get(selected ? indexes.get(i) : i));
                        key.createValue();
                    }
                    Assert.assertTrue(candidate.tryRegisterIntCountKeys(keys.getAddress(), selected ? indexes.getAddress() : 0, rows));
                    Assert.assertEquals(reference.getKeyCapacity(), candidate.getKeyCapacity());
                    Assert.assertEquals(reference.size(), candidate.size());
                    assertSameCountGroups(reference, candidate);
                    if (batch == 0) {
                        for (int k : new int[]{0, keys.get(2)}) {
                            long payload = Long.MAX_VALUE - k;
                            Unsafe.putLong(candidate.findValueAddress(k), payload);
                            Unsafe.putLong(reference.findValueAddress(k), payload);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testParallelCountResizePreservesPhysicalOrderAfterInterruptedCopy() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (Unordered4Map actual = newCountMap(24); Unordered4Map reference = newCountMap(24);
                 DirectIntList data = new DirectIntList(1, MemoryTag.NATIVE_DEFAULT)) {
                final AtomicInteger completed = new AtomicInteger();
                final IllegalStateException cancellation = new IllegalStateException("cancel this resize");
                actual.setCountResizeTasks((n, copy) -> {
                    for (int part = n - 1; part >= 0; part--) {
                        copy.accept(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER, part);
                        if (part == n / 2 && completed.getAndIncrement() == 0) {
                            throw cancellation;
                        }
                    }
                });
                for (int row = 0; row < 185_000; row++) {
                    int key = row % 137 == 0 ? 0 : row % 241 == 0 ? Integer.MIN_VALUE : row * 7919;
                    data.clear();
                    data.add(key);
                    try {
                        Assert.assertTrue(actual.tryRegisterIntCountKeys(data.getAddress(), 0, 1));
                    } catch (IllegalStateException ex) {
                        Assert.assertSame(cancellation, ex);
                        assertSameCountGroups(reference, actual);
                        Assert.assertTrue(actual.tryRegisterIntCountKeys(data.getAddress(), 0, 1));
                    }
                    MapKey r = reference.withKey();
                    r.putInt(key);
                    r.createValue();
                    if (row % 1531 == 0) {
                        final long payload = (1L << 47) + row;
                        Unsafe.putLong(actual.findValueAddress(key), payload);
                        Unsafe.putLong(reference.findValueAddress(key), payload);
                    }
                }
                Assert.assertTrue(completed.get() >= 3);
                assertSameCountGroups(reference, actual);
            }
        });
    }

    @Test
    public void testDirectRegistrationLeavesPriorKeysReadableAtResizeLimit() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (Unordered4Map map = newCountMap(0);
                 DirectIntList key = new DirectIntList(1, MemoryTag.NATIVE_DEFAULT)) {
                int i = 1;
                do {
                    key.clear();
                    key.add(i);
                    try {
                        Assert.assertTrue(map.tryRegisterIntCountKeys(key.getAddress(), 0, 1));
                    } catch (CairoException e) {
                        Assert.assertTrue(e.getFlyweightMessage().toString().contains("resizes exceeded"));
                        break;
                    }
                    i++;
                } while (i < 1024);
                Assert.assertTrue(i < 1024);
                Assert.assertEquals(i - 1, map.size());
                Assert.assertEquals(0, map.findValueAddress(i));
                for (int previous = 1; previous < i; previous++) {
                    Assert.assertNotEquals(0, map.findValueAddress(previous));
                }
                map.clear();
                Assert.assertTrue(map.tryRegisterIntCountKeys(key.getAddress(), 0, 1));
                Assert.assertEquals(1, map.size());
            }
        });
    }

    @Test
    public void testDirectCountRegistrationLeavesOtherLayoutsUntouched() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (Unordered4Map map = new Unordered4Map(ColumnType.INT, new SingleColumnType(ColumnType.INT), 64, 0.7, 4);
                 DirectIntList keys = new DirectIntList(2, MemoryTag.NATIVE_DEFAULT)) {
                keys.add(0);
                keys.add(19);
                Assert.assertFalse(map.tryRegisterIntCountKeys(keys.getAddress(), 0, 2));
                Assert.assertEquals(0, map.size());
            }
        });
    }

    private static void assertSameCountGroups(Unordered4Map reference, Unordered4Map actual) {
        Assert.assertEquals(reference.size(), actual.size());
        MapRecordCursor expected = reference.getCursor();
        MapRecordCursor found = actual.getCursor();
        while (expected.hasNext()) {
            Assert.assertTrue(found.hasNext());
            Assert.assertEquals(expected.getRecord().getInt(1), found.getRecord().getInt(1));
            Assert.assertEquals(expected.getRecord().getLong(0), found.getRecord().getLong(0));
        }
        Assert.assertFalse(found.hasNext());
    }

    private static Unordered4Map newCountMap(int resizes) {
        return new Unordered4Map(ColumnType.INT, new SingleColumnType(ColumnType.LONG), 64, 0.7, resizes);
    }

    @Test
    public void testAllValueTypes() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            Rnd rnd = new Rnd();

            ArrayColumnTypes valueTypes = new ArrayColumnTypes();
            valueTypes.add(ColumnType.BYTE);
            valueTypes.add(ColumnType.SHORT);
            valueTypes.add(ColumnType.CHAR);
            valueTypes.add(ColumnType.INT);
            valueTypes.add(ColumnType.LONG);
            valueTypes.add(ColumnType.FLOAT);
            valueTypes.add(ColumnType.DOUBLE);
            valueTypes.add(ColumnType.BOOLEAN);
            valueTypes.add(ColumnType.DATE);
            valueTypes.add(ColumnType.TIMESTAMP);
            valueTypes.add(ColumnType.getGeoHashTypeWithBits(20));
            valueTypes.add(ColumnType.LONG256);
            valueTypes.add(ColumnType.UUID);
            valueTypes.add(ColumnType.getDecimalType(2, 0)); // DECIMAL8
            valueTypes.add(ColumnType.getDecimalType(4, 0)); // DECIMAL16
            valueTypes.add(ColumnType.getDecimalType(8, 0)); // DECIMAL32
            valueTypes.add(ColumnType.getDecimalType(16, 0)); // DECIMAL64
            valueTypes.add(ColumnType.getDecimalType(32, 0)); // DECIMAL128
            valueTypes.add(ColumnType.getDecimalType(64, 0)); // DECIMAL256

            try (Unordered4Map map = new Unordered4Map(ColumnType.IPv4, valueTypes, 64, 0.8, 24)) {
                final int N = 100;
                for (int i = 0; i < N; i++) {
                    MapKey key = map.withKey();
                    key.putIPv4(rnd.nextInt());

                    MapValue value = key.createValue();
                    Assert.assertTrue(value.isNew());

                    value.putByte(0, rnd.nextByte());
                    value.putShort(1, rnd.nextShort());
                    value.putChar(2, rnd.nextChar());
                    value.putInt(3, rnd.nextInt());
                    value.putLong(4, rnd.nextLong());
                    value.putFloat(5, rnd.nextFloat());
                    value.putDouble(6, rnd.nextDouble());
                    value.putBool(7, rnd.nextBoolean());
                    value.putDate(8, rnd.nextLong());
                    value.putTimestamp(9, rnd.nextLong());
                    value.putInt(10, rnd.nextInt());
                    Long256Impl long256 = new Long256Impl();
                    long256.fromRnd(rnd);
                    value.putLong256(11, long256);
                    value.putLong128(12, rnd.nextLong(), rnd.nextLong());
                    value.putByte(13, rnd.nextByte());
                    value.putShort(14, rnd.nextShort());
                    value.putInt(15, rnd.nextInt());
                    value.putLong(16, rnd.nextLong());
                    decimal128.ofRaw(
                            rnd.nextLong(),
                            rnd.nextLong()
                    );
                    value.putDecimal128(17, decimal128);
                    decimal256.ofRaw(
                            rnd.nextLong(),
                            rnd.nextLong(),
                            rnd.nextLong(),
                            rnd.nextLong()
                    );
                    value.putDecimal256(18, decimal256);
                }

                rnd.reset();

                // assert that all values are good
                for (int i = 0; i < N; i++) {
                    MapKey key = map.withKey();
                    key.putIPv4(rnd.nextInt());

                    MapValue value = key.createValue();
                    Assert.assertFalse(value.isNew());

                    Assert.assertEquals(rnd.nextByte(), value.getByte(0));
                    Assert.assertEquals(rnd.nextShort(), value.getShort(1));
                    Assert.assertEquals(rnd.nextChar(), value.getChar(2));
                    Assert.assertEquals(rnd.nextInt(), value.getInt(3));
                    Assert.assertEquals(rnd.nextLong(), value.getLong(4));
                    Assert.assertEquals(rnd.nextFloat(), value.getFloat(5), 0.000000001f);
                    Assert.assertEquals(rnd.nextDouble(), value.getDouble(6), 0.000000001d);
                    Assert.assertEquals(rnd.nextBoolean(), value.getBool(7));
                    Assert.assertEquals(rnd.nextLong(), value.getDate(8));
                    Assert.assertEquals(rnd.nextLong(), value.getTimestamp(9));
                    Assert.assertEquals(rnd.nextInt(), value.getInt(10));
                    Long256Impl long256 = new Long256Impl();
                    long256.fromRnd(rnd);
                    Assert.assertEquals(long256, value.getLong256A(11));
                    Assert.assertEquals(rnd.nextLong(), value.getLong128Lo(12));
                    Assert.assertEquals(rnd.nextLong(), value.getLong128Hi(12));
                    Assert.assertEquals(rnd.nextByte(), value.getDecimal8(13));
                    Assert.assertEquals(rnd.nextShort(), value.getDecimal16(14));
                    Assert.assertEquals(rnd.nextInt(), value.getDecimal32(15));
                    Assert.assertEquals(rnd.nextLong(), value.getDecimal64(16));
                    value.getDecimal128(17, decimal128);
                    Assert.assertEquals(rnd.nextLong(), decimal128.getHigh());
                    Assert.assertEquals(rnd.nextLong(), decimal128.getLow());
                    value.getDecimal256(18, decimal256);
                    Assert.assertEquals(rnd.nextLong(), decimal256.getHh());
                    Assert.assertEquals(rnd.nextLong(), decimal256.getHl());
                    Assert.assertEquals(rnd.nextLong(), decimal256.getLh());
                    Assert.assertEquals(rnd.nextLong(), decimal256.getLl());
                }

                try (RecordCursor cursor = map.getCursor()) {
                    HashMap<Integer, Long> keyToRowIds = new HashMap<>();
                    LongList rowIds = new LongList();
                    final Record record = cursor.getRecord();
                    while (cursor.hasNext()) {
                        // key part, comes after value part in records
                        int key = record.getIPv4(19);
                        keyToRowIds.put(key, record.getRowId());
                        rowIds.add(record.getRowId());
                    }

                    // Validate that we get the same sequence after toTop.
                    cursor.toTop();
                    int i = 0;
                    while (cursor.hasNext()) {
                        int key = record.getIPv4(19);
                        Assert.assertEquals((long) keyToRowIds.get(key), record.getRowId());
                        Assert.assertEquals(rowIds.getQuick(i++), record.getRowId());
                    }

                    // Validate that recordAt jumps to what we previously inserted.
                    rnd.reset();
                    for (i = 0; i < N; i++) {
                        int key = rnd.nextInt();
                        long rowId = keyToRowIds.get(key);
                        cursor.recordAt(record, rowId);

                        // value part, it comes first in record
                        int col = 0;
                        Assert.assertEquals(rnd.nextByte(), record.getByte(col++));
                        Assert.assertEquals(rnd.nextShort(), record.getShort(col++));
                        Assert.assertEquals(rnd.nextChar(), record.getChar(col++));
                        Assert.assertEquals(rnd.nextInt(), record.getInt(col++));
                        Assert.assertEquals(rnd.nextLong(), record.getLong(col++));
                        Assert.assertEquals(rnd.nextFloat(), record.getFloat(col++), 0.000000001f);
                        Assert.assertEquals(rnd.nextDouble(), record.getDouble(col++), 0.000000001d);
                        Assert.assertEquals(rnd.nextBoolean(), record.getBool(col++));
                        Assert.assertEquals(rnd.nextLong(), record.getDate(col++));
                        Assert.assertEquals(rnd.nextLong(), record.getTimestamp(col++));
                        Assert.assertEquals(rnd.nextInt(), record.getInt(col++));
                        Long256Impl long256 = new Long256Impl();
                        long256.fromRnd(rnd);
                        Assert.assertEquals(long256, record.getLong256A(col++));
                        Assert.assertEquals(rnd.nextLong(), record.getLong128Lo(col));
                        Assert.assertEquals(rnd.nextLong(), record.getLong128Hi(col++));
                        Assert.assertEquals(rnd.nextByte(), record.getDecimal8(col++));
                        Assert.assertEquals(rnd.nextShort(), record.getDecimal16(col++));
                        Assert.assertEquals(rnd.nextInt(), record.getDecimal32(col++));
                        Assert.assertEquals(rnd.nextLong(), record.getDecimal64(col++));
                        record.getDecimal128(col++, decimal128);
                        Assert.assertEquals(rnd.nextLong(), decimal128.getHigh());
                        Assert.assertEquals(rnd.nextLong(), decimal128.getLow());
                        record.getDecimal256(col, decimal256);
                        Assert.assertEquals(rnd.nextLong(), decimal256.getHh());
                        Assert.assertEquals(rnd.nextLong(), decimal256.getHl());
                        Assert.assertEquals(rnd.nextLong(), decimal256.getLh());
                        Assert.assertEquals(rnd.nextLong(), decimal256.getLl());
                    }
                }
            }
        });
    }

    @Test
    public void testClearOnLazyMapDoesNotCrash() throws Exception {
        // A lazily constructed map (openOnInit=false) keeps memStart == 0 until reopen(),
        // so clear() must skip the backing memset instead of writing to address 0.
        TestUtils.assertMemoryLeak(() -> {
            SingleColumnType valueTypes = new SingleColumnType(ColumnType.LONG);
            try (Unordered4Map map = new Unordered4Map(ColumnType.INT, valueTypes, 64, 0.8, 24, false)) {
                Assert.assertFalse(map.isOpen());
                map.clear();
                Assert.assertFalse(map.isOpen());
                Assert.assertEquals(0, map.size());

                // The map remains usable after a real reopen().
                map.reopen();
                Assert.assertTrue(map.isOpen());
                MapKey key = map.withKey();
                key.putInt(42);
                MapValue value = key.createValue();
                Assert.assertTrue(value.isNew());
                value.putLong(0, 1);
                Assert.assertEquals(1, map.size());

                map.clear();
                Assert.assertEquals(0, map.size());
            }
        });
    }

    @Test
    public void testFuzz() throws Exception {
        final Rnd rnd = TestUtils.generateRandom(LOG);
        TestUtils.assertMemoryLeak(() -> {
            SingleColumnType valueTypes = new SingleColumnType(ColumnType.LONG);

            HashMap<Integer, Long> oracle = new HashMap<>();
            try (Unordered4Map map = new Unordered4Map(ColumnType.INT, valueTypes, 64, 0.8, Integer.MAX_VALUE)) {
                final int N = 100000;
                for (int i = 0; i < N; i++) {
                    MapKey key = map.withKey();
                    int i0 = rnd.nextInt();
                    key.putInt(i0);

                    MapValue value = key.createValue();
                    value.putLong(0, i0);

                    oracle.put(i0, (long) i0);
                }

                Assert.assertEquals(oracle.size(), map.size());

                // assert map contents
                for (Map.Entry<Integer, Long> e : oracle.entrySet()) {
                    MapKey key = map.withKey();
                    key.putInt(e.getKey());

                    MapValue value = key.findValue();
                    Assert.assertFalse(value.isNew());
                    Assert.assertEquals((long) e.getKey(), value.getLong(0));
                    Assert.assertEquals((long) e.getValue(), value.getLong(0));
                }
            }
        });
    }

    @Test
    public void testPutBinUnsupported() throws Exception {
        assertUnsupported(key -> key.putBin(null));
    }

    @Test
    public void testPutDateUnsupported() throws Exception {
        assertUnsupported(key -> key.putDate(0));
    }

    @Test
    public void testPutDecimal128Unsupported() throws Exception {
        assertUnsupported(key -> key.putDecimal128(null));
    }

    @Test
    public void testPutDecimal256Unsupported() throws Exception {
        assertUnsupported(key -> key.putDecimal256(null));
    }

    @Test
    public void testPutDoubleUnsupported() throws Exception {
        assertUnsupported(key -> key.putDouble(0.0));
    }

    @Test
    public void testPutFloatUnsupported() throws Exception {
        assertUnsupported(key -> key.putFloat(0));
    }

    @Test
    public void testPutLong128Unsupported() throws Exception {
        assertUnsupported(key -> key.putLong128(0, 0));
    }

    @Test
    public void testPutLong256ObjectUnsupported() throws Exception {
        assertUnsupported(key -> key.putLong256(null));
    }

    @Test
    public void testPutLong256ValuesUnsupported() throws Exception {
        assertUnsupported(key -> key.putLong256(0, 0, 0, 0));
    }

    @Test
    public void testPutLongUnsupported() throws Exception {
        assertUnsupported(key -> key.putLong(0));
    }

    @Test
    public void testPutStrRangeUnsupported() throws Exception {
        assertUnsupported(key -> key.putStr(null, 0, 0));
    }

    @Test
    public void testPutStrUnsupported() throws Exception {
        assertUnsupported(key -> key.putStr(null));
    }

    @Test
    public void testPutTimestampUnsupported() throws Exception {
        assertUnsupported(key -> key.putTimestamp(0));
    }

    @Test
    public void testPutVarcharUnsupported() throws Exception {
        assertUnsupported(key -> key.putVarchar((Utf8Sequence) null));
    }

    @Test
    public void testSingleZeroKey() {
        try (Unordered4Map map = new Unordered4Map(ColumnType.INT, new SingleColumnType(ColumnType.LONG), 16, 0.8, 24)) {
            MapKey key = map.withKey();
            key.putInt(0);
            MapValue value = key.createValue();
            Assert.assertTrue(value.isNew());
            value.putLong(0, 42);

            try (RecordCursor cursor = map.getCursor()) {
                final Record record = cursor.getRecord();
                Assert.assertTrue(cursor.hasNext());
                Assert.assertEquals(0, record.getInt(1));
                Assert.assertEquals(42, record.getLong(0));

                // Validate that we get the same sequence after toTop.
                cursor.toTop();
                Assert.assertTrue(cursor.hasNext());
                Assert.assertEquals(0, record.getInt(1));
                Assert.assertEquals(42, record.getLong(0));
            }
        }
    }

    @Test
    public void testTopK() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final int heapCapacity = 3;
            SingleColumnType valueTypes = new SingleColumnType(ColumnType.LONG);

            try (
                    Unordered4Map map = new Unordered4Map(ColumnType.SYMBOL, valueTypes, 64, 0.8, Integer.MAX_VALUE);
                    DirectLongLongSortedList list = new DirectLongLongAscList(heapCapacity, MemoryTag.NATIVE_DEFAULT)
            ) {
                for (int i = 0; i < 100; i++) {
                    MapKey key = map.withKey();
                    key.putInt(i);

                    MapValue value = key.createValue();
                    value.putLong(0, i);
                }

                MapRecordCursor mapCursor = map.getCursor();
                mapCursor.longTopK(list, LongColumn.newInstance(0));

                Assert.assertEquals(heapCapacity, list.size());

                MapRecord mapRecord = mapCursor.getRecord();
                DirectLongLongSortedList.Cursor heapCursor = list.getCursor();
                for (int i = 0; i < heapCapacity; i++) {
                    Assert.assertTrue(heapCursor.hasNext());
                    mapCursor.recordAt(mapRecord, heapCursor.index());
                    Assert.assertEquals(heapCursor.value(), mapRecord.getLong(0));
                }
            }
        });
    }

    @Test
    public void testUnsupportedKeyTypes() throws Exception {
        short[] columnTypes = new short[]{
                ColumnType.BINARY,
                ColumnType.STRING,
                ColumnType.VARCHAR,
                ColumnType.LONG128,
                ColumnType.UUID,
                ColumnType.LONG256,
                ColumnType.LONG,
                ColumnType.FLOAT,
                ColumnType.DOUBLE,
                ColumnType.TIMESTAMP,
                ColumnType.DATE,
                ColumnType.GEOLONG,
                ColumnType.DECIMAL64,
                ColumnType.DECIMAL128,
                ColumnType.DECIMAL256,
        };
        for (short columnType : columnTypes) {
            TestUtils.assertMemoryLeak(() -> {
                try (Unordered4Map ignore = new Unordered4Map(columnType, new SingleColumnType(ColumnType.LONG), 64, 0.5, 1)) {
                    Assert.fail();
                } catch (CairoException e) {
                    Assert.assertTrue(Chars.contains(e.getMessage(), "unexpected key type"));
                }
            });
        }
    }

    private static void assertUnsupported(Consumer<? super MapKey> putKeyFn) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (Unordered4Map map = new Unordered4Map(ColumnType.INT, new SingleColumnType(ColumnType.LONG), 64, 0.5, 1)) {
                MapKey key = map.withKey();
                try {
                    putKeyFn.accept(key);
                    Assert.fail();
                } catch (UnsupportedOperationException e) {
                    Assert.assertTrue(true);
                }
            }
        });
    }
}
