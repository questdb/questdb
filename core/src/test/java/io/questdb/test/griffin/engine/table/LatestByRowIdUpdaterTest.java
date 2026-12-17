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

package io.questdb.test.griffin.engine.table;

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapValue;
import io.questdb.griffin.engine.table.LatestByRowIdUpdater;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

import static io.questdb.griffin.engine.table.LatestByRowIdUpdater.ROW_ID_VALUE_INDEX;

public class LatestByRowIdUpdaterTest extends AbstractCairoTest {
    private static final LatestByRowIdUpdater UPDATER = LatestByRowIdUpdater.INSTANCE;

    @Test
    public void testEmptyValueIsNull() throws Exception {
        assertMemoryLeak(() -> {
            try (Map map = newMap()) {
                final MapValue value = value(map, 1);
                UPDATER.updateEmpty(value);
                Assert.assertEquals(Numbers.LONG_NULL, value.getLong(ROW_ID_VALUE_INDEX));
            }
        });
    }

    @Test
    public void testMergeKeepsTheGreaterRowId() throws Exception {
        assertMemoryLeak(() -> {
            try (Map dest = newMap(); Map src = newMap()) {
                // key 1: the destination holds the later row; key 2: the source does; key 3: only the source has it
                put(dest, 1, 50);
                put(dest, 2, 10);
                put(src, 1, 40);
                put(src, 2, 20);
                put(src, 3, 30);
                dest.merge(src, UPDATER);
                Assert.assertEquals(3, dest.size());
                Assert.assertEquals(50, value(dest, 1).getLong(ROW_ID_VALUE_INDEX));
                Assert.assertEquals(20, value(dest, 2).getLong(ROW_ID_VALUE_INDEX));
                Assert.assertEquals(30, value(dest, 3).getLong(ROW_ID_VALUE_INDEX));
            }
        });
    }

    @Test
    public void testSetFunctionsIsUnsupported() {
        Assert.assertThrows(UnsupportedOperationException.class, () -> UPDATER.setFunctions(new ObjList<>()));
    }

    @Test
    public void testUpdateKeepsTheGreaterRowId() throws Exception {
        assertMemoryLeak(() -> {
            try (Map map = newMap()) {
                MapValue value = value(map, 7);
                Assert.assertTrue(value.isNew());
                UPDATER.updateNew(value, null, 100);
                // a worker may reduce an earlier frame after a later one, so an earlier row must not win
                value = value(map, 7);
                Assert.assertFalse(value.isNew());
                UPDATER.updateExisting(value, null, 99);
                Assert.assertEquals(100, value(map, 7).getLong(ROW_ID_VALUE_INDEX));
                UPDATER.updateExisting(value(map, 7), null, 100);
                Assert.assertEquals(100, value(map, 7).getLong(ROW_ID_VALUE_INDEX));
                UPDATER.updateExisting(value(map, 7), null, 101);
                Assert.assertEquals(101, value(map, 7).getLong(ROW_ID_VALUE_INDEX));
            }
        });
    }

    private static Map newMap() {
        final ArrayColumnTypes keyTypes = new ArrayColumnTypes().add(ColumnType.LONG);
        final ArrayColumnTypes valueTypes = new ArrayColumnTypes().add(ColumnType.LONG);
        return MapFactory.createUnorderedMap(configuration, keyTypes, valueTypes);
    }

    private static void put(Map map, long key, long rowId) {
        final MapValue value = value(map, key);
        Assert.assertTrue(value.isNew());
        UPDATER.updateNew(value, null, rowId);
    }

    private static MapValue value(Map map, long key) {
        final MapKey mapKey = map.withKey();
        mapKey.putLong(key);
        return mapKey.createValue();
    }
}
