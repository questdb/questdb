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

package io.questdb.test.griffin;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.HashJoinGroupByKeys;
import io.questdb.griffin.HashJoinKeyLayout;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.IntList;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

/**
 * {@link HashJoinKeyLayout} turns the reconciled keys, whose columns address the inputs' base
 * columns, into compiled-record indexes through a mapping per input. The metadatas here stand for
 * compiled inputs whose columns the mappings name; the layout holds no native memory.
 */
public class HashJoinKeyLayoutTest extends AbstractCairoTest {
    // Base column indexes of the inputs the keys address.
    private static final int I = 0;
    private static final int L = 1;
    private static final int STR = 3;
    private static final int SYM = 16;
    private static final int TS = 9;
    private static final int TS_NS = 10;
    private static final int VC = 18;

    @Test
    public void testIntLayoutStagesNothing() {
        final HashJoinGroupByKeys keys = new HashJoinGroupByKeys();
        Assert.assertTrue(keys.add(I, ColumnType.INT, I, ColumnType.INT));
        final HashJoinKeyLayout layout = layout(keys,
                metadata(column("l", ColumnType.LONG), column("i", ColumnType.INT)), ints(L, I),
                metadata(column("i", ColumnType.INT)), ints(I));
        Assert.assertEquals("ka.i=kb.i", layout.getCondition());
        Assert.assertFalse(layout.isKeyStaged());
        Assert.assertFalse(layout.isSymbolKey());
        Assert.assertEquals(1, layout.getProbeKeyColumn());
        Assert.assertEquals(0, layout.getBuildKeyColumn());
        Assert.assertEquals(0, layout.getKeyTypes().getColumnCount());
        Assert.assertNull(layout.newProbeKeySink());
        Assert.assertNull(layout.newBuildKeySink());
        Assert.assertTrue(layout.hasStaticSymbolTables());
        Assert.assertEquals(0, layout.getSymbolKeyProbeColumns().size());
    }

    @Test
    public void testLayoutKeepsWhatItReadsOfReusedKeys() {
        // The planner clears and refills its keys for the next join once a layout compiled them,
        // so the layout must not read them later.
        final HashJoinGroupByKeys keys = new HashJoinGroupByKeys();
        Assert.assertTrue(keys.add(SYM, ColumnType.SYMBOL, SYM, ColumnType.SYMBOL));
        final RecordMetadata symbols = symbolKeyMetadata(true, true);
        final HashJoinKeyLayout symbolLayout = layout(keys, symbols, ints(L, SYM), symbols, ints(L, SYM));
        keys.clear();
        Assert.assertTrue(keys.add(L, ColumnType.LONG, L, ColumnType.LONG));
        Assert.assertTrue(keys.add(SYM, ColumnType.SYMBOL, SYM, ColumnType.SYMBOL));
        final HashJoinKeyLayout stagedLayout = layout(keys, symbols, ints(L, SYM), symbols, ints(L, SYM));
        keys.clear();

        Assert.assertFalse(symbolLayout.isKeyStaged());
        Assert.assertTrue(symbolLayout.isSymbolKey());
        Assert.assertNull(symbolLayout.newProbeKeySink());
        Assert.assertNull(symbolLayout.newBuildKeySink());
        Assert.assertEquals("ka.sym=kb.sym", symbolLayout.getCondition());
        Assert.assertEquals("[1]", symbolLayout.getSymbolKeyProbeColumns().toString());

        Assert.assertTrue(stagedLayout.isKeyStaged());
        Assert.assertFalse(stagedLayout.isSymbolKey());
        Assert.assertNotNull(stagedLayout.newProbeKeySink());
        Assert.assertNotNull(stagedLayout.newBuildKeySink());
        Assert.assertEquals(2, stagedLayout.getKeyTypes().getColumnCount());
        Assert.assertEquals(ColumnType.LONG, stagedLayout.getKeyTypes().getColumnType(0));
        Assert.assertEquals(ColumnType.SYMBOL, stagedLayout.getKeyTypes().getColumnType(1));
        Assert.assertEquals("ka.l=kb.l and ka.sym=kb.sym", stagedLayout.getCondition());
    }

    @Test
    public void testMappingsPlaceTheKeyColumns() {
        // Each mapping lists, per compiled-record index, the base column that index holds, so the
        // key columns follow the mappings, whatever order the inputs compiled their columns in.
        final HashJoinGroupByKeys keys = new HashJoinGroupByKeys();
        Assert.assertTrue(keys.add(L, ColumnType.LONG, L, ColumnType.LONG));
        Assert.assertTrue(keys.add(TS, ColumnType.TIMESTAMP, TS_NS, ColumnType.TIMESTAMP_NANO));
        Assert.assertTrue(keys.add(STR, ColumnType.STRING, VC, ColumnType.VARCHAR));
        Assert.assertTrue(keys.add(SYM, ColumnType.SYMBOL, STR, ColumnType.STRING));
        final GenericRecordMetadata probe = metadata(column("str", ColumnType.STRING), column("i", ColumnType.INT),
                column("ts", ColumnType.TIMESTAMP), column("l", ColumnType.LONG),
                new TableColumnMetadata("sym", ColumnType.SYMBOL, IndexType.NONE, 0, true, null));
        final GenericRecordMetadata build = metadata(column("l", ColumnType.LONG), column("vc", ColumnType.VARCHAR),
                column("str", ColumnType.STRING), column("tn", ColumnType.TIMESTAMP_NANO));
        final HashJoinKeyLayout layout = layout(keys, probe, ints(STR, I, TS, L, SYM), build, ints(L, VC, STR, TS_NS));
        Assert.assertEquals("ka.l=kb.l and ka.ts=kb.tn and ka.str=kb.vc and ka.sym=kb.str", layout.getCondition());
        Assert.assertEquals("[3,2,0,4]", layout.getProbeKeyColumns().toString());
        Assert.assertEquals("[0,3,1,2]", layout.getBuildKeyColumns().toString());
        Assert.assertTrue(layout.isKeyStaged());
        Assert.assertFalse(layout.isSymbolKey());
        Assert.assertEquals(4, layout.getKeyTypes().getColumnCount());
        Assert.assertEquals(ColumnType.LONG, layout.getKeyTypes().getColumnType(0));
        Assert.assertEquals(ColumnType.TIMESTAMP, layout.getKeyTypes().getColumnType(1));
        Assert.assertEquals(ColumnType.VARCHAR, layout.getKeyTypes().getColumnType(2));
        Assert.assertEquals(ColumnType.STRING, layout.getKeyTypes().getColumnType(3));
        // The SYMBOL key that meets a STRING compares as text, so nothing translates.
        Assert.assertEquals(0, layout.getSymbolKeyProbeColumns().size());
        Assert.assertEquals(0, layout.getSymbolKeyBuildColumns().size());
        // Every caller takes sinks of its own.
        Assert.assertNotNull(layout.newProbeKeySink());
        Assert.assertNotNull(layout.newBuildKeySink());
        Assert.assertNotSame(layout.newProbeKeySink(), layout.newProbeKeySink());
        Assert.assertNotSame(layout.newBuildKeySink(), layout.newBuildKeySink());
    }

    @Test
    public void testRejectsInconsistentMappings() {
        final HashJoinGroupByKeys keys = new HashJoinGroupByKeys();
        Assert.assertTrue(keys.add(L, ColumnType.LONG, L, ColumnType.LONG));
        final RecordMetadata probe = metadata(column("i", ColumnType.INT), column("l", ColumnType.LONG));
        final RecordMetadata build = metadata(column("i", ColumnType.INT), column("l", ColumnType.LONG));
        // Each input in turn gets a mapping of the wrong size, one without the key column, and one
        // that names the key column at the INT column.
        assertLayoutFails(keys, probe, ints(I), build, ints(I, L), "hash join input mapping size mismatch");
        assertLayoutFails(keys, probe, ints(I, L), build, ints(I, L, STR), "hash join input mapping size mismatch");
        assertLayoutFails(keys, probe, ints(I, STR), build, ints(I, L), "missing hash join input column");
        assertLayoutFails(keys, probe, ints(I, L), build, ints(I, STR), "missing hash join input column");
        assertLayoutFails(keys, probe, ints(L, I), build, ints(I, L), "hash join input key type mismatch");
        assertLayoutFails(keys, probe, ints(I, L), build, ints(L, I), "hash join input key type mismatch");
        // The consistent mappings compile.
        final HashJoinKeyLayout layout = layout(keys, probe, ints(I, L), build, ints(I, L));
        Assert.assertEquals("ka.l=kb.l", layout.getCondition());
        Assert.assertEquals("[1]", layout.getProbeKeyColumns().toString());
        Assert.assertEquals("[1]", layout.getBuildKeyColumns().toString());
    }

    @Test
    public void testSymbolKeysNeedStaticSymbolTables() {
        // A lone SYMBOL pair takes the INT layout; next to a LONG pair it is staged. Either way both
        // inputs need a static symbol table on the SYMBOL key column.
        for (boolean isComposite : new boolean[]{false, true}) {
            final HashJoinGroupByKeys keys = new HashJoinGroupByKeys();
            if (isComposite) {
                Assert.assertTrue(keys.add(L, ColumnType.LONG, L, ColumnType.LONG));
            }
            Assert.assertTrue(keys.add(SYM, ColumnType.SYMBOL, SYM, ColumnType.SYMBOL));
            for (int i = 0; i < 4; i++) {
                final boolean isProbeStatic = (i & 1) == 0;
                final boolean isBuildStatic = (i & 2) == 0;
                final String message = "composite: " + isComposite + ", probe static: " + isProbeStatic + ", build static: " + isBuildStatic;
                final HashJoinKeyLayout layout = layout(keys,
                        symbolKeyMetadata(isProbeStatic, false), ints(SYM, L),
                        symbolKeyMetadata(isBuildStatic, true), ints(L, SYM));
                Assert.assertEquals(message, isProbeStatic && isBuildStatic, layout.hasStaticSymbolTables());
                Assert.assertEquals(message, isComposite, layout.isKeyStaged());
                Assert.assertEquals(message, !isComposite, layout.isSymbolKey());
                Assert.assertEquals(message, "[0]", layout.getSymbolKeyProbeColumns().toString());
                Assert.assertEquals(message, "[1]", layout.getSymbolKeyBuildColumns().toString());
            }
        }
    }

    private static void assertLayoutFails(
            HashJoinGroupByKeys keys,
            RecordMetadata probe,
            IntList probeColumns,
            RecordMetadata build,
            IntList buildColumns,
            String message
    ) {
        try {
            final HashJoinKeyLayout layout = layout(keys, probe, probeColumns, build, buildColumns);
            Assert.fail("expected: " + message + ", probe: " + probeColumns + ", build: " + buildColumns
                    + ", got the condition " + layout.getCondition());
        } catch (IllegalStateException e) {
            Assert.assertEquals(message, e.getMessage());
        }
    }

    private static TableColumnMetadata column(String name, int type) {
        return new TableColumnMetadata(name, type);
    }

    private static IntList ints(int... values) {
        final IntList list = new IntList(values.length);
        for (int value : values) {
            list.add(value);
        }
        return list;
    }

    private static HashJoinKeyLayout layout(
            HashJoinGroupByKeys keys,
            RecordMetadata probe,
            IntList probeColumns,
            RecordMetadata build,
            IntList buildColumns
    ) {
        return new HashJoinKeyLayout(configuration, new BytecodeAssembler(), keys, "ka", probe, probeColumns, "kb", build, buildColumns);
    }

    private static GenericRecordMetadata metadata(TableColumnMetadata... columns) {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        for (TableColumnMetadata column : columns) {
            metadata.add(column);
        }
        return metadata;
    }

    // Columns l LONG and sym SYMBOL, in this order or the other, the input of a SYMBOL key with or
    // without a static symbol table.
    private static GenericRecordMetadata symbolKeyMetadata(boolean isSymbolTableStatic, boolean isLongFirst) {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        final TableColumnMetadata sym = new TableColumnMetadata("sym", ColumnType.SYMBOL, IndexType.NONE, 0, isSymbolTableStatic, null);
        if (isLongFirst) {
            metadata.add(new TableColumnMetadata("l", ColumnType.LONG));
            metadata.add(sym);
        } else {
            metadata.add(sym);
            metadata.add(new TableColumnMetadata("l", ColumnType.LONG));
        }
        return metadata;
    }
}
