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

import io.questdb.PropertyKey;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapRecordCursor;
import io.questdb.cairo.map.ShardedMapCursor;
import io.questdb.cairo.sql.DelegatingRecord;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.VirtualFunctionRecord;
import io.questdb.cairo.sql.VirtualRecord;
import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.griffin.engine.RecordComparator;
import io.questdb.griffin.engine.functions.StrFunction;
import io.questdb.griffin.engine.functions.columns.Long256Column;
import io.questdb.griffin.engine.functions.columns.StrColumn;
import io.questdb.griffin.engine.functions.columns.VarcharColumn;
import io.questdb.griffin.engine.orderby.RecordComparatorCompiler;
import io.questdb.griffin.engine.table.ExtraNullColumnRecord;
import io.questdb.griffin.engine.table.SelectedRecord;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.IntList;
import io.questdb.std.Long256;
import io.questdb.std.Long256Impl;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class RecordComparatorFlyweightAliasingTest extends AbstractCairoTest {

    @Test
    public void testHasIndependentFlyweightsAndCopyHelpers() throws Exception {
        assertMemoryLeak(() -> {
            final Record defaultRecord = new Record() {
            };
            Assert.assertFalse(defaultRecord.hasIndependentFlyweights(0));

            execute("CREATE TABLE t (id INT, ts LONG, v VARCHAR, s STRING, l LONG256)");
            execute("INSERT INTO t VALUES (1, 10, 'abcdef_1', 's1', 0x01), (2, 20, 'abcdef_2', 's2', 0x02)");

            try (
                    RecordCursorFactory tableFactory = select("SELECT v, s, l FROM t");
                    RecordCursor tableCursor = tableFactory.getCursor(sqlExecutionContext);
                    RecordCursorFactory virtualFactory = select("SELECT v, concat('k', id::string) c, v AS v2, c AS c2 FROM t");
                    RecordCursor virtualCursor = virtualFactory.getCursor(sqlExecutionContext);
                    RecordCursorFactory lightWinFactory = select("SELECT v, dense_rank() OVER (ORDER BY v) r FROM t");
                    RecordCursor lightWinCursor = lightWinFactory.getCursor(sqlExecutionContext);
                    RecordCursorFactory virtualWinFactory = select("SELECT v, s, dense_rank() OVER (ORDER BY s) r FROM (SELECT v, concat('k', id::string) s FROM t)");
                    RecordCursor virtualWinCursor = virtualWinFactory.getCursor(sqlExecutionContext);
                    RecordCursorFactory groupByVarcharFactory = select("SELECT v, first(v) fv, count() c FROM t GROUP BY v");
                    RecordCursor groupByVarcharCursor = groupByVarcharFactory.getCursor(sqlExecutionContext);
                    RecordCursorFactory groupByVarSizeFactory = select("SELECT v, s, l, count() c FROM t GROUP BY v, s, l");
                    RecordCursor groupByVarSizeCursor = groupByVarSizeFactory.getCursor(sqlExecutionContext);
                    RecordCursorFactory groupByFixedFactory = select("SELECT id, l, count() c FROM t GROUP BY id, l");
                    RecordCursor groupByFixedCursor = groupByFixedFactory.getCursor(sqlExecutionContext);
                    RecordCursorFactory groupByIntFactory = select("SELECT id, count() c FROM t GROUP BY id");
                    RecordCursor groupByIntCursor = groupByIntFactory.getCursor(sqlExecutionContext);
                    RecordCursorFactory groupByLongFactory = select("SELECT ts, count() c FROM t GROUP BY ts");
                    RecordCursor groupByLongCursor = groupByLongFactory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertTrue(tableCursor.hasNext());
                final Record tableRecord = tableCursor.getRecord();
                Assert.assertTrue(tableRecord.hasIndependentFlyweights(0));
                Assert.assertTrue(tableRecord.hasIndependentFlyweights(1));
                Assert.assertTrue(tableRecord.hasIndependentFlyweights(2));

                Assert.assertTrue(virtualCursor.hasNext());
                final Record virtualRecord = virtualCursor.getRecord();
                Assert.assertTrue(virtualRecord.hasIndependentFlyweights(0));
                Assert.assertFalse(virtualRecord.hasIndependentFlyweights(1));
                Assert.assertTrue(virtualRecord.hasIndependentFlyweights(2));
                Assert.assertFalse(virtualRecord.hasIndependentFlyweights(3));

                Assert.assertTrue(lightWinCursor.hasNext());
                Assert.assertTrue(lightWinCursor.getRecord().hasIndependentFlyweights(0));
                Assert.assertTrue(lightWinCursor.getRecord().hasIndependentFlyweights(1));

                Assert.assertTrue(virtualWinCursor.hasNext());
                final Record virtualWinRecord = virtualWinCursor.getRecord();
                Assert.assertTrue(virtualWinRecord.hasIndependentFlyweights(0));
                Assert.assertFalse(virtualWinRecord.hasIndependentFlyweights(1));
                Assert.assertTrue(virtualWinRecord.hasIndependentFlyweights(2));

                Assert.assertTrue(groupByVarcharCursor.hasNext());
                final Record groupByVarcharRecord = groupByVarcharCursor.getRecord();
                Assert.assertTrue(groupByVarcharRecord.hasIndependentFlyweights(0));
                Assert.assertFalse(groupByVarcharRecord.hasIndependentFlyweights(1));

                Assert.assertTrue(groupByVarSizeCursor.hasNext());
                final Record groupByVarSizeRecord = groupByVarSizeCursor.getRecord();
                Assert.assertTrue(groupByVarSizeRecord.hasIndependentFlyweights(0));
                Assert.assertTrue(groupByVarSizeRecord.hasIndependentFlyweights(1));
                Assert.assertTrue(groupByVarSizeRecord.hasIndependentFlyweights(2));

                Assert.assertTrue(groupByFixedCursor.hasNext());
                Assert.assertTrue(groupByFixedCursor.getRecord().hasIndependentFlyweights(1));

                Assert.assertTrue(groupByIntCursor.hasNext());
                Assert.assertTrue(groupByIntCursor.getRecord().hasIndependentFlyweights(0));

                Assert.assertTrue(groupByLongCursor.hasNext());
                Assert.assertTrue(groupByLongCursor.getRecord().hasIndependentFlyweights(0));

                final IntList crossIndex = new IntList();
                crossIndex.add(1);
                crossIndex.add(0);
                final SelectedRecord selectedRecord = new SelectedRecord(crossIndex);
                selectedRecord.of(tableRecord);
                Assert.assertTrue(selectedRecord.hasIndependentFlyweights(0));
                Assert.assertTrue(selectedRecord.hasIndependentFlyweights(1));
                selectedRecord.of(virtualRecord);
                Assert.assertFalse(selectedRecord.hasIndependentFlyweights(0));
                Assert.assertTrue(selectedRecord.hasIndependentFlyweights(1));

                final ExtraNullColumnRecord extraNullRecord = new ExtraNullColumnRecord(2);
                extraNullRecord.of(tableRecord);
                Assert.assertTrue(extraNullRecord.hasIndependentFlyweights(0));
                Assert.assertTrue(extraNullRecord.hasIndependentFlyweights(2));
                extraNullRecord.of(virtualRecord);
                Assert.assertTrue(extraNullRecord.hasIndependentFlyweights(0));
                Assert.assertFalse(extraNullRecord.hasIndependentFlyweights(1));
                Assert.assertTrue(extraNullRecord.hasIndependentFlyweights(2));

                final DelegatingRecord delegatingRecord = new DelegatingRecord();
                delegatingRecord.of(tableRecord);
                Assert.assertTrue(delegatingRecord.hasIndependentFlyweights(0));
                delegatingRecord.of(virtualRecord);
                Assert.assertTrue(delegatingRecord.hasIndependentFlyweights(0));
                Assert.assertFalse(delegatingRecord.hasIndependentFlyweights(1));

                // Direct VirtualRecord and VirtualFunctionRecord edge cases (unpositioned base, self/out-of-range alias).
                final ObjList<Function> vrFunctions = new ObjList<>();
                vrFunctions.add(new VarcharColumn(0));
                vrFunctions.add(new StrColumn(1));
                vrFunctions.add(Long256Column.newInstance(2));
                vrFunctions.add(new StrFunction() {
                    @Override
                    public CharSequence getStrA(Record rec) {
                        return "computed";
                    }

                    @Override
                    public CharSequence getStrB(Record rec) {
                        return "computed";
                    }
                });
                final VirtualRecord unpositionedVr = new VirtualRecord(vrFunctions);
                Assert.assertFalse(unpositionedVr.hasIndependentFlyweights(0));
                Assert.assertFalse(unpositionedVr.hasIndependentFlyweights(3));
                unpositionedVr.of(tableRecord);
                Assert.assertTrue(unpositionedVr.hasIndependentFlyweights(0));
                Assert.assertTrue(unpositionedVr.hasIndependentFlyweights(1));
                Assert.assertTrue(unpositionedVr.hasIndependentFlyweights(2));
                Assert.assertFalse(unpositionedVr.hasIndependentFlyweights(3));
                unpositionedVr.of(defaultRecord);
                Assert.assertFalse(unpositionedVr.hasIndependentFlyweights(0));

                final ObjList<Function> vfrFunctions = new ObjList<>();
                vfrFunctions.add(new VarcharColumn(5)); // base col 0
                vfrFunctions.add(new VarcharColumn(0)); // virtual alias of col 0
                vfrFunctions.add(new VarcharColumn(2)); // self-reference guard
                vfrFunctions.add(new VarcharColumn(4)); // out-of-range virtual slot (functionCount=4 < 4 < reserved=5)
                final VirtualFunctionRecord vfr = new VirtualFunctionRecord(vfrFunctions, 5);
                Assert.assertFalse(vfr.hasIndependentFlyweights(0));
                Assert.assertFalse(vfr.hasIndependentFlyweights(1));
                Assert.assertFalse(vfr.hasIndependentFlyweights(2));
                Assert.assertFalse(vfr.hasIndependentFlyweights(3));
                vfr.of(tableRecord);
                Assert.assertTrue(vfr.hasIndependentFlyweights(0));
                Assert.assertTrue(vfr.hasIndependentFlyweights(1));
                Assert.assertFalse(vfr.hasIndependentFlyweights(2));
                Assert.assertFalse(vfr.hasIndependentFlyweights(3));
                vfr.of(defaultRecord);
                Assert.assertFalse(vfr.hasIndependentFlyweights(0));
                Assert.assertFalse(vfr.hasIndependentFlyweights(1));
            }

            // ShardedMapCursor and map record implementations directly.
            final ArrayColumnTypes keyTypes = new ArrayColumnTypes().add(ColumnType.VARCHAR);
            final ArrayColumnTypes valTypes = new ArrayColumnTypes().add(ColumnType.LONG);
            try (
                    Map shard0 = MapFactory.createUnorderedMap(configuration, keyTypes, valTypes);
                    Map shard1 = MapFactory.createUnorderedMap(configuration, keyTypes, valTypes);
                    ShardedMapCursor shardedCursor = new ShardedMapCursor()
            ) {
                MapKey k0 = shard0.withKey();
                k0.putVarchar(new Utf8String("a"));
                k0.createValue().putLong(0, 1);
                MapKey k1 = shard1.withKey();
                k1.putVarchar(new Utf8String("b"));
                k1.createValue().putLong(0, 2);

                final ObjList<Map> shards = new ObjList<>();
                shards.add(shard0);
                shards.add(shard1);
                shardedCursor.of(shards);
                Assert.assertTrue(shardedCursor.hasNext());
                Assert.assertTrue(shardedCursor.getRecord().hasIndependentFlyweights(1));
                shardedCursor.recordAt(shardedCursor.getRecordB(), shardedCursor.getRecord().getRowId());
                Assert.assertTrue(shardedCursor.getRecordB().hasIndependentFlyweights(1));
            }

            // OrderedMap (fixed-size and var-size) and Unordered4/8/Varchar maps directly.
            final ArrayColumnTypes intKey = new ArrayColumnTypes().add(ColumnType.INT);
            final ArrayColumnTypes longKey = new ArrayColumnTypes().add(ColumnType.LONG);
            final ArrayColumnTypes varKey = new ArrayColumnTypes().add(ColumnType.VARCHAR).add(ColumnType.STRING);
            try (
                    Map orderedFixed = MapFactory.createOrderedMap(configuration, intKey, valTypes);
                    Map orderedVar = MapFactory.createOrderedMap(configuration, varKey, valTypes);
                    Map unordered4 = MapFactory.createUnorderedMap(configuration, intKey, valTypes);
                    Map unordered8 = MapFactory.createUnorderedMap(configuration, longKey, valTypes)
            ) {
                MapKey k = orderedFixed.withKey();
                k.putInt(1);
                k.createValue().putLong(0, 1);
                MapRecordCursor c = orderedFixed.getCursor();
                Assert.assertTrue(c.hasNext());
                Assert.assertTrue(c.getRecord().hasIndependentFlyweights(1));
                Assert.assertTrue(c.getRecordB().hasIndependentFlyweights(1));

                k = orderedVar.withKey();
                k.putVarchar(new Utf8String("a"));
                k.putStr("b");
                k.createValue().putLong(0, 1);
                c = orderedVar.getCursor();
                Assert.assertTrue(c.hasNext());
                Assert.assertTrue(c.getRecord().hasIndependentFlyweights(1));
                Assert.assertTrue(c.getRecordB().hasIndependentFlyweights(2));

                k = unordered4.withKey();
                k.putInt(1);
                k.createValue().putLong(0, 1);
                c = unordered4.getCursor();
                Assert.assertTrue(c.hasNext());
                Assert.assertTrue(c.getRecord().hasIndependentFlyweights(1));
                Assert.assertTrue(c.getRecordB().hasIndependentFlyweights(1));

                k = unordered8.withKey();
                k.putLong(1);
                k.createValue().putLong(0, 1);
                c = unordered8.getCursor();
                Assert.assertTrue(c.hasNext());
                Assert.assertTrue(c.getRecord().hasIndependentFlyweights(1));
                Assert.assertTrue(c.getRecordB().hasIndependentFlyweights(1));
            }

            // Vectorized Rosti GROUP BY.
            execute("CREATE TABLE rv (id INT, x LONG)");
            execute("INSERT INTO rv VALUES (1, 10), (2, 20), (1, 30)");
            try (
                    RecordCursorFactory rostiFactory = select("SELECT id, sum(x) s FROM rv GROUP BY id");
                    RecordCursor rostiCursor = rostiFactory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertTrue(rostiCursor.hasNext());
                Assert.assertTrue(rostiCursor.getRecord().hasIndependentFlyweights(0));
            }

            node1.setProperty(PropertyKey.CAIRO_SQL_WINDOW_CACHED_LIGHT_ENABLED, false);
            try (
                    RecordCursorFactory fullWinFactory = select("SELECT s, dense_rank() OVER (ORDER BY s) r FROM (SELECT concat('k', id::string) s FROM t)");
                    RecordCursor fullWinCursor = fullWinFactory.getCursor(sqlExecutionContext)
            ) {
                Assert.assertTrue(fullWinCursor.hasNext());
                Assert.assertTrue(fullWinCursor.getRecord().hasIndependentFlyweights(0));
            }

            final StringSink strSrc = new StringSink();
            strSrc.put("alpha");
            final StringSink strDst = new StringSink();
            Assert.assertSame(strSrc, RecordComparatorCompiler.copyStr(strSrc, strDst, true));
            Assert.assertEquals(0, strDst.length());
            Assert.assertSame(strDst, RecordComparatorCompiler.copyStr(strSrc, strDst, false));
            TestUtils.assertEquals("alpha", strDst);
            Assert.assertNull(RecordComparatorCompiler.copyStr(null, strDst, false));
            Assert.assertNull(RecordComparatorCompiler.copyStr(null, strDst, true));

            final Utf8String varcharSrc = new Utf8String("beta_long_prefix");
            final Utf8StringSink varcharDst = new Utf8StringSink();
            Assert.assertSame(varcharSrc, RecordComparatorCompiler.copyVarchar(varcharSrc, varcharDst, true));
            Assert.assertEquals(0, varcharDst.size());
            Assert.assertSame(varcharDst, RecordComparatorCompiler.copyVarchar(varcharSrc, varcharDst, false));
            TestUtils.assertEquals("beta_long_prefix", varcharDst);
            Assert.assertNull(RecordComparatorCompiler.copyVarchar(null, varcharDst, false));
            Assert.assertNull(RecordComparatorCompiler.copyVarchar(null, varcharDst, true));

            final Long256Impl l256Src = new Long256Impl();
            l256Src.setAll(1, 2, 3, 4);
            final Long256Impl l256Dst = new Long256Impl();
            Assert.assertSame(l256Src, RecordComparatorCompiler.copyLong256(l256Src, l256Dst, true));
            Assert.assertEquals(0, l256Dst.getLong0());
            Assert.assertSame(l256Dst, RecordComparatorCompiler.copyLong256(l256Src, l256Dst, false));
            Assert.assertEquals(l256Src, l256Dst);
        });
    }

    @Test
    public void testPerColumnFlyweightCopyDecisionInComparator() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata meta = new GenericRecordMetadata();
            meta.add(new TableColumnMetadata("v_ind", ColumnType.VARCHAR));
            meta.add(new TableColumnMetadata("v_shared", ColumnType.VARCHAR));
            meta.add(new TableColumnMetadata("s_ind", ColumnType.STRING));
            meta.add(new TableColumnMetadata("s_shared", ColumnType.STRING));
            meta.add(new TableColumnMetadata("l_ind", ColumnType.LONG256));
            meta.add(new TableColumnMetadata("l_shared", ColumnType.LONG256));

            final IntList keyCols = new IntList();
            for (int i = 1; i <= 6; i++) {
                keyCols.add(i);
            }
            final RecordComparator comparator = new RecordComparatorCompiler(new BytecodeAssembler()).newInstance(meta, keyCols);

            final Utf8StringSink vIndLeft = new Utf8StringSink();
            vIndLeft.put("same_v");
            final Utf8StringSink vSharedBuf = new Utf8StringSink();
            vSharedBuf.put("alpha_v");

            final StringSink sIndLeft = new StringSink();
            sIndLeft.put("same_s");
            final StringSink sSharedBuf = new StringSink();
            sSharedBuf.put("alpha_s");

            final Long256Impl lIndLeft = new Long256Impl();
            lIndLeft.setAll(1, 0, 0, 0);
            final Long256Impl lSharedBuf = new Long256Impl();
            lSharedBuf.setAll(10, 0, 0, 0);

            final int[] checkedCols = new int[6];
            final Record left = new Record() {
                @Override
                public Long256 getLong256A(int col) {
                    return col == 4 ? lIndLeft : lSharedBuf;
                }

                @Override
                public CharSequence getStrA(int col) {
                    return col == 2 ? sIndLeft : sSharedBuf;
                }

                @Override
                public Utf8Sequence getVarcharA(int col) {
                    return col == 0 ? vIndLeft : vSharedBuf;
                }

                @Override
                public boolean hasIndependentFlyweights(int col) {
                    checkedCols[col]++;
                    return (col % 2) == 0;
                }
            };

            comparator.setLeft(left);
            for (int i = 0; i < 6; i++) {
                Assert.assertEquals("col " + i, 1, checkedCols[i]);
            }

            // Overwrite the shared buffers (simulating recordB overwriting function sinks) while
            // keeping the independent buffers untouched: copied shared keys must retain "alpha_*"
            // / 10, while independent keys were held by reference without copying.
            vSharedBuf.clear();
            vSharedBuf.put("omega_v");
            sSharedBuf.clear();
            sSharedBuf.put("omega_s");
            lSharedBuf.setAll(20, 0, 0, 0);

            final Utf8String vIndRight = new Utf8String("same_v");
            final String sIndRight = "same_s";
            final Long256Impl lIndRight = new Long256Impl();
            lIndRight.setAll(1, 0, 0, 0);

            final Record right = new Record() {
                @Override
                public Long256 getLong256B(int col) {
                    return col == 4 ? lIndRight : lSharedBuf;
                }

                @Override
                public CharSequence getStrB(int col) {
                    return col == 2 ? sIndRight : sSharedBuf;
                }

                @Override
                public Utf8Sequence getVarcharB(int col) {
                    return col == 0 ? vIndRight : vSharedBuf;
                }
            };

            // Independent v_ind matches ("same_v" == "same_v"), then copied v_shared compares
            // "alpha_v" < "omega_v" -> negative!
            Assert.assertTrue(comparator.compare(right) < 0);

            // When v_shared matches ("alpha_v"), s_ind matches ("same_s"), copied s_shared
            // compares "alpha_s" < "omega_s" -> negative!
            vSharedBuf.clear();
            vSharedBuf.put("alpha_v");
            Assert.assertTrue(comparator.compare(right) < 0);

            // When s_shared also matches ("alpha_s"), l_ind matches (1), copied l_shared
            // compares 10 < 20 -> negative!
            sSharedBuf.clear();
            sSharedBuf.put("alpha_s");
            Assert.assertTrue(comparator.compare(right) < 0);

            // When all keys match, compare returns 0.
            lSharedBuf.setAll(10, 0, 0, 0);
            Assert.assertEquals(0, comparator.compare(right));

            // Prove v_ind, s_ind, and l_ind were NOT copied: mutating them in place changes
            // the comparator's cached left keys.
            lIndLeft.setAll(9, 0, 0, 0);
            Assert.assertTrue(comparator.compare(right) > 0);
            lIndLeft.setAll(1, 0, 0, 0);

            sIndLeft.clear();
            sIndLeft.put("zzzz_s");
            Assert.assertTrue(comparator.compare(right) > 0);
            sIndLeft.clear();
            sIndLeft.put("same_s");

            vIndLeft.clear();
            vIndLeft.put("zzzz_v");
            Assert.assertTrue(comparator.compare(right) > 0);
        });
    }

    @Test
    public void testRankingOverProjectionAndGroupByVarcharKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, x LONG, v VARCHAR, s STRING)");
            execute("""
                    INSERT INTO t VALUES
                    (1, 10, 'beta_000000000001', 's1'),
                    (2, 20, 'alpha_00000000001', 's2'),
                    (3, 30, 'alpha_00000000001', 's3'),
                    (4, 40, NULL, 's4'),
                    (5, 50, 'gamma_00000000001', 's5')
                    """);

            // Subquery projection (VirtualFunctionRecord over PageFrameMemoryRecord).
            assertQuery("""
                    SELECT
                        v,
                        rank() OVER (ORDER BY v) r,
                        dense_rank() OVER (ORDER BY v) dr,
                        percent_rank() OVER (ORDER BY v) pr,
                        cume_dist() OVER (ORDER BY v) cd
                    FROM (SELECT v, x + 1 y FROM t)
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            v\tr\tdr\tpr\tcd
                            beta_000000000001\t4\t3\t0.75\t0.8
                            alpha_00000000001\t2\t2\t0.25\t0.6
                            alpha_00000000001\t2\t2\t0.25\t0.6
                            \t1\t1\t0.0\t0.2
                            gamma_00000000001\t5\t4\t1.0\t1.0
                            """);

            // Single-level query with computed expression next to ranking window.
            assertQuery("""
                    SELECT
                        v,
                        x * 2 n,
                        rank() OVER (ORDER BY v) r
                    FROM t
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            v\tn\tr
                            beta_000000000001\t20\t4
                            alpha_00000000001\t40\t2
                            alpha_00000000001\t60\t2
                            \t80\t1
                            gamma_00000000001\t100\t5
                            """);

            // GROUP BY key (UnorderedVarcharMapRecord) and GROUP BY aggregate (first(v) must still copy).
            assertQuery("""
                    SELECT v, c, r FROM (
                        SELECT
                            v,
                            c,
                            rank() OVER (ORDER BY v) r
                        FROM (SELECT v, count() c FROM t GROUP BY v)
                    ) ORDER BY r
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            v\tc\tr
                            \t1\t1
                            alpha_00000000001\t2\t2
                            beta_000000000001\t1\t3
                            gamma_00000000001\t1\t4
                            """);

            assertQuery("""
                    SELECT id, fv, r FROM (
                        SELECT
                            id,
                            fv,
                            rank() OVER (ORDER BY fv) r
                        FROM (SELECT id, first(v) fv FROM t GROUP BY id)
                    ) ORDER BY r, id
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tfv\tr
                            4\t\t1
                            2\talpha_00000000001\t2
                            3\talpha_00000000001\t2
                            1\tbeta_000000000001\t4
                            5\tgamma_00000000001\t5
                            """);

            // Mixed pass-through VARCHAR key + computed STRING key in the same ranking ORDER BY.
            assertQuery("""
                    SELECT
                        v,
                        c,
                        length(c) n,
                        dense_rank() OVER (ORDER BY v, n, c) dr
                    FROM (SELECT v, concat('k', id::string) c FROM t)
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            v\tc\tn\tdr
                            beta_000000000001\tk1\t2\t4
                            alpha_00000000001\tk2\t2\t2
                            alpha_00000000001\tk3\t2\t3
                            \tk4\t2\t1
                            gamma_00000000001\tk5\t2\t5
                            """);
        });
    }

    @Test
    public void testTreeSortOrderByCombinedFlyweightKeys() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
            execute("CREATE TABLE t AS (SELECT x FROM long_sequence(5))");

            assertQuery("""
                    SELECT
                        concat('k', (6 - x)::string) s,
                        concat('v', (6 - x)::varchar)::varchar v,
                        to_long256(6 - x, 0, 0, 0) l,
                        length(s) n
                    FROM t
                    ORDER BY n, s, v, l
                    LIMIT 5
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tv\tl\tn
                            k1\tv1\t0x01\t2
                            k2\tv2\t0x02\t2
                            k3\tv3\t0x03\t2
                            k4\tv4\t0x04\t2
                            k5\tv5\t0x05\t2
                            """);
        });
    }

    @Test
    public void testTreeSortOrderByDerivedKeyAndLong256Alias() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
            execute("CREATE TABLE t AS (SELECT x FROM long_sequence(5))");

            assertQuery("""
                    SELECT
                        to_long256(6 - x, 0, 0, 0) l,
                        length(l::string) n
                    FROM t
                    ORDER BY n, l
                    LIMIT 5
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            l\tn
                            0x01\t4
                            0x02\t4
                            0x03\t4
                            0x04\t4
                            0x05\t4
                            """);

            execute("CREATE TABLE ul (id INT, l LONG256)");
            execute("INSERT INTO ul VALUES (1, 0x05), (2, NULL), (3, 0x01), (4, 0x03)");
            assertQuery("SELECT l, length(l::string) n FROM ul ORDER BY n, l")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            l\tn
                            \t-1
                            0x01\t4
                            0x03\t4
                            0x05\t4
                            """);
        });
    }

    @Test
    public void testTreeSortOrderByDerivedKeyAndStringAlias() throws Exception {
        assertStringAliasOrdering();
    }

    @Test
    public void testTreeSortOrderByDerivedKeyAndStringAliasWithMemoization() throws Exception {
        allowFunctionMemoization();
        assertStringAliasOrdering();
    }

    @Test
    public void testTreeSortOrderByDerivedKeyAndSymbolAlias() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
            execute("CREATE TABLE t AS (SELECT x FROM long_sequence(5))");

            assertQuery("SELECT concat('k', x::string)::symbol s, length(s) n FROM t ORDER BY n, s LIMIT 5")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tn
                            k1\t2
                            k2\t2
                            k3\t2
                            k4\t2
                            k5\t2
                            """);

            assertQuery("""
                    SELECT
                        CASE WHEN x = 3 THEN NULL::symbol ELSE concat('k', x::string)::symbol END s,
                        coalesce(length(s), -1) n
                    FROM t
                    ORDER BY n, s
                    LIMIT 5
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tn
                            \t-1
                            k1\t2
                            k2\t2
                            k4\t2
                            k5\t2
                            """);
        });
    }

    @Test
    public void testTreeSortOrderByDerivedKeyAndVarcharAlias() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
            execute("CREATE TABLE t AS (SELECT x FROM long_sequence(5))");

            assertQuery("SELECT concat('k', x::varchar)::varchar s, length(s) n FROM t ORDER BY n, s LIMIT 5")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tn
                            k1\t2
                            k2\t2
                            k3\t2
                            k4\t2
                            k5\t2
                            """);

            assertQuery("SELECT concat('k', x::varchar)::varchar s, strpos(s, 'k'::varchar) p FROM t ORDER BY p, s DESC LIMIT 5")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tp
                            k5\t1
                            k4\t1
                            k3\t1
                            k2\t1
                            k1\t1
                            """);

            execute("CREATE TABLE uv (v VARCHAR)");
            execute("INSERT INTO uv VALUES (''::varchar), (NULL), ('😀b'::varchar), ('😀a'::varchar), ('zzzzzzzzzzzzzzzzzzzz1'::varchar), ('aaaaaaaaaaaaaaaaaaaa2'::varchar)");
            assertQuery("""
                    SELECT
                        CASE WHEN v IS NULL THEN NULL ELSE concat('', v)::varchar END s,
                        coalesce(length(s), -1) n
                    FROM uv
                    ORDER BY n, s
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tn
                            \t-1
                            \t0
                            😀a\t2
                            😀b\t2
                            aaaaaaaaaaaaaaaaaaaa2\t21
                            zzzzzzzzzzzzzzzzzzzz1\t21
                            """);
        });
    }

    @Test
    public void testWindowRankOrderByDerivedKeyAndStringAliasDefaultConfig() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t AS (SELECT x FROM long_sequence(5))");

            assertQuery("""
                    SELECT
                        s,
                        n,
                        rank() OVER (ORDER BY n, s) r,
                        dense_rank() OVER (ORDER BY n, s) dr,
                        percent_rank() OVER (ORDER BY n, s) pr,
                        cume_dist() OVER (ORDER BY n, s) cd
                    FROM (SELECT concat('k', x::string) s, length(s) n FROM t)
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("CachedWindowLight")
                    .returns("""
                            s\tn\tr\tdr\tpr\tcd
                            k1\t2\t1\t1\t0.0\t0.2
                            k2\t2\t2\t2\t0.25\t0.4
                            k3\t2\t3\t3\t0.5\t0.6
                            k4\t2\t4\t4\t0.75\t0.8
                            k5\t2\t5\t5\t1.0\t1.0
                            """);

            assertQuery("""
                    SELECT
                        c,
                        rank() OVER (ORDER BY c) r
                    FROM (SELECT CASE WHEN length(s) > 0 THEN s END c FROM (SELECT concat('k', (6 - x)::string) s FROM t))
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("CachedWindowLight")
                    .returns("""
                            c\tr
                            k5\t5
                            k4\t4
                            k3\t3
                            k2\t2
                            k1\t1
                            """);
        });
    }

    @Test
    public void testWindowRankOverIndependentFlyweightRecords() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (id INT, sym SYMBOL, v VARCHAR, s STRING, l LONG256, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t VALUES
                    (1, 'b', 'prefix_same_2', 'prefix_same_2', 0x02, '2026-12-01T00:00:01.000000Z'),
                    (2, 'a', 'prefix_same_1', 'prefix_same_1', 0x01, '2026-12-01T00:00:02.000000Z'),
                    (3, 'a', 'prefix_same_1', 'prefix_same_1', 0x01, '2026-12-01T00:00:03.000000Z'),
                    (4, NULL, NULL, NULL, NULL, '2026-12-02T00:00:01.000000Z'),
                    (5, 'c', '😀_beta', '😀_beta', 0x03, '2026-12-02T00:00:02.000000Z')
                    """);

            final String expected = """
                    v\tr\tdr
                    \t1\t1
                    prefix_same_1\t2\t2
                    prefix_same_1\t2\t2
                    prefix_same_2\t4\t3
                    😀_beta\t5\t4
                    """;

            assertQuery("SELECT id, rank() OVER (ORDER BY id) r FROM t ORDER BY id")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tr
                            1\t1
                            2\t2
                            3\t3
                            4\t4
                            5\t5
                            """);

            assertQuery("SELECT sym, rank() OVER (ORDER BY sym) r FROM t ORDER BY r, id")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            sym\tr
                            \t1
                            a\t2
                            a\t2
                            b\t4
                            c\t5
                            """);

            assertQuery("SELECT v, rank() OVER (ORDER BY v) r, dense_rank() OVER (ORDER BY v) dr FROM t ORDER BY r, id")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);

            assertQuery("SELECT s, rank() OVER (ORDER BY s) r, dense_rank() OVER (ORDER BY s) dr FROM t ORDER BY r, id")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected.replace("v\t", "s\t"));

            assertQuery("SELECT l, rank() OVER (ORDER BY l) r, dense_rank() OVER (ORDER BY l) dr FROM t ORDER BY r, id")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            l\tr\tdr
                            \t1\t1
                            0x01\t2\t2
                            0x01\t2\t2
                            0x02\t4\t3
                            0x03\t5\t4
                            """);

            assertQuery("SELECT v, dense_rank() OVER (ORDER BY v) dr FROM t WHERE id > 0 ORDER BY dr, id")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            v\tdr
                            \t1
                            prefix_same_1\t2
                            prefix_same_1\t2
                            prefix_same_2\t3
                            😀_beta\t4
                            """);

            assertQuery("""
                    SELECT v, r1, dense_rank() OVER (ORDER BY v) r2
                    FROM (SELECT v, rank() OVER (ORDER BY s) r1 FROM t)
                    ORDER BY r2, r1
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            v\tr1\tr2
                            \t1\t1
                            prefix_same_1\t2\t2
                            prefix_same_1\t2\t2
                            prefix_same_2\t4\t3
                            😀_beta\t5\t4
                            """);

            execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= '2026-12-01T00:00:00.000000Z' AND ts < '2026-12-02T00:00:00.000000Z'");
            assertQuery("SELECT v, rank() OVER (ORDER BY v) r, dense_rank() OVER (ORDER BY v) dr FROM t ORDER BY r, id")
                    .noLeakCheck()
                    .expectSize()
                    .returns(expected);
        });
    }

    @Test
    public void testWindowRankOrderByDerivedKeyAndStringAlias() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
            execute("CREATE TABLE t AS (SELECT x FROM long_sequence(5))");

            assertQuery("""
                    SELECT
                        s,
                        n,
                        rank() OVER (ORDER BY n, s) r,
                        dense_rank() OVER (ORDER BY n, s) dr
                    FROM (SELECT concat('k', x::string) s, length(s) n FROM t)
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tn\tr\tdr
                            k1\t2\t1\t1
                            k2\t2\t2\t2
                            k3\t2\t3\t3
                            k4\t2\t4\t4
                            k5\t2\t5\t5
                            """);
        });
    }

    private void assertStringAliasOrdering() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_SQL_ORDER_BY_SORT_ENABLED, false);
            execute("CREATE TABLE t AS (SELECT x FROM long_sequence(5))");

            final String expectedAsc = """
                    s\tn
                    k1\t2
                    k2\t2
                    k3\t2
                    k4\t2
                    k5\t2
                    """;
            final String expectedDesc = """
                    s\tn
                    k5\t2
                    k4\t2
                    k3\t2
                    k2\t2
                    k1\t2
                    """;

            assertQuery("SELECT concat('k', x::string) s, length(s) n FROM t ORDER BY n, s LIMIT 5")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Sort light lo: 5")
                    .returns(expectedAsc);

            assertQuery("SELECT concat('k', x::string) s, length(s) n FROM t ORDER BY n, s DESC LIMIT 5")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Sort light lo: 5")
                    .returns(expectedDesc);

            assertQuery("SELECT concat('k', x::string) s, length(s) n FROM t ORDER BY n, s LIMIT -3")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Sort light lo: -3")
                    .returns("""
                            s\tn
                            k3\t2
                            k4\t2
                            k5\t2
                            """);

            assertQuery("SELECT concat('k', x::string) s, length(s) n FROM t ORDER BY n, s")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Sort light")
                    .returns(expectedAsc);

            assertQuery("SELECT concat('k', x::string) s, strpos(s, 'k') p FROM t ORDER BY p, s LIMIT 5")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tp
                            k1\t1
                            k2\t1
                            k3\t1
                            k4\t1
                            k5\t1
                            """);

            assertQuery("""
                    SELECT concat('k', x::string) s, length(s) n
                    FROM (SELECT x FROM t WHERE x > 0 UNION ALL SELECT x FROM t WHERE x < 0)
                    ORDER BY n, s
                    """)
                    .noLeakCheck()
                    .withPlanContaining("Sort\n  keys: [n, s]")
                    .returns(expectedAsc);

            assertQuery("""
                    SELECT
                        concat('p', (6 - x)::string) s1,
                        concat('k', x::string) s2,
                        length(s2) n
                    FROM t
                    ORDER BY n, s1, s2
                    LIMIT 5
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s1\ts2\tn
                            p1\tk5\t2
                            p2\tk4\t2
                            p3\tk3\t2
                            p4\tk2\t2
                            p5\tk1\t2
                            """);

            execute("CREATE TABLE u (id INT, v STRING)");
            execute("""
                    INSERT INTO u VALUES
                    (1, ''),
                    (2, NULL),
                    (3, 'bbbbbbbbbbbbbbbbbbbb1'),
                    (4, 'aaaaaaaaaaaaaaaaaaaa2'),
                    (5, '😀b'),
                    (6, '😀a')
                    """);
            assertQuery("""
                    SELECT
                        CASE WHEN v IS NULL THEN NULL ELSE concat('', v) END s,
                        coalesce(length(s), -1) n
                    FROM u
                    ORDER BY n, s
                    """)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\tn
                            \t-1
                            \t0
                            😀a\t3
                            😀b\t3
                            aaaaaaaaaaaaaaaaaaaa2\t21
                            bbbbbbbbbbbbbbbbbbbb1\t21
                            """);
        });
    }
}
