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

package io.questdb.test.griffin.engine.join;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.arr.DirectArray;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.engine.functions.cast.CastToSymbolDictionary;
import io.questdb.griffin.engine.functions.cast.CastToSymbolTable;
import io.questdb.griffin.engine.join.CoalescedTagFullOuterJoinRecord;
import io.questdb.griffin.engine.join.CoalescedTagOuterJoinRecord;
import io.questdb.griffin.engine.join.CoalescedTagSpec;
import io.questdb.griffin.model.ExpressionNode;
import io.questdb.griffin.model.QueryModel;
import io.questdb.griffin.model.QueryModelWrapper;
import io.questdb.std.BinarySequence;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Interval;
import io.questdb.std.Long256;
import io.questdb.std.Long256Impl;
import io.questdb.std.ObjList;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

public class CoalescedTagRecordTest extends AbstractCairoTest {

    @Test
    public void testCoalescedTagFullAndOuterJoinAllRecordGetters() throws Exception {
        assertMemoryLeak(() -> {
            try (DirectArray masterArr = new DirectArray(); DirectArray slaveArr = new DirectArray()) {
                masterArr.setType(ColumnType.encodeArrayType(ColumnType.DOUBLE, 1));
                masterArr.setDimLen(0, 2);
                masterArr.applyShape();
                masterArr.putDouble(0, 1.5);
                masterArr.putDouble(1, 2.5);

                slaveArr.setType(ColumnType.encodeArrayType(ColumnType.DOUBLE, 1));
                slaveArr.setDimLen(0, 3);
                slaveArr.applyShape();
                slaveArr.putDouble(0, 9.5);
                slaveArr.putDouble(1, 8.5);
                slaveArr.putDouble(2, 7.5);

                final FixtureRecord masterRec = new FixtureRecord(10, masterArr, "m_str", "m_sym", "m_vc");
                final FixtureRecord slaveRec = new FixtureRecord(20, slaveArr, "s_str", "s_sym", "s_vc");
                final FixtureRecord nullRec = new FixtureRecord(0, masterArr, null, null, null);

                // Inner FULL JOIN record: split=2, tagBase=4, 1 tag mapping master col 0 / slave col 0
                final CoalescedTagSpec innerSpec = new CoalescedTagSpec(4, new int[]{0}, new int[]{0}, null, null);
                final CoalescedTagFullOuterJoinRecord innerFull = new CoalescedTagFullOuterJoinRecord(
                        2, nullRec, nullRec, innerSpec, null
                );
                innerFull.of(masterRec, slaveRec);

                // Verify direct getters on innerFull: non-tag master (col 0), non-tag slave (col 2),
                // tag with hasMaster=true, and tag with hasMaster=false.
                innerFull.of(masterRec, slaveRec);
                assertAllGetters(innerFull, 0, masterRec);
                assertAllGetters(innerFull, 2, slaveRec);
                assertAllGetters(innerFull, 4, masterRec);

                innerFull.of(nullRec, slaveRec);
                assertAllGetters(innerFull, 4, slaveRec);

                // Verify CoalescedTagOuterJoinRecord directly: non-tag master, non-tag slave, tag.
                final CoalescedTagOuterJoinRecord innerOuter = new CoalescedTagOuterJoinRecord(
                        2, nullRec, innerSpec, null
                );
                innerOuter.of(masterRec, slaveRec);
                assertAllGetters(innerOuter, 0, masterRec);
                assertAllGetters(innerOuter, 2, slaveRec);
                assertAllGetters(innerOuter, 4, masterRec);

                // Chained FULL JOIN over innerFull (master) and innerFull2 (slave):
                // tag 0 -> chained tag col (master col 4 >= innerFull.tagBase, slave col 4 >= innerFull2.tagBase)
                // tag 1 -> non-tag col on CoalescedTagRecord (master col 0 < innerFull.tagBase, slave col 0 < innerFull2.tagBase)
                final CoalescedTagFullOuterJoinRecord innerFull2 = new CoalescedTagFullOuterJoinRecord(
                        2, nullRec, nullRec, innerSpec, null
                );
                innerFull2.of(slaveRec, masterRec);

                final CoalescedTagSpec chainedSpec = new CoalescedTagSpec(
                        10,
                        new int[]{4, 0},
                        new int[]{4, 0},
                        null,
                        null
                );
                final CoalescedTagFullOuterJoinRecord chainedFull = new CoalescedTagFullOuterJoinRecord(
                        5, nullRec, nullRec, chainedSpec, null
                );

                // Master side chained tag (innerFull hasMaster=true -> masterRec; hasMaster=false -> slaveRec)
                chainedFull.of(innerFull, innerFull2);
                innerFull.of(masterRec, slaveRec);
                assertAllGetters(chainedFull, 10, masterRec);
                assertAllGetters(chainedFull, 11, masterRec);
                innerFull.of(nullRec, slaveRec);
                assertAllGetters(chainedFull, 10, slaveRec);

                // Slave side chained tag (innerFull2 hasMaster=true -> slaveRec; hasMaster=false -> masterRec)
                chainedFull.of(nullRec, innerFull2);
                innerFull2.of(slaveRec, masterRec);
                assertAllGetters(chainedFull, 10, slaveRec);
                assertAllGetters(chainedFull, 11, slaveRec);
                innerFull2.of(nullRec, masterRec);
                assertAllGetters(chainedFull, 10, masterRec);

                // Chained OuterJoin over innerFull (master): both tag>=tagBase and tag<tagBase
                final CoalescedTagOuterJoinRecord chainedOuter = new CoalescedTagOuterJoinRecord(
                        5, nullRec, chainedSpec, null
                );
                chainedOuter.of(innerFull, slaveRec);
                innerFull.of(masterRec, slaveRec);
                assertAllGetters(chainedOuter, 10, masterRec);
                assertAllGetters(chainedOuter, 11, masterRec);
                innerFull.of(nullRec, slaveRec);
                assertAllGetters(chainedOuter, 10, slaveRec);

                // Chained OuterJoin over innerOuter (tests CoalescedTagOuterJoinRecord.useMasterForTag/nextTagCol/nextTagRecord)
                chainedOuter.of(innerOuter, slaveRec);
                assertAllGetters(chainedOuter, 10, masterRec);
                assertAllGetters(chainedOuter, 11, masterRec);
                Assert.assertTrue(innerOuter.useMasterForTag());
                Assert.assertEquals(0, innerOuter.nextTagCol(0, true));
                Assert.assertEquals(0, innerOuter.nextTagCol(0, false));
                Assert.assertSame(masterRec, innerOuter.nextTagRecord(true));
                Assert.assertSame(masterRec, innerOuter.nextTagRecord(false));
            }
        });
    }

    @Test
    public void testCoalescedTagSymbolAndStringDynamicDictChaining() throws Exception {
        assertMemoryLeak(() -> {
            final CastToSymbolDictionary innerDict = new CastToSymbolDictionary(false);
            final CastToSymbolDictionary outerFullDict = new CastToSymbolDictionary(false);
            final CastToSymbolDictionary outerLeftDict = new CastToSymbolDictionary(false);
            final CastToSymbolTable innerTable = new CastToSymbolTable(innerDict);
            final CastToSymbolTable outerFullTable = new CastToSymbolTable(outerFullDict);
            final CastToSymbolTable outerLeftTable = new CastToSymbolTable(outerLeftDict);
            try (DirectArray arr = new DirectArray()) {
                arr.setType(ColumnType.encodeArrayType(ColumnType.DOUBLE, 1));
                arr.setDimLen(0, 1);
                arr.applyShape();
                innerDict.init(sqlExecutionContext);
                outerFullDict.init(sqlExecutionContext);
                outerLeftDict.init(sqlExecutionContext);

                final FixtureRecord masterRec = new FixtureRecord(1, arr, "m_str", "m_sym", "m_vc");
                final FixtureRecord slaveRec = new FixtureRecord(2, arr, "s_str", "s_sym", "s_vc");
                final FixtureRecord nullRec = new FixtureRecord(0, arr, null, null, null);
                final FixtureRecord emptyMaster = new FixtureRecord(99, arr, null, null, null);

                // 3 tags on inner FULL JOIN:
                // tag 0: SIDE_MASTER_STRING (dynamic dict)
                // tag 1: SIDE_SLAVE_STRING (dynamic dict)
                // tag 2: non-dynamic SYMBOL (dict slot == null)
                final CoalescedTagSpec innerSpec = new CoalescedTagSpec(
                        4,
                        new int[]{0, 0, 0},
                        new int[]{0, 0, 0},
                        new boolean[]{true, true, false},
                        new byte[]{CoalescedTagSpec.SIDE_MASTER_STRING, CoalescedTagSpec.SIDE_SLAVE_STRING, 0}
                );
                Assert.assertEquals(3, innerSpec.getTagCount());
                Assert.assertTrue(innerSpec.hasDynamicSymbolTags());
                Assert.assertTrue(innerSpec.hasMasterStringTags());
                Assert.assertTrue(innerSpec.isDynamicSymbolTag(0));
                Assert.assertFalse(innerSpec.isDynamicSymbolTag(2));
                Assert.assertTrue(innerSpec.isSideString(0, true));
                Assert.assertFalse(innerSpec.isSideString(0, false));
                Assert.assertFalse(innerSpec.isSideString(1, true));
                Assert.assertTrue(innerSpec.isSideString(1, false));
                Assert.assertFalse(innerSpec.isSideString(2, true));

                final ObjList<CastToSymbolDictionary> innerDicts = new ObjList<>();
                innerDicts.add(innerDict);
                innerDicts.add(innerDict);
                innerDicts.add(null);

                final CoalescedTagFullOuterJoinRecord innerFull = new CoalescedTagFullOuterJoinRecord(
                        2, nullRec, nullRec, innerSpec, innerDicts
                );
                innerFull.of(masterRec, slaveRec);

                Assert.assertTrue(innerFull.hasDynamicSymbolTag(0));
                Assert.assertFalse(innerFull.hasDynamicSymbolTag(2));
                Assert.assertTrue(innerFull.isTagString(0, true));
                Assert.assertFalse(innerFull.isTagString(0, false));

                // tag 0 (SIDE_MASTER_STRING): reads strA/strB when hasMaster=true, symA/symB when hasMaster=false
                Assert.assertEquals("m_str", innerFull.getSymA(4));
                Assert.assertEquals("m_str", innerFull.getSymB(4));
                final int mStrKey = innerFull.getInt(4);
                Assert.assertEquals("m_str", innerTable.valueOf(mStrKey).toString());

                innerFull.of(nullRec, slaveRec);
                Assert.assertEquals("s_sym", innerFull.getSymA(4));
                Assert.assertEquals("s_sym", innerFull.getSymB(4));
                final int sSymKey = innerFull.getInt(4);
                Assert.assertEquals("s_sym", innerTable.valueOf(sSymKey).toString());

                // tag 1 (SIDE_SLAVE_STRING): reads strA/strB when hasMaster=false
                Assert.assertEquals("s_str", innerFull.getSymA(5));
                Assert.assertEquals("s_str", innerFull.getSymB(5));
                innerFull.of(masterRec, slaveRec);
                Assert.assertEquals("m_sym", innerFull.getSymA(5));
                Assert.assertEquals("m_sym", innerFull.getSymB(5));

                // NULL symbol -> VALUE_IS_NULL on dynamic dict (hasMaster=true with null string on master)
                innerFull.of(emptyMaster, slaveRec);
                Assert.assertNull(innerFull.getSymA(4));
                Assert.assertEquals(SymbolTable.VALUE_IS_NULL, innerFull.getInt(4));
                innerFull.of(masterRec, slaveRec);

                // Outer FULL JOIN chaining over innerFull with mixed dynamic/non-dynamic dict slots:
                // tag 0: outer dynamic dict over innerFull tag 0
                // tag 1: NO outer dynamic dict (null slot) over innerFull tag 0 (hasDynamicSymbolTag=true, isTagString=true)
                // tag 2: NO outer dynamic dict (null slot) over innerFull tag 2 (hasDynamicSymbolTag=false)
                // tag 3: SIDE_MASTER_STRING on outer FULL JOIN
                final CoalescedTagSpec outerSpec = new CoalescedTagSpec(
                        10,
                        new int[]{4, 4, 6, 0},
                        new int[]{0, 0, 0, 0},
                        new boolean[]{true, false, false, true},
                        new byte[]{0, 0, 0, CoalescedTagSpec.SIDE_MASTER_STRING}
                );
                final ObjList<CastToSymbolDictionary> outerFullDicts = new ObjList<>();
                outerFullDicts.add(outerFullDict);
                outerFullDicts.add(null);
                outerFullDicts.add(null);
                outerFullDicts.add(outerFullDict);

                final CoalescedTagFullOuterJoinRecord outerFull = new CoalescedTagFullOuterJoinRecord(
                        7, nullRec, nullRec, outerSpec, outerFullDicts
                );
                outerFull.of(innerFull, slaveRec);
                innerFull.of(masterRec, slaveRec);

                // tag 0: interns via outerFullDict
                Assert.assertEquals("m_str", outerFull.getSymA(10));
                Assert.assertEquals("m_str", outerFull.getSymB(10));
                Assert.assertEquals("m_str", outerFullTable.valueOf(outerFull.getInt(10)).toString());

                // tag 1: delegates to innerFull.getInt(4) because innerFull.hasDynamicSymbolTag(0) == true
                Assert.assertEquals("m_str", outerFull.getSymA(11));
                Assert.assertEquals("m_str", outerFull.getSymB(11));
                Assert.assertEquals(mStrKey, outerFull.getInt(11));

                // tag 2: walks past innerFull (hasDynamicSymbolTag(2) == false) to masterRec.getInt(0)
                Assert.assertEquals(masterRec.getInt(0), outerFull.getInt(12));
                Assert.assertEquals("m_sym", outerFull.getSymA(12));
                Assert.assertEquals("m_sym", outerFull.getSymB(12));

                // tag 3: SIDE_MASTER_STRING directly on outerFull (master col 0 < innerFull.tagBase)
                Assert.assertEquals("m_str", outerFull.getSymA(13));
                Assert.assertEquals("m_str", outerFull.getSymB(13));
                outerFull.of(nullRec, slaveRec);
                Assert.assertEquals("s_sym", outerFull.getSymA(13));
                Assert.assertEquals("s_sym", outerFull.getSymB(13));

                // CoalescedTagOuterJoinRecord with dynamic dict + chaining over innerFull
                final ObjList<CastToSymbolDictionary> outerLeftDicts = new ObjList<>();
                outerLeftDicts.add(outerLeftDict);
                outerLeftDicts.add(null);
                outerLeftDicts.add(null);
                outerLeftDicts.add(outerLeftDict);

                final CoalescedTagOuterJoinRecord outerLeft = new CoalescedTagOuterJoinRecord(
                        7, nullRec, outerSpec, outerLeftDicts
                );
                outerLeft.of(innerFull, slaveRec);
                innerFull.of(masterRec, slaveRec);

                Assert.assertTrue(outerLeft.hasDynamicSymbolTag(0));
                Assert.assertFalse(outerLeft.hasDynamicSymbolTag(1));
                Assert.assertTrue(outerLeft.isTagString(3, true));
                Assert.assertFalse(outerLeft.isTagString(0, true));

                Assert.assertEquals("m_str", outerLeft.getSymA(10));
                Assert.assertEquals("m_str", outerLeft.getSymB(10));
                Assert.assertEquals("m_str", outerLeftTable.valueOf(outerLeft.getInt(10)).toString());

                // tag 1: delegates to innerFull.getInt(4) via hasDynamicSymbolTag(0)
                Assert.assertEquals("m_str", outerLeft.getSymA(11));
                Assert.assertEquals("m_str", outerLeft.getSymB(11));
                Assert.assertEquals(mStrKey, outerLeft.getInt(11));

                // tag 2: walks past innerFull (hasDynamicSymbolTag(2) == false) to masterRec.getInt(0)
                Assert.assertEquals(masterRec.getInt(0), outerLeft.getInt(12));
                Assert.assertEquals("m_sym", outerLeft.getSymA(12));
                Assert.assertEquals("m_sym", outerLeft.getSymB(12));

                // tag 3: SIDE_MASTER_STRING on outerLeft
                Assert.assertEquals("m_str", outerLeft.getSymA(13));
                Assert.assertEquals("m_str", outerLeft.getSymB(13));

                // NULL symbol -> VALUE_IS_NULL on outerLeft dynamic dict
                outerLeft.of(emptyMaster, slaveRec);
                Assert.assertNull(outerLeft.getSymA(13));
                Assert.assertEquals(SymbolTable.VALUE_IS_NULL, outerLeft.getInt(13));
            } finally {
                innerDict.clear();
                outerFullDict.clear();
                outerLeftDict.clear();
            }
        });
    }

    @Test
    public void testQueryModelAndWrapperCoalescedTagLifecycle() {
        final QueryModel parent = QueryModel.FACTORY.newInstance();
        final QueryModel child1 = QueryModel.FACTORY.newInstance();
        final QueryModel child2 = QueryModel.FACTORY.newInstance();

        final ExpressionNode masterExpr = ExpressionNode.FACTORY.newInstance().of(ExpressionNode.LITERAL, "a.k", 0, 0);
        final ExpressionNode slaveExpr = ExpressionNode.FACTORY.newInstance().of(ExpressionNode.LITERAL, "b.k", 0, 0);
        final ExpressionNode slaveExpr2 = ExpressionNode.FACTORY.newInstance().of(ExpressionNode.LITERAL, "b.k2", 0, 0);

        Assert.assertFalse(child1.hasFullJoinCoalescedTags());
        Assert.assertEquals(-1, child1.getFullJoinCoalescedTagIndex("__qdb_full_tag__0"));

        child1.addFullJoinCoalescedTag("__qdb_full_tag__0", masterExpr, slaveExpr);
        Assert.assertTrue(child1.hasFullJoinCoalescedTags());
        Assert.assertEquals(1, child1.getFullJoinCoalescedTagCount());
        Assert.assertEquals(0, child1.getFullJoinCoalescedTagIndex("__qdb_full_tag__0"));
        Assert.assertTrue(child1.isFullJoinCoalescedTag("__qdb_full_tag__0"));
        Assert.assertEquals(-1, child1.getFullJoinCoalescedTagIndex(null));
        Assert.assertEquals(-1, child1.getFullJoinCoalescedTagIndex("a"));
        Assert.assertEquals(-1, child1.getFullJoinCoalescedTagIndex("ab"));
        Assert.assertEquals(-1, child1.getFullJoinCoalescedTagIndex("_a"));
        Assert.assertEquals(-1, child1.getFullJoinCoalescedTagIndex("__other"));
        Assert.assertEquals("__qdb_full_tag__0", child1.getFullJoinTagName(0));
        Assert.assertSame(masterExpr, child1.getFullJoinTagMasterExpr(0));
        Assert.assertSame(slaveExpr, child1.getFullJoinTagSlaveExpr(0));

        child1.setFullJoinTagSlaveExpr(0, slaveExpr2);
        Assert.assertSame(slaveExpr2, child1.getFullJoinTagSlaveExpr(0));

        // QueryModelWrapper delegates all read methods and throws UnsupportedOperationException on mutators
        final QueryModelWrapper wrapper = QueryModelWrapper.FACTORY.newInstance();
        wrapper.of(child1, 1);
        Assert.assertTrue(wrapper.hasFullJoinCoalescedTags());
        Assert.assertEquals(1, wrapper.getFullJoinCoalescedTagCount());
        Assert.assertEquals(0, wrapper.getFullJoinCoalescedTagIndex("__qdb_full_tag__0"));
        Assert.assertTrue(wrapper.isFullJoinCoalescedTag("__qdb_full_tag__0"));
        Assert.assertEquals("__qdb_full_tag__0", wrapper.getFullJoinTagName(0));
        Assert.assertSame(masterExpr, wrapper.getFullJoinTagMasterExpr(0));
        Assert.assertSame(slaveExpr2, wrapper.getFullJoinTagSlaveExpr(0));

        Assert.assertThrows(UnsupportedOperationException.class, () -> wrapper.addFullJoinCoalescedTag("t", masterExpr, slaveExpr));
        Assert.assertThrows(UnsupportedOperationException.class, wrapper::clearFullJoinCoalescedTags);
        Assert.assertThrows(UnsupportedOperationException.class, () -> wrapper.moveFullJoinCoalescedTagsFrom(child2));
        Assert.assertThrows(UnsupportedOperationException.class, () -> wrapper.setFullJoinTagSlaveExpr(0, slaveExpr));

        // moveFullJoinCoalescedTagsFrom edge cases: null, self, empty source, non-optimisable wrapper
        child2.moveFullJoinCoalescedTagsFrom(null);
        child1.moveFullJoinCoalescedTagsFrom(child1);
        child1.moveFullJoinCoalescedTagsFrom(child2);
        Assert.assertEquals(1, child1.getFullJoinCoalescedTagCount());

        // Moving from non-optimisable wrapper copies tags without clearing wrapper
        child2.moveFullJoinCoalescedTagsFrom(wrapper);
        Assert.assertEquals(1, child2.getFullJoinCoalescedTagCount());
        Assert.assertEquals(1, child1.getFullJoinCoalescedTagCount());

        // replaceJoinModel at pos > 0 transfers coalesced tags from prev to replacement
        parent.addJoinModel(child1);
        final QueryModel child3 = QueryModel.FACTORY.newInstance();
        parent.replaceJoinModel(1, child3);
        Assert.assertTrue(child3.hasFullJoinCoalescedTags());
        Assert.assertFalse(child1.hasFullJoinCoalescedTags());
        Assert.assertEquals(1, child3.getFullJoinCoalescedTagCount());
        // Replacing with self or tagless prev is a no-op
        parent.replaceJoinModel(1, child3);
        Assert.assertEquals(1, child3.getFullJoinCoalescedTagCount());

        child3.clear();
        Assert.assertFalse(child3.hasFullJoinCoalescedTags());
    }

    private static void assertAllGetters(Record rec, int col, FixtureRecord expected) {
        final int arrType = ColumnType.encodeArrayType(ColumnType.DOUBLE, 1);
        Assert.assertSame(expected.arr, rec.getArray(col, arrType));
        Assert.assertEquals(expected.arr.getDimLen(0), rec.getArrayDimLen(col, arrType, 0));
        Assert.assertEquals(expected.arr.getDouble(0), rec.getArrayDouble1d2d(col, arrType, 0, 0), 0.0);
        Assert.assertSame(expected.bin, rec.getBin(col));
        Assert.assertEquals(expected.bin.length(), rec.getBinLen(col));
        Assert.assertEquals(expected.boolVal, rec.getBool(col));
        Assert.assertEquals(expected.byteVal, rec.getByte(col));
        Assert.assertEquals(expected.charVal, rec.getChar(col));
        Assert.assertEquals(expected.dateVal, rec.getDate(col));
        final Decimal128 d128 = new Decimal128();
        rec.getDecimal128(col, d128);
        Assert.assertEquals(expected.seed, d128.getLow());
        Assert.assertEquals((short) (expected.seed + 1), rec.getDecimal16(col));
        final Decimal256 d256 = new Decimal256();
        rec.getDecimal256(col, d256);
        Assert.assertEquals(expected.seed + 2L, d256.getLl());
        Assert.assertEquals(expected.seed + 3, rec.getDecimal32(col));
        Assert.assertEquals(expected.seed + 4L, rec.getDecimal64(col));
        Assert.assertEquals((byte) (expected.seed + 5), rec.getDecimal8(col));
        Assert.assertEquals(expected.doubleVal, rec.getDouble(col), 0.0);
        Assert.assertEquals(expected.floatVal, rec.getFloat(col), 0.0f);
        Assert.assertEquals((byte) (expected.seed + 6), rec.getGeoByte(col));
        Assert.assertEquals(expected.seed + 7, rec.getGeoInt(col));
        Assert.assertEquals(expected.seed + 8L, rec.getGeoLong(col));
        Assert.assertEquals((short) (expected.seed + 9), rec.getGeoShort(col));
        Assert.assertEquals(expected.seed + 10, rec.getIPv4(col));
        Assert.assertEquals(expected.seed + 11, rec.getInt(col));
        Assert.assertSame(expected.interval, rec.getInterval(col));
        Assert.assertEquals(expected.seed + 12L, rec.getLong(col));
        Assert.assertEquals(expected.seed + 13L, rec.getLong128Hi(col));
        Assert.assertEquals(expected.seed + 14L, rec.getLong128Lo(col));
        final StringSink sink = new StringSink();
        rec.getLong256(col, sink);
        Assert.assertEquals(String.valueOf(expected.seed), sink.toString());
        Assert.assertSame(expected.long256, rec.getLong256A(col));
        Assert.assertSame(expected.long256, rec.getLong256B(col));
        Assert.assertSame(expected, rec.getRecord(col));
        Assert.assertEquals((short) (expected.seed + 15), rec.getShort(col));
        Assert.assertEquals(expected.strVal, rec.getStrA(col));
        Assert.assertEquals(expected.strVal, rec.getStrB(col));
        Assert.assertEquals(expected.strVal != null ? expected.strVal.length() : -1, rec.getStrLen(col));
        Assert.assertEquals(expected.symVal, rec.getSymA(col));
        Assert.assertEquals(expected.symVal, rec.getSymB(col));
        Assert.assertEquals(expected.seed + 16L, rec.getTimestamp(col));
        Assert.assertEquals(expected.vcVal, rec.getVarcharA(col));
        Assert.assertEquals(expected.vcVal, rec.getVarcharB(col));
        Assert.assertEquals(expected.vcVal != null ? expected.vcVal.size() : -1, rec.getVarcharSize(col));
    }

    private static final class FixtureRecord implements Record {
        final DirectArray arr;
        final BinarySequence bin;
        final boolean boolVal;
        final byte byteVal;
        final char charVal;
        final long dateVal;
        final double doubleVal;
        final float floatVal;
        final Interval interval;
        final Long256Impl long256;
        final int seed;
        final String strVal;
        final String symVal;
        final Utf8String vcVal;

        FixtureRecord(int seed, DirectArray arr, String strVal, String symVal, String vcVal) {
            this.seed = seed;
            this.arr = arr;
            this.boolVal = (seed & 1) == 0;
            this.byteVal = (byte) (seed + 21);
            this.charVal = (char) ('A' + seed);
            this.dateVal = 1_000_000L + seed;
            this.doubleVal = seed + 0.25;
            this.floatVal = seed + 0.5f;
            this.interval = new Interval().of(seed, seed + 100L);
            this.long256 = new Long256Impl();
            this.long256.setAll(seed, seed + 1, seed + 2, seed + 3);
            this.strVal = strVal;
            this.symVal = symVal;
            this.vcVal = vcVal != null ? new Utf8String(vcVal) : null;
            this.bin = new BinarySequence() {
                @Override
                public byte byteAt(long index) {
                    return (byte) (seed + index);
                }

                @Override
                public long length() {
                    return seed + 4L;
                }
            };
        }

        @Override
        public ArrayView getArray(int col, int columnType) {
            return arr;
        }

        @Override
        public int getArrayDimLen(int col, int columnType, int dim) {
            return arr.getDimLen(dim);
        }

        @Override
        public double getArrayDouble1d2d(int col, int columnType, int idx0, int idx1) {
            return arr.getDouble(idx0);
        }

        @Override
        public BinarySequence getBin(int col) {
            return bin;
        }

        @Override
        public long getBinLen(int col) {
            return bin.length();
        }

        @Override
        public boolean getBool(int col) {
            return boolVal;
        }

        @Override
        public byte getByte(int col) {
            return byteVal;
        }

        @Override
        public char getChar(int col) {
            return charVal;
        }

        @Override
        public long getDate(int col) {
            return dateVal;
        }

        @Override
        public void getDecimal128(int col, Decimal128 sink) {
            sink.ofRaw(0, seed);
        }

        @Override
        public short getDecimal16(int col) {
            return (short) (seed + 1);
        }

        @Override
        public void getDecimal256(int col, Decimal256 sink) {
            sink.ofRaw(0, 0, 0, seed + 2L);
        }

        @Override
        public int getDecimal32(int col) {
            return seed + 3;
        }

        @Override
        public long getDecimal64(int col) {
            return seed + 4L;
        }

        @Override
        public byte getDecimal8(int col) {
            return (byte) (seed + 5);
        }

        @Override
        public double getDouble(int col) {
            return doubleVal;
        }

        @Override
        public float getFloat(int col) {
            return floatVal;
        }

        @Override
        public byte getGeoByte(int col) {
            return (byte) (seed + 6);
        }

        @Override
        public int getGeoInt(int col) {
            return seed + 7;
        }

        @Override
        public long getGeoLong(int col) {
            return seed + 8L;
        }

        @Override
        public short getGeoShort(int col) {
            return (short) (seed + 9);
        }

        @Override
        public int getIPv4(int col) {
            return seed + 10;
        }

        @Override
        public int getInt(int col) {
            return seed + 11;
        }

        @Override
        public Interval getInterval(int col) {
            return interval;
        }

        @Override
        public long getLong(int col) {
            return seed + 12L;
        }

        @Override
        public long getLong128Hi(int col) {
            return seed + 13L;
        }

        @Override
        public long getLong128Lo(int col) {
            return seed + 14L;
        }

        @Override
        public void getLong256(int col, CharSink<?> sink) {
            sink.put(seed);
        }

        @Override
        public Long256 getLong256A(int col) {
            return long256;
        }

        @Override
        public Long256 getLong256B(int col) {
            return long256;
        }

        @Override
        public Record getRecord(int col) {
            return this;
        }

        @Override
        public short getShort(int col) {
            return (short) (seed + 15);
        }

        @Override
        public CharSequence getStrA(int col) {
            return strVal;
        }

        @Override
        public CharSequence getStrB(int col) {
            return strVal;
        }

        @Override
        public int getStrLen(int col) {
            return strVal != null ? strVal.length() : -1;
        }

        @Override
        public CharSequence getSymA(int col) {
            return symVal;
        }

        @Override
        public CharSequence getSymB(int col) {
            return symVal;
        }

        @Override
        public long getTimestamp(int col) {
            return seed + 16L;
        }

        @Override
        public Utf8Sequence getVarcharA(int col) {
            return vcVal;
        }

        @Override
        public Utf8Sequence getVarcharB(int col) {
            return vcVal;
        }

        @Override
        public int getVarcharSize(int col) {
            return vcVal != null ? vcVal.size() : -1;
        }
    }
}
