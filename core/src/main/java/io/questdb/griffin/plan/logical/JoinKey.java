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

package io.questdb.griffin.plan.logical;

import io.questdb.std.Chars;
import io.questdb.std.Mutable;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectFactory;
import io.questdb.std.str.FlyweightCharSequence;

/**
 * An equi-join key of a join step: a master column equal to a slave column, their names in the join condition the
 * generator prints, null where it prints none, and the SQL position of the key.
 */
public final class JoinKey implements Mutable {
    public static final ObjectFactory<JoinKey> FACTORY = JoinKey::new;
    private final FlyweightCharSequence unqualifiedSlaveName = new FlyweightCharSequence();
    private boolean isSymbolKeyTranslated;
    private int lookupKeyIndex = -1;
    private Mapping mapping = Mapping.VALUE;
    private int masterColumnId = -1;
    private CharSequence masterName;
    private int position = -1;
    private int slaveColumnId = -1;
    private CharSequence slaveName;

    /**
     * The number of keys the join looks up, see {@link #getLookupKeyIndex}.
     */
    public static int lookupKeyCount(ObjList<JoinKey> keys) {
        int count = 0;
        for (int i = 0, n = keys.size(); i < n; i++) {
            if (keys.getQuick(i).lookupKeyIndex == -1) {
                count++;
            }
        }
        return count;
    }

    void ownNames() {
        masterName = Chars.toString(masterName);
        slaveName = Chars.toString(slaveName);
    }

    @Override
    public void clear() {
        isSymbolKeyTranslated = false;
        lookupKeyIndex = -1;
        mapping = Mapping.VALUE;
        masterColumnId = slaveColumnId = -1;
        masterName = slaveName = null;
        position = -1;
        unqualifiedSlaveName.of(null, 0, -1);
    }

    /**
     * The index of the earlier key on the same slave column that the join looks up instead of this key, which operator
     * planning records for an ASOF, LT or HORIZON JOIN, or -1 when the join looks this key up. The key check of the
     * join compares the master column of this key with the master column of that key, see
     * {@link JoinInput#getKeyCheck}, and the join answers a master row whose two columns differ with no slave row,
     * since no slave row equals both.
     */
    public int getLookupKeyIndex() {
        return lookupKeyIndex;
    }

    /**
     * How the join compares the master column of the key with its slave column, which operator planning records for a
     * key of a relational, ASOF, LT or SPLICE join step, see {@link Mapping}.
     */
    public Mapping getMapping() {
        return mapping;
    }

    public int getMasterColumnId() {
        return masterColumnId;
    }

    public CharSequence getMasterName() {
        return masterName;
    }

    public int getPosition() {
        return position;
    }

    public int getSlaveColumnId() {
        return slaveColumnId;
    }

    public CharSequence getSlaveName() {
        return slaveName;
    }

    /**
     * Whether the join compares the key as the INT symbol keys of its two SYMBOL columns, translating the symbol keys
     * of one side into those of the other, which operator planning records for a key of a relational, ASOF, LT, SPLICE
     * or HORIZON JOIN step, see {@code SymbolKeyTranslationPlanning}; the generator translates them where its factories
     * write the keys by sinks.
     */
    public boolean isSymbolKeyTranslated() {
        return isSymbolKeyTranslated;
    }

    /**
     * True when the column is either side of the key.
     */
    public boolean isOn(int columnId) {
        return masterColumnId == columnId || slaveColumnId == columnId;
    }

    public void setLookupKeyIndex(int lookupKeyIndex) {
        this.lookupKeyIndex = lookupKeyIndex;
    }

    public void setMapping(Mapping mapping) {
        this.mapping = mapping;
    }

    public void setSymbolKeyTranslated(boolean isSymbolKeyTranslated) {
        this.isSymbolKeyTranslated = isSymbolKeyTranslated;
    }

    /**
     * Drops the slave name's qualifier once a filter sharing the key moves into the slave subquery.
     */
    public void unqualifySlaveName() {
        final int dot = Chars.indexOfLastUnquoted(slaveName, '.');
        if (dot > -1) {
            slaveName = unqualifiedSlaveName.of(slaveName, dot + 1, slaveName.length() - dot - 1);
        }
    }

    static void visitFacts(ObjList<JoinKey> keys, PlanFactRecorder visitor) {
        visitor.fact("keys", keys.size());
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinKey key = keys.getQuick(i);
            visitor.fact("isSymbolKeyTranslated", key.isSymbolKeyTranslated);
            visitor.fact("lookupKeyIndex", key.lookupKeyIndex);
            visitor.fact("mapping", key.mapping);
            visitor.fact("masterName", key.masterName);
            visitor.fact("position", key.position);
            visitor.fact("slaveName", key.slaveName);
        }
    }

    static boolean visitReads(ObjList<JoinKey> keys, PlanExpressionVisitor visitor) {
        boolean isChanged = false;
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinKey key = keys.getQuick(i);
            final int columnId = PlanReads.columnId(key.masterColumnId, key.position, visitor);
            isChanged |= key.masterColumnId != columnId;
            key.masterColumnId = columnId;
        }
        for (int i = 0, n = keys.size(); i < n; i++) {
            final JoinKey key = keys.getQuick(i);
            final int columnId = PlanReads.columnId(key.slaveColumnId, key.position, visitor);
            isChanged |= key.slaveColumnId != columnId;
            key.slaveColumnId = columnId;
        }
        return isChanged;
    }

    JoinKey of(int masterColumnId, int slaveColumnId, CharSequence masterName, CharSequence slaveName, int position) {
        clear();
        this.masterColumnId = masterColumnId;
        this.slaveColumnId = slaveColumnId;
        this.masterName = masterName;
        this.slaveName = slaveName;
        this.position = position;
        return this;
    }

    /**
     * How a join compares the master column of a key with its slave column.
     */
    public enum Mapping {
        /**
         * By value, both columns written in the key type the two column types share.
         */
        VALUE,
        /**
         * By symbol key: both columns pass on the same SYMBOL column of the same table in a self-join, see
         * {@link PlanToFactoryRules#isSelfJoin}, whose symbol table they share; never in a full-fat temporal join, which
         * reads slave key symbols back from its map as text.
         */
        SHARED_SYMBOL_TABLE,
        /**
         * By the symbol key of the slave column, a SYMBOL with a static symbol table, onto which the join maps the value of
         * the master SYMBOL column.
         */
        SYMBOL_TO_SYMBOL,
        /**
         * By the symbol key of the slave column, a SYMBOL with a static symbol table, onto which the join maps the value of
         * the master STRING column.
         */
        STRING_TO_SYMBOL,
        /**
         * By the symbol key of the slave column, a SYMBOL with a static symbol table, onto which the join maps the value of
         * the master VARCHAR column.
         */
        VARCHAR_TO_SYMBOL;

        /**
         * True when the join maps the value of the master column onto the static symbol table of the slave column.
         */
        public boolean isSlaveSymbolKey() {
            return this == SYMBOL_TO_SYMBOL || this == STRING_TO_SYMBOL || this == VARCHAR_TO_SYMBOL;
        }
    }
}
