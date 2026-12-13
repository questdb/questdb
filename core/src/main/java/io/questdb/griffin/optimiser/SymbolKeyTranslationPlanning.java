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

package io.questdb.griffin.optimiser;

import io.questdb.cairo.ColumnType;
import io.questdb.griffin.plan.logical.JoinKey;
import io.questdb.griffin.plan.logical.OutputSchema;
import io.questdb.std.BoolList;
import io.questdb.std.ObjList;

/**
 * Decides which keys of a join step the join compares by translated symbol key, see
 * {@link JoinKey#isSymbolKeyTranslated}, as the generator lays the keys out: the key sinks write each such key as the
 * INT symbol keys of its two SYMBOL columns. Of the keys the join looks up, see {@link JoinKey#getLookupKeyIndex},
 * each that pairs two SYMBOL columns with static symbol tables in the master output and the slave output, whose
 * columns do not share a symbol table, see {@link JoinKey.Mapping#SHARED_SYMBOL_TABLE}, translates, unless a column
 * pairs with two different partners, since a translation maps one column onto one partner, or the key shares a
 * column with a key that does not translate, since the sinks write each column one way. The generator writes a key
 * that shares a column with a VARCHAR key as VARCHAR and a key whose columns share a symbol table as text when it
 * shares a column with a key written as text: either key shares a column with a key that does not translate, so the
 * rule needs no such alignment.
 */
final class SymbolKeyTranslationPlanning {
    private final BoolList isTranslated = new BoolList();

    private static boolean sharesColumn(JoinKey a, JoinKey b) {
        return a.getMasterColumnId() == b.getMasterColumnId() || a.getSlaveColumnId() == b.getSlaveColumnId();
    }

    /**
     * Whether each key records the translation the rule derives from the master output {@code master} and the slave
     * output {@code slave}.
     */
    boolean isPlanned(ObjList<JoinKey> keys, OutputSchema master, OutputSchema slave) {
        derive(keys, master, slave);
        for (int k = 0, n = keys.size(); k < n; k++) {
            if (keys.getQuick(k).isSymbolKeyTranslated() != isTranslated.get(k)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Records on each key whether the join compares it by translated symbol key, as the rule derives it from the
     * master output {@code master} and the slave output {@code slave}.
     */
    void plan(ObjList<JoinKey> keys, OutputSchema master, OutputSchema slave) {
        derive(keys, master, slave);
        for (int k = 0, n = keys.size(); k < n; k++) {
            keys.getQuick(k).setSymbolKeyTranslated(isTranslated.get(k));
        }
    }

    private void derive(ObjList<JoinKey> keys, OutputSchema master, OutputSchema slave) {
        final int n = keys.size();
        isTranslated.setAll(n, false);
        for (int k = 0; k < n; k++) {
            final JoinKey key = keys.getQuick(k);
            if (key.getLookupKeyIndex() == -1 && key.getMapping() != JoinKey.Mapping.SHARED_SYMBOL_TABLE) {
                final int masterIndex = master.getColumnIndexById(key.getMasterColumnId());
                final int slaveIndex = slave.getColumnIndexById(key.getSlaveColumnId());
                if (master.getColumnType(masterIndex) == ColumnType.SYMBOL && slave.getColumnType(slaveIndex) == ColumnType.SYMBOL
                        && master.isSymbolTableStatic(masterIndex) && slave.isSymbolTableStatic(slaveIndex)) {
                    isTranslated.setQuick(k, true);
                }
            }
        }
        for (int k = 0; k < n; k++) {
            if (isTranslated.get(k)) {
                final JoinKey key = keys.getQuick(k);
                for (int j = k + 1; j < n; j++) {
                    if (isTranslated.get(j)) {
                        final JoinKey other = keys.getQuick(j);
                        if (other.getSlaveColumnId() == key.getSlaveColumnId() != (other.getMasterColumnId() == key.getMasterColumnId())) {
                            isTranslated.setQuick(k, false);
                            isTranslated.setQuick(j, false);
                        }
                    }
                }
            }
        }
        boolean isChanged = true;
        while (isChanged) {
            isChanged = false;
            for (int k = 0; k < n; k++) {
                if (isTranslated.get(k)) {
                    final JoinKey key = keys.getQuick(k);
                    for (int j = 0; j < n; j++) {
                        final JoinKey other = keys.getQuick(j);
                        if (!isTranslated.get(j) && other.getLookupKeyIndex() == -1 && sharesColumn(other, key)) {
                            isTranslated.setQuick(k, false);
                            isChanged = true;
                            break;
                        }
                    }
                }
            }
        }
    }
}
