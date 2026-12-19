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

package io.questdb.legacy.griffin.engine.join;

import io.questdb.griffin.engine.join.JoinRecordMetadata;
import org.jetbrains.annotations.Nullable;

/**
 * Immutable compile-time descriptor of coalesced outer-ref tag columns appended to a
 * LATERAL FULL JOIN's {@link JoinRecordMetadata}. Each tag slot {@code t} occupies column
 * {@code tagBase + t} and reads {@code masterCols[t]} from the master record when the master
 * side is present, or {@code slaveCols[t]} (0-based in the slave record) otherwise.
 */
public final class CoalescedTagSpec {
    public static final byte SIDE_MASTER_STRING = 1;
    public static final byte SIDE_SLAVE_STRING = 2;

    private final boolean @Nullable [] dynamicSymbolTags;
    private final boolean hasMasterStringTags;
    private final int[] masterCols;
    private final byte @Nullable [] sideIsStringFlags;
    private final int[] slaveCols;
    private final int tagBase;

    public CoalescedTagSpec(
            int tagBase,
            int[] masterCols,
            int[] slaveCols,
            boolean @Nullable [] dynamicSymbolTags,
            byte @Nullable [] sideIsStringFlags
    ) {
        assert masterCols.length == slaveCols.length && masterCols.length > 0;
        assert dynamicSymbolTags == null || dynamicSymbolTags.length == masterCols.length;
        assert sideIsStringFlags == null || sideIsStringFlags.length == masterCols.length;
        this.tagBase = tagBase;
        this.masterCols = masterCols;
        this.slaveCols = slaveCols;
        this.dynamicSymbolTags = dynamicSymbolTags;
        this.sideIsStringFlags = sideIsStringFlags;
        boolean masterStr = false;
        if (sideIsStringFlags != null) {
            for (int i = 0, n = sideIsStringFlags.length; i < n; i++) {
                if ((sideIsStringFlags[i] & SIDE_MASTER_STRING) != 0) {
                    masterStr = true;
                    break;
                }
            }
        }
        this.hasMasterStringTags = masterStr;
    }

    public int getMasterCol(int tagIndex) {
        return masterCols[tagIndex];
    }

    public int getSlaveCol(int tagIndex) {
        return slaveCols[tagIndex];
    }

    public int getTagBase() {
        return tagBase;
    }

    public int getTagCount() {
        return masterCols.length;
    }

    public boolean hasDynamicSymbolTags() {
        return dynamicSymbolTags != null;
    }

    public boolean hasMasterStringTags() {
        return hasMasterStringTags;
    }

    public boolean isDynamicSymbolTag(int tagIndex) {
        return dynamicSymbolTags != null && dynamicSymbolTags[tagIndex];
    }

    public boolean isSideString(int tagIndex, boolean useMaster) {
        return sideIsStringFlags != null
                && (sideIsStringFlags[tagIndex] & (useMaster ? SIDE_MASTER_STRING : SIDE_SLAVE_STRING)) != 0;
    }
}
