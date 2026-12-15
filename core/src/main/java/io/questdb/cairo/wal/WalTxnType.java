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

package io.questdb.cairo.wal;

// OSS WAL event types use values 0..63.
// Values 64..127 are reserved for downstream distributions; do
// not allocate new OSS types in that range. Unknown types are
// delegated to a CairoEngine.getWalTxnTypeHandler() at apply time.
public class WalTxnType {
    public static final byte DATA = 0;
    public static final byte DELTA_RUN_WRITE = 8;
    public static final byte LIVE_VIEW_DATA = 6;
    public static final byte MAT_VIEW_DATA = 3;
    // ALTER MATERIALIZED VIEW ... AS: the view's new base table name and SQL text, and whether the statement changed
    // the base table. Every node applies them as stored, see ApplyWal2TableJob.
    public static final byte MAT_VIEW_DEFINITION = 7;
    public static final byte MAT_VIEW_INVALIDATE = 4;
    public static final byte NONE = -1;
    public static final byte SCHEMA = 9;
    public static final byte SQL = 1;
    public static final byte TRUNCATE = 2;
    public static final byte VIEW_DEFINITION = 5;

    public static boolean isDataType(byte type) {
        return type == DATA || type == MAT_VIEW_DATA || type == LIVE_VIEW_DATA;
    }

    public static boolean isDownstreamType(byte type) {
        return type >= 64;
    }
}
