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

package io.questdb.griffin.engine.join;

import io.questdb.cairo.RecordSink;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.Plannable;
import io.questdb.griffin.plan.logical.JoinInput;
import org.jetbrains.annotations.Nullable;

/**
 * The hash table of an INNER hash join, which an outer join under it reads to skip the rows the INNER join drops, see
 * {@link JoinInput#getKeyTableStep}. The INNER join hashes its slave before it reads a row of its master, so the table
 * is complete whenever the outer join runs, and publishes it for as long as its own cursor stays open.
 */
public final class JoinKeyTable implements Plannable {
    private final Plannable condition;
    private RecordSink keySink;
    private @Nullable Map map;

    /**
     * {@code condition}: the join condition of the INNER join, for the plan of the outer one.
     */
    public JoinKeyTable(Plannable condition) {
        this.condition = condition;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.val(condition);
    }

    /**
     * Takes the table back as the cursor of the INNER join closes.
     */
    void clear() {
        map = null;
    }

    /**
     * Whether the table holds the key of {@code joined}, a row whose columns are the first ones of the master rows of
     * the INNER join. The outer join reads the table only as it produces a row, which it does only when the INNER join
     * reads a row of its master, its own and the steps between; the INNER join publishes the table before it reads
     * that master, and reads none when it knows an input empty.
     */
    boolean hasKeyOf(Record joined) {
        assert map != null : "key table read before the INNER join published it";
        final MapKey key = map.withKey();
        key.put(joined, keySink);
        return key.findValue() != null;
    }

    /**
     * Publishes the table {@code map}, whose keys {@code keySink} writes from a master row of the INNER join.
     */
    void of(Map map, RecordSink keySink) {
        this.map = map;
        this.keySink = keySink;
    }
}
