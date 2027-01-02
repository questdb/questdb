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

package io.questdb.test.griffin.batch;

import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import org.junit.Assert;

/**
 * A window over rows that come in its order keeps a small stream from one execution of a factory to the next, which counts
 * towards what the query may keep.
 */
public class KeptWindowTest extends AbstractKeptMemoryTest {
    public KeptWindowTest() {
        super(
                false,
                "SELECT v, row_number() OVER (ORDER BY ts) r FROM t WHERE v <= $1::LONG",
                "SELECT v, sum(v) OVER (PARTITION BY k ORDER BY ts) s FROM t WHERE v <= $1::LONG",
                "SELECT v, max(v) OVER (PARTITION BY w ORDER BY ts ROWS 9 PRECEDING) m, lag(v, 3) OVER (PARTITION BY w ORDER BY ts) l FROM t WHERE v <= $1::LONG",
                "SELECT v, avg(v) OVER (PARTITION BY s ORDER BY ts RANGE '1' MINUTE PRECEDING) a FROM t WHERE v <= $1::LONG",
                "SELECT v, sum(v::DECIMAL(18, 2)) OVER (ORDER BY ts) d, first_value(v) OVER (ORDER BY ts) f FROM t WHERE v <= $1::LONG",
                // a stream for each PARTITION BY
                "SELECT v, count(*) OVER (PARTITION BY k ORDER BY ts) c, rank() OVER (PARTITION BY s ORDER BY ts) r, max(v) OVER (PARTITION BY w ORDER BY ts) m"
                        + " FROM t WHERE v <= $1::LONG"
        );
    }

    @Override
    void assertPlan(String sql, String plan) {
        Assert.assertTrue(plan, plan.contains("Window") && !plan.contains("Cached Window"));
    }

    @Override
    long operatorMemory() {
        return Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DEFAULT);
    }
}
