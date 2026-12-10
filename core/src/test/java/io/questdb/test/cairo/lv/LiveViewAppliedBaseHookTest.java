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

package io.questdb.test.cairo.lv;

import io.questdb.cairo.TableToken;
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.std.datetime.microtime.Micros;
import org.junit.Assert;
import org.junit.Test;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Verifies the per-base-table {@link LiveViewRefreshJob#prefersAppliedBaseRefresh(TableToken)} hook
 * and its default delegation to the no-arg {@link LiveViewRefreshJob#prefersAppliedBaseRefresh()}.
 */
public class LiveViewAppliedBaseHookTest extends AbstractLiveViewTest {

    @Test
    public void testPerTablePrefersAppliedBaseRefreshDelegationAndRouting() throws Exception {
        assertMemoryLeak(() -> {
            currentMicros = 1_700_000_000_000_000L;
            execute("CREATE TABLE base_a (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE base_b (sym SYMBOL, v DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base_a VALUES ('s', 1.0, '2024-01-01T00:00:00.000000Z')");
            execute("INSERT INTO base_b VALUES ('s', 2.0, '2024-01-01T00:00:00.000000Z')");
            drainWalQueue();

            execute(
                    "CREATE LIVE VIEW lv_a FLUSH EVERY 10s START FROM BEGINNING AS " +
                            "SELECT ts, sym, sum(v) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) AS total FROM base_a"
            );
            execute(
                    "CREATE LIVE VIEW lv_b FLUSH EVERY 10s START FROM BEGINNING AS " +
                            "SELECT ts, sym, sum(v) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) AS total FROM base_b"
            );

            final TableToken baseAToken = engine.verifyTableName("base_a");
            final TableToken baseBToken = engine.verifyTableName("base_b");
            final LiveViewInstance lvA = engine.getLiveViewRegistry().getViewInstance("lv_a");
            final LiveViewInstance lvB = engine.getLiveViewRegistry().getViewInstance("lv_b");
            Assert.assertNotNull(lvA);
            Assert.assertNotNull(lvB);

            // Seed both live views cleanly.
            final AtomicInteger noArgCalls = new AtomicInteger();
            try (LiveViewRefreshJob seedJob = new LiveViewRefreshJob(0, engine, 1) {
                @Override
                protected boolean prefersAppliedBaseRefresh() {
                    noArgCalls.incrementAndGet();
                    return false;
                }
            }) {
                while (seedJob.run()) {
                    // drain seed
                }
                // Trigger one incremental refresh so default prefersAppliedBaseRefresh(TableToken) delegates to no-arg.
                execute("INSERT INTO base_a VALUES ('s', 10.0, '2024-01-01T00:01:00.000000Z')");
                execute("INSERT INTO base_b VALUES ('s', 20.0, '2024-01-01T00:01:00.000000Z')");
                drainWalQueue();
                currentMicros += 20 * Micros.SECOND_MICROS;
                while (seedJob.run()) {
                    // drain flush
                }
            }
            Assert.assertTrue("default prefersAppliedBaseRefresh(TableToken) must delegate to no-arg", noArgCalls.get() > 0);

            // Now route ONLY base_a through applied-base refresh (coupled, gated by FLUSH EVERY)
            // while base_b stays on the raw-WAL lead path (refreshes into in-memory lead before FLUSH EVERY elapses).
            final Set<TableToken> observedTokens = ConcurrentHashMap.newKeySet();
            execute("INSERT INTO base_a VALUES ('s', 100.0, '2024-01-01T00:02:00.000000Z')");
            execute("INSERT INTO base_b VALUES ('s', 200.0, '2024-01-01T00:02:00.000000Z')");
            drainWalQueue();
            // Do NOT advance clock past FLUSH EVERY (10s): lv_b (lead-eligible) advances refreshedUpToSeqTxn
            // ahead of lastProcessedSeqTxn, while lv_a (appliedBase == true) stays coupled and waits for flushDue.
            currentMicros += Micros.SECOND_MICROS;

            final long lvAProcessedBefore = lvA.getLastProcessedSeqTxn();
            final long lvBProcessedBefore = lvB.getLastProcessedSeqTxn();
            try (LiveViewRefreshJob routingJob = new LiveViewRefreshJob(0, engine, 1) {
                @Override
                protected boolean prefersAppliedBaseRefresh(TableToken baseTableToken) {
                    observedTokens.add(baseTableToken);
                    return baseAToken.equals(baseTableToken);
                }
            }) {
                routingJob.run();
            }

            Assert.assertTrue("hook must receive base_a token", observedTokens.contains(baseAToken));
            Assert.assertTrue("hook must receive base_b token", observedTokens.contains(baseBToken));
            Assert.assertEquals("applied-base lv_a must stay coupled (no un-flushed lead)", lvAProcessedBefore, lvA.getRefreshedUpToSeqTxn());
            Assert.assertTrue("raw-WAL lv_b must advance un-flushed lead ahead of lastProcessed", lvB.getRefreshedUpToSeqTxn() > lvBProcessedBefore);
        });
    }
}
