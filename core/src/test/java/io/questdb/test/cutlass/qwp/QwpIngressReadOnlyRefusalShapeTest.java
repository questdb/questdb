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

package io.questdb.test.cutlass.qwp;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.client.cutlass.qwp.client.QwpWebSocketEncoder;
import io.questdb.client.cutlass.qwp.protocol.QwpTableBuffer;
import io.questdb.cutlass.http.DefaultHttpServerConfiguration;
import io.questdb.cutlass.http.processors.LineHttpProcessorConfiguration;
import io.questdb.cutlass.qwp.codec.QwpEgressMsgKind;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.server.QwpIngressProcessorState;
import io.questdb.mp.SOCountDownLatch;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.TimeUnit;

/**
 * Pins the read-only REFUSAL-SHAPE contract on the QWP ingress path. A
 * read-only node refuses every write batch, but HOW it refuses must depend on
 * WHY it is read-only ({@code isStaticReadOnlyInstance()} in
 * {@link QwpIngressProcessorState}):
 * <ul>
 *   <li><b>Static</b> ({@code readonly=true} / {@code READ_ONLY_INSTANCE} in
 *       the server config): a permanent misconfiguration from the producer's
 *       point of view. The refusal must be the typed, terminal
 *       {@link QwpIngressProcessorState.Status#SECURITY_ERROR} NACK the client
 *       latches and surfaces loudly. The role-change close is wrong here
 *       because its 421 backstop does not exist: the upgrade gate rejects only
 *       {@code ROLE_REPLICA} / {@code ROLE_PRIMARY_CATCHUP}, and a statically
 *       read-only node keeps reporting its upgrade-eligible role (STANDALONE
 *       on OSS) forever — a store-and-forward client would classify each
 *       NORMAL_CLOSURE as orderly (no NACK, no poison strike, no terminal)
 *       and reconnect-replay in a silent infinite loop.</li>
 *   <li><b>Role-derived</b> (an enterprise engine widens
 *       {@code isReadOnlyMode()} with the dynamic replica leg while the static
 *       flag stays false): a TRANSIENT in-place PRIMARY-to-REPLICA demote.
 *       The refusal must take the reconnect-eligible role-change close
 *       (INVARIANT B): the reconnecting client meets the 421 role reject on
 *       the now-replica endpoint and retries from store-and-forward until a
 *       primary is reachable. This side of the boundary is fuzzed in depth by
 *       {@link QwpIngressDemoteRaceFuzzTest}; the deterministic case here
 *       pins it at the unit level alongside its complement.</li>
 *   <li><b>Both legs</b>: the static answer wins — the node refuses writes
 *       regardless of any future promote, so the terminal NACK is the
 *       truthful signal.</li>
 * </ul>
 * The batch driver mirrors the commit path of
 * {@code QwpIngressUpgradeProcessor.handleBinaryMessage} (addData → isDeferCommit
 * → processMessage → commit calls → read {@code isRoleChangeClosePending()}
 * AFTER the commits); the ack section is not modelled. The static test uses
 * a fresh state per attempt, modelling the client's reconnect: on a static
 * node every fresh connection meets the identical refusal, which is why the
 * wrong refusal shape loops forever rather than self-correcting.
 */
public class QwpIngressReadOnlyRefusalShapeTest extends AbstractCairoTest {

    private static final int RECONNECT_ATTEMPTS = 3;

    @Test
    public void testRoleDerivedOwnerRefusalTakesRoleChangeCloseWhileNameIsHeld() throws Exception {
        // A primary demoted in place refuses the owner of a table it is about to auto-create as a replica does, with a
        // read-only refusal, here while another operation holds the table's name to create it. The refusal must take
        // the reconnect-eligible role-change close, as it does when nobody holds the name, not the error a client
        // retries on the same node.
        assertMemoryLeak(() -> {
            final LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);
            final TableToken heldName = engine.lockTableName("tab");
            Assert.assertNotNull(heldName);
            // This thread holds the name and drives the batch, so a lookup that waited for the name would wait
            // forever. The watchdog gives the name up after a while: such a lookup then creates the table, and the
            // assertions below fail the test instead of it hanging.
            final SOCountDownLatch done = new SOCountDownLatch(1);
            final Thread watchdog = new Thread(() -> {
                if (!done.await(TimeUnit.SECONDS.toNanos(30))) {
                    engine.unlockTableName(heldName);
                }
            });
            watchdog.start();
            try {
                final QwpIngressProcessorState state =
                        new QwpIngressProcessorState(1024, 4096, engine, lineConfig);
                try {
                    state.of(1, new AllowAllSecurityContext() {
                        @Override
                        public void authorizeAutoCreateOwner() {
                            throw CairoException.readOnlyAccess();
                        }
                    });
                    final boolean isRoleChangeClose = driveBatch(state, oneRowMessage("tab"));

                    Assert.assertFalse("the batch must be refused", state.isOk());
                    Assert.assertEquals(QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES, state.getStatus());
                    Assert.assertTrue("a read-only refusal must take the role-change close", isRoleChangeClose);
                    TestUtils.assertContains(state.getErrorText(), CairoException.READ_ONLY_ACCESS_MESSAGE);
                } finally {
                    state.onDisconnected();
                    state.close();
                }
            } finally {
                done.countDown();
                watchdog.join();
                engine.unlockTableName(heldName);
            }
            Assert.assertNull(engine.getTableTokenIfExists("tab"));
        });
    }

    @Test
    public void testRoleDerivedReadOnlyTakesRoleChangeClose() throws Exception {
        // Deterministic complement of QwpIngressDemoteRaceFuzzTest: role-derived
        // read-only (dynamic replica leg true, static config flag false) must
        // take the reconnect-eligible role-change close, never SECURITY_ERROR.
        assertMemoryLeak(() -> {
            final LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);

            try (CairoEngine roEngine = newRoleDerivedReadOnlyEngine()) {
                final QwpIngressProcessorState state =
                        new QwpIngressProcessorState(1024, 4096, roEngine, lineConfig);
                try {
                    state.of(1, AllowAllSecurityContext.INSTANCE);
                    final boolean roleChangeClose = driveBatch(state, zeroTableMessage());

                    Assert.assertFalse("role-derived: batch must be refused", state.isOk());
                    Assert.assertEquals(
                            "role-derived read-only is a transient demote — must map to the"
                                    + " reconnect-eligible status, never the terminal SECURITY_ERROR"
                                    + " a store-and-forward client latches as HALT (INVARIANT B)",
                            QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES,
                            state.getStatus()
                    );
                    Assert.assertTrue(
                            "role-derived read-only must flag the role-change close: the"
                                    + " reconnecting client is handed to the 421 role reject of the"
                                    + " now-replica endpoint",
                            roleChangeClose
                    );
                    TestUtils.assertContains(state.getErrorText(), CairoException.READ_ONLY_ACCESS_MESSAGE);
                } finally {
                    state.onDisconnected();
                    state.close();
                }
            }
        });
    }

    @Test
    public void testStaticReadOnlyRefusalStaysSecurityError() throws Exception {
        assertMemoryLeak(() -> {
            final LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);

            try (CairoEngine roEngine = newStaticReadOnlyEngine()) {
                // Premise of the whole contract: the OSS standalone role is NOT
                // rejected by the 421 upgrade gate (it rejects only ROLE_REPLICA /
                // ROLE_PRIMARY_CATCHUP), so a producer upgrades successfully against
                // a statically read-only node and its refusal shape is decided
                // per-batch in processMessage — there is no 421 backstop for the
                // role-change close to hand the client over to.
                Assert.assertEquals(
                        "OSS default provider must report STANDALONE (premise: upgrade succeeds, no 421 backstop)",
                        QwpEgressMsgKind.ROLE_STANDALONE,
                        roEngine.getQwpServerInfoProvider().role()
                );

                // Static readonly=true is boot-time state: it holds for the FIRST
                // batch of the FIRST connection, and identically for every
                // reconnect. Model the client's reconnect loop with a fresh state
                // (= fresh connection) per attempt.
                for (int attempt = 0; attempt < RECONNECT_ATTEMPTS; attempt++) {
                    final QwpIngressProcessorState state =
                            new QwpIngressProcessorState(1024, 4096, roEngine, lineConfig);
                    try {
                        state.of(1, AllowAllSecurityContext.INSTANCE);
                        final boolean roleChangeClose = driveBatch(state, zeroTableMessage());

                        final String where = "static readonly, connection #" + (attempt + 1);
                        Assert.assertFalse(where + ": batch must be refused", state.isOk());
                        Assert.assertEquals(
                                where + ": static readonly=true is a permanent misconfiguration, not a"
                                        + " transient demote — the refusal must stay the typed, terminal"
                                        + " SECURITY_ERROR NACK the client surfaces to its producer",
                                QwpIngressProcessorState.Status.SECURITY_ERROR,
                                state.getStatus()
                        );
                        Assert.assertFalse(
                                where + ": must NOT take the role-change close — on a standalone node the"
                                        + " role never changes, so the NORMAL_CLOSURE (orderly, no NACK, no"
                                        + " poison strike) sends the client into a silent infinite"
                                        + " reconnect-replay loop with data pinned in store-and-forward",
                                roleChangeClose
                        );
                        TestUtils.assertContains(state.getErrorText(), CairoException.READ_ONLY_ACCESS_MESSAGE);
                    } finally {
                        state.onDisconnected();
                        state.close();
                    }
                }
            }
        });
    }

    @Test
    public void testStaticWinsWhenBothReadOnlyLegsHold() throws Exception {
        // Tie-break: an enterprise node that is BOTH statically read-only and
        // role-derived read-only refuses writes regardless of any future
        // promote, so the terminal SECURITY_ERROR NACK is the truthful signal.
        // (Unreachable mid-connection in practice — a statically read-only node
        // refuses the very first batch, before any role flip can land — but the
        // tie-break must be pinned so a refactor cannot silently invert it.)
        assertMemoryLeak(() -> {
            final LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(configuration);

            try (CairoEngine roEngine = newStaticAndRoleDerivedReadOnlyEngine()) {
                final QwpIngressProcessorState state =
                        new QwpIngressProcessorState(1024, 4096, roEngine, lineConfig);
                try {
                    state.of(1, AllowAllSecurityContext.INSTANCE);
                    final boolean roleChangeClose = driveBatch(state, zeroTableMessage());

                    Assert.assertFalse("both legs: batch must be refused", state.isOk());
                    Assert.assertEquals(
                            "static read-only must win the tie-break: the node never accepts"
                                    + " writes regardless of role, so the refusal is terminal",
                            QwpIngressProcessorState.Status.SECURITY_ERROR,
                            state.getStatus()
                    );
                    Assert.assertFalse(
                            "static read-only must win the tie-break: no role-change close",
                            roleChangeClose
                    );
                    TestUtils.assertContains(state.getErrorText(), CairoException.READ_ONLY_ACCESS_MESSAGE);
                } finally {
                    state.onDisconnected();
                    state.close();
                }
            }
        });
    }

    @Test
    public void testResolveCommitErrorStatusTruthTable() {
        for (QwpIngressProcessorState.Status base : QwpIngressProcessorState.Status.values()) {
            for (boolean isRoleChangeClose : new boolean[]{false, true}) {
                for (boolean hasCommittedNonDedup : new boolean[]{false, true}) {
                    final QwpIngressProcessorState.Status actual =
                            QwpIngressProcessorState.resolveCommitErrorStatus(base, isRoleChangeClose, hasCommittedNonDedup);
                    final boolean isRetriable = base == QwpIngressProcessorState.Status.INTERNAL_ERROR
                            || base == QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES
                            || base == QwpIngressProcessorState.Status.DICTIONARY_GAP;
                    if (isRoleChangeClose || !hasCommittedNonDedup || !isRetriable) {
                        Assert.assertEquals(
                                "must preserve status [base=" + base + ", roleClose=" + isRoleChangeClose + ", committed=" + hasCommittedNonDedup + ']',
                                base,
                                actual
                        );
                    } else {
                        Assert.assertEquals(
                                "retriable post-accept partial commit must escalate to SCHEMA_MISMATCH [base=" + base + ']',
                                QwpIngressProcessorState.Status.SCHEMA_MISMATCH,
                                actual
                        );
                    }
                }
            }
        }
    }

    @Test
    public void testRoleChangeRefusalDoesNotEscalateToSchemaMismatchAfterStagedCommit() throws Exception {
        // Inside a single commit pass after a staged table crosses acceptance:
        // 1. A dynamic PRIMARY -> REPLICA read-only refusal must remain NOT_ACCEPTING_WRITES + roleChangeClosePending=true.
        // 2. A non-demote retriable failure after a non-DEDUP staged table accepted in THIS commit pass escalates to SCHEMA_MISMATCH.
        // 3. A genuine ACL SECURITY_ERROR stays SECURITY_ERROR.
        // 4. A DEDUP-only staged acceptance stays retriable (replays deduplicate cleanly).
        // 5. After a clean commit pass finishes, a later transient refusal does NOT carry stale escalation.
        assertMemoryLeak(() -> {
            final DefaultTestCairoConfiguration fakeConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath());
            final LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(fakeConfig);
            final java.util.concurrent.atomic.AtomicBoolean isReadOnly = new java.util.concurrent.atomic.AtomicBoolean(false);
            final java.util.concurrent.atomic.AtomicBoolean acceptedStaged = new java.util.concurrent.atomic.AtomicBoolean(false);
            final java.util.concurrent.atomic.AtomicReference<RuntimeException> commitFailure = new java.util.concurrent.atomic.AtomicReference<>();
            final io.questdb.cairo.CairoEngine fakeEngine = new io.questdb.cairo.CairoEngine(fakeConfig) {
                @Override
                public io.questdb.cairo.TableWriterAPI getTableWriterAPI(io.questdb.cairo.TableToken tableToken, String lockReason) {
                    final io.questdb.cairo.TableWriterAPI delegate = super.getTableWriterAPI(tableToken, lockReason);
                    return new StagedDelegateWriter(delegate, acceptedStaged, commitFailure);
                }

                @Override
                public boolean isReadOnlyMode() {
                    return isReadOnly.get();
                }
            };
            final byte[] msg = oneRowMessage("staged_t");
            try {
                fakeEngine.execute("CREATE TABLE staged_t (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                final QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, fakeEngine, lineConfig);
                try {
                    // 1. Dynamic PRIMARY -> REPLICA demote during commit after staged acceptance must NOT escalate to SCHEMA_MISMATCH.
                    state.of(1, AllowAllSecurityContext.INSTANCE);
                    acceptedStaged.set(true);
                    commitFailure.set(CairoException.readOnlyAccess());
                    final boolean roleChangeClose = driveBatch(state, msg);
                    Assert.assertTrue("dynamic demote must keep roleChangeClosePending=true", roleChangeClose);
                    Assert.assertEquals(
                            "dynamic demote must not escalate to terminal SCHEMA_MISMATCH",
                            QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES,
                            state.getStatus()
                    );

                    // 2. Non-demote retriable failure after a non-DEDUP staged table accepted in THIS commit pass escalates to SCHEMA_MISMATCH.
                    state.clear();
                    state.of(2, AllowAllSecurityContext.INSTANCE);
                    acceptedStaged.set(true);
                    commitFailure.set(io.questdb.cairo.EntryUnavailableException.instance("post-accept fault"));
                    Assert.assertFalse(driveBatch(state, msg));
                    Assert.assertEquals(QwpIngressProcessorState.Status.SCHEMA_MISMATCH, state.getStatus());

                    // 3. Genuine SECURITY_ERROR must never be overwritten to SCHEMA_MISMATCH.
                    state.clear();
                    state.of(3, AllowAllSecurityContext.INSTANCE);
                    acceptedStaged.set(true);
                    commitFailure.set(CairoException.authorization().put("access denied"));
                    Assert.assertFalse(driveBatch(state, msg));
                    Assert.assertEquals(QwpIngressProcessorState.Status.SECURITY_ERROR, state.getStatus());

                    // 4. DEDUP-only staged acceptance must NOT escalate transient refusals to SCHEMA_MISMATCH.
                    state.onDisconnected();
                    fakeEngine.execute("CREATE TABLE staged_dedup (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL DEDUP UPSERT KEYS(timestamp)");
                    final byte[] dedupMsg = oneRowMessage("staged_dedup");
                    state.clear();
                    state.of(4, AllowAllSecurityContext.INSTANCE);
                    acceptedStaged.set(true);
                    commitFailure.set(io.questdb.cairo.EntryUnavailableException.instance("table busy"));
                    Assert.assertFalse(driveBatch(state, dedupMsg));
                    Assert.assertEquals(
                            "DEDUP-only committed batch must remain retriable instead of terminal SCHEMA_MISMATCH",
                            QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES,
                            state.getStatus()
                    );

                    // 5. After a clean commit completes, a later frame's transient refusal stays retriable (never stale escalation).
                    state.onDisconnected();
                    state.clear();
                    state.of(5, AllowAllSecurityContext.INSTANCE);
                    acceptedStaged.set(false);
                    commitFailure.set(null);
                    Assert.assertFalse(driveBatch(state, msg));
                    Assert.assertTrue(state.isOk());
                    commitFailure.set(io.questdb.cairo.EntryUnavailableException.instance("table busy"));
                    Assert.assertFalse(driveBatch(state, msg));
                    Assert.assertEquals(
                            "transient refusal after an earlier clean commit must remain retriable",
                            QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES,
                            state.getStatus()
                    );
                } finally {
                    state.onDisconnected();
                    state.close();
                }
            } finally {
                fakeEngine.close();
            }
        });
    }

    @Test
    public void testHappyPathQwpStagedCommitSkipsMetadataPoolLookup() throws Exception {
        // M1: Happy-path WS QWP commits must perform zero engine.getTableMetadata() / _txn reloads,
        // while error paths still evaluate DEDUP vs non-DEDUP lazily.
        assertMemoryLeak(() -> {
            final DefaultTestCairoConfiguration fakeConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath());
            final LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(fakeConfig);
            final java.util.concurrent.atomic.AtomicInteger metadataLookups = new java.util.concurrent.atomic.AtomicInteger();
            final java.util.concurrent.atomic.AtomicBoolean acceptedStaged = new java.util.concurrent.atomic.AtomicBoolean(false);
            final java.util.concurrent.atomic.AtomicReference<RuntimeException> commitFailure = new java.util.concurrent.atomic.AtomicReference<>();
            final io.questdb.cairo.CairoEngine fakeEngine = new io.questdb.cairo.CairoEngine(fakeConfig) {
                @Override
                public io.questdb.cairo.sql.TableMetadata getTableMetadata(io.questdb.cairo.TableToken tableToken) {
                    metadataLookups.incrementAndGet();
                    return super.getTableMetadata(tableToken);
                }

                @Override
                public io.questdb.cairo.TableWriterAPI getTableWriterAPI(io.questdb.cairo.TableToken tableToken, String lockReason) {
                    return new StagedDelegateWriter(super.getTableWriterAPI(tableToken, lockReason), acceptedStaged, commitFailure);
                }
            };
            try {
                fakeEngine.execute("CREATE TABLE lazy_non_dedup (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                fakeEngine.execute("CREATE TABLE lazy_dedup (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL DEDUP UPSERT KEYS(timestamp)");
                final byte[] nonDedupMsg = oneRowMessage("lazy_non_dedup");
                final byte[] dedupMsg = oneRowMessage("lazy_dedup");
                final QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, fakeEngine, lineConfig);
                try {
                    state.of(1, AllowAllSecurityContext.INSTANCE);
                    // Prime TUD cache on first commit, then measure steady-state happy-path commits.
                    Assert.assertFalse(driveBatch(state, nonDedupMsg));
                    Assert.assertTrue(state.isOk());
                    Assert.assertFalse(driveBatch(state, dedupMsg));
                    Assert.assertTrue(state.isOk());

                    metadataLookups.set(0);
                    for (int i = 0; i < 5; i++) {
                        Assert.assertFalse(driveBatch(state, nonDedupMsg));
                        Assert.assertTrue(state.isOk());
                        Assert.assertFalse(driveBatch(state, dedupMsg));
                        Assert.assertTrue(state.isOk());
                    }
                    Assert.assertEquals("happy-path QWP commits must perform 0 getTableMetadata calls", 0, metadataLookups.get());

                    // Error path must still resolve lazily: non-DEDUP escalates, DEDUP stays retriable.
                    acceptedStaged.set(true);
                    commitFailure.set(io.questdb.cairo.EntryUnavailableException.instance("post-accept fault"));
                    Assert.assertFalse(driveBatch(state, nonDedupMsg));
                    Assert.assertEquals(QwpIngressProcessorState.Status.SCHEMA_MISMATCH, state.getStatus());
                    Assert.assertTrue("error path must lazily inspect metadata", metadataLookups.get() > 0);

                    state.onDisconnected();
                    state.clear();
                    state.of(2, AllowAllSecurityContext.INSTANCE);
                    Assert.assertFalse(driveBatch(state, dedupMsg));
                    Assert.assertEquals(QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES, state.getStatus());
                } finally {
                    state.onDisconnected();
                    state.close();
                }
            } finally {
                fakeEngine.close();
            }
        });
    }

    @Test
    public void testPrepareStagedWritersAuthorizesWalTablesBeforeCommitting() throws Exception {
        // D4: QwpTudCache.prepareStagedWriters() must authorize non-staged WAL tables BEFORE
        // StagedTableWriterBatch executes, so [Delta_ok, Wal_ok, Wal_deny] commits 0 rows and
        // throws SECURITY_ERROR (killing any mutation that deletes the WAL authorizeCommit branch).
        assertMemoryLeak(() -> {
            final DefaultTestCairoConfiguration fakeConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath());
            final LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(fakeConfig);
            final java.util.concurrent.atomic.AtomicInteger stagedAccepts = new java.util.concurrent.atomic.AtomicInteger();
            final io.questdb.cairo.CairoEngine fakeEngine = new io.questdb.cairo.CairoEngine(fakeConfig) {
                @Override
                public io.questdb.cairo.TableWriterAPI getTableWriterAPI(io.questdb.cairo.TableToken tableToken, String lockReason) {
                    final io.questdb.cairo.TableWriterAPI delegate = super.getTableWriterAPI(tableToken, lockReason);
                    if ("d4_staged_ok".equals(tableToken.getTableName())) {
                        return new StagedDelegateWriter(
                                delegate,
                                new java.util.concurrent.atomic.AtomicBoolean(),
                                new java.util.concurrent.atomic.AtomicReference<>()
                        ) {
                            @Override
                            public void acceptAndPublishStagedCommit() {
                                stagedAccepts.incrementAndGet();
                                delegate.commit();
                            }
                        };
                    }
                    return delegate;
                }
            };
            try {
                fakeEngine.execute("CREATE TABLE d4_staged_ok (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                fakeEngine.execute("CREATE TABLE d4_wal_ok (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                fakeEngine.execute("CREATE TABLE d4_wal_deny (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");

                final io.questdb.cairo.security.ReadOnlySecurityContext denyWal3 = new io.questdb.cairo.security.ReadOnlySecurityContext() {
                    @Override
                    public void authorizeInsert(io.questdb.cairo.TableToken tableToken) {
                        if ("d4_wal_deny".equals(tableToken.getTableName())) {
                            throw CairoException.authorization().put("denied insert on d4_wal_deny");
                        }
                    }

                    @Override
                    public void authorizeTableCreate() {
                    }
                };
                try (io.questdb.cutlass.qwp.server.QwpTudCache cache = new io.questdb.cutlass.qwp.server.QwpTudCache(
                        fakeEngine,
                        true,
                        true,
                        new io.questdb.cutlass.line.tcp.DefaultColumnTypes(lineConfig),
                        io.questdb.cairo.PartitionBy.DAY
                )) {
                    for (String tbl : new String[]{"d4_staged_ok", "d4_wal_ok", "d4_wal_deny"}) {
                        final io.questdb.cutlass.line.tcp.WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                                denyWal3,
                                new io.questdb.std.str.Utf8String(tbl),
                                null,
                                null,
                                4
                        );
                        final io.questdb.cairo.TableWriter.Row row = tud.getWriter().newRow(1_000_000L);
                        row.putLong(0, 7L);
                        row.append();
                    }
                    try {
                        cache.commitAll();
                        Assert.fail("expected authorization error for d4_wal_deny");
                    } catch (CairoException ce) {
                        Assert.assertTrue("expected authorization exception, got: " + ce, ce.isAuthorizationError());
                    } catch (Throwable th) {
                        throw new AssertionError("unexpected throwable", th);
                    }
                }
                Assert.assertEquals("staged table must not be accepted when sibling WAL ACL check fails", 0, stagedAccepts.get());
                try (io.questdb.cairo.wal.ApplyWal2TableJob job = new io.questdb.cairo.wal.ApplyWal2TableJob(fakeEngine, 0)) {
                    while (job.run(io.questdb.mp.Job.RUNNING_STATUS)) {
                        // drain WAL apply
                    }
                }
                for (String tbl : new String[]{"d4_staged_ok", "d4_wal_ok", "d4_wal_deny"}) {
                    try (io.questdb.cairo.TableReader reader = fakeEngine.getReader(tbl)) {
                        Assert.assertEquals("table must have 0 committed rows: " + tbl, 0L, reader.size());
                    }
                }
            } finally {
                fakeEngine.close();
            }
        });
    }

    private static class StagedDelegateWriter implements io.questdb.cairo.TableWriterAPI, io.questdb.cairo.StagedTableWriter {
        private final java.util.concurrent.atomic.AtomicBoolean acceptedStagedCommit;
        private final java.util.concurrent.atomic.AtomicReference<RuntimeException> commitFailure;
        private final io.questdb.cairo.TableWriterAPI delegate;

        private StagedDelegateWriter(
                io.questdb.cairo.TableWriterAPI delegate,
                java.util.concurrent.atomic.AtomicBoolean acceptedStagedCommit,
                java.util.concurrent.atomic.AtomicReference<RuntimeException> commitFailure
        ) {
            this.delegate = delegate;
            this.acceptedStagedCommit = acceptedStagedCommit;
            this.commitFailure = commitFailure;
        }

        @Override
        public void acceptAndPublishStagedCommit() {
        }

        @Override
        public void addColumn(CharSequence name, int type, io.questdb.cairo.SecurityContext securityContext) {
            delegate.addColumn(name, type, securityContext);
        }

        @Override
        public void addColumn(CharSequence name, int type, int symbolCapacity, boolean symbolCacheFlag, byte indexType, int indexCapacity, boolean sequential, io.questdb.cairo.SecurityContext securityContext) {
            delegate.addColumn(name, type, symbolCapacity, symbolCacheFlag, indexType, indexCapacity, sequential, securityContext);
        }

        @Override
        public long apply(io.questdb.griffin.engine.ops.AlterOperation alterOp, boolean contextAllowsAnyStructureChanges) {
            return delegate.apply(alterOp, contextAllowsAnyStructureChanges);
        }

        @Override
        public long apply(io.questdb.griffin.engine.ops.UpdateOperation operation) {
            return delegate.apply(operation);
        }

        @Override
        public void awaitStagedPublicationRetry(long deadlineNanos) {
        }

        @Override
        public void close() {
            delegate.close();
        }

        @Override
        public void commit() {
            final RuntimeException failure = commitFailure.get();
            if (failure != null) {
                throw failure;
            }
            delegate.commit();
        }

        @Override
        public void finishStagedCommit(Throwable failure) {
        }

        @Override
        public io.questdb.cairo.ColumnarRowAppender getColumnarRowAppender() {
            return delegate.getColumnarRowAppender();
        }

        @Override
        public io.questdb.cairo.sql.TableRecordMetadata getMetadata() {
            return delegate.getMetadata();
        }

        @Override
        public long getMetadataVersion() {
            return delegate.getMetadataVersion();
        }

        @Override
        public int getSymbolCountWatermark(int columnIndex) {
            return delegate.getSymbolCountWatermark(columnIndex);
        }

        @Override
        public io.questdb.cairo.TableToken getTableToken() {
            return delegate.getTableToken();
        }

        @Override
        public long getUncommittedRowCount() {
            return delegate.getUncommittedRowCount();
        }

        @Override
        public boolean hasAcceptedStagedCommit() {
            return acceptedStagedCommit.get();
        }

        @Override
        public void ic() {
            delegate.ic();
        }

        @Override
        public void ic(long o3MaxLag) {
            delegate.ic(o3MaxLag);
        }

        @Override
        public io.questdb.cairo.TableWriter.Row newRow() {
            return delegate.newRow();
        }

        @Override
        public io.questdb.cairo.TableWriter.Row newRow(long timestamp) {
            return delegate.newRow(timestamp);
        }

        @Override
        public io.questdb.cairo.TableToken prepareForStagedCommit() {
            return delegate.getTableToken();
        }

        @Override
        public void releaseAcquiredStagedPublication() {
        }

        @Override
        public void rollback() {
            delegate.rollback();
        }

        @Override
        public void stagePreparedCommit() {
        }

        @Override
        public boolean supportsMultipleWriters() {
            return delegate.supportsMultipleWriters();
        }

        @Override
        public void truncate() {
            delegate.truncate();
        }

        @Override
        public void truncateSoft() {
            delegate.truncateSoft();
        }

        @Override
        public boolean tryAcquireStagedPublication() {
            return true;
        }
    }

    private static void addNativeData(QwpIngressProcessorState state, byte[] data) {
        long ptr = Unsafe.malloc(data.length, MemoryTag.NATIVE_HTTP_CONN);
        try {
            for (int i = 0; i < data.length; i++) {
                Unsafe.putByte(ptr + i, data[i]);
            }
            state.addData(ptr, ptr + data.length);
        } finally {
            Unsafe.free(ptr, data.length, MemoryTag.NATIVE_HTTP_CONN);
        }
    }

    /**
     * Mirrors the commit path of {@code QwpIngressUpgradeProcessor.handleBinaryMessage},
     * including reading {@code isRoleChangeClosePending()} AFTER the commit
     * calls (same driver contract as {@link QwpIngressDemoteRaceFuzzTest}). The
     * ack section is not modelled.
     *
     * @return the roleChangeClose flag as the upgrade processor would observe it
     */
    private static boolean driveBatch(QwpIngressProcessorState state, byte[] message) {
        addNativeData(state, message);
        boolean deferCommit = state.isDeferCommit();
        state.processMessage();
        if (state.isOk() && !deferCommit) {
            state.commit();
        }
        if (state.isOk() && deferCommit) {
            state.commitIfMaxUncommittedRowsReached();
            if (state.isOk()) {
                // Mirrors the processor's deferred-ack containment: the
                // cumulative-ack watermark may not advance past this frame
                // while any of its rows are still uncommitted, and the
                // processor derives that from the TUD cache rather than
                // assuming it.
                state.refreshDeferredAckCoverage();
            }
        }
        return state.isRoleChangeClosePending();
    }

    /**
     * Engine that is read-only through the DYNAMIC leg only: {@code isReadOnlyMode()}
     * is widened at the engine level — the same shape as the enterprise override
     * ({@code super.isReadOnlyMode() || isReadOnlyReplica()}) — while the static
     * {@code configuration.isReadOnlyInstance()} flag stays false.
     */
    private static CairoEngine newRoleDerivedReadOnlyEngine() {
        return new CairoEngine(new DefaultTestCairoConfiguration(root)) {
            @Override
            public boolean isReadOnlyMode() {
                return true;
            }
        };
    }

    /**
     * Enterprise both-legs shape: statically read-only AND role-derived read-only.
     */
    private static CairoEngine newStaticAndRoleDerivedReadOnlyEngine() {
        return new CairoEngine(new DefaultTestCairoConfiguration(root) {
            @Override
            public boolean isReadOnlyInstance() {
                return true;
            }
        }) {
            @Override
            public boolean isReadOnlyMode() {
                return true;
            }
        };
    }

    /**
     * Engine whose configuration reports {@code isReadOnlyInstance() == true}
     * from construction — the plain-OSS {@code readonly=true} shape. The base
     * {@code CairoEngine.isReadOnlyMode()} answers from exactly this flag, so
     * the top-of-processMessage gate refuses the very first batch of every
     * connection. Unlike the demotable engine of
     * {@link QwpIngressDemoteRaceFuzzTest} (which widens {@code isReadOnlyMode()}
     * dynamically to model the enterprise demote), the flag here is constant:
     * the node was never writable and never becomes writable.
     */
    private static CairoEngine newStaticReadOnlyEngine() {
        return new CairoEngine(new DefaultTestCairoConfiguration(root) {
            @Override
            public boolean isReadOnlyInstance() {
                return true;
            }
        });
    }

    // A QWP v1 message with one row for table tableName: [v LONG, designated timestamp].
    private static byte[] oneRowMessage(String tableName) {
        try (QwpWebSocketEncoder encoder = new QwpWebSocketEncoder();
             QwpTableBuffer table = new QwpTableBuffer(tableName)) {
            table.getOrCreateColumn("v", QwpConstants.TYPE_LONG, false).addLong(1);
            table.getOrCreateDesignatedTimestampColumn(QwpConstants.TYPE_TIMESTAMP).addLong(1_000_000L);
            table.nextRow();
            final int length = encoder.encode(table);
            final long address = encoder.getBuffer().getBufferPtr();
            final byte[] message = new byte[length];
            for (int i = 0; i < length; i++) {
                message[i] = Unsafe.getByte(address + i);
            }
            return message;
        }
    }

    /**
     * Well-formed QWP v1 message with zero table blocks: enough to enter
     * {@code processMessage} and hit the read-only gate at its top.
     */
    private static byte[] zeroTableMessage() {
        byte[] message = new byte[QwpConstants.HEADER_SIZE];
        message[0] = 'Q';
        message[1] = 'W';
        message[2] = 'P';
        message[3] = '1';
        message[4] = QwpConstants.VERSION;
        message[5] = 0; // flags
        message[6] = 0; // tableCount lo
        message[7] = 0; // tableCount hi
        message[8] = 0; // payloadLength (0)
        message[9] = 0;
        message[10] = 0;
        message[11] = 0;
        return message;
    }
}
