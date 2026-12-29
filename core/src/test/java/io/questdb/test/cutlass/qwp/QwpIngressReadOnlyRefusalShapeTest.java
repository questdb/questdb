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
import io.questdb.cairo.EntryUnavailableException;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.TableWriterAPI;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.client.cutlass.qwp.client.QwpWebSocketEncoder;
import io.questdb.client.cutlass.qwp.protocol.QwpTableBuffer;
import io.questdb.cutlass.http.DefaultHttpServerConfiguration;
import io.questdb.cutlass.http.processors.LineHttpProcessorConfiguration;
import io.questdb.cutlass.line.tcp.DefaultColumnTypes;
import io.questdb.cutlass.line.tcp.WalTableUpdateDetails;
import io.questdb.cutlass.qwp.codec.QwpEgressMsgKind;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.server.QwpIngressProcessorState;
import io.questdb.cutlass.qwp.server.QwpTudCache;
import io.questdb.mp.Job;
import io.questdb.mp.SOCountDownLatch;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;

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
    public void testPrepareStagedWritersAuthorizesAllTablesBeforePreparingContendedStaged() throws Exception {
        // [Staged_ok (contended), Wal_deny] and [Staged_ok (contended), Staged_deny]:
        // QwpTudCache.prepareStagedWriters() must authorize every active buffered table BEFORE
        // calling prepareForStagedCommit() on any staged table, so an unauthorized sibling fails
        // immediately with SECURITY_ERROR (0 prepareForStagedCommit calls, failedSchemaFeedback
        // recorded for the denied table, 0 rows committed) instead of blocking on contention.
        for (boolean denyIsStaged : new boolean[]{false, true}) {
            assertMemoryLeak(() -> {
                final String deniedTable = denyIsStaged ? "staged_deny" : "wal_deny";
                final DefaultTestCairoConfiguration fakeConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath());
                final LineHttpProcessorConfiguration lineConfig =
                        new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(fakeConfig);
                final AtomicInteger prepareCalls = new AtomicInteger();
                final AtomicInteger acceptCalls = new AtomicInteger();
                final CairoEngine fakeEngine = new CairoEngine(fakeConfig) {
                    @Override
                    public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                        final TableWriterAPI delegate = super.getTableWriterAPI(tableToken, lockReason);
                        if ("staged_ok".equals(tableToken.getTableName())) {
                            return new StagedDelegateWriter(delegate, new AtomicBoolean(), new AtomicReference<>()) {
                                @Override
                                public void acceptAndPublishStagedCommit() {
                                    acceptCalls.incrementAndGet();
                                    delegate.commit();
                                }

                                @Override
                                public TableToken prepareForStagedCommit() {
                                    prepareCalls.incrementAndGet();
                                    throw EntryUnavailableException.instance("contended Delta table");
                                }
                            };
                        }
                        if (denyIsStaged && deniedTable.equals(tableToken.getTableName())) {
                            return new StagedDelegateWriter(delegate, new AtomicBoolean(), new AtomicReference<>()) {
                                @Override
                                public void acceptAndPublishStagedCommit() {
                                    acceptCalls.incrementAndGet();
                                    delegate.commit();
                                }

                                @Override
                                public TableToken prepareForStagedCommit() {
                                    prepareCalls.incrementAndGet();
                                    return delegate.getTableToken();
                                }
                            };
                        }
                        return delegate;
                    }
                };
                try {
                    fakeEngine.execute("CREATE TABLE staged_ok (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                    fakeEngine.execute("CREATE TABLE " + deniedTable + " (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");

                    final SecurityContext denySecond = new AllowAllSecurityContext() {
                        @Override
                        public void authorizeInsert(TableToken tableToken) {
                            if (deniedTable.equals(tableToken.getTableName())) {
                                throw CairoException.authorization().put("denied insert on ").put(deniedTable);
                            }
                        }
                    };
                    final LowerCaseCharSequenceObjHashMap<String> failedFeedback = new LowerCaseCharSequenceObjHashMap<>();
                    try (QwpTudCache cache = new QwpTudCache(
                            fakeEngine,
                            true,
                            true,
                            new DefaultColumnTypes(lineConfig),
                            PartitionBy.DAY
                    )) {
                        cache.setFailedSchemaFeedback(failedFeedback);
                        // Insert staged_ok first so map iteration visits it ahead of the denied table.
                        appendOneRow(cache, denySecond, "staged_ok", 10L);
                        appendOneRow(cache, denySecond, deniedTable, 20L);

                        try {
                            cache.commitAll();
                            Assert.fail("expected authorization error [denyIsStaged=" + denyIsStaged + ']');
                        } catch (CairoException ce) {
                            Assert.assertTrue("expected authorization error [denyIsStaged=" + denyIsStaged + "], got: " + ce, ce.isAuthorizationError());
                        } catch (Throwable th) {
                            throw new AssertionError("unexpected throwable [denyIsStaged=" + denyIsStaged + ']', th);
                        }
                        Assert.assertEquals("prepareForStagedCommit must never be entered before all tables are authorized [denyIsStaged=" + denyIsStaged + ']', 0, prepareCalls.get());
                        Assert.assertEquals("no staged table may accept [denyIsStaged=" + denyIsStaged + ']', 0, acceptCalls.get());
                        Assert.assertFalse("zero tables committed [denyIsStaged=" + denyIsStaged + ']', cache.hasCommittedNonDedupInLastBatch());
                        Assert.assertEquals(
                                "failedSchemaFeedback must record denied table [denyIsStaged=" + denyIsStaged + ']',
                                deniedTable,
                                failedFeedback.get(deniedTable)
                        );
                        Assert.assertEquals("failedSchemaFeedback must only record denied table", 1, failedFeedback.size());
                    }

                    drainWalApply(fakeEngine);
                    assertRowCount(fakeEngine, "staged_ok", 0L);
                    assertRowCount(fakeEngine, deniedTable, 0L);
                } finally {
                    fakeEngine.close();
                }
            });
        }
    }

    @Test
    public void testPrepareStagedWritersAuthorizesBeforeDroppedTableRefusal() throws Exception {
        // [Staged_dropped (pre-dropped or dropped during prepare), Wal_deny]:
        // Pass 1 must authorize active buffered tables before Pass 2 reports dropped tables,
        // so an unauthorized client gets SECURITY_ERROR instead of drop-state leakage.
        for (boolean preDropped : new boolean[]{false, true}) {
            assertMemoryLeak(() -> {
                final DefaultTestCairoConfiguration fakeConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath());
                final LineHttpProcessorConfiguration lineConfig =
                        new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(fakeConfig);
                final AtomicInteger prepareCalls = new AtomicInteger();
                final CairoEngine fakeEngine = new CairoEngine(fakeConfig) {
                    @Override
                    public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                        final TableWriterAPI delegate = super.getTableWriterAPI(tableToken, lockReason);
                        if ("staged_dropped".equals(tableToken.getTableName())) {
                            return new StagedDelegateWriter(delegate, new AtomicBoolean(), new AtomicReference<>()) {
                                @Override
                                public TableToken prepareForStagedCommit() {
                                    prepareCalls.incrementAndGet();
                                    throw CairoException.tableDropped(delegate.getTableToken());
                                }
                            };
                        }
                        return delegate;
                    }
                };
                try {
                    fakeEngine.execute("CREATE TABLE staged_dropped (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                    fakeEngine.execute("CREATE TABLE wal_deny (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");

                    final SecurityContext denyWal = new AllowAllSecurityContext() {
                        @Override
                        public void authorizeInsert(TableToken tableToken) {
                            if ("wal_deny".equals(tableToken.getTableName())) {
                                throw CairoException.authorization().put("denied insert on wal_deny");
                            }
                        }
                    };
                    final LowerCaseCharSequenceObjHashMap<String> failedFeedback = new LowerCaseCharSequenceObjHashMap<>();
                    try (QwpTudCache cache = new QwpTudCache(
                            fakeEngine,
                            true,
                            true,
                            new DefaultColumnTypes(lineConfig),
                            PartitionBy.DAY
                    )) {
                        cache.setFailedSchemaFeedback(failedFeedback);
                        final WalTableUpdateDetails droppedTud = appendOneRow(cache, denyWal, "staged_dropped", 10L);
                        appendOneRow(cache, denyWal, "wal_deny", 20L);
                        if (preDropped) {
                            droppedTud.setIsDropped();
                        }

                        try {
                            cache.commitAll();
                            Assert.fail("expected authorization error [preDropped=" + preDropped + ']');
                        } catch (CairoException ce) {
                            Assert.assertTrue("expected authorization error [preDropped=" + preDropped + "], got: " + ce, ce.isAuthorizationError());
                        } catch (Throwable th) {
                            throw new AssertionError("unexpected throwable [preDropped=" + preDropped + ']', th);
                        }
                        Assert.assertEquals("prepareForStagedCommit must not run [preDropped=" + preDropped + ']', 0, prepareCalls.get());
                        Assert.assertEquals("wal_deny", failedFeedback.get("wal_deny"));
                        Assert.assertNull("dropped table must not be reported before auth failure", failedFeedback.get("staged_dropped"));
                    }

                    drainWalApply(fakeEngine);
                    assertRowCount(fakeEngine, "staged_dropped", 0L);
                    assertRowCount(fakeEngine, "wal_deny", 0L);
                } finally {
                    fakeEngine.close();
                }
            });
        }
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

    @Test
    public void testStagedBatchDroppedStagedSiblingAbortsWithoutPartialCommitOrSchemaMismatch() throws Exception {
        // [Staged_ok, Staged_dropped] across prepare, acquire, wait, and stage drops:
        // zero rows committed to Staged_ok, hasCommittedNonDedupInLastBatch()==false (no terminal
        // SCHEMA_MISMATCH escalation), dropped TUD evicted, failedSchemaFeedback recorded.
        for (DropPhase dropPhase : new DropPhase[]{DropPhase.PREPARE, DropPhase.ACQUIRE, DropPhase.WAIT, DropPhase.STAGE}) {
            assertMemoryLeak(() -> {
                final DefaultTestCairoConfiguration fakeConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath());
                final LineHttpProcessorConfiguration lineConfig =
                        new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(fakeConfig);
                final AtomicInteger stagedOkAccepts = new AtomicInteger();
                final AtomicInteger stagedOkFinishes = new AtomicInteger();
                final CairoEngine fakeEngine = new CairoEngine(fakeConfig) {
                    @Override
                    public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                        final TableWriterAPI delegate = super.getTableWriterAPI(tableToken, lockReason);
                        if ("staged_ok".equals(tableToken.getTableName())) {
                            return new ScriptedStagedWriter(delegate, DropPhase.NONE, stagedOkAccepts, stagedOkFinishes, null);
                        }
                        if ("staged_dropped".equals(tableToken.getTableName())) {
                            return new ScriptedStagedWriter(delegate, dropPhase, new AtomicInteger(), new AtomicInteger(), null);
                        }
                        return delegate;
                    }
                };
                try {
                    fakeEngine.execute("CREATE TABLE staged_ok (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                    fakeEngine.execute("CREATE TABLE staged_dropped (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");

                    final LowerCaseCharSequenceObjHashMap<String> failedFeedback = new LowerCaseCharSequenceObjHashMap<>();
                    try (QwpTudCache cache = new QwpTudCache(
                            fakeEngine,
                            true,
                            true,
                            new DefaultColumnTypes(lineConfig),
                            PartitionBy.DAY
                    )) {
                        cache.setFailedSchemaFeedback(failedFeedback);
                        appendOneRow(cache, "staged_ok", 10L);
                        appendOneRow(cache, "staged_dropped", 20L);

                        final CairoException ce = assertCommitAllThrowsDropped(cache, "staged_dropped", "phase=" + dropPhase);
                        Assert.assertFalse("dropped-table refusal must be non-critical [phase=" + dropPhase + ']', ce.isCritical());
                        Assert.assertEquals("staged_ok must not accept [phase=" + dropPhase + ']', 0, stagedOkAccepts.get());
                        Assert.assertFalse(
                                "zero tables committed so non-dedup latch must be false [phase=" + dropPhase + ']',
                                cache.hasCommittedNonDedupInLastBatch()
                        );
                        Assert.assertEquals(
                                "must remain retriable NOT_ACCEPTING_WRITES, not terminal SCHEMA_MISMATCH [phase=" + dropPhase + ']',
                                QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES,
                                QwpIngressProcessorState.resolveCommitErrorStatus(
                                        QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES,
                                        false,
                                        cache.hasCommittedNonDedupInLastBatch()
                                )
                        );
                        Assert.assertNull(
                                "dropped TUD must be evicted [phase=" + dropPhase + ']',
                                cache.getCachedTableUpdateDetails(new Utf8String("staged_dropped"))
                        );
                        Assert.assertEquals(
                                "failedSchemaFeedback must record dropped table [phase=" + dropPhase + ']',
                                "staged_dropped",
                                failedFeedback.get("staged_dropped")
                        );
                        if (dropPhase != DropPhase.PREPARE) {
                            Assert.assertEquals("staged_ok must run finishStagedCommit rollback [phase=" + dropPhase + ']', 1, stagedOkFinishes.get());
                        }
                    }

                    // Also verify end-to-end through QwpIngressProcessorState (deferred frame 1 + closing frame 2):
                    // must NOT escalate to terminal SCHEMA_MISMATCH.
                    stagedOkAccepts.set(0);
                    final QwpIngressProcessorState state = new QwpIngressProcessorState(1024, 4096, fakeEngine, lineConfig);
                    try {
                        state.of(1, AllowAllSecurityContext.INSTANCE);
                        final byte[] deferredOk = oneRowMessage("staged_ok");
                        deferredOk[5] |= QwpConstants.FLAG_DEFER_COMMIT;
                        Assert.assertFalse(driveBatch(state, deferredOk));
                        Assert.assertTrue("deferred frame must succeed [phase=" + dropPhase + ']', state.isOk());
                        state.clearMessageState();

                        Assert.assertFalse(driveBatch(state, oneRowMessage("staged_dropped")));
                        Assert.assertFalse("batch must be refused [phase=" + dropPhase + ']', state.isOk());
                        Assert.assertEquals(
                                "QwpIngressProcessorState must answer retriable NOT_ACCEPTING_WRITES, not SCHEMA_MISMATCH [phase=" + dropPhase + ']',
                                QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES,
                                state.getStatus()
                        );
                        TestUtils.assertContains(state.getErrorText(), "dropped table discarded buffered rows, cannot acknowledge: staged_dropped");
                        Assert.assertEquals("staged_ok must not accept via state [phase=" + dropPhase + ']', 0, stagedOkAccepts.get());
                    } finally {
                        state.onDisconnected();
                        state.close();
                    }

                    drainWalApply(fakeEngine);
                    assertRowCount(fakeEngine, "staged_ok", 0L);
                    assertRowCount(fakeEngine, "staged_dropped", 0L);
                } finally {
                    fakeEngine.close();
                }
            });
        }
    }

    @Test
    public void testStagedBatchDroppedWalSiblingAbortsBeforeAcceptingStaged() throws Exception {
        // [Staged_ok, Wal_dropped]: test (a) dropped before commitAll, (b) dropped concurrently
        // during stagePreparedCommit so commitNonStagedWritersUnderFence hits isTableDropped(),
        // (c) [Wal_ok, Wal_dropped, Staged_ok] dropped before commitAll, and
        // (d) pre-dropped TUD with buffered rows.
        for (int scenario = 0; scenario < 4; scenario++) {
            final int mode = scenario;
            assertMemoryLeak(() -> {
                final DefaultTestCairoConfiguration fakeConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath());
                final LineHttpProcessorConfiguration lineConfig =
                        new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(fakeConfig);
                final AtomicInteger stagedOkAccepts = new AtomicInteger();
                final AtomicInteger stagedOkFinishes = new AtomicInteger();
                final AtomicReference<CairoEngine> engineRef = new AtomicReference<>();
                final Runnable onStageHook = mode == 1
                        ? () -> {
                            try {
                                engineRef.get().execute("DROP TABLE wal_dropped");
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        }
                        : null;
                final CairoEngine fakeEngine = new CairoEngine(fakeConfig) {
                    @Override
                    public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                        final TableWriterAPI delegate = super.getTableWriterAPI(tableToken, lockReason);
                        if ("staged_ok".equals(tableToken.getTableName())) {
                            return new ScriptedStagedWriter(delegate, DropPhase.NONE, stagedOkAccepts, stagedOkFinishes, onStageHook);
                        }
                        return delegate;
                    }
                };
                engineRef.set(fakeEngine);
                try {
                    fakeEngine.execute("CREATE TABLE staged_ok (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                    fakeEngine.execute("CREATE TABLE wal_dropped (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                    if (mode == 2) {
                        fakeEngine.execute("CREATE TABLE wal_ok (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                    }

                    final LowerCaseCharSequenceObjHashMap<String> failedFeedback = new LowerCaseCharSequenceObjHashMap<>();
                    try (QwpTudCache cache = new QwpTudCache(
                            fakeEngine,
                            true,
                            true,
                            new DefaultColumnTypes(lineConfig),
                            PartitionBy.DAY
                    )) {
                        cache.setFailedSchemaFeedback(failedFeedback);
                        if (mode == 2) {
                            appendOneRow(cache, "wal_ok", 1L);
                        }
                        appendOneRow(cache, "staged_ok", 2L);
                        final WalTableUpdateDetails walDroppedTud = appendOneRow(cache, "wal_dropped", 3L);

                        if (mode == 0 || mode == 2) {
                            fakeEngine.execute("DROP TABLE wal_dropped");
                        } else if (mode == 3) {
                            walDroppedTud.setIsDropped();
                        }

                        final CairoException ce = assertCommitAllThrowsDropped(cache, "wal_dropped", "mode=" + mode);
                        Assert.assertFalse("must be non-critical [mode=" + mode + ']', ce.isCritical());
                        Assert.assertEquals("staged_ok must not accept [mode=" + mode + ']', 0, stagedOkAccepts.get());
                        Assert.assertFalse(
                                "non-dedup latch must stay false when 0 tables committed [mode=" + mode + ']',
                                cache.hasCommittedNonDedupInLastBatch()
                        );
                        Assert.assertNull(
                                "wal_dropped TUD must be evicted [mode=" + mode + ']',
                                cache.getCachedTableUpdateDetails(new Utf8String("wal_dropped"))
                        );
                        Assert.assertEquals(
                                "failedSchemaFeedback must record wal_dropped [mode=" + mode + ']',
                                "wal_dropped",
                                failedFeedback.get("wal_dropped")
                        );
                        if (mode == 1) {
                            Assert.assertEquals("staged_ok must be rolled back via finishStagedCommit", 1, stagedOkFinishes.get());
                        }
                    }

                    drainWalApply(fakeEngine);
                    assertRowCount(fakeEngine, "staged_ok", 0L);
                    if (mode == 2) {
                        assertRowCount(fakeEngine, "wal_ok", 0L);
                    }
                } finally {
                    fakeEngine.close();
                }
            });
        }
    }

    @Test
    public void testStagedBatchWalSiblingNotCommittedWhenStagedTableDropped() throws Exception {
        // [Wal_ok, Staged_dropped] across prepare (stagedBatch.size()==0 path), acquire, wait,
        // and stage drops: zero rows committed to Wal_ok (no 2x duplication on retry), dropped TUD evicted.
        for (DropPhase dropPhase : new DropPhase[]{DropPhase.PREPARE, DropPhase.ACQUIRE, DropPhase.WAIT, DropPhase.STAGE}) {
            assertMemoryLeak(() -> {
                final DefaultTestCairoConfiguration fakeConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath());
                final LineHttpProcessorConfiguration lineConfig =
                        new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(fakeConfig);
                final CairoEngine fakeEngine = new CairoEngine(fakeConfig) {
                    @Override
                    public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                        final TableWriterAPI delegate = super.getTableWriterAPI(tableToken, lockReason);
                        if ("staged_dropped".equals(tableToken.getTableName())) {
                            return new ScriptedStagedWriter(delegate, dropPhase, new AtomicInteger(), new AtomicInteger(), null);
                        }
                        return delegate;
                    }
                };
                try {
                    fakeEngine.execute("CREATE TABLE wal_ok (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                    fakeEngine.execute("CREATE TABLE staged_dropped (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");

                    final LowerCaseCharSequenceObjHashMap<String> failedFeedback = new LowerCaseCharSequenceObjHashMap<>();
                    try (QwpTudCache cache = new QwpTudCache(
                            fakeEngine,
                            true,
                            true,
                            new DefaultColumnTypes(lineConfig),
                            PartitionBy.DAY
                    )) {
                        cache.setFailedSchemaFeedback(failedFeedback);
                        appendOneRow(cache, "wal_ok", 100L);
                        appendOneRow(cache, "staged_dropped", 200L);

                        final CairoException ce = assertCommitAllThrowsDropped(cache, "staged_dropped", "phase=" + dropPhase);
                        Assert.assertFalse("must be non-critical [phase=" + dropPhase + ']', ce.isCritical());
                        Assert.assertFalse(
                                "non-dedup latch must be false [phase=" + dropPhase + ']',
                                cache.hasCommittedNonDedupInLastBatch()
                        );
                        Assert.assertNull(
                                "staged_dropped TUD must be evicted [phase=" + dropPhase + ']',
                                cache.getCachedTableUpdateDetails(new Utf8String("staged_dropped"))
                        );
                        Assert.assertEquals(
                                "failedSchemaFeedback must record staged_dropped [phase=" + dropPhase + ']',
                                "staged_dropped",
                                failedFeedback.get("staged_dropped")
                        );
                    }

                    drainWalApply(fakeEngine);
                    assertRowCount(fakeEngine, "wal_ok", 0L);
                    assertRowCount(fakeEngine, "staged_dropped", 0L);
                } finally {
                    fakeEngine.close();
                }
            });
        }
    }

    @Test
    public void testStagedBatchZeroBufferedRowDroppedTableDoesNotFailHealthySiblings() throws Exception {
        // Zero-buffered-row dropped tables (isFirstRow()==true, e.g. after an earlier commit or
        // max-uncommitted-rows threshold commit) must preserve commitAllSinglePass semantics:
        // healthy staged + WAL siblings still commit cleanly, pre-dropped zero-row entries are
        // evicted without recording failedSchemaFeedback or failing the commit.
        assertMemoryLeak(() -> {
            final DefaultTestCairoConfiguration fakeConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath());
            final LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(fakeConfig);
            final AtomicBoolean dropZeroStaged = new AtomicBoolean(false);
            final CairoEngine fakeEngine = new CairoEngine(fakeConfig) {
                @Override
                public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                    final TableWriterAPI delegate = super.getTableWriterAPI(tableToken, lockReason);
                    if ("staged_ok".equals(tableToken.getTableName())) {
                        return new ScriptedStagedWriter(delegate, DropPhase.NONE, new AtomicInteger(), new AtomicInteger(), null);
                    }
                    if ("zero_dropped_staged".equals(tableToken.getTableName())) {
                        return new ScriptedStagedWriter(delegate, DropPhase.NONE, new AtomicInteger(), new AtomicInteger(), null) {
                            @Override
                            public TableToken prepareForStagedCommit() {
                                if (dropZeroStaged.get()) {
                                    throw CairoException.tableDropped(delegate.getTableToken());
                                }
                                return super.prepareForStagedCommit();
                            }
                        };
                    }
                    return delegate;
                }
            };
            try {
                fakeEngine.execute("CREATE TABLE staged_ok (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                fakeEngine.execute("CREATE TABLE wal_ok (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                fakeEngine.execute("CREATE TABLE zero_dropped_wal (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                fakeEngine.execute("CREATE TABLE zero_dropped_staged (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                fakeEngine.execute("CREATE TABLE zero_pre_dropped (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");

                final LowerCaseCharSequenceObjHashMap<String> failedFeedback = new LowerCaseCharSequenceObjHashMap<>();
                try (QwpTudCache cache = new QwpTudCache(
                        fakeEngine,
                        true,
                        true,
                        new DefaultColumnTypes(lineConfig),
                        PartitionBy.DAY
                )) {
                    cache.setFailedSchemaFeedback(failedFeedback);

                    // Flush initial rows so the three zero-row tables remain cached with isFirstRow()==true.
                    appendOneRow(cache, "zero_dropped_wal", 1L);
                    appendOneRow(cache, "zero_dropped_staged", 2L);
                    final WalTableUpdateDetails preDroppedTud = appendOneRow(cache, "zero_pre_dropped", 3L);
                    try {
                        cache.commitAll();
                    } catch (Throwable th) {
                        throw new AssertionError("initial commit must succeed", th);
                    }
                    Assert.assertTrue(cache.getCachedTableUpdateDetails(new Utf8String("zero_dropped_wal")).isFirstRow());
                    Assert.assertTrue(cache.getCachedTableUpdateDetails(new Utf8String("zero_dropped_staged")).isFirstRow());
                    Assert.assertTrue(preDroppedTud.isFirstRow());

                    // Drop those tables while they have 0 buffered rows.
                    fakeEngine.execute("DROP TABLE zero_dropped_wal");
                    dropZeroStaged.set(true);
                    preDroppedTud.setIsDropped();

                    // Buffer rows only for healthy staged_ok and wal_ok, then commitAll().
                    appendOneRow(cache, "staged_ok", 10L);
                    appendOneRow(cache, "wal_ok", 20L);
                    try {
                        cache.commitAll();
                    } catch (Throwable th) {
                        throw new AssertionError("zero-buffered-row dropped tables must not fail healthy commit", th);
                    }

                    Assert.assertEquals("zero-buffered-row dropped tables must not record failedSchemaFeedback", 0, failedFeedback.size());
                    Assert.assertNull(
                            "pre-dropped zero-row entry must be evicted cleanly",
                            cache.getCachedTableUpdateDetails(new Utf8String("zero_pre_dropped"))
                    );
                }

                drainWalApply(fakeEngine);
                assertRowCount(fakeEngine, "staged_ok", 1L);
                assertRowCount(fakeEngine, "wal_ok", 1L);
            } finally {
                fakeEngine.close();
            }
        });
    }

    @Test
    public void testStagedBatchPostAcceptDropStopsRemainingSiblingsAndLatchesNonDedup() throws Exception {
        // If staged_0 (lower tableId) genuinely accepts in acceptAll and staged_1 throws tableDropped
        // in acceptAll (before crossing acceptance), staged_2 must NOT accept, staged_1 must be evicted,
        // and hasCommittedNonDedupInLastBatch() must truthfully return true because staged_0 committed.
        assertMemoryLeak(() -> {
            final DefaultTestCairoConfiguration fakeConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath());
            final LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(fakeConfig);
            final AtomicInteger staged0Accepts = new AtomicInteger();
            final AtomicInteger staged2Accepts = new AtomicInteger();
            final CairoEngine fakeEngine = new CairoEngine(fakeConfig) {
                @Override
                public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                    final TableWriterAPI delegate = super.getTableWriterAPI(tableToken, lockReason);
                    return switch (tableToken.getTableName()) {
                        case "staged_0" -> new ScriptedStagedWriter(delegate, DropPhase.NONE, staged0Accepts, new AtomicInteger(), null);
                        case "staged_1" -> new ScriptedStagedWriter(delegate, DropPhase.ACCEPT, new AtomicInteger(), new AtomicInteger(), null);
                        case "staged_2" -> new ScriptedStagedWriter(delegate, DropPhase.NONE, staged2Accepts, new AtomicInteger(), null);
                        default -> delegate;
                    };
                }
            };
            try {
                fakeEngine.execute("CREATE TABLE staged_0 (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                fakeEngine.execute("CREATE TABLE staged_1 (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                fakeEngine.execute("CREATE TABLE staged_2 (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");

                final LowerCaseCharSequenceObjHashMap<String> failedFeedback = new LowerCaseCharSequenceObjHashMap<>();
                try (QwpTudCache cache = new QwpTudCache(
                        fakeEngine,
                        true,
                        true,
                        new DefaultColumnTypes(lineConfig),
                        PartitionBy.DAY
                )) {
                    cache.setFailedSchemaFeedback(failedFeedback);
                    appendOneRow(cache, "staged_0", 1L);
                    appendOneRow(cache, "staged_1", 2L);
                    appendOneRow(cache, "staged_2", 3L);

                    final CairoException ce = assertCommitAllThrowsDropped(cache, "staged_1", "post-accept");
                    Assert.assertFalse(ce.isCritical());
                    Assert.assertEquals("staged_0 accepted before staged_1 failed", 1, staged0Accepts.get());
                    Assert.assertEquals("staged_2 must NOT accept after staged_1 dropped", 0, staged2Accepts.get());
                    Assert.assertTrue(
                            "hasCommittedNonDedupInLastBatch must be true because staged_0 genuinely accepted",
                            cache.hasCommittedNonDedupInLastBatch()
                    );
                    Assert.assertNull(
                            "staged_1 must be evicted",
                            cache.getCachedTableUpdateDetails(new Utf8String("staged_1"))
                    );
                    Assert.assertEquals("staged_1", failedFeedback.get("staged_1"));
                }

                drainWalApply(fakeEngine);
                assertRowCount(fakeEngine, "staged_0", 1L);
                assertRowCount(fakeEngine, "staged_1", 0L);
                assertRowCount(fakeEngine, "staged_2", 0L);
            } finally {
                fakeEngine.close();
            }
        });
    }

    @Test
    public void testCommitBatchResetsCommittedNonDedupLatch() throws Exception {
        assertMemoryLeak(() -> {
            final DefaultTestCairoConfiguration fakeConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath());
            final LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(fakeConfig);
            final AtomicBoolean acceptedStaged = new AtomicBoolean(false);
            final CairoEngine fakeEngine = new CairoEngine(fakeConfig) {
                @Override
                public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                    final TableWriterAPI delegate = super.getTableWriterAPI(tableToken, lockReason);
                    if (tableToken.getTableName().startsWith("staged_latch_")) {
                        return new StagedDelegateWriter(delegate, acceptedStaged, new AtomicReference<>());
                    }
                    return delegate;
                }
            };
            try {
                fakeEngine.execute("CREATE TABLE staged_latch_1 (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                fakeEngine.execute("CREATE TABLE staged_latch_2 (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                fakeEngine.execute("CREATE TABLE wal_ok (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                fakeEngine.execute("CREATE TABLE wal_drop (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");

                try (QwpTudCache cache = new QwpTudCache(
                        fakeEngine,
                        true,
                        true,
                        new DefaultColumnTypes(lineConfig),
                        PartitionBy.DAY
                )) {
                    // 1. Latch committedTablesInLastBatch via a commit-pass eviction of an accepted staged writer.
                    final WalTableUpdateDetails staged1 = appendOneRow(cache, "staged_latch_1", 1L);
                    acceptedStaged.set(true);
                    staged1.setIsDropped();
                    assertCommitAllThrowsDropped(cache, "staged_latch_1", "seed-latch-1");
                    Assert.assertTrue("precondition: commit-pass eviction latched non-dedup table", cache.hasCommittedNonDedupInLastBatch());

                    // 2. Clean commitBatch() must reset committedTablesInLastBatch so no stale latch leaks.
                    final WalTableUpdateDetails walOk = appendOneRow(cache, "wal_ok", 10L);
                    final Lock roleReadLock = fakeEngine.getRoleSwitchReadLock();
                    roleReadLock.lock();
                    try {
                        cache.commitBatch(walOk, null);
                    } catch (Throwable th) {
                        throw new AssertionError("clean commitBatch must succeed", th);
                    } finally {
                        roleReadLock.unlock();
                    }
                    Assert.assertFalse("commitBatch clean success must reset non-dedup latch", cache.hasCommittedNonDedupInLastBatch());

                    // 3. Re-seed latch, then verify a failing commitBatch() also resets stale latch before throwing.
                    final WalTableUpdateDetails staged2 = appendOneRow(cache, "staged_latch_2", 2L);
                    staged2.setIsDropped();
                    assertCommitAllThrowsDropped(cache, "staged_latch_2", "seed-latch-2");
                    Assert.assertTrue("precondition: second commit-pass eviction latched non-dedup table", cache.hasCommittedNonDedupInLastBatch());

                    final WalTableUpdateDetails walDrop = appendOneRow(cache, "wal_drop", 20L);
                    fakeEngine.execute("DROP TABLE wal_drop");
                    roleReadLock.lock();
                    try {
                        cache.commitBatch(walDrop, null);
                        Assert.fail("expected dropped-table exception from commitBatch");
                    } catch (CairoException ce) {
                        TestUtils.assertContains(ce.getFlyweightMessage(), "dropped table discarded buffered rows, cannot acknowledge: wal_drop");
                    } catch (Throwable th) {
                        throw new AssertionError("unexpected throwable from commitBatch", th);
                    } finally {
                        roleReadLock.unlock();
                    }
                    Assert.assertFalse("failing commitBatch must not carry stale non-dedup latch", cache.hasCommittedNonDedupInLastBatch());
                }

                drainWalApply(fakeEngine);
                assertRowCount(fakeEngine, "wal_ok", 1L);
            } finally {
                fakeEngine.close();
            }
        });
    }

    @Test
    public void testCommitIfMaxUncommittedRowsReachedLatchesCommittedNonDedup() throws Exception {
        // commitIfMaxUncommittedRowsReached() must latch a non-DEDUP StagedTableWriter that
        // commits at the row cap so a later table's drop or failure in the same pass keeps
        // hasCommittedNonDedupInLastBatch() == true; a clean pass resets the latch and a
        // DEDUP-only staged cap commit does not trigger non-DEDUP escalation.
        for (int mode = 0; mode < 2; mode++) {
            final boolean preDropped = mode == 0;
            assertMemoryLeak(() -> {
                final DefaultTestCairoConfiguration fakeConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath());
                final LineHttpProcessorConfiguration lineConfig =
                        new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(fakeConfig);
                final CairoEngine fakeEngine = new CairoEngine(fakeConfig) {
                    @Override
                    public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                        final TableWriterAPI delegate = super.getTableWriterAPI(tableToken, lockReason);
                        if (tableToken.getTableName().startsWith("staged_")) {
                            return new StagedDelegateWriter(delegate, new AtomicBoolean(false), new AtomicReference<>());
                        }
                        return delegate;
                    }
                };
                try {
                    fakeEngine.execute("CREATE TABLE staged_0 (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                    fakeEngine.execute("CREATE TABLE wal_1 (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                    fakeEngine.execute("CREATE TABLE staged_dedup (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL DEDUP UPSERT KEYS(timestamp)");
                    fakeEngine.execute("CREATE TABLE wal_2 (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                    fakeEngine.execute("CREATE TABLE staged_clean (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                    fakeEngine.execute("CREATE TABLE wal_clean (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");

                    final SecurityContext failWal1OnCommit = new AllowAllSecurityContext() {
                        @Override
                        public void authorizeInsert(TableToken tableToken) {
                            if (!preDropped && "wal_1".equals(tableToken.getTableName())) {
                                throw EntryUnavailableException.instance("wal_1 commit busy");
                            }
                        }
                    };

                    // 1. Non-DEDUP staged_0 commits at cap=1 before wal_1 drops or fails -> latch stays true.
                    try (QwpTudCache cache = new QwpTudCache(
                            fakeEngine,
                            true,
                            true,
                            new DefaultColumnTypes(lineConfig),
                            PartitionBy.DAY,
                            -1L,
                            1L
                    )) {
                        appendOneRow(cache, failWal1OnCommit, "staged_0", 10L);
                        final WalTableUpdateDetails wal1 = appendOneRow(cache, failWal1OnCommit, "wal_1", 20L);
                        if (preDropped) {
                            wal1.setIsDropped();
                        }

                        try {
                            cache.commitIfMaxUncommittedRowsReached(null);
                            Assert.fail("expected commitIfMaxUncommittedRowsReached failure [preDropped=" + preDropped + ']');
                        } catch (EntryUnavailableException ex) {
                            Assert.assertFalse("unexpected EntryUnavailableException on preDropped mode", preDropped);
                        } catch (CairoException ce) {
                            Assert.assertTrue("expected preDropped mode, got: " + ce, preDropped);
                            TestUtils.assertContains(ce.getFlyweightMessage(), "dropped table discarded buffered rows, cannot acknowledge: wal_1");
                        } catch (Throwable th) {
                            throw new AssertionError("unexpected throwable [preDropped=" + preDropped + ']', th);
                        }

                        Assert.assertTrue(
                                "staged_0 committed at cap before wal_1 failed [preDropped=" + preDropped + ']',
                                cache.getCachedTableUpdateDetails(new Utf8String("staged_0")).isFirstRow()
                        );
                        Assert.assertTrue(
                                "commitIfMaxUncommittedRowsReached must latch non-DEDUP cap commit [preDropped=" + preDropped + ']',
                                cache.hasCommittedNonDedupInLastBatch()
                        );
                        Assert.assertEquals(
                                "retriable failure after non-DEDUP cap commit must escalate to SCHEMA_MISMATCH [preDropped=" + preDropped + ']',
                                QwpIngressProcessorState.Status.SCHEMA_MISMATCH,
                                QwpIngressProcessorState.resolveCommitErrorStatus(
                                        QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES,
                                        false,
                                        cache.hasCommittedNonDedupInLastBatch()
                                )
                        );
                    }

                    // 2. DEDUP staged_dedup commits at cap=1 before wal_2 drops -> stays retriable (latch false).
                    try (QwpTudCache cache = new QwpTudCache(
                            fakeEngine,
                            true,
                            true,
                            new DefaultColumnTypes(lineConfig),
                            PartitionBy.DAY,
                            -1L,
                            1L
                    )) {
                        appendOneRow(cache, "staged_dedup", 30L);
                        final WalTableUpdateDetails wal2 = appendOneRow(cache, "wal_2", 40L);
                        wal2.setIsDropped();
                        try {
                            cache.commitIfMaxUncommittedRowsReached(null);
                            Assert.fail("expected dropped-table exception for wal_2");
                        } catch (CairoException ce) {
                            TestUtils.assertContains(ce.getFlyweightMessage(), "dropped table discarded buffered rows, cannot acknowledge: wal_2");
                        } catch (Throwable th) {
                            throw new AssertionError("unexpected throwable for wal_2", th);
                        }
                        Assert.assertFalse(
                                "DEDUP-only cap commit must not latch non-DEDUP escalation",
                                cache.hasCommittedNonDedupInLastBatch()
                        );
                    }

                    // 3. Clean cap-commit pass must clear the latch on exit.
                    try (QwpTudCache cache = new QwpTudCache(
                            fakeEngine,
                            true,
                            true,
                            new DefaultColumnTypes(lineConfig),
                            PartitionBy.DAY,
                            -1L,
                            1L
                    )) {
                        appendOneRow(cache, "staged_clean", 50L);
                        appendOneRow(cache, "wal_clean", 60L);
                        try {
                            Assert.assertFalse("all tables committed at cap", cache.commitIfMaxUncommittedRowsReached(null));
                        } catch (Throwable th) {
                            throw new AssertionError("clean cap commit must succeed", th);
                        }
                        Assert.assertFalse(
                                "clean commitIfMaxUncommittedRowsReached pass must reset latch",
                                cache.hasCommittedNonDedupInLastBatch()
                        );
                    }

                    drainWalApply(fakeEngine);
                    assertRowCount(fakeEngine, "staged_0", 1L);
                    assertRowCount(fakeEngine, "wal_1", 0L);
                    assertRowCount(fakeEngine, "staged_dedup", 1L);
                    assertRowCount(fakeEngine, "wal_2", 0L);
                    assertRowCount(fakeEngine, "staged_clean", 1L);
                    assertRowCount(fakeEngine, "wal_clean", 1L);
                } finally {
                    fakeEngine.close();
                }
            });
        }
    }

    @Test
    public void testCommitPassEvictionStillLatchesCommittedNonDedup() throws Exception {
        // Evicting a dropped StagedTableWriter with hasAcceptedStagedCommit()==true inside a commit pass
        // (single-pass commitAll, multi-table commitAll via evictDroppedStagedTuds, and
        // commitIfMaxUncommittedRowsReached) must still latch hasCommittedNonDedupInLastBatch()==true.
        assertMemoryLeak(() -> {
            final DefaultTestCairoConfiguration fakeConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath());
            final LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(fakeConfig);
            final AtomicBoolean acceptedStaged = new AtomicBoolean(true);
            final CairoEngine fakeEngine = new CairoEngine(fakeConfig) {
                @Override
                public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                    final TableWriterAPI delegate = super.getTableWriterAPI(tableToken, lockReason);
                    if (tableToken.getTableName().startsWith("staged_")) {
                        return new StagedDelegateWriter(delegate, acceptedStaged, new AtomicReference<>());
                    }
                    return delegate;
                }
            };
            try {
                fakeEngine.execute("CREATE TABLE staged_single (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                fakeEngine.execute("CREATE TABLE staged_multi (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                fakeEngine.execute("CREATE TABLE staged_cap (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                fakeEngine.execute("CREATE TABLE wal_sibling (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");

                // 1. commitAll() single-pass eviction
                try (QwpTudCache cache = new QwpTudCache(
                        fakeEngine,
                        true,
                        true,
                        new DefaultColumnTypes(lineConfig),
                        PartitionBy.DAY
                )) {
                    final WalTableUpdateDetails tud = appendOneRow(cache, "staged_single", 1L);
                    tud.setIsDropped();
                    assertCommitAllThrowsDropped(cache, "staged_single", "single-pass");
                    Assert.assertNull(cache.getCachedTableUpdateDetails(new Utf8String("staged_single")));
                    Assert.assertTrue(
                            "single-pass commitAll eviction must latch accepted staged writer",
                            cache.hasCommittedNonDedupInLastBatch()
                    );
                }

                // 2. commitAll() multi-table eviction via evictDroppedStagedTuds()
                try (QwpTudCache cache = new QwpTudCache(
                        fakeEngine,
                        true,
                        true,
                        new DefaultColumnTypes(lineConfig),
                        PartitionBy.DAY
                )) {
                    final WalTableUpdateDetails stagedTud = appendOneRow(cache, "staged_multi", 2L);
                    appendOneRow(cache, "wal_sibling", 3L);
                    stagedTud.setIsDropped();
                    assertCommitAllThrowsDropped(cache, "staged_multi", "multi-table");
                    Assert.assertNull(cache.getCachedTableUpdateDetails(new Utf8String("staged_multi")));
                    Assert.assertTrue(
                            "multi-table commitAll eviction must latch accepted staged writer",
                            cache.hasCommittedNonDedupInLastBatch()
                    );
                }

                // 3. commitIfMaxUncommittedRowsReached() eviction
                try (QwpTudCache cache = new QwpTudCache(
                        fakeEngine,
                        true,
                        true,
                        new DefaultColumnTypes(lineConfig),
                        PartitionBy.DAY
                )) {
                    final WalTableUpdateDetails tud = appendOneRow(cache, "staged_cap", 4L);
                    tud.setIsDropped();
                    try {
                        cache.commitIfMaxUncommittedRowsReached(null);
                        Assert.fail("expected dropped-table exception from commitIfMaxUncommittedRowsReached");
                    } catch (CairoException ce) {
                        TestUtils.assertContains(ce.getFlyweightMessage(), "dropped table discarded buffered rows, cannot acknowledge: staged_cap");
                    } catch (Throwable th) {
                        throw new AssertionError("unexpected throwable from commitIfMaxUncommittedRowsReached", th);
                    }
                    Assert.assertNull(cache.getCachedTableUpdateDetails(new Utf8String("staged_cap")));
                    Assert.assertTrue(
                            "commitIfMaxUncommittedRowsReached eviction must latch accepted staged writer",
                            cache.hasCommittedNonDedupInLastBatch()
                    );
                }
            } finally {
                fakeEngine.close();
            }
        });
    }

    @Test
    public void testNonCommitEvictionDoesNotLatchCommittedNonDedup() throws Exception {
        // Removing a cached StagedTableWriter with hasAcceptedStagedCommit()==true outside a commit
        // pass -- via evictStaleTud() or getTableUpdateDetails()'s distressed-writer eviction --
        // must not poison hasCommittedNonDedupInLastBatch().
        assertMemoryLeak(() -> {
            final DefaultTestCairoConfiguration fakeConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath());
            final LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(fakeConfig);
            final AtomicBoolean acceptedStaged = new AtomicBoolean(false);
            final AtomicBoolean writerDistressed = new AtomicBoolean(false);
            final CairoEngine fakeEngine = new CairoEngine(fakeConfig) {
                @Override
                public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                    final TableWriterAPI delegate = super.getTableWriterAPI(tableToken, lockReason);
                    if ("staged_stale".equals(tableToken.getTableName())) {
                        return new StagedDelegateWriter(delegate, acceptedStaged, new AtomicReference<>());
                    }
                    if ("staged_distressed".equals(tableToken.getTableName())) {
                        return new StagedDelegateWriter(delegate, acceptedStaged, new AtomicReference<>()) {
                            @Override
                            public boolean isDistressed() {
                                return writerDistressed.get();
                            }
                        };
                    }
                    return delegate;
                }
            };
            try {
                fakeEngine.execute("CREATE TABLE staged_stale (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                fakeEngine.execute("CREATE TABLE staged_distressed (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");

                // 1. evictStaleTud() after DROP TABLE + getTableUpdateDetails()
                try (QwpTudCache cache = new QwpTudCache(
                        fakeEngine,
                        false,
                        false,
                        new DefaultColumnTypes(lineConfig),
                        PartitionBy.DAY
                )) {
                    final WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                            AllowAllSecurityContext.INSTANCE,
                            new Utf8String("staged_stale"),
                            null,
                            null,
                            16
                    );
                    Assert.assertNotNull(tud);
                    acceptedStaged.set(true);
                    fakeEngine.execute("DROP TABLE staged_stale");

                    Assert.assertNull(
                            "dropped table lookup with autoCreate=false must evict stale TUD and return null",
                            cache.getTableUpdateDetails(
                                    AllowAllSecurityContext.INSTANCE,
                                    new Utf8String("staged_stale"),
                                    null,
                                    null,
                                    16
                            )
                    );
                    Assert.assertNull(cache.getCachedTableUpdateDetails(new Utf8String("staged_stale")));
                    Assert.assertFalse(
                            "evictStaleTud outside commit pass must not poison hasCommittedNonDedupInLastBatch",
                            cache.hasCommittedNonDedupInLastBatch()
                    );
                }

                // 2. getTableUpdateDetails() distressed-writer eviction
                acceptedStaged.set(false);
                writerDistressed.set(false);
                try (QwpTudCache cache = new QwpTudCache(
                        fakeEngine,
                        false,
                        false,
                        new DefaultColumnTypes(lineConfig),
                        PartitionBy.DAY
                )) {
                    final WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                            AllowAllSecurityContext.INSTANCE,
                            new Utf8String("staged_distressed"),
                            null,
                            null,
                            16
                    );
                    Assert.assertNotNull(tud);
                    acceptedStaged.set(true);
                    writerDistressed.set(true);

                    try {
                        cache.getTableUpdateDetails(
                                AllowAllSecurityContext.INSTANCE,
                                new Utf8String("staged_distressed"),
                                null,
                                null,
                                16
                        );
                        Assert.fail("expected distressed-writer CairoException");
                    } catch (CairoException ce) {
                        TestUtils.assertContains(ce.getFlyweightMessage(), "table writer is distressed");
                    }
                    Assert.assertNull(cache.getCachedTableUpdateDetails(new Utf8String("staged_distressed")));
                    Assert.assertFalse(
                            "distressed lookup eviction outside commit pass must not poison hasCommittedNonDedupInLastBatch",
                            cache.hasCommittedNonDedupInLastBatch()
                    );
                }
            } finally {
                fakeEngine.close();
            }
        });
    }

    @Test
    public void testReleaseIdleWritersDoesNotLatchCommittedNonDedup() throws Exception {
        // releaseIdleWriters() evicts idle writers outside any commit pass; an idle StagedTableWriter
        // reporting hasAcceptedStagedCommit()==true must not poison hasCommittedNonDedupInLastBatch().
        assertMemoryLeak(() -> {
            final DefaultTestCairoConfiguration fakeConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath());
            final LineHttpProcessorConfiguration lineConfig =
                    new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(fakeConfig);
            final AtomicBoolean acceptedStaged = new AtomicBoolean(false);
            final CairoEngine fakeEngine = new CairoEngine(fakeConfig) {
                @Override
                public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                    final TableWriterAPI delegate = super.getTableWriterAPI(tableToken, lockReason);
                    if ("staged_idle".equals(tableToken.getTableName())) {
                        return new StagedDelegateWriter(delegate, acceptedStaged, new AtomicReference<>());
                    }
                    return delegate;
                }
            };
            try {
                fakeEngine.execute("CREATE TABLE staged_idle (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");
                fakeEngine.execute("CREATE TABLE wal_active (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");

                try (QwpTudCache cache = new QwpTudCache(
                        fakeEngine,
                        true,
                        true,
                        new DefaultColumnTypes(lineConfig),
                        PartitionBy.DAY
                )) {
                    appendOneRow(cache, "staged_idle", 1L);
                    try {
                        cache.commitAll();
                    } catch (Throwable th) {
                        throw new AssertionError("initial commit must succeed", th);
                    }
                    Assert.assertTrue(cache.getCachedTableUpdateDetails(new Utf8String("staged_idle")).isFirstRow());
                    appendOneRow(cache, "wal_active", 2L);

                    acceptedStaged.set(true);
                    cache.releaseIdleWriters();

                    Assert.assertNull(
                            "idle staged writer must be released",
                            cache.getCachedTableUpdateDetails(new Utf8String("staged_idle"))
                    );
                    Assert.assertNotNull(
                            "active WAL writer with buffered rows must stay cached",
                            cache.getCachedTableUpdateDetails(new Utf8String("wal_active"))
                    );
                    Assert.assertFalse(
                            "releaseIdleWriters outside commit pass must not poison hasCommittedNonDedupInLastBatch",
                            cache.hasCommittedNonDedupInLastBatch()
                    );
                }
            } finally {
                fakeEngine.close();
            }
        });
    }

    @Test
    public void testStagedBatchAfterFinishLatchesPendingAcceptedNonDedupAcrossEviction() throws Exception {
        // [staged_dedup (DEDUP), staged_1 (non-DEDUP)] via commitAllWithStagedWriters():
        // staged_dedup accepts cleanly, then staged_1 commits and marks hasAcceptedStagedCommit()==true
        // before throwing a non-drop error in acceptAll (entry.state stays PENDING and is NOT added to
        // droppedTuds). stagedCommitCallback.afterFinish() must latch staged_1 via
        // recordStagedAcceptanceIfAny() so subsequent eviction outside the commit pass
        // (releaseIdleWriters() or evictStaleTud()) still leaves hasCommittedNonDedupInLastBatch()==true.
        for (boolean useEvictStale : new boolean[]{false, true}) {
            assertMemoryLeak(() -> {
                final DefaultTestCairoConfiguration fakeConfig = new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath());
                final LineHttpProcessorConfiguration lineConfig =
                        new DefaultHttpServerConfiguration.DefaultLineHttpProcessorConfiguration(fakeConfig);
                final AtomicInteger stagedDedupAccepts = new AtomicInteger();
                final AtomicBoolean staged1Accepted = new AtomicBoolean(false);
                final CairoEngine fakeEngine = new CairoEngine(fakeConfig) {
                    @Override
                    public TableWriterAPI getTableWriterAPI(TableToken tableToken, String lockReason) {
                        final TableWriterAPI delegate = super.getTableWriterAPI(tableToken, lockReason);
                        if ("staged_dedup".equals(tableToken.getTableName())) {
                            return new StagedDelegateWriter(delegate, new AtomicBoolean(false), new AtomicReference<>()) {
                                @Override
                                public void acceptAndPublishStagedCommit() {
                                    stagedDedupAccepts.incrementAndGet();
                                    delegate.commit();
                                }
                            };
                        }
                        if ("staged_1".equals(tableToken.getTableName())) {
                            return new StagedDelegateWriter(delegate, staged1Accepted, new AtomicReference<>()) {
                                @Override
                                public void acceptAndPublishStagedCommit() {
                                    delegate.commit();
                                    staged1Accepted.set(true);
                                    throw EntryUnavailableException.instance("post-accept fault");
                                }
                            };
                        }
                        return delegate;
                    }
                };
                try {
                    // Create staged_dedup first so ascending tableId order accepts it before staged_1.
                    fakeEngine.execute("CREATE TABLE staged_dedup (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL DEDUP UPSERT KEYS(timestamp)");
                    fakeEngine.execute("CREATE TABLE staged_1 (v LONG, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY WAL");

                    final LowerCaseCharSequenceObjHashMap<String> failedFeedback = new LowerCaseCharSequenceObjHashMap<>();
                    try (QwpTudCache cache = new QwpTudCache(
                            fakeEngine,
                            false,
                            false,
                            new DefaultColumnTypes(lineConfig),
                            PartitionBy.DAY
                    )) {
                        cache.setFailedSchemaFeedback(failedFeedback);
                        appendOneRow(cache, "staged_dedup", 1L);
                        appendOneRow(cache, "staged_1", 2L);

                        try {
                            cache.commitAll();
                            Assert.fail("expected post-accept EntryUnavailableException [useEvictStale=" + useEvictStale + ']');
                        } catch (EntryUnavailableException expected) {
                            // staged_1 threw a non-drop error after crossing acceptance
                        } catch (Throwable th) {
                            throw new AssertionError("unexpected throwable [useEvictStale=" + useEvictStale + ']', th);
                        }

                        Assert.assertEquals("staged_dedup must accept before staged_1", 1, stagedDedupAccepts.get());
                        Assert.assertTrue("staged_1 must report accepted staged commit", staged1Accepted.get());
                        Assert.assertEquals("staged_1", failedFeedback.get("staged_1"));
                        final WalTableUpdateDetails staged1Tud = cache.getCachedTableUpdateDetails(new Utf8String("staged_1"));
                        Assert.assertNotNull("non-drop failure must keep staged_1 cached (not in droppedTuds)", staged1Tud);
                        Assert.assertTrue("staged_1 committed its row before throwing", staged1Tud.isFirstRow());

                        // Evict staged_1 outside any commit pass BEFORE reading hasCommittedNonDedupInLastBatch()
                        // so the fallback live-cache scan cannot mask a missing afterFinish() latch.
                        if (useEvictStale) {
                            drainWalApply(fakeEngine);
                            assertRowCount(fakeEngine, "staged_1", 1L);
                            fakeEngine.execute("DROP TABLE staged_1");
                            Assert.assertNull(
                                    "dropped table lookup must evict stale staged_1 TUD",
                                    cache.getTableUpdateDetails(
                                            AllowAllSecurityContext.INSTANCE,
                                            new Utf8String("staged_1"),
                                            null,
                                            null,
                                            16
                                    )
                            );
                        } else {
                            cache.releaseIdleWriters();
                        }
                        Assert.assertNull(
                                "staged_1 must be evicted before checking latch [useEvictStale=" + useEvictStale + ']',
                                cache.getCachedTableUpdateDetails(new Utf8String("staged_1"))
                        );

                        Assert.assertTrue(
                                "afterFinish must latch PENDING accepted non-DEDUP staged_1 across eviction [useEvictStale=" + useEvictStale + ']',
                                cache.hasCommittedNonDedupInLastBatch()
                        );
                        Assert.assertEquals(
                                "retriable post-accept failure must escalate to SCHEMA_MISMATCH [useEvictStale=" + useEvictStale + ']',
                                QwpIngressProcessorState.Status.SCHEMA_MISMATCH,
                                QwpIngressProcessorState.resolveCommitErrorStatus(
                                        QwpIngressProcessorState.Status.NOT_ACCEPTING_WRITES,
                                        false,
                                        cache.hasCommittedNonDedupInLastBatch()
                                )
                        );
                    }

                    drainWalApply(fakeEngine);
                    assertRowCount(fakeEngine, "staged_dedup", 1L);
                    if (!useEvictStale) {
                        assertRowCount(fakeEngine, "staged_1", 1L);
                    }
                } finally {
                    fakeEngine.close();
                }
            });
        }
    }

    private enum DropPhase {
        NONE,
        PREPARE,
        ACQUIRE,
        WAIT,
        STAGE,
        ACCEPT
    }

    private static class ScriptedStagedWriter extends StagedDelegateWriter {
        private final AtomicInteger accepts;
        private final TableWriterAPI delegate;
        private final DropPhase dropPhase;
        private final AtomicInteger finishes;
        private final Runnable onStageHook;
        private boolean busyOnce;

        private ScriptedStagedWriter(
                TableWriterAPI delegate,
                DropPhase dropPhase,
                AtomicInteger accepts,
                AtomicInteger finishes,
                Runnable onStageHook
        ) {
            super(delegate, new AtomicBoolean(), new AtomicReference<>());
            this.delegate = delegate;
            this.dropPhase = dropPhase;
            this.accepts = accepts;
            this.finishes = finishes;
            this.onStageHook = onStageHook;
            this.busyOnce = dropPhase == DropPhase.WAIT;
        }

        @Override
        public void acceptAndPublishStagedCommit() {
            if (dropPhase == DropPhase.ACCEPT) {
                throw CairoException.tableDropped(delegate.getTableToken());
            }
            accepts.incrementAndGet();
            delegate.commit();
        }

        @Override
        public void awaitStagedPublicationRetry(long deadlineNanos) {
            if (dropPhase == DropPhase.WAIT) {
                throw CairoException.tableDropped(delegate.getTableToken());
            }
        }

        @Override
        public void finishStagedCommit(Throwable failure) {
            finishes.incrementAndGet();
            if (failure != null) {
                delegate.rollback();
            }
        }

        @Override
        public TableToken prepareForStagedCommit() {
            if (dropPhase == DropPhase.PREPARE) {
                throw CairoException.tableDropped(delegate.getTableToken());
            }
            return delegate.getTableToken();
        }

        @Override
        public void stagePreparedCommit() {
            if (onStageHook != null) {
                onStageHook.run();
            }
            if (dropPhase == DropPhase.STAGE) {
                throw CairoException.tableDropped(delegate.getTableToken());
            }
        }

        @Override
        public boolean tryAcquireStagedPublication() {
            if (dropPhase == DropPhase.ACQUIRE) {
                throw CairoException.tableDropped(delegate.getTableToken());
            }
            if (busyOnce) {
                busyOnce = false;
                return false;
            }
            return true;
        }
    }

    private static WalTableUpdateDetails appendOneRow(QwpTudCache cache, String tableName, long value) {
        return appendOneRow(cache, AllowAllSecurityContext.INSTANCE, tableName, value);
    }

    private static WalTableUpdateDetails appendOneRow(
            QwpTudCache cache,
            SecurityContext securityContext,
            String tableName,
            long value
    ) {
        final WalTableUpdateDetails tud = cache.getTableUpdateDetails(
                securityContext,
                new Utf8String(tableName),
                null,
                null,
                16
        );
        final TableWriter.Row row = tud.getWriter().newRow(1_000_000L);
        row.putLong(0, value);
        row.append();
        return tud;
    }

    private static CairoException assertCommitAllThrowsDropped(QwpTudCache cache, String droppedTableName, String label) {
        try {
            cache.commitAll();
            Assert.fail("expected dropped-table exception for " + droppedTableName + " [" + label + ']');
            return null;
        } catch (CairoException ce) {
            TestUtils.assertContains(ce.getFlyweightMessage(), "dropped table discarded buffered rows, cannot acknowledge: " + droppedTableName);
            return ce;
        } catch (Throwable th) {
            throw new AssertionError("unexpected throwable [" + label + ']', th);
        }
    }

    private static void assertRowCount(CairoEngine engine, String tableName, long expected) {
        try (TableReader reader = engine.getReader(tableName)) {
            Assert.assertEquals("unexpected row count for " + tableName, expected, reader.size());
        }
    }

    private static void drainWalApply(CairoEngine engine) {
        try (ApplyWal2TableJob job = new ApplyWal2TableJob(engine, 0)) {
            while (job.run(Job.RUNNING_STATUS)) {
                // drain WAL apply
            }
        }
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
