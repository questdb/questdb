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

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ErrorTag;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.wal.WalListener;
import org.jetbrains.annotations.Nullable;
import org.junit.rules.TestRule;
import org.junit.runner.Description;
import org.junit.runners.model.Statement;

import java.util.function.Supplier;

/**
 * Fails a test during which a WAL apply suspended a table. A suspension does not stay set: an
 * operator's RESUME, a DROP, or the next inline apply of a live view's table clears it, often before
 * the test ends. So the rule does not poll the suspended flag: it wraps the engine's
 * {@link WalListener} for the test's {@code @Before} and {@code @After} methods and the test itself,
 * and records every table {@link WalListener#tableSuspendedOnApplyFailure} reports. The apply job
 * calls it on the thread that suspends the table, before the apply returns. An operator's
 * {@code SUSPEND WAL} does not call it, so a test can suspend a table or a view on purpose.
 * <p>
 * The wrapper hands every other call on to the listener it replaced, and the rule puts that listener
 * back when the test ends. A test that installs a listener of its own replaces the wrapper, and the
 * rule fails it: it could no longer see a suspension.
 */
class WalApplySuspensionRule implements TestRule {
    static final String LOST_LISTENER_MESSAGE = "WalApplySuspensionRule lost the engine's WAL listener: "
            + "the test replaced it, so the rule could not see a suspension";
    static final String SUSPENSION_MESSAGE = "a WAL apply suspended a table during the test: ";
    private final Supplier<CairoEngine> engine;

    /**
     * @param engine the engine the test runs on, read when the test starts
     */
    WalApplySuspensionRule(Supplier<CairoEngine> engine) {
        this.engine = engine;
    }

    @Override
    public Statement apply(Statement base, Description description) {
        return new Statement() {
            @Override
            public void evaluate() throws Throwable {
                final CairoEngine engine = WalApplySuspensionRule.this.engine.get();
                final WalListener previous = engine.getWalListener();
                final SuspensionListener listener = new SuspensionListener(previous);
                engine.setWalListener(listener);
                Throwable failure = null;
                try {
                    base.evaluate();
                } catch (Throwable th) {
                    failure = th;
                }
                final boolean isListenerLost = engine.getWalListener() != listener;
                engine.setWalListener(previous);
                if (isListenerLost) {
                    throw withSuppressed(new AssertionError(LOST_LISTENER_MESSAGE), failure);
                }
                final String suspensions = listener.getSuspensions();
                if (!suspensions.isEmpty()) {
                    throw withSuppressed(new AssertionError(SUSPENSION_MESSAGE + suspensions), failure);
                }
                if (failure != null) {
                    throw failure;
                }
            }
        };
    }

    /**
     * Whether a rule's listener holds the engine's WAL listener slot, as it does while the rule
     * runs a test on that engine.
     */
    static boolean isInstalledOn(CairoEngine engine) {
        return engine.getWalListener() instanceof SuspensionListener;
    }

    private static AssertionError withSuppressed(AssertionError error, @Nullable Throwable failure) {
        if (failure != null) {
            error.addSuppressed(failure);
        }
        return error;
    }

    private static class SuspensionListener implements WalListener {
        private final WalListener delegate;
        private final StringBuilder suspensions = new StringBuilder();

        private SuspensionListener(WalListener delegate) {
            this.delegate = delegate;
        }

        @Override
        public void dataTxnCommitted(TableToken tableToken, long txn, long timestamp, int walId, int segmentId, int segmentTxn) {
            delegate.dataTxnCommitted(tableToken, txn, timestamp, walId, segmentId, segmentTxn);
        }

        @Override
        public void nonDataTxnCommitted(TableToken tableToken, long txn, long timestamp) {
            delegate.nonDataTxnCommitted(tableToken, txn, timestamp);
        }

        @Override
        public void segmentClosed(TableToken tableToken, long txn, int walId, int segmentId) {
            delegate.segmentClosed(tableToken, txn, walId, segmentId);
        }

        @Override
        public void tableCreated(TableToken tableToken, long timestamp, int partitionBy, int timestampType) {
            delegate.tableCreated(tableToken, timestamp, partitionBy, timestampType);
        }

        @Override
        public void tableDropped(TableToken tableToken, long txn, long timestamp) {
            delegate.tableDropped(tableToken, txn, timestamp);
        }

        @Override
        public void tableRenamed(TableToken tableToken, long txn, long timestamp, TableToken oldTableToken) {
            delegate.tableRenamed(tableToken, txn, timestamp, oldTableToken);
        }

        @Override
        public void tableSuspendedOnApplyFailure(TableToken tableToken, ErrorTag errorTag, CharSequence errorMessage) {
            synchronized (suspensions) {
                if (!suspensions.isEmpty()) {
                    suspensions.append(", ");
                }
                suspensions.append("[table=").append(tableToken.getDirName())
                        .append(", errorTag=").append(errorTag.name())
                        .append(", error=").append(errorMessage).append(']');
            }
            delegate.tableSuspendedOnApplyFailure(tableToken, errorTag, errorMessage);
        }

        @Override
        public void walClosed(TableToken tableToken, long txn, int walId) {
            delegate.walClosed(tableToken, txn, walId);
        }

        String getSuspensions() {
            synchronized (suspensions) {
                return suspensions.toString();
            }
        }
    }
}
