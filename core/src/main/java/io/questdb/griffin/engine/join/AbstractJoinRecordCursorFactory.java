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

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.Plannable;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.TestOnly;

import java.util.function.UnaryOperator;

public abstract class AbstractJoinRecordCursorFactory extends AbstractRecordCursorFactory {
    // Bound recursive close depth so very deep join chains (e.g. 4096+ joins under JaCoCo
    // instrumentation) unwind iteratively without overflowing the JVM call stack.
    private static final int CLOSE_TRAMPOLINE_DEPTH = 16;
    private static final ThreadLocal<CloseTrampoline> CLOSE_TRAMPOLINE = ThreadLocal.withInitial(CloseTrampoline::new);

    protected final Plannable joinCondition;
    protected RecordCursorFactory masterFactory;
    protected RecordCursorFactory slaveFactory;

    public AbstractJoinRecordCursorFactory(RecordMetadata metadata, Plannable joinCondition, RecordCursorFactory masterFactory, RecordCursorFactory slaveFactory) {
        super(metadata);
        this.joinCondition = joinCondition;
        this.masterFactory = masterFactory;
        this.slaveFactory = slaveFactory;
    }

    @Override
    public boolean isRewindRecomputing() {
        return masterFactory.isRewindRecomputing() || (!isSlaveHashed() && slaveFactory.isRewindRecomputing());
    }

    @Override
    public boolean isStableAcrossRewinds() {
        final RecordCursorFactory masterFactory = this.masterFactory;
        final RecordCursorFactory slaveFactory = this.slaveFactory;
        return masterFactory != null
                && slaveFactory != null
                && masterFactory.isStableAcrossRewinds()
                && slaveFactory.isStableAcrossRewinds();
    }

    // A join reads externally if either input does. getBaseFactory() cannot express this because it
    // returns a single child, so the two-child propagation is explicit here. Guards against a
    // null child during teardown.
    @Override
    public boolean usesExternalDataSource() {
        final RecordCursorFactory masterFactory = this.masterFactory;
        if (masterFactory != null && masterFactory.usesExternalDataSource()) {
            return true;
        }
        final RecordCursorFactory slaveFactory = this.slaveFactory;
        return slaveFactory != null && slaveFactory.usesExternalDataSource();
    }

    @TestOnly
    public RecordCursorFactory wrapMasterFactory(UnaryOperator<RecordCursorFactory> wrapper) {
        return masterFactory = wrapper.apply(masterFactory);
    }

    @TestOnly
    public RecordCursorFactory wrapSlaveFactory(UnaryOperator<RecordCursorFactory> wrapper) {
        return slaveFactory = wrapper.apply(slaveFactory);
    }

    protected final Throwable closeJoinOwnersBestEffort() {
        final RecordMetadata metadata = detachMetadata();
        final RecordCursorFactory masterFactory = this.masterFactory;
        this.masterFactory = null;
        final RecordCursorFactory slaveFactory = this.slaveFactory;
        this.slaveFactory = null;
        Throwable failure = Misc.freeIfCloseableBestEffort(null, metadata);
        final CloseTrampoline trampoline = CLOSE_TRAMPOLINE.get();
        if (trampoline.depth >= CLOSE_TRAMPOLINE_DEPTH) {
            if (slaveFactory != null && slaveFactory != masterFactory) {
                trampoline.pending.add(slaveFactory);
            }
            if (masterFactory != null) {
                trampoline.pending.add(masterFactory);
            }
            return failure;
        }
        final int savedPending = trampoline.pending.size();
        trampoline.depth++;
        try {
            failure = Misc.freeBestEffort(failure, masterFactory);
            if (slaveFactory != masterFactory) {
                failure = Misc.freeBestEffort(failure, slaveFactory);
            }
            while (trampoline.pending.size() > savedPending) {
                final int lastIdx = trampoline.pending.size() - 1;
                final RecordCursorFactory next = trampoline.pending.getQuick(lastIdx);
                trampoline.pending.setQuick(lastIdx, null);
                trampoline.pending.setPos(lastIdx);
                failure = Misc.freeBestEffort(failure, next);
            }
        } finally {
            trampoline.depth--;
            if (trampoline.depth == 0 && trampoline.pending.capacity() > 0) {
                trampoline.pending.restoreInitialCapacity();
            }
        }
        return failure;
    }

    // A hash join builds its slave into a map once and keeps it across toTop().
    protected boolean isSlaveHashed() {
        return false;
    }

    private static final class CloseTrampoline {
        final ObjList<RecordCursorFactory> pending = new ObjList<>(0);
        int depth;
    }
}
