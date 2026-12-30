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

package io.questdb.griffin.batch.plan;

import io.questdb.griffin.batch.BatchExecution;
import io.questdb.griffin.batch.ExecutionScope;
import io.questdb.griffin.batch.Handle;
import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.griffin.optimiser.RuntimeFilterCatalog;
import io.questdb.std.IntList;
import io.questdb.std.str.CharSink;
import org.jetbrains.annotations.TestOnly;

/**
 * Immutable plan-level specification of one dynamic runtime filter produced by a hash join build.
 * <p>
 * Holds zero execution-mutable state. Each {@link BatchExecution} resolves its own
 * {@link RuntimeFilter} instance through {@link ExecutionScope#shared} keyed by {@link #getHandle()}.
 */
public final class RuntimeFilterSpec {
    private final IntList buildKeyTypes;
    private final String buildKeyText;
    private final RuntimeFilterCatalog.Condition condition;
    private final Handle<RuntimeFilter> handle;
    private final boolean hasPruningConsumer;
    private final boolean isComposite;
    private final boolean isPruningOnly;
    private final IntList joinKeyIndices;
    private final IntList keysNullEqual;
    private final String label;
    private final String probeKeyText;

    @TestOnly
    public static RuntimeFilterSpec forTesting(String label, int keyType) {
        final IntList keyIndices = new IntList(1);
        keyIndices.add(0);
        final IntList keyTypes = new IntList(1);
        keyTypes.add(keyType);
        final IntList nullEqual = new IntList(1);
        nullEqual.add(1);
        return new RuntimeFilterSpec(label, RuntimeFilterCatalog.Condition.ALWAYS, keyIndices, keyTypes, nullEqual, "b.k", "p.k", false, false);
    }

    RuntimeFilterSpec(
            String label,
            RuntimeFilterCatalog.Condition condition,
            IntList joinKeyIndices,
            IntList buildKeyTypes,
            IntList keysNullEqual,
            String buildKeyText,
            String probeKeyText,
            boolean hasPruningConsumer,
            boolean isPruningOnly
    ) {
        assert joinKeyIndices.size() > 0;
        assert joinKeyIndices.size() == buildKeyTypes.size();
        assert joinKeyIndices.size() == keysNullEqual.size();
        this.label = label;
        this.condition = condition;
        this.joinKeyIndices = new IntList(joinKeyIndices);
        this.buildKeyTypes = new IntList(buildKeyTypes);
        this.keysNullEqual = new IntList(keysNullEqual);
        this.buildKeyText = buildKeyText;
        this.probeKeyText = probeKeyText;
        this.hasPruningConsumer = hasPruningConsumer;
        this.isPruningOnly = isPruningOnly;
        this.isComposite = joinKeyIndices.size() > 1;
        this.handle = new Handle<>("runtime filter " + label);
    }

    void formatBuildSummary(CharSink<?> sink, boolean isConditional) {
        sink.put(label).put(": ").put(buildKeyText);
        if (isConditional) {
            sink.put(" -> ").put(probeKeyText);
        } else {
            sink.put(" [");
            if (isPruningOnly) {
                sink.put("min/max]");
            } else {
                if (!isComposite) {
                    sink.put("min/max, ");
                }
                sink.put("bloom]");
            }
        }
    }

    String getBuildKeyText() {
        return buildKeyText;
    }

    public int getBuildKeyType(int index) {
        return buildKeyTypes.getQuick(index);
    }

    public RuntimeFilterCatalog.Condition getCondition() {
        return condition;
    }

    public Handle<RuntimeFilter> getHandle() {
        return handle;
    }

    public int getJoinKeyIndex(int index) {
        return joinKeyIndices.getQuick(index);
    }

    public int getKeyCount() {
        return joinKeyIndices.size();
    }

    public String getLabel() {
        return label;
    }

    String getProbeKeyText() {
        return probeKeyText;
    }

    public boolean hasPruningConsumer() {
        return hasPruningConsumer;
    }

    public boolean isPruningOnly() {
        return isPruningOnly;
    }

    public boolean isActiveFor(boolean isMasterBuilt) {
        return switch (condition) {
            case ALWAYS -> true;
            case IF_SLAVE_BUILT -> !isMasterBuilt;
            case IF_MASTER_BUILT -> isMasterBuilt;
        };
    }

    public boolean isComposite() {
        return isComposite;
    }

    public boolean isNullEqual(int index) {
        return keysNullEqual.getQuick(index) != 0;
    }
}
