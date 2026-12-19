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

package io.questdb.griffin.batch;

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.RecordSinkTemplate;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.codegen.JoinKeyLayout;
import io.questdb.std.BytecodeAssembler;
import org.jetbrains.annotations.Nullable;

/**
 * The keys of a join step as a plan describes them: the layout of the keys and the classes of the sinks that write the
 * master's and the slave's keys, which the plan compiles once, and from which each execution creates its sinks and the
 * maps a time series join keeps the slot of each key in.
 */
final class JoinKeys {
    private final ArrayColumnTypes keyTypes;
    private final JoinKeyLayout layout;
    private final RecordSinkTemplate masterSinks;
    // the slot of a key in the latest rows of a time series join
    private final ArrayColumnTypes slotTypes = new ArrayColumnTypes();
    private final RecordSinkTemplate slaveSinks;

    /**
     * The keys of {@code layout} over rows of {@code masterMetadata} and {@code slaveMetadata}, whose sink classes
     * {@code asm} compiles.
     */
    JoinKeys(JoinKeyLayout layout, CairoConfiguration configuration, BytecodeAssembler asm, RecordMetadata masterMetadata, RecordMetadata slaveMetadata) {
        this.layout = layout;
        this.keyTypes = layout.getKeyTypes();
        this.masterSinks = layout.masterSinkTemplate(configuration, asm, masterMetadata);
        this.slaveSinks = layout.slaveSinkTemplate(configuration, asm, slaveMetadata);
        slotTypes.add(ColumnType.INT);
    }

    static @Nullable RecordSink newMasterSink(@Nullable JoinKeys keys) {
        return keys != null ? keys.masterSinks.newInstance() : null;
    }

    static @Nullable RecordSink newSlaveSink(@Nullable JoinKeys keys) {
        return keys != null ? keys.slaveSinks.newInstance() : null;
    }

    /**
     * The map from each key to its slot that a time series join of the execution keeps, which allocates nothing until
     * it opens; null without keys.
     */
    static @Nullable Map newSlotMap(CairoConfiguration configuration, @Nullable JoinKeys keys) {
        return keys != null ? MapFactory.createUnorderedMap(configuration, keys.keyTypes, keys.slotTypes, true, false) : null;
    }

    ArrayColumnTypes getKeyTypes() {
        return keyTypes;
    }

    JoinKeyLayout getLayout() {
        return layout;
    }

    RecordSinkTemplate getMasterSinks() {
        return masterSinks;
    }

    RecordSinkTemplate getSlaveSinks() {
        return slaveSinks;
    }
}
