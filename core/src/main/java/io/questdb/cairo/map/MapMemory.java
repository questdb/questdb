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


package io.questdb.cairo.map;

/**
 * Reports the native memory a map holds, for operators that keep a map within a budget of their own.
 */
public final class MapMemory {

    private MapMemory() {
    }

    /**
     * The bytes an open map holds: its slots, and the heap of its keys; 0 for a closed map, which keeps its last
     * capacity. Supports the maps of {@link MapFactory#createUnorderedMap} and {@link OrderedMap}.
     */
    public static long allocatedBytes(Map map) {
        if (!map.isOpen()) {
            return 0;
        }
        return switch (map) {
            case Unordered4Map m -> m.allocatedBytes();
            case Unordered8Map m -> m.allocatedBytes();
            case UnorderedVarcharMap m -> m.allocatedBytes();
            case OrderedMap m -> m.allocatedBytes();
            default -> throw new UnsupportedOperationException(map.getClass().getName());
        };
    }
}
