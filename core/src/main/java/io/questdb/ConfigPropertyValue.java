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

package io.questdb;

public interface ConfigPropertyValue {
    int VALUE_SOURCE_CONF = 1;
    int VALUE_SOURCE_COORDINATOR = 4;
    int VALUE_SOURCE_DEFAULT = 0;
    int VALUE_SOURCE_ENV = 2;
    int VALUE_SOURCE_FILE = 3;

    String getValue();

    /**
     * Source of configuration value.
     *
     * @return one of VALUE_SOURCE_* values
     */
    int getValueSource();

    /**
     * Human-readable source label reported by {@code SHOW PARAMETERS}
     * ({@code default}, {@code conf}, {@code env}, {@code file}, or {@code coordinator:<scope>}).
     */
    default CharSequence getValueSourceName() {
        return switch (getValueSource()) {
            case VALUE_SOURCE_DEFAULT -> "default";
            case VALUE_SOURCE_CONF -> "conf";
            case VALUE_SOURCE_ENV -> "env";
            case VALUE_SOURCE_FILE -> "file";
            case VALUE_SOURCE_COORDINATOR -> "coordinator";
            default -> "unknown";
        };
    }

    boolean isDynamic();

    /**
     * Returns {@code true} when this value originated from a write-only secret plane (such as
     * coordinator {@code node_secrets}) and must be masked in {@code SHOW PARAMETERS} regardless
     * of {@link ConfigPropertyKey#isSensitive()}.
     */
    default boolean isSensitive() {
        return false;
    }
}
