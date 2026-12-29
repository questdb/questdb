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

package io.questdb.std.str;

/**
 * A {@link DirectString} that remembers the hash of the chars it is bound to, for a caller that looks one value up
 * in several hash tables. The first {@link #hashCode()} call computes the hash, and binding the view to other chars
 * forgets it. The bound memory must not change while the view is in use.
 */
public class HashCachingDirectString extends DirectString {
    private int hash;
    private boolean isHashCached;

    @Override
    public void clear() {
        isHashCached = false;
        super.clear();
    }

    @Override
    public int hashCode() {
        if (!isHashCached) {
            hash = super.hashCode();
            isHashCached = true;
        }
        return hash;
    }

    @Override
    public DirectString of(long lo, long hi) {
        isHashCached = false;
        return super.of(lo, hi);
    }

    @Override
    public DirectString of(long address, int len) {
        isHashCached = false;
        return super.of(address, len);
    }

    @Override
    protected boolean isRaw() {
        return true;
    }
}
