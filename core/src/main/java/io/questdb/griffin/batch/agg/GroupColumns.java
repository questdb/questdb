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

package io.questdb.griffin.batch.agg;

import io.questdb.griffin.batch.join.BuildRowNumbers;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * The columns that a {@link HashGroupsReader} has the kernels write for the groups of one set: all, or some of them where a
 * consumer keeps the groups by locator, see {@link RetainedGroups}. A kernel writes the keys, the results and the numbers of
 * build rows that the groups keep, and another one the keys that the numbers of each build lead to, see
 * {@link BuildRowNumbers}.
 */
final class GroupColumns {
    // by build: the place of the numbers of its rows among the columns that the kernels write, or -1
    private final IntList numberPlaces;
    // by build: the keys that the reader takes of those that the numbers lead to, by their place among these, or null for
    // all keys of all builds
    private final @Nullable ObjList<IntList> numberedKeys;
    // the columns that the reader takes of those that the kernel of the groups has, or null for all
    private final @Nullable IntList picked;
    // by column of the groups: its place among the columns that the kernels write, or -1
    private final IntList places;

    /**
     * Every column of the groups, whose places are {@code places}. {@code numberPlaces}: by build, the place of the numbers
     * of its rows.
     */
    GroupColumns(IntList places, IntList numberPlaces) {
        this.places = places;
        this.numberPlaces = numberPlaces;
        this.picked = null;
        this.numberedKeys = null;
    }

    /**
     * {@code columns} of the groups. {@code places}: by column, its place among all that the kernels have, or -1. The kernel
     * of the groups has the first {@code ownCount} of these, the numbers of the builds among them, see {@code numberPlaces}.
     * Behind them are the keys of one build after those of the one before, {@code keyCounts} of them.
     */
    GroupColumns(IntList places, int ownCount, IntList numberPlaces, IntList keyCounts, IntHashSet columns) {
        final IntHashSet read = new IntHashSet();
        for (int i = 0, n = columns.size(); i < n; i++) {
            read.add(places.getQuick(columns.get(i)));
        }
        this.numberedKeys = new ObjList<>(keyCounts.size());
        int place = ownCount;
        for (int i = 0, n = keyCounts.size(); i < n; i++) {
            final IntList keys = new IntList();
            for (int j = 0, m = keyCounts.getQuick(i); j < m; j++, place++) {
                if (read.contains(place)) {
                    keys.add(j);
                }
            }
            if (keys.size() > 0) {
                // the numbers lead to the keys
                read.add(numberPlaces.getQuick(i));
            }
            numberedKeys.add(keys);
        }
        this.picked = new IntList();
        final IntList newPlaces = new IntList(place);
        int newPlace = 0;
        for (int i = 0; i < place; i++) {
            final boolean isRead = read.contains(i);
            newPlaces.add(isRead ? newPlace++ : -1);
            if (isRead && i < ownCount) {
                picked.add(i);
            }
        }
        this.places = move(places, newPlaces);
        this.numberPlaces = move(numberPlaces, newPlaces);
    }

    private static IntList move(IntList places, IntList newPlaces) {
        final IntList moved = new IntList(places.size());
        for (int i = 0, n = places.size(); i < n; i++) {
            final int place = places.getQuick(i);
            moved.add(place < 0 ? -1 : newPlaces.getQuick(place));
        }
        return moved;
    }

    /**
     * The place of the numbers of the rows of build {@code build} among the columns that the kernels write.
     */
    int getNumberPlace(int build) {
        return numberPlaces.getQuick(build);
    }

    /**
     * The keys that the reader takes of those behind the numbers of build {@code build}, by their place among these, or null
     * for all.
     */
    @Nullable IntList getNumberedKeys(int build) {
        return numberedKeys != null ? numberedKeys.getQuick(build) : null;
    }

    /**
     * The columns that the reader takes of those that the kernel of the groups has, by their place among these, in ascending
     * order, or null for all.
     */
    @Nullable IntList getPicked() {
        return picked;
    }

    /**
     * The place of column {@code index} of the groups among those that the kernels write, or -1 for one that they do not.
     */
    int getPlace(int index) {
        return places.getQuick(index);
    }

    /**
     * Whether the reader takes a key behind the numbers of build {@code build}, of groups that have them.
     */
    boolean hasNumberedKeys(int build) {
        return numberedKeys == null || numberedKeys.getQuick(build).size() > 0;
    }
}
