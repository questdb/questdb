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

package io.questdb.std;

import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import org.jetbrains.annotations.NotNull;

/**
 * Single-threaded object pool based on ObjList. The goal is to optimise intermediate allocation of objects.
 * <p>
 * There are 2 ways to use this pool:
 * <ul>
 *     <li>Mass release: You keep acquiring objects via @link {@link #next()} and then release them all at once via
 *     {@link #clear()}. This is the fastest way to use the pool.</li>
 *     <li>Individual release: You acquire objects via @link {@link #next()} and then release them individually via
 *     {@link #release(Mutable)}. This method has complexity O(n) where n is the number of objects in the pool thus
 *     should be used with care.</li>
 * </ul>
 */
public class ObjectPool<T extends Mutable> implements Mutable {
    private static final Log LOG = LogFactory.getLog(ObjectPool.class);
    private final ObjectFactory<T> factory;
    private final int initialSize;
    // null when the pool keeps every object it creates
    private final RetainedCapacity retainedCapacity;
    private ObjList<T> list;
    private int peakPos;
    private int pos = 0;
    private int size;

    public ObjectPool(@NotNull ObjectFactory<T> factory, int size) {
        this(factory, size, null);
    }

    /**
     * Creates a pool whose retained footprint follows its recent use rather than its peak use: {@link #clear()},
     * {@link #rewind(int)} and {@link #release(Mutable)} clear the objects they release, so a kept object holds no
     * reference into the work that released it and {@link #next()} hands it out without clearing it again, and
     * {@link #clear()} keeps as many objects as {@link RetainedCapacity} decides from the objects its recent uses
     * took.
     *
     * @param minRetainedSize the fewest objects {@link #clear()} trims the pool to, never fewer than {@code size}
     */
    public ObjectPool(@NotNull ObjectFactory<T> factory, int size, int minRetainedSize) {
        this(factory, size, new RetainedCapacity(Math.max(size, minRetainedSize)));
    }

    private ObjectPool(@NotNull ObjectFactory<T> factory, int size, RetainedCapacity retainedCapacity) {
        this.list = new ObjList<>(size);
        this.factory = factory;
        this.size = size;
        this.initialSize = size;
        this.retainedCapacity = retainedCapacity;
        fill();
    }

    @Override
    public void clear() {
        rewind(0);
        if (retainedCapacity != null) {
            final int retainedSize = retainedCapacity.endUse(peakPos);
            if (size > retainedSize) {
                list.remove(retainedSize, size - 1);
                size = retainedSize;
            }
        }
        peakPos = 0;
    }

    /**
     * Transfers the checked-out objects to their owner without clearing them.
     */
    public void detachUsed() {
        peakPos = Math.max(peakPos, pos);
        for (int i = 0; i < pos; i++) {
            list.setQuick(i, factory.newInstance());
        }
        pos = 0;
    }

    /**
     * Returns how many objects the pool holds, handed out or not; {@link #peekQuick(int)} reaches each of them.
     */
    public int getCapacity() {
        return size;
    }

    /**
     * Returns the most objects the pool handed out at once since {@link #clear()}: no user has had the objects at this
     * position and above since then.
     */
    public int getPeakPos() {
        return Math.max(peakPos, pos);
    }

    public int getPos() {
        return pos;
    }

    public T next() {
        if (pos == size) {
            expand();
        }

        T o = list.getQuick(pos++);
        if (retainedCapacity == null) {
            o.clear();
        }
        return o;
    }

    /**
     * Gives access to an object in the pool without incrementing the position.
     * This method does not validate the position, it's only safe to use it if you know that the position is valid
     * (i.e. it's less than the number of objects in the pool).
     *
     * @param pos position of the object in the pool
     * @return object at the specified position
     */
    public T peekQuick(int pos) {
        return list.getQuick(pos);
    }

    /**
     * Return an individual object to the pool.
     * <p>
     * This method has complexity O(n) where n is the number of objects in the pool thus should be used with care.
     * It cannot be used after {@link #resetCapacity()} or {@link #clear()} have been called since they automatically
     * mark all objects as released.
     *
     * @param o object to return to the pool
     */
    public void release(T o) {
        assert pos > 0 : "returnObject called more times than next()";
        peakPos = Math.max(peakPos, pos);
        pos--;

        int objectPos = pos;
        while (list.getQuick(objectPos) != o) {
            objectPos--;
            if (objectPos < 0) {
                throw new AssertionError("Object not found in pool [object=" + o + ']');
            }
        }
        T objectToSwap = list.getQuick(pos);
        list.setQuick(pos, o);
        list.setQuick(objectPos, objectToSwap);
        if (retainedCapacity != null) {
            o.clear();
        }
    }

    public void resetCapacity() {
        // Clear the old backing array without mutating pooled objects so GC can
        // reclaim an oversized tail before the replacement pool allocates.
        list.clear();
        this.list = new ObjList<>(initialSize);
        this.size = initialSize;
        fill();
        pos = 0;
    }

    /**
     * Returns every object handed out since {@link #getPos()} returned {@code mark}, so a nested user of the pool
     * frees only what it took.
     *
     * @param mark a position {@link #getPos()} returned, not above the current position
     */
    public void rewind(int mark) {
        assert mark >= 0 && mark <= pos : "rewind past the current position";
        if (retainedCapacity != null) {
            for (int i = mark; i < pos; i++) {
                list.getQuick(i).clear();
            }
        }
        peakPos = Math.max(peakPos, pos);
        pos = mark;
    }

    private void expand() {
        final int oldSize = size;
        try {
            fill();
        } catch (Throwable th) {
            for (int i = oldSize, n = list.size(); i < n; i++) {
                list.setQuick(i, null);
            }
            list.setPos(oldSize);
            throw th;
        }
        size <<= 1;
        LOG.debug().$("pool resize [class=").$(factory.getClass().getName()).$(", size=").$(size).$(']').$();
    }

    private void fill() {
        for (int i = 0; i < size; i++) {
            final T o = factory.newInstance();
            if (retainedCapacity != null) {
                o.clear();
            }
            list.add(o);
        }
    }
}
