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

import io.questdb.griffin.SqlException;
import org.jetbrains.annotations.Nullable;

/**
 * The opens of an object of an execution that several readers of the execution share, such as the build of a hash
 * join step that the step and the probes of its drivers read: the first reader to attach opens the object for the
 * execution, with what the reader opens with, a {@code T}, and the last to detach releases it. Each reader attaches
 * through a {@link Hold} of its own, at most once an execution, and detaches only what it attached, so a reader that
 * never opened, or whose open failed after it attached, leaves the count right. An open that fails releases what it
 * opened, keeping the primary failure, and leaves the object closed; a release folds its failures into the one it is
 * passed. The readers attach and detach on the thread that opens and releases the execution.
 */
public final class SharedOpen<T> {
    private final Open<T> open;
    private final Release release;
    private int holds;

    /**
     * {@code open} opens the object for its first reader of an execution, and {@code release} lets go of what the object
     * holds for the execution, after its last reader or after its open failed partway.
     */
    public SharedOpen(Open<T> open, Release release) {
        this.open = open;
        this.release = release;
    }

    /**
     * Whether a reader holds the object open now.
     */
    public boolean isOpen() {
        return holds > 0;
    }

    /**
     * A hold of one more reader, which attaches it to the object of each execution.
     */
    public Hold<T> newHold() {
        return new Hold<>(this);
    }

    private void attach(T argument) throws SqlException {
        if (holds == 0) {
            try {
                open.open(argument);
            } catch (Throwable th) {
                release.release(th);
                throw th;
            }
        }
        holds++;
    }

    private @Nullable Throwable detach(@Nullable Throwable failure) {
        assert holds > 0;
        return --holds == 0 ? release.release(failure) : failure;
    }

    @FunctionalInterface
    public interface Open<T> {
        public void open(T argument) throws SqlException;
    }

    @FunctionalInterface
    public interface Release {
        /**
         * Returns {@code failure}, with the failures of the release folded into it, or the first of them without one.
         */
        public @Nullable Throwable release(@Nullable Throwable failure);
    }

    /**
     * One reader's hold of the object: attached from its open in an execution until its release.
     */
    public static final class Hold<T> {
        private final SharedOpen<T> shared;
        private boolean isAttached;

        private Hold(SharedOpen<T> shared) {
            this.shared = shared;
        }

        /**
         * Attaches the reader for an execution that it opens with {@code argument}, opening the object when no reader
         * holds it.
         */
        public void attach(T argument) throws SqlException {
            assert !isAttached : "reader attached twice";
            shared.attach(argument);
            isAttached = true;
        }

        /**
         * Detaches the reader if it attached, releasing the object after its last reader, and returns {@code failure}
         * with the release's failures folded into it.
         */
        public @Nullable Throwable detach(@Nullable Throwable failure) {
            if (!isAttached) {
                return failure;
            }
            isAttached = false;
            return shared.detach(failure);
        }

        public boolean isAttached() {
            return isAttached;
        }
    }
}
